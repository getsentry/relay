use std::collections::BTreeMap;

use relay_base_schema::project::ProjectId;
use relay_dynamic_config::{FeatureSet, ProjectConfig};
use relay_quotas::{
    CachedRateLimits, Dimension, DimensionMap, GroupBy, QuotaScope, RateLimit, RateLimitScope,
    ReasonCode, RetryAfter,
};
use relay_system::Addr;
use smallvec::smallvec;

use super::*;
use crate::envelope::{
    AttachmentItem, IntegrationItem, ItemHeaderKey, ParentId, ProfileChunkItem, SourceQuantities,
};
use crate::integrations::ErrorsIntegration;

struct RateLimitTestCase {
    name: &'static str,
    denied_categories: &'static [DataCategory],
    expect_attachment_limit_active: bool,
    expected_outcomes: &'static [(DataCategory, usize)],
}

macro_rules! envelope {
        (@item Attachment :: $attachment_type:ident) => {{
            let mut item = AttachmentItem::new();
            item.set_attachment_type(AttachmentType::$attachment_type);
            Item::Attachment(item)
        }};
        (@item Attachment) => { Item::Attachment(AttachmentItem::new()) };
        (@item $item_type:ident) => { Item::new(ItemType::$item_type) };
        ($( $item_type:ident $( :: $attachment_type:ident )? ),*) => {{
            let bytes = "{\"dsn\":\"https://e12d836b15bb49d7bbf99e64295d995b:@sentry.io/42\"}";
            #[allow(unused_mut)]
            let mut envelope = Envelope::parse_bytes(bytes.into()).unwrap();
            $(
                let mut item = envelope!(@item $item_type $( :: $attachment_type )?);
                item.data_mut().set_payload(ContentType::OctetStream, "0123456789");
                envelope.add_item(item);
            )*

            envelope
        }}
    }

fn rate_limit(category: DataCategory) -> RateLimit {
    RateLimit {
        categories: [category].into(),
        scope: RateLimitScope::Project(ProjectId::new(42)),
        reason_code: None,
        retry_after: RetryAfter::from_secs(60),
        namespaces: smallvec![],
        dimensions: DimensionMap::default(),
    }
}

fn trace_attachment_item(bytes: usize, parent_id: Option<ParentId>) -> AttachmentItem {
    let mut item = AttachmentItem::new();
    item.data_mut()
        .set_payload(ContentType::TraceAttachment, "0".repeat(bytes));
    item.set_parent_id(parent_id);
    item
}

fn cached_limits(categories: &[DataCategory]) -> RateLimits {
    let mut cached = RateLimits::new();
    for &category in categories {
        cached.add(rate_limit(category));
    }
    cached
}

fn enforce_and_apply(
    cached: RateLimits,
    envelope: Box<Envelope>,
) -> (Box<Envelope>, RateLimits, BTreeMap<DataCategory, usize>) {
    let (outcome_aggregator, mut outcomes) = Addr::custom();
    let mut envelope = Managed::from_envelope(envelope, outcome_aggregator);
    let limits = enforce_rate_limits(&mut envelope, &cached, None);
    let envelope = envelope.accept(|envelope| envelope);
    let mut emitted = BTreeMap::new();
    while let Ok(outcome) = outcomes.try_recv() {
        assert_eq!(outcome.outcome, Outcome::RateLimited(None));
        *emitted.entry(outcome.category).or_insert(0) += outcome.quantity as usize;
    }
    (envelope, limits, emitted)
}

#[cfg(test)]
mod tests {
    use axum::response::IntoResponse;
    use http::header;

    use crate::endpoints::common::HandledEnvelope;
    use crate::utils::RATE_LIMITS_HEADER;

    use super::*;

    #[test]
    fn test_enforce_pass_empty() {
        let envelope = envelope![];

        let cached = cached_limits(&[]);
        let (envelope, limits, _) = enforce_and_apply(cached, envelope);

        assert!(!limits.is_limited());
        assert!(envelope.is_empty());
    }

    #[test]
    fn test_transaction_span_counts_without_header_writes() {
        for (body, header, declared_spans, spans) in [
            (r#"{"spans":[{},null,1]}"#, None, None, 3),
            (r#"{"spans":[],"spans":[{}]}"#, None, None, 0),
            (r#"{"spans":null}"#, None, None, 0),
            (r#"{}"#, None, None, 0),
            (r#"{"spans":[{}]}"#, Some("0"), Some(0), 0),
            (r#"{"spans":[{}]}"#, Some("12"), Some(12), 12),
            (r#"{"spans":[{}]}"#, Some("null"), None, 1),
            (r#"{"spans":[{}]}"#, Some(r#""invalid""#), None, 1),
            (r#"{"spans":[{}]}"#, Some("-1"), None, 1),
            (r#"{"spans":[{}]}"#, Some("4294967296"), None, 1),
        ] {
            let header = header.map_or(String::new(), |value| format!(r#", "span_count":{value}"#));
            let bytes = format!("{{\"type\":\"transaction\"{header}}}\n{body}\n");
            let (transaction, _) = Item::parse(bytes.into()).unwrap();
            // Summarizing counts only declared spans; payload parsing belongs to rejection.
            let summary = EnvelopeSummary::compute_items([&transaction]);
            assert_eq!(
                summary.span_quantity,
                1 + declared_spans.unwrap_or(0) as usize
            );
            let Item::Transaction(transaction) = transaction else {
                panic!("expected a transaction");
            };
            assert_eq!(transaction.count_embedded_spans(), spans);
            assert_eq!(transaction.span_count(), declared_spans);

            // Count each rejected transaction, including repeated items without count headers.
            let mut envelope = envelope![];
            envelope.add_item(transaction.clone());
            envelope.add_item(transaction.clone());
            let (envelope, _, outcomes) =
                enforce_and_apply(cached_limits(&[DataCategory::Transaction]), envelope);
            assert!(envelope.is_empty());
            assert_eq!(
                outcomes,
                BTreeMap::from([
                    (DataCategory::Transaction, 1),
                    (DataCategory::TransactionIndexed, 1),
                    (DataCategory::Span, 2 * (1 + spans)),
                    (DataCategory::SpanIndexed, 2 * (1 + spans)),
                ])
            );

            // An error event selects the envelope's event category, so a transaction limit leaves this
            // transaction intact. Its missing header must stay missing even with that limit.
            let mut original = envelope![Event];
            original.add_item(transaction);
            let (kept, _, outcomes) = enforce_and_apply(
                cached_limits(&[DataCategory::Transaction]),
                original.clone(),
            );
            assert_eq!(kept.to_vec().unwrap(), original.to_vec().unwrap());
            assert!(outcomes.is_empty());
        }
    }

    #[test]
    fn test_metrics_return_namespace_backoff_without_discarding_items() {
        use relay_base_schema::metrics::MetricNamespace;

        let mut limit = rate_limit(DataCategory::MetricBucket);
        limit.namespaces = smallvec![MetricNamespace::Transactions, MetricNamespace::Spans];
        let mut cached = RateLimits::new();
        cached.add(limit);
        for already_limited in [false, true] {
            let mut original = envelope![MetricBuckets];
            let metric = original.items_mut().next().unwrap();
            metric.data_mut().set_rate_limited(already_limited);
            metric.data_mut().set_source_quantities(SourceQuantities {
                transactions: 2,
                spans: 3,
                buckets: 4,
            });
            let (kept, client_rate_limits, outcomes) =
                enforce_and_apply(cached.clone(), original.clone());
            assert_eq!(kept.to_vec().unwrap(), original.to_vec().unwrap());
            assert_eq!(
                kept.items().next().unwrap().data().rate_limited(),
                already_limited
            );
            assert_eq!(
                kept.items().next().unwrap().data().source_quantities(),
                original.items().next().unwrap().data().source_quantities(),
            );
            assert!(outcomes.is_empty());
            assert_eq!(
                crate::utils::format_rate_limits(&client_rate_limits),
                crate::utils::format_rate_limits(&cached),
            );
        }
    }

    #[test]
    fn test_error_and_user_report_outcomes() {
        let error_outcome = Outcome::RateLimited(Some(ReasonCode::new("error_quota")));
        let feedback_outcome = Outcome::RateLimited(Some(ReasonCode::new("feedback_quota")));
        for error_blocked in [false, true] {
            for feedback_blocked in [false, true] {
                let (mut envelope, mut outcomes) =
                    Managed::for_test(envelope![Event, UserReport]).build();
                let mut cached = RateLimits::new();
                for (category, blocked, reason) in [
                    (DataCategory::Error, error_blocked, "error_quota"),
                    (
                        DataCategory::UserReportV2,
                        feedback_blocked,
                        "feedback_quota",
                    ),
                ] {
                    if blocked {
                        let mut limit = rate_limit(category);
                        limit.reason_code = Some(ReasonCode::new(reason));
                        cached.add(limit);
                    }
                }
                enforce_rate_limits(&mut envelope, &cached, None);
                assert_eq!(
                    envelope
                        .items()
                        .map(|item| item.ty().clone())
                        .collect::<Vec<_>>(),
                    match (error_blocked, feedback_blocked) {
                        (true, _) => vec![],
                        (false, true) => vec![ItemType::Event],
                        (false, false) => vec![ItemType::Event, ItemType::UserReport],
                    }
                );
                if error_blocked {
                    outcomes.assert_outcome(&error_outcome, DataCategory::Error, 1);
                }
                if error_blocked || feedback_blocked {
                    let outcome = if error_blocked {
                        &error_outcome
                    } else {
                        &feedback_outcome
                    };
                    outcomes.assert_outcome(outcome, DataCategory::UserReportV2, 1);
                }
                envelope.accept(drop);
                outcomes.assert_no_outcomes();
            }
        }
    }

    #[test]
    fn test_user_report_with_item_bundle_header() {
        // Attachment headers do not change a feedback item's category or quantity.
        let mut original = envelope![UserReport];
        original
            .items_mut()
            .next()
            .unwrap()
            .data_mut()
            .set_test_header(
                crate::envelope::ItemHeaderKey::AttachmentType,
                Some(AttachmentType::ItemBundle),
            );
        assert_eq!(EnvelopeSummary::compute(&original).user_report_quantity, 1);

        let (kept, limits, outcomes) =
            enforce_and_apply(cached_limits(&[DataCategory::UserReportV2]), original);
        assert!(kept.is_empty());
        assert!(limits.is_limited());
        assert_eq!(outcomes, BTreeMap::from([(DataCategory::UserReportV2, 1)]));
    }

    #[test]
    fn test_user_report_with_item_bundle_header_counts_when_parent_rejected() {
        let mut envelope = envelope![Event, UserReport];
        envelope
            .items_mut()
            .nth(1)
            .unwrap()
            .data_mut()
            .set_test_header(
                crate::envelope::ItemHeaderKey::AttachmentType,
                Some(AttachmentType::ItemBundle),
            );

        let (kept, _, outcomes) =
            enforce_and_apply(cached_limits(&[DataCategory::Error]), envelope);
        assert!(kept.is_empty());
        assert_eq!(
            outcomes,
            BTreeMap::from([(DataCategory::Error, 1), (DataCategory::UserReportV2, 1),])
        );
    }

    #[test]
    fn test_item_bundle_has_no_individual_attachment_quantity() {
        let original = envelope![Attachment::ItemBundle];
        let (kept, limits, outcomes) = enforce_and_apply(
            cached_limits(&[DataCategory::Attachment, DataCategory::AttachmentItem]),
            original.clone(),
        );
        assert_eq!(kept.to_vec().unwrap(), original.to_vec().unwrap());
        assert!(limits.is_empty());
        assert!(outcomes.is_empty());

        let (kept, _, outcomes) =
            enforce_and_apply(cached_limits(&[DataCategory::Error]), original);
        assert!(kept.is_empty());
        assert_eq!(outcomes, BTreeMap::from([(DataCategory::Error, 1)]));
    }

    #[test]
    fn test_enforce_counts_implicit_event_once() {
        for denied_categories in [
            &[][..],
            &[DataCategory::Error][..],
            &[DataCategory::Attachment][..],
        ] {
            let envelope = envelope![Attachment::Minidump, Attachment::Minidump];
            let cached = cached_limits(denied_categories);
            let (envelope, _, outcomes) = enforce_and_apply(cached, envelope);

            let error_blocked = denied_categories.contains(&DataCategory::Error);
            let attachments_blocked = denied_categories.contains(&DataCategory::Attachment);
            assert_eq!(envelope.len(), if error_blocked { 0 } else { 2 });
            let mut expected = BTreeMap::new();
            if error_blocked || attachments_blocked {
                expected.insert(DataCategory::Attachment, 20);
                expected.insert(DataCategory::AttachmentItem, 2);
            }
            if error_blocked {
                expected.insert(DataCategory::Error, 1);
            }
            assert_eq!(outcomes, expected);
            assert!(
                envelope
                    .items()
                    .all(|item| item.data().rate_limited() == attachments_blocked)
            );
        }
    }

    #[test]
    fn test_event_rejection_preserves_independent_items() {
        for item_type in [ItemType::ReplayEvent, ItemType::Span] {
            let mut envelope = envelope![Event];
            envelope.add_item(Item::new(item_type.clone()));
            let (mut envelope, mut outcomes) = Managed::for_test(envelope).build();
            enforce_rate_limits(&mut envelope, &cached_limits(&[DataCategory::Error]), None);
            outcomes.assert_outcome(&Outcome::RateLimited(None), DataCategory::Error, 1);
            assert_eq!(envelope.len(), 1);
            assert_eq!(envelope.items().next().unwrap().ty(), &item_type);
            envelope.accept(drop);
            outcomes.assert_no_outcomes();
        }
    }

    #[test]
    fn test_span_and_trace_crash_attachments_do_not_create_events() {
        for attachment_type in [
            AttachmentType::Minidump,
            AttachmentType::AppleCrashReport,
            AttachmentType::EventPayload,
            AttachmentType::Prosperodump,
            AttachmentType::Breadcrumbs,
            AttachmentType::NvGpuDump,
            AttachmentType::NvCudaDump,
            AttachmentType::ItemBundle,
        ] {
            for parent in [Some(ParentId::SpanId(None)), None] {
                let mut attachment = trace_attachment_item(10, parent);
                attachment.set_attachment_type(attachment_type);
                assert!(!attachment.carries_event_payload());

                let mut original = envelope![UserReport, FormData, Session, Profile];
                original.add_item(attachment);
                assert_eq!(EnvelopeSummary::compute(&original).event_category, None);

                for denied in [
                    DataCategory::Error,
                    DataCategory::Attachment,
                    DataCategory::AttachmentItem,
                ] {
                    let (kept, limits, outcomes) =
                        enforce_and_apply(cached_limits(&[denied]), original.clone());
                    let attachment_limited = denied != DataCategory::Error;
                    assert_eq!(kept.len(), if attachment_limited { 4 } else { 5 });
                    assert!(limits.is_empty());
                    let expected = if attachment_limited {
                        BTreeMap::from([
                            (DataCategory::Attachment, 10),
                            (DataCategory::AttachmentItem, 1),
                        ])
                    } else {
                        BTreeMap::new()
                    };
                    assert_eq!(outcomes, expected);
                }
            }
        }
    }

    #[test]
    fn test_event_category_survives_removable_crash_attachments() {
        // Span and trace crash attachments must not change the direct event's category.
        for (ty, category) in [
            (ItemType::Event, DataCategory::Error),
            (ItemType::Transaction, DataCategory::Transaction),
            (ItemType::Security, DataCategory::Security),
            (ItemType::UserReportV2, DataCategory::UserReportV2),
        ] {
            for reverse in [false, true] {
                let mut original = envelope![];
                let mut span_crash = trace_attachment_item(10, Some(ParentId::SpanId(None)));
                span_crash.set_attachment_type(AttachmentType::Minidump);
                let mut trace_crash = trace_attachment_item(10, None);
                trace_crash.set_attachment_type(AttachmentType::Minidump);
                let mut event = Item::new(ty.clone());
                event.data_mut().set_payload(ContentType::Json, "{}");
                if let Item::Transaction(transaction) = &mut event {
                    transaction.set_span_count(Some(0));
                }
                let mut items = vec![span_crash.into(), event, trace_crash.into()];
                if reverse {
                    items.reverse();
                }
                for item in items {
                    original.add_item(item);
                }

                assert_eq!(
                    EnvelopeSummary::compute(&original).event_category,
                    Some(category)
                );
                for (denied, retained, rejected_attachments) in [
                    (&[][..], 3, 0),
                    (&[DataCategory::Span][..], 2, 1),
                    (&[DataCategory::Attachment][..], 1, 2),
                    (&[DataCategory::AttachmentItem][..], 1, 2),
                    (&[DataCategory::Span, DataCategory::Attachment][..], 1, 2),
                    (
                        &[DataCategory::Span, DataCategory::AttachmentItem][..],
                        1,
                        2,
                    ),
                    (
                        &[DataCategory::Attachment, DataCategory::AttachmentItem][..],
                        1,
                        2,
                    ),
                    (
                        &[
                            DataCategory::Span,
                            DataCategory::Attachment,
                            DataCategory::AttachmentItem,
                        ][..],
                        1,
                        2,
                    ),
                ] {
                    let (kept, _, outcomes) =
                        enforce_and_apply(cached_limits(denied), original.clone());
                    assert_eq!(kept.len(), retained);
                    assert!(kept.items().any(|item| item.ty() == &ty));
                    assert_eq!(
                        EnvelopeSummary::compute(&kept).event_category,
                        Some(category)
                    );
                    let expected = if rejected_attachments == 0 {
                        BTreeMap::new()
                    } else {
                        BTreeMap::from([
                            (DataCategory::Attachment, 10 * rejected_attachments),
                            (DataCategory::AttachmentItem, rejected_attachments),
                        ])
                    };
                    assert_eq!(outcomes, expected);
                }

                // Check the selected category's own quota too, including its indexed accounting.
                let (kept, limits, outcomes) =
                    enforce_and_apply(cached_limits(&[category]), original.clone());
                // Span attachments remain independent; trace attachments are rejected with the event.
                assert_eq!(kept.len(), 1);
                assert!(
                    matches!(kept.items().next(), Some(Item::Attachment(item)) if item.is_span_attachment())
                );
                assert!(limits.is_limited());
                let mut expected = BTreeMap::from([
                    (category, 1),
                    (DataCategory::Attachment, 10),
                    (DataCategory::AttachmentItem, 1),
                ]);
                if category == DataCategory::Transaction {
                    expected.extend([
                        (DataCategory::TransactionIndexed, 1),
                        (DataCategory::Span, 1),
                        (DataCategory::SpanIndexed, 1),
                    ]);
                }
                assert_eq!(outcomes, expected);

                // A preceding crash attachment must not make a non-error event use error quotas.
                if category != DataCategory::Error {
                    let (kept, limits, outcomes) =
                        enforce_and_apply(cached_limits(&[DataCategory::Error]), original.clone());
                    assert_eq!(kept.to_vec().unwrap(), original.to_vec().unwrap());
                    assert!(limits.is_empty());
                    assert!(outcomes.is_empty());
                }
            }
        }
    }

    #[test]
    fn test_enforce_limit_error_event() {
        let envelope = envelope![Event];

        let cached = cached_limits(&[DataCategory::Error]);
        let (envelope, limits, _) = enforce_and_apply(cached, envelope);

        assert!(limits.is_limited());
        assert!(envelope.is_empty());
    }

    #[test]
    fn test_enforce_limit_error_with_attachments() {
        let envelope = envelope![Event, Attachment];

        let cached = cached_limits(&[DataCategory::Error]);
        let (envelope, limits, _) = enforce_and_apply(cached, envelope);

        assert!(limits.is_limited());
        assert!(envelope.is_empty());
    }

    #[test]
    fn test_enforce_limit_minidump() {
        let envelope = envelope![Attachment::Minidump];

        let cached = cached_limits(&[DataCategory::Error]);
        let (envelope, limits, _) = enforce_and_apply(cached, envelope);

        assert!(limits.is_limited());
        assert!(envelope.is_empty());
    }

    #[test]
    fn test_enforce_limit_attachments() {
        for subtype in [
            AttachmentType::Attachment,
            AttachmentType::Flamegraph,
            AttachmentType::CompiledShader,
        ] {
            let mut envelope = envelope![Attachment::Minidump];
            let mut attachment = AttachmentItem::new();
            attachment
                .data_mut()
                .set_payload(ContentType::OctetStream, "0123456789");
            attachment.set_attachment_type(subtype);
            envelope.add_item(attachment);

            let cached = cached_limits(&[DataCategory::Attachment]);
            let (envelope, limits, _) = enforce_and_apply(cached, envelope);

            // Attachments would be limited, but crash reports create events and are thus allowed.
            assert!(limits.is_limited());
            assert_eq!(envelope.len(), 1);
        }
    }

    #[test]
    fn test_enforce_item_bundle_with_attachment_limit() {
        let mut envelope = envelope![Attachment::ItemBundle, Attachment];
        envelope.items_mut().next().unwrap().data_mut().set_payload(
            ContentType::OctetStream,
            &include_bytes!("../../../../tests/integration/fixtures/native/item_bundle_plain.dat")
                [..],
        );

        let cached = cached_limits(&[DataCategory::Attachment]);
        let (envelope, limits, outcomes) = enforce_and_apply(cached, envelope);

        // The item bundle carries the crash event and is expanded during processing;
        // it is not itself a billable attachment. Only the ordinary attachment is rejected.
        assert!(limits.is_limited());
        assert_eq!(envelope.len(), 1);
        let Some(Item::Attachment(attachment)) = envelope.items().next() else {
            panic!("expected an attachment");
        };
        assert_eq!(attachment.attachment_type(), AttachmentType::ItemBundle);
        assert_eq!(
            outcomes,
            BTreeMap::from([
                (DataCategory::Attachment, 10),
                (DataCategory::AttachmentItem, 1),
            ])
        );
    }

    #[test]
    fn test_enforce_item_bundle_parent_error_limit() {
        let envelope = envelope![Event, Attachment::ItemBundle, Attachment];
        let cached = cached_limits(&[DataCategory::Error]);
        let (envelope, limits, outcomes) = enforce_and_apply(cached, envelope);

        assert!(limits.is_limited());
        assert!(envelope.is_empty());
        // The event and item bundle represent one error. Only the ordinary attachment counts.
        assert_eq!(
            outcomes,
            BTreeMap::from([
                (DataCategory::Error, 1),
                (DataCategory::Attachment, 10),
                (DataCategory::AttachmentItem, 1),
            ])
        );
    }

    /// Limit stand-alone profiles.
    #[test]
    fn test_enforce_limit_profiles() {
        let envelope = envelope![Profile, Profile];

        let cached = cached_limits(&[DataCategory::Profile]);
        let (envelope, limits, outcomes) = enforce_and_apply(cached, envelope);

        assert!(limits.is_limited());
        assert_eq!(envelope.len(), 0);

        assert_eq!(
            outcomes,
            BTreeMap::from([
                (DataCategory::Profile, 2),
                (DataCategory::ProfileIndexed, 2)
            ])
        );
    }

    /// Limit profile chunks.
    #[test]
    fn test_enforce_limit_profile_chunks_no_profile_type() {
        // In this test we have profile chunks which have not yet been classified, which means they
        // should not be rate limited.
        let envelope = envelope![ProfileChunk, ProfileChunk];

        let cached = cached_limits(&[DataCategory::ProfileChunk]);
        let (envelope, limits, outcomes) = enforce_and_apply(cached, envelope);
        assert!(!limits.is_limited());
        assert_eq!(outcomes, BTreeMap::new());

        let cached = cached_limits(&[DataCategory::ProfileChunkUi]);
        let (envelope, limits, outcomes) = enforce_and_apply(cached, envelope);
        assert!(!limits.is_limited());
        assert_eq!(outcomes, BTreeMap::new());

        assert_eq!(envelope.len(), 2);
    }

    #[test]
    fn test_enforce_limit_profile_chunks() {
        for category in [DataCategory::ProfileChunkUi, DataCategory::ProfileChunk] {
            let mut envelope = envelope![];
            for platform in ["python", "javascript"] {
                let mut item = ProfileChunkItem::new();
                item.set_platform(platform.to_owned());
                envelope.add_item(item);
            }

            let (envelope, limits, outcomes) =
                enforce_and_apply(cached_limits(&[category]), envelope);

            assert!(limits.is_limited(), "{category:?}");
            assert_eq!(envelope.len(), 1, "{category:?}");
            assert_eq!(outcomes, BTreeMap::from([(category, 1)]), "{category:?}");
        }
    }

    /// Limit replays.
    #[test]
    fn test_enforce_limit_replays() {
        let envelope = envelope![ReplayEvent, ReplayRecording, ReplayVideo];

        let cached = cached_limits(&[DataCategory::Replay]);
        let (envelope, limits, outcomes) = enforce_and_apply(cached, envelope);

        assert!(limits.is_limited());
        assert_eq!(envelope.len(), 0);

        assert_eq!(outcomes, BTreeMap::from([(DataCategory::Replay, 3),]));
    }

    #[test]
    fn test_replay_limits_are_independent_of_event_limits() {
        for replay_types in [
            vec![ItemType::ReplayEvent, ItemType::ReplayRecording],
            vec![ItemType::ReplayRecording],
            vec![ItemType::ReplayVideo],
        ] {
            for event_blocked in [false, true] {
                for replay_blocked in [false, true] {
                    let mut original = envelope![Event];
                    for ty in &replay_types {
                        original.add_item(Item::new(ty.clone()));
                    }
                    let (mut envelope, mut outcomes) = Managed::for_test(original).build();
                    let mut cached = RateLimits::new();
                    for (category, blocked, reason) in [
                        (DataCategory::Error, event_blocked, "event_quota"),
                        (DataCategory::Replay, replay_blocked, "replay_quota"),
                    ] {
                        if blocked {
                            let mut limit = rate_limit(category);
                            limit.reason_code = Some(ReasonCode::new(reason));
                            cached.add(limit);
                        }
                    }

                    let limits = enforce_rate_limits(&mut envelope, &cached, None);
                    let mut expected = Vec::new();
                    if !event_blocked {
                        expected.push(ItemType::Event);
                    }
                    if !replay_blocked {
                        expected.extend(replay_types.iter().cloned());
                    }
                    assert_eq!(
                        envelope
                            .items()
                            .map(|item| item.ty().clone())
                            .collect::<Vec<_>>(),
                        expected
                    );
                    assert_eq!(
                        limits.iter().count(),
                        usize::from(event_blocked) + usize::from(replay_blocked)
                    );
                    if event_blocked {
                        outcomes.assert_outcome(
                            &Outcome::RateLimited(Some(ReasonCode::new("event_quota"))),
                            DataCategory::Error,
                            1,
                        );
                    }
                    if replay_blocked {
                        outcomes.assert_outcome(
                            &Outcome::RateLimited(Some(ReasonCode::new("replay_quota"))),
                            DataCategory::Replay,
                            replay_types.len() as u64,
                        );
                    }
                    envelope.accept(drop);
                    outcomes.assert_no_outcomes();
                }
            }
        }
    }

    /// Limit monitor checkins.
    #[test]
    fn test_enforce_limit_monitor_checkins() {
        let envelope = envelope![CheckIn];

        let cached = cached_limits(&[DataCategory::Monitor]);
        let (envelope, limits, outcomes) = enforce_and_apply(cached, envelope);

        assert!(limits.is_limited());
        assert_eq!(envelope.len(), 0);

        assert_eq!(outcomes, BTreeMap::from([(DataCategory::Monitor, 1)]))
    }

    #[test]
    fn test_enforce_pass_minidump() {
        let envelope = envelope![Attachment::Minidump];

        let cached = cached_limits(&[DataCategory::Attachment]);
        let (envelope, limits, _) = enforce_and_apply(cached, envelope);

        // If only crash report attachments are present, we don't emit a rate limit.
        assert!(!limits.is_limited());
        assert_eq!(envelope.len(), 1);
    }

    #[test]
    fn test_enforce_skip_rate_limited() {
        let mut envelope = envelope![];

        let mut item = AttachmentItem::new();
        item.data_mut()
            .set_payload(ContentType::OctetStream, "0123456789");
        item.data_mut().set_rate_limited(true);
        envelope.add_item(item);

        let cached = cached_limits(&[DataCategory::Error]);
        let (envelope, limits, _) = enforce_and_apply(cached, envelope);

        assert!(!limits.is_limited()); // No new rate limits applied.
        assert_eq!(envelope.len(), 1); // The item was retained
    }

    #[test]
    fn test_enforce_skip_rate_limited_minidump() {
        let mut envelope = envelope![Attachment::Minidump, Attachment];
        envelope
            .items_mut()
            .next()
            .unwrap()
            .data_mut()
            .set_rate_limited(true);

        let cached = cached_limits(&[DataCategory::Attachment]);
        let (envelope, limits, outcomes) = enforce_and_apply(cached, envelope);

        assert!(limits.is_limited());
        assert_eq!(envelope.len(), 1);
        let Some(Item::Attachment(minidump)) = envelope.items().next() else {
            panic!("expected an attachment");
        };
        assert_eq!(minidump.attachment_type(), AttachmentType::Minidump);
        assert!(minidump.data().rate_limited());
        // A new attachment limit must not emit another outcome for the retained minidump.
        assert_eq!(
            outcomes,
            BTreeMap::from([
                (DataCategory::Attachment, 10),
                (DataCategory::AttachmentItem, 1),
            ])
        );
    }

    #[test]
    fn test_enforce_pass_sessions() {
        let envelope = envelope![Session, Sessions, Session];

        let cached = cached_limits(&[DataCategory::Error]);
        let (envelope, limits, _) = enforce_and_apply(cached, envelope);

        assert!(!limits.is_limited());
        assert_eq!(envelope.len(), 3);
    }

    #[test]
    fn test_enforce_limit_sessions() {
        let envelope = envelope![Session, Sessions, Event];

        let cached = cached_limits(&[DataCategory::Session]);
        let (envelope, limits, outcomes) = enforce_and_apply(cached, envelope);

        assert!(limits.is_limited());
        assert_eq!(envelope.len(), 1);
        assert!(outcomes.is_empty());
    }

    #[test]
    fn test_enforce_aggregate_sessions_without_updates() {
        for limited in [false, true] {
            let original = envelope![Sessions, Event];
            let cached = cached_limits(if limited {
                &[DataCategory::Session]
            } else {
                &[]
            });
            let (kept, limits, outcomes) = enforce_and_apply(cached, original);

            let expected = if limited {
                vec![ItemType::Event]
            } else {
                vec![ItemType::Sessions, ItemType::Event]
            };
            assert_eq!(
                kept.items()
                    .map(|item| item.ty().clone())
                    .collect::<Vec<_>>(),
                expected
            );
            assert_eq!(limits.is_limited(), limited);
            assert!(outcomes.is_empty());
        }
    }

    #[test]
    #[cfg(feature = "processing")]
    fn test_enforce_limit_assumed_event() {
        let envelope = envelope![Transaction];

        let cached = cached_limits(&[DataCategory::Transaction]);
        let (envelope, limits, _) = enforce_and_apply(cached, envelope);

        assert!(limits.is_limited());
        assert!(envelope.is_empty());
    }

    #[test]
    #[cfg(feature = "processing")]
    fn test_enforce_limit_assumed_attachments() {
        let envelope = envelope![Event, Attachment, Attachment];

        let cached = cached_limits(&[DataCategory::Error]);
        let (envelope, limits, _) = enforce_and_apply(cached, envelope);

        assert!(limits.is_limited());
        assert!(envelope.is_empty());
    }

    #[test]
    fn test_enforce_transaction() {
        let envelope = envelope![Transaction];

        let cached = cached_limits(&[DataCategory::Transaction]);
        let (envelope, limits, outcomes) = enforce_and_apply(cached, envelope);

        assert!(limits.is_limited());

        assert!(envelope.is_empty());

        assert_eq!(
            outcomes,
            BTreeMap::from([
                (DataCategory::Transaction, 1),
                (DataCategory::TransactionIndexed, 1),
                (DataCategory::Span, 1),
                (DataCategory::SpanIndexed, 1),
            ])
        );
    }

    #[test]
    fn test_enforce_transaction_non_indexed() {
        let original = envelope![Transaction, Profile, Attachment];
        let (envelope, limits, outcomes) = enforce_and_apply(
            cached_limits(&[
                DataCategory::TransactionIndexed,
                DataCategory::ProfileIndexed,
                DataCategory::SpanIndexed,
            ]),
            original.clone(),
        );
        assert!(!limits.is_limited());
        assert!(outcomes.is_empty());
        assert_eq!(envelope.to_vec().unwrap(), original.to_vec().unwrap());
    }

    #[test]
    fn test_enforce_transaction_attachment_enforced() {
        let envelope = envelope![Transaction, Attachment];

        let cached = cached_limits(&[DataCategory::Transaction]);
        let (envelope, _, _) = enforce_and_apply(cached, envelope);

        assert!(envelope.is_empty());
    }

    #[test]
    fn test_enforce_transaction_profile_enforced() {
        let envelope = envelope![Transaction, Profile];

        let cached = cached_limits(&[DataCategory::Transaction]);
        let (envelope, _, outcomes) = enforce_and_apply(cached, envelope);

        assert!(envelope.is_empty());

        assert_eq!(
            outcomes,
            BTreeMap::from([
                (DataCategory::Transaction, 1),
                (DataCategory::TransactionIndexed, 1),
                (DataCategory::Profile, 1),
                (DataCategory::ProfileIndexed, 1),
                (DataCategory::Span, 1),
                (DataCategory::SpanIndexed, 1),
            ])
        );
    }

    #[test]
    fn test_standalone_profile_ignores_transaction_limit() {
        for (denied, remaining, client_limit_count, expected_outcomes) in [
            (
                vec![DataCategory::Transaction],
                vec![&ItemType::Profile],
                0,
                vec![],
            ),
            (
                vec![DataCategory::Transaction, DataCategory::Profile],
                vec![],
                1,
                vec![
                    (DataCategory::Profile, 1),
                    (DataCategory::ProfileIndexed, 1),
                ],
            ),
        ] {
            let mut original = envelope![Profile];
            let Item::Profile(profile) = original.items_mut().next().unwrap() else {
                panic!("expected a profile");
            };
            profile.set_sampled(false);
            let (kept, limits, outcomes) = enforce_and_apply(cached_limits(&denied), original);

            assert_eq!(kept.items().map(Item::ty).collect::<Vec<_>>(), remaining);
            assert_eq!(limits.iter().count(), client_limit_count);
            assert_eq!(outcomes, expected_outcomes.into_iter().collect());
        }
    }

    #[test]
    fn test_enforce_span() {
        let envelope = envelope![Span, Span];

        let cached = cached_limits(&[DataCategory::Span]);
        let (envelope, limits, outcomes) = enforce_and_apply(cached, envelope);

        assert!(limits.is_limited());
        assert!(envelope.is_empty());

        assert_eq!(
            outcomes,
            BTreeMap::from([(DataCategory::Span, 2), (DataCategory::SpanIndexed, 2)])
        );
    }

    #[test]
    fn test_transaction_limit_keeps_separate_spans() {
        for (denied, remaining, rejected_spans) in [
            (vec![DataCategory::Transaction], vec![&ItemType::Span], 3),
            (
                vec![DataCategory::Transaction, DataCategory::Span],
                vec![],
                4,
            ),
        ] {
            let mut original = envelope![Transaction, Span];
            let Item::Transaction(transaction) = original.items_mut().next().unwrap() else {
                panic!("expected a transaction");
            };
            transaction.set_span_count(Some(2));
            let (kept, limits, outcomes) = enforce_and_apply(cached_limits(&denied), original);

            assert_eq!(kept.items().map(Item::ty).collect::<Vec<_>>(), remaining);
            assert_eq!(limits.iter().count(), denied.len());
            assert_eq!(
                outcomes,
                BTreeMap::from([
                    (DataCategory::Transaction, 1),
                    (DataCategory::TransactionIndexed, 1),
                    (DataCategory::Span, rejected_spans),
                    (DataCategory::SpanIndexed, rejected_spans),
                ]),
            );
        }
    }

    #[test]
    fn test_event_rejection_does_not_skip_standalone_span_limits() {
        for (event_type, event_category) in [
            (ItemType::Event, DataCategory::Error),
            (ItemType::Security, DataCategory::Security),
            (ItemType::UserReportV2, DataCategory::UserReportV2),
        ] {
            let mut original = envelope![Span];
            original.add_item(Item::new(event_type));
            let (mut envelope, mut outcomes) = Managed::for_test(original).build();
            let mut cached = RateLimits::new();
            for (category, reason) in [
                (event_category, "event_quota"),
                (DataCategory::Span, "span_quota"),
            ] {
                let mut limit = rate_limit(category);
                limit.reason_code = Some(ReasonCode::new(reason));
                cached.add(limit);
            }

            let client_limits = enforce_rate_limits(&mut envelope, &cached, None);

            assert!(envelope.is_empty());
            assert_eq!(client_limits.iter().count(), 2);
            outcomes.assert_outcome(
                &Outcome::RateLimited(Some(ReasonCode::new("event_quota"))),
                event_category,
                1,
            );
            for category in [DataCategory::Span, DataCategory::SpanIndexed] {
                outcomes.assert_outcome(
                    &Outcome::RateLimited(Some(ReasonCode::new("span_quota"))),
                    category,
                    1,
                );
            }
            envelope.accept(drop);
            outcomes.assert_no_outcomes();
        }
    }

    #[test]
    fn test_enforce_span_no_indexing_quota() {
        let envelope = envelope![Span, Span];

        let cached = cached_limits(&[DataCategory::SpanIndexed]);
        let (envelope, limits, outcomes) = enforce_and_apply(cached, envelope);

        assert!(!limits.is_limited());
        assert_eq!(envelope.len(), 2);

        assert_eq!(outcomes, BTreeMap::new());
    }

    #[test]
    fn test_enforce_limit_logs() {
        for category in [DataCategory::LogItem, DataCategory::LogByte] {
            let envelope = envelope![Log, Log];
            let (envelope, limits, outcomes) =
                enforce_and_apply(cached_limits(&[category]), envelope);

            assert!(limits.is_limited(), "{category:?}");
            assert!(envelope.is_empty(), "{category:?}");
            assert_eq!(
                outcomes,
                BTreeMap::from([(DataCategory::LogItem, 2), (DataCategory::LogByte, 20)]),
                "{category:?}"
            );
        }
    }

    #[test]
    fn test_container_counts_and_byte_quota_fallback() {
        for (ty, count_category, byte_category) in [
            (ItemType::Log, DataCategory::LogItem, DataCategory::LogByte),
            (
                ItemType::TraceMetric,
                DataCategory::TraceMetric,
                DataCategory::TraceMetricByte,
            ),
        ] {
            for count in [0, 3] {
                for limited_category in [count_category, byte_category] {
                    let mut envelope = envelope![];
                    let mut item = Item::new(ty.clone());
                    item.data_mut().set_payload(ContentType::Json, "0123456789");
                    item.data_mut()
                        .set_test_header(crate::envelope::ItemHeaderKey::ItemCount, Some(count));
                    envelope.add_item(item);
                    let (envelope, limits, outcomes) =
                        enforce_and_apply(cached_limits(&[limited_category]), envelope);

                    // An empty container has no count to reject, but still has billable bytes.
                    let rejected = count > 0 || limited_category == byte_category;
                    assert_eq!(envelope.is_empty(), rejected);
                    assert_eq!(limits.is_limited(), rejected);
                    let mut expected = BTreeMap::new();
                    if rejected {
                        expected.insert(byte_category, 10);
                        if count > 0 {
                            expected.insert(count_category, count as usize);
                        }
                    }
                    assert_eq!(outcomes, expected);
                }
            }
        }
    }

    #[test]
    fn test_integration_items_use_native_limits() {
        use crate::integrations::{
            ErrorsIntegration, LogsIntegration, OtelFormat, SpansIntegration,
        };

        for (integration, category, expected) in [
            (
                Integration::Errors(ErrorsIntegration::Unreal),
                DataCategory::Error,
                vec![(DataCategory::Error, 1)],
            ),
            (
                Integration::Logs(LogsIntegration::Nel),
                DataCategory::LogByte,
                vec![(DataCategory::LogItem, 1), (DataCategory::LogByte, 10)],
            ),
            (
                Integration::Logs(LogsIntegration::BrowserReport),
                DataCategory::LogByte,
                vec![(DataCategory::LogItem, 1), (DataCategory::LogByte, 10)],
            ),
            (
                Integration::Spans(SpansIntegration::OtelV1 {
                    format: OtelFormat::Json,
                }),
                DataCategory::Span,
                vec![(DataCategory::Span, 1), (DataCategory::SpanIndexed, 1)],
            ),
        ] {
            let mut envelope = envelope![Integration];
            envelope
                .items_mut()
                .next()
                .unwrap()
                .data_mut()
                .set_payload(ContentType::Integration(integration), "0123456789");
            let (envelope, limits, outcomes) =
                enforce_and_apply(cached_limits(&[category]), envelope);
            assert!(envelope.is_empty());
            assert!(limits.is_limited());
            assert_eq!(outcomes, expected.into_iter().collect());
        }
    }

    #[test]
    fn test_unreal_integration_with_event_counts_one_logical_error() {
        let mut envelope = envelope![Event];
        let mut item = IntegrationItem::new();
        item.data_mut().set_payload(
            ContentType::Integration(Integration::Errors(ErrorsIntegration::Unreal)),
            "unreal report",
        );
        envelope.add_item(item);

        let (dropped, limits, outcomes) =
            enforce_and_apply(cached_limits(&[DataCategory::Error]), envelope);
        assert!(dropped.is_empty());
        assert!(limits.is_limited());
        assert_eq!(outcomes, BTreeMap::from([(DataCategory::Error, 1)]));
    }

    #[test]
    fn test_rejected_source_quantities_are_total_only() {
        for already_limited in [false, true] {
            let mut envelope = envelope![Span, Span];
            let item = envelope.items_mut().next().unwrap();
            item.data_mut().set_source_quantities(SourceQuantities {
                transactions: 2,
                spans: 3,
                buckets: 4,
            });
            item.data_mut().set_rate_limited(already_limited);
            let (envelope, _, outcomes) =
                enforce_and_apply(cached_limits(&[DataCategory::Span]), envelope);
            assert!(envelope.is_empty());
            assert_eq!(
                outcomes,
                if already_limited {
                    BTreeMap::from([(DataCategory::Span, 1), (DataCategory::SpanIndexed, 1)])
                } else {
                    // Two raw spans plus three source spans; only the raw spans are indexed.
                    BTreeMap::from([
                        (DataCategory::Transaction, 2),
                        (DataCategory::Span, 5),
                        (DataCategory::SpanIndexed, 2),
                    ])
                },
            );
        }
    }

    #[test]
    fn test_enforce_standalone_span_attachment() {
        let test_cases = &[
            RateLimitTestCase {
                name: "span_limit",
                denied_categories: &[DataCategory::Span],
                expect_attachment_limit_active: true,
                expected_outcomes: &[
                    (DataCategory::Attachment, 7),
                    (DataCategory::AttachmentItem, 1),
                ],
            },
            RateLimitTestCase {
                name: "span_indexed_limit",
                denied_categories: &[DataCategory::SpanIndexed],
                expect_attachment_limit_active: false,
                expected_outcomes: &[],
            },
            RateLimitTestCase {
                name: "attachment_limit",
                denied_categories: &[DataCategory::Attachment],
                expect_attachment_limit_active: true,
                expected_outcomes: &[
                    (DataCategory::Attachment, 7),
                    (DataCategory::AttachmentItem, 1),
                ],
            },
            RateLimitTestCase {
                name: "attachment_indexed_limit",
                denied_categories: &[DataCategory::AttachmentItem],
                expect_attachment_limit_active: true,
                expected_outcomes: &[
                    (DataCategory::Attachment, 7),
                    (DataCategory::AttachmentItem, 1),
                ],
            },
            RateLimitTestCase {
                name: "transaction_limit",
                denied_categories: &[DataCategory::Transaction],
                expect_attachment_limit_active: false,
                expected_outcomes: &[],
            },
            RateLimitTestCase {
                name: "error_limit",
                denied_categories: &[DataCategory::Error],
                expect_attachment_limit_active: false,
                expected_outcomes: &[],
            },
            RateLimitTestCase {
                name: "no_limits",
                denied_categories: &[],
                expect_attachment_limit_active: false,
                expected_outcomes: &[],
            },
        ];

        for RateLimitTestCase {
            name,
            denied_categories,
            expect_attachment_limit_active,
            expected_outcomes,
        } in test_cases
        {
            let mut envelope = envelope![];
            envelope.add_item(trace_attachment_item(7, Some(ParentId::SpanId(None))));

            let cached = cached_limits(denied_categories);
            let (envelope, _, outcomes) = enforce_and_apply(cached, envelope);

            assert_eq!(
                envelope
                    .items()
                    .all(|item| item.ty() != &ItemType::Attachment),
                *expect_attachment_limit_active,
                "{name}: span_attachment limit mismatch"
            );

            assert_eq!(
                outcomes,
                expected_outcomes
                    .iter()
                    .copied()
                    .collect::<BTreeMap<_, _>>(),
                "{name}: outcome mismatch"
            );
        }
    }

    #[test]
    fn test_enforce_span_with_span_attachment() {
        let test_cases = &[
            RateLimitTestCase {
                name: "span_limit",
                denied_categories: &[DataCategory::Span, DataCategory::Attachment], // Attachment here has no effect
                expect_attachment_limit_active: true,
                expected_outcomes: &[
                    (DataCategory::Attachment, 7),
                    (DataCategory::AttachmentItem, 1),
                    (DataCategory::Span, 1),
                    (DataCategory::SpanIndexed, 1),
                ],
            },
            RateLimitTestCase {
                name: "span_indexed_limit",
                denied_categories: &[DataCategory::SpanIndexed, DataCategory::Attachment],
                expect_attachment_limit_active: true,
                expected_outcomes: &[
                    (DataCategory::Attachment, 7),
                    (DataCategory::AttachmentItem, 1),
                ],
            },
            RateLimitTestCase {
                name: "attachment_limit",
                denied_categories: &[DataCategory::Attachment],
                expect_attachment_limit_active: true,
                expected_outcomes: &[
                    (DataCategory::Attachment, 7),
                    (DataCategory::AttachmentItem, 1),
                ],
            },
            RateLimitTestCase {
                name: "attachment_indexed_limit",
                denied_categories: &[DataCategory::AttachmentItem],
                expect_attachment_limit_active: true,
                expected_outcomes: &[
                    (DataCategory::Attachment, 7),
                    (DataCategory::AttachmentItem, 1),
                ],
            },
            RateLimitTestCase {
                name: "transaction_limit",
                denied_categories: &[DataCategory::Transaction],
                expect_attachment_limit_active: false,
                expected_outcomes: &[],
            },
            RateLimitTestCase {
                name: "error_limit",
                denied_categories: &[DataCategory::Error],
                expect_attachment_limit_active: false,
                expected_outcomes: &[],
            },
            RateLimitTestCase {
                name: "no_limits",
                denied_categories: &[],
                expect_attachment_limit_active: false,
                expected_outcomes: &[],
            },
        ];

        for RateLimitTestCase {
            name,
            denied_categories,
            expect_attachment_limit_active,
            expected_outcomes,
        } in test_cases
        {
            let mut envelope = envelope![Span];
            envelope.add_item(trace_attachment_item(7, Some(ParentId::SpanId(None))));

            let cached = cached_limits(denied_categories);
            let (envelope, _, outcomes) = enforce_and_apply(cached, envelope);

            assert_eq!(
                envelope
                    .items()
                    .all(|item| item.ty() != &ItemType::Attachment),
                *expect_attachment_limit_active,
                "{name}: span_attachment limit mismatch"
            );

            assert_eq!(
                outcomes,
                expected_outcomes
                    .iter()
                    .copied()
                    .collect::<BTreeMap<_, _>>(),
                "{name}: outcome mismatch"
            );
        }
    }

    #[test]
    fn test_enforce_transaction_span_attachment() {
        let test_cases = &[
            RateLimitTestCase {
                name: "transaction_limit",
                denied_categories: &[DataCategory::Transaction],
                expect_attachment_limit_active: false,
                expected_outcomes: &[
                    (DataCategory::Transaction, 1),
                    (DataCategory::TransactionIndexed, 1),
                    (DataCategory::Span, 1),
                    (DataCategory::SpanIndexed, 1),
                ],
            },
            RateLimitTestCase {
                name: "error_limit",
                denied_categories: &[DataCategory::Error],
                expect_attachment_limit_active: false,
                expected_outcomes: &[],
            },
            RateLimitTestCase {
                name: "no_limits",
                denied_categories: &[],
                expect_attachment_limit_active: false,
                expected_outcomes: &[],
            },
        ];

        for RateLimitTestCase {
            name,
            denied_categories,
            expect_attachment_limit_active,
            expected_outcomes,
        } in test_cases
        {
            let mut envelope = envelope![Transaction];
            envelope.add_item(trace_attachment_item(7, Some(ParentId::SpanId(None))));

            let cached = cached_limits(denied_categories);
            let (envelope, _, outcomes) = enforce_and_apply(cached, envelope);

            assert_eq!(
                envelope
                    .items()
                    .all(|item| item.ty() != &ItemType::Attachment),
                *expect_attachment_limit_active,
                "{name}: span_attachment limit mismatch"
            );

            assert_eq!(
                outcomes,
                expected_outcomes
                    .iter()
                    .copied()
                    .collect::<BTreeMap<_, _>>(),
                "{name}: outcome mismatch"
            );
        }
    }

    #[test]
    fn test_event_limit_keeps_separate_span_attachments() {
        for (denied, remaining, expected_outcomes) in [
            (
                vec![DataCategory::Error],
                vec![&ItemType::Span, &ItemType::Attachment],
                vec![(DataCategory::Error, 1)],
            ),
            (
                vec![DataCategory::Error, DataCategory::Span],
                vec![],
                vec![
                    (DataCategory::Error, 1),
                    (DataCategory::Span, 1),
                    (DataCategory::SpanIndexed, 1),
                    (DataCategory::Attachment, 7),
                    (DataCategory::AttachmentItem, 1),
                ],
            ),
            (
                vec![DataCategory::Error, DataCategory::Attachment],
                vec![&ItemType::Span],
                vec![
                    (DataCategory::Error, 1),
                    (DataCategory::Attachment, 7),
                    (DataCategory::AttachmentItem, 1),
                ],
            ),
        ] {
            let mut original = envelope![Event, Span];
            original.add_item(trace_attachment_item(7, Some(ParentId::SpanId(None))));
            let (kept, _, outcomes) = enforce_and_apply(cached_limits(&denied), original);

            assert_eq!(kept.items().map(Item::ty).collect::<Vec<_>>(), remaining);
            assert_eq!(outcomes, expected_outcomes.into_iter().collect());
        }
    }

    #[test]
    fn test_enforce_standalone_trace_attachment() {
        let test_cases = &[
            RateLimitTestCase {
                name: "attachment_limit",
                denied_categories: &[DataCategory::Attachment],
                expect_attachment_limit_active: true,
                expected_outcomes: &[
                    (DataCategory::Attachment, 7),
                    (DataCategory::AttachmentItem, 1),
                ],
            },
            RateLimitTestCase {
                name: "attachment_limit_and_attachment_item_limit",
                denied_categories: &[DataCategory::Attachment, DataCategory::AttachmentItem],
                expect_attachment_limit_active: true,
                expected_outcomes: &[
                    (DataCategory::Attachment, 7),
                    (DataCategory::AttachmentItem, 1),
                ],
            },
            RateLimitTestCase {
                name: "attachment_item_limit",
                denied_categories: &[DataCategory::AttachmentItem],
                expect_attachment_limit_active: true,
                expected_outcomes: &[
                    (DataCategory::Attachment, 7),
                    (DataCategory::AttachmentItem, 1),
                ],
            },
            RateLimitTestCase {
                name: "no_limits",
                denied_categories: &[],
                expect_attachment_limit_active: false,
                expected_outcomes: &[],
            },
        ];

        for RateLimitTestCase {
            name,
            denied_categories,
            expect_attachment_limit_active,
            expected_outcomes,
        } in test_cases
        {
            let mut envelope = envelope![];
            envelope.add_item(trace_attachment_item(7, None));

            let cached = cached_limits(denied_categories);
            let (envelope, _, outcomes) = enforce_and_apply(cached, envelope);

            assert_eq!(
                envelope
                    .items()
                    .all(|item| item.ty() != &ItemType::Attachment),
                *expect_attachment_limit_active,
                "{name}: trace_attachment limit mismatch"
            );

            assert_eq!(
                outcomes,
                expected_outcomes
                    .iter()
                    .copied()
                    .collect::<BTreeMap<_, _>>(),
                "{name}: outcome mismatch"
            );
        }
    }

    /// Builds a check-in item with optional environment and slug headers.
    fn check_in_item(dims: Option<(&str, &str)>) -> Item {
        let mut item = Item::new(ItemType::CheckIn);
        item.data_mut().set_payload(ContentType::Json, "{}");
        if let Some((environment, slug)) = dims {
            item.data_mut()
                .headers_mut()
                .set(ItemHeaderKey::Environment, environment.to_owned())
                .set(ItemHeaderKey::Slug, slug.to_owned());
        }
        item
    }

    /// A cached monitor rate limit keyed on a single slug.
    fn slug_limit(slug: &str, reason: &str) -> RateLimit {
        RateLimit {
            categories: [DataCategory::Monitor].into(),
            scope: RateLimitScope::Project(ProjectId::new(42)),
            reason_code: Some(ReasonCode::new(reason)),
            retry_after: RetryAfter::from_secs(60),
            namespaces: smallvec![],
            dimensions: DimensionMap::from([(Dimension::CheckInSlug, slug)]),
        }
    }

    /// A reject-all monitor quota grouped by slug.
    fn zero_slug_quota(reason: &str) -> Quota {
        Quota {
            id: None,
            categories: [DataCategory::Monitor].into(),
            scope: QuotaScope::Organization,
            scope_id: None,
            limit: Some(0),
            window: None,
            reason_code: Some(ReasonCode::new(reason)),
            namespace: None,
            group_by: Some(GroupBy {
                max_cardinality: 100,
                dimensions: std::sync::Arc::new(std::collections::BTreeSet::from([
                    Dimension::CheckInSlug,
                ])),
            }),
        }
    }

    fn check_in_envelope(version: u16, items: impl IntoIterator<Item = Item>) -> Box<Envelope> {
        let headers = format!(
            r#"{{"dsn":"https://e12d836b15bb49d7bbf99e64295d995b:@sentry.io/42","version":{version}}}"#
        );
        let mut envelope = Envelope::parse_bytes(headers.into()).unwrap();
        for item in items {
            envelope.add_item(item);
        }
        envelope
    }

    /// Emitted rate limit outcomes, keyed by reason code and category.
    type ReasonOutcomes = BTreeMap<(Option<String>, DataCategory), usize>;

    /// Like [`enforce_and_apply`], but with quotas and outcomes keyed by `(reason, category)`.
    fn enforce_dimensioned(
        cached: RateLimits,
        project_info: Option<&ProjectInfo>,
        envelope: Box<Envelope>,
    ) -> (Box<Envelope>, RateLimits, ReasonOutcomes) {
        let (outcome_aggregator, mut outcomes) = Addr::custom();
        let mut envelope = Managed::from_envelope(envelope, outcome_aggregator);
        let limits = enforce_rate_limits(&mut envelope, &cached, project_info);
        let envelope = envelope.accept(|envelope| envelope);
        let mut emitted = BTreeMap::new();
        while let Ok(outcome) = outcomes.try_recv() {
            let Outcome::RateLimited(reason) = outcome.outcome else {
                panic!("unexpected outcome {:?}", outcome.outcome);
            };
            let key = (reason.map(|r| r.as_str().to_owned()), outcome.category);
            *emitted.entry(key).or_insert(0) += outcome.quantity as usize;
        }
        (envelope, limits, emitted)
    }

    fn kept_slugs(envelope: &Envelope) -> Vec<Option<String>> {
        envelope
            .items()
            .map(|item| item.data().headers().get(ItemHeaderKey::Slug).clone())
            .collect()
    }

    #[test]
    fn test_dimensioned_limit_drops_only_matching_check_ins() {
        for version in [7, 8] {
            let mut cached = RateLimits::new();
            let triggered = slug_limit("cron1", "slug_quota");
            cached.add(triggered.clone());
            cached.add(slug_limit("cron3", "slug_quota"));

            let envelope = check_in_envelope(
                version,
                [
                    check_in_item(Some(("prod", "cron1"))),
                    check_in_item(Some(("prod", "cron2"))),
                ],
            );
            let info = ProjectInfo {
                config: ProjectConfig {
                    features: FeatureSet([Feature::DimensionedRateLimitHeader].into()),
                    ..Default::default()
                },
                ..Default::default()
            };
            let (envelope, client_limits, outcomes) =
                enforce_dimensioned(cached, Some(&info), envelope);

            // Enforcement and outcomes are independent of what the client can understand.
            assert_eq!(kept_slugs(&envelope), vec![Some("cron2".to_owned())]);
            assert_eq!(
                outcomes,
                BTreeMap::from([((Some("slug_quota".to_owned()), DataCategory::Monitor), 1)])
            );
            if version == 8 {
                assert_eq!(client_limits.iter().collect::<Vec<_>>(), [&triggered]);
            } else {
                assert!(client_limits.is_empty());
            }
        }
    }

    #[test]
    fn test_dimensioned_limit_keeps_check_in_without_dimensions() {
        let mut cached = RateLimits::new();
        cached.add(slug_limit("cron1", "slug_quota"));

        let envelope = check_in_envelope(8, [check_in_item(None)]);
        let (envelope, client_limits, outcomes) = enforce_dimensioned(cached, None, envelope);

        assert_eq!(envelope.len(), 1);
        assert!(client_limits.is_empty());
        assert!(outcomes.is_empty());
    }

    #[test]
    fn test_already_rate_limited_check_in_does_not_trigger_dimensioned_limit() {
        let mut cached = RateLimits::new();
        cached.add(slug_limit("cron1", "slug_quota"));
        let mut item = check_in_item(Some(("prod", "cron1")));
        item.data_mut().set_rate_limited(true);

        let (_, client_limits, outcomes) =
            enforce_dimensioned(cached, None, check_in_envelope(8, [item]));
        assert!(client_limits.is_empty());
        assert!(outcomes.is_empty());
    }

    #[test]
    fn test_zero_dimensioned_quota_drops_check_ins_with_dimensions() {
        let quotas = vec![zero_slug_quota("zero_quota")];
        let project_info = ProjectInfo {
            config: ProjectConfig {
                quotas,
                ..Default::default()
            },
            ..Default::default()
        };

        let envelope = check_in_envelope(
            8,
            [
                check_in_item(Some(("prod", "cron1"))),
                check_in_item(Some(("dev", "cron2"))),
                check_in_item(None),
            ],
        );
        let (envelope, client_limits, outcomes) =
            enforce_dimensioned(RateLimits::new(), Some(&project_info), envelope);

        // A grouped zero quota rejects every check-in that carries the grouped dimension, but cannot
        // match check-ins without dimensions.
        assert_eq!(kept_slugs(&envelope), vec![None]);
        assert!(client_limits.is_empty());
        assert_eq!(
            outcomes,
            BTreeMap::from([((Some("zero_quota".to_owned()), DataCategory::Monitor), 2)])
        );
    }

    #[test]
    fn test_dimensioned_limits_aggregate_outcomes_per_reason() {
        let mut cached = RateLimits::new();
        cached.add(slug_limit("cron1", "quota_a"));
        cached.add(slug_limit("cron2", "quota_b"));

        // Interleave so both the "new rejection" and "existing rejection" paths are exercised.
        let envelope = check_in_envelope(
            8,
            [
                check_in_item(Some(("prod", "cron1"))),
                check_in_item(Some(("prod", "cron2"))),
                check_in_item(Some(("prod", "cron1"))),
                check_in_item(Some(("prod", "cron3"))),
            ],
        );
        let (envelope, client_limits, outcomes) = enforce_dimensioned(cached, None, envelope);

        assert_eq!(kept_slugs(&envelope), vec![Some("cron3".to_owned())]);

        // These limits are not propagated to the client:
        assert_eq!(client_limits.iter().count(), 0);

        assert_eq!(
            outcomes,
            BTreeMap::from([
                ((Some("quota_a".to_owned()), DataCategory::Monitor), 2),
                ((Some("quota_b".to_owned()), DataCategory::Monitor), 1),
            ])
        );
    }

    #[test]
    fn test_expired_dimensioned_limit_is_not_applied() {
        // Expiry is handled by `CachedRateLimits::current_limits`, which the project cache calls
        // before the fast path. Mirror that here.
        let cached = CachedRateLimits::new();
        let mut limit = slug_limit("cron1", "slug_quota");
        limit.retry_after = RetryAfter::from_secs(0);
        cached.add(limit);
        // A live limit for another slug keeps the fast path from returning early.
        cached.add(slug_limit("cron2", "slug_quota"));

        let envelope = check_in_envelope(
            8,
            [
                check_in_item(Some(("prod", "cron1"))),
                check_in_item(Some(("prod", "cron2"))),
            ],
        );
        let current = (*cached.current_limits()).clone();
        let (envelope, _, outcomes) = enforce_dimensioned(current, None, envelope);

        assert_eq!(kept_slugs(&envelope), vec![Some("cron1".to_owned())]);
        assert_eq!(
            outcomes,
            BTreeMap::from([((Some("slug_quota".to_owned()), DataCategory::Monitor), 1)])
        );
    }

    fn drop_errors() -> RateLimit {
        let mut limit = rate_limit(DataCategory::Error);
        limit.retry_after = RetryAfter::from_secs(15);
        limit
    }

    fn drop_all_monitors() -> RateLimit {
        rate_limit(DataCategory::Monitor)
    }

    fn drop_cron1() -> RateLimit {
        slug_limit("cron1", "slug_quota")
    }

    #[track_caller]
    fn check_headers(
        configured_limits: impl IntoIterator<Item = RateLimit>,
        protocol_version: u16,
        expected_headers: Option<(&str, &str)>,
    ) -> (Option<String>, Option<String>) {
        let info = ProjectInfo {
            config: ProjectConfig {
                features: FeatureSet([Feature::DimensionedRateLimitHeader].into()),
                ..Default::default()
            },
            ..Default::default()
        };
        let mut cached = RateLimits::new();
        for limit in configured_limits {
            cached.add(limit);
        }
        let envelope = check_in_envelope(
            protocol_version,
            [
                Item::new(ItemType::Event),
                check_in_item(Some(("prod", "cron1"))),
            ],
        );

        let (_, rate_limits, _) = enforce_dimensioned(cached, Some(&info), envelope);
        let response = HandledEnvelope {
            event_id: None,
            rate_limits,
        }
        .check_rate_limits()
        .map(|_| ())
        .into_response();
        let headers = response.headers();
        let limits = headers
            .get(RATE_LIMITS_HEADER)
            .map(|h| h.to_str().unwrap().to_owned());
        let retry_after = headers
            .get(header::RETRY_AFTER)
            .map(|h| h.to_str().unwrap().to_owned());
        assert_eq!(
            (limits.as_deref(), retry_after.as_deref()),
            expected_headers.unzip()
        );
        (limits, retry_after)
    }

    #[test]
    fn v7_reports_project_monitor_limit() {
        check_headers([drop_all_monitors()], 7, Some(("60:monitor:project", "60")));
    }

    #[test]
    fn v8_reports_project_monitor_limit() {
        check_headers([drop_all_monitors()], 8, Some(("60:monitor:project", "60")));
    }

    #[test]
    fn v7_omits_slug_limit() {
        check_headers([drop_cron1()], 7, None);
    }

    #[test]
    fn v8_reports_slug_limit() {
        check_headers(
            [drop_cron1()],
            8,
            Some(("60:monitor:project:slug_quota::slug=cron1", "60")),
        );
    }

    #[test]
    fn v7_reports_only_error_limit() {
        // The longer slug limit must not affect Retry-After for older clients.
        check_headers(
            [drop_errors(), drop_cron1()],
            7,
            Some(("15:error:project", "15")),
        );
    }

    #[test]
    fn v8_reports_error_and_slug_limits() {
        check_headers(
            [drop_errors(), drop_cron1()],
            8,
            Some((
                "15:error:project, 60:monitor:project:slug_quota::slug=cron1",
                "60",
            )),
        );
    }

    #[test]
    fn v7_project_monitor_limit_takes_precedence_over_slug_limit() {
        check_headers(
            [drop_all_monitors(), drop_cron1()],
            7,
            Some(("60:monitor:project", "60")),
        );
    }

    #[test]
    fn v8_project_monitor_limit_takes_precedence_over_slug_limit() {
        check_headers(
            [drop_all_monitors(), drop_cron1()],
            8,
            Some(("60:monitor:project", "60")),
        );
    }

    #[test]
    fn test_plain_limit_still_applies_to_check_ins_with_dimensions() {
        let mut cached = cached_limits(&[DataCategory::Monitor]);
        cached.add(slug_limit("cron1", "slug_quota"));

        let envelope = check_in_envelope(8, [check_in_item(Some(("prod", "cron1")))]);
        let (envelope, client_limits, outcomes) = enforce_dimensioned(cached, None, envelope);

        assert!(envelope.is_empty());
        assert!(client_limits.is_limited());
        assert!(!client_limits.is_limited_with_dimensions());
        assert_eq!(
            outcomes,
            BTreeMap::from([((None, DataCategory::Monitor), 1)])
        );
    }

    #[test]
    fn test_unrelated_plain_limit_keeps_check_ins_with_dimensions() {
        // A cached limit for another category must not affect dimensioned check-ins.
        let cached = cached_limits(&[DataCategory::Transaction]);

        let envelope = check_in_envelope(8, [check_in_item(Some(("prod", "cron1")))]);
        let (envelope, _, outcomes) = enforce_dimensioned(cached, None, envelope);

        assert_eq!(envelope.len(), 1);
        assert!(outcomes.is_empty());
    }
}
