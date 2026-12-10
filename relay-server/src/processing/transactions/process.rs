use crate::envelope::ProfileItem;
use relay_base_schema::events::EventType;
use relay_event_normalization::{AfterFiltering, AsnLookup, CityLookup};
use relay_event_schema::protocol::Event;
use relay_profiling::{ProfileError, ProfileType};
use relay_protocol::Annotated;
use relay_quotas::DataCategory;
use relay_sampling::evaluation::SamplingDecision;
use relay_statsd::metric;
use smallvec::smallvec;

#[cfg(test)]
use crate::envelope::Item;
use crate::managed::{Counted, Managed, ManagedResult, Quantities, RecordKeeper, Rejected};
use crate::metrics_extraction::ExtractedMetrics;
use crate::processing::transactions::extraction::{self, ExtractMetricsContext};
use crate::processing::transactions::spans;
use crate::processing::transactions::types::{
    ExpandedProfile, ExpandedTransaction, ExtractedIndexedSpans, ExtractedSpans, Flags,
    SpansEmbedded, SpansExtracted, StandaloneProfile,
};
use crate::processing::transactions::{Error, SerializedTransaction, profile};
use crate::processing::utils::event::{EventFullyNormalized, FiltersStatus};
use crate::processing::utils::types::{Indexed, TotalAndIndexed};
use crate::processing::{Context, utils};
use crate::services::outcome::{DiscardItemType, DiscardReason, Outcome};
use crate::services::processor::{ProcessingError, ProcessingExtractedMetrics};
use crate::statsd::{RelayCounters, RelayTimers};
use crate::utils::SamplingResult;

/// Parses the event payload.
///
/// This function boxes the resulting [`ExpandedTransaction`] because keeping it on the stack
/// causes stack overflows in unit tests when run without optimizations.
pub fn expand(
    work: Managed<SerializedTransaction>,
) -> Result<Managed<Box<ExpandedTransaction>>, Rejected<Error>> {
    work.try_map(|work, record_keeper| {
        let SerializedTransaction {
            headers,
            event: transaction_item,
            attachments,
            profiles,
        } = work;
        let mut event = metric!(timer(RelayTimers::EventProcessingDeserialize), {
            Annotated::<Event>::from_json_bytes(&transaction_item.data().payload())
        })?;
        if let Some(event) = event.value_mut() {
            event.ty = EventType::Transaction.into();
        }
        let flags = Flags {
            fully_normalized: headers.meta().request_trust().is_trusted()
                && transaction_item.data().fully_normalized(),
        };

        let profile = expand_profile(profiles, record_keeper);

        #[cfg(debug_assertions)]
        {
            // Parsing reveals the actual span count, which may differ from the header estimate.
            use relay_protocol::get_value;
            let embedded = get_value!(event.spans).map_or(0, Vec::len);
            let diff = embedded as isize - transaction_item.span_count().unwrap_or(0) as isize;
            record_keeper.modify_by(DataCategory::Span, diff);
            record_keeper.modify_by(DataCategory::SpanIndexed, diff);
        }

        Ok::<_, Error>(Box::new(ExpandedTransaction {
            headers,
            event,
            flags,
            attachments,
            profile,
            category: TotalAndIndexed,
            span_extraction: SpansEmbedded,
        }))
    })
}

fn expand_profile(
    profiles: Vec<ProfileItem>,
    record_keeper: &mut RecordKeeper<'_>,
) -> Option<ExpandedProfile> {
    let mut profiles = profiles.into_iter();

    // Accept at most one profile:
    let profile = profiles.next()?;
    for additional_profile in profiles {
        record_keeper.reject_err(
            Outcome::Invalid(DiscardReason::Profiling(relay_profiling::discard_reason(
                &ProfileError::TooManyProfiles,
            ))),
            additional_profile,
        );
    }

    let meta = match relay_profiling::parse_metadata(&profile.data().payload()) {
        Ok(meta) => meta,
        Err(err) => {
            record_keeper.reject_err(
                Outcome::Invalid(DiscardReason::Profiling(relay_profiling::discard_reason(
                    &err,
                ))),
                profile,
            );
            return None;
        }
    };

    // If the profile type is new information, we now count the profile in an additional data category.
    if profile.profile_type().is_none() {
        record_keeper.modify_by(
            match meta.profile_type() {
                ProfileType::Backend => DataCategory::ProfileBackend,
                ProfileType::Ui => DataCategory::ProfileUi,
            },
            1,
        );
    }

    Some(ExpandedProfile {
        meta,
        item: profile,
    })
}

/// Validates and massages the data.
pub fn prepare_data(
    work: &mut Managed<Box<ExpandedTransaction>>,
    ctx: &mut Context<'_>,
) -> Result<(), Rejected<Error>> {
    let scoping = work.scoping();
    work.try_modify(|work, _| {
        profile::transfer_id(&mut work.event, work.profile.as_ref().map(|p| p.meta.id));
        profile::remove_context_if_rate_limited(&mut work.event, scoping, *ctx);

        utils::dsc::validate_and_set_dsc(&mut work.headers, &work.event, ctx);
        if let (Some(dsc), Some(config)) = (work.headers.dsc_mut(), ctx.sampling_project_info) {
            let rules = &config.config.tx_name_rules;
            relay_event_normalization::parameterize_dsc_transaction(dsc, rules);
        }

        utils::event::finalize(
            &work.headers,
            &mut work.event,
            work.attachments.iter(),
            &mut Default::default(),
            ctx.config,
        )
        .map_err(Error::from)
    })?;
    Ok(())
}

/// Normalizes the transaction event.
pub fn normalize(
    work: &mut Managed<Box<ExpandedTransaction>>,
    ctx: Context<'_>,
    geoip_lookup: Option<&CityLookup>,
    asn_lookup: Option<&AsnLookup>,
) -> Result<AfterFiltering, Rejected<Error>> {
    let project_id = work.scoping().project_id;
    let mut after_filter = AfterFiltering::default();
    work.try_modify(|work, r| {
        let original_span_count = work.count_embedded_spans_and_self();

        let (fully_normalized, pending) = utils::event::normalize(
            &work.headers,
            &mut work.event,
            EventFullyNormalized(work.flags.fully_normalized),
            project_id,
            ctx,
            geoip_lookup,
            asn_lookup,
        )?;
        work.flags.fully_normalized = fully_normalized.0;
        after_filter = pending;

        record_trimmed_spans(r, original_span_count, work.count_embedded_spans_and_self());

        Ok::<_, Error>(())
    })?;
    Ok(after_filter)
}

pub fn after_filtering(
    work: &mut Managed<Box<ExpandedTransaction>>,
    pending: AfterFiltering,
    ctx: Context<'_>,
) -> Result<(), Rejected<Error>> {
    work.try_modify(|work, records| {
        let before = work.count_embedded_spans_and_self();
        utils::event::after_filtering(pending, &mut work.event, ctx)?;
        record_trimmed_spans(records, before, work.count_embedded_spans_and_self());
        Ok::<_, Error>(())
    })
}

fn record_trimmed_spans(records: &mut RecordKeeper<'_>, before: usize, after: usize) {
    if let Some(trimmed) = before.checked_sub(after)
        && trimmed > 0
    {
        records.reject_err(
            Outcome::Invalid(DiscardReason::ItemTooLarge(DiscardItemType::Span)),
            [
                (DataCategory::Span, trimmed),
                (DataCategory::SpanIndexed, trimmed),
            ],
        );
    }
}

/// Rejects the entire unit of work if one of the project's filters matches.
pub fn run_inbound_filters(
    work: &Managed<Box<ExpandedTransaction>>,
    ctx: Context<'_>,
) -> Result<FiltersStatus, Rejected<Error>> {
    utils::event::filter(&work.headers, &work.event, ctx)
        .map_err(ProcessingError::EventFiltered)
        .map_err(Error::from)
        .reject(work)
}

/// The result of dynamic sampling.
pub enum SamplingOutput {
    /// The decision was retain, maintain full transaction.
    Keep {
        payload: Managed<Box<ExpandedTransaction>>,
        sample_rate: Option<f64>,
    },
    /// The decision was discard, keep only extracted metrics and an optional profile.
    Drop {
        metrics: Managed<ExtractedMetrics>,
        profile: Option<Managed<Box<StandaloneProfile>>>,
    },
}

/// Computes the sampling decision for a transaction and associated items.
pub fn run_dynamic_sampling(
    payload: Managed<Box<ExpandedTransaction>>,
    ctx: Context<'_>,
    filters_status: FiltersStatus,
) -> SamplingOutput {
    let sampling_result = make_dynamic_sampling_decision(&payload, ctx, filters_status);

    let sampling_match = match sampling_result {
        SamplingResult::Match(m) if m.decision().is_drop() => m,
        keep => {
            return SamplingOutput::Keep {
                payload,
                sample_rate: keep.sample_rate(),
            };
        }
    };

    // At this point the decision is to drop the payload.
    let (payload, metrics) = split_indexed_and_total(payload, ctx, SamplingDecision::Drop);

    let (payload, profile) = payload.split_once(|mut payload, _| {
        let profile = payload.profile.take().map(|profile| StandaloneProfile {
            profile,
            // Actually no need to clone here, since we do drop the remaining transaction after,
            // for simplicity sake we clone for now.
            headers: payload.headers.clone(),
        });

        (payload, profile)
    });

    let outcome = Outcome::FilteredSampling(sampling_match.into_matched_rules().into());
    let _ = payload.reject_err(outcome);

    SamplingOutput::Drop {
        metrics,
        profile: profile.transpose().map(Managed::boxed),
    }
}

/// Computes the dynamic sampling decision for the unit of work, but does not perform action on data.
fn make_dynamic_sampling_decision(
    work: &Managed<Box<ExpandedTransaction>>,
    ctx: Context<'_>,
    filters_status: FiltersStatus,
) -> SamplingResult {
    let sampling_result = do_make_dynamic_sampling_decision(work, ctx, filters_status);
    relay_statsd::metric!(
        counter(RelayCounters::SamplingDecision) += 1,
        decision = sampling_result.decision().as_str(),
        item = "transaction"
    );
    sampling_result
}

fn do_make_dynamic_sampling_decision(
    work: &Managed<Box<ExpandedTransaction>>,
    ctx: Context<'_>,
    filters_status: FiltersStatus,
) -> SamplingResult {
    // Always run dynamic sampling on processing Relays,
    // but delay decision until inbound filters have been fully processed.
    let should_run = matches!(filters_status, FiltersStatus::Ok) || ctx.config.processing_enabled();
    if !should_run {
        return SamplingResult::Pending;
    }

    utils::dynamic_sampling::run(work.headers.dsc(), work.event.value(), &ctx)
}

type IndexedTransactionAndSpanAndMetrics = (
    Managed<Box<ExpandedTransaction<Indexed, SpansExtracted>>>,
    Option<Managed<ExtractedIndexedSpans>>,
    Managed<ExtractedMetrics>,
);

/// Splits transaction into indexed payload and metrics representing the total counts.
///
/// Like [`split_indexed_and_total`] but works with [`ExtractedSpans`].
pub fn split_indexed_and_total_with_extracted_spans(
    transaction: Managed<Box<ExpandedTransaction<TotalAndIndexed, SpansExtracted>>>,
    spans: Option<Managed<ExtractedSpans>>,
    ctx: Context<'_>,
) -> IndexedTransactionAndSpanAndMetrics {
    debug_assert!(ctx.is_processing());

    let (transaction, metrics) = transaction.split_once(|mut tx, r| {
        let mut metrics = ProcessingExtractedMetrics::new();
        extraction::extract_metrics(
            &mut tx.event,
            &mut metrics,
            ExtractMetricsContext {
                ctx,
                sampling_decision: SamplingDecision::Keep,
                extract_span_metrics: spans.is_some(),
            },
        );

        // This really is a bug, we ignore here.
        //
        // Transactions are counted using a span metric, as transaction payloads should
        // eventually be fully transformed into spans.
        //
        // Since there is no span metric extracted for this transaction, as we already extracted
        // the spans from the transaction, there is now no metric carrying the transaction category.
        //
        // After extracting span metrics the count is accurate again, but attached to the span metrics.
        // Unless, the spans have been rate limited, which is an actual potential bug which we
        // ignore here for two reasons:
        //  - Span rate limits should be applied to transaction as well
        //  - Long-term transactions will no longer exist
        if spans.is_none() {
            r.lenient(DataCategory::Transaction);
        }

        // Since we just extracted span metrics, which account for the total spans, we need also fix
        // these counts, later we correct this again.
        if let Some(spans) = &spans {
            r.modify_by(DataCategory::Span, spans.0.len() as isize);
        }

        let metrics = metrics.into_inner();
        r.add((DataCategory::MetricBucket, metrics.bucket_count()));

        (Box::new(tx.into_indexed()), metrics)
    });

    // In an ideal world we would use these extracted spans to also extract span metrics instead of
    // re-using the transaction to get the metrics and risking differences in metrics.
    //
    // The master plan on how to clean this up:
    //  1. Migrate dynamic sampling to EAP
    //  2. Emit total category outcomes in Relay instead of as a metric
    //  3. Remove all span metrics, including extraction (possible after 1., and 2.)
    let spans = spans.map(|spans| {
        spans.map(|spans, r| {
            if let Some((c, q)) = metrics
                .quantities()
                .iter()
                .find(|(c, _)| *c == DataCategory::Span)
            {
                // "Insurance" that metrics extracted from the transaction spans match the extracted
                // spans.
                r.modify_by(*c, -(*q as isize));
            } else {
                // Metrics were extracted but do not contain a span quantity,
                // be lenient about the span counts instead of failing bookkeeping.
                r.lenient(DataCategory::Span);
            }

            spans.into_indexed()
        })
    });

    (transaction, spans, metrics)
}

type IndexedAndMetrics = (
    Managed<Box<ExpandedTransaction<Indexed>>>,
    Managed<ExtractedMetrics>,
);

/// Splits transaction into indexed payload and metrics representing the total counts.
pub fn split_indexed_and_total(
    work: Managed<Box<ExpandedTransaction>>,
    ctx: Context<'_>,
    sampling_decision: SamplingDecision,
) -> IndexedAndMetrics {
    work.split_once(|mut work, r| {
        let mut metrics = ProcessingExtractedMetrics::new();

        extraction::extract_metrics(
            &mut work.event,
            &mut metrics,
            ExtractMetricsContext {
                ctx,
                sampling_decision,
                extract_span_metrics: true,
            },
        );

        r.lenient(DataCategory::Transaction);
        r.lenient(DataCategory::Span);

        let metrics = metrics.into_inner();
        r.add((DataCategory::MetricBucket, metrics.bucket_count()));

        (Box::new(work.into_indexed()), metrics)
    })
}

/// Processes the profile attached to the transaction.
pub fn process_profile(work: &mut Managed<Box<ExpandedTransaction>>, ctx: Context<'_>) {
    work.modify(|work, record_keeper| {
        if let Some(profile) = work.profile.as_mut()
            && let Err(outcome) = profile::process(
                &mut profile.item,
                work.headers.meta().client_addr(),
                work.event.value(),
                &ctx,
            )
        {
            record_keeper.reject_err(outcome, work.profile.take());
        };

        let profile_id = work.profile.as_ref().map(|profile| profile.meta.id);
        profile::transfer_id(&mut work.event, profile_id);
        profile::scrub_profiler_id(&mut work.event);
    });
}

/// A tuple of spans extracted from a [`TotalAndIndexed`] transaction.
type SpansAndTransaction = (
    Managed<ExtractedSpans>,
    Managed<Box<ExpandedTransaction<TotalAndIndexed, SpansExtracted>>>,
);

/// Converts the spans embedded in the transaction into top-level span items.
///
/// Only extracts spans in processing.
pub fn extract_spans(
    transaction: Managed<Box<ExpandedTransaction>>,
    ctx: Context<'_>,
    server_sample_rate: Option<f64>,
) -> SpansAndTransaction {
    transaction.split_once(|tx, r| {
        let spans =
            spans::extract_from_event(tx.headers.dsc(), &tx.event, ctx.config, server_sample_rate)
                .into_iter()
                .filter_map(|span| match span {
                    Ok(span) => Some(span),
                    Err(()) => {
                        r.reject_err(
                            Outcome::Invalid(DiscardReason::InvalidSpan),
                            IndexedSpans(1),
                        );
                        None
                    }
                })
                .collect();

        // Once spans are extracted, they are no longer counted towards the transaction.
        (ExtractedSpans(spans), Box::new(tx.into_spans_extracted()))
    })
}

/// Runs PiiProcessors on the event and its attachments.
pub fn scrub(
    work: Managed<Box<ExpandedTransaction>>,
    ctx: Context<'_>,
) -> Result<Managed<Box<ExpandedTransaction>>, Rejected<Error>> {
    work.try_map(|mut work, records| {
        utils::event::scrub(&mut work.event, ctx.project_info)?;
        utils::attachments::scrub(work.attachments.iter_mut(), ctx.project_info, Some(records));
        Ok::<_, Error>(work)
    })
}

struct IndexedSpans(usize);

impl Counted for IndexedSpans {
    fn quantities(&self) -> Quantities {
        smallvec![(DataCategory::SpanIndexed, self.0)]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Envelope;
    use crate::extractors::RequestMeta;
    use crate::managed::ManagedTestHandle;

    fn serialized_transaction(
        payload: &str,
        span_count: Option<&str>,
    ) -> (Managed<SerializedTransaction>, ManagedTestHandle) {
        let dsn = "https://a94ae32be2584e0bbd7a4cbb95971fee:@sentry.io/42"
            .parse()
            .unwrap();
        let envelope = Envelope::from_request(None, RequestMeta::new(dsn));
        let span_count =
            span_count.map_or(String::new(), |value| format!(r#", "span_count":{value}"#));
        let bytes = format!(
            "{{\"type\":\"transaction\",\"length\":{}{span_count}}}\n{payload}\n",
            payload.len()
        );
        let (Item::Transaction(event), _) = Item::parse(bytes.into()).unwrap() else {
            unreachable!()
        };

        Managed::for_test(SerializedTransaction {
            headers: envelope.headers().clone(),
            event,
            attachments: vec![],
            profiles: vec![],
        })
        .build()
    }

    #[test]
    fn test_expand_reconciles_span_count_headers() {
        for (payload, embedded_spans) in [
            (r#"{"spans":[{},{}]}"#, 2),
            // The event parser accepts a JSON prefix without requiring end-of-input.
            (r#"{"spans":[{},{}]} trailing"#, 2),
            (r#"{"spans":null}"#, 0),
            (r#"{}"#, 0),
        ] {
            for header in [
                None,
                Some("null"),
                Some(r#""invalid""#),
                Some("-1"),
                Some("4294967296"),
                Some("0"),
                Some("2"),
                Some("12"),
            ] {
                let (transaction, mut outcomes) = serialized_transaction(payload, header);
                // Expanding must reconcile the serialized header estimate with the parsed payload,
                // without a preliminary pass that populates or corrects the header.
                let transaction = expand(transaction).unwrap();
                outcomes.assert_no_outcomes();
                assert_eq!(
                    transaction.count_embedded_spans_and_self(),
                    1 + embedded_spans
                );

                let outcome = Outcome::RateLimited(None);
                let _ = transaction.reject_err(outcome.clone());
                drop(transaction);
                for (category, quantity) in [
                    (DataCategory::TransactionIndexed, 1),
                    (DataCategory::Transaction, 1),
                    (DataCategory::SpanIndexed, 1 + embedded_spans as u64),
                    (DataCategory::Span, 1 + embedded_spans as u64),
                ] {
                    outcomes.assert_outcome(&outcome, category, quantity);
                }
                outcomes.assert_no_outcomes();
            }
        }
    }

    #[test]
    fn test_expand_invalid_json_rejects_original_quantities() {
        for payload in ["{", r#"{"spans":[{},}"#, r#"{"spans":[{},{}]"#] {
            for (header, declared_spans) in [
                (None, 0),
                (Some(r#""invalid""#), 0),
                (Some("4294967296"), 0),
                (Some("0"), 0),
                (Some("2"), 2),
                (Some("12"), 12),
            ] {
                let (transaction, mut outcomes) = serialized_transaction(payload, header);
                let error = expand(transaction).unwrap_err().into_inner();
                assert!(matches!(error, Error::InvalidJson(_)));

                // Failed parsing cannot supply a validated payload count. As in release builds,
                // rejection uses the original declared quantities, including the root span.
                let outcome = Outcome::Invalid(DiscardReason::InvalidJson);
                for (category, quantity) in [
                    (DataCategory::Transaction, 1),
                    (DataCategory::TransactionIndexed, 1),
                    (DataCategory::Span, 1 + declared_spans),
                    (DataCategory::SpanIndexed, 1 + declared_spans),
                ] {
                    outcomes.assert_outcome(&outcome, category, quantity);
                }
                outcomes.assert_no_outcomes();
            }
        }
    }
}
