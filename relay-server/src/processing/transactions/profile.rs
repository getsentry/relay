//! Profiles related processor code.
use relay_dynamic_config::GlobalConfig;
use relay_quotas::{DataCategory, Scoping};
use std::net::IpAddr;

use relay_config::ConfigSnapshot;
use relay_conventions::attributes::SENTRY__PROFILER_ID;
use relay_event_schema::protocol::{Contexts, Event, ProfileContext, TraceContext};
use relay_filter::ProjectFiltersConfig;
use relay_profiling::{ProfileId, ProfileType};
use relay_protocol::{Annotated, Empty};
use relay_protocol::{Getter, Remark, RemarkType};

use crate::envelope::{ContentType, ProfileItem};
use crate::processing::Context;
use crate::services::outcome::{DiscardReason, Outcome};

/// Transfers the profile ID from the profile item to the transaction item.
///
/// The profile id may be `None` when the envelope does not contain a profile,
/// in that case the profile context is removed.
/// Some SDKs send transactions with profile ids but omit the profile in the envelope.
pub fn transfer_id(event: &mut Annotated<Event>, profile_id: Option<ProfileId>) {
    let Some(event) = event.value_mut() else {
        return;
    };

    match profile_id {
        Some(profile_id) => {
            let contexts = event.contexts.get_or_insert_with(Contexts::new);
            contexts.add(ProfileContext {
                profile_id: Annotated::new(profile_id),
                ..ProfileContext::default()
            });
        }
        None => {
            if let Some(contexts) = event.contexts.value_mut()
                && let Some(profile_context) = contexts.get_mut::<ProfileContext>()
            {
                profile_context.profile_id = Annotated::empty();
            }
        }
    }
}

/// Removes the profile context from the transaction item if there is an active rate limit.
///
/// With continuous profiling profile chunks are ingested separately to transactions,
/// in the case where these profiles are rate limited the link on the associated transaction(s)
/// should also be removed.
///
/// See also: <https://github.com/getsentry/relay/issues/5071>.
pub fn remove_context_if_rate_limited(
    event: &mut Annotated<Event>,
    scoping: Scoping,
    ctx: Context<'_>,
) {
    let Some(event) = event.value_mut() else {
        return;
    };

    // There is always only either a transaction profile or a continuous profile, never both.
    //
    // If the `profiler_id` is set on the context or in span data, it is for a continuous profile,
    // the case we want to handle here.
    // If it is empty -> do nothing.
    let has_profile_ctx = event
        .context::<ProfileContext>()
        .is_some_and(|pctx| !pctx.profiler_id.is_empty());
    if !has_profile_ctx && !has_span_profiler_id(event) {
        return;
    }

    // Continuous profiling has two separate categories based on the platform, infer the correct
    // category to check for rate limits.
    let categories = match event.platform.as_str().map(ProfileType::from_platform) {
        Some(ProfileType::Ui) => &[
            scoping.item(DataCategory::ProfileChunkUi),
            scoping.item(DataCategory::ProfileDurationUi),
        ],
        Some(ProfileType::Backend) => &[
            scoping.item(DataCategory::ProfileChunk),
            scoping.item(DataCategory::ProfileDuration),
        ],
        _ => return,
    };

    // This is a 'best effort' approach, which is why it is enough to check against cached rate
    // limits here.
    let is_limited = ctx
        .rate_limits
        .is_any_limited_with_quotas(ctx.project_info.get_quotas(), categories);

    if is_limited {
        if let Some(contexts) = event.contexts.value_mut() {
            let _ = contexts.remove::<ProfileContext>();
        }
        remove_span_profiler_id(event);
    }
}

/// Processes profiles and set the profile ID in the profile context on the transaction if successful.
pub fn process(
    profile: &mut ProfileItem,
    client_ip: Option<IpAddr>,
    event: Option<&Event>,
    ctx: &Context,
) -> Result<ProfileId, Outcome> {
    let filter_settings = &ctx.project_info.config.filter_settings;

    let Some(event) = event else {
        return Err(Outcome::Invalid(DiscardReason::NoEventPayload));
    };

    expand_profile(
        profile,
        event,
        ctx.config,
        client_ip,
        filter_settings,
        ctx.global_config,
    )
}

/// Strip out the profiler_id from the transaction's profile context if the transaction lasts less than 20ms.
///
/// This is necessary because if the transaction lasts less than 19.8ms, we know that the respective
/// profile data won't have enough samples to be of any use, hence we "unlink" the profile from the transaction.
pub fn scrub_profiler_id(event: &mut Annotated<Event>) {
    let Some(event) = event.value_mut() else {
        return;
    };
    let transaction_duration = event
        .get_value("event.duration")
        .and_then(|duration| duration.as_f64());

    if !transaction_duration.is_some_and(|duration| duration < 19.8) {
        return;
    }
    if let Some(contexts) = event.contexts.value_mut().as_mut()
        && let Some(profiler_id) = contexts
            .get_mut::<ProfileContext>()
            .map(|ctx| &mut ctx.profiler_id)
    {
        let id = std::mem::take(profiler_id.value_mut());
        let remark = Remark::new(RemarkType::Removed, "transaction_duration");
        profiler_id.meta_mut().add_remark(remark);
        profiler_id.meta_mut().set_original_value(id);
    }
    remove_span_profiler_id(event);
}

fn has_span_profiler_id(event: &Event) -> bool {
    let in_trace = event
        .context::<TraceContext>()
        .and_then(|ctx| ctx.data.value())
        .is_some_and(|data| data.get(SENTRY__PROFILER_ID).is_some_and(|v| !v.is_empty()));

    in_trace
        || event.spans.value().is_some_and(|spans| {
            spans.iter().any(|span| {
                span.value()
                    .and_then(|s| s.data.value())
                    .is_some_and(|data| {
                        data.get(SENTRY__PROFILER_ID).is_some_and(|v| !v.is_empty())
                    })
            })
        })
}

fn remove_span_profiler_id(event: &mut Event) {
    if let Some(data) = event
        .context_mut::<TraceContext>()
        .and_then(|ctx| ctx.data.value_mut().as_mut())
    {
        data.remove(SENTRY__PROFILER_ID);
    }
    if let Some(spans) = event.spans.value_mut() {
        for span in spans.iter_mut().filter_map(|s| s.value_mut().as_mut()) {
            if let Some(data) = span.data.value_mut() {
                data.remove(SENTRY__PROFILER_ID);
            }
        }
    }
}

/// Transfers transaction metadata to profile and check its size.
fn expand_profile(
    item: &mut ProfileItem,
    event: &Event,
    config: &ConfigSnapshot,
    client_ip: Option<IpAddr>,
    filter_settings: &ProjectFiltersConfig,
    global_config: &GlobalConfig,
) -> Result<ProfileId, Outcome> {
    match relay_profiling::expand_profile(
        &item.data().payload(),
        event,
        client_ip,
        filter_settings,
        global_config,
    ) {
        Ok((id, payload)) => {
            if payload.len() <= config.max_profile_size() {
                item.data_mut().set_payload(ContentType::Json, payload);
                Ok(id)
            } else {
                Err(Outcome::Invalid(DiscardReason::Profiling(
                    relay_profiling::discard_reason(
                        &relay_profiling::ProfileError::ExceedSizeLimit,
                    ),
                )))
            }
        }
        Err(relay_profiling::ProfileError::Filtered(filter_stat_key)) => {
            Err(Outcome::Filtered(filter_stat_key))
        }
        Err(err) => Err(Outcome::Invalid(DiscardReason::Profiling(
            relay_profiling::discard_reason(&err),
        ))),
    }
}

#[cfg(test)]
#[cfg(feature = "processing")]
mod tests {
    use super::*;
    use chrono::{Duration, TimeZone, Utc};
    use relay_base_schema::events::EventType;
    use relay_base_schema::organization::OrganizationId;
    use relay_base_schema::project::{ProjectId, ProjectKey};
    use relay_event_schema::protocol::{EventId, Span, SpanData};
    use relay_protocol::get_value;
    use relay_quotas::{DimensionMap, RateLimit, RateLimitScope, RateLimits, RetryAfter};
    use uuid::Uuid;

    fn test_scoping(project_id: ProjectId) -> Scoping {
        Scoping {
            organization_id: OrganizationId::new(1),
            project_id,
            project_key: ProjectKey::parse("a94ae32be2584e0bbd7a4cbb95971fee").unwrap(),
            key_id: None,
        }
    }

    fn transaction_with_profiler_id(duration_ms: i64) -> Annotated<Event> {
        let profiler_id_str = "52df9022835246eeb317dbd739ccd059";
        let mut contexts = Contexts::new();
        contexts.add(ProfileContext {
            profiler_id: Annotated::new(EventId(Uuid::parse_str(profiler_id_str).unwrap())),
            ..Default::default()
        });
        let mut trace_data = SpanData::default();
        trace_data.insert_value(SENTRY__PROFILER_ID, profiler_id_str.to_owned());
        trace_data.insert_value("other.key", "keep".to_owned());
        contexts.add(TraceContext {
            data: Annotated::new(trace_data),
            ..Default::default()
        });

        let mut child_data = SpanData::default();
        child_data.insert_value(SENTRY__PROFILER_ID, profiler_id_str.to_owned());
        child_data.insert_value("other.key", "keep".to_owned());

        Annotated::new(Event {
            ty: Annotated::new(EventType::Transaction),
            platform: Annotated::new("java".to_owned()),
            start_timestamp: Annotated::new(
                Utc.with_ymd_and_hms(2000, 1, 1, 0, 0, 0).unwrap().into(),
            ),
            timestamp: Annotated::new(
                Utc.with_ymd_and_hms(2000, 1, 1, 0, 0, 0)
                    .unwrap()
                    .checked_add_signed(Duration::milliseconds(duration_ms))
                    .unwrap()
                    .into(),
            ),
            contexts: Annotated::new(contexts),
            spans: Annotated::new(vec![Annotated::new(Span {
                data: Annotated::new(child_data),
                ..Default::default()
            })]),
            ..Default::default()
        })
    }

    #[test]
    fn test_scrub_profiler_id_should_not_be_stripped() {
        let mut event = transaction_with_profiler_id(20);

        scrub_profiler_id(&mut event);

        let profile_context = get_value!(event.contexts)
            .unwrap()
            .get::<ProfileContext>()
            .unwrap();
        assert!(
            !profile_context
                .profiler_id
                .meta()
                .iter_remarks()
                .any(|remark| remark.rule_id == *"transaction_duration"
                    && remark.ty == RemarkType::Removed)
        );
        let trace_data = get_value!(event.contexts)
            .unwrap()
            .get::<TraceContext>()
            .unwrap()
            .data
            .value()
            .unwrap();
        assert_eq!(
            trace_data.get_str(SENTRY__PROFILER_ID),
            Some("52df9022835246eeb317dbd739ccd059")
        );
        let child_data = get_value!(event.spans!)
            .first()
            .unwrap()
            .value()
            .unwrap()
            .data
            .value()
            .unwrap();
        assert_eq!(
            child_data.get_str(SENTRY__PROFILER_ID),
            Some("52df9022835246eeb317dbd739ccd059")
        );
    }

    #[cfg(feature = "processing")]
    #[test]
    fn test_scrub_profiler_id_should_be_stripped() {
        let mut event = transaction_with_profiler_id(15);

        scrub_profiler_id(&mut event);

        let profile_context = get_value!(event.contexts)
            .unwrap()
            .get::<ProfileContext>()
            .unwrap();
        assert!(
            profile_context
                .profiler_id
                .meta()
                .iter_remarks()
                .any(|remark| remark.rule_id == *"transaction_duration"
                    && remark.ty == RemarkType::Removed)
        );
        let trace_data = get_value!(event.contexts)
            .unwrap()
            .get::<TraceContext>()
            .unwrap()
            .data
            .value()
            .unwrap();
        assert!(!trace_data.contains(SENTRY__PROFILER_ID));
        assert_eq!(trace_data.get_str("other.key"), Some("keep"));

        let child_data = get_value!(event.spans!)
            .first()
            .unwrap()
            .value()
            .unwrap()
            .data
            .value()
            .unwrap();
        assert!(!child_data.contains(SENTRY__PROFILER_ID));
        assert_eq!(child_data.get_str("other.key"), Some("keep"));
    }

    #[test]
    fn test_remove_context_if_rate_limited_strips_span_profiler_id() {
        let mut event = transaction_with_profiler_id(100);
        let project_id = ProjectId::new(42);
        let scoping = test_scoping(project_id);

        let mut limits = RateLimits::new();
        limits.add(RateLimit {
            categories: [DataCategory::ProfileChunk].into(),
            scope: RateLimitScope::Project(project_id),
            reason_code: None,
            retry_after: RetryAfter::from_secs(60),
            namespaces: Default::default(),
            dimensions: DimensionMap::default(),
        });

        let mut ctx = Context::for_test();
        ctx.rate_limits = &limits;

        remove_context_if_rate_limited(&mut event, scoping, ctx);

        assert!(
            get_value!(event.contexts)
                .unwrap()
                .get::<ProfileContext>()
                .is_none()
        );
        let trace_data = get_value!(event.contexts)
            .unwrap()
            .get::<TraceContext>()
            .unwrap()
            .data
            .value()
            .unwrap();
        assert!(!trace_data.contains(SENTRY__PROFILER_ID));
        assert_eq!(trace_data.get_str("other.key"), Some("keep"));

        let child_data = get_value!(event.spans!)
            .first()
            .unwrap()
            .value()
            .unwrap()
            .data
            .value()
            .unwrap();
        assert!(!child_data.contains(SENTRY__PROFILER_ID));
        assert_eq!(child_data.get_str("other.key"), Some("keep"));
    }

    #[test]
    fn test_remove_context_if_not_rate_limited_keeps_span_profiler_id() {
        let mut event = transaction_with_profiler_id(100);
        let scoping = test_scoping(ProjectId::new(42));

        remove_context_if_rate_limited(&mut event, scoping, Context::for_test());

        assert!(
            get_value!(event.contexts)
                .unwrap()
                .get::<ProfileContext>()
                .is_some()
        );
        let trace_data = get_value!(event.contexts)
            .unwrap()
            .get::<TraceContext>()
            .unwrap()
            .data
            .value()
            .unwrap();
        assert_eq!(
            trace_data.get_str(SENTRY__PROFILER_ID),
            Some("52df9022835246eeb317dbd739ccd059")
        );
        let child_data = get_value!(event.spans!)
            .first()
            .unwrap()
            .value()
            .unwrap()
            .data
            .value()
            .unwrap();
        assert_eq!(
            child_data.get_str(SENTRY__PROFILER_ID),
            Some("52df9022835246eeb317dbd739ccd059")
        );
    }
}
