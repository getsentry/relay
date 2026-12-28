use crate::envelope::{ItemCount, SessionItem, SessionsItem};
use std::net::IpAddr;
use std::sync::LazyLock;

use chrono::{DateTime, Utc};
use relay_dynamic_config::Feature;
use relay_event_normalization::{CityLookup, ClockDriftProcessor, eap};
use relay_event_schema::processor::ValueType;
use relay_event_schema::protocol::{ParsedIp, SessionAggregates, SessionAttributes, SessionUpdate};
use relay_pii::SelectorSpec;
use relay_protocol::Annotated;
use relay_quotas::DataCategory;

use relay_event_normalization::eap::TrimmingProcessor;
use relay_event_schema::processor::{ProcessingState, process_value};
use relay_event_schema::protocol::attribute_size;

use crate::managed::{Managed, RecordKeeper};
use crate::metrics_extraction;
use crate::metrics_extraction::ExtractedMetrics;
use crate::processing::Context;
use crate::processing::sessions::{
    Error, ExpandedSessions, Result, SerializedSessions, SessionItemUpdate, SessionItems,
    is_session_item,
};
use crate::services::processor::MINIMUM_CLOCK_DRIFT;
use crate::statsd::RelayTimers;

/// Result of [`expand`].
pub enum Expansion {
    /// Continue processing with the expanded sessions.
    Continue(Managed<ExpandedSessions>),
    /// Do not continue processing, only forward the sessions.
    Forward(Managed<SerializedSessions>),
}

pub fn expand(sessions: Managed<SerializedSessions>, ctx: Context<'_>) -> Expansion {
    let can_extract_metrics = ctx.project_info.config.session_metrics.is_enabled();

    // Always extract metrics in processing Relays, even if the metrics extraction for sessions
    // is erroneous. In the migration phase from specific session payloads to session metrics,
    // it was possible to still forward sessions as payloads instead of items, this no longer
    // exists.
    //
    // Having metrics extraction *not* enabled for processing Relays is a misconfiguration.
    // The alternative to not extracting metrics here is to just drop them, which would be worse
    // than extracting.
    if !can_extract_metrics && !ctx.is_processing() {
        return Expansion::Forward(sessions);
    }

    let mut expanded = sessions.map(|sessions, records| {
        let mut updates = Vec::with_capacity(sessions.updates.len());
        for item in sessions.updates {
            match expand_session(&item) {
                Ok(value) => updates.push(value),
                Err(err) => drop(records.reject_err(err, item)),
            }
        }

        let mut aggregates = Vec::with_capacity(sessions.aggregates.len());
        for item in sessions.aggregates {
            match expand_session_aggregates(&item) {
                Ok(value) => {
                    // A `sessions` item counts as its `item_count` header, or 1 without one, but
                    // expands into one entry per aggregate. Track the difference so the expanded
                    // quantities match the original ones.
                    let declared = item.item_count().unwrap_or(1) as isize;
                    let expanded = value.aggregates.len() as isize;
                    records.modify_by(DataCategory::Session, expanded - declared);
                    aggregates.push(value);
                }
                Err(err) => drop(records.reject_err(err, item)),
            }
        }

        ExpandedSessions {
            headers: sessions.headers,
            updates,
            aggregates,
            billed: false,
        }
    });

    if ctx.is_processing() && ctx.project_info.has_feature(Feature::SessionsV2Ingest) {
        expanded.modify(|expanded, records| {
            expanded.billed = true;
            records.modify_by(DataCategory::SessionItem, expanded.item_quantity() as isize);
        });
    }

    Expansion::Continue(expanded)
}

fn expand_session(item: &SessionItem) -> Result<SessionUpdate> {
    let payload = item.data().payload();

    SessionUpdate::parse(&payload).map_err(|err| {
        relay_log::trace!(
            error = &err as &dyn std::error::Error,
            "invalid session aggregate payload"
        );
        Error::Invalid
    })
}

fn expand_session_aggregates(item: &SessionsItem) -> Result<SessionAggregates> {
    let payload = item.data().payload();

    SessionAggregates::parse(&payload).map_err(|err| {
        relay_log::trace!(
            error = &err as &dyn std::error::Error,
            "invalid session aggregate payload"
        );
        Error::Invalid
    })
}

pub fn normalize(
    sessions: &mut Managed<ExpandedSessions>,
    city_lookup: Option<&CityLookup>,
    ctx: Context<'_>,
) {
    let received_at = sessions.received_at();
    let ctx = NormalizeContext {
        ctx,
        clock_drift: ClockDriftProcessor::new(sessions.headers.sent_at(), received_at)
            .at_least(MINIMUM_CLOCK_DRIFT),
        received_at,
        client_addr: sessions.headers.meta().client_addr(),
        city_lookup,
    };

    let billed = sessions.billed;
    sessions.retain(
        |sessions| &mut sessions.updates,
        |update, records| {
            normalize_update(update, &ctx)
                .inspect_err(|err| reject_item(billed, update, err, records))
        },
    );

    sessions.retain(
        |sessions| &mut sessions.aggregates,
        |aggregates, records| normalize_aggregates(aggregates, &ctx, records),
    );
}

struct NormalizeContext<'a> {
    ctx: Context<'a>,
    clock_drift: ClockDriftProcessor,
    received_at: DateTime<Utc>,
    client_addr: Option<IpAddr>,
    city_lookup: Option<&'a CityLookup>,
}

impl NormalizeContext<'_> {
    fn has_delay(&self, ts: DateTime<Utc>) -> Option<std::time::Duration> {
        let delay = self.received_at - ts;
        delay.to_std().ok().filter(|delay| delay.as_secs() >= 60)
    }

    fn validate_session_timestamp(&self, timestamp: DateTime<Utc>) -> Result<()> {
        let max_age = chrono::Duration::seconds(self.ctx.config.max_session_secs_in_past());
        if (self.received_at - timestamp) > max_age {
            relay_log::trace!("skipping session older than {} days", max_age.num_days());
            return Err(Error::Invalid);
        }

        let max_future = chrono::Duration::seconds(self.ctx.config.max_secs_in_future());
        if (timestamp - self.received_at) > max_future {
            relay_log::trace!(
                "skipping session more than {}s in the future",
                max_future.num_seconds()
            );
            return Err(Error::Invalid);
        }

        Ok(())
    }
}

fn normalize_update(session: &mut SessionUpdate, ctx: &NormalizeContext<'_>) -> Result<()> {
    if ctx.clock_drift.is_drifted() {
        relay_log::trace!("applying clock drift correction to session");
        ctx.clock_drift.process_datetime(&mut session.started);
        ctx.clock_drift.process_datetime(&mut session.timestamp);
    }

    if session.timestamp < session.started {
        relay_log::trace!("fixing session timestamp to {}", session.timestamp);
        session.timestamp = session.started;
    }

    // Log the timestamp delay for all sessions after clock drift correction.
    if let Some(delay) = ctx.has_delay(session.timestamp) {
        relay_statsd::metric!(
            timer(RelayTimers::TimestampDelay) = delay,
            category = "session",
        );
    }

    ctx.validate_session_timestamp(session.timestamp)?;
    ctx.validate_session_timestamp(session.started)?;

    normalize_attributes(&mut session.attributes, ctx)?;

    if ctx.ctx.project_info.has_feature(Feature::SessionsV2Ingest) {
        eap::normalize_attribute_types(&mut session.custom_attributes);
        eap::normalize_attribute_names(&mut session.custom_attributes);
    } else {
        session.custom_attributes = Annotated::empty();
    }

    Ok(())
}

fn normalize_aggregates(
    aggregates: &mut SessionAggregates,
    ctx: &NormalizeContext<'_>,
    records: &mut RecordKeeper<'_>,
) -> Result<()> {
    if ctx.clock_drift.is_drifted() {
        relay_log::trace!("applying clock drift correction to session");
        for aggregate in &mut aggregates.aggregates {
            ctx.clock_drift.process_datetime(&mut aggregate.started);
        }
    }

    aggregates.aggregates.retain(|aggregate| {
        match ctx.validate_session_timestamp(aggregate.started) {
            Ok(()) => true,
            Err(err) => {
                records.reject_err(err, aggregate);
                false
            }
        }
    });

    normalize_attributes(&mut aggregates.attributes, ctx)?;

    Ok(())
}

fn normalize_attributes(attrs: &mut SessionAttributes, ctx: &NormalizeContext<'_>) -> Result<()> {
    relay_event_normalization::validate_release(&attrs.release).map_err(|_| Error::Invalid)?;

    attrs.environment = attrs
        .environment
        .take()
        .filter(|env| relay_event_normalization::validate_environment(env).is_ok());

    match attrs.ip_address.as_ref().map(|ip| ip.parsed()) {
        Some(ParsedIp::Auto) => attrs.ip_address = ctx.client_addr.map(Into::into),
        Some(ParsedIp::Address(_) | ParsedIp::Replacement) | None => {}
    }

    attrs.country_code = match attrs.ip_address.as_ref().map(|ip| ip.parsed()) {
        Some(ParsedIp::Address(ip)) => ctx
            .city_lookup
            .and_then(|lookup| lookup.lookup(ip))
            .and_then(|geo| geo.country_code.into_value()),
        _ => None,
    };

    Ok(())
}

/// Session attributes whose values are needed for product features, not secret-bearing fields.
static SESSION_SAFE_FIELDS: LazyLock<SelectorSpec> = LazyLock::new(|| {
    "'cli.command' | 'cli.error.reason' | 'cli.error.class'"
        .parse()
        .unwrap()
});

/// Applies PII scrubbing to the `attributes` of individual session updates.
///
/// The fixed `attrs` are not scrubbed, they are not stored as-is, and only feed metrics.
pub fn scrub(sessions: &mut Managed<ExpandedSessions>, ctx: Context<'_>) {
    if !ctx.project_info.has_feature(Feature::SessionsV2Ingest) {
        return;
    }

    let billed = sessions.billed;
    sessions.retain(
        |sessions| &mut sessions.updates,
        |update, records| {
            scrub_update(update, ctx).inspect_err(|err| reject_item(billed, update, err, records))
        },
    );
}

/// Emits the session item outcome for an update that is dropped because of `err`.
pub fn reject_item(
    billed: bool,
    update: &SessionUpdate,
    err: &Error,
    records: &mut RecordKeeper<'_>,
) {
    if billed && is_session_item(update) {
        records.reject_err(err.billing_outcome(), (DataCategory::SessionItem, 1));
    }
}

fn scrub_update(update: &mut SessionUpdate, ctx: Context<'_>) -> Result<()> {
    if update.custom_attributes.value().is_none() {
        return Ok(());
    }

    let pii_config_from_scrubbing = ctx.project_info.config.datascrubbing_settings.pii_config();

    relay_pii::eap::scrub_with_safe_fields(
        ValueType::Object,
        &mut update.custom_attributes,
        ctx.project_info.config.pii_config.as_ref(),
        pii_config_from_scrubbing.as_ref(),
        &SESSION_SAFE_FIELDS,
    )
    .map_err(|err| {
        relay_log::debug!("failed to scrub pii from session: {err}");
        Error::Invalid
    })
}

const DEFAULT_MAX_ATTRIBUTES: usize = 64;
const DEFAULT_MAX_ATTRIBUTES_SIZE: usize = 8 * 1024;

/// Caps the number and size of the SDK attributes of session items.
///
/// Attributes over the count are removed largest first, then the rest is trimmed to the size like
/// the attributes of logs and spans. The item itself is always kept.
pub fn limit_attributes(sessions: &mut Managed<ExpandedSessions>, ctx: Context<'_>) {
    if !sessions.billed {
        return;
    }

    let config = ctx.project_info.config.trimming.session;
    let max_attributes = config
        .and_then(|c| c.max_attributes)
        .map_or(DEFAULT_MAX_ATTRIBUTES, |n| n as usize);
    let max_size = config.map_or(DEFAULT_MAX_ATTRIBUTES_SIZE, |c| c.max_size as usize);
    let max_removed_key_size = ctx.config.max_removed_attribute_key_size();

    sessions.modify(|sessions, _| {
        for update in sessions.updates.iter_mut().filter(|u| is_session_item(u)) {
            limit_update_attributes(update, max_attributes, max_size, max_removed_key_size);
        }
    });
}

pub fn limit_update_attributes(
    update: &mut SessionUpdate,
    max_attributes: usize,
    max_size: usize,
    max_removed_key_size: usize,
) {
    if let Some(attributes) = update.custom_attributes.value_mut()
        && attributes.0.len() > max_attributes
    {
        let mut by_size: Vec<_> = attributes
            .0
            .iter()
            .map(|(key, value)| (key.len() + attribute_size(value), key.clone()))
            .collect();
        by_size.sort();
        for (_, key) in by_size.into_iter().skip(max_attributes) {
            attributes.0.remove(&key);
        }
    }

    let state = ProcessingState::root_builder().max_bytes(max_size).build();
    let result = process_value(
        &mut update.custom_attributes,
        &mut TrimmingProcessor::new(max_removed_key_size),
        &state,
    );
    if let Err(err) = result {
        // Trimming only ever deletes values, the remaining attributes are still valid.
        relay_log::debug!("failed to trim session attributes: {err}");
    }
}

/// Splits off the session items from the sessions.
///
/// The returned sessions are no longer billed, they only feed release health.
pub fn split_items(
    sessions: Managed<ExpandedSessions>,
) -> (Managed<ExpandedSessions>, Option<Managed<SessionItems>>) {
    let (sessions, items) = sessions.split_once(|mut sessions, _| {
        let items = match sessions.billed {
            true => Some(SessionItems {
                headers: sessions.headers.clone(),
                updates: sessions
                    .updates
                    .iter()
                    .filter(|u| is_session_item(u))
                    .cloned()
                    .map(SessionItemUpdate)
                    .collect(),
            }),
            false => None,
        };
        sessions.billed = false;

        (sessions, items.filter(|items| !items.updates.is_empty()))
    });

    (sessions, items.transpose())
}

pub fn extract_metrics(
    sessions: Managed<ExpandedSessions>,
    ctx: Context<'_>,
) -> Managed<ExtractedMetrics> {
    let should_extract_abnormal_mechanism = ctx
        .project_info
        .config
        .session_metrics
        .should_extract_abnormal_mechanism();

    sessions.map(|sessions, records| {
        let mut metrics = Vec::new();
        let meta = sessions.headers.meta();

        for update in sessions.updates {
            records.remove(&update);
            metrics_extraction::sessions::extract_session_metrics(
                &update.attributes,
                &update,
                meta.client(),
                &mut metrics,
                should_extract_abnormal_mechanism,
            );
        }

        for aggregates in sessions.aggregates {
            for item in aggregates.aggregates {
                records.remove(&item);
                metrics_extraction::sessions::extract_session_metrics(
                    &aggregates.attributes,
                    &item,
                    meta.client(),
                    &mut metrics,
                    should_extract_abnormal_mechanism,
                );
            }
        }

        let metrics = ExtractedMetrics(metrics);
        records.add(&metrics);

        metrics
    })
}

#[cfg(test)]
mod tests {
    use relay_dynamic_config::{FeatureSet, ProjectConfig};
    use relay_protocol::Value;

    use crate::services::projects::project::ProjectInfo;

    use super::*;

    const UPDATE: &str = r#"{
        "sid": "8333339f-5675-4f89-a9a0-1c935255ab58",
        "started": "2020-02-07T14:16:00Z",
        "attrs": {"release": "1.0"},
        "attributes": {
            "password": {"type": "string", "value": "hunter2"},
            "note": {"type": "string", "value": "card 4111-1111-1111-1111"},
            "cli.command": {"type": "string", "value": "auth.login"},
            "cli.error.reason": {"type": "string", "value": "auth_expected"},
            "cli.error.class": {"type": "string", "value": "AuthError"},
            "other.command": {"type": "string", "value": "auth.status"},
            "session.lifecycle": {"type": "string", "value": "page"}
        }
    }"#;

    fn project_info(sessions_v2: bool) -> ProjectInfo {
        let mut datascrubbing_settings = relay_pii::DataScrubbingConfig::default();
        datascrubbing_settings.scrub_data = true;
        datascrubbing_settings.scrub_defaults = true;

        let features = match sessions_v2 {
            true => FeatureSet(std::iter::once(Feature::SessionsV2Ingest).collect()),
            false => FeatureSet::default(),
        };

        ProjectInfo {
            config: ProjectConfig {
                datascrubbing_settings,
                features,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn string<'a>(update: &'a SessionUpdate, key: &str) -> Option<&'a str> {
        update
            .custom_attributes
            .value()?
            .get_value(key)
            .and_then(Value::as_str)
    }

    #[test]
    fn test_scrub_session_attributes() {
        for command in ["auth.login", "auth.status"] {
            let project_info = project_info(true);
            let ctx = Context {
                project_info: &project_info,
                ..Context::for_test()
            };

            let json = UPDATE.replace("auth.login", command);
            let mut update = SessionUpdate::parse(json.as_bytes()).unwrap();
            scrub_update(&mut update, ctx).unwrap();

            assert_eq!(string(&update, "password"), Some("[Filtered]"));
            assert_eq!(string(&update, "note"), Some("card [Filtered]"));
            assert_eq!(string(&update, "cli.command"), Some(command));
            assert_eq!(string(&update, "cli.error.reason"), Some("auth_expected"));
            assert_eq!(string(&update, "cli.error.class"), Some("AuthError"));
            assert_eq!(string(&update, "other.command"), Some("[Filtered]"));
            assert_eq!(string(&update, "session.lifecycle"), Some("page"));
        }
    }

    #[test]
    fn test_scrub_session_safe_fields_with_advanced_rules() {
        let mut project_info = project_info(true);
        project_info.config.pii_config = Some(
            serde_json::from_value(serde_json::json!({
                "applications": {
                    "'cli.command'.value": ["@anything:filter"]
                }
            }))
            .unwrap(),
        );
        let ctx = Context {
            project_info: &project_info,
            ..Context::for_test()
        };

        let mut update = SessionUpdate::parse(UPDATE.as_bytes()).unwrap();
        scrub_update(&mut update, ctx).unwrap();

        assert_eq!(string(&update, "cli.command"), Some("[Filtered]"));
        assert_eq!(string(&update, "cli.error.reason"), Some("auth_expected"));
        assert_eq!(string(&update, "password"), Some("[Filtered]"));
    }

    #[test]
    fn test_expand_aggregates_quantities() {
        // An aggregates item without an `item_count` header counts as one session, but expands
        // into one entry per aggregate. Expanding must not trip the quantity accounting.
        let envelope = bytes::Bytes::from(concat!(
            "{\"dsn\":\"https://e12d836b15bb49d7bbf99e64295d995b:@sentry.io/42\"}\n",
            "{\"type\":\"sessions\"}\n",
            "{\"aggregates\":[{\"started\":\"2020-02-07T14:16:00Z\",\"exited\":2},",
            "{\"started\":\"2020-02-07T14:17:00Z\",\"exited\":1}],",
            "\"attrs\":{\"release\":\"1.0\"}}\n",
        ));
        let mut envelope = crate::Envelope::parse_bytes(envelope).unwrap();
        let aggregates: Vec<SessionsItem> = envelope.drain_items().collect();
        let sessions = SerializedSessions {
            headers: envelope.headers().clone(),
            updates: Vec::new(),
            aggregates,
        };

        let project_info = ProjectInfo {
            config: serde_json::from_value(serde_json::json!({
                "sessionMetrics": {"version": 1}
            }))
            .unwrap(),
            ..Default::default()
        };
        let ctx = Context {
            project_info: &project_info,
            ..Context::for_test()
        };

        let (sessions, mut handle) = Managed::for_test(sessions).build();
        let Expansion::Continue(expanded) = expand(sessions, ctx) else {
            panic!("expected the sessions to be expanded");
        };
        assert_eq!(expanded.aggregates[0].aggregates.len(), 2);

        expanded.accept(|_| ());
        handle.assert_no_outcomes();
    }

    #[test]
    fn test_custom_attributes_dropped_without_feature() {
        for sessions_v2 in [false, true] {
            let project_info = project_info(sessions_v2);
            let ctx = Context {
                project_info: &project_info,
                ..Context::for_test()
            };
            let received_at = Utc::now();
            let normalize_ctx = NormalizeContext {
                ctx,
                clock_drift: ClockDriftProcessor::new(None, received_at),
                received_at,
                client_addr: None,
                city_lookup: None,
            };

            let json = UPDATE.replace("2020-02-07T14:16:00Z", &received_at.to_rfc3339());
            let mut update = SessionUpdate::parse(json.as_bytes()).unwrap();
            normalize_update(&mut update, &normalize_ctx).unwrap();

            assert_eq!(
                update.custom_attributes.value().is_some(),
                sessions_v2,
                "sessions_v2={sessions_v2}"
            );
        }
    }
}
