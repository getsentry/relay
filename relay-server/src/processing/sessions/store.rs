//! Conversion of individual session updates into EAP `TRACE_ITEM_TYPE_USER_SESSION` items.
//!
//! Every session update becomes one item. A session is the series of items sharing a
//! `session_id`; queries take the newest one per session (by `session.sequence`).

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use relay_event_normalization::{ClientHints, FromUserAgentInfo, RawUserAgentInfo};
use relay_event_schema::protocol::{
    AbnormalMechanism, BrowserContext, DeviceContext, OsContext, SessionStatus, SessionUpdate,
};
use relay_quotas::{DataCategory, Scoping};
use sentry_protos::snuba::v1::{AnyValue, TraceItem, TraceItemType, any_value};
use uuid::Uuid;

use crate::processing::Retention;
use crate::processing::utils::store::{
    convert_attributes_into, proto_timestamp, quantities_to_trace_item_outcomes, uuid_to_item_id,
};
use crate::services::store::StoreTraceItem;

/// Context parameters for [`convert`].
#[derive(Debug, Clone, Copy)]
pub struct Context<'a> {
    /// Received time.
    pub received_at: DateTime<Utc>,
    /// Item scoping.
    pub scoping: Scoping,
    /// Item retention.
    pub retention: Retention,
    /// The `X-Sentry-Auth` client, for example `sentry.python/2.0.0`.
    pub client: Option<&'a str>,
    /// User agent client hints of the request, used when the session has no user agent.
    pub client_hints: ClientHints<&'a str>,
}

/// Converts a normalized and scrubbed [`SessionUpdate`] into a [`StoreTraceItem`].
pub fn convert(update: SessionUpdate, ctx: &Context<'_>) -> StoreTraceItem {
    let session_id = update.session_id.to_string();
    let timestamp = update.timestamp;

    let trace_item = TraceItem {
        item_type: TraceItemType::UserSession.into(),
        organization_id: ctx.scoping.organization_id.value(),
        project_id: ctx.scoping.project_id.value(),
        received: Some(proto_timestamp(ctx.received_at)),
        retention_days: ctx.retention.standard.into(),
        downsampled_retention_days: ctx.retention.downsampled.into(),
        timestamp: Some(proto_timestamp(timestamp)),
        // EAP requires a trace id; using the session id keeps one session on one shard.
        trace_id: update.session_id.simple().to_string(),
        item_id: uuid_to_item_id(Uuid::new_v7(uuid::Timestamp::from_unix(
            uuid::NoContext,
            timestamp.timestamp().max(0) as u64,
            timestamp.timestamp_subsec_nanos(),
        ))),
        session_id,
        attributes: attributes(update, ctx),
        client_sample_rate: 1.0,
        server_sample_rate: 1.0,
        // Every item is one billed session item; Snuba emits the accepted outcome for it.
        outcomes: Some(quantities_to_trace_item_outcomes(
            smallvec::smallvec![(DataCategory::SessionItem, 1)],
            ctx.scoping,
        )),
        ..Default::default()
    };

    StoreTraceItem { trace_item }
}

/// Builds the attribute list of a session item.
///
/// The fields Relay derives (status, counters, release, ...) are written after the
/// SDK-provided attributes and take precedence over them.
fn attributes(update: SessionUpdate, ctx: &Context<'_>) -> HashMap<String, AnyValue> {
    let SessionUpdate {
        session_id: _,
        distinct_id,
        sequence,
        init,
        timestamp,
        started,
        status,
        errors,
        attributes: attrs,
        abnormal_mechanism,
        custom_attributes,
    } = update;

    let mut result = HashMap::new();

    // SDK-provided attributes, already PII scrubbed.
    if let Some(custom) = custom_attributes.into_value() {
        result.reserve(custom.0.len() + 24);
        convert_attributes_into(&mut result, custom);
    }

    // `user.id` from the SDK wins; otherwise fall back to the distinct id. Unlike the legacy
    // metrics path, which only keeps a hash, this is the plain value.
    if !result.contains_key("user.id")
        && let Some(did) = distinct_id.filter(|did| !did.is_empty())
    {
        insert_string(&mut result, "user.id", did);
    }

    // User agent derived context, only filled when the SDK did not send them.
    let raw_ua = RawUserAgentInfo {
        user_agent: attrs.user_agent.as_deref(),
        client_hints: ctx.client_hints,
    };
    if !result.contains_key("browser.name")
        && let Some(browser) = BrowserContext::from_hints_or_ua(&raw_ua)
    {
        insert_opt(&mut result, "browser.name", browser.name.into_value());
        insert_opt(&mut result, "browser.version", browser.version.into_value());
    }
    if !result.contains_key("os.name")
        && let Some(os) = OsContext::from_hints_or_ua(&raw_ua)
    {
        insert_opt(&mut result, "os.name", os.name.into_value());
        insert_opt(&mut result, "os.version", os.version.into_value());
    }
    if !result.contains_key("device.family")
        && let Some(device) = DeviceContext::from_hints_or_ua(&raw_ua)
    {
        insert_opt(&mut result, "device.family", device.family.into_value());
        insert_opt(&mut result, "device.model", device.model.into_value());
        insert_opt(&mut result, "device.brand", device.brand.into_value());
    }

    if let Some(country_code) = attrs.country_code {
        insert_string(&mut result, "user.geo.country_code", country_code);
    }

    if let Some((name, version)) = ctx.client.and_then(|client| client.split_once('/')) {
        insert_string(&mut result, "sentry.sdk.name", name.to_owned());
        insert_string(&mut result, "sentry.sdk.version", version.to_owned());
    }

    // Fields of the session payload. These are authoritative.
    insert_string(&mut result, "sentry.release", attrs.release);
    if let Some(environment) = attrs.environment {
        insert_string(&mut result, "sentry.environment", environment);
    }

    insert_string(&mut result, "session.status", status_of(&status, errors));
    insert_int(&mut result, "session.errors", errors);
    insert_int(&mut result, "session.sequence", sequence);
    insert(
        &mut result,
        "session.init",
        any_value::Value::BoolValue(init),
    );
    insert(
        &mut result,
        "session.started",
        any_value::Value::DoubleValue(as_secs(started)),
    );
    let duration = (timestamp - started).num_milliseconds().max(0) as f64 / 1000.0;
    insert(
        &mut result,
        "session.duration",
        any_value::Value::DoubleValue(duration),
    );
    if abnormal_mechanism != AbnormalMechanism::None {
        insert_string(
            &mut result,
            "session.abnormal_mechanism",
            abnormal_mechanism.to_string(),
        );
    }

    result
}

/// Returns the single status stored on the item.
///
/// Unlike the metrics extraction, which counts an unhandled or crashed session as errored *and*
/// again under its own status, the item carries exactly one status. Queries define the hierarchy
/// `errored ⊇ unhandled ⊇ crashed`. An `ok`/`exited` session with errors is reported as `errored`.
fn status_of(status: &SessionStatus, errors: u64) -> String {
    match status {
        SessionStatus::Ok | SessionStatus::Exited if errors > 0 => "errored".to_owned(),
        status => status.to_string(),
    }
}

fn as_secs(dt: DateTime<Utc>) -> f64 {
    dt.timestamp_micros() as f64 / 1_000_000.0
}

fn insert(result: &mut HashMap<String, AnyValue>, key: &str, value: any_value::Value) {
    result.insert(key.to_owned(), AnyValue { value: Some(value) });
}

fn insert_string(result: &mut HashMap<String, AnyValue>, key: &str, value: String) {
    insert(result, key, any_value::Value::StringValue(value));
}

fn insert_opt(result: &mut HashMap<String, AnyValue>, key: &str, value: Option<String>) {
    if let Some(value) = value.filter(|v| !v.is_empty()) {
        insert_string(result, key, value);
    }
}

fn insert_int(result: &mut HashMap<String, AnyValue>, key: &str, value: u64) {
    insert(
        result,
        key,
        any_value::Value::IntValue(i64::try_from(value).unwrap_or(i64::MAX)),
    );
}

#[cfg(test)]
mod tests {
    use relay_base_schema::organization::OrganizationId;
    use relay_base_schema::project::{ProjectId, ProjectKey};

    use super::*;

    fn context(client: Option<&str>) -> Context<'_> {
        Context {
            received_at: "2020-02-07T15:17:00Z".parse().unwrap(),
            scoping: Scoping {
                organization_id: OrganizationId::new(1),
                project_id: ProjectId::new(42),
                project_key: ProjectKey::parse("12333333333333333333333333333333").unwrap(),
                key_id: Some(3),
            },
            retention: Retention {
                standard: 90,
                downsampled: 390,
            },
            client,
            client_hints: Default::default(),
        }
    }

    fn update(json: &str) -> SessionUpdate {
        SessionUpdate::parse(json.as_bytes()).unwrap()
    }

    fn string(item: &TraceItem, key: &str) -> Option<String> {
        match item.attributes.get(key)?.value.as_ref()? {
            any_value::Value::StringValue(s) => Some(s.clone()),
            other => panic!("{key} is not a string: {other:?}"),
        }
    }

    fn value(item: &TraceItem, key: &str) -> Option<any_value::Value> {
        item.attributes.get(key)?.value.clone()
    }

    #[test]
    fn test_convert_session_update() {
        let update = update(
            r#"{
                "sid": "8333339f-5675-4f89-a9a0-1c935255ab58",
                "did": "cust-4217",
                "seq": 3,
                "init": true,
                "started": "2020-02-07T14:16:00Z",
                "timestamp": "2020-02-07T14:16:30.5Z",
                "status": "crashed",
                "errors": 2,
                "abnormal_mechanism": "anr_foreground",
                "attrs": {
                    "release": "web-shop@2.4.0",
                    "environment": "production",
                    "user_agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.1 Safari/605.1.15"
                },
                "attributes": {
                    "session.lifecycle": {"type": "string", "value": "session"},
                    "flags.new_checkout": {"type": "boolean", "value": true}
                }
            }"#,
        );

        let item = convert(update, &context(Some("sentry.javascript.browser/10.0.0"))).trace_item;

        assert_eq!(item.item_type, TraceItemType::UserSession as i32);
        assert_eq!(item.organization_id, 1);
        assert_eq!(item.project_id, 42);
        assert_eq!(item.session_id, "8333339f-5675-4f89-a9a0-1c935255ab58");
        assert_eq!(item.trace_id, "8333339f56754f89a9a01c935255ab58");
        assert_eq!(item.retention_days, 90);
        assert_eq!(item.downsampled_retention_days, 390);
        assert_eq!(item.timestamp.unwrap().seconds, 1581084990);
        assert_eq!(item.item_id.len(), 16);

        assert_eq!(string(&item, "user.id").as_deref(), Some("cust-4217"));
        assert_eq!(string(&item, "session.status").as_deref(), Some("crashed"));
        assert_eq!(
            value(&item, "session.errors"),
            Some(any_value::Value::IntValue(2))
        );
        assert_eq!(
            value(&item, "session.sequence"),
            Some(any_value::Value::IntValue(3))
        );
        assert_eq!(
            value(&item, "session.init"),
            Some(any_value::Value::BoolValue(true))
        );
        assert_eq!(
            value(&item, "session.duration"),
            Some(any_value::Value::DoubleValue(30.5))
        );
        assert_eq!(
            value(&item, "session.started"),
            Some(any_value::Value::DoubleValue(1581084960.0))
        );
        assert_eq!(
            string(&item, "session.abnormal_mechanism").as_deref(),
            Some("anr_foreground")
        );
        assert_eq!(
            string(&item, "sentry.release").as_deref(),
            Some("web-shop@2.4.0")
        );
        assert_eq!(
            string(&item, "sentry.environment").as_deref(),
            Some("production")
        );
        assert_eq!(
            string(&item, "sentry.sdk.name").as_deref(),
            Some("sentry.javascript.browser")
        );
        assert_eq!(
            string(&item, "sentry.sdk.version").as_deref(),
            Some("10.0.0")
        );
        assert_eq!(string(&item, "browser.name").as_deref(), Some("Safari"));
        assert_eq!(string(&item, "os.name").as_deref(), Some("Mac OS X"));
        assert_eq!(
            string(&item, "session.lifecycle").as_deref(),
            Some("session")
        );
        assert_eq!(
            value(&item, "flags.new_checkout"),
            Some(any_value::Value::BoolValue(true))
        );

        // Each item is billed as one session item.
        let outcomes = item.outcomes.unwrap();
        assert_eq!(outcomes.key_id, 3);
        assert_eq!(outcomes.category_count.len(), 1);
        assert_eq!(
            outcomes.category_count[0].data_category,
            DataCategory::SessionItem as u32
        );
        assert_eq!(outcomes.category_count[0].quantity, 1);
    }

    #[test]
    fn test_convert_explicit_user_id_wins() {
        let update = update(
            r#"{
                "sid": "8333339f-5675-4f89-a9a0-1c935255ab58",
                "did": "installation-1",
                "started": "2020-02-07T14:16:00Z",
                "attrs": {"release": "1.0"},
                "attributes": {
                    "user.id": {"type": "string", "value": "cust-4217"},
                    "session.status": {"type": "string", "value": "spoofed"}
                }
            }"#,
        );

        let item = convert(update, &context(None)).trace_item;
        assert_eq!(string(&item, "user.id").as_deref(), Some("cust-4217"));
        // Relay owned fields cannot be overwritten by the SDK.
        assert_eq!(string(&item, "session.status").as_deref(), Some("ok"));
        assert_eq!(string(&item, "sentry.sdk.name"), None);
    }

    #[test]
    fn test_convert_no_user() {
        let update = update(
            r#"{
                "sid": "8333339f-5675-4f89-a9a0-1c935255ab58",
                "started": "2020-02-07T14:16:00Z",
                "attrs": {"release": "1.0"}
            }"#,
        );

        let item = convert(update, &context(None)).trace_item;
        assert_eq!(string(&item, "user.id"), None);
        assert_eq!(string(&item, "session.abnormal_mechanism"), None);
        assert_eq!(string(&item, "sentry.environment"), None);
    }

    #[test]
    fn test_status_is_not_double_counted() {
        // One status per row: an unhandled session is `unhandled`, not also `errored`.
        assert_eq!(status_of(&SessionStatus::Unhandled, 1), "unhandled");
        assert_eq!(status_of(&SessionStatus::Crashed, 3), "crashed");
        assert_eq!(status_of(&SessionStatus::Abnormal, 0), "abnormal");
        // Errors on a healthy session derive `errored`.
        assert_eq!(status_of(&SessionStatus::Ok, 1), "errored");
        assert_eq!(status_of(&SessionStatus::Exited, 1), "errored");
        assert_eq!(status_of(&SessionStatus::Exited, 0), "exited");
        assert_eq!(status_of(&SessionStatus::Ok, 0), "ok");
    }
}
