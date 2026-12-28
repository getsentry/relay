//! Billing of session items (Sessions v2): outcomes, rate limits and attribute caps.

use chrono::{DateTime, Utc};
use relay_config::Config;
use relay_dynamic_config::{Feature, FeatureSet, ProjectConfig, TrimmingConfig};
use relay_filter::FilterStatKey;
use relay_quotas::{DimensionMap, ItemScoping, RateLimit, RateLimitScope, ReasonCode, RetryAfter};

use super::*;
use crate::envelope::SessionItem;
use crate::managed::ManagedTestHandle;
use crate::processing::Processor;
use crate::services::projects::project::ProjectInfo;

/// A processing Relay config, without which session items are never written.
fn processing_config() -> relay_config::ConfigSnapshot {
    Config::from_json_value(serde_json::json!({"processing": {"enabled": true}}))
        .unwrap()
        .current()
}

fn project_info(sessions_v2: bool) -> ProjectInfo {
    let features = match sessions_v2 {
        true => FeatureSet(std::iter::once(Feature::SessionsV2Ingest).collect()),
        false => FeatureSet::default(),
    };

    ProjectInfo {
        config: ProjectConfig {
            features,
            session_metrics: serde_json::from_value(serde_json::json!({"version": 1})).unwrap(),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn update(now: DateTime<Utc>, seq: u64, init: bool, status: &str, errors: u64) -> SessionItem {
    let payload = serde_json::json!({
        "sid": "8333339f-5675-4f89-a9a0-1c935255ab58",
        "did": "cust-4217",
        "seq": seq,
        "init": init,
        "started": now.to_rfc3339(),
        "timestamp": now.to_rfc3339(),
        "status": status,
        "errors": errors,
        "attrs": {"release": "1.0"},
    });
    session_item(payload)
}

fn session_item(payload: serde_json::Value) -> SessionItem {
    let envelope = format!(
        "{{\"dsn\":\"https://a94ae32be2584e0bbd7a4cbb95971fee@sentry.io/42\"}}\n{{\"type\":\"session\"}}\n{payload}\n"
    );
    let mut envelope = Envelope::parse_bytes(envelope.into()).unwrap();
    envelope.drain_items::<SessionItem>().next().unwrap()
}

fn aggregates(now: DateTime<Utc>) -> SessionsItem {
    let envelope = format!(
        "{{\"dsn\":\"https://a94ae32be2584e0bbd7a4cbb95971fee@sentry.io/42\"}}\n{{\"type\":\"sessions\"}}\n{}\n",
        serde_json::json!({
            "aggregates": [{"started": now.to_rfc3339(), "exited": 2}],
            "attrs": {"release": "1.0"},
        })
    );
    let mut envelope = Envelope::parse_bytes(envelope.into()).unwrap();
    envelope.drain_items::<SessionsItem>().next().unwrap()
}

fn sessions(
    updates: Vec<SessionItem>,
    aggregates: Vec<SessionsItem>,
) -> (Managed<SerializedSessions>, ManagedTestHandle) {
    let envelope = Envelope::parse_bytes(
        "{\"dsn\":\"https://a94ae32be2584e0bbd7a4cbb95971fee@sentry.io/42\"}\n".into(),
    )
    .unwrap();

    Managed::for_test(SerializedSessions {
        headers: envelope.headers().clone(),
        updates,
        aggregates,
    })
    .build()
}

/// A rate limiter which limits exactly one data category.
struct Limit(Option<DataCategory>);

impl RateLimiter for Limit {
    async fn try_consume(&mut self, scope: &ItemScoping, _quantity: usize) -> RateLimits {
        let mut limits = RateLimits::new();
        if Some(scope.category) == self.0 {
            limits.add(RateLimit {
                categories: [scope.category].into(),
                scope: RateLimitScope::Project(scope.scoping.project_id),
                reason_code: Some(ReasonCode::new("session_items")),
                retry_after: RetryAfter::from_secs(60),
                namespaces: Default::default(),
                dimensions: DimensionMap::default(),
            });
        }
        limits
    }
}

/// Runs the processing steps up to rate limiting, with the given limiter.
async fn expand_and_limit(
    sessions: Managed<SerializedSessions>,
    limiter: Limit,
    ctx: Context<'_>,
) -> Result<Managed<ExpandedSessions>, Rejected<Error>> {
    let Expansion::Continue(mut sessions) = process::expand(sessions, ctx) else {
        panic!("expected the sessions to be expanded");
    };
    process::normalize(&mut sessions, None, ctx);
    filter::filter(&mut sessions, ctx);
    sessions.enforce(limiter, ctx).await
}

/// Takes the session items apart and accepts them, as the store does once they are produced.
fn accept_items(items: Option<Managed<SessionItems>>) -> usize {
    let Some(items) = items else { return 0 };
    let count = items.updates.len();
    items.accept(|_| ());
    count
}

#[tokio::test]
async fn test_intermediate_ok_updates_are_not_items() {
    let config = processing_config();
    let project_info = project_info(true);
    let ctx = Context {
        config: &config,
        project_info: &project_info,
        ..Context::for_test()
    };

    let now = Utc::now();
    let (sessions, mut handle) = sessions(
        vec![
            update(now, 0, true, "ok", 0),
            // Intermediate updates right after the initial one: dropped from the items.
            update(now, 1, false, "ok", 0),
            update(now, 2, false, "ok", 0),
            // The first error: kept, it is stored as `errored`.
            update(now, 3, false, "ok", 1),
            // The final update: kept.
            update(now, 4, false, "exited", 1),
        ],
        vec![],
    );

    let sessions = expand_and_limit(sessions, Limit(None), ctx).await.unwrap();
    assert_eq!(sessions.session_quantity(), 5);
    assert_eq!(sessions.item_quantity(), 3);

    let (sessions, items) = process::split_items(sessions);
    let items = items.unwrap();
    let seqs: Vec<_> = items.updates.iter().map(|u| u.0.sequence).collect();
    assert_eq!(seqs, [0, 3, 4]);
    assert_eq!(accept_items(Some(items)), 3);

    // All five updates still feed release health.
    let metrics = process::extract_metrics(sessions, ctx);
    metrics.accept(|_| ());
    handle.assert_no_outcomes();
}

#[tokio::test]
async fn test_rate_limited_session_items() {
    let config = processing_config();
    let project_info = project_info(true);
    let ctx = Context {
        config: &config,
        project_info: &project_info,
        ..Context::for_test()
    };

    let now = Utc::now();
    let (sessions, mut handle) = sessions(
        vec![
            update(now, 0, true, "ok", 0),
            update(now, 1, false, "ok", 0),
            update(now, 2, false, "crashed", 1),
        ],
        vec![],
    );

    // A session item quota only drops the items, the sessions still feed release health.
    let sessions = expand_and_limit(sessions, Limit(Some(DataCategory::SessionItem)), ctx)
        .await
        .unwrap();
    handle.assert_outcome(
        &Outcome::RateLimited(Some(ReasonCode::new("session_items"))),
        DataCategory::SessionItem,
        2,
    );
    assert_eq!(sessions.session_quantity(), 3);

    let (sessions, items) = process::split_items(sessions);
    assert!(items.is_none());
    process::extract_metrics(sessions, ctx).accept(|_| ());
    handle.assert_no_outcomes();
}

#[tokio::test]
async fn test_rate_limited_sessions_reject_items() {
    let config = processing_config();
    let project_info = project_info(true);
    let ctx = Context {
        config: &config,
        project_info: &project_info,
        ..Context::for_test()
    };

    let now = Utc::now();
    let (sessions, mut handle) = sessions(vec![update(now, 0, true, "ok", 0)], vec![]);

    // A session quota drops everything; only the session item has an outcome.
    let result = expand_and_limit(sessions, Limit(Some(DataCategory::Session)), ctx).await;
    assert!(matches!(
        result.map_err(Rejected::into_inner),
        Err(Error::RateLimited(_))
    ));
    handle.assert_outcome(
        &Outcome::RateLimited(Some(ReasonCode::new("session_items"))),
        DataCategory::SessionItem,
        1,
    );
    handle.assert_no_outcomes();
}

#[tokio::test]
async fn test_filtered_and_invalid_session_items() {
    let config = processing_config();
    let mut project_info = project_info(true);
    project_info.config.filter_settings = serde_json::from_value(serde_json::json!({
        "releases": {"releases": ["filtered@*"]}
    }))
    .unwrap();
    let ctx = Context {
        config: &config,
        project_info: &project_info,
        ..Context::for_test()
    };

    let now = Utc::now();
    let filtered = session_item(serde_json::json!({
        "sid": "8333339f-5675-4f89-a9a0-1c935255ab59",
        "init": true,
        "started": now.to_rfc3339(),
        "attrs": {"release": "filtered@1.0"},
    }));
    let too_old = session_item(serde_json::json!({
        "sid": "8333339f-5675-4f89-a9a0-1c935255ab5a",
        "init": true,
        "started": "2020-02-07T14:16:00Z",
        "attrs": {"release": "1.0"},
    }));

    let (sessions, mut handle) = sessions(
        vec![
            update(now, 0, true, "ok", 0),
            filtered,
            too_old,
            // An intermediate `ok` update is not a session item: dropped without an outcome.
            session_item(serde_json::json!({
                "sid": "8333339f-5675-4f89-a9a0-1c935255ab58",
                "seq": 1,
                "started": "2020-02-07T14:16:00Z",
                "timestamp": now.to_rfc3339(),
                "attrs": {"release": "1.0"},
            })),
        ],
        vec![],
    );

    let sessions = expand_and_limit(sessions, Limit(None), ctx).await.unwrap();
    handle.assert_outcome(
        &Outcome::Invalid(DiscardReason::InvalidSession),
        DataCategory::SessionItem,
        1,
    );
    handle.assert_outcome(
        &Outcome::Filtered(FilterStatKey::ReleaseVersion),
        DataCategory::SessionItem,
        1,
    );
    handle.assert_no_outcomes();

    let (sessions, items) = process::split_items(sessions);
    assert_eq!(accept_items(items), 1);
    process::extract_metrics(sessions, ctx).accept(|_| ());
}

/// Without Sessions v2, session updates and aggregates behave exactly as before: no session items,
/// no outcomes for anything Relay drops, and every session still extracted into metrics.
#[tokio::test]
async fn test_legacy_sessions_unchanged() {
    for processing in [false, true] {
        let config = match processing {
            true => processing_config(),
            false => Config::default().current(),
        };
        let mut project_info = project_info(false);
        project_info.config.filter_settings = serde_json::from_value(serde_json::json!({
            "releases": {"releases": ["filtered@*"]}
        }))
        .unwrap();
        let ctx = Context {
            config: &config,
            project_info: &project_info,
            ..Context::for_test()
        };

        let now = Utc::now();
        let filtered = session_item(serde_json::json!({
            "sid": "8333339f-5675-4f89-a9a0-1c935255ab59",
            "init": true,
            "started": now.to_rfc3339(),
            "attrs": {"release": "filtered@1.0"},
        }));
        let (sessions, mut handle) = sessions(
            vec![
                update(now, 0, true, "ok", 0),
                update(now, 1, false, "ok", 0),
                filtered,
            ],
            vec![aggregates(now)],
        );

        let sessions = expand_and_limit(sessions, Limit(None), ctx).await.unwrap();
        assert_eq!(
            sessions.quantities().as_slice(),
            [(DataCategory::Session, 3)],
            "processing={processing}"
        );

        let (sessions, items) = process::split_items(sessions);
        assert!(items.is_none(), "processing={processing}");
        let metrics = process::extract_metrics(sessions, ctx);
        assert!(!metrics.0.is_empty());
        metrics.accept(|_| ());

        // Rate limits on sessions still emit nothing.
        let (limited_sessions, mut limited) =
            self::sessions(vec![update(now, 0, true, "ok", 0)], vec![aggregates(now)]);
        let result =
            expand_and_limit(limited_sessions, Limit(Some(DataCategory::Session)), ctx).await;
        assert!(result.is_err());
        limited.assert_no_outcomes();

        handle.assert_no_outcomes();
    }
}

#[test]
fn test_attribute_caps() {
    let mut update = SessionUpdate::parse(
        serde_json::json!({
            "sid": "8333339f-5675-4f89-a9a0-1c935255ab58",
            "started": "2020-02-07T14:16:00Z",
            "attrs": {"release": "1.0"},
            "attributes": {
                "a": {"type": "string", "value": "1"},
                "bb": {"type": "string", "value": "22"},
                "ccc": {"type": "string", "value": "x".repeat(100)},
                "dddd": {"type": "string", "value": "4444"},
            },
        })
        .to_string()
        .as_bytes(),
    )
    .unwrap();

    // The count cap keeps the smallest attributes.
    process::limit_update_attributes(&mut update, 3, 1024, 0);
    let attributes = update.custom_attributes.value().unwrap();
    let mut keys: Vec<_> = attributes.0.keys().cloned().collect();
    keys.sort();
    assert_eq!(keys, ["a", "bb", "dddd"]);

    // The byte cap trims the rest down to the size.
    process::limit_update_attributes(&mut update, 3, 6, 0);
    let attributes = update.custom_attributes.value().unwrap();
    let size = relay_event_schema::protocol::attributes_size(attributes);
    assert!(size <= 6, "{size}");
    assert!(attributes.get_value("a").is_some());
}

#[tokio::test]
async fn test_attribute_caps_from_project_config() {
    let config = processing_config();
    let mut project_info = project_info(true);
    project_info.config.trimming.session = Some(TrimmingConfig {
        max_size: 1024,
        max_attributes: Some(1),
    });
    let ctx = Context {
        config: &config,
        project_info: &project_info,
        ..Context::for_test()
    };

    let now = Utc::now();
    let item = session_item(serde_json::json!({
        "sid": "8333339f-5675-4f89-a9a0-1c935255ab58",
        "init": true,
        "started": now.to_rfc3339(),
        "attrs": {"release": "1.0"},
        "attributes": {
            "a": {"type": "string", "value": "1"},
            "bb": {"type": "string", "value": "22"},
        },
    }));
    let (sessions, mut handle) = sessions(vec![item], vec![]);

    let mut sessions = expand_and_limit(sessions, Limit(None), ctx).await.unwrap();
    process::limit_attributes(&mut sessions, ctx);
    let (sessions, items) = process::split_items(sessions);
    let items = items.unwrap();
    let attributes = items.updates[0].0.custom_attributes.value().unwrap();
    assert_eq!(attributes.0.keys().collect::<Vec<_>>(), ["a"]);

    accept_items(Some(items));
    process::extract_metrics(sessions, ctx).accept(|_| ());
    handle.assert_no_outcomes();
}

#[tokio::test]
async fn test_processor_outputs_billed_items() {
    let config = processing_config();
    let project_info = project_info(true);
    let ctx = Context {
        config: &config,
        project_info: &project_info,
        ..Context::for_test()
    };

    let limiter = QuotaRateLimiter::new(
        crate::services::projects::cache::ProjectCacheHandle::for_test(),
        None,
    );
    let processor = SessionsProcessor::new(Arc::new(limiter), None);

    let now = Utc::now();
    let (sessions, mut handle) = sessions(
        vec![
            update(now, 0, true, "ok", 0),
            update(now, 1, false, "ok", 0),
        ],
        vec![],
    );

    let output = processor.process(sessions, ctx).await.unwrap();
    let Some(SessionsOutput::Items(items)) = output.main else {
        panic!("expected session items");
    };
    assert_eq!(
        items.quantities().as_slice(),
        [(DataCategory::SessionItem, 1)]
    );
    items.accept(|_| ());
    output.metrics.unwrap().accept(|_| ());
    handle.assert_no_outcomes();
}
