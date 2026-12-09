//! Monitors protocol and processing for Sentry.
//!
//! [Monitors] allow you to monitor the uptime and performance of any scheduled, recurring job in
//! Sentry. Once implemented, it'll allow you to get alerts and metrics to help you solve errors,
//! detect timeouts, and prevent disruptions to your service.
//!
//! # API
//!
//! The public API documentation is available on [Sentry Docs](https://docs.sentry.io/api/crons/).
//!
//! [monitors]: https://docs.sentry.io/product/crons/

#![doc(
    html_logo_url = "https://raw.githubusercontent.com/getsentry/relay/master/artwork/relay-icon.png",
    html_favicon_url = "https://raw.githubusercontent.com/getsentry/relay/master/artwork/relay-icon.png"
)]
#![warn(missing_docs)]

use std::collections::BTreeMap;
use std::sync::OnceLock;

use relay_base_schema::project::ProjectId;
use relay_event_schema::protocol::{EventId, TraceId};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use unicode_normalization::UnicodeNormalization;
use uuid::Uuid;

/// Maximum length of monitor slugs.
const SLUG_LENGTH: usize = 50;

/// Maximum length of environment names.
const ENVIRONMENT_LENGTH: usize = 64;

/// Error returned during monitor normalization/processing.
#[derive(Debug, thiserror::Error)]
pub enum ProcessCheckInError {
    /// Failed to deserialize the payload.
    #[error("failed to deserialize check in")]
    Json(#[from] serde_json::Error),

    /// Monitor slug was empty after slugification.
    #[error("the monitor slug is empty or invalid")]
    EmptySlug,

    /// Environment name was invalid.
    #[error("the environment is invalid")]
    InvalidEnvironment,

    /// Relay error (somehow, an envelope was missing a check-in).
    #[error("envelope missing a check-in")]
    MissingCheckIn,
}

/// Describes the status of the incoming CheckIn.
#[derive(Clone, Copy, Debug, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckInStatus {
    /// Check-in had no issues during execution.
    Ok,
    /// Check-in failed or otherwise had some issues.
    Error,
    /// Check-in is expectred to complete.
    InProgress,
    /// Monitor did not check in on time.
    Missed,
    /// No status was passed.
    #[serde(other)]
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
#[serde(tag = "type")]
enum Schedule {
    Crontab { value: String },
    Interval { value: u64, unit: IntervalName },
}

#[derive(Clone, Copy, Debug, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum IntervalName {
    Year,
    Month,
    Week,
    Day,
    Hour,
    Minute,
}

/// The monitor configuration payload for upserting monitors during check-in
#[derive(Debug, Deserialize, Serialize)]
pub struct MonitorConfig {
    /// The monitor schedule configuration
    schedule: Schedule,

    /// How long (in minutes) after the expected checkin time will we wait until we consider the
    /// checkin to have been missed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    checkin_margin: Option<u64>,

    /// How long (in minutes) is the check-in allowed to run for in in_progress before it is
    /// considered failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_runtime: Option<u64>,

    /// tz database style timezone string
    #[serde(default, skip_serializing_if = "Option::is_none")]
    timezone: Option<String>,

    /// How many consecutive failed check-ins it takes to create an issue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failure_issue_threshold: Option<u64>,

    /// How many consecutive OK check-ins it takes to resolve an issue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    recovery_threshold: Option<u64>,

    /// Who the owner of the monitor should be. Uses the ActorTuple [0]
    /// identifier format.
    ///
    /// [0]: https://github.com/getsentry/sentry/blob/3644f5c4f2a99073bf925181b5237a6e05c1d6c2/src/sentry/utils/actor.py#L17
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner: Option<String>,

    /// Unknown fields, for forwards-compatibility.
    #[serde(flatten, default)]
    pub other: BTreeMap<String, Value>,
}

/// The trace context sent with a check-in.
#[derive(Debug, Deserialize, Serialize)]
pub struct CheckInTrace {
    /// Trace-ID of the check-in.
    trace_id: TraceId,

    /// Unknown fields, for forwards-compatibility.
    #[serde(flatten, default)]
    pub other: BTreeMap<String, Value>,
}

/// Any contexts sent in the check-in payload.
#[derive(Debug, Deserialize, Serialize)]
pub struct CheckInContexts {
    /// Trace context sent with a check-in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    trace: Option<CheckInTrace>,

    /// Unknown fields, for forwards-compatibility.
    #[serde(flatten, default)]
    pub other: BTreeMap<String, Value>,
}

/// The monitor check-in payload.
#[derive(Debug, Deserialize, Serialize)]
pub struct CheckIn {
    /// Unique identifier of this check-in.
    #[serde(default = "EventId::nil")]
    pub check_in_id: EventId,

    /// Identifier of the monitor for this check-in.
    #[serde(default)]
    pub monitor_slug: String,

    /// Status of this check-in. Defaults to `"unknown"`.
    pub status: CheckInStatus,

    /// The environment to associate the check-in with
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub environment: Option<String>,

    /// Duration of this check since it has started in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration: Option<f64>,

    /// monitor configuration to support upserts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub monitor_config: Option<MonitorConfig>,

    /// Contexts describing the associated environment of the job run.
    /// Only supports trace for now.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contexts: Option<CheckInContexts>,

    /// Unknown fields, for forwards-compatibility.
    #[serde(flatten, default)]
    pub other: BTreeMap<String, Value>,
}

/// Normalizes a monitor check-in payload.
pub fn normalize(check_in: &mut CheckIn) -> Result<(), ProcessCheckInError> {
    // Missed status cannot be ingested, this is computed on the server.
    if check_in.status == CheckInStatus::Missed {
        check_in.status = CheckInStatus::Unknown;
    }

    trim_slug(&mut check_in.monitor_slug);

    if check_in.monitor_slug.is_empty() {
        return Err(ProcessCheckInError::EmptySlug);
    }

    if check_in
        .environment
        .as_ref()
        .is_some_and(|e| e.chars().count() > ENVIRONMENT_LENGTH || e == "." || e == "..")
    {
        return Err(ProcessCheckInError::InvalidEnvironment);
    }

    Ok(())
}

/// Produce a routing hint UUID from a checkin and project id.
pub fn routing_hint(check_in: &CheckIn, project_id: &ProjectId) -> Uuid {
    static NAMESPACE: OnceLock<Uuid> = OnceLock::new();
    let namespace = NAMESPACE
        .get_or_init(|| Uuid::new_v5(&Uuid::NAMESPACE_URL, b"https://sentry.io/crons/#did"));

    // Use the project_id + monitor_slug + monitor env as the routing key hint. This helps ensure
    // monitor check-ins are processed in order by consistently routing check-ins from the same
    // monitor + env combo.
    //
    // Keep this in sync with `CheckinItem.processing_key` in Sentry
    // https://github.com/getsentry/sentry/blob/master/src/sentry/monitors/types.py
    //
    // Also keep the environment in sync with Sentry's `ensure_environment`
    // https://github.com/getsentry/sentry/blob/master/src/sentry/monitors/models.py
    // We translate empty environments to `production`. This needs to be consistent here or we can
    // end up with checkins for the same monitor/env routed to different partitions.

    let slug = slugify_monitor_slug(&check_in.monitor_slug);
    let environment = match check_in.environment.as_deref() {
        Some(environment) if !environment.is_empty() => environment,
        _ => "production",
    };
    let routing_key = format!("{project_id}:{slug}:{environment}");

    Uuid::new_v5(namespace, routing_key.as_bytes())
}

/// Slugifies the monitor slug in the same way as Sentry.
///
/// Keep this in sync with `slugify_monitor_slug` in Sentry, which applies Django's `slugify`,
/// truncates to 50 characters and strips `-`:
/// <https://github.com/getsentry/sentry/blob/master/src/sentry/monitors/types.py>
pub fn slugify_monitor_slug(slug: &str) -> String {
    // Python's `\s` for ASCII, which also matches the separators `\x1c` to `\x1f`.
    fn is_space(c: char) -> bool {
        matches!(c, '\t'..='\r' | '\x1c'..='\x1f' | ' ')
    }

    let mut slugified = String::with_capacity(slug.len());
    let mut in_separator = false;
    for c in slug.nfkd().filter(char::is_ascii) {
        if c == '-' || is_space(c) {
            if !in_separator {
                slugified.push('-');
                in_separator = true;
            }
        } else if c.is_ascii_alphanumeric() || c == '_' {
            slugified.push(c.to_ascii_lowercase());
            in_separator = false;
        }
    }

    let mut slugified = slugified.trim_matches(['-', '_']).to_owned();
    slugified.truncate(SLUG_LENGTH);
    slugified.trim_end_matches('-').to_owned()
}

fn trim_slug(slug: &mut String) {
    if let Some((overflow, _)) = slug.char_indices().nth(SLUG_LENGTH) {
        slug.truncate(overflow);
    }
}

#[cfg(test)]
mod tests {
    use similar_asserts::assert_eq;

    use super::*;

    #[test]
    fn slugify_matches_sentry() {
        // Expected values come from Sentry's `slugify_monitor_slug`.
        let long_hyphen = format!("{}-b", "a".repeat(49));
        let long_underscore = format!("{}_b", "a".repeat(49));
        let cases = [
            ("my-monitor", "my-monitor"),
            ("My Monitor", "my-monitor"),
            ("MyJob", "myjob"),
            ("my_job", "my_job"),
            ("  leading and trailing  ", "leading-and-trailing"),
            ("a - ! - b", "a-b"),
            ("--a--b--", "a-b"),
            ("_-_a_-_", "a"),
            ("a\tb\nc", "a-b-c"),
            ("a\x1cb", "a-b"),
            ("Café Crème", "cafe-creme"),
            ("straße", "strae"),
            ("🦀 crab job", "crab-job"),
            ("🦀🦀", ""),
            ("日本語", ""),
            ("ﬁle", "file"),
            ("Hello, World!", "hello-world"),
            ("a.b.c", "abc"),
            ("ÀÉÎÕÜ", "aeiou"),
            (&long_hyphen, &"a".repeat(49)),
            (&long_underscore, &format!("{}_", "a".repeat(49))),
            (&"x".repeat(60), &"x".repeat(50)),
            ("-", ""),
            ("", ""),
        ];

        for (input, expected) in cases {
            assert_eq!(slugify_monitor_slug(input), expected, "input: {input:?}");
        }
    }

    #[test]
    fn routing_hint_uses_slugified_slug() {
        let check_in = |slug: &str| {
            let json = format!(r#"{{"monitor_slug":"{slug}","status":"ok"}}"#);
            serde_json::from_str::<CheckIn>(&json).unwrap()
        };

        assert_eq!(
            routing_hint(&check_in("My Job"), &ProjectId::new(1)),
            routing_hint(&check_in("my-job"), &ProjectId::new(1)),
        );
    }

    #[test]
    fn truncate_basic() {
        let mut test1 = "test_".repeat(50);
        trim_slug(&mut test1);
        assert_eq!("test_test_test_test_test_test_test_test_test_test_", test1,);

        let mut test2 = "🦀".repeat(SLUG_LENGTH + 10);
        trim_slug(&mut test2);
        assert_eq!("🦀".repeat(SLUG_LENGTH), test2);
    }

    #[test]
    fn serialize_json_roundtrip() {
        let json = r#"{
  "check_in_id": "a460c25ff2554577b920fcfacae4e5eb",
  "monitor_slug": "my-monitor",
  "status": "in_progress",
  "environment": "production",
  "duration": 21.0,
  "contexts": {
    "trace": {
      "trace_id": "8f431b7aa08441bbbd5a0100fd91f9fe"
    }
  }
}"#;

        let check_in = serde_json::from_str::<CheckIn>(json).unwrap();
        let serialized = serde_json::to_string_pretty(&check_in).unwrap();

        assert_eq!(json, serialized);
    }

    #[test]
    fn serialize_with_upsert_short() {
        let json = r#"{
  "check_in_id": "a460c25ff2554577b920fcfacae4e5eb",
  "monitor_slug": "my-monitor",
  "status": "in_progress",
  "monitor_config": {
    "schedule": {
      "type": "crontab",
      "value": "0 * * * *"
    }
  }
}"#;

        let check_in = serde_json::from_str::<CheckIn>(json).unwrap();
        let serialized = serde_json::to_string_pretty(&check_in).unwrap();

        assert_eq!(json, serialized);
    }

    #[test]
    fn serialize_with_upsert_interval() {
        let json = r#"{
  "check_in_id": "a460c25ff2554577b920fcfacae4e5eb",
  "monitor_slug": "my-monitor",
  "status": "in_progress",
  "monitor_config": {
    "schedule": {
      "type": "interval",
      "value": 5,
      "unit": "day"
    },
    "checkin_margin": 5,
    "max_runtime": 10,
    "timezone": "America/Los_Angles",
    "failure_issue_threshold": 3,
    "recovery_threshold": 1
  }
}"#;

        let check_in = serde_json::from_str::<CheckIn>(json).unwrap();
        let serialized = serde_json::to_string_pretty(&check_in).unwrap();

        assert_eq!(json, serialized);
    }

    #[test]
    fn serialize_with_upsert_full() {
        let json = r#"{
  "check_in_id": "a460c25ff2554577b920fcfacae4e5eb",
  "monitor_slug": "my-monitor",
  "status": "in_progress",
  "monitor_config": {
    "schedule": {
      "type": "crontab",
      "value": "0 * * * *"
    },
    "checkin_margin": 5,
    "max_runtime": 10,
    "timezone": "America/Los_Angles",
    "failure_issue_threshold": 3,
    "recovery_threshold": 1,
    "owner": "user:123"
  }
}"#;

        let check_in = serde_json::from_str::<CheckIn>(json).unwrap();
        let serialized = serde_json::to_string_pretty(&check_in).unwrap();

        assert_eq!(json, serialized);
    }

    #[test]
    fn process_simple() {
        let json = r#"{"check_in_id":"a460c25ff2554577b920fcfacae4e5eb","monitor_slug":"my-monitor","status":"ok"}"#;
        let check_in = serde_json::from_str(json).unwrap();
        let rh = routing_hint(&check_in, &ProjectId::new(1));

        // The routing_hint should be consistent for the (project_id, monitor_slug, environment)
        let expected_uuid = Uuid::parse_str("9aa99731-a8e3-5594-9f00-c3e8a62c2b11").unwrap();

        assert_eq!(rh, expected_uuid);
    }

    #[test]
    fn routing_hint_splits_environments() {
        let hint = |env: &str| {
            let json = format!(
                r#"{{"check_in_id":"a460c25ff2554577b920fcfacae4e5eb","monitor_slug":"my-monitor","environment":"{env}","status":"ok"}}"#
            );
            let check_in = serde_json::from_str(&json).unwrap();
            routing_hint(&check_in, &ProjectId::new(1))
        };

        // The consumer groups on (project, slug, environment) and only guarantees order within a
        // group, so environments of one monitor do not need to share a partition.
        assert_ne!(hint("prod"), hint("dev"));
        assert_eq!(hint("prod"), hint("prod"));
        assert_eq!(
            hint("prod"),
            Uuid::parse_str("f97ad155-c5c6-57f4-b748-03a301a14e54").unwrap()
        );
    }

    #[test]
    fn routing_hint_treats_missing_environment_as_production() {
        let hint = |env: Option<&str>| {
            let json = match env {
                Some(env) => format!(
                    r#"{{"check_in_id":"a460c25ff2554577b920fcfacae4e5eb","monitor_slug":"my-monitor","environment":"{env}","status":"ok"}}"#
                ),
                None => r#"{"check_in_id":"a460c25ff2554577b920fcfacae4e5eb","monitor_slug":"my-monitor","status":"ok"}"#.to_owned(),
            };
            let check_in = serde_json::from_str(&json).unwrap();
            routing_hint(&check_in, &ProjectId::new(1))
        };

        // Sentry resolves all three to the same monitor environment, so they have to share a
        // partition or their check-ins can be processed out of order.
        assert_eq!(hint(None), hint(Some("")));
        assert_eq!(hint(None), hint(Some("production")));
    }

    #[test]
    fn process_empty_slug() {
        let json = r#"{
          "check_in_id": "a460c25ff2554577b920fcfacae4e5eb",
          "monitor_slug": "",
          "status": "in_progress"
        }"#;
        let mut check_in = serde_json::from_str(json).unwrap();

        let result = normalize(&mut check_in);
        assert!(matches!(result, Err(ProcessCheckInError::EmptySlug)));
    }

    #[test]
    fn process_dot_segment_environment() {
        for environment in [".", ".."] {
            let mut check_in = CheckIn {
                environment: Some(environment.to_owned()),
                ..serde_json::from_str(r#"{"monitor_slug": "my-job", "status": "ok"}"#).unwrap()
            };
            assert!(
                matches!(
                    normalize(&mut check_in),
                    Err(ProcessCheckInError::InvalidEnvironment)
                ),
                "environment {environment:?} was accepted"
            );
        }
    }

    #[test]
    fn process_dotted_environment() {
        for environment in ["production", "prod.eu", "...", "a..b"] {
            let mut check_in = CheckIn {
                environment: Some(environment.to_owned()),
                ..serde_json::from_str(r#"{"monitor_slug": "my-job", "status": "ok"}"#).unwrap()
            };
            assert!(
                normalize(&mut check_in).is_ok(),
                "environment {environment:?} was rejected"
            );
        }
    }

    #[test]
    fn process_invalid_environment() {
        let json = r#"{
          "check_in_id": "a460c25ff2554577b920fcfacae4e5eb",
          "monitor_slug": "test",
          "status": "in_progress",
          "environment": "1234567890123456789012345678901234567890123456789012345678901234567890"
        }"#;
        let mut check_in = serde_json::from_str(json).unwrap();

        let result = normalize(&mut check_in);
        assert!(matches!(
            result,
            Err(ProcessCheckInError::InvalidEnvironment)
        ));
    }
}
