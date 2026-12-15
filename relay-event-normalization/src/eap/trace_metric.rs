//! Normalizations specific to trace metrics.

use std::{borrow::Cow, sync::LazyLock};

use regex::Regex;
use relay_base_schema::metrics::MetricUnit;
use relay_event_schema::protocol::TraceMetric;
use relay_protocol::{Annotated, FiniteF64, Value};

use crate::PerformanceScoreConfig;
use crate::event::{compute_scores, insert_component_score};

/// Name prefix shared by all web vital metrics.
const WEB_VITAL_PREFIX: &str = "browser.web_vital.";

/// Returned by [`normalize_metric_name`].
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("Metric has an invalid name")]
pub struct InvalidMetricName;

/// Normalizes a trace metric name.
///
/// Metric names cannot be empty, must only consist of ASCII alphanumerics, underscores, dashes, and periods.
/// The implementation will replace dashes with underscores.
///
/// Empty metric names are rejected with [`InvalidMetricName`].
pub fn normalize_metric_name(metric: &mut TraceMetric) -> Result<(), InvalidMetricName> {
    static NORMALIZE_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new("[^a-zA-Z0-9_.]+").unwrap());

    let name = metric.name.value_mut().as_mut();
    let Some(name) = name.filter(|s| !s.trim().is_empty()) else {
        return Err(InvalidMetricName);
    };

    if let Cow::Owned(new_name) = NORMALIZE_RE.replace_all(name, "_") {
        *name = new_name;
    }

    Ok(())
}

/// Strips custom metric units, replacing them with [`MetricUnit::None`].
///
/// Only known unit families (duration, information, fraction) are allowed.
pub fn normalize_metric_unit(metric: &mut TraceMetric) {
    if let Some(MetricUnit::Custom(_)) = metric.unit.value() {
        metric.unit = Annotated::new(MetricUnit::None);
    }
}

/// Writes the `score.*` attributes of a web vital metric.
///
/// This is the metric counterpart of
/// [`normalize_performance_score`](crate::normalize_performance_score): the vital's value is
/// the metric value, and only the scores of that vital are written.
pub fn normalize_performance_score(
    metric: &mut TraceMetric,
    performance_score: Option<&PerformanceScoreConfig>,
) {
    let Some(performance_score) = performance_score else {
        return;
    };
    let Some(name) = metric.name.as_str() else {
        return;
    };
    if !name.starts_with(WEB_VITAL_PREFIX) {
        return;
    }
    let value = metric.value.value().and_then(Value::as_f64);
    let Some(value) = value.and_then(FiniteF64::new) else {
        return;
    };

    // A score component like `lcp` belongs to the metric `browser.web_vital.lcp`.
    let is_vital = |measurement: &str| {
        relay_conventions::canonical(measurement).and_then(|key| key.strip_suffix(".value"))
            == Some(name)
    };

    for profile in &performance_score.profiles {
        let Some(condition) = &profile.condition else {
            continue;
        };
        if !condition.matches(metric) {
            continue;
        }
        let Some(scores) = compute_scores(profile, |m| is_vital(m).then_some(Some(value))) else {
            continue;
        };

        let attributes = metric.attributes.get_or_insert_with(Default::default);
        for component in scores.components {
            if is_vital(component.measurement) {
                insert_component_score(attributes, component);
            }
        }

        break; // Stop after the first matching profile.
    }
}

#[cfg(test)]
mod tests {
    use relay_protocol::{Annotated, SerializableAnnotated};
    use serde_json::json;

    use super::*;

    fn metric(name: impl Into<String>) -> TraceMetric {
        TraceMetric {
            name: Annotated::new(name.into()),
            ..Default::default()
        }
    }

    macro_rules! assert_metric_name {
        ($name:expr, err) => {{
            assert_eq!(
                normalize_metric_name(&mut metric($name)),
                Err(InvalidMetricName)
            )
        }};
        ($name:expr, $expected:expr) => {{
            let mut metric = metric($name);
            assert_eq!(normalize_metric_name(&mut metric), Ok(()));
            let name = metric.name.value_mut().as_mut().unwrap();
            assert_eq!(name, $expected);
        }};
    }

    #[test]
    fn test_normalize_name_invalid() {
        assert_metric_name!("", err);
        assert_metric_name!("     ", err);
    }

    #[test]
    fn test_normalize_metric_name() {
        assert_metric_name!("foo.bar123", "foo.bar123");
        assert_metric_name!("foo bar", "foo_bar");
        assert_metric_name!("foo!@#bar", "foo_bar");
        assert_metric_name!("   foo.bar    ", "_foo.bar_");
        assert_metric_name!("unicøøde", "unic_de");
    }

    #[test]
    fn test_normalize_metric_unit_strips_custom() {
        use relay_base_schema::metrics::DurationUnit;

        let mut m = metric("test");
        m.unit = Annotated::new(MetricUnit::Custom("customunit".parse().unwrap()));
        normalize_metric_unit(&mut m);
        assert_eq!(m.unit.value(), Some(&MetricUnit::None));

        let mut m = metric("test");
        m.unit = Annotated::new(MetricUnit::Duration(DurationUnit::Second));
        normalize_metric_unit(&mut m);
        assert_eq!(
            m.unit.value(),
            Some(&MetricUnit::Duration(DurationUnit::Second))
        );

        let mut m = metric("test");
        m.unit = Annotated::new(MetricUnit::None);
        normalize_metric_unit(&mut m);
        assert_eq!(m.unit.value(), Some(&MetricUnit::None));
    }

    fn performance_score_config() -> PerformanceScoreConfig {
        serde_json::from_value(json!({
            "profiles": [{
                "name": "Desktop",
                "scoreComponents": [
                    {"measurement": "fcp", "weight": 0.15, "p10": 900, "p50": 1600, "optional": true},
                    {"measurement": "lcp", "weight": 0.30, "p10": 1200, "p50": 2400, "optional": true},
                    {"measurement": "cls", "weight": 0.25, "p10": 0.1, "p50": 0.25, "optional": true},
                ],
                // Mirrors the browser conditions in Sentry's project config.
                "condition": {
                    "op": "or",
                    "inner": [
                        {"op": "eq", "name": "event.contexts.browser.name", "value": "Chrome"},
                        {"op": "eq", "name": "span.attributes.browser.name.value", "value": "Chrome"},
                        {"op": "eq", "name": "trace_metric.attributes.browser.name.value", "value": "Chrome"},
                    ],
                },
            }]
        }))
        .unwrap()
    }

    fn web_vital_metric(name: &str, browser: &str) -> TraceMetric {
        Annotated::<TraceMetric>::from_json(&format!(
            r#"{{
                "name": "{name}",
                "type": "distribution",
                "value": 2400.0,
                "attributes": {{"browser.name": {{"type": "string", "value": "{browser}"}}}}
            }}"#
        ))
        .unwrap()
        .into_value()
        .unwrap()
    }

    #[test]
    fn test_performance_score_web_vital_metric() {
        let mut metric = web_vital_metric("browser.web_vital.lcp", "Chrome");
        normalize_performance_score(&mut metric, Some(&performance_score_config()));

        insta::assert_json_snapshot!(SerializableAnnotated(&metric.attributes), @r#"
        {
          "browser.name": {
            "type": "string",
            "value": "Chrome"
          },
          "score.lcp": {
            "type": "double",
            "value": 0.4999999995
          },
          "score.ratio.lcp": {
            "type": "double",
            "value": 0.4999999995
          },
          "score.weight.lcp": {
            "type": "double",
            "value": 1.0
          }
        }
        "#);
    }

    #[test]
    fn test_performance_score_skips_other_metrics() {
        let config = performance_score_config();

        // Not a web vital, a vital without a score component, and a profile that does not match.
        for (name, browser) in [
            ("my.metric", "Chrome"),
            ("browser.web_vital.inp", "Chrome"),
            ("browser.web_vital.lcp", "Firefox"),
        ] {
            let mut metric = web_vital_metric(name, browser);
            let expected = metric.clone();
            normalize_performance_score(&mut metric, Some(&config));
            assert_eq!(metric, expected, "{name} on {browser}");
        }
    }
}
