use std::collections::HashMap;

use chrono::{DateTime, Utc};
use prost_types::Timestamp;
use relay_base_schema::metrics::MetricUnit;
use relay_event_schema::protocol::trace_metric;
use relay_event_schema::protocol::{
    Attributes, HistogramValue, MetricType, SpanId, SpanV2, TraceMetric,
};
use relay_protocol::{Annotated, Array, FromValue, Value};
use relay_quotas::Scoping;
use sentry_protos::snuba::v1::{AnyValue, TraceItem, TraceItemType, any_value};
use uuid::Uuid;

use crate::envelope::WithHeader;
use crate::managed::Managed;
use crate::processing::trace_metrics::utils::{
    BUCKET_COUNTS, BUCKET_LOWERS, BUCKET_UPPERS, HISTOGRAM_COUNT, HISTOGRAM_KIND, HISTOGRAM_MAX,
    HISTOGRAM_MERGE_SHIFT, HISTOGRAM_MIN, HISTOGRAM_SCALE,
};
use crate::processing::trace_metrics::{Error, Result};
use crate::processing::trace_metrics::{store, utils};
use crate::processing::utils::store::{
    extract_client_sample_rate, extract_conversation_id, extract_meta_attributes,
    extract_server_sample_rate, extract_session_id, quantities_to_trace_item_outcomes,
    uuid_to_item_id,
};
use crate::processing::{self, Counted, Retention};
use crate::services::outcome::DiscardReason;
use crate::services::store::StoreTraceItem;

macro_rules! required {
    ($value:expr) => {{
        match $value {
            Annotated(Some(value), _) => value,
            Annotated(None, meta) => {
                relay_log::debug!(
                    "dropping trace metric because of missing required field {} with meta {meta:?}",
                    stringify!($value),
                );
                return Err(Error::Invalid(DiscardReason::InvalidTraceMetric));
            }
        }
    }};
}

#[derive(Debug, Clone, Copy)]
pub struct Context {
    /// Received time.
    pub received_at: DateTime<Utc>,
    /// Item scoping.
    pub scoping: Scoping,
    /// Item retention.
    pub retention: Retention,
    /// For derived metrics, contains the sample rates of the item this metric was derived from.
    pub derived_sample_rates: Option<SampleRates>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct SampleRates {
    pub client: Option<f64>,
    pub server: Option<f64>,
}

impl SampleRates {
    pub fn from_span(span: &SpanV2) -> Self {
        let Some(attrs) = span.attributes.value() else {
            return Self::default();
        };

        Self {
            client: extract_client_sample_rate(attrs),
            server: extract_server_sample_rate(attrs),
        }
    }
}

pub fn convert(metric: WithHeader<TraceMetric>, ctx: &Context) -> Result<StoreTraceItem> {
    let quantities = metric.quantities();
    let payload_size_bytes = metric
        .header
        .as_ref()
        .and_then(|h| h.byte_size)
        .unwrap_or_default();

    let metric = required!(metric.value);
    let timestamp = required!(metric.timestamp);

    let meta = extract_meta_attributes(&metric, &metric.attributes);
    let mut attrs = metric.attributes.0.unwrap_or_default();
    let metric_type = required!(metric.ty);
    let value = match (&metric_type, required!(metric.value)) {
        (MetricType::Histogram, value @ Value::Object(_)) => explode_histogram(value, &mut attrs)?,
        (_, value) => extract_numeric_value(value)?,
    };
    let fields = FieldAttributes {
        metric_name: required!(metric.name),
        metric_type,
        metric_unit: metric.unit.into_value(),
        value,
        timestamp,
        span_id: metric.span_id.into_value(),
        payload_size_bytes,
    };

    // Derived metrics inherit the sample rates of their source span.
    let derived_sample_rates = ctx.derived_sample_rates.unwrap_or_default();
    let client_sample_rate = derived_sample_rates
        .client
        .or_else(|| extract_client_sample_rate(&attrs))
        .unwrap_or(1.0);
    let server_sample_rate = derived_sample_rates.server.unwrap_or(1.0);

    let conversation_id = extract_conversation_id(&attrs).unwrap_or_default();
    let session_id = extract_session_id(&attrs).unwrap_or_default();

    let trace_item = TraceItem {
        item_type: TraceItemType::Metric.into(),
        organization_id: ctx.scoping.organization_id.value(),
        project_id: ctx.scoping.project_id.value(),
        received: Some(ts(ctx.received_at)),
        retention_days: ctx.retention.standard.into(),
        downsampled_retention_days: ctx.retention.downsampled.into(),
        timestamp: Some(ts(timestamp.0)),
        trace_id: required!(metric.trace_id).to_string(),
        item_id: uuid_to_item_id(Uuid::new_v7(timestamp.into())),
        attributes: attributes(meta, attrs, fields),
        client_sample_rate,
        server_sample_rate,
        conversation_id,
        session_id,
        outcomes: Some(quantities_to_trace_item_outcomes(quantities, ctx.scoping)),
    };

    Ok(StoreTraceItem { trace_item })
}

fn ts(dt: DateTime<Utc>) -> Timestamp {
    Timestamp {
        seconds: dt.timestamp(),
        nanos: i32::try_from(dt.timestamp_subsec_nanos()).unwrap_or(0),
    }
}

struct FieldAttributes {
    metric_name: String,
    metric_type: MetricType,
    metric_unit: Option<MetricUnit>,
    value: f64,
    timestamp: relay_event_schema::protocol::Timestamp,
    span_id: Option<SpanId>,
    payload_size_bytes: u64,
}

fn extract_numeric_value(value: Value) -> Result<f64> {
    match value {
        Value::F64(v) => Ok(v),
        Value::I64(v) => Ok(v as f64),
        Value::U64(v) => Ok(v as f64),
        _ => Err(Error::Invalid(DiscardReason::InvalidTraceMetric)),
    }
}

/// Moves a [`HistogramValue`] into internal attributes and returns its sum.
///
/// Invalid without a sum or with an invalid bucket element.
fn explode_histogram(value: Value, attributes: &mut Attributes) -> Result<f64> {
    let histogram = HistogramValue::from_value(Annotated::new(value));
    let HistogramValue {
        sum,
        count,
        min,
        max,
        kind,
        scale,
        merge_shift,
        bucket_lowers,
        bucket_uppers,
        bucket_counts,
        other: _,
    } = required!(histogram);
    let sum = required!(sum);

    let saturating = |value: u64| i64::try_from(value).unwrap_or(i64::MAX);
    if let Some(count) = count.into_value() {
        attributes.insert(HISTOGRAM_COUNT, saturating(count));
    }
    if let Some(min) = min.into_value() {
        attributes.insert(HISTOGRAM_MIN, min);
    }
    if let Some(max) = max.into_value() {
        attributes.insert(HISTOGRAM_MAX, max);
    }
    if let Some(kind) = kind.into_value() {
        attributes.insert(HISTOGRAM_KIND, kind);
    }
    if let Some(scale) = scale.into_value() {
        attributes.insert(HISTOGRAM_SCALE, scale);
    }
    if let Some(shift) = merge_shift.into_value() {
        attributes.insert(HISTOGRAM_MERGE_SHIFT, saturating(shift));
    }
    if let Some(lowers) = bucket_array(bucket_lowers)? {
        attributes.insert(BUCKET_LOWERS, lowers);
    }
    if let Some(uppers) = bucket_array(bucket_uppers)? {
        attributes.insert(BUCKET_UPPERS, uppers);
    }
    if let Some(counts) = bucket_array(bucket_counts)? {
        let counts: Vec<_> = counts.into_iter().map(saturating).collect();
        attributes.insert(BUCKET_COUNTS, counts);
    }

    Ok(sum)
}

/// Errors if any element is invalid.
fn bucket_array<T>(array: Annotated<Array<T>>) -> Result<Option<Vec<T>>> {
    let Some(array) = array.into_value() else {
        return Ok(None);
    };

    array
        .into_iter()
        .map(Annotated::into_value)
        .collect::<Option<_>>()
        .map(Some)
        .ok_or(Error::Invalid(DiscardReason::InvalidTraceMetric))
}

fn attributes(
    meta: HashMap<String, AnyValue>,
    attributes: Attributes,
    fields: FieldAttributes,
) -> HashMap<String, AnyValue> {
    let mut result = meta;
    // +N, one for each field attribute added and some extra for potential meta.
    result.reserve(attributes.0.len() + 15);

    processing::utils::store::convert_attributes_into(&mut result, attributes);

    let FieldAttributes {
        metric_name,
        metric_type,
        metric_unit,
        value,
        timestamp,
        span_id,
        payload_size_bytes,
    } = fields;

    result.insert(
        "sentry.metric_name".to_owned(),
        AnyValue {
            value: Some(any_value::Value::StringValue(metric_name.clone())),
        },
    );

    result.insert(
        "sentry.metric_type".to_owned(),
        AnyValue {
            value: Some(any_value::Value::StringValue(metric_type.to_string())),
        },
    );

    // Add a key name matching the metric name to workaround current co-occuring attributes limitations.
    result.insert(
        format!("sentry._internal.cooccuring.name.{metric_name}"),
        AnyValue {
            value: Some(any_value::Value::BoolValue(true)),
        },
    );

    if let Some(metric_unit) = metric_unit {
        result.insert(
            "sentry.metric_unit".to_owned(),
            AnyValue {
                value: Some(any_value::Value::StringValue(metric_unit.to_string())),
            },
        );
    }

    result.insert(
        "sentry.value".to_owned(),
        AnyValue {
            value: Some(any_value::Value::DoubleValue(value)),
        },
    );

    let timestamp_nanos = timestamp
        .into_inner()
        .timestamp_nanos_opt()
        .unwrap_or_default();

    result.insert(
        "sentry.timestamp_precise".to_owned(),
        AnyValue {
            value: Some(any_value::Value::IntValue(timestamp_nanos)),
        },
    );

    if let Some(span_id) = span_id {
        result.insert(
            "sentry.span_id".to_owned(),
            AnyValue {
                value: Some(any_value::Value::StringValue(span_id.to_string())),
            },
        );
    }

    result.insert(
        "sentry.payload_size_bytes".to_owned(),
        AnyValue {
            value: Some(any_value::Value::IntValue(payload_size_bytes as i64)),
        },
    );

    result
}

/// Produce the supplied webvital trace metrics to kafka.
/// This is required right now to double-write these webvitals as trace metrics, while we
/// still write the vitals as spans.  Eventually, the sdks will natively emit metrics and we
/// can remove this code.
pub fn produce_webvitals_metrics(
    s: processing::StoreHandle<'_>,
    span: &Managed<Box<crate::services::store::StoreSpanV2>>,
    metrics: Vec<TraceMetric>,
) {
    for metric in metrics {
        let trace_metric_headers = trace_metric::TraceMetricHeader {
            byte_size: Some(utils::calculate_size(&metric)),
            other: std::collections::BTreeMap::default(),
        };

        let wheader = crate::envelope::WithHeader {
            header: trace_metric_headers.into(),
            value: metric.into(),
        };

        if let Ok(mut item) = store::convert(
            wheader,
            &store::Context {
                received_at: span.received_at(),
                scoping: span.scoping(),
                retention: processing::Retention {
                    standard: span.retention_days,
                    downsampled: span.downsampled_retention_days,
                },
                // Carry sample rates from the origin span so that metrics can be extrapolated.
                derived_sample_rates: Some(SampleRates::from_span(&span.item)),
            },
        ) {
            // Clear outcomes for these metrics, as we don't want them billed.
            item.trace_item.outcomes = None;
            s.send_to_store(span.wrap(item));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use relay_base_schema::organization::OrganizationId;
    use relay_base_schema::project::ProjectId;
    use relay_event_schema::protocol::{Attribute, AttributeType, AttributeValue};
    use relay_protocol::FromValue;
    use relay_protocol::Object;
    use relay_quotas::Scoping;

    use crate::processing::Retention;

    use super::*;

    macro_rules! trace_metric {
        ($($tt:tt)*) => {{
           WithHeader {
               header: Some(relay_event_schema::protocol::TraceMetricHeader {
                   byte_size: Some(420),
                   other: Default::default(),
               }),
               value: TraceMetric::from_value(serde_json::json!($($tt)*).into())
           }
        }};
    }

    fn test_context() -> Context {
        Context {
            received_at: DateTime::from_timestamp(1, 0).unwrap(),
            scoping: Scoping {
                organization_id: OrganizationId::new(1),
                project_id: ProjectId::new(42),
                project_key: "12333333333333333333333333333333".parse().unwrap(),
                key_id: Some(3),
            },
            retention: Retention {
                standard: 42,
                downsampled: 43,
            },
            derived_sample_rates: None,
        }
    }

    fn sample_rate_attribute(rate: f64) -> Annotated<Attribute> {
        Annotated::new(Attribute {
            value: AttributeValue {
                ty: Annotated::new(AttributeType::Double),
                value: Annotated::new(Value::F64(rate)),
            },
            other: Object::new(),
        })
    }

    #[test]
    fn test_trace_metric_conversion() {
        let metric = trace_metric!({
            "timestamp": 946684800.0,
            "trace_id": "5B8EFFF798038103D269B633813FC60C",
            "span_id": "EEE19B7EC3C1B174",
            "name": "http.request.duration",
            "type": "distribution",
            "value": 123.45,
            "attributes": {
                "http.method": {
                    "value": "GET",
                    "type": "string"
                },
                "http.status_code": {
                    "value": "200",
                    "type": "integer"
                }
            }
        });

        let result = convert(metric, &test_context()).unwrap();
        let attributes = result
            .trace_item
            .attributes
            .into_iter()
            .collect::<BTreeMap<_, _>>();

        assert!(attributes.contains_key("sentry.metric_name"));
        assert!(attributes.contains_key("sentry.metric_type"));
        assert!(attributes.contains_key("sentry.value"));
        assert!(attributes.contains_key("http.method"));
        assert!(attributes.contains_key("http.status_code"));
    }

    #[test]
    fn test_trace_metric_conversation_and_session_id() {
        let metric = trace_metric!({
            "timestamp": 946684800.0,
            "trace_id": "5B8EFFF798038103D269B633813FC60C",
            "name": "gen_ai.client.token.usage",
            "type": "distribution",
            "value": 123.45,
            "attributes": {
                "gen_ai.conversation.id": {
                    "value": "conversation-123",
                    "type": "string"
                },
                "session.id": {
                    "value": "3f8a1c52-9d7e-4b60-8c1f-2e5d7a9b0c34",
                    "type": "string"
                }
            }
        });

        let item = convert(metric, &test_context()).unwrap().trace_item;

        assert_eq!(item.conversation_id, "conversation-123");
        assert_eq!(item.session_id, "3f8a1c52-9d7e-4b60-8c1f-2e5d7a9b0c34");
    }

    #[test]
    fn test_histogram_conversion() {
        let metric = trace_metric!({
            "timestamp": 946684800.0,
            "trace_id": "5B8EFFF798038103D269B633813FC60C",
            "name": "http.server.duration",
            "type": "histogram",
            "value": {
                "sum": 30.0,
                "count": 3,
                "min": 5.0,
                "max": 15.0,
                "kind": "exponential",
                "scale": 2,
                "merge_shift": 1,
                "bucket_lowers": [5.0],
                "bucket_uppers": [15.0],
                "bucket_counts": [3]
            }
        });

        let result = convert(metric, &test_context()).unwrap();
        let attributes = result
            .trace_item
            .attributes
            .into_iter()
            .collect::<BTreeMap<_, _>>();

        insta::assert_debug_snapshot!(attributes, @r#"
        {
            "sentry._internal.bucket_counts": AnyValue {
                value: Some(
                    ArrayValue(
                        ArrayValue {
                            values: [
                                AnyValue {
                                    value: Some(
                                        IntValue(
                                            3,
                                        ),
                                    ),
                                },
                            ],
                        },
                    ),
                ),
            },
            "sentry._internal.bucket_lowers": AnyValue {
                value: Some(
                    ArrayValue(
                        ArrayValue {
                            values: [
                                AnyValue {
                                    value: Some(
                                        DoubleValue(
                                            5.0,
                                        ),
                                    ),
                                },
                            ],
                        },
                    ),
                ),
            },
            "sentry._internal.bucket_uppers": AnyValue {
                value: Some(
                    ArrayValue(
                        ArrayValue {
                            values: [
                                AnyValue {
                                    value: Some(
                                        DoubleValue(
                                            15.0,
                                        ),
                                    ),
                                },
                            ],
                        },
                    ),
                ),
            },
            "sentry._internal.cooccuring.name.http.server.duration": AnyValue {
                value: Some(
                    BoolValue(
                        true,
                    ),
                ),
            },
            "sentry._internal.histogram_count": AnyValue {
                value: Some(
                    IntValue(
                        3,
                    ),
                ),
            },
            "sentry._internal.histogram_kind": AnyValue {
                value: Some(
                    StringValue(
                        "exponential",
                    ),
                ),
            },
            "sentry._internal.histogram_max": AnyValue {
                value: Some(
                    DoubleValue(
                        15.0,
                    ),
                ),
            },
            "sentry._internal.histogram_merge_shift": AnyValue {
                value: Some(
                    IntValue(
                        1,
                    ),
                ),
            },
            "sentry._internal.histogram_min": AnyValue {
                value: Some(
                    DoubleValue(
                        5.0,
                    ),
                ),
            },
            "sentry._internal.histogram_scale": AnyValue {
                value: Some(
                    IntValue(
                        2,
                    ),
                ),
            },
            "sentry.metric_name": AnyValue {
                value: Some(
                    StringValue(
                        "http.server.duration",
                    ),
                ),
            },
            "sentry.metric_type": AnyValue {
                value: Some(
                    StringValue(
                        "histogram",
                    ),
                ),
            },
            "sentry.payload_size_bytes": AnyValue {
                value: Some(
                    IntValue(
                        420,
                    ),
                ),
            },
            "sentry.timestamp_precise": AnyValue {
                value: Some(
                    IntValue(
                        946684800000000000,
                    ),
                ),
            },
            "sentry.value": AnyValue {
                value: Some(
                    DoubleValue(
                        30.0,
                    ),
                ),
            },
        }
        "#);
    }

    #[test]
    fn test_histogram_conversion_invalid() {
        let cases = [
            ("missing sum", serde_json::json!({"count": 3})),
            (
                "invalid bucket",
                serde_json::json!({"sum": 1.0, "bucket_counts": [1, "a"]}),
            ),
        ];

        for (case, value) in cases {
            let metric = trace_metric!({
                "timestamp": 946684800.0,
                "trace_id": "5B8EFFF798038103D269B633813FC60C",
                "name": "http.server.duration",
                "type": "histogram",
                "value": value
            });

            assert!(
                matches!(
                    convert(metric, &test_context()),
                    Err(Error::Invalid(DiscardReason::InvalidTraceMetric))
                ),
                "{case}"
            );
        }
    }

    #[test]
    fn test_histogram_conversion_numeric_value() {
        let metric = trace_metric!({
            "timestamp": 946684800.0,
            "trace_id": "5B8EFFF798038103D269B633813FC60C",
            "name": "http.server.duration",
            "type": "histogram",
            "value": 12.5
        });

        let result = convert(metric, &test_context()).unwrap();
        assert_eq!(
            result.trace_item.attributes["sentry.value"].value,
            Some(any_value::Value::DoubleValue(12.5))
        );
    }

    #[test]
    fn test_direct_metric_reads_client_sample_rate_from_attributes() {
        let metric = trace_metric!({
            "timestamp": 946684800.0,
            "trace_id": "5B8EFFF798038103D269B633813FC60C",
            "name": "http.request.duration",
            "type": "distribution",
            "value": 123.45,
            "attributes": {
                "sentry.client_sample_rate": {
                    "value": 0.25,
                    "type": "double"
                },
                "sentry.server_sample_rate": {
                    "value": 0.1,
                    "type": "double"
                }
            }
        });

        let result = convert(metric, &test_context()).unwrap();

        assert_eq!(result.trace_item.client_sample_rate, 0.25);
        // Relay never samples directly submitted metrics, so a server sample rate attribute
        // must not influence the item's weight.
        assert_eq!(result.trace_item.server_sample_rate, 1.0);
    }

    #[test]
    fn test_derived_metric_inherits_sample_rates() {
        let metric = trace_metric!({
            "timestamp": 946684800.0,
            "trace_id": "5B8EFFF798038103D269B633813FC60C",
            "name": "browser.web_vital.lcp",
            "type": "distribution",
            "value": 1200.0,
            "attributes": {
                "sentry.client_sample_rate": {
                    "value": 0.9,
                    "type": "double"
                }
            }
        });

        let ctx = Context {
            derived_sample_rates: Some(SampleRates {
                client: Some(0.5),
                server: Some(0.1),
            }),
            ..test_context()
        };

        let result = convert(metric, &ctx).unwrap();

        // The source item's rates win over anything on the metric itself.
        assert_eq!(result.trace_item.client_sample_rate, 0.5);
        assert_eq!(result.trace_item.server_sample_rate, 0.1);
    }

    #[test]
    fn test_sample_rates_from_span() {
        let mut attrs = BTreeMap::new();
        attrs.insert(
            "sentry.client_sample_rate".to_owned(),
            sample_rate_attribute(0.5),
        );
        attrs.insert(
            "sentry.server_sample_rate".to_owned(),
            sample_rate_attribute(0.01),
        );
        let span = SpanV2 {
            attributes: Annotated::new(Attributes(attrs)),
            ..Default::default()
        };

        let rates = SampleRates::from_span(&span);
        assert_eq!(rates.client, Some(0.5));
        assert_eq!(rates.server, Some(0.01));

        // Spans without sample rates leave the metric unweighted.
        let rates = SampleRates::from_span(&SpanV2::default());
        assert_eq!(rates.client, None);
        assert_eq!(rates.server, None);
    }

    #[test]
    fn test_extract_client_sample_rate_function() {
        let mut attrs_map = BTreeMap::new();
        let attr = Attribute {
            value: AttributeValue {
                ty: Annotated::new(AttributeType::Double),
                value: Annotated::new(Value::F64(0.5)),
            },
            other: Object::new(),
        };
        attrs_map.insert("sentry.client_sample_rate".to_owned(), Annotated::new(attr));
        let attrs = Attributes(attrs_map);

        let sample_rate = extract_client_sample_rate(&attrs);
        assert_eq!(sample_rate, Some(0.5));

        // Without sample rate attribute
        let empty_attrs = Attributes(BTreeMap::new());
        let default_rate = extract_client_sample_rate(&empty_attrs);
        assert_eq!(default_rate, None);

        // Invalid sample rate
        let invalid_attrs = Attributes(BTreeMap::from([(
            "sentry.client_sample_rate".to_owned(),
            Annotated::new(Attribute {
                value: AttributeValue {
                    ty: Annotated::new(AttributeType::Double),
                    value: Annotated::new(Value::F64(2.0)),
                },
                other: Object::new(),
            }),
        )]));
        let invalid_rate = extract_client_sample_rate(&invalid_attrs);
        assert_eq!(invalid_rate, None);
    }
}
