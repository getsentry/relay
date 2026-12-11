use relay_protocol::{
    Annotated, Array, Empty, FromValue, Getter, IntoValue, Object, SkipSerialization, Value,
};
use std::collections::BTreeMap;
use std::fmt::{self, Display};

use relay_base_schema::metrics::MetricUnit;
use serde::{Deserialize, Serialize, Serializer};

use crate::processor::ProcessValue;
use crate::protocol::{Attributes, SpanId, Timestamp, TraceId};

pub mod container;

#[derive(Clone, Debug, Default, PartialEq, Empty, FromValue, IntoValue, ProcessValue)]
#[metastructure(process_func = "process_trace_metric", value_type = "TraceMetric")]
pub struct TraceMetric {
    /// Timestamp when the metric was created.
    #[metastructure(required = true)]
    pub timestamp: Annotated<Timestamp>,

    /// The ID of the trace the metric belongs to.
    #[metastructure(required = true, trim = false)]
    pub trace_id: Annotated<TraceId>,

    /// The Span this metric belongs to.
    #[metastructure(required = false, trim = false)]
    pub span_id: Annotated<SpanId>,

    /// The metric name.
    #[metastructure(required = true, trim = false)]
    pub name: Annotated<String>,

    /// The metric type.
    #[metastructure(required = true, field = "type")]
    pub ty: Annotated<MetricType>,

    /// The metric unit.
    #[metastructure(required = false)]
    pub unit: Annotated<MetricUnit>,

    /// The metric value.
    ///
    /// Should be constrained to a number, except for [`MetricType::Histogram`] metrics which can
    /// contain a [`HistogramValue`].
    #[metastructure(pii = "maybe", required = true, trim = false)]
    pub value: Annotated<Value>,

    /// Arbitrary attributes on a metric.
    #[metastructure(pii = "maybe", trim = false)]
    pub attributes: Annotated<Attributes>,

    /// Additional arbitrary fields for forwards compatibility.
    #[metastructure(additional_properties, retain = false)]
    pub other: Object<Value>,
}

/// The value of a [`MetricType::Histogram`] trace metric, a pre-aggregated histogram data point.
///
/// Only non-empty buckets, lowest to highest, with inclusive bounds.
#[derive(Clone, Debug, Default, PartialEq, Empty, FromValue, IntoValue)]
pub struct HistogramValue {
    /// The sum of all observations, approximated from the buckets if the source has none.
    pub sum: Annotated<f64>,

    /// The amount of observations.
    pub count: Annotated<u64>,

    /// The smallest observation, or the lower bound of the first bucket.
    pub min: Annotated<f64>,

    /// The largest observation, or the upper bound of the last bucket.
    pub max: Annotated<f64>,

    /// The bucket layout of the source histogram, `explicit` or `exponential`.
    pub kind: Annotated<String>,

    /// The scale of the stored buckets, only for exponential histograms.
    pub scale: Annotated<i64>,

    /// How often neighbouring buckets were merged, `0` for the original buckets.
    pub merge_shift: Annotated<u64>,

    /// The lower bounds of the buckets.
    pub bucket_lowers: Annotated<Array<f64>>,

    /// The upper bounds of the buckets.
    pub bucket_uppers: Annotated<Array<f64>>,

    /// The amount of observations in each bucket.
    pub bucket_counts: Annotated<Array<u64>>,

    /// Additional arbitrary fields for forwards compatibility.
    #[metastructure(additional_properties)]
    pub other: Object<Value>,
}

/// Relay specific metadata embedded into the trace metric item.
///
/// This metadata is purely an internal protocol extension used by Relay,
/// no one except Relay should be sending this data, nor should anyone except Relay rely on it.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TraceMetricHeader {
    /// Original (calculated) size of the trace metric item when it was first received by a Relay.
    ///
    /// If this value exists, Relay uses it as quantity for all outcomes emitted to the
    /// trace metric byte data category.
    pub byte_size: Option<u64>,

    /// Forward compatibility for additional headers.
    #[serde(flatten)]
    pub other: BTreeMap<String, Value>,
}

impl Getter for TraceMetric {
    fn get_value(&self, path: &str) -> Option<relay_protocol::Val<'_>> {
        Some(match path.strip_prefix("trace_metric.")? {
            "name" => self.name.as_str()?.into(),
            path => {
                let key = path.strip_prefix("attributes.")?;
                let key = key.strip_suffix(".value")?;
                self.attributes.value()?.get_value(key)?.into()
            }
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MetricType {
    /// A gauge metric represents a single numerical value that can arbitrarily go up and down.
    Gauge,
    /// A distribution metric represents a collection of values that can be aggregated.
    Distribution,
    /// A counter metric represents a single numerical value.
    Counter,
    /// A data point of a pre-aggregated histogram.
    ///
    /// Histograms are accepted from all sources, but the product requires the fields set by the OTLP integration to function correctly.
    Histogram,
    /// An exemplar of a pre-aggregated data point, a single observation linked to a trace.
    ///
    /// Exemplars are accepted from all sources, but the product only supports them from the OTLP
    /// integration.
    Exemplar,
    /// Unknown type, for forward compatibility.
    Unknown(String),
}

impl MetricType {
    fn as_str(&self) -> &str {
        match self {
            MetricType::Gauge => "gauge",
            MetricType::Distribution => "distribution",
            MetricType::Counter => "counter",
            MetricType::Histogram => "histogram",
            MetricType::Exemplar => "exemplar",
            MetricType::Unknown(s) => s.as_str(),
        }
    }
}

impl Display for MetricType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

impl From<String> for MetricType {
    fn from(value: String) -> Self {
        match value.as_str() {
            "gauge" => MetricType::Gauge,
            "distribution" => MetricType::Distribution,
            "counter" => MetricType::Counter,
            "histogram" => MetricType::Histogram,
            "exemplar" => MetricType::Exemplar,
            _ => MetricType::Unknown(value),
        }
    }
}

impl FromValue for MetricType {
    fn from_value(value: Annotated<Value>) -> Annotated<Self> {
        match String::from_value(value) {
            Annotated(Some(value), meta) => Annotated(Some(value.into()), meta),
            Annotated(None, meta) => Annotated(None, meta),
        }
    }
}

impl IntoValue for MetricType {
    fn into_value(self) -> Value {
        Value::String(self.to_string())
    }

    fn serialize_payload<S>(&self, s: S, _behavior: SkipSerialization) -> Result<S::Ok, S::Error>
    where
        Self: Sized,
        S: Serializer,
    {
        Serialize::serialize(self.as_str(), s)
    }
}

impl ProcessValue for MetricType {}

impl Empty for MetricType {
    #[inline]
    fn is_empty(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use relay_protocol::SerializableAnnotated;

    #[test]
    fn test_trace_metric_serialization() {
        let json = r#"{
            "timestamp": 1544719860.0,
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "span_id": "eee19b7ec3c1b174",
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
        }"#;

        let data = Annotated::<TraceMetric>::from_json(json).unwrap();

        insta::assert_json_snapshot!(SerializableAnnotated(&data), @r###"
        {
          "timestamp": 1544719860.0,
          "trace_id": "5b8efff798038103d269b633813fc60c",
          "span_id": "eee19b7ec3c1b174",
          "name": "http.request.duration",
          "type": "distribution",
          "value": 123.45,
          "attributes": {
            "http.method": {
              "type": "string",
              "value": "GET"
            },
            "http.status_code": {
              "type": "integer",
              "value": "200"
            }
          }
        }
        "###);
    }

    #[test]
    fn test_trace_metric_with_custom_unit_preserved() {
        let json = r#"{
            "timestamp": 1544719860.0,
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "name": "custom.metric",
            "type": "counter",
            "value": 42,
            "unit": "customunit"
        }"#;

        let data = Annotated::<TraceMetric>::from_json(json).unwrap();
        let trace_metric = data.value().unwrap();

        assert_eq!(
            trace_metric.unit.value(),
            Some(&MetricUnit::Custom("customunit".parse().unwrap()))
        );
    }

    #[test]
    fn test_trace_metric_with_nil_uuid() {
        let json = r#"{
            "timestamp": 1544719860.0,
            "trace_id": "00000000000000000000000000000000",
            "name": "custom.metric",
            "type": "counter",
            "value": 42
        }"#;

        let data = Annotated::<TraceMetric>::from_json(json).unwrap();
        let trace_metric = data.value().unwrap();

        assert!(!trace_metric.trace_id.value().unwrap().is_nil());

        insta::assert_debug_snapshot!(trace_metric.trace_id.meta(), @r#"
        Meta {
            remarks: [
                Remark {
                    ty: Substituted,
                    rule_id: "nil_trace_id",
                    range: None,
                },
            ],
            errors: [],
            original_length: None,
            original_value: None,
        }
        "#);
    }
}
