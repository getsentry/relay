//! Transforms OpenTelemetry metrics to Sentry trace metrics.
//!
//! Every data point becomes one trace metric, and every exemplar an additional `exemplar` trace
//! metric with the same `sentry._internal.point_id`:
//!
//!  - Gauges and cumulative non-monotonic sums become a `gauge`.
//!  - Monotonic delta sums become a `counter`.
//!  - Delta histograms and exponential histograms become a `histogram` with the non-empty
//!    buckets as arrays, downscaled to at most [`MAX_STORED_BUCKETS`] buckets. The
//!    [`HistogramKind`], the exponential scale and the merge shift describe how the stored buckets
//!    relate to the original ones.
//!
//! Other cumulative data, delta non-monotonic sums and summaries are not supported.

use chrono::{DateTime, Utc};
use opentelemetry_proto::tonic::common::v1::{InstrumentationScope, KeyValue};
use opentelemetry_proto::tonic::metrics::v1::{
    AggregationTemporality, Exemplar, ExponentialHistogramDataPoint, HistogramDataPoint,
    Metric as OtelMetric, NumberDataPoint, exemplar, exponential_histogram_data_point, metric,
    number_data_point,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use relay_base_schema::metrics::{DurationUnit, FractionUnit, InformationUnit, MetricUnit};
use relay_conventions::attributes::{SENTRY__ORIGIN, SENTRY__PLATFORM};
use relay_event_schema::protocol::{
    Attributes, MetricType, SpanId, Timestamp, TraceId, TraceMetric,
};
use relay_protocol::{Annotated, Value};

use crate::utils::nanos_to_utc;
use crate::{otel_resource_to_platform, otel_scope_into_attributes, otel_value_to_attribute};

const POINT_ID: &str = "sentry._internal.point_id";
const BUCKET_LOWERS: &str = "sentry._internal.bucket_lowers";
const BUCKET_UPPERS: &str = "sentry._internal.bucket_uppers";
const BUCKET_COUNTS: &str = "sentry._internal.bucket_counts";
const HISTOGRAM_COUNT: &str = "sentry._internal.histogram_count";
const HISTOGRAM_SUM: &str = "sentry._internal.histogram_sum";
const HISTOGRAM_MIN: &str = "sentry._internal.histogram_min";
const HISTOGRAM_MAX: &str = "sentry._internal.histogram_max";
const HISTOGRAM_KIND: &str = "sentry._internal.histogram_kind";
const HISTOGRAM_SCALE: &str = "sentry._internal.histogram_scale";
const HISTOGRAM_MERGE_SHIFT: &str = "sentry._internal.histogram_merge_shift";

const MAX_DOWNSCALE_SHIFT: u32 = i64::BITS - 1;

/// The maximum amount of buckets of a histogram data point, or of each side of an exponential
/// histogram data point, larger data points are rejected.
const MAX_HISTOGRAM_BUCKETS: usize = 160;

/// The maximum amount of non-empty buckets stored for a histogram data point.
const MAX_STORED_BUCKETS: usize = 32;

/// Transforms an OpenTelemetry metric into Sentry trace metrics.
///
/// Returns the converted trace metrics and the amount of data points and exemplars which could not
/// be converted.
pub fn otel_to_sentry_trace_metrics(
    otel_metric: OtelMetric,
    resource: Option<&Resource>,
    scope: Option<&InstrumentationScope>,
) -> (Vec<TraceMetric>, usize) {
    let OtelMetric {
        name,
        description: _,
        unit,
        metadata: _,
        data,
    } = otel_metric;

    let mut attributes = Attributes::default();
    attributes.insert(SENTRY__ORIGIN, "auto.otlp.metrics".to_owned());
    if let Some(platform) = resource.and_then(otel_resource_to_platform) {
        attributes.insert(SENTRY__PLATFORM, platform.to_owned());
    }
    otel_scope_into_attributes(&mut attributes, resource, scope);

    let metric = Metric {
        name,
        unit: otel_unit_to_sentry_unit(&unit),
        attributes,
    };

    let is_delta = |temporality| temporality == AggregationTemporality::Delta as i32;

    let mut metrics = Vec::new();
    let dropped = match data {
        None => 0,
        Some(metric::Data::Gauge(gauge)) => gauge
            .data_points
            .into_iter()
            .map(|point| number_point(&metric, MetricType::Gauge, point, &mut metrics))
            .sum(),
        Some(metric::Data::Sum(sum))
            if sum.is_monotonic && is_delta(sum.aggregation_temporality) =>
        {
            sum.data_points
                .into_iter()
                .map(|point| number_point(&metric, MetricType::Counter, point, &mut metrics))
                .sum()
        }
        // A cumulative up/down counter reports its current value, like a gauge.
        Some(metric::Data::Sum(sum))
            if !sum.is_monotonic
                && sum.aggregation_temporality == AggregationTemporality::Cumulative as i32 =>
        {
            sum.data_points
                .into_iter()
                .map(|point| number_point(&metric, MetricType::Gauge, point, &mut metrics))
                .sum()
        }
        Some(metric::Data::Histogram(histogram)) if is_delta(histogram.aggregation_temporality) => {
            histogram
                .data_points
                .into_iter()
                .map(|point| histogram_point(&metric, point, &mut metrics))
                .sum()
        }
        Some(metric::Data::ExponentialHistogram(histogram))
            if is_delta(histogram.aggregation_temporality) =>
        {
            histogram
                .data_points
                .into_iter()
                .map(|point| exponential_histogram_point(&metric, point, &mut metrics))
                .sum()
        }
        Some(metric::Data::Sum(sum)) => sum
            .data_points
            .iter()
            .map(|point| 1 + point.exemplars.len())
            .sum(),
        Some(metric::Data::Histogram(histogram)) => histogram
            .data_points
            .iter()
            .map(|point| 1 + point.exemplars.len())
            .sum(),
        Some(metric::Data::ExponentialHistogram(histogram)) => histogram
            .data_points
            .iter()
            .map(|point| 1 + point.exemplars.len())
            .sum(),
        Some(metric::Data::Summary(summary)) => summary.data_points.len(),
    };

    (metrics, dropped)
}

/// Converts an OpenTelemetry (UCUM) unit to a Sentry [`MetricUnit`].
///
/// Units without a UCUM mapping fall back to Sentry's unit names.
fn otel_unit_to_sentry_unit(unit: &str) -> Option<MetricUnit> {
    let unit = match unit {
        "us" => MetricUnit::Duration(DurationUnit::MicroSecond),
        "min" => MetricUnit::Duration(DurationUnit::Minute),
        "h" => MetricUnit::Duration(DurationUnit::Hour),
        "d" => MetricUnit::Duration(DurationUnit::Day),

        "By" => MetricUnit::Information(InformationUnit::Byte),
        "kBy" => MetricUnit::Information(InformationUnit::KiloByte),
        "KiBy" => MetricUnit::Information(InformationUnit::KibiByte),
        "MBy" => MetricUnit::Information(InformationUnit::MegaByte),
        "MiBy" => MetricUnit::Information(InformationUnit::MebiByte),
        "GBy" => MetricUnit::Information(InformationUnit::GigaByte),
        "GiBy" => MetricUnit::Information(InformationUnit::GibiByte),
        "TBy" => MetricUnit::Information(InformationUnit::TeraByte),
        "TiBy" => MetricUnit::Information(InformationUnit::TebiByte),
        "PBy" => MetricUnit::Information(InformationUnit::PetaByte),
        "PiBy" => MetricUnit::Information(InformationUnit::PebiByte),
        "EBy" => MetricUnit::Information(InformationUnit::ExaByte),
        "EiBy" => MetricUnit::Information(InformationUnit::ExbiByte),

        "1" => MetricUnit::Fraction(FractionUnit::Ratio),
        "%" => MetricUnit::Fraction(FractionUnit::Percent),

        // Curly braces are UCUM annotations for dimensionless counts, e.g. `{request}`.
        unit if unit.starts_with('{') && unit.ends_with('}') => MetricUnit::None,
        unit => return unit.parse().ok(),
    };
    Some(unit)
}

/// Information shared by all data points of a metric.
struct Metric {
    name: String,
    unit: Option<MetricUnit>,
    attributes: Attributes,
}

/// Information shared by all trace metrics created from the same data point.
struct Point<'a> {
    metric: &'a Metric,
    trace_id: TraceId,
    timestamp: DateTime<Utc>,
    attributes: Attributes,
}

impl<'a> Point<'a> {
    fn new(metric: &'a Metric, time_unix_nano: u64, otel_attributes: Vec<KeyValue>) -> Self {
        let trace_id = TraceId::random();

        let mut attributes = metric.attributes.clone();
        otel_attributes_into(&mut attributes, otel_attributes);
        attributes.insert(POINT_ID, trace_id.to_string());

        Self {
            metric,
            trace_id,
            timestamp: nanos_to_utc(time_unix_nano).unwrap_or_else(Utc::now),
            attributes,
        }
    }

    fn trace_metric(&self, ty: MetricType, value: f64, attributes: Attributes) -> TraceMetric {
        TraceMetric {
            timestamp: Annotated::new(Timestamp(self.timestamp)),
            trace_id: Annotated::new(self.trace_id),
            span_id: Annotated::empty(),
            name: Annotated::new(self.metric.name.clone()),
            ty: Annotated::new(ty),
            unit: Annotated::from(self.metric.unit),
            value: Annotated::new(Value::F64(value)),
            attributes: Annotated::new(attributes),
            other: Default::default(),
        }
    }

    fn exemplars(&self, exemplars: Vec<Exemplar>, metrics: &mut Vec<TraceMetric>) -> usize {
        let mut dropped = 0;
        for exemplar in exemplars {
            match self.exemplar(exemplar) {
                Some(metric) => metrics.push(metric),
                None => dropped += 1,
            }
        }
        dropped
    }

    fn exemplar(&self, exemplar: Exemplar) -> Option<TraceMetric> {
        let Exemplar {
            filtered_attributes,
            time_unix_nano,
            span_id,
            trace_id,
            value,
        } = exemplar;

        let value = match value? {
            exemplar::Value::AsDouble(value) => value,
            exemplar::Value::AsInt(value) => value as f64,
        };
        if !value.is_finite() {
            return None;
        }

        let mut attributes = self.attributes.clone();
        otel_attributes_into(&mut attributes, filtered_attributes);

        let mut metric = self.trace_metric(MetricType::Exemplar, value, attributes);
        if let Some(timestamp) = nanos_to_utc(time_unix_nano) {
            metric.timestamp = Annotated::new(Timestamp(timestamp));
        }
        if let Ok(trace_id) = TraceId::try_from(trace_id.as_slice()) {
            metric.trace_id = Annotated::new(trace_id);
        }
        metric.span_id = SpanId::try_from(span_id.as_slice()).ok().into();

        Some(metric)
    }
}

/// Converts a gauge or sum data point and returns the amount of dropped data.
fn number_point(
    metric: &Metric,
    ty: MetricType,
    point: NumberDataPoint,
    metrics: &mut Vec<TraceMetric>,
) -> usize {
    let NumberDataPoint {
        attributes,
        start_time_unix_nano: _,
        time_unix_nano,
        exemplars,
        flags: _,
        value,
    } = point;

    let dropped = 1 + exemplars.len();
    let value = match value {
        Some(number_data_point::Value::AsDouble(value)) => value,
        Some(number_data_point::Value::AsInt(value)) => value as f64,
        None => return dropped,
    };
    if !value.is_finite() {
        return dropped;
    }

    let point = Point::new(metric, time_unix_nano, attributes);
    metrics.push(point.trace_metric(ty, value, point.attributes.clone()));
    point.exemplars(exemplars, metrics)
}

/// A histogram bucket with inclusive bounds.
struct Bucket {
    lower: f64,
    upper: f64,
    count: u64,
}

impl Bucket {
    fn mid(&self) -> f64 {
        (self.lower + self.upper) / 2.0
    }
}

/// The bucket layout of a histogram data point.
#[derive(Clone, Copy)]
enum HistogramKind {
    /// Buckets with explicit bounds.
    Explicit,
    /// Exponential buckets with base `2^(2^-scale)`.
    ///
    /// The scale is the one after downscaling, so it describes the stored buckets.
    Exponential { scale: i64 },
}

impl HistogramKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Explicit => "explicit",
            Self::Exponential { .. } => "exponential",
        }
    }
}

/// The non-empty buckets of a histogram data point, downscaled by [`downscale`].
struct Buckets {
    buckets: Vec<Bucket>,
    kind: HistogramKind,
    /// How often neighbouring buckets were merged, `0` if the buckets are the original ones.
    shift: u32,
}

/// Converts a histogram data point and returns the amount of dropped data.
fn histogram_point(
    metric: &Metric,
    point: HistogramDataPoint,
    metrics: &mut Vec<TraceMetric>,
) -> usize {
    let HistogramDataPoint {
        attributes,
        start_time_unix_nano: _,
        time_unix_nano,
        count,
        sum,
        bucket_counts,
        explicit_bounds,
        exemplars,
        flags: _,
        min,
        max,
    } = point;

    let histogram = Histogram {
        attributes,
        time_unix_nano,
        count,
        sum,
        min,
        max,
        exemplars,
    };
    let buckets = histogram_buckets(count, sum, min, max, &bucket_counts, &explicit_bounds);
    histogram.convert(metric, buckets, metrics)
}

/// Converts an exponential histogram data point and returns the amount of dropped data.
fn exponential_histogram_point(
    metric: &Metric,
    point: ExponentialHistogramDataPoint,
    metrics: &mut Vec<TraceMetric>,
) -> usize {
    let ExponentialHistogramDataPoint {
        attributes,
        start_time_unix_nano: _,
        time_unix_nano,
        count,
        sum,
        scale,
        zero_count,
        positive,
        negative,
        flags: _,
        exemplars,
        min,
        max,
        zero_threshold,
    } = point;

    let histogram = Histogram {
        attributes,
        time_unix_nano,
        count,
        sum,
        min,
        max,
        exemplars,
    };
    let buckets = exponential_buckets(
        min,
        max,
        scale,
        (zero_count, zero_threshold),
        positive.unwrap_or_default(),
        negative.unwrap_or_default(),
    );
    histogram.convert(metric, buckets, metrics)
}

/// The bucket independent information of a histogram data point.
struct Histogram {
    attributes: Vec<KeyValue>,
    time_unix_nano: u64,
    count: u64,
    sum: Option<f64>,
    min: Option<f64>,
    max: Option<f64>,
    exemplars: Vec<Exemplar>,
}

impl Histogram {
    /// Converts the histogram with its non-empty buckets and returns the amount of dropped data.
    fn convert(
        self,
        metric: &Metric,
        buckets: Option<Buckets>,
        metrics: &mut Vec<TraceMetric>,
    ) -> usize {
        let Self {
            attributes,
            time_unix_nano,
            count,
            sum,
            min,
            max,
            exemplars,
        } = self;

        let dropped = 1 + exemplars.len();
        let finite = |value: Option<f64>| value.is_none_or(f64::is_finite);
        if count == 0 || !(finite(sum) && finite(min) && finite(max)) {
            return dropped;
        }
        let Some(Buckets {
            buckets,
            kind,
            shift,
        }) = buckets.filter(|Buckets { buckets, .. }| {
            let total = buckets
                .iter()
                .try_fold(0u64, |sum, b| sum.checked_add(b.count));
            total == Some(count) && buckets.iter().all(|bucket| bucket.mid().is_finite())
        })
        else {
            return dropped;
        };

        let point = Point::new(metric, time_unix_nano, attributes);

        let mut attributes = point.attributes.clone();
        attributes.insert(HISTOGRAM_COUNT, i64::try_from(count).unwrap_or(i64::MAX));
        if let Some(sum) = sum {
            attributes.insert(HISTOGRAM_SUM, sum);
        }
        if let Some(min) = min {
            attributes.insert(HISTOGRAM_MIN, min);
        }
        if let Some(max) = max {
            attributes.insert(HISTOGRAM_MAX, max);
        }
        attributes.insert(HISTOGRAM_KIND, kind.as_str());
        if let HistogramKind::Exponential { scale } = kind {
            attributes.insert(HISTOGRAM_SCALE, scale);
        }
        attributes.insert(HISTOGRAM_MERGE_SHIFT, i64::from(shift));

        // Without a sum, the mean is approximated from the bucket midpoints.
        let value = sum.unwrap_or_else(|| buckets.iter().map(|b| b.count as f64 * b.mid()).sum())
            / count as f64;
        if !value.is_finite() {
            return dropped;
        }

        let counts: Vec<_> = buckets
            .iter()
            .map(|b| i64::try_from(b.count).unwrap_or(i64::MAX))
            .collect();
        attributes.insert(BUCKET_COUNTS, counts);
        let lowers: Vec<_> = buckets.iter().map(|b| b.lower).collect();
        attributes.insert(BUCKET_LOWERS, lowers);
        let uppers: Vec<_> = buckets.iter().map(|b| b.upper).collect();
        attributes.insert(BUCKET_UPPERS, uppers);

        metrics.push(point.trace_metric(MetricType::Histogram, value, attributes));
        point.exemplars(exemplars, metrics)
    }
}

/// Returns all non-empty buckets of a histogram, `None` if the buckets are invalid.
/// Buckets are downscaled like those of an exponential histogram.
fn histogram_buckets(
    count: u64,
    sum: Option<f64>,
    min: Option<f64>,
    max: Option<f64>,
    counts: &[u64],
    bounds: &[f64],
) -> Option<Buckets> {
    // A single bound can not bound both open-ended buckets, so both are needed.
    let (min, max) = min.zip(max).unzip();

    if bounds.is_empty() && counts.len() <= 1 {
        let avg = sum.map(|sum| sum / count as f64);
        return Some(Buckets {
            buckets: vec![Bucket {
                lower: min.or(avg)?,
                upper: max.or(avg)?,
                count: counts.first().copied().unwrap_or(count),
            }],
            kind: HistogramKind::Explicit,
            shift: 0,
        });
    }
    if counts.len() != bounds.len() + 1
        || counts.len() > MAX_HISTOGRAM_BUCKETS
        || !bounds.is_sorted_by(|a, b| a < b)
    {
        return None;
    }

    let lowest = counts.iter().position(|&count| count > 0);
    let highest = counts.iter().rposition(|&count| count > 0);

    let lowers = std::iter::once(None).chain(bounds.iter().copied().map(Some));
    let uppers = bounds
        .iter()
        .copied()
        .map(Some)
        .chain(std::iter::once(None));

    let buckets = counts
        .iter()
        .copied()
        .zip(lowers.zip(uppers))
        .enumerate()
        .filter(|&(_, (count, _))| count > 0)
        .map(|(i, (count, (lower, upper)))| {
            let within = |value: &f64| {
                lower.is_none_or(|lower| lower <= *value)
                    && upper.is_none_or(|upper| *value <= upper)
            };
            let min = min.filter(|min| Some(i) == lowest && within(min));
            let max = max.filter(|max| Some(i) == highest && within(max));

            // Without a bound, an open-ended bucket collapses onto its finite edge.
            let bucket = Bucket {
                lower: min.or(lower).or(upper)?,
                upper: max.or(upper).or(lower)?,
                count,
            };
            Some((i as i64, bucket))
        })
        .collect::<Option<Vec<_>>>()?;

    let shift = downscale_shift(&[&buckets], 0);
    Some(Buckets {
        buckets: downscale(&buckets, shift).collect(),
        kind: HistogramKind::Explicit,
        shift,
    })
}

/// Returns all non-empty buckets of an exponential histogram, from the lowest to the highest,
/// `None` if a side has more than [`MAX_HISTOGRAM_BUCKETS`] buckets.
fn exponential_buckets(
    min: Option<f64>,
    max: Option<f64>,
    scale: i32,
    (zero_count, zero_threshold): (u64, f64),
    positive: exponential_histogram_data_point::Buckets,
    negative: exponential_histogram_data_point::Buckets,
) -> Option<Buckets> {
    if !zero_threshold.is_finite() {
        return None;
    }

    let negative = exponential_side(scale, negative)?;
    let positive = exponential_side(scale, positive)?;
    // Both sides share the scale, the zero bucket can not be merged.
    let shift = downscale_shift(&[&negative, &positive], usize::from(zero_count > 0));

    let mut buckets: Vec<_> = downscale(&negative, shift)
        .rev()
        .map(|bucket| Bucket {
            lower: -bucket.upper,
            upper: -bucket.lower,
            count: bucket.count,
        })
        .collect();
    if zero_count > 0 {
        buckets.push(Bucket {
            lower: -zero_threshold.abs(),
            upper: zero_threshold.abs(),
            count: zero_count,
        });
    }
    buckets.extend(downscale(&positive, shift));

    if let Some(first) = buckets.first_mut()
        && let Some(min) = min.filter(|&min| first.lower <= min && min <= first.upper)
    {
        first.lower = min;
    }
    if let Some(last) = buckets.last_mut()
        && let Some(max) = max.filter(|&max| last.lower <= max && max <= last.upper)
    {
        last.upper = max;
    }

    Some(Buckets {
        buckets,
        kind: HistogramKind::Exponential {
            scale: i64::from(scale) - i64::from(shift),
        },
        shift,
    })
}

/// Returns the indexed non-empty buckets of one side of an exponential histogram with positive
/// bounds, `None` if it has more than [`MAX_HISTOGRAM_BUCKETS`] buckets.
fn exponential_side(
    scale: i32,
    buckets: exponential_histogram_data_point::Buckets,
) -> Option<Vec<(i64, Bucket)>> {
    let exponential_histogram_data_point::Buckets {
        offset,
        bucket_counts,
    } = buckets;

    if bucket_counts.len() > MAX_HISTOGRAM_BUCKETS {
        return None;
    }

    let factor = 2f64.powf(-f64::from(scale));
    let buckets = bucket_counts
        .into_iter()
        .enumerate()
        .filter(|(_, count)| *count > 0)
        .map(|(i, count)| {
            let index = i64::from(offset) + i as i64;
            let bucket = Bucket {
                lower: 2f64.powf(index as f64 * factor),
                upper: 2f64.powf((index + 1) as f64 * factor),
                count,
            };
            (index, bucket)
        })
        .collect();

    Some(buckets)
}

/// Returns the smallest shift which downscales all sides to at most [`MAX_STORED_BUCKETS`] in
/// total, including `reserved` buckets which are not downscaled.
fn downscale_shift(sides: &[&[(i64, Bucket)]], reserved: usize) -> u32 {
    let count = |shift| -> usize { sides.iter().map(|s| downscale(s, shift).count()).sum() };
    (0..=MAX_DOWNSCALE_SHIFT)
        .find(|&shift| reserved + count(shift) <= MAX_STORED_BUCKETS)
        .unwrap_or(MAX_DOWNSCALE_SHIFT)
}

/// Merges all buckets with the same index after shifting it by `shift`.
///
/// Every step of the shift merges two neighbouring buckets, the merged bucket spans from the
/// lowest to the highest non-empty bucket it contains.
fn downscale(
    buckets: &[(i64, Bucket)],
    shift: u32,
) -> impl DoubleEndedIterator<Item = Bucket> + '_ {
    buckets
        .chunk_by(move |a, b| a.0 >> shift == b.0 >> shift)
        .map(|chunk| Bucket {
            lower: chunk[0].1.lower,
            upper: chunk[chunk.len() - 1].1.upper,
            count: chunk
                .iter()
                .fold(0, |sum, (_, bucket)| sum.saturating_add(bucket.count)),
        })
}

fn otel_attributes_into(attributes: &mut Attributes, otel_attributes: Vec<KeyValue>) {
    for attribute in otel_attributes {
        if let Some(attr) = attribute
            .value
            .and_then(|v| v.value)
            .and_then(otel_value_to_attribute)
        {
            attributes.0.insert(attribute.key, Annotated::new(attr));
        }
    }
}

#[cfg(test)]
mod tests {
    use opentelemetry_proto::tonic::metrics::v1::{Gauge, Histogram as OtelHistogram};
    use relay_event_schema::protocol::AttributeValue;
    use relay_protocol::SerializableAnnotated;

    use super::*;

    fn convert(metric: serde_json::Value) -> (Vec<Annotated<TraceMetric>>, usize) {
        let metric = serde_json::from_value(metric).unwrap();
        let (metrics, dropped) = otel_to_sentry_trace_metrics(metric, None, None);
        (metrics.into_iter().map(Annotated::new).collect(), dropped)
    }

    fn serializable(
        metrics: &[Annotated<TraceMetric>],
    ) -> Vec<SerializableAnnotated<'_, TraceMetric>> {
        metrics.iter().map(SerializableAnnotated).collect()
    }

    fn attribute<'a>(metrics: &'a [Annotated<TraceMetric>], key: &str) -> Option<&'a Value> {
        let metric = metrics.first()?.value()?;
        metric.attributes.value()?.get_value(key)
    }

    fn bucket_counts(metrics: &[Annotated<TraceMetric>]) -> Option<&Value> {
        attribute(metrics, BUCKET_COUNTS)
    }

    fn array(values: Vec<i64>) -> Option<Value> {
        AttributeValue::from(values).value.into_value()
    }

    #[test]
    fn test_parse_gauge() {
        let metric = serde_json::from_value(serde_json::json!({
            "name": "queue.size",
            "unit": "By",
            "gauge": {
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "asDouble": 1.5,
                    "attributes": [{"key": "queue", "value": {"stringValue": "default"}}]
                }]
            }
        }))
        .unwrap();
        let resource = serde_json::from_value(serde_json::json!({
            "attributes": [{
                "key": "service.name",
                "value": {"stringValue": "test-service"},
            }, {
                "key": "telemetry.sdk.language",
                "value": {"stringValue": "nodejs"},
            }]
        }))
        .unwrap();
        let scope = InstrumentationScope {
            name: "Eins Name".to_owned(),
            version: "123.42".to_owned(),
            attributes: Vec::new(),
            dropped_attributes_count: 0,
        };

        let (metrics, dropped) =
            otel_to_sentry_trace_metrics(metric, Some(&resource), Some(&scope));
        let metrics: Vec<_> = metrics.into_iter().map(Annotated::new).collect();

        assert_eq!(dropped, 0);
        insta::assert_json_snapshot!(serializable(&metrics), {
            "[].trace_id" => "[trace_id]",
            r#"[].attributes["sentry._internal.point_id"].value"# => "[point_id]",
        }, @r#"
        [
          {
            "timestamp": 1544712660.3,
            "trace_id": "[trace_id]",
            "name": "queue.size",
            "type": "gauge",
            "unit": "byte",
            "value": 1.5,
            "attributes": {
              "instrumentation.name": {
                "type": "string",
                "value": "Eins Name"
              },
              "instrumentation.version": {
                "type": "string",
                "value": "123.42"
              },
              "queue": {
                "type": "string",
                "value": "default"
              },
              "resource.service.name": {
                "type": "string",
                "value": "test-service"
              },
              "resource.telemetry.sdk.language": {
                "type": "string",
                "value": "nodejs"
              },
              "sentry._internal.point_id": {
                "type": "string",
                "value": "[point_id]"
              },
              "sentry.origin": {
                "type": "string",
                "value": "auto.otlp.metrics"
              },
              "sentry.platform": {
                "type": "string",
                "value": "node"
              }
            }
          }
        ]
        "#);
    }

    #[test]
    fn test_parse_delta_sum_with_exemplar() {
        let (metrics, dropped) = convert(serde_json::json!({
            "name": "http.requests",
            "sum": {
                "aggregationTemporality": 1,
                "isMonotonic": true,
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "asInt": "3",
                    "exemplars": [{
                        "timeUnixNano": "1544712660400000000",
                        "asInt": "1",
                        "traceId": "5B8EFFF798038103D269B633813FC60C",
                        "spanId": "EEE19B7EC3C1B174",
                        "filteredAttributes": [{"key": "user", "value": {"stringValue": "jane"}}]
                    }]
                }]
            }
        }));

        assert_eq!(dropped, 0);
        insta::assert_json_snapshot!(serializable(&metrics), {
            "[0].trace_id" => "[trace_id]",
            r#"[].attributes["sentry._internal.point_id"].value"# => "[point_id]",
        }, @r#"
        [
          {
            "timestamp": 1544712660.3,
            "trace_id": "[trace_id]",
            "name": "http.requests",
            "type": "counter",
            "unit": "none",
            "value": 3.0,
            "attributes": {
              "sentry._internal.point_id": {
                "type": "string",
                "value": "[point_id]"
              },
              "sentry.origin": {
                "type": "string",
                "value": "auto.otlp.metrics"
              }
            }
          },
          {
            "timestamp": 1544712660.4,
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "span_id": "eee19b7ec3c1b174",
            "name": "http.requests",
            "type": "exemplar",
            "unit": "none",
            "value": 1.0,
            "attributes": {
              "sentry._internal.point_id": {
                "type": "string",
                "value": "[point_id]"
              },
              "sentry.origin": {
                "type": "string",
                "value": "auto.otlp.metrics"
              },
              "user": {
                "type": "string",
                "value": "jane"
              }
            }
          }
        ]
        "#);
    }

    #[test]
    fn test_parse_histogram() {
        let (metrics, dropped) = convert(serde_json::json!({
            "name": "http.server.duration",
            "unit": "ms",
            "histogram": {
                "aggregationTemporality": 1,
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "count": "3",
                    "sum": 30.0,
                    "min": 5.0,
                    "max": 15.0,
                    "bucketCounts": ["1", "2"],
                    "explicitBounds": [10.0]
                }]
            }
        }));

        assert_eq!(dropped, 0);
        insta::assert_json_snapshot!(serializable(&metrics), {
            "[].trace_id" => "[trace_id]",
            r#"[].attributes["sentry._internal.point_id"].value"# => "[point_id]",
        }, @r#"
        [
          {
            "timestamp": 1544712660.3,
            "trace_id": "[trace_id]",
            "name": "http.server.duration",
            "type": "histogram",
            "unit": "millisecond",
            "value": 10.0,
            "attributes": {
              "sentry._internal.bucket_counts": {
                "type": "array",
                "value": [
                  1,
                  2
                ]
              },
              "sentry._internal.bucket_lowers": {
                "type": "array",
                "value": [
                  5.0,
                  10.0
                ]
              },
              "sentry._internal.bucket_uppers": {
                "type": "array",
                "value": [
                  10.0,
                  15.0
                ]
              },
              "sentry._internal.histogram_count": {
                "type": "integer",
                "value": 3
              },
              "sentry._internal.histogram_kind": {
                "type": "string",
                "value": "explicit"
              },
              "sentry._internal.histogram_max": {
                "type": "double",
                "value": 15.0
              },
              "sentry._internal.histogram_merge_shift": {
                "type": "integer",
                "value": 0
              },
              "sentry._internal.histogram_min": {
                "type": "double",
                "value": 5.0
              },
              "sentry._internal.histogram_sum": {
                "type": "double",
                "value": 30.0
              },
              "sentry._internal.point_id": {
                "type": "string",
                "value": "[point_id]"
              },
              "sentry.origin": {
                "type": "string",
                "value": "auto.otlp.metrics"
              }
            }
          }
        ]
        "#);
    }

    #[test]
    fn test_parse_histogram_without_min_max() {
        // The open-ended first and last bucket collapse onto their finite bound.
        let (metrics, dropped) = convert(serde_json::json!({
            "name": "http.server.duration",
            "histogram": {
                "aggregationTemporality": 1,
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "count": "3",
                    "sum": 20.0,
                    "bucketCounts": ["1", "0", "2"],
                    "explicitBounds": [0.0, 10.0]
                }]
            }
        }));

        assert_eq!(dropped, 0);
        insta::assert_json_snapshot!(serializable(&metrics), {
            "[].trace_id" => "[trace_id]",
            r#"[].attributes["sentry._internal.point_id"].value"# => "[point_id]",
        }, @r#"
        [
          {
            "timestamp": 1544712660.3,
            "trace_id": "[trace_id]",
            "name": "http.server.duration",
            "type": "histogram",
            "unit": "none",
            "value": 6.666666666666667,
            "attributes": {
              "sentry._internal.bucket_counts": {
                "type": "array",
                "value": [
                  1,
                  2
                ]
              },
              "sentry._internal.bucket_lowers": {
                "type": "array",
                "value": [
                  0.0,
                  10.0
                ]
              },
              "sentry._internal.bucket_uppers": {
                "type": "array",
                "value": [
                  0.0,
                  10.0
                ]
              },
              "sentry._internal.histogram_count": {
                "type": "integer",
                "value": 3
              },
              "sentry._internal.histogram_kind": {
                "type": "string",
                "value": "explicit"
              },
              "sentry._internal.histogram_merge_shift": {
                "type": "integer",
                "value": 0
              },
              "sentry._internal.histogram_sum": {
                "type": "double",
                "value": 20.0
              },
              "sentry._internal.point_id": {
                "type": "string",
                "value": "[point_id]"
              },
              "sentry.origin": {
                "type": "string",
                "value": "auto.otlp.metrics"
              }
            }
          }
        ]
        "#);
    }

    #[test]
    fn test_parse_histogram_without_buckets() {
        // A histogram without explicit buckets is a single bucket from minimum to maximum.
        let (metrics, dropped) = convert(serde_json::json!({
            "name": "http.server.duration",
            "histogram": {
                "aggregationTemporality": 1,
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "count": "2",
                    "sum": 10.0,
                    "min": 4.0,
                    "max": 6.0
                }]
            }
        }));

        assert_eq!(dropped, 0);
        insta::assert_json_snapshot!(serializable(&metrics), {
            "[].trace_id" => "[trace_id]",
            r#"[].attributes["sentry._internal.point_id"].value"# => "[point_id]",
        }, @r#"
        [
          {
            "timestamp": 1544712660.3,
            "trace_id": "[trace_id]",
            "name": "http.server.duration",
            "type": "histogram",
            "unit": "none",
            "value": 5.0,
            "attributes": {
              "sentry._internal.bucket_counts": {
                "type": "array",
                "value": [
                  2
                ]
              },
              "sentry._internal.bucket_lowers": {
                "type": "array",
                "value": [
                  4.0
                ]
              },
              "sentry._internal.bucket_uppers": {
                "type": "array",
                "value": [
                  6.0
                ]
              },
              "sentry._internal.histogram_count": {
                "type": "integer",
                "value": 2
              },
              "sentry._internal.histogram_kind": {
                "type": "string",
                "value": "explicit"
              },
              "sentry._internal.histogram_max": {
                "type": "double",
                "value": 6.0
              },
              "sentry._internal.histogram_merge_shift": {
                "type": "integer",
                "value": 0
              },
              "sentry._internal.histogram_min": {
                "type": "double",
                "value": 4.0
              },
              "sentry._internal.histogram_sum": {
                "type": "double",
                "value": 10.0
              },
              "sentry._internal.point_id": {
                "type": "string",
                "value": "[point_id]"
              },
              "sentry.origin": {
                "type": "string",
                "value": "auto.otlp.metrics"
              }
            }
          }
        ]
        "#);
    }

    #[test]
    fn test_parse_histogram_downscaled() {
        // 33 non-empty buckets are one more than can be stored, neighbouring buckets are merged.
        let (metrics, dropped) = convert(serde_json::json!({
            "name": "http.server.duration",
            "histogram": {
                "aggregationTemporality": 1,
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "count": "33",
                    "bucketCounts": vec!["1"; 33],
                    "explicitBounds": (1..33).map(f64::from).collect::<Vec<_>>()
                }]
            }
        }));

        assert_eq!(dropped, 0);
        assert_eq!(
            bucket_counts(&metrics),
            array([vec![2; 16], vec![1]].concat()).as_ref()
        );
        assert_eq!(
            attribute(&metrics, HISTOGRAM_MERGE_SHIFT),
            Some(&Value::I64(1))
        );
        assert_eq!(attribute(&metrics, HISTOGRAM_SCALE), None);
    }

    #[test]
    fn test_parse_exponential_histogram() {
        // Values: -1.5 in the negative bucket, 0 in the zero bucket, 1.5, 3 and 3 in the
        // positive buckets `(1, 2]` and `(2, 4]`.
        let (metrics, dropped) = convert(serde_json::json!({
            "name": "http.server.duration",
            "exponentialHistogram": {
                "aggregationTemporality": 1,
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "count": "5",
                    "sum": 6.0,
                    "min": -1.5,
                    "max": 3.0,
                    "scale": 0,
                    "zeroCount": "1",
                    "positive": {"offset": 0, "bucketCounts": ["1", "2"]},
                    "negative": {"offset": 0, "bucketCounts": ["1"]}
                }]
            }
        }));

        assert_eq!(dropped, 0);
        insta::assert_json_snapshot!(serializable(&metrics), {
            "[].trace_id" => "[trace_id]",
            r#"[].attributes["sentry._internal.point_id"].value"# => "[point_id]",
        }, @r#"
        [
          {
            "timestamp": 1544712660.3,
            "trace_id": "[trace_id]",
            "name": "http.server.duration",
            "type": "histogram",
            "unit": "none",
            "value": 1.2,
            "attributes": {
              "sentry._internal.bucket_counts": {
                "type": "array",
                "value": [
                  1,
                  1,
                  1,
                  2
                ]
              },
              "sentry._internal.bucket_lowers": {
                "type": "array",
                "value": [
                  -1.5,
                  -0.0,
                  1.0,
                  2.0
                ]
              },
              "sentry._internal.bucket_uppers": {
                "type": "array",
                "value": [
                  -1.0,
                  0.0,
                  2.0,
                  3.0
                ]
              },
              "sentry._internal.histogram_count": {
                "type": "integer",
                "value": 5
              },
              "sentry._internal.histogram_kind": {
                "type": "string",
                "value": "exponential"
              },
              "sentry._internal.histogram_max": {
                "type": "double",
                "value": 3.0
              },
              "sentry._internal.histogram_merge_shift": {
                "type": "integer",
                "value": 0
              },
              "sentry._internal.histogram_min": {
                "type": "double",
                "value": -1.5
              },
              "sentry._internal.histogram_scale": {
                "type": "integer",
                "value": 0
              },
              "sentry._internal.histogram_sum": {
                "type": "double",
                "value": 6.0
              },
              "sentry._internal.point_id": {
                "type": "string",
                "value": "[point_id]"
              },
              "sentry.origin": {
                "type": "string",
                "value": "auto.otlp.metrics"
              }
            }
          }
        ]
        "#);
    }

    #[test]
    fn test_parse_exponential_histogram_downscaled() {
        // The zero bucket and 32 positive buckets do not fit, only the positive buckets are merged.
        let (metrics, dropped) = convert(serde_json::json!({
            "name": "http.server.duration",
            "exponentialHistogram": {
                "aggregationTemporality": 1,
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "count": "33",
                    "scale": 3,
                    "zeroCount": "1",
                    "positive": {"offset": 0, "bucketCounts": vec!["1"; 32]}
                }]
            }
        }));

        assert_eq!(dropped, 0);
        assert_eq!(
            bucket_counts(&metrics),
            array([vec![1], vec![2; 16]].concat()).as_ref()
        );
        assert_eq!(
            attribute(&metrics, HISTOGRAM_MERGE_SHIFT),
            Some(&Value::I64(1))
        );
        // Merging pairs of buckets lowers the scale from 3 to 2.
        assert_eq!(attribute(&metrics, HISTOGRAM_SCALE), Some(&Value::I64(2)));
    }

    #[test]
    fn test_parse_histogram_with_single_bound() {
        let (metrics, dropped) = convert(serde_json::json!({
            "name": "http.server.duration",
            "histogram": {
                "aggregationTemporality": 1,
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "count": "3",
                    "sum": 9.0,
                    "min": 0.5,
                    "bucketCounts": ["1", "1", "1"],
                    "explicitBounds": [1.0, 5.0]
                }]
            }
        }));

        assert_eq!(dropped, 0);
        insta::assert_json_snapshot!(serializable(&metrics), {
            "[].trace_id" => "[trace_id]",
            r#"[].attributes["sentry._internal.point_id"].value"# => "[point_id]",
        }, @r#"
        [
          {
            "timestamp": 1544712660.3,
            "trace_id": "[trace_id]",
            "name": "http.server.duration",
            "type": "histogram",
            "unit": "none",
            "value": 3.0,
            "attributes": {
              "sentry._internal.bucket_counts": {
                "type": "array",
                "value": [
                  1,
                  1,
                  1
                ]
              },
              "sentry._internal.bucket_lowers": {
                "type": "array",
                "value": [
                  1.0,
                  1.0,
                  5.0
                ]
              },
              "sentry._internal.bucket_uppers": {
                "type": "array",
                "value": [
                  1.0,
                  5.0,
                  5.0
                ]
              },
              "sentry._internal.histogram_count": {
                "type": "integer",
                "value": 3
              },
              "sentry._internal.histogram_kind": {
                "type": "string",
                "value": "explicit"
              },
              "sentry._internal.histogram_merge_shift": {
                "type": "integer",
                "value": 0
              },
              "sentry._internal.histogram_min": {
                "type": "double",
                "value": 0.5
              },
              "sentry._internal.histogram_sum": {
                "type": "double",
                "value": 9.0
              },
              "sentry._internal.point_id": {
                "type": "string",
                "value": "[point_id]"
              },
              "sentry.origin": {
                "type": "string",
                "value": "auto.otlp.metrics"
              }
            }
          }
        ]
        "#);

        let (metrics, dropped) = convert(serde_json::json!({
            "name": "http.server.duration",
            "histogram": {
                "aggregationTemporality": 1,
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "count": "2",
                    "sum": 10.0,
                    "max": 6.0
                }]
            }
        }));

        assert_eq!(dropped, 0);
        insta::assert_json_snapshot!(serializable(&metrics), {
            "[].trace_id" => "[trace_id]",
            r#"[].attributes["sentry._internal.point_id"].value"# => "[point_id]",
        }, @r#"
        [
          {
            "timestamp": 1544712660.3,
            "trace_id": "[trace_id]",
            "name": "http.server.duration",
            "type": "histogram",
            "unit": "none",
            "value": 5.0,
            "attributes": {
              "sentry._internal.bucket_counts": {
                "type": "array",
                "value": [
                  2
                ]
              },
              "sentry._internal.bucket_lowers": {
                "type": "array",
                "value": [
                  5.0
                ]
              },
              "sentry._internal.bucket_uppers": {
                "type": "array",
                "value": [
                  5.0
                ]
              },
              "sentry._internal.histogram_count": {
                "type": "integer",
                "value": 2
              },
              "sentry._internal.histogram_kind": {
                "type": "string",
                "value": "explicit"
              },
              "sentry._internal.histogram_max": {
                "type": "double",
                "value": 6.0
              },
              "sentry._internal.histogram_merge_shift": {
                "type": "integer",
                "value": 0
              },
              "sentry._internal.histogram_sum": {
                "type": "double",
                "value": 10.0
              },
              "sentry._internal.point_id": {
                "type": "string",
                "value": "[point_id]"
              },
              "sentry.origin": {
                "type": "string",
                "value": "auto.otlp.metrics"
              }
            }
          }
        ]
        "#);
    }

    #[test]
    fn test_parse_exponential_histogram_with_single_bound() {
        let (metrics, dropped) = convert(serde_json::json!({
            "name": "http.server.duration",
            "exponentialHistogram": {
                "aggregationTemporality": 1,
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "count": "5",
                    "sum": 6.0,
                    "min": -1.5,
                    "scale": 0,
                    "zeroCount": "1",
                    "positive": {"offset": 0, "bucketCounts": ["1", "2"]},
                    "negative": {"offset": 0, "bucketCounts": ["1"]}
                }]
            }
        }));

        assert_eq!(dropped, 0);
        insta::assert_json_snapshot!(serializable(&metrics), {
            "[].trace_id" => "[trace_id]",
            r#"[].attributes["sentry._internal.point_id"].value"# => "[point_id]",
        }, @r#"
        [
          {
            "timestamp": 1544712660.3,
            "trace_id": "[trace_id]",
            "name": "http.server.duration",
            "type": "histogram",
            "unit": "none",
            "value": 1.2,
            "attributes": {
              "sentry._internal.bucket_counts": {
                "type": "array",
                "value": [
                  1,
                  1,
                  1,
                  2
                ]
              },
              "sentry._internal.bucket_lowers": {
                "type": "array",
                "value": [
                  -1.5,
                  -0.0,
                  1.0,
                  2.0
                ]
              },
              "sentry._internal.bucket_uppers": {
                "type": "array",
                "value": [
                  -1.0,
                  0.0,
                  2.0,
                  4.0
                ]
              },
              "sentry._internal.histogram_count": {
                "type": "integer",
                "value": 5
              },
              "sentry._internal.histogram_kind": {
                "type": "string",
                "value": "exponential"
              },
              "sentry._internal.histogram_merge_shift": {
                "type": "integer",
                "value": 0
              },
              "sentry._internal.histogram_min": {
                "type": "double",
                "value": -1.5
              },
              "sentry._internal.histogram_scale": {
                "type": "integer",
                "value": 0
              },
              "sentry._internal.histogram_sum": {
                "type": "double",
                "value": 6.0
              },
              "sentry._internal.point_id": {
                "type": "string",
                "value": "[point_id]"
              },
              "sentry.origin": {
                "type": "string",
                "value": "auto.otlp.metrics"
              }
            }
          }
        ]
        "#);
    }

    #[test]
    fn test_parse_unsupported_metrics() {
        let cumulative_sum = convert(serde_json::json!({
            "name": "http.requests",
            "sum": {
                "aggregationTemporality": 2,
                "isMonotonic": true,
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "asInt": "3",
                    "exemplars": [{"timeUnixNano": "1544712660300000000", "asInt": "1"}]
                }]
            }
        }));
        assert_eq!(cumulative_sum, (vec![], 2));

        let up_down_counter = convert(serde_json::json!({
            "name": "queue.delta",
            "sum": {
                "aggregationTemporality": 1,
                "isMonotonic": false,
                "dataPoints": [{"timeUnixNano": "1544712660300000000", "asInt": "-1"}]
            }
        }));
        assert_eq!(up_down_counter, (vec![], 1));

        let cumulative_histogram = convert(serde_json::json!({
            "name": "http.server.duration",
            "histogram": {
                "aggregationTemporality": 2,
                "dataPoints": [{"timeUnixNano": "1544712660300000000", "count": "1", "sum": 1.0}]
            }
        }));
        assert_eq!(cumulative_histogram, (vec![], 1));

        let summary = convert(serde_json::json!({
            "name": "rpc.duration",
            "summary": {
                "dataPoints": [{"timeUnixNano": "1544712660300000000", "count": "1", "sum": 1.0}]
            }
        }));
        assert_eq!(summary, (vec![], 1));
    }

    #[test]
    fn test_parse_invalid_data_points() {
        // A data point without a value is dropped with all its exemplars.
        let missing_value = convert(serde_json::json!({
            "name": "queue.size",
            "gauge": {
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "exemplars": [{"timeUnixNano": "1544712660300000000", "asInt": "1"}]
                }]
            }
        }));
        assert_eq!(missing_value, (vec![], 2));

        let empty_histogram = convert(serde_json::json!({
            "name": "http.server.duration",
            "histogram": {
                "aggregationTemporality": 1,
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "count": "0",
                    "bucketCounts": ["0", "0"],
                    "explicitBounds": [10.0]
                }]
            }
        }));
        assert_eq!(empty_histogram, (vec![], 1));

        let mismatched_bounds = convert(serde_json::json!({
            "name": "http.server.duration",
            "histogram": {
                "aggregationTemporality": 1,
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "count": "1",
                    "bucketCounts": ["1"],
                    "explicitBounds": [10.0, 20.0]
                }]
            }
        }));
        assert_eq!(mismatched_bounds, (vec![], 1));

        let nan = OtelMetric {
            name: "queue.size".to_owned(),
            data: Some(metric::Data::Gauge(Gauge {
                data_points: vec![NumberDataPoint {
                    time_unix_nano: 1544712660300000000,
                    value: Some(number_data_point::Value::AsDouble(f64::NAN)),
                    ..Default::default()
                }],
            })),
            ..Default::default()
        };
        assert_eq!(otel_to_sentry_trace_metrics(nan, None, None).1, 1);

        // A non-finite minimum is invalid, even without a maximum.
        let infinite_min = OtelMetric {
            name: "http.server.duration".to_owned(),
            data: Some(metric::Data::Histogram(OtelHistogram {
                aggregation_temporality: AggregationTemporality::Delta as i32,
                data_points: vec![HistogramDataPoint {
                    time_unix_nano: 1544712660300000000,
                    count: 1,
                    sum: Some(5.0),
                    min: Some(f64::INFINITY),
                    bucket_counts: vec![1, 0],
                    explicit_bounds: vec![10.0],
                    ..Default::default()
                }],
            })),
            ..Default::default()
        };
        let (metrics, dropped) = otel_to_sentry_trace_metrics(infinite_min, None, None);
        assert!(metrics.is_empty());
        assert_eq!(dropped, 1);
    }

    #[test]
    fn test_parse_histogram_unsorted_bounds() {
        let metrics = convert(serde_json::json!({
            "name": "http.server.duration",
            "histogram": {
                "aggregationTemporality": 1,
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "count": "3",
                    "bucketCounts": ["0", "3", "0"],
                    "explicitBounds": [10.0, 5.0]
                }]
            }
        }));
        assert_eq!(metrics, (vec![], 1));
    }

    #[test]
    fn test_parse_histogram_duplicate_bounds() {
        let metrics = convert(serde_json::json!({
            "name": "http.server.duration",
            "histogram": {
                "aggregationTemporality": 1,
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "count": "3",
                    "bucketCounts": ["0", "3", "0"],
                    "explicitBounds": [5.0, 5.0]
                }]
            }
        }));
        assert_eq!(metrics, (vec![], 1));
    }

    #[test]
    fn test_parse_histogram_count_mismatch() {
        let metrics = convert(serde_json::json!({
            "name": "http.server.duration",
            "histogram": {
                "aggregationTemporality": 1,
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "count": "1000",
                    "sum": 1000.0,
                    "bucketCounts": ["1", "1"],
                    "explicitBounds": [10.0]
                }]
            }
        }));
        assert_eq!(metrics, (vec![], 1));
    }

    #[test]
    fn test_parse_exponential_histogram_count_mismatch() {
        let metrics = convert(serde_json::json!({
            "name": "http.server.duration",
            "exponentialHistogram": {
                "aggregationTemporality": 1,
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "count": "10",
                    "scale": 0,
                    "zeroCount": "1",
                    "positive": {"offset": 0, "bucketCounts": ["2", "3"]}
                }]
            }
        }));
        assert_eq!(metrics, (vec![], 1));
    }

    #[test]
    fn test_parse_cumulative_up_down_counter() {
        let (metrics, dropped) = convert(serde_json::json!({
            "name": "http.server.active_requests",
            "sum": {
                "aggregationTemporality": 2,
                "isMonotonic": false,
                "dataPoints": [{"timeUnixNano": "1544712660300000000", "asInt": "-3"}]
            }
        }));

        assert_eq!(dropped, 0);
        let metric = metrics[0].value().unwrap();
        assert_eq!(metric.ty.value(), Some(&MetricType::Gauge));
        assert_eq!(metric.value.value(), Some(&Value::F64(-3.0)));
    }

    #[test]
    fn test_parse_invalid_exemplars() {
        // Only the exemplar without a value is dropped, the data point is kept.
        let (metrics, dropped) = convert(serde_json::json!({
            "name": "queue.size",
            "gauge": {
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "asDouble": 1.5,
                    "exemplars": [{"timeUnixNano": "1544712660300000000"}]
                }]
            }
        }));

        assert_eq!(dropped, 1);
        assert_eq!(metrics.len(), 1);
    }

    #[test]
    fn test_parse_exponential_histogram_max_buckets() {
        // 160 buckets per side are accepted and merged into buckets of 16.
        let side = serde_json::json!({
            "offset": 0,
            "bucketCounts": vec!["1"; MAX_HISTOGRAM_BUCKETS]
        });
        let (metrics, dropped) = convert(serde_json::json!({
            "name": "http.server.duration",
            "exponentialHistogram": {
                "aggregationTemporality": 1,
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "count": "320",
                    "scale": 0,
                    "positive": side.clone(),
                    "negative": side
                }]
            }
        }));

        assert_eq!(dropped, 0);
        assert_eq!(bucket_counts(&metrics), array(vec![16; 20]).as_ref());

        // A single side with more than 160 buckets drops the data point.
        let too_many = convert(serde_json::json!({
            "name": "http.server.duration",
            "exponentialHistogram": {
                "aggregationTemporality": 1,
                "dataPoints": [{
                    "timeUnixNano": "1544712660300000000",
                    "count": "161",
                    "scale": 0,
                    "negative": {
                        "offset": 0,
                        "bucketCounts": vec!["1"; MAX_HISTOGRAM_BUCKETS + 1]
                    }
                }]
            }
        }));
        assert_eq!(too_many, (vec![], 1));
    }
}
