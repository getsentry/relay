//! Transforms OpenTelemetry metrics to Sentry trace metrics.
//!
//! Every data point becomes one trace metric, and every exemplar an additional `exemplar` trace
//! metric with the same `sentry._internal.point_id`:
//!
//!  - Gauges and cumulative non-monotonic sums become a `gauge`.
//!  - Monotonic delta sums become a `counter`.
//!  - Delta histograms and exponential histograms become a `histogram` with the non-empty
//!    buckets as arrays, downscaled to at most `max_stored_buckets` buckets. The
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
const START_TIMESTAMP_NANOS: &str = "sentry._internal.start_timestamp_nanos";
const BUCKET_LOWERS: &str = "sentry._internal.bucket_lowers";
const BUCKET_UPPERS: &str = "sentry._internal.bucket_uppers";
const BUCKET_COUNTS: &str = "sentry._internal.bucket_counts";
const HISTOGRAM_COUNT: &str = "sentry._internal.histogram_count";
const HISTOGRAM_MIN: &str = "sentry._internal.histogram_min";
const HISTOGRAM_MAX: &str = "sentry._internal.histogram_max";
const HISTOGRAM_KIND: &str = "sentry._internal.histogram_kind";
const HISTOGRAM_SCALE: &str = "sentry._internal.histogram_scale";
const HISTOGRAM_MERGE_SHIFT: &str = "sentry._internal.histogram_merge_shift";

/// The maximum amount of buckets of a histogram data point, or of each side of an exponential
/// histogram data point, larger data points are rejected.
const MAX_HISTOGRAM_BUCKETS: usize = 160;

/// The range of exponential histogram scales supported by OpenTelemetry SDKs.
const EXPONENTIAL_SCALES: std::ops::RangeInclusive<i32> = -10..=20;

/// The relative tolerance for floating point errors when checking the sum, minimum and maximum of
/// a histogram against its buckets.
const TOLERANCE: f64 = 1e-6;

/// The amount of data points and exemplars which could not be converted, by reason.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Dropped {
    /// Data points and exemplars which are invalid or not supported.
    pub invalid: usize,
    /// Histogram data points, with their exemplars, whose sum, minimum or maximum contradict their
    /// buckets.
    pub invalid_aggregates: usize,
}

impl Dropped {
    fn invalid(invalid: usize) -> Self {
        Self {
            invalid,
            invalid_aggregates: 0,
        }
    }
}

impl std::ops::AddAssign for Dropped {
    fn add_assign(&mut self, other: Self) {
        self.invalid += other.invalid;
        self.invalid_aggregates += other.invalid_aggregates;
    }
}

impl std::iter::Sum for Dropped {
    fn sum<I: Iterator<Item = Self>>(iter: I) -> Self {
        iter.fold(Self::default(), |mut sum, dropped| {
            sum += dropped;
            sum
        })
    }
}

/// Transforms an OpenTelemetry metric into Sentry trace metrics.
///
/// Passes every converted trace metric to `sink` as soon as it is created, which allows the caller
/// to limit the expanded size of a metric without materializing all of its trace metrics. The
/// conversion stops at the first error returned by `sink`.
///
/// Histograms are downscaled to at most `max_stored_buckets` non-empty buckets.
///
/// Returns the amount of data points and exemplars which could not be converted.
pub fn otel_to_sentry_trace_metrics<E>(
    otel_metric: OtelMetric,
    resource: Option<&Resource>,
    scope: Option<&InstrumentationScope>,
    max_stored_buckets: usize,
    sink: &mut impl FnMut(TraceMetric) -> Result<(), E>,
) -> Result<Dropped, E> {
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
        max_stored_buckets,
    };

    let is_delta = |temporality| temporality == AggregationTemporality::Delta as i32;

    let dropped = match data {
        None => Dropped::default(),
        Some(metric::Data::Gauge(gauge)) => gauge
            .data_points
            .into_iter()
            .map(|point| number_point(&metric, MetricType::Gauge, point, sink))
            .sum::<Result<_, _>>()?,
        Some(metric::Data::Sum(sum))
            if sum.is_monotonic && is_delta(sum.aggregation_temporality) =>
        {
            sum.data_points
                .into_iter()
                .map(|point| number_point(&metric, MetricType::Counter, point, sink))
                .sum::<Result<_, _>>()?
        }
        // A cumulative up/down counter reports its current value, like a gauge.
        Some(metric::Data::Sum(sum))
            if !sum.is_monotonic
                && sum.aggregation_temporality == AggregationTemporality::Cumulative as i32 =>
        {
            sum.data_points
                .into_iter()
                .map(|point| number_point(&metric, MetricType::Gauge, point, sink))
                .sum::<Result<_, _>>()?
        }
        Some(metric::Data::Histogram(histogram)) if is_delta(histogram.aggregation_temporality) => {
            histogram
                .data_points
                .into_iter()
                .map(|point| histogram_point(&metric, point, sink))
                .sum::<Result<_, _>>()?
        }
        Some(metric::Data::ExponentialHistogram(histogram))
            if is_delta(histogram.aggregation_temporality) =>
        {
            histogram
                .data_points
                .into_iter()
                .map(|point| exponential_histogram_point(&metric, point, sink))
                .sum::<Result<_, _>>()?
        }
        Some(metric::Data::Sum(sum)) => Dropped::invalid(
            sum.data_points
                .iter()
                .map(|point| 1 + point.exemplars.len())
                .sum(),
        ),
        Some(metric::Data::Histogram(histogram)) => Dropped::invalid(
            histogram
                .data_points
                .iter()
                .map(|point| 1 + point.exemplars.len())
                .sum(),
        ),
        Some(metric::Data::ExponentialHistogram(histogram)) => Dropped::invalid(
            histogram
                .data_points
                .iter()
                .map(|point| 1 + point.exemplars.len())
                .sum(),
        ),
        Some(metric::Data::Summary(summary)) => Dropped::invalid(summary.data_points.len()),
    };

    Ok(dropped)
}

/// Converts an OpenTelemetry (UCUM) unit to a Sentry [`MetricUnit`].
///
/// Units without a UCUM mapping fall back to Sentry's unit names. Everything else, including
/// UCUM annotations like `{request}`, becomes [`MetricUnit::None`], since custom units are not
/// supported.
fn otel_unit_to_sentry_unit(unit: &str) -> MetricUnit {
    match unit {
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

        unit => match unit.parse() {
            Ok(MetricUnit::Custom(_)) | Err(_) => MetricUnit::None,
            Ok(unit) => unit,
        },
    }
}

/// Information shared by all data points of a metric.
struct Metric {
    name: String,
    unit: MetricUnit,
    attributes: Attributes,
    /// The maximum amount of non-empty buckets stored for a histogram data point.
    max_stored_buckets: usize,
}

/// Information shared by all trace metrics created from the same data point.
struct Point<'a> {
    metric: &'a Metric,
    trace_id: TraceId,
    timestamp: DateTime<Utc>,
    attributes: Attributes,
}

impl<'a> Point<'a> {
    fn new(
        metric: &'a Metric,
        start_time_unix_nano: u64,
        time_unix_nano: u64,
        otel_attributes: Vec<KeyValue>,
    ) -> Self {
        let trace_id = TraceId::random();

        let mut attributes = metric.attributes.clone();
        otel_attributes_into(&mut attributes, otel_attributes);
        attributes.insert(POINT_ID, trace_id.to_string());
        // The start of the aggregation window, which can be longer than the interval a query
        // groups the data points by.
        if let Some(start) =
            nanos_to_utc(start_time_unix_nano).and_then(|t| t.timestamp_nanos_opt())
        {
            attributes.insert(START_TIMESTAMP_NANOS, start);
        }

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
            unit: Annotated::new(self.metric.unit),
            value: Annotated::new(Value::F64(value)),
            attributes: Annotated::new(attributes),
            other: Default::default(),
        }
    }

    fn exemplars<E>(
        &self,
        exemplars: Vec<Exemplar>,
        sink: &mut impl FnMut(TraceMetric) -> Result<(), E>,
    ) -> Result<Dropped, E> {
        let mut dropped = 0;
        for exemplar in exemplars {
            match self.exemplar(exemplar) {
                Some(metric) => sink(metric)?,
                None => dropped += 1,
            }
        }
        Ok(Dropped::invalid(dropped))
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
fn number_point<E>(
    metric: &Metric,
    ty: MetricType,
    point: NumberDataPoint,
    sink: &mut impl FnMut(TraceMetric) -> Result<(), E>,
) -> Result<Dropped, E> {
    let NumberDataPoint {
        attributes,
        start_time_unix_nano,
        time_unix_nano,
        exemplars,
        flags: _,
        value,
    } = point;

    let dropped = Dropped::invalid(1 + exemplars.len());
    let value = match value {
        Some(number_data_point::Value::AsDouble(value)) => value,
        Some(number_data_point::Value::AsInt(value)) => value as f64,
        None => return Ok(dropped),
    };
    if !value.is_finite() {
        return Ok(dropped);
    }

    let point = Point::new(metric, start_time_unix_nano, time_unix_nano, attributes);
    sink(point.trace_metric(ty, value, point.attributes.clone()))?;
    point.exemplars(exemplars, sink)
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

/// Why the buckets of a histogram data point can not be converted.
enum Invalid {
    /// The buckets are malformed or their counts do not add up to the count.
    Buckets,
    /// The sum, minimum or maximum contradict the buckets.
    Aggregates,
}

/// The count, sum, minimum and maximum of a histogram data point.
#[derive(Clone, Copy)]
struct Aggregates {
    count: u64,
    sum: Option<f64>,
    min: Option<f64>,
    max: Option<f64>,
}

/// Converts a histogram data point and returns the amount of dropped data.
fn histogram_point<E>(
    metric: &Metric,
    point: HistogramDataPoint,
    sink: &mut impl FnMut(TraceMetric) -> Result<(), E>,
) -> Result<Dropped, E> {
    let HistogramDataPoint {
        attributes,
        start_time_unix_nano,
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
        start_time_unix_nano,
        time_unix_nano,
        aggregates: Aggregates {
            count,
            sum,
            min,
            max,
        },
        exemplars,
    };
    let buckets = histogram_buckets(
        histogram.aggregates,
        &bucket_counts,
        &explicit_bounds,
        metric.max_stored_buckets,
    );
    histogram.convert(metric, buckets, sink)
}

/// Converts an exponential histogram data point and returns the amount of dropped data.
fn exponential_histogram_point<E>(
    metric: &Metric,
    point: ExponentialHistogramDataPoint,
    sink: &mut impl FnMut(TraceMetric) -> Result<(), E>,
) -> Result<Dropped, E> {
    let ExponentialHistogramDataPoint {
        attributes,
        start_time_unix_nano,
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
        start_time_unix_nano,
        time_unix_nano,
        aggregates: Aggregates {
            count,
            sum,
            min,
            max,
        },
        exemplars,
    };
    let buckets = exponential_buckets(
        histogram.aggregates,
        scale,
        (zero_count, zero_threshold),
        positive.unwrap_or_default(),
        negative.unwrap_or_default(),
        metric.max_stored_buckets,
    );
    histogram.convert(metric, buckets, sink)
}

/// The bucket independent information of a histogram data point.
struct Histogram {
    attributes: Vec<KeyValue>,
    start_time_unix_nano: u64,
    time_unix_nano: u64,
    aggregates: Aggregates,
    exemplars: Vec<Exemplar>,
}

impl Histogram {
    /// Converts the histogram with its non-empty buckets and returns the amount of dropped data.
    fn convert<E>(
        self,
        metric: &Metric,
        buckets: Result<Buckets, Invalid>,
        sink: &mut impl FnMut(TraceMetric) -> Result<(), E>,
    ) -> Result<Dropped, E> {
        let Self {
            attributes,
            start_time_unix_nano,
            time_unix_nano,
            aggregates:
                Aggregates {
                    count,
                    sum,
                    min,
                    max,
                },
            exemplars,
        } = self;

        let dropped = Dropped::invalid(1 + exemplars.len());
        let finite = |value: Option<f64>| value.is_none_or(f64::is_finite);
        if count == 0 || !(finite(sum) && finite(min) && finite(max)) {
            return Ok(dropped);
        }
        let Buckets {
            buckets,
            kind,
            shift,
        } = match buckets {
            Ok(buckets) if buckets.buckets.iter().all(|b| b.mid().is_finite()) => buckets,
            Ok(_) | Err(Invalid::Buckets) => return Ok(dropped),
            Err(Invalid::Aggregates) => {
                return Ok(Dropped {
                    invalid: 0,
                    invalid_aggregates: dropped.invalid,
                });
            }
        };

        let point = Point::new(metric, start_time_unix_nano, time_unix_nano, attributes);

        let mut attributes = point.attributes.clone();
        attributes.insert(HISTOGRAM_COUNT, i64::try_from(count).unwrap_or(i64::MAX));
        // The outer buckets are clamped to the minimum and maximum, so their bounds are the
        // minimum and maximum, or the finite bounds of the buckets without them.
        if let Some(first) = buckets.first() {
            attributes.insert(HISTOGRAM_MIN, first.lower);
        }
        if let Some(last) = buckets.last() {
            attributes.insert(HISTOGRAM_MAX, last.upper);
        }
        attributes.insert(HISTOGRAM_KIND, kind.as_str());
        if let HistogramKind::Exponential { scale } = kind {
            attributes.insert(HISTOGRAM_SCALE, scale);
        }
        attributes.insert(HISTOGRAM_MERGE_SHIFT, i64::from(shift));

        // Without a sum, the sum is approximated from the bucket midpoints.
        let value = sum.unwrap_or_else(|| buckets.iter().map(|b| b.count as f64 * b.mid()).sum());
        if !value.is_finite() {
            return Ok(dropped);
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

        sink(point.trace_metric(MetricType::Histogram, value, attributes))?;
        point.exemplars(exemplars, sink)
    }
}

/// Checks the non-empty buckets of a histogram, from the lowest to the highest, against its
/// aggregates. Open-ended buckets have infinite bounds.
///
/// The bucket counts must add up to the count, the minimum must be within the lowest and the
/// maximum within the highest bucket, and the sum must be between the sums of the lowest and
/// highest possible values in the buckets.
fn validate_buckets<'a>(
    buckets: impl DoubleEndedIterator<Item = &'a Bucket> + Clone,
    aggregates: Aggregates,
) -> Result<(), Invalid> {
    let Aggregates {
        count,
        sum,
        min,
        max,
    } = aggregates;

    let total = buckets
        .clone()
        .try_fold(0u64, |sum, b| sum.checked_add(b.count));
    let (Some(first), Some(last)) = (buckets.clone().next(), buckets.clone().next_back()) else {
        return Err(Invalid::Buckets);
    };
    if total != Some(count) {
        return Err(Invalid::Buckets);
    }

    let within = |value: f64, b: &Bucket| {
        b.lower - TOLERANCE * b.lower.abs() <= value && value <= b.upper + TOLERANCE * b.upper.abs()
    };
    let min_valid = min.is_none_or(|min| within(min, first));
    let max_valid = max.is_none_or(|max| within(max, last));
    let ordered = min.zip(max).is_none_or(|(min, max)| min <= max);

    let sum_valid = sum.is_none_or(|sum| {
        let lowers = std::iter::once((first.count, min.unwrap_or(first.lower)))
            .chain(buckets.clone().skip(1).map(|b| (b.count, b.lower)));
        let uppers = std::iter::once((last.count, max.unwrap_or(last.upper)))
            .chain(buckets.clone().rev().skip(1).map(|b| (b.count, b.upper)));
        let (lower, lower_tolerance) = weighted_sum(lowers);
        let (upper, upper_tolerance) = weighted_sum(uppers);
        lower - lower_tolerance <= sum && sum <= upper + upper_tolerance
    });

    match min_valid && max_valid && ordered && sum_valid {
        true => Ok(()),
        false => Err(Invalid::Aggregates),
    }
}

/// Returns the sum of `count * bound`, and its tolerance for floating point errors.
fn weighted_sum(bounds: impl Iterator<Item = (u64, f64)>) -> (f64, f64) {
    let (sum, magnitude) = bounds.fold((0.0, 0.0), |(sum, magnitude), (count, bound)| {
        let value = count as f64 * bound;
        (sum + value, magnitude + value.abs())
    });
    (sum, TOLERANCE * magnitude)
}

/// Clamps the outer buckets to the minimum and maximum, which [`validate_buckets`] verified are
/// within them.
fn clamp(buckets: &mut [Bucket], Aggregates { min, max, .. }: Aggregates) {
    if let (Some(first), Some(min)) = (buckets.first_mut(), min) {
        first.lower = min;
        first.upper = first.upper.max(min);
    }
    if let (Some(last), Some(max)) = (buckets.last_mut(), max) {
        last.upper = max;
        last.lower = last.lower.min(max);
    }
}

/// Returns all non-empty buckets of a histogram.
/// Buckets are downscaled like those of an exponential histogram.
fn histogram_buckets(
    aggregates: Aggregates,
    counts: &[u64],
    bounds: &[f64],
    max_buckets: usize,
) -> Result<Buckets, Invalid> {
    let Aggregates {
        count,
        sum,
        min,
        max,
    } = aggregates;

    if bounds.is_empty() && counts.len() <= 1 {
        let bucket = Bucket {
            lower: f64::NEG_INFINITY,
            upper: f64::INFINITY,
            count: counts.first().copied().unwrap_or(count),
        };
        validate_buckets(std::slice::from_ref(&bucket).iter(), aggregates)?;

        // The single bucket spans from the minimum to the maximum, or collapses onto the average.
        let avg = sum.map(|sum| sum / count as f64);
        let (Some(lower), Some(upper)) = (min.or(avg), max.or(avg)) else {
            return Err(Invalid::Buckets);
        };
        return Ok(Buckets {
            buckets: vec![Bucket {
                lower,
                upper,
                count: bucket.count,
            }],
            kind: HistogramKind::Explicit,
            shift: 0,
        });
    }
    if counts.len() != bounds.len() + 1
        || counts.len() > MAX_HISTOGRAM_BUCKETS
        || !bounds.is_sorted_by(|a, b| a < b)
    {
        return Err(Invalid::Buckets);
    }

    let lowers = std::iter::once(f64::NEG_INFINITY).chain(bounds.iter().copied());
    let uppers = bounds.iter().copied().chain(std::iter::once(f64::INFINITY));

    let mut buckets: Vec<_> = counts
        .iter()
        .copied()
        .zip(lowers.zip(uppers))
        .enumerate()
        .filter(|&(_, (count, _))| count > 0)
        .map(|(i, (count, (lower, upper)))| {
            (
                i as i64,
                Bucket {
                    lower,
                    upper,
                    count,
                },
            )
        })
        .collect();
    validate_buckets(buckets.iter().map(|(_, bucket)| bucket), aggregates)?;

    // An open-ended bucket collapses onto its finite bound, unless it is clamped below.
    for (_, bucket) in &mut buckets {
        if bucket.lower == f64::NEG_INFINITY {
            bucket.lower = bucket.upper;
        }
        if bucket.upper == f64::INFINITY {
            bucket.upper = bucket.lower;
        }
    }

    let shift = downscale_shift(&[&buckets], 0, max_buckets);
    let mut buckets: Vec<_> = downscale(&buckets, shift).collect();
    clamp(&mut buckets, aggregates);

    Ok(Buckets {
        buckets,
        kind: HistogramKind::Explicit,
        shift,
    })
}

/// Returns all non-empty buckets of an exponential histogram, from the lowest to the highest.
fn exponential_buckets(
    aggregates: Aggregates,
    scale: i32,
    (zero_count, zero_threshold): (u64, f64),
    positive: exponential_histogram_data_point::Buckets,
    negative: exponential_histogram_data_point::Buckets,
    max_buckets: usize,
) -> Result<Buckets, Invalid> {
    if !zero_threshold.is_finite() || !EXPONENTIAL_SCALES.contains(&scale) {
        return Err(Invalid::Buckets);
    }

    let negative = exponential_side(scale, negative).ok_or(Invalid::Buckets)?;
    let positive = exponential_side(scale, positive).ok_or(Invalid::Buckets)?;
    // Both sides share the scale, the zero bucket can not be merged.
    let shift = downscale_shift(
        &[&negative, &positive],
        usize::from(zero_count > 0),
        max_buckets,
    );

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

    validate_buckets(buckets.iter(), aggregates)?;
    clamp(&mut buckets, aggregates);

    Ok(Buckets {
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

/// Returns the smallest shift which downscales all sides to at most `max_buckets` in
/// total, including `reserved` buckets which are not downscaled.
fn downscale_shift(sides: &[&[(i64, Bucket)]], reserved: usize, max_buckets: usize) -> u32 {
    let count = |shift| -> usize { sides.iter().map(|s| downscale(s, shift).count()).sum() };
    (0..i64::BITS)
        .find(|&shift| reserved + count(shift) <= max_buckets)
        .unwrap_or(i64::BITS - 1)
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
    use relay_protocol::{SerializableAnnotated, get_value};

    use super::*;

    /// The maximum amount of stored histogram buckets used by the tests, the global config default.
    const MAX_STORED_BUCKETS: usize = 32;

    fn convert(metric: serde_json::Value) -> (Vec<Annotated<TraceMetric>>, Dropped) {
        convert_with(serde_json::from_value(metric).unwrap(), None, None)
    }

    fn convert_with(
        metric: OtelMetric,
        resource: Option<&Resource>,
        scope: Option<&InstrumentationScope>,
    ) -> (Vec<Annotated<TraceMetric>>, Dropped) {
        let mut metrics = Vec::new();
        let dropped = otel_to_sentry_trace_metrics(
            metric,
            resource,
            scope,
            MAX_STORED_BUCKETS,
            &mut |metric| {
                metrics.push(Annotated::new(metric));
                Ok::<_, ()>(())
            },
        )
        .unwrap();
        (metrics, dropped)
    }

    fn serializable(
        metrics: &[Annotated<TraceMetric>],
    ) -> Vec<SerializableAnnotated<'_, TraceMetric>> {
        metrics.iter().map(SerializableAnnotated).collect()
    }

    fn array(values: Vec<i64>) -> Option<Value> {
        AttributeValue::from(values).value.into_value()
    }

    /// A delta histogram metric with a single data point.
    fn histogram(point: serde_json::Value) -> serde_json::Value {
        delta_metric("histogram", point)
    }

    /// A delta exponential histogram metric with a single data point.
    fn exponential_histogram(point: serde_json::Value) -> serde_json::Value {
        delta_metric("exponentialHistogram", point)
    }

    fn delta_metric(kind: &str, mut point: serde_json::Value) -> serde_json::Value {
        point["timeUnixNano"] = "1544712660300000000".into();
        serde_json::json!({
            "name": "http.server.duration",
            kind: {"aggregationTemporality": 1, "dataPoints": [point]}
        })
    }

    /// The bucket attributes of a histogram metric.
    fn buckets(metric: &Annotated<TraceMetric>) -> serde_json::Value {
        let attributes = get_value!(metric.attributes!);
        serde_json::json!({
            "lowers": attributes.get_value(BUCKET_LOWERS),
            "uppers": attributes.get_value(BUCKET_UPPERS),
            "counts": attributes.get_value(BUCKET_COUNTS),
        })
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

        let (metrics, dropped) = convert_with(metric, Some(&resource), Some(&scope));

        assert_eq!(dropped, Dropped::default());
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
    fn test_start_time() {
        let (metrics, dropped) = convert(serde_json::json!({
            "name": "http.requests",
            "sum": {
                "aggregationTemporality": 1,
                "isMonotonic": true,
                "dataPoints": [{
                    "startTimeUnixNano": "1544712600300000000",
                    "timeUnixNano": "1544712660300000000",
                    "asInt": "1",
                    "exemplars": [{"asDouble": 1.0}]
                }]
            }
        }));

        assert_eq!(dropped, Dropped::default());
        assert_eq!(metrics.len(), 2);
        for metric in &metrics {
            let attributes = get_value!(metric.attributes!);
            assert_eq!(
                attributes.get_value(START_TIMESTAMP_NANOS),
                Some(&Value::I64(1_544_712_600_300_000_000))
            );
        }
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

        assert_eq!(dropped, Dropped::default());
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

        assert_eq!(dropped, Dropped::default());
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
            "value": 30.0,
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
    fn test_parse_histogram_without_min_max_sum() {
        // The open-ended first and last bucket collapse onto their finite bound, which are the
        // minimum and maximum. The sum is estimated from the bucket midpoints.
        let (metrics, dropped) = convert(histogram(serde_json::json!({
            "count": "3",
            "bucketCounts": ["1", "0", "2"],
            "explicitBounds": [0.0, 10.0]
        })));

        assert_eq!(dropped, Dropped::default());
        insta::assert_compact_json_snapshot!(buckets(&metrics[0]), @r#"{"counts": [1, 2], "lowers": [0.0, 10.0], "uppers": [0.0, 10.0]}"#);
        let metric = metrics[0].value().unwrap();
        assert_eq!(metric.value.value(), Some(&Value::F64(20.0)));
        let attributes = metric.attributes.value().unwrap();
        assert_eq!(attributes.get_value(HISTOGRAM_MIN), Some(&Value::F64(0.0)));
        assert_eq!(attributes.get_value(HISTOGRAM_MAX), Some(&Value::F64(10.0)));
    }

    #[test]
    fn test_parse_histogram_without_buckets() {
        // A histogram without explicit buckets is a single bucket from minimum to maximum.
        let (metrics, dropped) = convert(histogram(serde_json::json!({
            "count": "2",
            "sum": 10.0,
            "min": 4.0,
            "max": 6.0
        })));

        assert_eq!(dropped, Dropped::default());
        insta::assert_compact_json_snapshot!(buckets(&metrics[0]), @r#"{"counts": [2], "lowers": [4.0], "uppers": [6.0]}"#);
    }

    #[test]
    fn test_parse_histogram_downscaled() {
        // 33 non-empty buckets are one more than can be stored, neighbouring buckets are merged.
        let (metrics, dropped) = convert(histogram(serde_json::json!({
            "count": "33",
            "bucketCounts": vec!["1"; 33],
            "explicitBounds": (1..33).map(f64::from).collect::<Vec<_>>()
        })));

        assert_eq!(dropped, Dropped::default());
        let metric = &metrics[0];
        let attributes = get_value!(metric.attributes!);
        assert_eq!(
            attributes.get_value(BUCKET_COUNTS),
            array([vec![2; 16], vec![1]].concat()).as_ref()
        );
        assert_eq!(
            attributes.get_value(HISTOGRAM_MERGE_SHIFT),
            Some(&Value::I64(1))
        );
        assert_eq!(attributes.get_value(HISTOGRAM_SCALE), None);
    }

    #[test]
    fn test_parse_histogram_max_stored_buckets() {
        // 8 non-empty buckets with a limit of 4 merge neighbouring buckets once.
        let metric = serde_json::from_value(histogram(serde_json::json!({
            "count": "8",
            "bucketCounts": vec!["1"; 8],
            "explicitBounds": (1..8).map(f64::from).collect::<Vec<_>>()
        })))
        .unwrap();

        let mut metrics = Vec::new();
        let dropped = otel_to_sentry_trace_metrics(metric, None, None, 4, &mut |metric| {
            metrics.push(Annotated::new(metric));
            Ok::<_, ()>(())
        })
        .unwrap();

        assert_eq!(dropped, Dropped::default());
        let metric = &metrics[0];
        let attributes = get_value!(metric.attributes!);
        assert_eq!(
            attributes.get_value(BUCKET_COUNTS),
            array(vec![2; 4]).as_ref()
        );
        assert_eq!(
            attributes.get_value(HISTOGRAM_MERGE_SHIFT),
            Some(&Value::I64(1))
        );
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

        assert_eq!(dropped, Dropped::default());
        insta::assert_json_snapshot!(SerializableAnnotated(&metrics[0].value().unwrap().attributes), {
            r#"["sentry._internal.point_id"].value"# => "[point_id]",
        }, @r#"
        {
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
          "sentry._internal.point_id": {
            "type": "string",
            "value": "[point_id]"
          },
          "sentry.origin": {
            "type": "string",
            "value": "auto.otlp.metrics"
          }
        }
        "#);
    }

    #[test]
    fn test_parse_exponential_histogram_downscaled() {
        // The zero bucket and 32 positive buckets do not fit, only the positive buckets are merged.
        let (metrics, dropped) = convert(exponential_histogram(serde_json::json!({
            "count": "33",
            "scale": 3,
            "zeroCount": "1",
            "positive": {"offset": 0, "bucketCounts": vec!["1"; 32]}
        })));

        assert_eq!(dropped, Dropped::default());
        let metric = &metrics[0];
        let attributes = get_value!(metric.attributes!);
        assert_eq!(
            attributes.get_value(BUCKET_COUNTS),
            array([vec![1], vec![2; 16]].concat()).as_ref()
        );
        assert_eq!(
            attributes.get_value(HISTOGRAM_MERGE_SHIFT),
            Some(&Value::I64(1))
        );
        // Merging pairs of buckets lowers the scale from 3 to 2.
        assert_eq!(attributes.get_value(HISTOGRAM_SCALE), Some(&Value::I64(2)));
    }

    #[test]
    fn test_parse_histogram_with_only_min() {
        // A minimum without a maximum clamps the lowest bucket, the highest bucket collapses onto
        // its bound.
        let (metrics, dropped) = convert(histogram(serde_json::json!({
            "count": "3",
            "sum": 9.0,
            "min": 0.5,
            "bucketCounts": ["1", "1", "1"],
            "explicitBounds": [1.0, 5.0]
        })));

        assert_eq!(dropped, Dropped::default());
        insta::assert_compact_json_snapshot!(buckets(&metrics[0]), @r#"{"counts": [1, 1, 1], "lowers": [0.5, 1.0, 5.0], "uppers": [1.0, 5.0, 5.0]}"#);
    }

    #[test]
    fn test_parse_histogram_without_buckets_with_only_max() {
        // Without a minimum, the single bucket spans from the average to the maximum.
        let (metrics, dropped) = convert(histogram(serde_json::json!({
            "count": "2",
            "sum": 10.0,
            "max": 6.0
        })));

        assert_eq!(dropped, Dropped::default());
        insta::assert_compact_json_snapshot!(buckets(&metrics[0]), @r#"{"counts": [2], "lowers": [5.0], "uppers": [6.0]}"#);
    }

    #[test]
    fn test_parse_histogram_invalid_aggregates() {
        let cases = [
            (
                "min above the lowest bucket",
                histogram(serde_json::json!({
                    "count": "3",
                    "sum": 9.0,
                    "min": 3.0,
                    "bucketCounts": ["1", "1", "1"],
                    "explicitBounds": [1.0, 5.0]
                })),
            ),
            (
                "min below the lowest bucket",
                histogram(serde_json::json!({
                    "count": "1",
                    "sum": 3.0,
                    "min": 0.0,
                    "max": 3.0,
                    "bucketCounts": ["0", "1", "0"],
                    "explicitBounds": [1.0, 5.0]
                })),
            ),
            (
                "max below the highest bucket",
                histogram(serde_json::json!({
                    "count": "2",
                    "max": 0.5,
                    "bucketCounts": ["1", "1", "0"],
                    "explicitBounds": [1.0, 5.0]
                })),
            ),
            (
                "min above max",
                histogram(serde_json::json!({
                    "count": "2",
                    "sum": 10.0,
                    "min": 6.0,
                    "max": 4.0
                })),
            ),
            (
                "sum below count times min",
                histogram(serde_json::json!({
                    "count": "2",
                    "sum": 4.0,
                    "min": 3.0,
                    "max": 6.0
                })),
            ),
            (
                "sum above the upper bounds",
                histogram(serde_json::json!({
                    "count": "2",
                    "sum": 100.0,
                    "bucketCounts": ["1", "1", "0"],
                    "explicitBounds": [1.0, 5.0]
                })),
            ),
            (
                "exponential min below the lowest bucket",
                exponential_histogram(serde_json::json!({
                    "count": "3",
                    "min": 0.5,
                    "scale": 0,
                    "positive": {"offset": 0, "bucketCounts": ["1", "2"]}
                })),
            ),
            (
                "exponential sum above the upper bounds",
                exponential_histogram(serde_json::json!({
                    "count": "3",
                    "sum": 100.0,
                    "scale": 0,
                    "positive": {"offset": 0, "bucketCounts": ["1", "2"]}
                })),
            ),
        ];

        let invalid_aggregates = Dropped {
            invalid: 0,
            invalid_aggregates: 1,
        };
        for (case, metric) in cases {
            assert_eq!(convert(metric), (vec![], invalid_aggregates), "{case}");
        }
    }

    #[test]
    fn test_parse_histogram_invalid_aggregates_with_exemplar() {
        let (metrics, dropped) = convert(histogram(serde_json::json!({
            "count": "1",
            "sum": 100.0,
            "bucketCounts": ["1", "0"],
            "explicitBounds": [10.0],
            "exemplars": [{"timeUnixNano": "1544712660300000000", "asDouble": 5.0}]
        })));

        assert!(metrics.is_empty());
        assert_eq!(
            dropped,
            Dropped {
                invalid: 0,
                invalid_aggregates: 2,
            }
        );
    }

    #[test]
    fn test_parse_histogram_aggregates_on_bounds() {
        // The values 10, 10 and 20 are on the upper bound of their bucket and the maximum, which
        // are inclusive.
        let (metrics, dropped) = convert(histogram(serde_json::json!({
            "count": "3",
            "sum": 40.0,
            "min": 10.0,
            "max": 20.0,
            "bucketCounts": ["0", "2", "1"],
            "explicitBounds": [0.0, 10.0]
        })));

        assert_eq!(dropped, Dropped::default());
        insta::assert_compact_json_snapshot!(buckets(&metrics[0]), @r#"{"counts": [2, 1], "lowers": [10.0, 10.0], "uppers": [10.0, 20.0]}"#);
    }

    #[test]
    fn test_parse_exponential_histogram_min_rounded_below_bucket() {
        // SDKs may put a value on a bucket boundary into the bucket above it, the minimum is then
        // slightly below the computed lower bound and still clamps the lowest bucket.
        let min = 2.0 - 1e-12;
        let (metrics, dropped) = convert(exponential_histogram(serde_json::json!({
            "count": "1",
            "min": min,
            "scale": 3,
            "positive": {"offset": 8, "bucketCounts": ["1"]}
        })));

        assert_eq!(dropped, Dropped::default());
        let metric = &metrics[0];
        let attributes = get_value!(metric.attributes!);
        assert_eq!(attributes.get_value(HISTOGRAM_MIN), Some(&Value::F64(min)));
        let lowers = AttributeValue::from(vec![min]).value.into_value();
        assert_eq!(attributes.get_value(BUCKET_LOWERS), lowers.as_ref());
    }

    #[test]
    fn test_parse_exponential_histogram_with_only_min() {
        let (metrics, dropped) = convert(exponential_histogram(serde_json::json!({
            "count": "5",
            "sum": 6.0,
            "min": -1.5,
            "scale": 0,
            "zeroCount": "1",
            "positive": {"offset": 0, "bucketCounts": ["1", "2"]},
            "negative": {"offset": 0, "bucketCounts": ["1"]}
        })));

        assert_eq!(dropped, Dropped::default());
        insta::assert_compact_json_snapshot!(buckets(&metrics[0]), @r#"{"counts": [1, 1, 1, 2], "lowers": [-1.5, -0.0, 1.0, 2.0], "uppers": [-1.0, 0.0, 2.0, 4.0]}"#);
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
        assert_eq!(cumulative_sum, (vec![], Dropped::invalid(2)));

        let up_down_counter = convert(serde_json::json!({
            "name": "queue.delta",
            "sum": {
                "aggregationTemporality": 1,
                "isMonotonic": false,
                "dataPoints": [{"timeUnixNano": "1544712660300000000", "asInt": "-1"}]
            }
        }));
        assert_eq!(up_down_counter, (vec![], Dropped::invalid(1)));

        let cumulative_histogram = convert(serde_json::json!({
            "name": "http.server.duration",
            "histogram": {
                "aggregationTemporality": 2,
                "dataPoints": [{"timeUnixNano": "1544712660300000000", "count": "1", "sum": 1.0}]
            }
        }));
        assert_eq!(cumulative_histogram, (vec![], Dropped::invalid(1)));

        let summary = convert(serde_json::json!({
            "name": "rpc.duration",
            "summary": {
                "dataPoints": [{"timeUnixNano": "1544712660300000000", "count": "1", "sum": 1.0}]
            }
        }));
        assert_eq!(summary, (vec![], Dropped::invalid(1)));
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
        assert_eq!(missing_value, (vec![], Dropped::invalid(2)));

        let empty_histogram = convert(histogram(serde_json::json!({
            "count": "0",
            "bucketCounts": ["0", "0"],
            "explicitBounds": [10.0]
        })));
        assert_eq!(empty_histogram, (vec![], Dropped::invalid(1)));

        let mismatched_bounds = convert(histogram(serde_json::json!({
            "count": "1",
            "bucketCounts": ["1"],
            "explicitBounds": [10.0, 20.0]
        })));
        assert_eq!(mismatched_bounds, (vec![], Dropped::invalid(1)));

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
        assert_eq!(convert_with(nan, None, None).1, Dropped::invalid(1));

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
        let (metrics, dropped) = convert_with(infinite_min, None, None);
        assert!(metrics.is_empty());
        assert_eq!(dropped, Dropped::invalid(1));
    }

    #[test]
    fn test_parse_invalid_histogram_buckets() {
        let cases = [
            // Bounds must be strictly increasing.
            (
                "unsorted bounds",
                histogram(serde_json::json!({
                    "count": "3",
                    "bucketCounts": ["0", "3", "0"],
                    "explicitBounds": [10.0, 5.0]
                })),
            ),
            (
                "duplicate bounds",
                histogram(serde_json::json!({
                    "count": "3",
                    "bucketCounts": ["0", "3", "0"],
                    "explicitBounds": [5.0, 5.0]
                })),
            ),
            // The count must match the sum of the bucket counts.
            (
                "count mismatch",
                histogram(serde_json::json!({
                    "count": "1000",
                    "sum": 1000.0,
                    "bucketCounts": ["1", "1"],
                    "explicitBounds": [10.0]
                })),
            ),
            (
                "exponential count mismatch",
                exponential_histogram(serde_json::json!({
                    "count": "10",
                    "scale": 0,
                    "zeroCount": "1",
                    "positive": {"offset": 0, "bucketCounts": ["2", "3"]}
                })),
            ),
            // Scales above the supported range collapse all buckets onto 1.
            (
                "exponential scale too large",
                exponential_histogram(serde_json::json!({
                    "count": "5",
                    "scale": 1000,
                    "positive": {"offset": 0, "bucketCounts": ["2", "3"]}
                })),
            ),
        ];

        for (case, metric) in cases {
            assert_eq!(convert(metric), (vec![], Dropped::invalid(1)), "{case}");
        }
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

        assert_eq!(dropped, Dropped::default());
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

        assert_eq!(dropped, Dropped::invalid(1));
        assert_eq!(metrics.len(), 1);
    }

    #[test]
    fn test_sink_error_stops_conversion() {
        let point = serde_json::json!({
            "timeUnixNano": "1544712660300000000",
            "asDouble": 1.5,
            "exemplars": [{"timeUnixNano": "1544712660300000000", "asDouble": 1.5}]
        });
        let metric = serde_json::from_value(serde_json::json!({
            "name": "queue.size",
            "gauge": {"dataPoints": vec![point; 1_000]}
        }))
        .unwrap();

        let mut converted = 0;
        let result =
            otel_to_sentry_trace_metrics(metric, None, None, MAX_STORED_BUCKETS, &mut |_| {
                converted += 1;
                if converted == 3 { Err(()) } else { Ok(()) }
            });

        assert_eq!(result, Err(()));
        assert_eq!(converted, 3);
    }

    #[test]
    fn test_parse_exponential_histogram_max_buckets() {
        // 160 buckets per side are accepted and merged into buckets of 16.
        let side = serde_json::json!({
            "offset": 0,
            "bucketCounts": vec!["1"; MAX_HISTOGRAM_BUCKETS]
        });
        let (metrics, dropped) = convert(exponential_histogram(serde_json::json!({
            "count": "320",
            "scale": 0,
            "positive": side.clone(),
            "negative": side
        })));

        assert_eq!(dropped, Dropped::default());
        let metric = &metrics[0];
        assert_eq!(
            get_value!(metric.attributes!).get_value(BUCKET_COUNTS),
            array(vec![16; 20]).as_ref()
        );

        // A single side with more than 160 buckets drops the data point.
        let too_many = convert(exponential_histogram(serde_json::json!({
            "count": "161",
            "scale": 0,
            "negative": {"offset": 0, "bucketCounts": vec!["1"; MAX_HISTOGRAM_BUCKETS + 1]}
        })));
        assert_eq!(too_many, (vec![], Dropped::invalid(1)));
    }
}
