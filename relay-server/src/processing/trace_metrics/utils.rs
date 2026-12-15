use relay_event_schema::protocol::{
    MetricType, TraceMetric, attributes_memory_size, value_memory_size, value_size,
};
use relay_protocol::{Object, Value};

use crate::envelope::WithHeader;

pub const HISTOGRAM_COUNT: &str = "sentry._internal.histogram_count";
pub const HISTOGRAM_MIN: &str = "sentry._internal.histogram_min";
pub const HISTOGRAM_MAX: &str = "sentry._internal.histogram_max";
pub const HISTOGRAM_KIND: &str = "sentry._internal.histogram_kind";
pub const HISTOGRAM_SCALE: &str = "sentry._internal.histogram_scale";
pub const HISTOGRAM_MERGE_SHIFT: &str = "sentry._internal.histogram_merge_shift";
pub const BUCKET_LOWERS: &str = "sentry._internal.bucket_lowers";
pub const BUCKET_UPPERS: &str = "sentry._internal.bucket_uppers";
pub const BUCKET_COUNTS: &str = "sentry._internal.bucket_counts";

/// Returns the calculated size of a trace metric.
///
/// Unlike [`calculate_size`], this accesses the already materialized byte size
/// from the header, instead of calculating it.
///
/// When compiled with debug assertions the function asserts the presence of a materialized byte size.
pub fn get_calculated_byte_size(metric: &WithHeader<TraceMetric>) -> usize {
    let bytes = metric.header.as_ref().and_then(|header| header.byte_size);

    debug_assert!(
        bytes.is_some(),
        "processed trace metrics should always have a byte size assigned"
    );

    let bytes = bytes.unwrap_or_else(|| metric.value().map_or(1, calculate_size));

    usize::try_from(bytes).unwrap_or(usize::MAX)
}

/// Calculates the byte size for a trace metric.
///
/// Similar to [`relay_ourlogs::calculate_size`].
pub fn calculate_size(metric: &TraceMetric) -> u64 {
    let mut total_size = 0;

    total_size += metric.name.value().map_or(0, |s| s.len());
    total_size += match (metric.ty.value(), metric.value.value()) {
        (Some(MetricType::Histogram), Some(Value::Object(fields))) => histogram_size(fields),
        // Currently always a number (8 bytes), but could be a string for sets in the future.
        _ => value_size(&metric.value),
    };

    if let Some(attributes) = metric.attributes.value() {
        total_size += relay_event_schema::protocol::attributes_size(attributes);
    }

    u64::try_from(total_size).unwrap_or(u64::MAX).max(1)
}

/// Sized as stored, fields count with their internal attribute names.
///
/// Counting the full internal keys on purpose for now, even the alpha-only ones, since it's
/// closer to storage cost. We'll switch to a more stable calculation later.
fn histogram_size(fields: &Object<Value>) -> usize {
    fields
        .iter()
        .map(|(key, value)| {
            let key = match key.as_str() {
                "sum" => "",
                "count" => HISTOGRAM_COUNT,
                "min" => HISTOGRAM_MIN,
                "max" => HISTOGRAM_MAX,
                "kind" => HISTOGRAM_KIND,
                "scale" => HISTOGRAM_SCALE,
                "merge_shift" => HISTOGRAM_MERGE_SHIFT,
                "bucket_lowers" => BUCKET_LOWERS,
                "bucket_uppers" => BUCKET_UPPERS,
                "bucket_counts" => BUCKET_COUNTS,
                key => key,
            };
            key.len() + value_size(value)
        })
        .sum()
}

/// Approximates the memory footprint of a trace metric.
///
/// Similar to [`relay_ourlogs::calculate_memory_size`].
pub fn calculate_memory_size(metric: &TraceMetric) -> usize {
    let mut memory_size = std::mem::size_of_val(metric);

    memory_size += metric.name.value().map_or(0, |s| s.len());
    // Only histogram values allocate, numbers are inline.
    if let (Some(MetricType::Histogram), Some(Value::Object(_))) =
        (metric.ty.value(), metric.value.value())
    {
        memory_size += value_memory_size(&metric.value);
    }

    if let Some(attributes) = metric.attributes.value() {
        memory_size += attributes_memory_size(attributes);
    }

    memory_size += metric
        .other
        .iter()
        .map(|(k, v)| k.len() + value_memory_size(v))
        .sum::<usize>();

    memory_size
}
