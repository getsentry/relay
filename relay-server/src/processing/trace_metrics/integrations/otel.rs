use opentelemetry_proto::tonic::common::v1::{InstrumentationScope, KeyValue};
use opentelemetry_proto::tonic::metrics::v1::{AggregationTemporality, Gauge, Metric, Sum, metric};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use relay_cogs::AppFeature;
use relay_config::ByteSize;
use relay_event_schema::protocol::TraceMetric;
use relay_event_schema::protocol::trace_metric::container::{
    ContainerMetadata, InferIp, InferUserAgent, IngestSettings,
};
use relay_otel::descriptors::Decodable;
use relay_otel::otel_metrics::MetricsData;
use relay_quotas::DataCategory;

use crate::Envelope;
use crate::envelope::{
    EnvelopeHeaders, IntegrationItem, ItemContainer, TraceMetricItem, WithHeader,
};
use crate::integrations::{Integration, OtelFormat, TraceMetricsIntegration};
use crate::managed::{Counted, Managed, ManagedEnvelope, Quantities, RecordKeeper, Rejected};
use crate::processing::trace_metrics::utils::{calculate_memory_size, calculate_size};
use crate::processing::trace_metrics::{Error, Result};
use crate::processing::{self, Intermediates, Nothing, Output};
use crate::services::outcome::DiscardReason;

/// An OTeL metrics integration item extracted from an envelope.
#[derive(Debug)]
pub struct SerializedOtelTraceMetricsIntegration {
    /// Original integration envelope headers.
    headers: EnvelopeHeaders,
    /// The first OTeL metrics integration item in the envelope.
    item: IntegrationItem,
    /// The wire format of the integration payload.
    format: OtelFormat,
}

impl Counted for SerializedOtelTraceMetricsIntegration {
    fn quantities(&self) -> Quantities {
        self.item.quantities()
    }
}

/// A processor for OTeL metrics integrations.
///
/// Converts OTeL metrics integration items into intermediate trace metric envelopes, which are
/// processed like trace metrics sent by an SDK.
#[derive(Debug)]
pub struct OtelTraceMetricsIntegrationProcessor;

impl processing::Processor for OtelTraceMetricsIntegrationProcessor {
    type Input = SerializedOtelTraceMetricsIntegration;
    type Output = Nothing;
    type Error = Error;

    fn cogs() -> relay_cogs::FeatureWeights {
        AppFeature::TraceMetrics.into()
    }

    fn prepare_envelope(&self, envelope: &mut ManagedEnvelope) -> Option<Managed<Self::Input>> {
        let (item, format) = envelope
            .envelope_mut()
            .take_item_by_map::<IntegrationItem, _>(|item| match item.integration() {
                Some(Integration::TraceMetrics(TraceMetricsIntegration::OtelV1 { format })) => {
                    Some(format)
                }
                _ => None,
            })?;
        let headers = envelope.envelope().headers().clone();

        let work = SerializedOtelTraceMetricsIntegration {
            headers,
            item,
            format,
        };
        Some(Managed::with_meta_from_managed_envelope(envelope, work))
    }

    async fn process(
        &self,
        work: Managed<Self::Input>,
        ctx: processing::Context<'_>,
    ) -> Result<Output<Self::Output>, Rejected<Self::Error>> {
        let intermediates = work.try_map(|work, records| {
            expand(
                work,
                records,
                ctx.config.max_expanded_trace_metric_operations(),
                ctx.config.max_expanded_trace_metrics_size(),
            )
        })?;
        Ok(Output::intermediates(intermediates))
    }
}

/// Expands an OTeL metrics integration into an envelope of trace metrics that can be returned to
/// the processing pipeline.
fn expand(
    SerializedOtelTraceMetricsIntegration {
        headers,
        item,
        format,
    }: SerializedOtelTraceMetricsIntegration,
    records: &mut RecordKeeper,
    max_ops: usize,
    max_size: ByteSize,
) -> Result<Intermediates> {
    // Byte counts change from the size of the payload to the size of the converted trace metrics.
    records.lenient(DataCategory::TraceMetricByte);

    let payload = item.data().payload();
    let parsed = parse_metrics_data(format, &payload, max_ops)?;

    let mut metrics = Vec::new();
    let mut total_size = 0;
    let mut dropped = 0;

    for resource_metrics in parsed.resource_metrics {
        let resource = resource_metrics.resource.as_ref();
        for scope_metrics in resource_metrics.scope_metrics {
            let scope = scope_metrics.scope.as_ref();
            for metric in scope_metrics.metrics {
                // Reject metrics which would expand beyond the limit before converting them.
                let estimated_size = estimate_expanded_size(&metric, resource, scope);
                if total_size + estimated_size > max_size.as_bytes() {
                    return Err(Error::Invalid(DiscardReason::RequestTooLarge));
                }

                let (converted, invalid) =
                    relay_otel::otel_to_sentry_trace_metrics(metric, resource, scope);
                dropped += invalid;

                for metric in converted {
                    total_size += calculate_memory_size(&metric);
                    if total_size > max_size.as_bytes() {
                        return Err(Error::Invalid(DiscardReason::RequestTooLarge));
                    }

                    records.add([
                        (DataCategory::TraceMetric, 1),
                        (
                            DataCategory::TraceMetricByte,
                            calculate_size(&metric) as usize,
                        ),
                    ]);
                    metrics.push(WithHeader::just(metric.into()));
                }
            }
        }
    }

    // Undo all the base item quantities, as they will be completely taken over by the parsed
    // contents, which contains an arbitrary amount of items (even 0).
    records.remove(&item);

    // Data points which could not be converted are still accounted for.
    if dropped > 0 {
        let dropped = (DataCategory::TraceMetric, dropped);
        records.add(dropped);
        records.reject_err(Error::Invalid(DiscardReason::InvalidTraceMetric), dropped);
    }

    create_intermediates(headers, metrics)
}

/// Estimates the memory needed to convert a metric, without converting it.
///
/// Every data point and exemplar copies the resource and scope attributes, and every exemplar also
/// copies the attributes of its data point. A small payload can therefore expand far beyond its own
/// size, which has to be rejected before allocating it.
fn estimate_expanded_size(
    metric: &Metric,
    resource: Option<&Resource>,
    scope: Option<&InstrumentationScope>,
) -> usize {
    let shared = metric.name.len()
        + resource.map_or(0, Message::encoded_len)
        + scope.map_or(0, Message::encoded_len);
    let point = |attributes: &[KeyValue], exemplars: usize| {
        let own: usize = attributes.iter().map(Message::encoded_len).sum();
        (shared + own).saturating_mul(1 + exemplars)
    };
    let is_delta = |temporality| temporality == AggregationTemporality::Delta as i32;
    let is_cumulative = |temporality| temporality == AggregationTemporality::Cumulative as i32;

    match &metric.data {
        Some(metric::Data::Gauge(Gauge { data_points })) => data_points
            .iter()
            .map(|p| point(&p.attributes, p.exemplars.len()))
            .fold(0, usize::saturating_add),
        Some(metric::Data::Sum(Sum {
            data_points,
            aggregation_temporality,
            is_monotonic,
        })) if (*is_monotonic && is_delta(*aggregation_temporality))
            || (!*is_monotonic && is_cumulative(*aggregation_temporality)) =>
        {
            data_points
                .iter()
                .map(|p| point(&p.attributes, p.exemplars.len()))
                .fold(0, usize::saturating_add)
        }
        Some(metric::Data::Histogram(histogram)) if is_delta(histogram.aggregation_temporality) => {
            histogram
                .data_points
                .iter()
                .map(|p| point(&p.attributes, p.exemplars.len()))
                .fold(0, usize::saturating_add)
        }
        Some(metric::Data::ExponentialHistogram(histogram))
            if is_delta(histogram.aggregation_temporality) =>
        {
            histogram
                .data_points
                .iter()
                .map(|p| point(&p.attributes, p.exemplars.len()))
                .fold(0, usize::saturating_add)
        }
        // Other metrics are not converted.
        Some(_) | None => 0,
    }
}

fn create_intermediates(
    headers: EnvelopeHeaders,
    metrics: Vec<WithHeader<TraceMetric>>,
) -> Result<Intermediates> {
    let metadata = ContainerMetadata {
        version: Some(2),
        ingest_settings: Some(IngestSettings {
            infer_ip: Some(InferIp::Never),
            infer_user_agent: Some(InferUserAgent::Never),
        }),
    };

    let mut container = TraceMetricItem::new();
    ItemContainer::from_parts(metadata, metrics)
        .write_to(&mut container)
        .map_err(|_| Error::Invalid(DiscardReason::Internal))?;

    let mut envelope = Envelope::from_request(None, headers.meta().clone());
    envelope.add_item(container);

    Ok(Intermediates::from_envelope(envelope))
}

fn parse_metrics_data(format: OtelFormat, payload: &[u8], max_ops: usize) -> Result<MetricsData> {
    match format {
        OtelFormat::Json => {
            relay_serialization::serde::deserialize_json(payload, max_ops).map_err(|e| {
                relay_log::debug!(
                    error = &e as &dyn std::error::Error,
                    "Failed to parse metrics data as JSON"
                );

                match e {
                    relay_serialization::serde::Error::LimitExceeded(_) => {
                        Error::Invalid(DiscardReason::RequestTooLarge)
                    }
                    relay_serialization::serde::Error::Serde(_) => {
                        Error::Invalid(DiscardReason::InvalidJson)
                    }
                }
            })
        }
        OtelFormat::Protobuf => MetricsData::decode_bounded(payload, max_ops).map_err(|e| {
            relay_log::debug!(
                error = &e as &dyn std::error::Error,
                "Failed to parse metrics data as protobuf"
            );

            match e {
                relay_serialization::prost::Error::LimitExceeded => {
                    Error::Invalid(DiscardReason::RequestTooLarge)
                }
                relay_serialization::prost::Error::ScanError(_)
                | relay_serialization::prost::Error::Decode(_) => {
                    Error::Invalid(DiscardReason::InvalidProtobuf)
                }
            }
        }),
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;
    use relay_otel::otel_metrics::{Metric, ResourceMetrics, ScopeMetrics};

    use super::*;

    fn metrics_with_metrics(n: usize) -> MetricsData {
        MetricsData {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric::default(); n],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    }

    #[test]
    fn test_basic_protobuf() {
        let metrics_data = MetricsData {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric {
                        name: "queue.size".to_owned(),
                        unit: "By".to_owned(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                schema_url: "http://example.com".to_owned(),
                ..Default::default()
            }],
        };

        let parsed =
            parse_metrics_data(OtelFormat::Protobuf, &metrics_data.encode_to_vec(), 1000).unwrap();
        assert_eq!(parsed, metrics_data);
    }

    #[test]
    fn test_abusive_json() {
        let mut abusive_metrics = "{},".repeat(1_001);
        abusive_metrics.pop();

        let json = r#"{"resourceMetrics": [{"scopeMetrics": [{"metrics": ["#.to_owned()
            + &abusive_metrics
            + "]}]}]}";

        assert!(matches!(
            parse_metrics_data(OtelFormat::Json, json.as_bytes(), 1000),
            Err(Error::Invalid(DiscardReason::RequestTooLarge))
        ));
    }

    #[test]
    fn test_abusive_protobuf() {
        // resource_metrics + scope_metrics + one op per metric.
        let payload = metrics_with_metrics(1_001).encode_to_vec();

        assert!(matches!(
            parse_metrics_data(OtelFormat::Protobuf, &payload, 1000),
            Err(Error::Invalid(DiscardReason::RequestTooLarge))
        ));
        assert!(parse_metrics_data(OtelFormat::Protobuf, &payload, 1003).is_ok());
    }

    fn parse_both(metrics: &MetricsData) -> (bool, bool) {
        let proto = parse_metrics_data(OtelFormat::Protobuf, &metrics.encode_to_vec(), 1000);
        let json = serde_json::to_string(metrics).unwrap();
        let json = parse_metrics_data(OtelFormat::Json, json.as_bytes(), 1000);
        (proto.is_ok(), json.is_ok())
    }

    #[test]
    fn test_protobuf_and_json_accept_small() {
        assert_eq!(parse_both(&metrics_with_metrics(10)), (true, true));
    }

    #[test]
    fn test_protobuf_and_json_reject_large() {
        assert_eq!(parse_both(&metrics_with_metrics(2_000)), (false, false));
    }

    #[test]
    fn test_estimate_expanded_size() {
        let resource: Resource = serde_json::from_value(serde_json::json!({
            "attributes": [{"key": "large", "value": {"stringValue": "x".repeat(10_000)}}]
        }))
        .unwrap();
        let metric: Metric = serde_json::from_value(serde_json::json!({
            "name": "queue.size",
            "gauge": {"dataPoints": vec![serde_json::json!({"asDouble": 1.5}); 1_000]}
        }))
        .unwrap();

        // Every data point copies the resource attributes.
        let estimated = estimate_expanded_size(&metric, Some(&resource), None);
        assert!(estimated >= 1_000 * 10_000);

        // Without attributes, only the name is copied.
        assert_eq!(
            estimate_expanded_size(&metric, None, None),
            1_000 * "queue.size".len()
        );
    }

    fn estimate_unconverted(mut metric: serde_json::Value) -> usize {
        let resource: Resource = serde_json::from_value(serde_json::json!({
            "attributes": [{"key": "large", "value": {"stringValue": "x".repeat(10_000)}}]
        }))
        .unwrap();
        metric["name"] = serde_json::json!("queue.size");
        let metric: Metric = serde_json::from_value(metric).unwrap();
        estimate_expanded_size(&metric, Some(&resource), None)
    }

    #[test]
    fn test_estimate_expanded_size_cumulative_monotonic_sum() {
        let points = vec![serde_json::json!({"asDouble": 1.5}); 1_000];
        let metric = serde_json::json!({
            "sum": {"dataPoints": points, "aggregationTemporality": 2, "isMonotonic": true}
        });
        assert_eq!(estimate_unconverted(metric), 0);
    }

    #[test]
    fn test_estimate_expanded_size_delta_non_monotonic_sum() {
        let points = vec![serde_json::json!({"asDouble": 1.5}); 1_000];
        let metric = serde_json::json!({
            "sum": {"dataPoints": points, "aggregationTemporality": 1, "isMonotonic": false}
        });
        assert_eq!(estimate_unconverted(metric), 0);
    }

    #[test]
    fn test_estimate_expanded_size_cumulative_histogram() {
        let metric = serde_json::json!({
            "histogram": {"dataPoints": [{"count": "1"}], "aggregationTemporality": 2}
        });
        assert_eq!(estimate_unconverted(metric), 0);
    }

    #[test]
    fn test_estimate_expanded_size_cumulative_exponential_histogram() {
        let metric = serde_json::json!({
            "exponentialHistogram": {"dataPoints": [{"count": "1"}], "aggregationTemporality": 2}
        });
        assert_eq!(estimate_unconverted(metric), 0);
    }

    #[test]
    fn test_invalid_json() {
        assert!(matches!(
            parse_metrics_data(OtelFormat::Json, b"{", 1000),
            Err(Error::Invalid(DiscardReason::InvalidJson))
        ));
    }

    #[test]
    fn test_invalid_protobuf() {
        assert!(matches!(
            parse_metrics_data(OtelFormat::Protobuf, b"\xff\xff\xff", 1000),
            Err(Error::Invalid(DiscardReason::InvalidProtobuf))
        ));
    }
}
