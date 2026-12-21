use crate::envelope::IntegrationItem;
use relay_cogs::AppFeature;
use relay_config::ByteSize;
use relay_conventions::attributes::{SENTRY__ENVIRONMENT, SENTRY__RELEASE};
use relay_event_schema::protocol::ourlog::container::{InferIp, InferUserAgent, IngestSettings};
use relay_quotas::DataCategory;

use crate::envelope::WithHeader;
use crate::integrations::{Integration, LogsIntegration};
use crate::managed::{Managed, ManagedEnvelope, RecordKeeper, Rejected};
use crate::processing::logs::integrations::{
    Error, SerializedLogsIntegration, create_intermediates,
};
use crate::processing::{self, Intermediates, Nothing, Output};
use crate::services::outcome::DiscardReason;

/// A processor for Browser Report log integrations.
///
/// This processor only produces intermediates (items
/// that are put back into the processing pipeline) by
/// converting log integration items into actual logs. It
/// never passes anything on to the store or another Relay.
#[derive(Debug)]
pub struct BrowserReportLogsIntegrationProcessor;

impl processing::Processor for BrowserReportLogsIntegrationProcessor {
    type Input = SerializedLogsIntegration;
    type Output = Nothing;
    type Error = Error;

    fn cogs() -> relay_cogs::FeatureWeights {
        AppFeature::Logs.into()
    }

    fn prepare_envelope(&self, envelope: &mut ManagedEnvelope) -> Option<Managed<Self::Input>> {
        let item = envelope
            .envelope_mut()
            .take_item_if::<IntegrationItem>(|item| {
                matches!(
                    item.integration(),
                    Some(Integration::Logs(LogsIntegration::BrowserReport))
                )
            })?;
        let headers = envelope.envelope().headers().clone();

        let work = SerializedLogsIntegration { headers, item };
        Some(Managed::with_meta_from_managed_envelope(envelope, work))
    }

    async fn process(
        &self,
        work: Managed<Self::Input>,
        ctx: processing::Context<'_>,
    ) -> Result<Output<Self::Output>, Rejected<Self::Error>> {
        let intermediates = work.try_map(|sli, records| {
            expand(
                sli,
                records,
                ctx.config.max_expanded_log_operations(),
                ctx.config.max_expanded_logs_size(),
            )
        })?;
        Ok(Output::intermediates(intermediates))
    }
}

/// Expands a Browser report log integration into an envelope of logs that can be
/// returned to the processing pipeline.
///
/// Accepts a single report as well as a list, because Safari sends each CSP report as a
/// single object, deviating from the spec.
fn expand(
    SerializedLogsIntegration { headers, item }: SerializedLogsIntegration,
    records: &mut RecordKeeper,
    max_ops: usize,
    max_logs_size: ByteSize,
) -> Result<Intermediates, Error> {
    // Log byte counts will change here as we go from an estimated count based on the body, to
    // accurately counted bytes.
    records.lenient(DataCategory::LogByte);

    let payload = item.data().payload();
    let received_at = headers.meta().received_at();
    let release = headers.get_header(SENTRY__RELEASE).and_then(|h| h.as_str());
    let environment = headers
        .get_header(SENTRY__ENVIRONMENT)
        .and_then(|h| h.as_str());

    let mut total_logs_size = 0;
    let mut logs = vec![];

    let maybe_reports: Result<Vec<_>, _> =
        relay_serialization::serde::deserialize_json(&payload, max_ops);

    // See if we encountered a limit during our first deserialization attempt; if so,
    // propagate this immediately.
    if let Err(relay_serialization::serde::Error::LimitExceeded(_)) = maybe_reports {
        return Err(Error::Invalid(DiscardReason::RequestTooLarge));
    }

    // We might still have a (legitimate) parsing error, or this might be a single report,
    // so just try to parse this as a single report.
    let reports: Vec<_> = maybe_reports
        .or_else(|_| {
            relay_serialization::serde::deserialize_json(&payload, max_ops)
                .map(|report| vec![report])
        })
        .map_err(|e| match e {
            relay_serialization::serde::Error::LimitExceeded(_) => {
                Error::Invalid(DiscardReason::RequestTooLarge)
            }
            relay_serialization::serde::Error::Serde(_) => {
                Error::Invalid(DiscardReason::InvalidJson)
            }
        })?;

    for report in reports {
        if let Some(log) =
            relay_ourlogs::browser_report_to_sentry_log(report, received_at, release, environment)
        {
            // <https://github.com/getsentry/relay/issues/6605>: This is only used to keep records in case serializing
            // the logs back into an envelope fails. Consider removing it.
            let byte_size = relay_ourlogs::calculate_size(&log);
            let memory_size = relay_ourlogs::calculate_memory_size(&log);

            total_logs_size += memory_size as usize;

            if total_logs_size > max_logs_size.as_bytes() {
                return Err(Error::Invalid(DiscardReason::RequestTooLarge));
            }

            records.add([
                (DataCategory::LogItem, 1),
                (DataCategory::LogByte, byte_size as usize),
            ]);

            logs.push(WithHeader::just(log.into()));
        }
    }

    // Undo all the base item quantities, as they will be completely taken over by the parsed
    // contents, which contains an arbitrary amount of items (even 0).
    records.remove(&item);

    let settings = IngestSettings {
        infer_user_agent: Some(InferUserAgent::Auto),
        infer_ip: Some(InferIp::Never),
    };

    create_intermediates(headers, logs, settings)
}
