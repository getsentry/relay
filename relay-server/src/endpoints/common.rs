//! Common facilities for ingesting events through store-like endpoints.
use std::io;

use axum::extract::rejection::{BytesRejection, FailedToBufferBody};
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use bytes::Bytes;
use chrono::Utc;
use futures::TryStreamExt;
use futures::stream::BoxStream;
use relay_config::{ConfigSnapshot, RelayMode};
use relay_event_schema::protocol::{EventId, EventType};
use relay_quotas::{DataCategory, DimensionMap, PropagatableRateLimits, RateLimits};
use relay_statsd::metric;
use relay_system::Addr;
use serde::Deserialize;

use crate::envelope::{
    AttachmentItem, AttachmentPlaceholder, AttachmentType, ContentType, Envelope, EnvelopeError,
    Item, ItemType, Items, MetricBucketsItem,
};
use crate::managed::{Managed, Rejected};
use crate::service::ServiceState;
use crate::services::buffer::{ProjectKeyPair, PushError};
use crate::services::outcome::{DiscardItemType, DiscardReason, Outcome};
use crate::services::processor::{BucketSource, MetricData, ProcessMetrics};
use crate::services::upload::{
    Create, CreateResult, ProjectContext, Stream, StreamResult, StreamSource, Upload, UploadMode,
};
use crate::statsd::{RelayCounters, RelayDistributions};
use crate::utils::{
    self, ApiErrorResponse, BoundedStream, FormDataIter, find_error_source, is_length_limit_error,
    rmp,
};

#[derive(Clone, Copy, Debug, thiserror::Error)]
#[error("the service is overloaded")]
pub struct ServiceUnavailable;

impl From<relay_system::SendError> for ServiceUnavailable {
    fn from(_: relay_system::SendError) -> Self {
        Self
    }
}

impl IntoResponse for ServiceUnavailable {
    fn into_response(self) -> axum::response::Response {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            ApiErrorResponse::from_error(&self),
        )
            .into_response()
    }
}

/// Error type for all store-like requests.
#[derive(Debug, thiserror::Error)]
pub enum BadStoreRequest {
    #[error("empty request body")]
    EmptyBody,

    #[error("envelope contains internal items")]
    InternalEnvelope,

    #[error("invalid request body")]
    InvalidBody(#[source] std::io::Error),

    #[error("invalid JSON data: {0:?}")]
    InvalidJson(#[source] serde_json::Error),

    #[error("invalid messagepack data")]
    InvalidMsgpack(#[source] rmp_serde::decode::Error),

    #[error("invalid event envelope")]
    InvalidEnvelope(#[from] EnvelopeError),

    #[error("invalid multipart data")]
    InvalidMultipart(#[source] multra::Error),

    #[error("invalid minidump")]
    InvalidMinidump,

    #[error("missing minidump")]
    MissingMinidump,

    #[cfg(sentry)]
    #[error("invalid prosperodump")]
    InvalidProsperodump,

    #[cfg(sentry)]
    #[error("missing prosperodump")]
    MissingProsperodump,

    #[error("invalid compression format")]
    InvalidCompression(#[source] std::io::Error),

    #[error("invalid event id")]
    InvalidEventId,

    #[error("failed to queue envelope")]
    QueueFailed(#[source] PushError),

    #[error(
        "envelope exceeded size limits for type '{0}' (https://develop.sentry.dev/sdk/envelopes/#size-limits)"
    )]
    ItemTooLarge(DiscardItemType),

    #[error("request content exceeded size limits")]
    RequestTooLarge,

    #[error(
        "Sentry dropped data due to a quota or internal rate limit being reached. This will not affect your application. See https://docs.sentry.io/product/accounts/quotas/ for more information."
    )]
    RateLimited(PropagatableRateLimits),

    #[error("event submission rejected with_reason: {0:?}")]
    EventRejected(DiscardReason),

    #[error("project not available")]
    ProjectUnavailable,

    #[error("failed to upload file")]
    UploadFailed,

    #[error("unexpected rate limit dimensions")]
    UnexpectedRateLimitDimensions,
}

impl BadStoreRequest {
    pub fn to_outcome(&self) -> Option<Outcome> {
        let discard_reason = match self {
            Self::EmptyBody => DiscardReason::EmptyBody,
            Self::InternalEnvelope => DiscardReason::InternalEnvelope,
            Self::InvalidBody(_) => DiscardReason::InvalidBody,
            Self::InvalidJson(_) => DiscardReason::InvalidJson,
            Self::InvalidMsgpack(_) => DiscardReason::InvalidMsgpack,
            Self::InvalidEnvelope(_) => DiscardReason::InvalidEnvelope,
            Self::InvalidMultipart(_) => DiscardReason::InvalidMultipart,
            Self::InvalidMinidump => DiscardReason::InvalidMinidump,
            Self::MissingMinidump => DiscardReason::MissingMinidump,
            #[cfg(sentry)]
            Self::InvalidProsperodump => DiscardReason::InvalidProsperodump,
            #[cfg(sentry)]
            Self::MissingProsperodump => DiscardReason::MissingProsperodump,
            Self::InvalidCompression(_) => DiscardReason::InvalidCompression,
            Self::InvalidEventId => DiscardReason::InvalidEventId,
            Self::QueueFailed(_) => DiscardReason::QueueFailed,
            Self::ItemTooLarge(item_type) => DiscardReason::ItemTooLarge(*item_type),
            Self::RequestTooLarge => DiscardReason::RequestTooLarge,
            Self::RateLimited(_) => DiscardReason::RateLimited,
            Self::EventRejected(discard_reason) => *discard_reason,
            Self::ProjectUnavailable => DiscardReason::ProjectUnavailable,
            Self::UploadFailed => DiscardReason::UploadFailed,
            Self::UnexpectedRateLimitDimensions => DiscardReason::RateLimited,
        };
        Some(Outcome::Invalid(discard_reason))
    }
}

impl From<Rejected<BadStoreRequest>> for BadStoreRequest {
    fn from(rejected: Rejected<BadStoreRequest>) -> Self {
        rejected.into_inner()
    }
}

impl From<BytesRejection> for BadStoreRequest {
    fn from(value: BytesRejection) -> Self {
        match value {
            BytesRejection::FailedToBufferBody(FailedToBufferBody::LengthLimitError(_)) => {
                BadStoreRequest::RequestTooLarge
            }
            other => BadStoreRequest::InvalidBody(io::Error::other(other)),
        }
    }
}

impl From<multra::Error> for BadStoreRequest {
    fn from(value: multra::Error) -> Self {
        match value {
            multra::Error::StreamSizeExceeded { .. } => BadStoreRequest::RequestTooLarge,
            multra::Error::StreamReadFailed(error)
                if find_error_source(error.as_ref(), is_length_limit_error).is_some() =>
            {
                // This happens when the stream suddenly stops because `RequestBodyLimit` capped
                // a request with `Transfer-Encoding: Chunked`.
                BadStoreRequest::RequestTooLarge
            }
            other => BadStoreRequest::InvalidMultipart(other),
        }
    }
}

impl IntoResponse for BadStoreRequest {
    fn into_response(self) -> axum::response::Response {
        let body = ApiErrorResponse::from_error(&self);

        let response = match &self {
            BadStoreRequest::RateLimited(rate_limits) => {
                let retry_after_header = rate_limits
                    .longest()
                    .map(|limit| limit.retry_after.remaining_seconds())
                    .unwrap_or_default()
                    .to_string();

                let rate_limits_header = utils::format_rate_limits(rate_limits);

                // For rate limits, we return a special status code and indicate the client to hold
                // off until the rate limit period has expired. Currently, we only support the
                // delay-seconds variant of the Rate-Limit header.
                let headers = [
                    (header::RETRY_AFTER.as_str(), retry_after_header),
                    (utils::RATE_LIMITS_HEADER, rate_limits_header),
                ];

                (StatusCode::TOO_MANY_REQUESTS, headers, body).into_response()
            }
            BadStoreRequest::QueueFailed(_) | BadStoreRequest::ProjectUnavailable => {
                // These errors indicate that something's wrong with our service system, most likely
                // mailbox congestion or a faulty shutdown. Indicate an unavailable service to the
                // client. It might retry event submission at a later time.
                (StatusCode::SERVICE_UNAVAILABLE, body).into_response()
            }
            BadStoreRequest::EventRejected(_) => {
                // The event has been discarded, which is generally indicated with a 403 error.
                // Originally, Sentry also used this status code for event filters, but these are
                // now executed asynchronously in `EnvelopeProcessor`.
                (StatusCode::FORBIDDEN, body).into_response()
            }
            BadStoreRequest::ItemTooLarge(_) | BadStoreRequest::RequestTooLarge => {
                (StatusCode::PAYLOAD_TOO_LARGE, body).into_response()
            }
            BadStoreRequest::UploadFailed => {
                (StatusCode::INTERNAL_SERVER_ERROR, body).into_response()
            }
            BadStoreRequest::InvalidMultipart(multra::Error::LockFailure) => {
                (StatusCode::INTERNAL_SERVER_ERROR, body).into_response()
            }
            _ => {
                // In all other cases, we indicate a generic bad request to the client and render
                // the cause. This was likely the client's fault.
                (StatusCode::BAD_REQUEST, body).into_response()
            }
        };

        metric!(counter(RelayCounters::EnvelopeRejected) += 1);
        if response.status() == http::StatusCode::SERVICE_UNAVAILABLE {
            relay_log::warn!(
                error = &self as &dyn std::error::Error,
                "not handling request: service unavailable"
            );
        } else if response.status().is_server_error() {
            relay_log::error!(
                error = &self as &dyn std::error::Error,
                "error handling request"
            );
        } else if response.status().is_client_error() {
            relay_log::debug!(
                error = &self as &dyn std::error::Error,
                "error handling request"
            );
        }

        response
    }
}

#[derive(Debug, Deserialize, PartialEq)]
pub struct MinimalEvent {
    #[serde(default, rename = "event_id")]
    pub id: Option<EventId>,

    #[serde(default, rename = "type")]
    pub ty: EventType,
}

/// Parses a minimal subset of the event payload.
///
/// This function validates that the provided payload is valid and returns an `Err` on parse errors.
pub fn minimal_event_from_json(data: &[u8]) -> Result<MinimalEvent, BadStoreRequest> {
    serde_json::from_slice(data).map_err(BadStoreRequest::InvalidJson)
}

/// Extracts the event id from a JSON payload.
///
/// If the payload contains no event id, `Ok(None)` is returned. This function also validates that
/// the provided is valid and returns an `Err` on parse errors. If the event id itself is malformed,
/// an `Err` is returned.
pub fn event_id_from_json(data: &[u8]) -> Result<Option<EventId>, BadStoreRequest> {
    minimal_event_from_json(data).map(|event| event.id)
}

/// Extracts the event id from a MessagePack payload.
///
/// If the payload contains no event id, `Ok(None)` is returned. This function also validates that
/// the provided is valid and returns an `Err` on parse errors. If the event id itself is malformed,
/// an `Err` is returned.
pub fn event_id_from_msgpack(data: &[u8]) -> Result<Option<EventId>, BadStoreRequest> {
    let mut deserializer = rmp::slice_deserializer(data);
    MinimalEvent::deserialize(&mut deserializer)
        .map(|MinimalEvent { id, .. }| id)
        .map_err(BadStoreRequest::InvalidMsgpack)
}

/// Extracts the event id from `sentry` JSON payload or the `sentry[event_id]` formdata key.
///
/// If the event id itself is malformed, an `Err` is returned. If there is a `sentry` key containing
/// malformed JSON, an error is returned.
pub fn event_id_from_formdata(data: &[u8]) -> Result<Option<EventId>, BadStoreRequest> {
    for entry in FormDataIter::new(data) {
        if entry.key() == "sentry" {
            return event_id_from_json(entry.value().as_bytes());
        } else if entry.key() == "sentry[event_id]" {
            return entry
                .value()
                .parse()
                .map(Some)
                .map_err(|_| BadStoreRequest::InvalidEventId);
        }
    }

    Ok(None)
}

/// Extracts the event id from multiple items.
///
/// Submitting multiple event payloads is undefined behavior. This function will check for an event
/// id in the following precedence:
///
///  1. The `Event` item.
///  2. The `__sentry-event` event attachment.
///  3. The `sentry` JSON payload.
///  4. The `sentry[event_id]` formdata key.
///
/// # Limitations
///
/// Extracting the event id from chunked formdata fields on the Minidump endpoint (`sentry__1`,
/// `sentry__2`, ...) is not supported. In this case, `None` is returned.
pub fn event_id_from_items(items: &Items) -> Result<Option<EventId>, BadStoreRequest> {
    if let Some(item) = items.iter().find(|item| item.ty() == &ItemType::Event)
        && let Some(event_id) = event_id_from_json(&item.data().payload())?
    {
        return Ok(Some(event_id));
    }

    if let Some(item) = items.iter().find(|item| {
        matches!(item, Item::Attachment(attachment)
            if attachment.attachment_type() == AttachmentType::EventPayload)
    }) && let Some(event_id) = event_id_from_msgpack(&item.data().payload())?
    {
        return Ok(Some(event_id));
    }

    if let Some(item) = items.iter().find(|item| item.ty() == &ItemType::FormData) {
        // Swallow all other errors here since it is quite common to receive invalid secondary
        // payloads. `EnvelopeProcessor` also retains events in such cases.
        if let Ok(Some(event_id)) = event_id_from_formdata(&item.data().payload()) {
            return Ok(Some(event_id));
        }
    }

    Ok(None)
}

/// Queues an envelope for processing.
///
/// Depending on the items in the envelope, there are multiple outcomes:
///
/// - Events and event related items, such as attachments, are always queued together. See the
///   [crate-level documentation](crate) for a full description of how envelopes are
///   queued and processed.
/// - Sessions and Session batches are always queued separately. If they occur in the same envelope
///   as an event, they are split off. Their path is the same as other Envelopes.
/// - Metrics are directly sent to the [`crate::services::processor::EnvelopeProcessor`], bypassing the manager's queue and
///   going straight into metrics aggregation. See [`ProcessMetrics`] for a full description.
///
/// Queueing can fail if the queue exceeds `envelope_buffer_size`. In this case, `Err` is
/// returned and the envelope is not queued.
fn queue_envelope(
    state: &ServiceState,
    mut envelope: Managed<Box<Envelope>>,
) -> Result<(), Rejected<BadStoreRequest>> {
    if state.config().relay_mode() != RelayMode::Proxy {
        // Remove metrics from the envelope and queue them directly on the project's `Aggregator`.
        // In proxy mode, we cannot aggregate metrics because we may not have a project ID.
        let metrics;
        (envelope, metrics) = envelope.split_once(|mut envelope, _| {
            let metrics = envelope
                .drain_items::<MetricBucketsItem>()
                .collect::<Vec<_>>();
            (envelope, metrics)
        });

        metrics.accept(|metrics| {
            if metrics.is_empty() {
                return;
            }

            state.processor().send(ProcessMetrics {
                data: MetricData::Raw(metrics),
                received_at: envelope.received_at(),
                sent_at: envelope.sent_at(),
                project_key: envelope.meta().public_key(),
                source: BucketSource::from_meta(envelope.meta()),
            });
        })
    }

    let pkp = ProjectKeyPair::from_envelope(&envelope);
    state
        .envelope_buffer(pkp)
        .try_push(envelope)
        .map_err(|e| e.map(BadStoreRequest::QueueFailed))
}

/// Convert `envelope` to a managed envelope and call [`handle_managed_envelope`].
///
/// See [`handle_managed_envelope`] for full details.
pub async fn handle_envelope(
    state: &ServiceState,
    envelope: Box<Envelope>,
) -> Result<HandledEnvelope, Rejected<BadStoreRequest>> {
    let envelope = Managed::from_envelope(envelope, state.outcome_aggregator().clone());
    handle_managed_envelope(state, envelope).await
}

/// Handles an envelope store request.
///
/// Sentry envelopes may come either directly from an HTTP request (the envelope endpoint calls this
/// method directly) or are generated inside Relay from requests to other endpoints (e.g. the
/// security endpoint).
///
/// This returns `Some(EventId)` if the envelope contains an event, either explicitly as payload or
/// implicitly through an item that will create an event during ingestion.
pub async fn handle_managed_envelope(
    state: &ServiceState,
    mut envelope: Managed<Box<Envelope>>,
) -> Result<HandledEnvelope, Rejected<BadStoreRequest>> {
    emit_envelope_metrics(&envelope);

    if state.memory_checker().check_memory().is_exceeded() {
        return Err(envelope.reject_err((
            Outcome::Invalid(DiscardReason::Internal),
            BadStoreRequest::QueueFailed(PushError::OutOfMemory),
        )));
    };

    let config = state.config();

    // If configured, remove unknown items at the very beginning. If the envelope is
    // empty, we fail the request with a special control flow error to skip checks and
    // queueing, that still results in a `200 OK` response.
    utils::remove_unknown_items(&config, &mut envelope);

    let event_id = envelope.event_id();
    if envelope.is_empty() {
        return Ok(HandledEnvelope {
            event_id,
            rate_limits: Default::default(),
            request_dimensions: None,
        });
    }

    let project_key = envelope.meta().public_key();

    let rate_limits = state
        .project_cache_handle()
        .get(project_key)
        .check_envelope(&mut envelope)
        .map_err(|err| err.map(BadStoreRequest::EventRejected))?;

    if envelope.is_empty() {
        return Ok(HandledEnvelope {
            event_id,
            rate_limits,
            request_dimensions: None,
        });
    }

    if let Err(offender) = utils::check_envelope_size_limits(&config, &envelope) {
        return Err(envelope.reject_err((
            Outcome::Invalid(DiscardReason::ItemTooLarge(offender)),
            BadStoreRequest::ItemTooLarge(offender),
        )));
    }

    queue_envelope(state, envelope)?;

    Ok(HandledEnvelope {
        event_id,
        // Even if some envelope items have been queued, there might be active rate limits on
        // other items. Communicate these rate limits to the downstream (Relay or SDK).
        rate_limits,
        request_dimensions: None,
    })
}

/// A successfully handled envelope, returned by [`handle_envelope`].
#[derive(Debug)]
#[must_use = "rate limits of a handled envelope must be used"]
pub struct HandledEnvelope {
    /// The event id of the envelope.
    pub event_id: Option<EventId>,
    /// All active, but not necessarily enforced, rate limits.
    ///
    /// These rate limits should always be communicated to the client on envelope endpoints.
    ///
    /// See also: [`BadStoreRequest::RateLimited`].
    pub rate_limits: RateLimits,
    /// Properties of the incoming request that are relevant for rate limiting.
    ///
    /// This is used to report dimensioned rate limits back to the client only if they are relevant
    /// for the current request.
    pub request_dimensions: Option<DimensionMap>,
}

impl HandledEnvelope {
    /// Check if any rate limits were enforced (i.e. led to one or more items being dropped) and
    /// return an error if so.
    pub fn check_rate_limits(self) -> Result<Option<EventId>, BadStoreRequest> {
        let dimensions = self.request_dimensions.unwrap_or_default();
        let propagatable = self.rate_limits.propagatable(&dimensions);
        if propagatable.is_limited() {
            return Err(BadStoreRequest::RateLimited(propagatable));
        }
        Ok(self.event_id)
    }

    /// Silence rate limits, even if they caused items to be dropped from the envelope.
    ///
    /// Endpoints which choose to not propagate rate limits should use this method to explicitly
    /// state the fact that they do so.
    pub fn ignore_rate_limits(self) -> Option<EventId> {
        self.event_id
    }
}

fn emit_envelope_metrics(envelope: &Envelope) {
    let client_name = utils::client_name_tag(envelope.meta().client_name());
    for item in envelope.items() {
        let item_type = item.ty().name();
        let is_container = if item.data().is_container() {
            "true"
        } else {
            "false"
        };

        metric!(
            distribution(RelayDistributions::EnvelopeItemSize) = item.data().payload().len() as u64,
            item_type = item_type,
            is_container = is_container,
        );
        metric!(
            counter(RelayCounters::EnvelopeItems) += item.item_count().unwrap_or(1) as u64,
            item_type = item_type,
            is_container = is_container,
            sdk = client_name,
        );
        metric!(
            counter(RelayCounters::EnvelopeItemBytes) += item.data().payload().len() as u64,
            item_type = item_type,
            is_container = is_container,
            sdk = client_name,
        );
    }
}

/// Uploads the content of `field` to the upload service and returns an [Item] with an
/// [AttachmentPlaceholder] as payload.
pub async fn upload_stream<S, E>(
    stream: S,
    content_type: Option<String>,
    mut item: Managed<AttachmentItem>,
    config: &ConfigSnapshot,
    project: ProjectContext,
    upload: &Addr<Upload>,
    referrer: &'static str,
) -> Result<Managed<AttachmentItem>, Rejected<BadStoreRequest>>
where
    S: futures::Stream<Item = Result<Bytes, E>> + Send + 'static,
    E: Into<Box<dyn std::error::Error + Send + Sync>> + 'static,
{
    let res = upload_stream_inner(
        stream,
        content_type,
        &mut item,
        config,
        project,
        upload,
        referrer,
    )
    .await;
    match res {
        Ok(()) => Ok(item),
        Err(e) => Err(item.reject_err(e)),
    }
}

async fn upload_stream_inner<S, E>(
    stream: S,
    content_type: Option<String>,
    item: &mut Managed<AttachmentItem>,
    config: &ConfigSnapshot,
    project: ProjectContext,
    upload: &Addr<Upload>,
    referrer: &'static str,
) -> Result<(), BadStoreRequest>
where
    S: futures::Stream<Item = Result<Bytes, E>> + Send + 'static,
    E: Into<Box<dyn std::error::Error + Send + Sync>> + 'static,
{
    let stream: BoxStream<'static, io::Result<Bytes>> = Box::pin(stream.map_err(io::Error::other));
    let stream = BoundedStream::new(stream, 1, config.max_upload_size());
    let byte_counter = stream.byte_counter();

    let CreateResult {
        location,
        granularity: _,
    } = upload
        .send(Create {
            project: project.clone(),
            length: None,
            attachment_type: Some(item.attachment_type()),
        })
        .await
        .map_err(|_| BadStoreRequest::UploadFailed)?
        .map_err(|_| BadStoreRequest::UploadFailed)?;

    let scoping = project.scoping;

    let result = upload
        .send(Stream {
            received: Utc::now(),
            project,
            location,
            stream: Box::pin(stream),
            source: StreamSource::Multipart(referrer),
            compression: None,
            mode: UploadMode::Oneshot { length: None },
        })
        .await
        .map_err(|_| BadStoreRequest::UploadFailed)?;

    let StreamResult::Complete { location, offset } = result
        .inspect_err(|e| {
            relay_log::warn!(
                error = e as &dyn std::error::Error,
                referrer = referrer,
                organization_id = scoping.organization_id.value(),
                project_id = scoping.project_id.value(),
                bytes_uploaded = byte_counter.get(),
                "multipart item upload failed",
            );
        })
        .map_err(|_| {
            if byte_counter.get() > config.max_upload_size() {
                BadStoreRequest::ItemTooLarge(DiscardItemType::Attachment(
                    item.attachment_type().into(),
                ))
            } else {
                BadStoreRequest::UploadFailed
            }
        })?
    else {
        return Err(BadStoreRequest::UploadFailed);
    };

    debug_assert_eq!(offset, byte_counter.get());

    let location = location
        .try_to_uri()
        .map_err(|_| BadStoreRequest::UploadFailed)?;

    let placeholder = serde_json::to_vec(&AttachmentPlaceholder {
        location: &location,
        content_type,
    })
    .map_err(|_| BadStoreRequest::UploadFailed)?;

    item.modify(|inner, records| {
        inner
            .data_mut()
            .set_payload(ContentType::AttachmentRef, placeholder);
        inner.set_attachment_length(byte_counter.get());
        records.lenient(DataCategory::Attachment); // item was empty before
    });
    Ok(())
}

#[derive(Debug)]
pub struct TextResponse(pub Option<EventId>);

impl IntoResponse for TextResponse {
    fn into_response(self) -> axum::response::Response {
        // Event id is set statically in the ingest path.
        let EventId(id) = self.0.unwrap_or_default();
        debug_assert!(!id.is_nil());

        // the minidump client expects the response to contain an event id as a hyphenated UUID
        // i.e. xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
        let text = id.as_hyphenated().to_string();
        text.into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_minimal_empty_event() {
        let json = r#"{}"#;
        let minimal = minimal_event_from_json(json.as_ref()).unwrap();
        assert_eq!(
            minimal,
            MinimalEvent {
                id: None,
                ty: EventType::Default,
            }
        );
    }

    #[test]
    fn test_minimal_event_id() {
        let json = r#"{"event_id": "037af9ac1b49494bacd7ec5114f801d9"}"#;
        let minimal = minimal_event_from_json(json.as_ref()).unwrap();
        assert_eq!(
            minimal,
            MinimalEvent {
                id: Some("037af9ac1b49494bacd7ec5114f801d9".parse().unwrap()),
                ty: EventType::Default,
            }
        );
    }

    #[test]
    fn test_minimal_event_type() {
        let json = r#"{"type": "csp"}"#;
        let minimal = minimal_event_from_json(json.as_ref()).unwrap();
        assert_eq!(
            minimal,
            MinimalEvent {
                id: None,
                ty: EventType::Csp,
            }
        );
    }

    #[test]
    fn test_minimal_event_invalid_type() {
        let json = r#"{"type": "invalid"}"#;
        let minimal = minimal_event_from_json(json.as_ref()).unwrap();
        assert_eq!(
            minimal,
            MinimalEvent {
                id: None,
                ty: EventType::Default,
            }
        );
    }
}
