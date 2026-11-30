//! Implements the PlayStation crash uploading endpoint.
//!
//! Crashes are received as multipart uploads in this [format](https://game.develop.playstation.net/resources/documents/SDK/12.000/Core_Dump_System-Overview/ps5-core-dump-file-set-sending-format.html).
use axum::extract::{DefaultBodyLimit, Request};
use axum::response::IntoResponse;
use axum::routing::{MethodRouter, post};
use multra::{Field, Multipart};
use relay_config::ConfigSnapshot;
use relay_dynamic_config::Feature;
use relay_quotas::DataCategory;
use relay_system::Addr;
use serde::Serialize;
use tower_http::limit::RequestBodyLimitLayer;

use crate::endpoints::common::{self, BadStoreRequest, TextResponse};
use crate::envelope::{AttachmentItem, AttachmentType, ContentType, Envelope};
use crate::extractors::{RawContentType, RequestMeta};
use crate::managed::{Managed, ManagedResult};
use crate::middlewares;
use crate::service::ServiceState;
use crate::services::outcome::DiscardReason;
use crate::services::projects::project::ProjectState;
use crate::services::upload::{ProjectContext, Upload};
use crate::utils::{self, AttachmentStrategy, MultipartItems, SizeSplit};

/// The extension of a prosperodump in the multipart form-data upload.
const PROSPERODUMP_EXTENSION: &str = ".prosperodmp";

/// Prosperodump attachments should have these magic bytes.
const PROSPERODUMP_MAGIC_HEADER: &[u8] = b"\x7FELF";

/// Magic bytes for lz4 compressed prosperodump containers.
const LZ4_MAGIC_HEADER: &[u8] = b"\x04\x22\x4d\x18";

/// Content type of the data request payload.
const DATA_REQUEST_CONTENT_TYPE: &str = "application/vnd.sce.crs.datareq-request+json";

/// Files that are currently supported for uploading.
const UPLOAD_PARTS: &[&str] = &["corefile", "screenshot"];

/// Implementation of the `getRequestCoreDumpData` [response](https://game.develop.playstation.net/resources/documents/SDK/11.000/Core_Dump_Data_Request_API-Reference/0002.html).
///
/// The optional `partParameters` section is omitted as we make no use of it. This is because any
/// parameter specified there only applies to on demand generated videos. So it can't be used to
/// truncate videos that are already present on the device.
#[derive(Serialize)]
struct DataRequestResponse {
    parts: Parts,
}

/// Partial implementation of the `parts` section in the `getRequestCoreDumpData` response.
///
/// The optional `additional` and `no_upload` sections are currently omitted as they are not used.
#[derive(Serialize)]
struct Parts {
    /// List of files that can be uploaded.
    ///
    /// Note: It is not guaranteed that all of these will be uploaded every time. Rather, they are
    /// only uploaded if already present on the device. To force the device to generate a specific
    /// file it needs to be added to the `additional` section.
    upload: &'static [&'static str],
}

struct UploadContext<'a> {
    upload: &'a Addr<Upload>,
    project: ProjectContext,
    inline_limit: usize,
}

/// Created an [UploadContext].
///
/// Requires both the `endpoint_fetch_config_enabled` option and `PlaystationUploads`
/// feature to be enabled as well as attachments not being ratelimited.
async fn upload_context<'a>(
    state: &'a ServiceState,
    meta: &RequestMeta,
) -> Result<Option<UploadContext<'a>>, BadStoreRequest> {
    let global_config = state.global_config_handle().current().unwrap_or_default();

    if !global_config.options.endpoint_fetch_config_enabled {
        return Ok(None);
    }

    let project = state
        .project_cache_handle()
        .ready(meta.public_key(), state.config().query_timeout())
        .await
        .ok_or(BadStoreRequest::ProjectUnavailable)?;

    let project_config = match project.state() {
        ProjectState::Enabled(info) => info.clone(),
        // Note: The playstation endpoint is not available in customer hosted relays.
        ProjectState::Dummy | ProjectState::Disabled | ProjectState::Pending => {
            return Err(BadStoreRequest::EventRejected(DiscardReason::ProjectId));
        }
    };

    let scoping = project_config
        .scoping(meta.public_key())
        .ok_or(BadStoreRequest::EventRejected(DiscardReason::ProjectId))?;

    let attachment_rate_limits = project.rate_limits().current_limits().check_with_quotas(
        project_config.get_quotas(),
        &scoping.item(DataCategory::Attachment),
    );

    match project_config.has_feature(Feature::PlaystationUploads)
        && !attachment_rate_limits.is_limited()
    {
        true => Ok(Some(UploadContext {
            upload: state.upload(),
            project: ProjectContext {
                scoping,
                upstream: project_config.upstream.clone(),
                retention: project_config.event_retention(),
                resumable: false,
            },
            inline_limit: global_config.options.attachment_inline_limit,
        })),
        false => Ok(None),
    }
}

struct PlaystationAttachmentStrategy<'a> {
    upload_context: Option<UploadContext<'a>>,
}

impl<'a> AttachmentStrategy for PlaystationAttachmentStrategy<'a> {
    fn infer_type(&self, field: &Field) -> AttachmentType {
        if field
            .file_name()
            .is_some_and(|f| f.ends_with(PROSPERODUMP_EXTENSION))
        {
            AttachmentType::Prosperodump
        } else {
            AttachmentType::Attachment
        }
    }

    async fn add_to_item(
        &self,
        field: Field<'static>,
        item: Managed<AttachmentItem>,
        config: &ConfigSnapshot,
    ) -> Result<Option<Managed<AttachmentItem>>, BadStoreRequest> {
        match &self.upload_context {
            Some(upload_context) if self.infer_type(&field) != AttachmentType::Prosperodump => {
                let content_type = field.content_type().map(ToString::to_string);

                // The upload may keep the stream alive after it returns (e.g. in the HTTP client).
                // Ensure the field is dropped before returning, otherwise reading the next field
                // fails with a lock failure.
                let (field, _guard) = utils::stream::detachable(field);
                match utils::stream::split_by_size(field, upload_context.inline_limit).await? {
                    SizeSplit::Small(bytes) => Ok(Some(utils::read_bytes_into_item(
                        bytes,
                        item,
                        content_type.map(|ct| ct.parse().unwrap_or(ContentType::OctetStream)),
                    ))),
                    SizeSplit::Large(stream) => Ok(common::upload_stream(
                        stream,
                        content_type,
                        item,
                        config,
                        upload_context.project.clone(),
                        upload_context.upload,
                        "playstation",
                    )
                    .await
                    .ok()),
                }
            }
            _ => match utils::read_field_into_item(field, item, config).await {
                // Don't bubble up errors caused by large attachments, skip over them and continue
                // with the next item.
                Err(multra::Error::FieldSizeExceeded { .. }) => Ok(None),
                r => Ok(Some(r?)),
            },
        }
    }
}

fn create_data_request_response() -> DataRequestResponse {
    DataRequestResponse {
        parts: Parts {
            upload: UPLOAD_PARTS,
        },
    }
}

fn validate_prosperodump(data: &[u8]) -> Result<(), BadStoreRequest> {
    if !data.starts_with(LZ4_MAGIC_HEADER) && !data.starts_with(PROSPERODUMP_MAGIC_HEADER) {
        relay_log::trace!("invalid prosperodump file");
        return Err(BadStoreRequest::InvalidProsperodump);
    }

    Ok(())
}

async fn multipart_to_items(
    multipart: Multipart<'static>,
    meta: &RequestMeta,
    state: &ServiceState,
    upload_context: Option<UploadContext<'_>>,
) -> Result<Managed<MultipartItems>, BadStoreRequest> {
    let mut items = utils::multipart_items(
        multipart,
        &state.config(),
        PlaystationAttachmentStrategy { upload_context },
        meta,
        state.outcome_aggregator(),
    )
    .await?;

    items.try_modify(|inner, _| -> Result<(), BadStoreRequest> {
        let prosperodump = inner
            .attachments
            .iter_mut()
            .find(|item| item.attachment_type() == AttachmentType::Prosperodump)
            .ok_or(BadStoreRequest::MissingProsperodump)?;
        validate_prosperodump(&prosperodump.data().payload())?;
        prosperodump
            .data_mut()
            .set_content_type(ContentType::OctetStream);
        Ok(())
    })?;
    Ok(items)
}

async fn handle(
    state: ServiceState,
    meta: RequestMeta,
    content_type: RawContentType,
    request: Request,
) -> axum::response::Result<impl IntoResponse> {
    // Handle either a data request (send as json) or a crash dump (send as a multi-part)
    if content_type.as_ref().contains(DATA_REQUEST_CONTENT_TYPE) {
        return Ok(axum::Json(create_data_request_response()).into_response());
    }

    // If something goes wrong before the envelope is created, this managed error ensures an
    // outcome is emitted.
    let err = (DataCategory::Error, 1);
    let managed_err = Managed::with_meta_from_request_meta(&meta, state.outcome_aggregator(), err);

    let upload_context = upload_context(&state, &meta).await.reject(&managed_err)?;
    let multipart = utils::multipart_from_request(request).reject(&managed_err)?;
    let items = multipart_to_items(multipart, &meta, &state, upload_context)
        .await
        .reject(&managed_err)?;
    let envelope = Managed::zip(managed_err, items).try_map(|(_, items), _| {
        let items = items.into_items();
        let event_id = common::event_id_from_items(&items)?.unwrap_or_default();
        let envelope = Envelope::from_request(Some(event_id), meta)
            .with_items(items)
            .with_required_feature(Feature::PlaystationIngestion);
        Ok::<_, BadStoreRequest>(Box::new(envelope))
    })?;

    let id = envelope.event_id();

    // Never respond with a 429 since clients often retry these
    common::handle_managed_envelope(&state, envelope)
        .await?
        .ignore_rate_limits();

    // Return here needs to be a 200 with arbitrary text to make the sender happy.
    Ok(TextResponse(id).into_response())
}

pub fn route(config: &ConfigSnapshot) -> MethodRouter<ServiceState> {
    post(handle)
        .route_layer(RequestBodyLimitLayer::new(
            config.max_upload_size() + config.max_attachments_size(),
        ))
        .route_layer(DefaultBodyLimit::disable())
        .route_layer(axum::middleware::from_fn(middlewares::content_length))
}
