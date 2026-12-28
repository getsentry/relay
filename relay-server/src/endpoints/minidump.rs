use axum::extract::{DefaultBodyLimit, Request};
use axum::response::IntoResponse;
use axum::routing::{MethodRouter, post};
use bytes::Bytes;
use futures::{self, Stream, StreamExt, TryStreamExt};
use multra::{Field, Multipart};
use relay_config::ConfigSnapshot;
use relay_dynamic_config::Feature;
use relay_event_schema::protocol::EventId;
use relay_quotas::{DataCategory, RateLimits};
use relay_system::Addr;
use smallvec::smallvec;
use std::convert::Infallible;
use std::error::Error;
use tokio::io::BufReader;
use tokio_util::io::{ReaderStream, StreamReader};
use tower_http::limit::RequestBodyLimitLayer;

use crate::constants;
use crate::endpoints::common::{self, BadStoreRequest, TextResponse, upload_stream};
use crate::envelope::{AttachmentItem, AttachmentType, ContentType, Envelope};
use crate::extractors::{RawContentType, RequestMeta};
use crate::managed::{Managed, ManagedResult};
use crate::middlewares;
use crate::service::ServiceState;
use crate::services::outcome::{DiscardAttachmentType, DiscardItemType, DiscardReason, Outcome};
use crate::services::projects::project::ProjectState;
use crate::services::upload::{ByteStream, ProjectContext, Upload};
use crate::utils::{
    self, AttachmentStrategy, MultipartItems, SizeSplit, find_error_source, is_length_limit_error,
    peek_n, read_bytes_into_item, read_field_into_item,
};

/// The field name of a minidump in the multipart form-data upload.
///
/// Sentry requires
const MINIDUMP_FIELD_NAME: &str = "upload_file_minidump";

/// File name for a standalone minidump upload.
///
/// In contrast to the field name, this is used when a standalone minidump is uploaded not in a
/// multipart request. The file name is later used to display the event attachment.
const MINIDUMP_FILE_NAME: &str = "Minidump";

/// Minidump attachments should have these magic bytes, little- and big-endian.
const MINIDUMP_MAGIC_HEADER_LE: &[u8] = b"MDMP";
const MINIDUMP_MAGIC_HEADER_BE: &[u8] = b"PMDM";
const MINIDUMP_MAGIC_HEADER_LENGTH: usize = MINIDUMP_MAGIC_HEADER_LE.len();

/// Magic bytes for gzip compressed minidump containers.
const GZIP_MAGIC_HEADER: &[u8] = b"\x1F\x8B";
/// Magic bytes for xz compressed minidump containers.
const XZ_MAGIC_HEADER: &[u8] = b"\xFD\x37\x7A\x58\x5A\x00";
/// Magic bytes for bzip2 compressed minidump containers.
const BZIP2_MAGIC_HEADER: &[u8] = b"\x42\x5A\x68";
/// Magic bytes for zstd compressed minidump containers.
const ZSTD_MAGIC_HEADER: &[u8] = b"\x28\xB5\x2F\xFD";

/// Longest magic header we recognize (XZ is 6 bytes).
const MAGIC_PEEK: usize = 6;

/// Content types by which standalone uploads can be recognized.
const MINIDUMP_RAW_CONTENT_TYPES: &[&str] = &["application/octet-stream", "application/x-dmp"];

macro_rules! wrap_decode {
    ($stream:expr, $decoder:ident) => {{ ReaderStream::new($decoder::new(BufReader::new(StreamReader::new($stream)))).boxed() }};
}

/// Peek the first bytes of `stream` and returns a decoding wrapper if necessary.
///
/// Returns raw minidump bytes if the stream is uncompressed, otherwise decompresses
/// one of the minidump container formats we support for inline uploads.
async fn decode_stream<S, E>(stream: S) -> std::io::Result<ByteStream>
where
    S: Stream<Item = Result<Bytes, E>> + Send + 'static,
    E: Into<Box<dyn Error + Send + Sync>> + Send + 'static,
{
    use async_compression::tokio::bufread::{BzDecoder, GzipDecoder, XzDecoder, ZstdDecoder};

    let stream = stream.map_err(std::io::Error::other);
    let (head, stream) = utils::stream::peek_n(stream, MAGIC_PEEK).await?;
    let decoded = match Compression::from(&head) {
        Compression::None => stream.boxed(),
        Compression::Zstd => wrap_decode!(stream, ZstdDecoder),
        Compression::Gzip => wrap_decode!(stream, GzipDecoder),
        Compression::Xz => wrap_decode!(stream, XzDecoder),
        Compression::Bzip2 => wrap_decode!(stream, BzDecoder),
    };
    Ok(decoded)
}

async fn decode_and_validate_stream<S, E>(stream: S) -> Result<ByteStream, BadStoreRequest>
where
    S: Stream<Item = Result<Bytes, E>> + Send + 'static,
    E: Into<Box<dyn Error + Send + Sync>> + Send + 'static,
{
    let stream = decode_stream(stream)
        .await
        .map_err(|_| BadStoreRequest::InvalidMinidump)?;

    let (head, stream) = peek_n(stream, MINIDUMP_MAGIC_HEADER_LENGTH)
        .await
        .map_err(|_| BadStoreRequest::InvalidMinidump)?;

    validate_minidump(&head)?;
    Ok(stream.boxed())
}

fn validate_minidump(data: &[u8]) -> Result<(), BadStoreRequest> {
    if !data.starts_with(MINIDUMP_MAGIC_HEADER_LE) && !data.starts_with(MINIDUMP_MAGIC_HEADER_BE) {
        relay_log::trace!("invalid minidump file");
        return Err(BadStoreRequest::InvalidMinidump);
    }

    Ok(())
}

/// Types of compression we support for minidump payloads.
enum Compression {
    None,
    Gzip,
    Xz,
    Bzip2,
    Zstd,
}

impl Compression {
    fn from(header: &[u8]) -> Self {
        if header.starts_with(GZIP_MAGIC_HEADER) {
            Self::Gzip
        } else if header.starts_with(XZ_MAGIC_HEADER) {
            Self::Xz
        } else if header.starts_with(BZIP2_MAGIC_HEADER) {
            Self::Bzip2
        } else if header.starts_with(ZSTD_MAGIC_HEADER) {
            Self::Zstd
        } else {
            Self::None
        }
    }
}

/// Tries to decode a minidump using any of the supported compression formats
/// or returns the provided minidump payload untouched if no format where detected.
///
/// Returns an `Overflow` error if the decompressed size exceeds `max_size`.
async fn decode_minidump(minidump_data: Bytes, max_size: usize) -> Result<Bytes, BadStoreRequest> {
    if matches!(Compression::from(&minidump_data), Compression::None) {
        return Ok(minidump_data);
    }
    let stream = futures::stream::once(async move { Ok::<_, Infallible>(minidump_data) });
    let decoded = decode_stream(stream)
        .await
        .map_err(BadStoreRequest::InvalidCompression)?;

    match utils::stream::split_by_size(decoded, max_size.saturating_add(1)).await {
        Ok(SizeSplit::Small(decoded)) => Ok(decoded),
        Ok(SizeSplit::Large(_)) => {
            let item_type = DiscardItemType::Attachment(DiscardAttachmentType::Minidump);
            Err(BadStoreRequest::ItemTooLarge(item_type))
        }
        Err(err) => {
            // we detected a compression container but failed to decode it
            relay_log::trace!("invalid compression container");
            Err(BadStoreRequest::InvalidCompression(err))
        }
    }
}

/// Removes any compression container file extensions from the minidump
/// filename so it can be updated in the item. Otherwise, attachments that
/// have been decoded would still show the extension in the UI, which is misleading.
fn remove_container_extension(filename: &str) -> &str {
    [".gz", ".xz", ".bz2", ".zst"]
        .into_iter()
        .find_map(|suffix| filename.strip_suffix(suffix))
        .unwrap_or(filename)
}

/// Extract a minidump from a nested multipart form.
///
/// This field is not a minidump (i.e. it doesn't start with the minidump magic header). It could be
/// a multipart field containing a minidump; this happens in old versions of the Linux Electron SDK.
///
/// Unfortunately, the embedded multipart field is not recognized by the multipart parser as a
/// multipart field containing a multipart body. For this case we will look if the field starts with
/// a '--' and manually extract the boundary (which is what follows '--' up to the end of line) and
/// manually construct a multipart with the detected boundary. If we can extract a multipart with an
/// embedded minidump, then use that field.
async fn extract_embedded_minidump(payload: Bytes) -> Result<Option<Bytes>, BadStoreRequest> {
    let boundary = match utils::get_multipart_boundary(&payload) {
        Some(boundary) => boundary,
        None => return Ok(None),
    };

    let stream = futures::stream::once(async { Ok::<_, Infallible>(payload.clone()) });
    let mut multipart = Multipart::new(stream, boundary);

    while let Some(field) = multipart.next_field().await? {
        if field.name() == Some(MINIDUMP_FIELD_NAME) {
            return Ok(Some(field.bytes().await?));
        }
    }

    Ok(None)
}

#[derive(Clone, Debug)]
enum UploadDecision {
    /// Put the item into the envelope as-is (default behavior).
    Inline,
    /// Upload the item to objectstore and put a placeholder into the envelope.
    ///
    /// The behavior for supersized items.
    Upload,
    /// Drop the item rather than uploading it or putting it in an envelope.
    ///
    /// Since we already check the quota in the endpoint an item can be dropped even before being
    /// uploaded or put into an envelope.
    Drop(RateLimits),
}

struct UploadContext<'a> {
    upload: &'a Addr<Upload>,
    project: ProjectContext,
    upload_attachments: UploadDecision,
    upload_minidumps: UploadDecision,
    inline_limit: usize,
    gpu_crash_split: bool,
}

impl UploadContext<'_> {
    fn upload_decision(&self, attachment_type: AttachmentType) -> &UploadDecision {
        match attachment_type {
            AttachmentType::Attachment => &self.upload_attachments,
            // GPU dumps are smaller than minidumps. We still stream them under the same
            // decision instead of inlining them into the envelope.
            AttachmentType::Minidump
            | AttachmentType::NvGpuDump
            | AttachmentType::NvCudaDump
            | AttachmentType::NvShaderDebug
            | AttachmentType::CompiledShader => &self.upload_minidumps,
            AttachmentType::AppleCrashReport
            | AttachmentType::EventPayload
            | AttachmentType::Breadcrumbs
            | AttachmentType::Prosperodump
            | AttachmentType::ItemBundle
            | AttachmentType::UnrealContext
            | AttachmentType::UnrealLogs
            | AttachmentType::ViewHierarchy
            | AttachmentType::Flamegraph => &UploadDecision::Inline,
        }
    }
}

struct MinidumpAttachmentStrategy<'a> {
    /// Information necessary to upload to the objectstore.
    ///
    /// This is optional since uploading to the objectstore might not be enabled for a project.
    upload_context: Option<UploadContext<'a>>,
}

impl<'a> AttachmentStrategy for MinidumpAttachmentStrategy<'a> {
    async fn add_to_item(
        &self,
        field: Field<'static>,
        item: Managed<AttachmentItem>,
        config: &ConfigSnapshot,
    ) -> Result<Option<Managed<AttachmentItem>>, BadStoreRequest> {
        let read_inline = async |field: Field<'static>, item: Managed<AttachmentItem>| {
            let is_minidump = matches!(item.attachment_type(), AttachmentType::Minidump);
            match read_field_into_item(field, item, config).await {
                // Don't bubble up errors caused by large items unless it is the minidump itself.
                Err(multra::Error::FieldSizeExceeded { .. }) if !is_minidump => Ok(None),
                r => Ok(Some(r?)),
            }
        };

        // If we have no upload context just fall back to the old behavior.
        let Some(ref upload_context) = self.upload_context else {
            return read_inline(field, item).await;
        };

        match upload_context.upload_decision(item.attachment_type()) {
            UploadDecision::Inline => read_inline(field, item).await,
            UploadDecision::Upload => {
                let content_type = field.content_type().map(|ct| ct.as_ref().to_owned());
                let is_minidump = matches!(item.attachment_type(), AttachmentType::Minidump);

                match utils::stream::split_by_size(field, upload_context.inline_limit).await? {
                    SizeSplit::Small(bytes) => Ok(Some(read_bytes_into_item(
                        bytes,
                        item,
                        content_type.map(|ct| ct.parse().unwrap_or(ContentType::OctetStream)),
                    ))),
                    SizeSplit::Large(stream) => {
                        match upload_stream_checked(
                            stream,
                            content_type,
                            item,
                            config,
                            upload_context.project.clone(),
                            upload_context.upload,
                            "minidump",
                        )
                        .await
                        {
                            Ok(item) => Ok(Some(item)),
                            // A failed minidump upload should cause the entire request to be rejected.
                            Err(e) if is_minidump => Err(e),
                            // A failed attachment upload should not cause the entire request to be rejected.
                            Err(_) => Ok(None),
                        }
                    }
                }
            }
            UploadDecision::Drop(limits) => {
                // This is best effort, the item here does not yet have its content set hence size
                // is not correct.
                let _ = item.reject_err(Outcome::RateLimited(
                    limits.longest().and_then(|l| l.reason_code.clone()),
                ));
                Ok(None)
            }
        }
    }

    fn infer_type(&self, field: &Field) -> AttachmentType {
        match field.file_name() {
            Some(name) if name.ends_with(constants::ATTACHMENT_NV_GPUDUMP_SUFFIX) => {
                return AttachmentType::NvGpuDump;
            }
            Some(name)
                if name.ends_with(constants::ATTACHMENT_NV_CUDA_DUMP_SUFFIX)
                    || name.ends_with(constants::ATTACHMENT_NV_CUDA_DUMP_GZ_SUFFIX) =>
            {
                return AttachmentType::NvCudaDump;
            }
            Some(name) if name.ends_with(constants::ATTACHMENT_NV_DBG_SUFFIX) => {
                return AttachmentType::NvShaderDebug;
            }
            Some(name) if name.ends_with(constants::ATTACHMENT_CSO_SUFFIX) => {
                return AttachmentType::CompiledShader;
            }
            _ => {}
        }

        match field.name().unwrap_or("") {
            MINIDUMP_FIELD_NAME => AttachmentType::Minidump,
            constants::ITEM_NAME_BREADCRUMBS1 => AttachmentType::Breadcrumbs,
            constants::ITEM_NAME_BREADCRUMBS2 => AttachmentType::Breadcrumbs,
            constants::ITEM_NAME_EVENT => AttachmentType::EventPayload,
            constants::ATTACHMENT_VIEW_HIERARCHY_FIELD_NAME => AttachmentType::ViewHierarchy,
            _ => AttachmentType::Attachment,
        }
    }
}

/// Wrapper around [`upload_stream`] that decompresses minidumps if necessary.
pub async fn upload_stream_checked<S, E>(
    stream: S,
    content_type: Option<String>,
    mut item: Managed<AttachmentItem>,
    config: &ConfigSnapshot,
    project: ProjectContext,
    upload: &Addr<Upload>,
    referrer: &'static str,
) -> Result<Managed<AttachmentItem>, BadStoreRequest>
where
    S: futures::Stream<Item = Result<Bytes, E>> + Send + 'static,
    E: Into<Box<dyn std::error::Error + Send + Sync>> + Send + 'static,
{
    if !matches!(item.attachment_type(), AttachmentType::Minidump) {
        return upload_stream(
            stream,
            content_type,
            item,
            config,
            project,
            upload,
            referrer,
        )
        .await
        .map_err(BadStoreRequest::from);
    }

    let stream = match decode_and_validate_stream(stream).await {
        Ok(decoded) => decoded,
        Err(_) => {
            let _ = item.reject_err(Outcome::Invalid(DiscardReason::InvalidMinidump));
            return Err(BadStoreRequest::InvalidMinidump);
        }
    };

    item.modify(|item, _| {
        if let Some(filename) = item.filename() {
            let new_filename = remove_container_extension(filename);
            if new_filename != filename {
                let new_filename = new_filename.to_owned();
                item.set_filename(new_filename);
            }
        }
    });
    upload_stream(
        stream,
        Some(ContentType::Minidump.to_string()),
        item,
        config,
        project,
        upload,
        referrer,
    )
    .await
    .map_err(BadStoreRequest::from)
}

async fn multipart_to_items(
    multipart: Multipart<'static>,
    meta: &RequestMeta,
    state: &ServiceState,
    upload_context: Option<UploadContext<'_>>,
) -> Result<Managed<MultipartItems>, BadStoreRequest> {
    let minidump_attachment_strategy = MinidumpAttachmentStrategy { upload_context };
    let config = state.config();

    let mut items = utils::multipart_items(
        multipart,
        &config,
        minidump_attachment_strategy,
        meta,
        state.outcome_aggregator(),
    )
    .await?;

    let (minidump_idx, minidump_item) = items
        .attachments
        .iter()
        .enumerate()
        .find(|(_, item)| item.attachment_type() == AttachmentType::Minidump)
        .ok_or(BadStoreRequest::MissingMinidump)
        .reject(&items)?;

    // Doing these operations does not make sense if we already streamed the minidump to objectstore.
    if !minidump_item.is_attachment_ref() {
        let payload = minidump_item.data().payload();
        let payload = extract_embedded_minidump(payload.clone())
            .await
            .reject(&items)?
            .unwrap_or(payload);
        let payload = decode_minidump(payload, config.max_attachment_size())
            .await
            .reject(&items)?;

        items.try_modify(|items, records| -> Result<(), BadStoreRequest> {
            let Some(minidump_item) = items.attachments.get_mut(minidump_idx) else {
                return Err(BadStoreRequest::MissingMinidump);
            };
            minidump_item
                .data_mut()
                .set_payload(ContentType::Minidump, payload);
            records.lenient(DataCategory::Attachment); // decoding the minidump changes its size
            if let Some(minidump_filename) = minidump_item.filename() {
                let filename = remove_container_extension(minidump_filename).to_owned();
                minidump_item.set_filename(filename)
            }
            validate_minidump(&minidump_item.data().payload())?;
            Ok(())
        })?;
    }

    Ok(items)
}

/// Returns `true` if the Objectstore service is configured.
#[cfg_attr(not(feature = "processing"), expect(unused_variables))]
fn has_objectstore(state: &ServiceState) -> bool {
    #[cfg(feature = "processing")]
    return state.objectstore().is_some();
    #[cfg(not(feature = "processing"))]
    false
}

/// Creates an [UploadContext].
async fn upload_context<'a>(
    meta: &RequestMeta,
    state: &'a ServiceState,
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
        // Note: In Proxy mode we should never make it here since the endpoint_fetch_config_enabled
        // check should already fail.
        ProjectState::Dummy => return Ok(None),
        ProjectState::Disabled | ProjectState::Pending => {
            return Err(BadStoreRequest::EventRejected(DiscardReason::ProjectId));
        }
    };

    let scoping = project_config
        .scoping(meta.public_key())
        .ok_or(BadStoreRequest::EventRejected(DiscardReason::ProjectId))?;

    let rate_limits = project.rate_limits().current_limits().check_with_quotas(
        project_config.get_quotas(),
        &scoping.item(DataCategory::Error),
    );

    let attachment_rate_limits = project.rate_limits().current_limits().check_with_quotas(
        project_config.get_quotas(),
        &scoping.item(DataCategory::Attachment),
    );

    // For processing Relays without an Objectstore (self-hosted) attachments have nowhere to be
    // uploaded to, so need to be inlined.
    let can_upload = !state.config().processing_enabled() || has_objectstore(state);

    let upload_minidumps = if !project_config.has_feature(Feature::MinidumpUploads) || !can_upload {
        UploadDecision::Inline
    } else if rate_limits.is_limited() {
        UploadDecision::Drop(rate_limits.clone())
    } else {
        UploadDecision::Upload
    };

    let upload_attachments = if matches!(upload_minidumps, UploadDecision::Drop(_)) {
        UploadDecision::Drop(rate_limits)
    } else if !can_upload {
        UploadDecision::Inline
    } else if attachment_rate_limits.is_limited() {
        UploadDecision::Drop(attachment_rate_limits)
    } else {
        UploadDecision::Upload
    };

    Ok(Some(UploadContext {
        upload: state.upload(),
        project: ProjectContext {
            scoping,
            upstream: project_config.upstream.clone(),
            retention: project_config.event_retention(),
            resumable: false,
        },
        upload_attachments,
        upload_minidumps,
        inline_limit: global_config.options.attachment_inline_limit,
        gpu_crash_split: project_config.has_feature(Feature::NvGpuCrashSplit),
    }))
}

async fn raw_minidump_to_item(
    request: Request,
    meta: &RequestMeta,
    state: &ServiceState,
    upload_context: Option<UploadContext<'_>>,
) -> Result<Managed<AttachmentItem>, BadStoreRequest> {
    debug_assert!(!matches!(
        upload_context.as_ref().map(|c| &c.upload_minidumps),
        Some(UploadDecision::Drop(_))
    ));

    let mut item = AttachmentItem::new();
    item.set_filename(MINIDUMP_FILE_NAME);
    item.set_attachment_type(AttachmentType::Minidump);
    let mut item = Managed::with_meta_from_request_meta(meta, state.outcome_aggregator(), item);
    if let Some(upload_context) = upload_context
        && matches!(upload_context.upload_minidumps, UploadDecision::Upload)
    {
        let stream = request.into_body().into_data_stream();

        match utils::stream::split_by_size(stream, upload_context.inline_limit)
            .await
            .map_err(|e| BadStoreRequest::InvalidBody(std::io::Error::other(e)))?
        {
            SizeSplit::Small(bytes) => {
                let payload = decode_minidump(bytes, state.config().max_attachment_size())
                    .await
                    .reject(&item)?;
                item.try_modify(|inner, records| -> Result<(), BadStoreRequest> {
                    inner.data_mut().set_payload(ContentType::Minidump, payload);
                    records.lenient(DataCategory::Attachment); // decoding changes its size
                    validate_minidump(&inner.data().payload())?;
                    Ok(())
                })?;
            }
            SizeSplit::Large(stream) => {
                let stream = decode_and_validate_stream(stream).await?;

                item = upload_stream(
                    stream,
                    Some(ContentType::Minidump.to_string()),
                    item,
                    &state.config(),
                    upload_context.project,
                    upload_context.upload,
                    "minidump",
                )
                .await
                .map_err(BadStoreRequest::from)?;
            }
        }
    } else {
        let minidump_data =
            axum::body::to_bytes(request.into_body(), state.config().max_attachment_size())
                .await
                .map_err(|e| match find_error_source(&e, is_length_limit_error) {
                    Some(_) => BadStoreRequest::ItemTooLarge(DiscardItemType::Attachment(
                        DiscardAttachmentType::Minidump,
                    )),
                    None => BadStoreRequest::InvalidBody(std::io::Error::other(e)),
                })?;

        let payload = decode_minidump(minidump_data, state.config().max_attachment_size())
            .await
            .reject(&item)?;
        item.try_modify(|inner, records| -> Result<(), BadStoreRequest> {
            inner.data_mut().set_payload(ContentType::Minidump, payload);
            records.lenient(DataCategory::Attachment); // decoding the minidump changes its size
            validate_minidump(&inner.data().payload())?;
            Ok(())
        })?;
    };

    Ok(item)
}

async fn items(
    upload_context: Option<UploadContext<'_>>,
    state: &ServiceState,
    meta: &RequestMeta,
    content_type: RawContentType,
    request: Request,
) -> Result<Managed<MultipartItems>, BadStoreRequest> {
    let items = if MINIDUMP_RAW_CONTENT_TYPES.contains(&content_type.as_ref()) {
        raw_minidump_to_item(request, meta, state, upload_context)
            .await?
            .map(|item, _| MultipartItems {
                attachments: smallvec![item],
                form_data: None,
            })
    } else {
        let multipart = utils::multipart_from_request(request)?;
        multipart_to_items(multipart, meta, state, upload_context).await?
    };
    Ok(items)
}

async fn handle(
    state: ServiceState,
    meta: RequestMeta,
    content_type: RawContentType,
    request: Request,
) -> axum::response::Result<impl IntoResponse> {
    // The minidump can either be transmitted as the request body, or as
    // `upload_file_minidump` in a multipart form-data/ request.
    // Minidump request payloads do not have the same structure as usual events from other SDKs. The
    // minidump can either be transmitted as request body, or as `upload_file_minidump` in a
    // multipart formdata request.

    // If something goes wrong before the envelope is created, this managed error ensures an
    // outcome is emitted. This is a best effort outcome, in the sense that we also drop some
    // attachments but since we know neither the amount or size we can't emit an accurate outcome
    // for them.
    let err = (DataCategory::Error, 1);
    let managed_err = Managed::with_meta_from_request_meta(&meta, state.outcome_aggregator(), err);

    let upload_context = upload_context(&meta, &state).await.reject(&managed_err)?;

    if let Some(upload_context) = &upload_context
        && let UploadDecision::Drop(limits) = &upload_context.upload_minidumps
    {
        let _ = managed_err.reject_err(Outcome::RateLimited(
            limits.longest().and_then(|l| l.reason_code.clone()),
        ));
        return Ok(TextResponse(Some(EventId::new())));
    }

    let gpu_crash_split = upload_context
        .as_ref()
        .is_some_and(|ctx| ctx.gpu_crash_split);

    let items = items(upload_context, &state, &meta, content_type, request)
        .await
        .reject(&managed_err)?;

    let mut envelope = Managed::zip(managed_err, items).try_map(|(_, items), _| {
        let items = items.into_items();
        let event_id = common::event_id_from_items(&items)?.unwrap_or_default();
        let envelope = Envelope::from_request(Some(event_id), meta).with_items(items);
        Ok::<_, BadStoreRequest>(Box::new(envelope))
    })?;
    if gpu_crash_split {
        let (cpu, gpu) = utils::gpu::split_crash(envelope);
        if let Some(gpu) = gpu {
            // The GPU crash is a best-effort duplicate: a failure submitting it must
            // not drop the CPU crash, which clients do not retry.
            match common::handle_managed_envelope(&state, gpu).await {
                Ok(handled) => {
                    handled.ignore_rate_limits();
                }
                Err(rejected) => relay_log::debug!(
                    error = &rejected.into_inner() as &dyn std::error::Error,
                    "failed to submit split-off GPU crash envelope",
                ),
            }
        }
        envelope = cpu;
    }

    let id = envelope.event_id();

    // Never respond with a 429 since clients often retry these
    common::handle_managed_envelope(&state, envelope)
        .await?
        .ignore_rate_limits();

    // The return here is only useful for consistency because the UE4 crash reporter doesn't
    // care about it.
    Ok(TextResponse(id))
}

pub fn route(config: &ConfigSnapshot) -> MethodRouter<ServiceState> {
    post(handle)
        .route_layer(RequestBodyLimitLayer::new(
            config.max_upload_size() + config.max_attachments_size(),
        ))
        .route_layer(DefaultBodyLimit::disable())
        .route_layer(axum::middleware::from_fn(middlewares::content_length))
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use axum::body::Body;
    use bzip2::Compression as BzCompression;
    use bzip2::write::BzEncoder;
    use flate2::Compression as GzCompression;
    use flate2::write::GzEncoder;
    use liblzma::write::XzEncoder;
    use relay_config::Config;
    use zstd::stream::Encoder as ZstdEncoder;

    use super::*;
    use crate::envelope::{ContentType, Item};
    use crate::managed::Counted;
    use crate::utils::FormDataIter;

    #[test]
    fn test_validate_minidump() {
        let be_minidump = b"PMDMxxxxxx";
        assert!(validate_minidump(be_minidump).is_ok());

        let le_minidump = b"MDMPxxxxxx";
        assert!(validate_minidump(le_minidump).is_ok());

        let garbage = b"xxxxxx";
        assert!(validate_minidump(garbage).is_err());
    }

    type EncodeFunction = fn(&[u8]) -> Result<Bytes, Box<dyn std::error::Error>>;

    fn encode_gzip(be_minidump: &[u8]) -> Result<Bytes, Box<dyn std::error::Error>> {
        let mut encoder = GzEncoder::new(Vec::new(), GzCompression::default());
        encoder.write_all(be_minidump)?;
        let compressed = encoder.finish()?;
        Ok(Bytes::from(compressed))
    }
    fn encode_bzip(be_minidump: &[u8]) -> Result<Bytes, Box<dyn std::error::Error>> {
        let mut encoder = BzEncoder::new(Vec::new(), BzCompression::default());
        encoder.write_all(be_minidump)?;
        let compressed = encoder.finish()?;
        Ok(Bytes::from(compressed))
    }
    fn encode_xz(be_minidump: &[u8]) -> Result<Bytes, Box<dyn std::error::Error>> {
        let mut encoder = XzEncoder::new(Vec::new(), 6);
        encoder.write_all(be_minidump)?;
        let compressed = encoder.finish()?;
        Ok(Bytes::from(compressed))
    }
    fn encode_zst(be_minidump: &[u8]) -> Result<Bytes, Box<dyn std::error::Error>> {
        let mut encoder = ZstdEncoder::new(Vec::new(), 0)?;
        encoder.write_all(be_minidump)?;
        let compressed = encoder.finish()?;
        Ok(Bytes::from(compressed))
    }

    fn stream_of(data: Bytes) -> impl Stream<Item = Result<Bytes, Infallible>> + Send + 'static {
        futures::stream::once(async move { Ok(data) })
    }

    #[tokio::test]
    async fn test_decode_and_validate_minidump() -> Result<(), Box<dyn std::error::Error>> {
        let encoders: Vec<EncodeFunction> = vec![encode_gzip, encode_zst, encode_bzip, encode_xz];
        for encoder in &encoders {
            let be_minidump = b"PMDMxxxxxx";
            let compressed = encoder(be_minidump)?;
            assert!(
                decode_and_validate_stream(stream_of(compressed))
                    .await
                    .is_ok()
            );

            let le_minidump = b"MDMPxxxxxx";
            let compressed = encoder(le_minidump)?;
            assert!(
                decode_and_validate_stream(stream_of(compressed))
                    .await
                    .is_ok()
            );

            let garbage = b"xxxxxx";
            let compressed = encoder(garbage)?;
            assert!(matches!(
                decode_and_validate_stream(stream_of(compressed)).await,
                Err(BadStoreRequest::InvalidMinidump)
            ));
        }

        let plain = Bytes::from_static(b"MDMPxxxxxx");
        assert!(decode_and_validate_stream(stream_of(plain)).await.is_ok());

        let plain = Bytes::from_static(b"xxxxxxxxxx");
        assert!(matches!(
            decode_and_validate_stream(stream_of(plain)).await,
            Err(BadStoreRequest::InvalidMinidump)
        ));

        let short = stream_of(Bytes::from_static(b"MD"));
        assert!(matches!(
            decode_and_validate_stream(short).await,
            Err(BadStoreRequest::InvalidMinidump)
        ));

        let chunked = futures::stream::iter([
            Ok::<_, Infallible>(Bytes::from_static(b"MD")),
            Ok(Bytes::from_static(b"MP")),
            Ok(Bytes::from_static(b"rest")),
        ]);
        assert!(decode_and_validate_stream(chunked).await.is_ok());

        Ok(())
    }

    #[tokio::test]
    async fn test_decode_minidump_size_limit() -> Result<(), Box<dyn std::error::Error>> {
        // Create a minidump that will decompress to 100 bytes
        let minidump_data = b"xxxxxxxxxx".repeat(10);
        let compressed = encode_gzip(&minidump_data)?;

        // With a limit larger than the decompressed size, decoding should succeed
        let result = decode_minidump(compressed.clone(), 200).await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap().len(), 100);

        // With a limit smaller than the decompressed size, decoding should fail with Overflow
        let result = decode_minidump(compressed, 50).await;
        assert!(matches!(result, Err(BadStoreRequest::ItemTooLarge(_))));

        Ok(())
    }

    #[test]
    fn test_remove_container_extension() -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(remove_container_extension("minidump"), "minidump");
        assert_eq!(remove_container_extension("minidump.gz"), "minidump");
        assert_eq!(remove_container_extension("minidump.bz2"), "minidump");
        assert_eq!(remove_container_extension("minidump.xz"), "minidump");
        assert_eq!(remove_container_extension("minidump.zst"), "minidump");
        assert_eq!(remove_container_extension("minidump.dmp"), "minidump.dmp");
        assert_eq!(
            remove_container_extension("minidump.dmp.gz"),
            "minidump.dmp"
        );
        assert_eq!(
            remove_container_extension("minidump.dmp.bz2"),
            "minidump.dmp"
        );
        assert_eq!(
            remove_container_extension("minidump.dmp.xz"),
            "minidump.dmp"
        );
        assert_eq!(
            remove_container_extension("minidump.dmp.zst"),
            "minidump.dmp"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_minidump_multipart_attachments() {
        let multipart_body: &[u8] =
            b"-----MultipartBoundary-sQ95dYmFvVzJ2UcOSdGPBkqrW0syf0Uw---\x0d\x0a\
            Content-Disposition: form-data; name=\"guid\"\x0d\x0a\x0d\x0add46bb04-bb27-448c-aad0-0deb0c134bdb\x0d\x0a\
            -----MultipartBoundary-sQ95dYmFvVzJ2UcOSdGPBkqrW0syf0Uw---\x0d\x0a\
            Content-Disposition: form-data; name=\"config.json\"; filename=\"config.json\"\x0d\x0a\x0d\x0a\
            \"Sentry\": { \"Dsn\": \"https://ingest.us.sentry.io/xxxxxxx\", \"MaxBreadcrumbs\": 50, \"Debug\": true }\x0d\x0a\
            -----MultipartBoundary-sQ95dYmFvVzJ2UcOSdGPBkqrW0syf0Uw---\x0d\x0a\
            Content-Disposition: form-data; name=\"__sentry-breadcrumb1\"; filename=\"__sentry-breadcrumb1\"\x0d\x0a\
            Content-Type: application/octet-stream\x0d\x0a\x0d\x0a\
            \x82\
            \xa9timestamp\xb82024-03-12T16:59:33.069Z\
            \xa7message\xb5default level is info\x0d\x0a\
            -----MultipartBoundary-sQ95dYmFvVzJ2UcOSdGPBkqrW0syf0Uw---\x0d\x0a\
            Content-Disposition: form-data; name=\"__sentry-breadcrumb2\"; filename=\"__sentry-breadcrumb2\"\x0d\x0a\
            Content-Type: application/octet-stream\x0d\x0a\x0d\x0a\
            \x0d\x0a\
            -----MultipartBoundary-sQ95dYmFvVzJ2UcOSdGPBkqrW0syf0Uw---\x0d\x0a\
            Content-Disposition: form-data; name=\"__sentry-event\"; filename=\"__sentry-event\"\x0d\x0a\
            Content-Type: application/octet-stream\x0d\x0a\x0d\x0a\
            \x82\xa5level\xa5fatal\xa8platform\xa6native\x0d\x0a\
            -----MultipartBoundary-sQ95dYmFvVzJ2UcOSdGPBkqrW0syf0Uw---\x0d\x0a\
            Content-Disposition: form-data; name=\"view-hierarchy.json\"; filename=\"view-hierarchy.json\"\x0d\x0a\
            Content-Type: application/json\x0d\x0a\x0d\x0a\
            {\"rendering_system\":\"android_view_system\",\"windows\":[{\"type\":\"com.android.internal.policy.DecorView\",\"width\":768.0,\"height\":1280.0,\"x\":0.0,\"y\":0.0,\"visibility\":\"visible\",\"alpha\":1.0}]}\x0d\x0a\
            -----MultipartBoundary-sQ95dYmFvVzJ2UcOSdGPBkqrW0syf0Uw-----\x0d\x0a";

        let request = Request::builder()
            .header(
                "content-type",
                "multipart/form-data; boundary=---MultipartBoundary-sQ95dYmFvVzJ2UcOSdGPBkqrW0syf0Uw---",
            )
            .body(Body::from(multipart_body)).unwrap();

        let config = Config::default();
        let config = config.current();

        let request_meta = RequestMeta::new(
            "https://a94ae32be2582e0bbd7a4cbb95971fee:@sentry.io/42"
                .parse()
                .unwrap(),
        );
        let multipart = utils::multipart_from_request(request).unwrap();
        let items = utils::multipart_items(
            multipart,
            &config,
            MinidumpAttachmentStrategy {
                upload_context: None,
            },
            &request_meta,
            &Addr::dummy(),
        )
        .await
        .unwrap();

        // we expect the multipart body to contain
        // * one arbitrary attachment from the user (a `config.json`)
        // * two breadcrumb files
        // * one event file
        // * one form-data item
        // * one view-hierarchy file
        assert_eq!(5, items.attachments.len());
        assert!(items.form_data.is_some());

        // `config.json` has no content-type. MIME-detection in later processing will assign this.
        let item = &items.attachments[0];
        assert_eq!(item.filename().unwrap(), "config.json");
        assert!(item.data().content_type().is_none());
        assert_eq!(item.attachment_type(), AttachmentType::Attachment);
        assert_eq!(item.data().payload().len(), 95);

        // the first breadcrumb buffer
        let item = &items.attachments[1];
        assert_eq!(item.filename().unwrap(), "__sentry-breadcrumb1");
        assert_eq!(
            item.data().content_type().unwrap(),
            ContentType::OctetStream
        );
        assert_eq!(item.attachment_type(), AttachmentType::Breadcrumbs);
        assert_eq!(item.data().payload().len(), 66);

        // the second breadcrumb buffer is empty since we haven't reached our max in the first
        let item = &items.attachments[2];
        assert_eq!(item.filename().unwrap(), "__sentry-breadcrumb2");
        assert_eq!(
            item.data().content_type().unwrap(),
            ContentType::OctetStream
        );
        assert_eq!(item.attachment_type(), AttachmentType::Breadcrumbs);
        assert_eq!(item.data().payload().len(), 0);

        // the msg-pack encoded event file
        let item = &items.attachments[3];
        assert_eq!(item.filename().unwrap(), "__sentry-event");
        assert_eq!(
            item.data().content_type().unwrap(),
            ContentType::OctetStream
        );
        assert_eq!(item.attachment_type(), AttachmentType::EventPayload);
        assert_eq!(item.data().payload().len(), 29);

        // the next item is the view-hierarchy file
        let item = &items.attachments[4];
        assert_eq!(item.filename().unwrap(), "view-hierarchy.json");
        assert_eq!(item.data().content_type().unwrap(), ContentType::Json);
        assert_eq!(item.attachment_type(), AttachmentType::ViewHierarchy);
        assert_eq!(item.data().payload().len(), 184);

        // the last item is the form-data if any and contains a `guid` from the `crashpad_handler`
        let item = items.form_data.as_ref().unwrap();
        assert_eq!(item.data().content_type().unwrap(), ContentType::Text);
        let form_payload = item.data().payload();
        let form_data_entry = FormDataIter::new(form_payload.as_ref()).next().unwrap();
        assert_eq!(form_data_entry.key(), "guid");
        assert_eq!(
            form_data_entry.value(),
            "dd46bb04-bb27-448c-aad0-0deb0c134bdb"
        );

        // Envelope conversion preserves accounting and keeps attachments in order, then form data.
        let quantities = items.quantities();
        let items = items.map(|items, _| items.into_items());
        assert_eq!(items.quantities(), quantities);
        assert_eq!(items.len(), 6);
        assert_eq!(
            items[..5]
                .iter()
                .map(|item| match item {
                    Item::Attachment(attachment) => attachment.filename(),
                    _ => None,
                })
                .collect::<Vec<_>>(),
            [
                Some("config.json"),
                Some("__sentry-breadcrumb1"),
                Some("__sentry-breadcrumb2"),
                Some("__sentry-event"),
                Some("view-hierarchy.json"),
            ]
        );
        assert!(matches!(&items[5], Item::FormData(_)));
        assert_eq!(items[5].data().payload(), form_payload);
    }
}
