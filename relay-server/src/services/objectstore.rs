//! Objectstore service for uploading attachments.
use std::array::TryFromSliceError;
use std::borrow::Cow;
use std::fmt;
use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use http::StatusCode;
use mime::Mime;
use objectstore_client::{
    Client, ExpirationPolicy, SecretKey as SigningKey, Session, SessionToken, TokenGenerator,
    UploadProgress, Usecase,
};

use objectstore_types::resumable::InvalidSessionToken;
use relay_base_schema::organization::OrganizationId;
use relay_base_schema::project::ProjectId;
use relay_config::ObjectstoreServiceConfig;
use relay_quotas::Scoping;
use relay_system::{
    Addr, AsyncResponse, ConcurrentService, FromMessage, Interface, LoadShed, MessageHandler,
    NoResponse, Sender,
};
use sentry_protos::snuba::v1::{AnyValue, TraceItem, any_value};

use crate::constants::DEFAULT_ATTACHMENT_RETENTION;
use crate::envelope::{AttachmentItem, ContentType};
use crate::managed::{Counted, Managed, ManagedResult, OutcomeError, Quantities, Rejected};
use crate::processing::trace_attachments::store::CONTENT_TYPE_ATTRIBUTE;
use crate::processing::utils::store::item_id_to_uuid;
use crate::services::outcome::DiscardReason;
use crate::services::store::{
    ProfileAttachment, Store, StoreAttachment, StoreEvent, StoreProfileChunk, StoreTraceItem,
};
use crate::services::upload::{DecodeError, PassthroughBoundedMeteredStream};
use crate::statsd::{RelayCounters, RelayTimers};
use crate::utils::{ByteCounter, RetryableStream, TakeOnce, find_error_source};

use super::outcome::Outcome;

/// Messages that the objectstore service can handle.
pub enum Objectstore {
    Event(Managed<Box<StoreEvent>>),
    TraceAttachment(Managed<StoreTraceAttachment>),
    EventAttachment(Managed<StoreAttachment>),
    RawProfile(Managed<StoreRawProfile>),
    Create(Create, Sender<Result<CreateResult, Error>>),
    Stream(Stream, Sender<Result<UploadRef, Error>>),
    Head(Head, Sender<Result<HeadResult, Error>>),
}

impl Objectstore {
    fn kind(&self) -> MessageKind {
        match self {
            Self::Event(_) => MessageKind::Event,
            Self::TraceAttachment(_) => MessageKind::TraceAttachment,
            Self::EventAttachment(_) => MessageKind::EventAttachment,
            Self::RawProfile(_) => MessageKind::RawProfile,
            Self::Stream { .. } => MessageKind::Stream,
            Self::Create { .. } => MessageKind::Create,
            Self::Head { .. } => MessageKind::Head,
        }
    }

    fn attachment_count(&self) -> usize {
        match self {
            Self::Event(e) => e.attachments.len(),
            Self::TraceAttachment(_) => 1,
            Self::EventAttachment(_) => 1,
            Self::RawProfile(_) => 1,
            Self::Stream { .. } => 1,
            Self::Create { .. } => 0,
            Self::Head { .. } => 0,
        }
    }
}

impl Interface for Objectstore {}

impl FromMessage<Managed<Box<StoreEvent>>> for Objectstore {
    type Response = NoResponse;

    fn from_message(message: Managed<Box<StoreEvent>>, _sender: ()) -> Self {
        Self::Event(message)
    }
}

impl FromMessage<Managed<StoreTraceAttachment>> for Objectstore {
    type Response = NoResponse;

    fn from_message(message: Managed<StoreTraceAttachment>, _sender: ()) -> Self {
        Self::TraceAttachment(message)
    }
}

impl FromMessage<Managed<StoreAttachment>> for Objectstore {
    type Response = NoResponse;

    fn from_message(message: Managed<StoreAttachment>, _sender: ()) -> Self {
        Self::EventAttachment(message)
    }
}

impl FromMessage<Managed<StoreRawProfile>> for Objectstore {
    type Response = NoResponse;

    fn from_message(message: Managed<StoreRawProfile>, _sender: ()) -> Self {
        Self::RawProfile(message)
    }
}

/// A type tag used for logging.
#[derive(Debug, Clone, Copy)]
enum MessageKind {
    Event,
    EventAttachment,
    TraceAttachment,
    RawProfile,
    Stream,
    Create,
    Head,
}

impl MessageKind {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Event => "envelope",
            Self::EventAttachment => "attachment",
            Self::TraceAttachment => "attachment_v2",
            Self::RawProfile => "profile_raw",
            Self::Stream => "stream",
            Self::Create => "create",
            Self::Head => "head",
        }
    }
}

/// A request to query the state of a resumable upload.
pub struct Head {
    /// The sentry org.
    pub organization_id: OrganizationId,
    /// The sentry project.
    pub project_id: ProjectId,
    /// The key of the file (chosen by relay).
    pub key: String,
    /// The kind of location the head request is for.
    pub kind: HeadKind,
}

/// The kind of location a [`Head`] request is for.
pub enum HeadKind {
    /// A oneshot location. Objectstore only holds an object once the single PATCH completed.
    Oneshot { length: Option<usize> },
    /// A resumable upload session.
    Resumable {
        /// The ID of the resumable upload session (chosen by objectstore).
        session_token: SessionToken,
        /// Total length of the upload, as fixed at creation.
        length: usize,
    },
}

impl FromMessage<Head> for Objectstore {
    type Response = AsyncResponse<Result<HeadResult, Error>>;

    fn from_message(message: Head, sender: Sender<Result<HeadResult, Error>>) -> Self {
        Self::Head(message, sender)
    }
}

/// Response to a [`Head`] message.
pub struct HeadResult {
    /// The number of bytes objectstore has persisted for this upload.
    pub offset: usize,
    /// The total length of the upload (if known).
    pub length: Option<usize>,
}

/// A request to create a new objectstore resumable upload.
pub struct Create {
    /// The sentry org.
    pub organization_id: OrganizationId,
    /// The sentry project.
    pub project_id: ProjectId,
    /// The desired objectstore key.
    pub key: String,
    /// The total length of the object to be uploaded.
    pub upload_length: usize,
    /// Retention for the uploaded object (in days).
    pub retention: u16,
}

impl FromMessage<Create> for Objectstore {
    type Response = AsyncResponse<Result<CreateResult, Error>>;

    fn from_message(message: Create, sender: Sender<Result<CreateResult, Error>>) -> Self {
        Self::Create(message, sender)
    }
}

/// Context for a stream that can be uploaded to objectstore.
#[derive(Clone)]
pub enum StreamContext {
    Oneshot {
        /// Byte counter for the stream (used to determine the total upload length).
        byte_counter: ByteCounter,
        /// The key of the file (chosen by relay).
        key: Option<String>,
    },
    Resumable {
        /// The key of the file (chosen by relay).
        key: String,
        /// The ID of the resumable upload session (chosen by objectstore).
        session_token: SessionToken,
        /// The byte offset from which to resume the upload.
        offset: usize,
        /// Length of the current chunk.
        chunk_length: usize,
        /// Total length of the upload.
        total_length: usize,
    },
}

/// A stream that can be uploaded to objectstore.
pub struct Stream {
    pub organization_id: OrganizationId,
    pub project_id: ProjectId,
    pub context: StreamContext,
    pub retention: u16,
    pub stream: PassthroughBoundedMeteredStream,
}

impl FromMessage<Stream> for Objectstore {
    type Response = AsyncResponse<Result<UploadRef, Error>>;

    fn from_message(message: Stream, sender: Sender<Result<UploadRef, Error>>) -> Self {
        Self::Stream(message, sender)
    }
}

/// An attachment that is ready for upload / EAP storage.
pub struct StoreTraceAttachment {
    /// The body to be uploaded to objectstore.
    pub body: Bytes,
    /// The trace item to be published via Kafka.
    pub trace_item: TraceItem,
    /// The content type of the attachment body.
    pub content_type: Option<String>,
    /// The file name that downloads of this attachment are named after.
    pub filename: Option<String>,
    /// Data retention in days for this attachment.
    pub retention: u16,
}

impl Counted for StoreTraceAttachment {
    fn quantities(&self) -> Quantities {
        self.trace_item.quantities()
    }
}

/// A raw profile (e.g. Perfetto trace) ready for objectstore upload.
///
/// After upload, the [`StoreProfileChunk`] is forwarded to the Store service
/// with the objectstore key set, so the Kafka message carries a reference
/// instead of the full binary blob.
pub struct StoreRawProfile {
    /// The profile chunk message to forward to Kafka after upload.
    pub profile_chunk: StoreProfileChunk,
    /// The raw profile to be stored in objectstore.
    pub raw: RawProfile,
}

impl Counted for StoreRawProfile {
    fn quantities(&self) -> Quantities {
        self.profile_chunk.quantities()
    }
}

/// A raw profile to be stored in objectstore.
pub struct RawProfile {
    /// Name of the raw profile attachment.
    pub name: String,
    /// Bytes of the raw profile.
    pub payload: Bytes,
    /// Content type of the raw profile.
    pub content_type: ContentType,
}

#[derive(Debug, thiserror::Error)]
#[error("objectstore upload failed")]
pub struct Error {
    /// The source of the error.
    #[source]
    pub kind: ErrorKind,
    /// The number of upload attempts.
    ///
    /// Zero for errors that occur before the first upload attempt.
    pub attempts: u16,
    /// The amount of attachments that failed.
    pub amount: u64,
}

impl Error {
    fn with_attempts(mut self, attempts: u16) -> Self {
        self.attempts = attempts;
        self
    }

    fn with_amount(mut self, amount: usize) -> Self {
        self.amount = amount as u64;
        self
    }

    fn log(&self, kind: MessageKind) {
        let is_client_error = self.kind.is_client_error();
        relay_statsd::metric!(
            counter(RelayCounters::AttachmentUpload) += self.amount,
            result = self.kind.as_str(),
            type = kind.as_str(),
            attempts = self.attempts.to_string(),
            is_client_error = is_client_error.to_string(),
        );
        if is_client_error {
            return;
        }
        relay_log::error!(
            error = &self.kind as &dyn std::error::Error,
            amount = self.amount,
            attempts = self.attempts,
            tags.type = kind.as_str(),
            "failed to upload {} attachment(s) to objectstore in {} attempt(s)",
            self.amount,
            self.attempts
        )
    }
}

impl<E: Into<ErrorKind>> From<E> for Error {
    fn from(value: E) -> Self {
        Self {
            kind: value.into(),
            attempts: 0,
            amount: 1,
        }
    }
}

/// Errors that can occur when trying to upload an attachment.
#[derive(Debug, thiserror::Error)]
pub enum ErrorKind {
    #[error("invalid scoping")]
    InvalidScoping,
    #[error("timeout: {0}")]
    Timeout(#[from] tokio::time::error::Elapsed),
    #[error("load shed")]
    LoadShed,
    #[error("upload failed: {0}")]
    UploadFailed(#[from] objectstore_client::Error),
    #[error("UUID conversion failed: {0}")]
    Uuid(#[from] TryFromSliceError),
}

impl ErrorKind {
    fn as_str(&self) -> &'static str {
        match self {
            Self::InvalidScoping => "invalid_scoping",
            Self::Timeout(_) => "timeout",
            Self::LoadShed => "load_shed",
            Self::UploadFailed(objectstore_client::Error::UploadOffsetMismatch { .. }) => {
                "invalid_offset"
            }
            Self::UploadFailed(objectstore_client::Error::ChunkTooSmall { .. }) => {
                "chunk_too_small"
            }
            Self::UploadFailed(objectstore_client::Error::ResumableUploadUnavailable) => {
                "resumable_upload_unavailable"
            }
            Self::UploadFailed(_) => "upload_failed",
            Self::Uuid(_) => "uuid",
        }
    }

    fn is_client_error(&self) -> bool {
        match self {
            ErrorKind::UploadFailed(objectstore_client::Error::Reqwest(error)) => {
                find_error_source(error, is_user_error).is_some()
            }
            ErrorKind::UploadFailed(
                objectstore_client::Error::UploadOffsetMismatch { .. }
                | objectstore_client::Error::ChunkTooSmall { .. }
                | objectstore_client::Error::ResumableUploadUnavailable,
            ) => true,
            _ => false,
        }
    }
}

impl OutcomeError for Error {
    type Error = Self;

    fn consume(self) -> (Option<Outcome>, Self::Error) {
        (Some(Outcome::Invalid(DiscardReason::Internal)), self)
    }
}

/// The objectstore key that identifies a successful upload.
#[derive(Debug, PartialEq)]
pub struct ObjectstoreKey(String);

impl ObjectstoreKey {
    /// Returns the underlying [`String`].
    pub fn into_inner(self) -> String {
        self.0
    }
}

/// Response to a [`Create`] message.
pub struct CreateResult {
    /// Identifier for the existing upload.
    pub upload_ref: UploadRef,
    /// Chunk granularity required by objectstore, if any.
    pub granularity: Option<usize>,
}

/// Identifier needed to resume an existing upload.
#[derive(Debug, Clone)]
pub struct UploadRef {
    /// The key of the file (chosen by relay).
    pub key: String,
    /// The ID of the resumable upload session (chosen by objectstore).
    /// `None` if the upload is not a resumable session or finished.
    pub session_token: Option<SessionToken>,
    /// The byte offset from which to resume the upload.
    pub offset: usize,
}

impl UploadRef {
    /// Validates the upload ID and returns a new upload reference.
    pub fn new(
        key: String,
        session_token: Option<String>,
        offset: usize,
    ) -> Result<Self, InvalidSessionToken> {
        let session_token = match session_token {
            Some(s) => Some(SessionToken::from_base64url(&s)?),
            None => None,
        };
        Ok(Self {
            key,
            session_token,
            offset,
        })
    }
}

impl fmt::Display for ObjectstoreKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Creates a new concurrent objectstore service.
pub fn create_service(
    config: &ObjectstoreServiceConfig,
    store: Option<Addr<Store>>,
) -> anyhow::Result<Option<ConcurrentService<ObjectstoreService>>> {
    let service = ObjectstoreService::new(config, store)?;
    Ok(service.map(|s| {
        ConcurrentService::new(s)
            .with_backlog_limit(config.max_backlog)
            .with_concurrency_limit(config.max_concurrent_requests)
    }))
}
/// The objectstore service that uploads attachments.
///
/// Accepts upload requests and maintains a list of concurrent uploads.
#[derive(Clone)]
pub struct ObjectstoreService {
    inner: Arc<ObjectstoreServiceInner>,
}

impl ObjectstoreService {
    fn new(
        config: &ObjectstoreServiceConfig,
        store: Option<Addr<Store>>,
    ) -> anyhow::Result<Option<Self>> {
        let Some(store) = store else { return Ok(None) };
        let ObjectstoreServiceConfig {
            objectstore_url,
            max_concurrent_requests: _,
            max_backlog: _,
            timeout,
            stream_timeout,
            retry_delay,
            max_attempts,
            auth,
        } = config;
        let Some(objectstore_url) = objectstore_url else {
            return Ok(None);
        };

        let objectstore_client = {
            let mut builder = Client::builder(objectstore_url);

            if let Some(auth) = auth {
                let token_generator = TokenGenerator::new(SigningKey {
                    kid: auth.key_id.clone(),
                    secret_key: auth.signing_key.clone(),
                })?;
                builder = builder.token(token_generator);
            }

            builder.build()?
        };
        let event_attachments = Usecase::from_static("attachments")
            .with_expiration_policy(ExpirationPolicy::TimeToLive(DEFAULT_ATTACHMENT_RETENTION));
        let trace_attachments = Usecase::from_static("trace_attachments")
            .with_expiration_policy(ExpirationPolicy::TimeToLive(DEFAULT_ATTACHMENT_RETENTION));
        let profile_attachments = Usecase::from_static("profile_attachments")
            .with_expiration_policy(ExpirationPolicy::TimeToLive(DEFAULT_ATTACHMENT_RETENTION));

        let inner = ObjectstoreServiceInner {
            store,
            objectstore_client,
            event_attachments,
            trace_attachments,
            profile_attachments,
            timeout: Duration::from_secs(*timeout),
            stream_timeout: Duration::from_secs(*stream_timeout),
            retry_interval: Duration::from_secs_f64(*retry_delay),
            max_attempts: *max_attempts,
        };

        Ok(Some(Self {
            inner: Arc::new(inner),
        }))
    }
}

impl MessageHandler for ObjectstoreService {
    type Interface = Objectstore;

    async fn handle_message(&self, message: Self::Interface) {
        self.inner.handle_message(message).await
    }
}

impl LoadShed<Objectstore> for ObjectstoreService {
    fn handle_loadshed(&self, message: Objectstore) {
        let error = Error::from(ErrorKind::LoadShed).with_amount(message.attachment_count());
        error.log(message.kind());
        match message {
            Objectstore::Event(mut event) => {
                drop_attachments(&mut event);
                self.inner.store.send(event);
            }
            Objectstore::EventAttachment(message) => {
                let _ = message.reject_err(Outcome::Invalid(DiscardReason::UploadFailed));
            }
            Objectstore::TraceAttachment(managed) => {
                let _ = managed.reject_err(error);
            }
            Objectstore::RawProfile(managed) => {
                self.inner
                    .store
                    .send(managed.map(|profile, _| profile.profile_chunk));
            }
            Objectstore::Stream(_, sender) => {
                sender.send(Err(error));
            }
            Objectstore::Create(_, sender) => {
                sender.send(Err(error));
            }
            Objectstore::Head(_, sender) => {
                sender.send(Err(error));
            }
        }
    }
}

struct ObjectstoreServiceInner {
    store: Addr<Store>,

    objectstore_client: Client,
    event_attachments: Usecase,
    trace_attachments: Usecase,
    profile_attachments: Usecase,
    timeout: Duration,
    stream_timeout: Duration,
    retry_interval: Duration,
    max_attempts: NonZeroU16,
}

impl ObjectstoreServiceInner {
    async fn handle_message(&self, message: Objectstore) {
        match message {
            Objectstore::Event(event) => {
                self.handle_event(event).await;
            }
            Objectstore::TraceAttachment(attachment) => {
                let result = self
                    .handle_trace_attachment(attachment)
                    .await
                    .map_err(Rejected::into_inner);
                if let Err(error) = result {
                    error.log(MessageKind::TraceAttachment);
                }
            }
            Objectstore::EventAttachment(attachment) => {
                self.handle_event_attachment(attachment).await;
            }
            Objectstore::RawProfile(profile) => {
                self.handle_raw_profile(profile).await;
            }
            Objectstore::Create(create, sender) => {
                let result = self.handle_create(create).await;
                if let Err(error) = &result {
                    error.log(MessageKind::Create);
                }
                sender.send(result);
            }
            Objectstore::Stream(stream, sender) => {
                let result = self.handle_stream(stream).await;
                if let Err(error) = &result {
                    error.log(MessageKind::Stream);
                }
                sender.send(result);
            }
            Objectstore::Head(head, sender) => {
                let result = self.handle_head(head).await;
                if let Err(error) = &result {
                    error.log(MessageKind::Head);
                }
                sender.send(result);
            }
        };
    }

    async fn handle_event(&self, mut event: Managed<Box<StoreEvent>>) {
        let scoping = event.scoping();
        let session = self.session(
            &self.event_attachments,
            scoping.organization_id,
            scoping.project_id,
        );

        let session = match session {
            Err(error) => {
                error
                    .with_amount(event.attachments.len())
                    .log(MessageKind::Event);
                drop_attachments(&mut event);
                self.store.send(event);
                return;
            }
            Ok(session) => session,
        };

        let (mut event, attachments) = event.split_once(|mut e, _| {
            let attachments = e
                .attachments
                .extract_if(.., |item| should_upload(item))
                .collect::<Vec<_>>();

            (e, attachments)
        });

        for mut attachment in attachments.split(|e| e) {
            let content_type =
                normalize_content_type(attachment.data().raw_content_type(), attachment.filename());
            attachment.modify(|a, _| a.data_mut().set_raw_content_type(content_type.clone()));

            let attributes = ObjectAttributes {
                content_type: Some(content_type),
                filename: attachment.filename().map(String::from),
                ..Default::default()
            };

            let result = self
                .upload_bytes(
                    MessageKind::Event,
                    &session,
                    attachment.data().payload(),
                    event.retention_days,
                    attributes,
                )
                .await;

            match result {
                Ok(UploadRef { key, .. }) => {
                    attachment.modify(|a, _| a.set_stored_key(key));
                }
                Err(error) => {
                    error.log(MessageKind::Event);
                    let reason = Outcome::Invalid(DiscardReason::UploadFailed);
                    let _ = attachment.reject_err(reason);
                    continue;
                }
            }

            event.merge_with(attachment, |e, attachment, _| {
                e.attachments.push(attachment)
            });
        }

        self.store.send(event);
    }

    /// Uploads the attachment.
    ///
    /// This mutates the attachment item in-place, setting the `stored_key` field to the key in the
    /// objectstore.
    async fn handle_event_attachment(&self, mut attachment: Managed<StoreAttachment>) {
        if !should_upload(&attachment.attachment) {
            self.store.send(attachment);
            return;
        }

        let scoping = attachment.scoping();
        let session = self.session(
            &self.event_attachments,
            scoping.organization_id,
            scoping.project_id,
        );

        let content_type = normalize_content_type(
            attachment.attachment.data().raw_content_type(),
            attachment.attachment.filename(),
        );
        attachment.modify(|a, _| {
            a.attachment
                .data_mut()
                .set_raw_content_type(content_type.clone())
        });

        let upload_result = match session {
            Err(error) => Err(error),
            Ok(session) => {
                let attributes = ObjectAttributes {
                    content_type: Some(content_type),
                    filename: attachment.attachment.filename().map(String::from),
                    ..Default::default()
                };

                self.upload_bytes(
                    MessageKind::EventAttachment,
                    &session,
                    attachment.attachment.data().payload(),
                    attachment.retention,
                    attributes,
                )
                .await
            }
        };

        match upload_result {
            Ok(UploadRef { key, .. }) => {
                attachment.modify(|attachment, _| {
                    attachment.attachment.set_stored_key(key);
                });
                self.store.send(attachment);
            }
            Err(error) => {
                error.log(MessageKind::EventAttachment);
                let _ = attachment.reject_err(Outcome::Invalid(DiscardReason::UploadFailed));
            }
        };
    }

    async fn handle_trace_attachment(
        &self,
        managed: Managed<StoreTraceAttachment>,
    ) -> Result<(), Rejected<Error>> {
        let scoping = managed.scoping();
        let session = self
            .session(
                &self.trace_attachments,
                scoping.organization_id,
                scoping.project_id,
            )
            .reject(&managed)?;

        let body = Bytes::clone(&managed.body);
        let retention = managed.retention;
        let filename = managed.filename.clone();
        let content_type =
            normalize_content_type(managed.content_type.as_deref(), filename.as_deref());

        // Make sure that the attachment can be converted into a trace item:
        let mut trace_item = managed.try_map(|attachment, _record_keeper| {
            let StoreTraceAttachment {
                trace_item,
                body: _,
                content_type: _,
                filename: _,
                retention: _,
            } = attachment;
            Ok::<_, Error>(StoreTraceItem { trace_item })
        })?;

        // Write back the normalized content type for the `Store` service:
        trace_item.modify(|item, _| {
            let value = any_value::Value::StringValue(content_type.clone().into_owned());
            item.trace_item.attributes.insert(
                CONTENT_TYPE_ATTRIBUTE.to_owned(),
                AnyValue { value: Some(value) },
            );
        });

        // Upload the attachment:
        if !body.is_empty() {
            relay_log::trace!("Starting attachment upload");
            let key = item_id_to_uuid(&trace_item.trace_item.item_id)
                .map_err(Error::from)
                .reject(&trace_item)?
                .as_simple()
                .to_string();

            #[cfg(debug_assertions)]
            let original_key = key.clone();

            let attributes = ObjectAttributes {
                key: Some(key),
                content_type: Some(content_type),
                filename,
            };

            let _upload_ref = self
                .upload_bytes(
                    MessageKind::TraceAttachment,
                    &session,
                    body,
                    retention,
                    attributes,
                )
                .await
                .reject(&trace_item)?;

            #[cfg(debug_assertions)]
            debug_assert_eq!(_upload_ref.key, original_key);
        }

        // Only after successful upload forward the attachment to the store.
        self.store.send(trace_item);

        Ok(())
    }

    async fn handle_raw_profile(&self, managed: Managed<StoreRawProfile>) {
        let scoping = managed.scoping();

        let payload = managed.raw.payload.clone();
        let content_type = managed.raw.content_type;
        let name = managed.raw.name.clone();

        let mut store_message = managed.map(|profile, _| profile.profile_chunk);

        match self
            .try_upload_raw_profile(payload, content_type, store_message.retention_days, scoping)
            .await
        {
            Ok(Some(UploadRef { key, .. })) => {
                store_message.modify(|message, _| {
                    message.attachments.push(ProfileAttachment {
                        name,
                        content_type,
                        stored_id: ObjectstoreKey(key),
                    })
                });
            }
            Ok(None) => {}
            Err(error) => {
                // Always forward to store even if the raw profile upload failed,
                // to ensure the Kafka message is produced.
                error.log(MessageKind::RawProfile);
            }
        }

        self.store.send(store_message);
    }

    async fn try_upload_raw_profile(
        &self,
        payload: Bytes,
        content_type: ContentType,
        retention: u16,
        scoping: Scoping,
    ) -> Result<Option<UploadRef>, Error> {
        if payload.is_empty() {
            return Ok(None);
        }

        let session = self
            .profile_attachments
            .for_project(scoping.organization_id.value(), scoping.project_id.value())
            .session(&self.objectstore_client)?;

        let attributes = ObjectAttributes {
            content_type: Some(Cow::Borrowed(content_type.as_str())),
            ..Default::default()
        };

        let stored_key = self
            .upload_bytes(
                MessageKind::RawProfile,
                &session,
                payload,
                retention,
                attributes,
            )
            .await?;

        Ok(Some(stored_key))
    }

    async fn handle_create(&self, create: Create) -> Result<CreateResult, Error> {
        let Create {
            organization_id,
            project_id,
            key,
            upload_length,
            retention,
        } = create;
        let session = self.session(&self.event_attachments, organization_id, project_id)?;
        let resumable_upload = session
            .create_upload(upload_length as u64)
            .expiration_policy(ExpirationPolicy::TimeToLive(Duration::from_hours(
                u64::from(retention) * 24,
            )))
            .key(&key)
            .send()
            .await?;

        let (session_token, granularity) = match resumable_upload {
            Some(upload) => (
                Some(upload.token().to_owned()),
                upload.granularity().filter(|g| *g > 0).map(|g| g as usize),
            ),
            None => (None, None),
        };

        Ok(CreateResult {
            upload_ref: UploadRef {
                key,
                session_token,
                offset: 0,
            },
            granularity,
        })
    }

    async fn handle_stream(&self, stream: Stream) -> Result<UploadRef, Error> {
        let Stream {
            organization_id,
            project_id,
            context,
            retention,
            stream,
        } = stream;
        let session = self.session(&self.event_attachments, organization_id, project_id)?;

        self.upload(
            MessageKind::Stream,
            &session,
            Upload::Stream {
                body: TakeOnce::new(stream),
                context,
                retention,
            },
        )
        .await
    }

    async fn handle_head(&self, head: Head) -> Result<HeadResult, Error> {
        let Head {
            organization_id,
            project_id,
            key,
            kind,
        } = head;
        let session = self.session(&self.event_attachments, organization_id, project_id)?;

        match kind {
            HeadKind::Resumable {
                session_token,
                length,
            } => {
                let resumable_upload = session.resume_upload(&key, session_token);
                let progress = resumable_upload.progress().send().await;

                let offset = match progress {
                    Ok(UploadProgress::Incomplete { offset }) => offset as usize,
                    Ok(UploadProgress::Complete) => length,
                    // Since objectstore drops the session after a finished upload, a missing session could
                    // mean either 'finished' or 'gone'. To differentiate between the two check the object.
                    Err(objectstore_client::Error::ResumableUploadUnavailable) => {
                        match session.head(&key).send().await? {
                            Some(_) => length,
                            None => {
                                return Err(
                                    objectstore_client::Error::ResumableUploadUnavailable.into()
                                );
                            }
                        }
                    }
                    Err(error) => return Err(error.into()),
                };
                Ok(HeadResult {
                    offset,
                    length: Some(length),
                })
            }
            HeadKind::Oneshot { length } => {
                // For oneshot uploads there is no resumeable upload, so directly check the object.
                let offset = match session.head(&key).send().await? {
                    Some(metadata) => length.or(metadata.size).unwrap_or(0),
                    None => 0,
                };
                Ok(HeadResult { offset, length })
            }
        }
    }

    async fn upload_bytes(
        &self,
        kind: MessageKind,
        session: &Session,
        payload: Bytes,
        retention: u16,
        attributes: ObjectAttributes,
    ) -> Result<UploadRef, Error> {
        let ObjectAttributes {
            key,
            content_type,
            filename,
        } = attributes;
        let retention_hours = retention.checked_mul(24);
        self.upload(
            kind,
            session,
            Upload::Bytes {
                body: payload,
                key,
                retention_hours,
                content_type,
                filename,
            },
        )
        .await
    }

    async fn upload(
        &self,
        kind: MessageKind,
        session: &Session,
        body: Upload,
    ) -> Result<UploadRef, Error> {
        let mut attempts = 0;
        let timeout = match &body {
            Upload::Bytes { .. } => self.timeout,
            Upload::Stream { .. } => self.stream_timeout,
        };
        let result = tokio::time::timeout(timeout, async {
            let mut result = None;
            loop {
                let Some(body) = body.try_clone() else {
                    break;
                };
                attempts += 1;
                result.replace(self.attempt_upload(kind, session, body).await);

                if attempts < self.max_attempts.get()
                    && matches!(&result, Some(Err(e)) if is_retryable(e))
                {
                    tokio::time::sleep(self.retry_interval).await;
                } else {
                    break;
                }
            }

            result
                .expect("try_clone() should succeed at least once")
                .map_err(Error::from)
        })
        .await
        .map_err(Error::from)
        .flatten();

        if result.is_ok() {
            relay_statsd::metric!(
                counter(RelayCounters::AttachmentUpload) += 1,
                result = "success",
                type = kind.as_str(),
                attempts = attempts.to_string()
            );
        }

        result.map_err(|e| e.with_attempts(attempts))
    }

    async fn attempt_upload(
        &self,
        kind: MessageKind,
        session: &Session,
        body: UploadAttempt,
    ) -> Result<UploadRef, objectstore_client::Error> {
        match body {
            UploadAttempt::Bytes {
                body,
                key,
                retention_hours,
                content_type,
                filename,
            } => {
                let offset = body.len();
                let mut request = session.put(body);
                if let Some(content_type) = content_type {
                    request = request.content_type(content_type);
                }
                if let Some(filename) = filename {
                    request = request.filename(filename);
                }
                if let Some(retention_hours) = retention_hours {
                    request = request.expiration_policy(ExpirationPolicy::TimeToLive(
                        Duration::from_hours(retention_hours.into()),
                    ));
                }
                if let Some(key) = key {
                    request = request.key(key);
                }
                let response = relay_statsd::metric!(
                    timer(RelayTimers::AttachmentUploadDuration),
                    type = kind.as_str(),
                {
                    request.send().await?
                });

                Ok(UploadRef {
                    key: response.key,
                    session_token: None,
                    offset,
                })
            }
            UploadAttempt::Stream {
                body,
                context,
                retention,
            } => {
                self.attempt_upload_stream(session, body, context, retention)
                    .await
            }
        }
    }

    async fn attempt_upload_stream(
        &self,
        session: &Session,
        body: RetryableStream<PassthroughBoundedMeteredStream>,
        context: StreamContext,
        retention: u16,
    ) -> Result<UploadRef, objectstore_client::Error> {
        match context {
            StreamContext::Oneshot { byte_counter, key } => {
                let mut request = session.put_stream(body.boxed()).compress(None);
                // If the client specifies the length at creation we can reuse the key since the
                // upload length is bounded by that length (no abuse).
                if let Some(key) = key {
                    request = request.key(key);
                }
                let response = request
                    .expiration_policy(ExpirationPolicy::TimeToLive(Duration::from_hours(
                        u64::from(retention) * 24,
                    )))
                    .send()
                    .await?;

                Ok(UploadRef {
                    key: response.key,
                    session_token: None,
                    offset: byte_counter.get(),
                })
            }
            StreamContext::Resumable {
                key,
                session_token,
                offset,
                chunk_length,
                total_length,
            } => {
                let resumable_upload = session.resume_upload(&key, session_token.clone());

                let result = resumable_upload
                    .put_stream(offset as u64, chunk_length as u64, body.boxed())
                    .send()
                    .await;

                if match &result {
                    Err(objectstore_client::Error::Io(error)) => error
                        .get_ref()
                        .is_some_and(|error| error.is::<DecodeError>()),
                    Err(objectstore_client::Error::Reqwest(error)) => {
                        find_error_source(error, |error| {
                            error
                                .downcast_ref::<std::io::Error>()
                                .and_then(std::io::Error::get_ref)
                                .is_some_and(|error| error.is::<DecodeError>())
                        })
                        .is_some()
                    }
                    _ => false,
                } {
                    // Persisted bytes may be corrupt. Transport failures alone remain resumable.
                    relay_log::info!("cancelling resumable upload after decoding failure");
                    if let Err(error) = resumable_upload.cancel().send().await {
                        relay_log::warn!(
                            error = &error as &dyn std::error::Error,
                            "failed to cancel corrupt upload"
                        );
                    }
                }

                // An empty chunk at the end of the upload is allowed to reobtain the final
                // location in case it was previously lost. Use the same logic as in `handle_head`
                // to determine if `ResumableUploadUnavailable` means the upload is bogus or done.
                let progress = if let Err(objectstore_client::Error::ResumableUploadUnavailable) =
                    result
                    && chunk_length == 0
                    && offset == total_length
                    && session.head(&key).send().await.is_ok_and(|m| m.is_some())
                {
                    UploadProgress::Complete
                } else {
                    result?
                };

                let (session_token, offset) = match progress {
                    UploadProgress::Incomplete { offset } => (Some(session_token), offset as usize),
                    // If the upload is completed don't return the session_token,
                    // so no more uploading is possible.
                    UploadProgress::Complete => (None, total_length),
                };

                Ok(UploadRef {
                    key,
                    session_token,
                    offset,
                })
            }
        }
    }

    fn session(
        &self,
        usecase: &Usecase,
        organization_id: OrganizationId,
        project_id: ProjectId,
    ) -> Result<Session, Error> {
        if organization_id.value() == 0 || project_id.value() == 0 {
            return Err(ErrorKind::InvalidScoping.into());
        }
        let session = usecase
            .for_project(organization_id.value(), project_id.value())
            .session(&self.objectstore_client)?;
        Ok(session)
    }
}

/// Optional attributes of an object stored in objectstore.
#[derive(Debug, Default)]
struct ObjectAttributes {
    /// The key to store the object under.
    ///
    /// If this is `None`, objectstore assigns a random key.
    key: Option<String>,
    /// The content type of the payload.
    ///
    /// If this is `None`, objectstore assumes `application/octet-stream`.
    content_type: Option<Cow<'static, str>>,
    /// The file name that downloads of this object are named after.
    ///
    /// Objectstore only sends a `Content-Disposition` header for objects that were stored with a
    /// file name.
    filename: Option<String>,
}

/// Common interface for calls to [`ObjectstoreServiceInner::upload`].
///
/// This type is shared across retries.
enum Upload {
    Bytes {
        body: Bytes,
        key: Option<String>,
        retention_hours: Option<u16>,
        content_type: Option<Cow<'static, str>>,
        filename: Option<String>,
    },
    Stream {
        body: TakeOnce<PassthroughBoundedMeteredStream>,
        context: StreamContext,
        retention: u16,
    },
}

impl Upload {
    fn try_clone(&self) -> Option<UploadAttempt> {
        match self {
            Self::Bytes {
                body,
                key,
                retention_hours,
                content_type,
                filename,
            } => Some(UploadAttempt::Bytes {
                body: body.clone(),
                key: key.clone(),
                retention_hours: *retention_hours,
                content_type: content_type.clone(),
                filename: filename.clone(),
            }),
            Self::Stream {
                body,
                context,
                retention,
            } => RetryableStream::new(body.clone()).map(|body| UploadAttempt::Stream {
                body,
                context: context.clone(),
                retention: *retention,
            }),
        }
    }
}

/// Common interface for calls to [`ObjectstoreServiceInner::attempt_upload`].
///
/// This type is instantiated for every retry.
enum UploadAttempt {
    Bytes {
        body: Bytes,
        key: Option<String>,
        retention_hours: Option<u16>,
        content_type: Option<Cow<'static, str>>,
        filename: Option<String>,
    },
    Stream {
        body: RetryableStream<PassthroughBoundedMeteredStream>,
        context: StreamContext,
        retention: u16,
    },
}

fn is_retryable(error: &objectstore_client::Error) -> bool {
    match error {
        objectstore_client::Error::Reqwest(error) => {
            error.is_connect()
                || error.is_timeout()
                || matches!(
                    error.status(),
                    Some(
                        // TODO(follow-up): Does retrying 429 actually help, or does it cascade?
                        // Might need a larger retry delay for 429 (ideally objectstore sends Retry-After header).
                        StatusCode::TOO_MANY_REQUESTS
                            | StatusCode::BAD_GATEWAY
                            | StatusCode::SERVICE_UNAVAILABLE
                            | StatusCode::GATEWAY_TIMEOUT
                            | StatusCode::INTERNAL_SERVER_ERROR
                    )
                )
        }
        _ => false,
    }
}

fn is_user_error(error: &(dyn std::error::Error + 'static)) -> bool {
    error.downcast_ref::<std::io::Error>().is_some_and(|error| {
        matches!(
            error.kind(),
            std::io::ErrorKind::FileTooLarge | std::io::ErrorKind::UnexpectedEof
        )
    })
}

/// Normalizes the content type of an attachment into an IANA media type.
///
/// Content types of attachments are arbitrary strings supplied by SDKs, and most SDKs default to
/// the generic `application/octet-stream`. Media type parameters such as `charset` are stripped,
/// and the type is guessed from the file name if it is missing, generic, or not a valid media
/// type. This matches how Sentry normalizes content types when it serves attachments.
fn normalize_content_type(raw: Option<&str>, filename: Option<&str>) -> Cow<'static, str> {
    let octet_stream = ContentType::OctetStream.as_str();

    // Parsing as a media type validates the content type and strips parameters such as `charset`.
    let declared = raw
        .and_then(|content_type| content_type.parse::<Mime>().ok())
        .map(|media_type| media_type.essence_str().to_ascii_lowercase())
        .filter(|essence| essence != octet_stream);

    match declared {
        Some(content_type) => Cow::Owned(content_type),
        None => filename
            .and_then(|filename| mime_guess::from_path(filename).first_raw())
            .unwrap_or(octet_stream)
            .into(),
    }
}

fn should_upload(item: &AttachmentItem) -> bool {
    item.stored_key().is_none() && !item.data().is_empty() && !item.is_attachment_ref()
}

fn drop_attachments(event: &mut Managed<Box<StoreEvent>>) {
    event.modify(|event, records| {
        let reason = Outcome::Invalid(DiscardReason::UploadFailed);
        let attachments = event
            .attachments
            .extract_if(.., |item| should_upload(item))
            .collect::<Vec<_>>();
        records.reject_err(reason, attachments);
    });
}

#[cfg(test)]
mod tests {
    use relay_event_schema::protocol::EventId;
    use relay_quotas::DataCategory;
    use relay_system::{Service, SimpleService};

    use crate::constants::DEFAULT_EVENT_RETENTION;
    use crate::managed::ManagedTestHandle;
    use crate::utils::{BoundedStream, MeteredStream};

    use super::*;

    #[tokio::test]
    async fn org_zero_rejected() {
        let service = ObjectstoreService::new(&test_config(), Some(Addr::dummy()))
            .unwrap()
            .unwrap();
        let addr = SimpleService::from_message_handler(service).start_detached();

        let stream = BoundedStream::new(
            MeteredStream::new(futures::stream::empty().boxed(), "test"),
            0,
            usize::MAX,
        );

        let result = addr
            .send(Stream {
                organization_id: OrganizationId::new(0),
                project_id: ProjectId::new(1),
                context: StreamContext::Oneshot {
                    byte_counter: stream.byte_counter(),
                    key: None,
                },
                retention: DEFAULT_EVENT_RETENTION,
                stream,
            })
            .await
            .unwrap();
        let err = result.unwrap_err();

        assert!(matches!(err.kind, ErrorKind::InvalidScoping));
    }

    #[tokio::test]
    async fn event_rejects_failed_attachments() {
        let (store, mut store_rx) = Addr::custom();
        let config = test_config();
        let service = ObjectstoreService::new(&config, Some(store))
            .unwrap()
            .unwrap();

        let (event, mut handle) = test_event();
        service.inner.handle_event(event).await;

        let Store::Event(event) = store_rx.try_recv().unwrap() else {
            panic!("expected event");
        };
        assert!(event.attachments.is_empty());
        event.accept(|_| ());

        handle.assert_outcome(
            &Outcome::Invalid(DiscardReason::UploadFailed),
            DataCategory::Attachment,
            5,
        );
        handle.assert_outcome(
            &Outcome::Invalid(DiscardReason::UploadFailed),
            DataCategory::AttachmentItem,
            1,
        );
    }

    #[tokio::test]
    async fn event_attachment_rejects() {
        let (store, mut store_rx) = Addr::custom();
        let config = test_config();
        let service = ObjectstoreService::new(&config, Some(store))
            .unwrap()
            .unwrap();

        let mut item = AttachmentItem::new();
        item.data_mut().set_payload(ContentType::Text, "hello");
        let quantities = item.quantities();
        let (attachment, mut handle) = Managed::for_test(StoreAttachment {
            event_id: EventId::new(),
            attachment: item,
            quantities,
            retention: 90,
        })
        .build();

        service.inner.handle_event_attachment(attachment).await;

        assert!(store_rx.try_recv().is_err());

        handle.assert_outcome(
            &Outcome::Invalid(DiscardReason::UploadFailed),
            DataCategory::Attachment,
            5,
        );
        handle.assert_outcome(
            &Outcome::Invalid(DiscardReason::UploadFailed),
            DataCategory::AttachmentItem,
            1,
        );
    }

    #[test]
    fn content_type_normalizes_declared() {
        assert_eq!(normalize_content_type(Some("Image/PNG"), None), "image/png");
        assert_eq!(
            normalize_content_type(Some("text/plain; charset=utf-8"), None),
            "text/plain"
        );
    }

    #[test]
    fn content_type_guessed_from_filename() {
        // Most SDKs send the generic octet stream, which is less specific than the file name.
        let declared = Some("application/octet-stream");
        assert_eq!(
            normalize_content_type(declared, Some("screenshot.png")),
            "image/png"
        );
        assert_eq!(normalize_content_type(None, Some("view.txt")), "text/plain");
    }

    #[test]
    fn content_type_falls_back_to_octet_stream() {
        assert_eq!(
            normalize_content_type(None, None),
            ContentType::OctetStream.as_str()
        );
        assert_eq!(
            normalize_content_type(None, Some("crash.unknown-extension")),
            ContentType::OctetStream.as_str()
        );
        // Content types are arbitrary strings from SDKs, invalid ones must not reach objectstore.
        assert_eq!(
            normalize_content_type(Some("not a media type"), Some("view.txt")),
            "text/plain"
        );
        assert_eq!(
            normalize_content_type(Some("image"), None),
            ContentType::OctetStream.as_str()
        );
    }

    fn test_event() -> (Managed<Box<StoreEvent>>, ManagedTestHandle) {
        let mut attachment = AttachmentItem::new();
        attachment
            .data_mut()
            .set_payload(ContentType::Text, "hello");

        Managed::for_test(Box::new(StoreEvent {
            event_category: DataCategory::Error,
            event: Default::default(),
            attachments: vec![attachment],
            user_reports: Vec::new(),
            retention_days: 90,
        }))
        .build()
    }

    fn test_config() -> ObjectstoreServiceConfig {
        ObjectstoreServiceConfig {
            objectstore_url: Some("http://objectstore".to_owned()),
            max_concurrent_requests: 1,
            max_backlog: 1,
            timeout: 1,
            stream_timeout: 1,
            retry_delay: 1.0,
            max_attempts: 1.try_into().unwrap(),
            auth: None,
        }
    }
}
