#[cfg(feature = "processing")]
use std::time::Duration;

include!(concat!(env!("OUT_DIR"), "/constants.gen.rs"));

/// Name of the custom tag in the crash user data for Sentry event payloads.
pub const SENTRY_CRASH_PAYLOAD_KEY: &str = "__sentry";

/// Name of the custom tag in the crash user data for the session update of the crashed session.
#[cfg(all(sentry, feature = "processing"))]
pub const SENTRY_SESSION_PAYLOAD_KEY: &str = "__sentry_session";

/// Name of the event attachment.
///
/// This is a special attachment that can contain a sentry event payload encoded as message pack.
pub const ITEM_NAME_EVENT: &str = "__sentry-event";

/// Name of the breadcrumb attachment (1).
///
/// This is a special attachment that can contain breadcrumbs encoded as message pack. There can be
/// two attachments that the SDK may use as swappable buffers. Both attachments will be merged and
/// truncated to the maxmimum number of allowed attachments.
pub const ITEM_NAME_BREADCRUMBS1: &str = "__sentry-breadcrumb1";

/// Name of the breadcrumb attachment (2).
///
/// This is a special attachment that can contain breadcrumbs encoded as message pack. There can be
/// two attachments that the SDK may use as swappable buffers. Both attachments will be merged and
/// truncated to the maxmimum number of allowed attachments.
pub const ITEM_NAME_BREADCRUMBS2: &str = "__sentry-breadcrumb2";

/// The field name of a view hierarchy file in the multipart form-data uploads and unreal crashes.
///
/// It matches the expected file name of the view hierarchy, as outlined in RFC#33
/// <https://github.com/getsentry/rfcs/blob/main/text/0033-view-hierarchy.md>
pub const ATTACHMENT_VIEW_HIERARCHY_FIELD_NAME: &str = "view-hierarchy.json";

/// Suffix identifying Nvidia GPU dumps in crash reports.
///
/// Used in cases where Relay needs to infer the attachment type from a file or field name.
pub const ATTACHMENT_NV_GPUDUMP_SUFFIX: &str = ".nv-gpudmp";
/// Suffix identifying Nvidia CUDA GPU core dumps in crash reports.
///
/// Used in cases where Relay needs to infer the attachment type from a file or field name.
pub const ATTACHMENT_NV_CUDA_DUMP_SUFFIX: &str = ".nvcudmp";
/// Suffix identifying gzipped Nvidia CUDA GPU core dumps in crash reports.
///
/// Relay forwards the dump as is, it is decompressed when it is symbolicated.
pub const ATTACHMENT_NV_CUDA_DUMP_GZ_SUFFIX: &str = ".nvcudmp.gz";
/// Suffix identifying Nvidia GPU shader debug information companions in crash reports.
///
/// Used in cases where Relay needs to infer the attachment type from a file or field name.
pub const ATTACHMENT_NV_DBG_SUFFIX: &str = ".nvdbg";
/// Suffix identifying compiled shader objects (DXBC/DXIL binaries) in crash reports.
///
/// Used in cases where Relay needs to infer the attachment type from a file or field name.
pub const ATTACHMENT_CSO_SUFFIX: &str = ".cso";

/// Envelope header used to store the UE4 user id.
pub const UNREAL_USER_HEADER: &str = "unreal_user_id";

/// The default retention for events if the server does not specify a value in project
/// configurations.
pub const DEFAULT_EVENT_RETENTION: u16 = 90;

/// Maximum amount of items in an envelope will be parsed.
///
/// No valid envelope should ever contain more items than specified here.
pub const MAX_ENVELOPE_ITEMS: usize = 500;

/// Maximum size of an envelope's headers (in bytes).
pub const MAX_ENVELOPE_HEADER_SIZE: usize = 7 * 1024 * 1024;

/// Maximum size of an item's headers (in bytes).
pub const MAX_ITEM_HEADER_SIZE: usize = 10 * 1024;

/// Maximum size of JSON request bodies.
pub const MAX_JSON_SIZE: usize = 262_144;

/// The default client used for check ins whenever the incoming request has no client set.
pub const DEFAULT_CHECK_IN_CLIENT: &str = "relay-http";

/// The default retention for attachment, which defaults to 30 days currently.
#[cfg(feature = "processing")]
pub const DEFAULT_ATTACHMENT_RETENTION: Duration = Duration::from_hours(24 * 30);

/// Magic number at the start of an item bundle payload (`event.item_bundle` attachments).
pub const ITEM_BUNDLE_MAGIC: &[u8] = b"sntr";

/// Header for communicating the uncompressed content length.
///
/// Sentry-specific extension to the TUS upload protocol, needed since `Content-Length` refers to
/// the compressed size on the wire.
pub const X_DECODED_CONTENT_LENGTH: &str = "X-Decoded-Content-Length";
