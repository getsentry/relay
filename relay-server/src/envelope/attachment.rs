use std::fmt;

/// The type of an event attachment.
///
/// These item types must align with the Sentry processing pipeline.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Default)]
pub enum AttachmentType {
    /// A regular attachment without special meaning.
    #[default]
    Attachment,

    /// A minidump crash report (binary data).
    Minidump,

    /// An apple crash report (text data).
    AppleCrashReport,

    /// A msgpack-encoded event payload submitted as part of multipart uploads.
    ///
    /// This attachment is processed by Relay immediately and never forwarded or persisted.
    EventPayload,

    /// A msgpack-encoded list of payloads.
    ///
    /// There can be two attachments that the SDK may use as swappable buffers. Both attachments
    /// will be merged and truncated to the maxmimum number of allowed attachments.
    ///
    /// This attachment is processed by Relay immediately and never forwarded or persisted.
    Breadcrumbs,

    // A prosperodump crash report (binary data)
    Prosperodump,

    /// A bundle of items packed into a single attachment.
    ///
    /// See `item_bundle.md` for the format.
    ItemBundle,

    /// This is a binary attachment present in Unreal 4 events containing event context information.
    ///
    /// This can be deserialized using the `symbolic` crate see
    /// [`symbolic_unreal::Unreal4Context`].
    ///
    /// [`symbolic_unreal::Unreal4Context`]: https://docs.rs/symbolic/*/symbolic/unreal/struct.Unreal4Context.html
    UnrealContext,

    /// This is a binary attachment present in Unreal 4 events containing event Logs.
    ///
    /// This can be deserialized using the `symbolic` crate see
    /// [`symbolic_unreal::Unreal4LogEntry`].
    ///
    /// [`symbolic_unreal::Unreal4LogEntry`]: https://docs.rs/symbolic/*/symbolic/unreal/struct.Unreal4LogEntry.html
    UnrealLogs,

    /// An application UI view hierarchy (json payload).
    ViewHierarchy,

    /// Aggregated caller-to-callee trees with a shared profiling frame table (json payload).
    Flamegraph,

    /// An NVIDIA Aftermath GPU crash dump (`.nv-gpudmp`).
    NvGpuDump,

    /// NVIDIA Aftermath shader debug info (`.nvdbg`) accompanying an [`Self::NvGpuDump`].
    NvShaderDebug,

    /// A compiled shader object (`.cso`) accompanying an [`Self::NvGpuDump`].
    CompiledShader,

    /// An NVIDIA CUDA GPU core dump (`.nvcudmp`).
    NvCudaDump,
}

impl AttachmentType {
    /// Whether this is a GPU crash dump.
    pub fn is_gpu_dump(self) -> bool {
        matches!(self, Self::NvGpuDump | Self::NvCudaDump)
    }
}

impl fmt::Display for AttachmentType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AttachmentType::Attachment => write!(f, "event.attachment"),
            AttachmentType::Minidump => write!(f, "event.minidump"),
            AttachmentType::AppleCrashReport => write!(f, "event.applecrashreport"),
            AttachmentType::EventPayload => write!(f, "event.payload"),
            AttachmentType::Prosperodump => write!(f, "playstation.prosperodump"),
            AttachmentType::Breadcrumbs => write!(f, "event.breadcrumbs"),
            AttachmentType::ItemBundle => write!(f, "event.item_bundle"),
            AttachmentType::UnrealContext => write!(f, "unreal.context"),
            AttachmentType::UnrealLogs => write!(f, "unreal.logs"),
            AttachmentType::ViewHierarchy => write!(f, "event.view_hierarchy"),
            AttachmentType::Flamegraph => write!(f, "event.flamegraph"),
            AttachmentType::NvGpuDump => write!(f, "event.nv_gpudmp"),
            AttachmentType::NvShaderDebug => write!(f, "event.nv_shader_debug"),
            AttachmentType::CompiledShader => write!(f, "event.compiled_shader"),
            AttachmentType::NvCudaDump => write!(f, "event.nv_cudmp"),
        }
    }
}

/// Represents the payload of an [attachment placeholder item](
/// https://develop.sentry.dev/sdk/telemetry/attachments/#attachment-placeholder-item).
#[derive(serde::Serialize, serde::Deserialize)]
pub struct AttachmentPlaceholder<'a> {
    #[serde(borrow)]
    pub location: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
}

#[derive(Debug)]
pub struct UnknownAttachmentType;

impl std::str::FromStr for AttachmentType {
    type Err = UnknownAttachmentType;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(match s {
            "event.attachment" => AttachmentType::Attachment,
            "event.minidump" => AttachmentType::Minidump,
            "event.applecrashreport" => AttachmentType::AppleCrashReport,
            "event.payload" => AttachmentType::EventPayload,
            "playstation.prosperodump" => AttachmentType::Prosperodump,
            "event.item_bundle" => AttachmentType::ItemBundle,
            "event.breadcrumbs" => AttachmentType::Breadcrumbs,
            "event.view_hierarchy" => AttachmentType::ViewHierarchy,
            "event.flamegraph" => AttachmentType::Flamegraph,
            "unreal.context" => AttachmentType::UnrealContext,
            "unreal.logs" => AttachmentType::UnrealLogs,
            "event.nv_gpudmp" => AttachmentType::NvGpuDump,
            "event.nv_shader_debug" => AttachmentType::NvShaderDebug,
            "event.compiled_shader" => AttachmentType::CompiledShader,
            "event.nv_cudmp" => AttachmentType::NvCudaDump,
            _ => return Err(UnknownAttachmentType),
        })
    }
}

relay_common::impl_str_serde!(
    AttachmentType,
    "an attachment type (see sentry develop docs)"
);
