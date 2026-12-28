use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

/// Feature flags of graduated features are no longer sent by sentry, but Relay needs to insert them
/// for outdated downstream Relays that may still rely on the feature flag.
pub const GRADUATED_FEATURE_FLAGS: &[Feature] = &[
    Feature::UserReportV2Ingest,
    Feature::IngestUnsampledProfiles,
    Feature::DeprecatedProfiling,
    Feature::DeprecatedOtelTracesEndpoint,
    Feature::DeprecatedOtelLogsEndpoint,
    Feature::DeprecatedExtractSpansFromEvent,
    Feature::DeprecatedStandaloneSpanIngestion,
    Feature::DeprecatedSpanV2ExperimentalProcessing,
];

/// Features exposed by project config.
#[derive(Clone, Copy, Debug, Eq, PartialEq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Feature {
    /// Enables ingestion of Session Replays (Replay Recordings and Replay Events).
    ///
    /// Serialized as `organizations:session-replay`.
    #[serde(rename = "organizations:session-replay")]
    SessionReplay,
    /// Enables data scrubbing of replay recording payloads.
    ///
    /// Serialized as `organizations:session-replay-recording-scrubbing`.
    #[serde(rename = "organizations:session-replay-recording-scrubbing")]
    SessionReplayRecordingScrubbing,
    /// Disables select organizations from processing mobile replay events.
    ///
    /// Serialized as `organizations:session-replay-video-disabled`.
    #[serde(rename = "organizations:session-replay-video-disabled")]
    SessionReplayVideoDisabled,
    /// Enable Heroku log drain ingestion via the `/integration/heroku/logs` endpoint.
    ///
    /// Serialized as `organizations:relay-heroku-log-drain-endpoint`.
    #[serde(rename = "organizations:relay-heroku-log-drain-endpoint")]
    HerokuLogDrainEndpoint,
    /// Enable trace metric ingestion via the `/v1/metrics/` OTel endpoint.
    ///
    /// Serialized as `organizations:relay-otel-metrics-endpoint`.
    #[serde(rename = "organizations:relay-otel-metrics-endpoint")]
    OtelMetricsEndpoint,
    /// Enable playstation crash dump ingestion via the `/playstation/` endpoint.
    ///
    /// Serialized as `organizations:relay-playstation-ingestion`.
    #[serde(rename = "organizations:relay-playstation-ingestion")]
    PlaystationIngestion,
    /// Discard transactions in a spans-only world.
    ///
    /// Serialized as `projects:discard-transaction`.
    #[serde(rename = "projects:discard-transaction")]
    DiscardTransaction,
    /// Enable continuous profiling.
    ///
    /// Serialized as `organizations:continuous-profiling`.
    #[serde(rename = "organizations:continuous-profiling")]
    ContinuousProfiling,
    /// Enable Perfetto binary trace processing for continuous profiling.
    ///
    /// When enabled, compound profile chunk items with `content_type: "perfetto"` are
    /// expanded from binary Perfetto format into the Sample v2 JSON format.
    ///
    /// Serialized as `organizations:continuous-profiling-perfetto`.
    #[serde(rename = "organizations:continuous-profiling-perfetto")]
    ContinuousProfilingPerfetto,
    /// Enable log ingestion for our log product (this is not internal logging).
    ///
    /// Serialized as `organizations:ourlogs-ingestion`.
    #[serde(rename = "organizations:ourlogs-ingestion")]
    OurLogsIngestion,
    /// Enable trace metric ingestion for our trace metric product.
    ///
    /// Serialized as `organizations:tracemetrics-ingestion`.
    #[serde(rename = "organizations:tracemetrics-ingestion")]
    TraceMetricsIngestion,
    /// Enable browser report ingestion.
    ///
    /// Serialized as `organizations:browser-report-ingestion`.
    #[serde(rename = "organizations:browser-report-ingestion")]
    BrowserReportIngestion,
    /// Project-level opt-in for JSON attribute expansion, set via project settings.
    ///
    /// Serialized as `projects:relay-automatic-json-expansion`.
    #[serde(rename = "projects:relay-automatic-json-expansion")]
    ProjectAutomaticJsonExpansion,
    /// Enables data scrubbing of view hierarchy attachments.
    ///
    /// Serialized as `organizations:view-hierarchy-scrubbing`.
    #[serde(rename = "organizations:view-hierarchy-scrubbing")]
    ViewHierarchyScrubbing,
    /// Detect performance issues in the new standalone spans pipeline instead of on transactions.
    ///
    /// Serialized as `organizations:performance-issues-spans`.
    #[serde(rename = "organizations:performance-issues-spans")]
    PerformanceIssuesSpans,
    /// Enable the experimental Span Attachment subset of the Span V2 processing pipeline in Relay.
    ///
    /// Serialized as `projects:span-v2-attachment-processing`.
    #[serde(rename = "projects:span-v2-attachment-processing")]
    SpanV2AttachmentProcessing,
    /// Enable the experimental Trace Attachment pipeline in Relay.
    ///
    /// Serialized as `projects:trace-attachment-processing`.
    #[serde(rename = "projects:trace-attachment-processing")]
    TraceAttachmentProcessing,
    /// Enrich spans and errors with ASN data from the client IP address.
    ///
    /// Serialized as `projects:relay-client-asn-lookup`.
    #[serde(rename = "projects:relay-client-asn-lookup")]
    ClientAsnLookup,
    /// Upload non-prosperodmp playstation attachments via the upload endpoint.
    ///
    /// Serialized as `projects:relay-playstation-uploads`.
    #[serde(rename = "projects:relay-playstation-uploads")]
    PlaystationUploads,
    /// Add a stack trace from the Unreal crash context to crashes without a minidump.
    ///
    /// Serialized as `projects:relay-unreal-crash-context-stacktrace`.
    #[serde(rename = "projects:relay-unreal-crash-context-stacktrace")]
    UnrealCrashContextStacktrace,
    /// Stream minidumps to objectstore.
    ///
    /// Serialized as `projects:relay-minidump-uploads`.
    #[serde(rename = "projects:relay-minidump-uploads")]
    MinidumpUploads,
    /// Split an NVIDIA GPU crash dump (Aftermath `.nv-gpudmp` or CUDA `.nvcudmp`) off a
    /// minidump upload into its own event.
    ///
    /// Serialized as `organizations:gpu-crash-symbolication`.
    #[serde(rename = "organizations:gpu-crash-symbolication")]
    NvGpuCrashSplit,
    /// Enable resumable uploads to objectstore.
    ///
    /// Serialized as `projects:resumable-uploads`.
    #[serde(rename = "projects:resumable-uploads")]
    ResumableUpload,
    /// Enable Sessions v2 ingestion.
    ///
    /// Writes one `TRACE_ITEM_TYPE_USER_SESSION` item per session update, keeps the session
    /// `attributes`, and sets `session_id` on logs, spans and trace metrics.
    ///
    /// Serialized as `organizations:sessions-v2-ingest`.
    #[serde(rename = "organizations:sessions-v2-ingest")]
    SessionsV2Ingest,

    // Deprecated features. Keep these after all in-use features.
    /// This feature has graduated and is hard-coded for external Relays.
    ///
    /// Serialized as `projects:profiling-ingest-unsampled-profiles`.
    #[doc(hidden)]
    #[serde(rename = "projects:profiling-ingest-unsampled-profiles")]
    IngestUnsampledProfiles,
    /// This feature has graduated and is hard-coded for external Relays.
    ///
    /// Serialized as `organizations:user-feedback-ingest`.
    #[doc(hidden)]
    #[serde(rename = "organizations:user-feedback-ingest")]
    UserReportV2Ingest,
    /// Enables OTLP spans to use the Span V2 processing pipeline in Relay.
    ///
    /// This is now the default behaviour of Relay.
    ///
    /// Serialized as `organizations:span-v2-otlp-processing`.
    #[doc(hidden)]
    #[serde(rename = "organizations:span-v2-otlp-processing")]
    DeprecatedSpanV2OtlpProcessing,
    /// This feature has been deprecated and is kept for external Relays.
    ///
    /// Serialized as `projects:span-metrics-extraction`.
    #[doc(hidden)]
    #[serde(rename = "projects:span-metrics-extraction")]
    DeprecatedExtractCommonSpanMetricsFromEvent,
    /// This feature has been deprecated and is kept for external Relays.
    ///
    /// Serialized as `projects:span-metrics-extraction-addons`.
    #[doc(hidden)]
    #[serde(rename = "projects:span-metrics-extraction-addons")]
    DeprecatedExtractAddonsSpanMetricsFromEvent,
    /// This feature has graduated and is hard-coded for external Relays.
    ///
    /// Serialized as `organizations:indexed-spans-extraction`.
    #[doc(hidden)]
    #[serde(rename = "organizations:indexed-spans-extraction")]
    DeprecatedExtractSpansFromEvent,
    /// Enable standalone span ingestion via the `/traces/` OTel endpoint.
    ///
    /// This feature has graduated and is hard-coded for external Relays.
    ///
    /// Serialized as `organizations:relay-otlp-traces-endpoint`.
    #[doc(hidden)]
    #[serde(rename = "organizations:relay-otlp-traces-endpoint")]
    DeprecatedOtelTracesEndpoint,
    /// Enable logs ingestion via the `/logs/` OTel endpoint.
    ///
    /// This feature has graduated and is hard-coded for external Relays.
    ///
    /// Serialized as `organizations:relay-otel-logs-endpoint`.
    #[doc(hidden)]
    #[serde(rename = "organizations:relay-otel-logs-endpoint")]
    DeprecatedOtelLogsEndpoint,
    /// Enable standalone span ingestion.
    ///
    /// This feature has graduated and is hard-coded for external Relays.
    ///
    /// Serialized as `organizations:standalone-span-ingestion`.
    #[doc(hidden)]
    #[serde(rename = "organizations:standalone-span-ingestion")]
    DeprecatedStandaloneSpanIngestion,
    /// Enable processing profiles.
    ///
    /// This feature has graduated and is hard-coded for external Relays.
    ///
    /// Serialized as `organizations:profiling`.
    #[doc(hidden)]
    #[serde(rename = "organizations:profiling")]
    DeprecatedProfiling,
    /// Enables the experimental Span V2 processing pipeline in Relay.
    ///
    /// This feature has graduated.
    ///
    /// Serialized as `projects:span-v2-experimental-processing`.
    #[doc(hidden)]
    #[serde(rename = "projects:span-v2-experimental-processing")]
    DeprecatedSpanV2ExperimentalProcessing,

    /// Forward compatibility.
    #[doc(hidden)]
    #[serde(other)]
    Unknown,
}

/// A set of [`Feature`]s.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct FeatureSet(pub BTreeSet<Feature>);

impl FeatureSet {
    /// Returns `true` if the set of features is empty.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Returns `true` if the given feature is in the set.
    pub fn has(&self, feature: Feature) -> bool {
        self.0.contains(&feature)
    }
}

impl FromIterator<Feature> for FeatureSet {
    fn from_iter<T: IntoIterator<Item = Feature>>(iter: T) -> Self {
        Self(BTreeSet::from_iter(iter))
    }
}

impl<'de> Deserialize<'de> for FeatureSet {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let mut set = BTreeSet::<Feature>::deserialize(deserializer)?;
        set.remove(&Feature::Unknown);
        Ok(Self(set))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let features: FeatureSet =
            serde_json::from_str(r#"["organizations:session-replay", "foo"]"#).unwrap();
        assert_eq!(
            &features,
            &FeatureSet(BTreeSet::from([Feature::SessionReplay]))
        );
        assert_eq!(
            serde_json::to_string(&features).unwrap(),
            r#"["organizations:session-replay"]"#
        );
    }

    #[test]
    fn test_continuous_profiling_perfetto_serde() {
        // Verify the serialized name matches what Sentry's backend sends.
        let serialized = serde_json::to_string(&Feature::ContinuousProfilingPerfetto).unwrap();
        assert_eq!(
            serialized,
            r#""organizations:continuous-profiling-perfetto""#
        );

        let deserialized: Feature =
            serde_json::from_str(r#""organizations:continuous-profiling-perfetto""#).unwrap();
        assert_eq!(deserialized, Feature::ContinuousProfilingPerfetto);
    }
}
