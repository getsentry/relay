//! Cross-Origin-Embedder-Policy (COEP) violation reports.
//!
//! See <https://html.spec.whatwg.org/multipage/browsers.html#coep-report-type>.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::Disposition;

/// The kind of COEP violation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReportType {
    /// A response was blocked by its Cross-Origin-Resource-Policy.
    #[serde(rename = "corp")]
    Corp,
    /// A frame was blocked because its document has no compatible embedder policy.
    #[serde(rename = "navigation")]
    Navigation,
    /// A worker was blocked because its script has no compatible embedder policy.
    #[serde(rename = "worker initialization")]
    WorkerInitialization,
    /// A report type unknown to Relay.
    #[serde(untagged)]
    Unknown(String),
}

impl fmt::Display for ReportType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReportType::Corp => f.write_str("corp"),
            ReportType::Navigation => f.write_str("navigation"),
            ReportType::WorkerInitialization => f.write_str("worker initialization"),
            ReportType::Unknown(ty) => f.write_str(ty),
        }
    }
}

/// The body of a COEP violation report.
///
/// See <https://fetch.spec.whatwg.org/#queue-a-cross-origin-embedder-policy-corp-violation-report>
/// and <https://html.spec.whatwg.org/multipage/browsers.html#queue-a-cross-origin-embedder-policy-inheritance-violation>.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Body {
    /// The kind of violation.
    #[serde(rename = "type")]
    pub ty: ReportType,
    /// The URL of the blocked resource.
    #[serde(rename = "blockedURL")]
    pub blocked_url: String,
    /// The request's destination, for `corp` violations.
    ///
    /// See <https://fetch.spec.whatwg.org/#destination-type>.
    pub destination: Option<String>,
    /// Whether the policy was enforced or only reported.
    pub disposition: Disposition,
}
