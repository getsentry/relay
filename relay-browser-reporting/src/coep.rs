//! Cross-Origin-Embedder-Policy (COEP) violation reports.
//!
//! See <https://html.spec.whatwg.org/multipage/browsers.html#coep-report-type>.

use serde::{Deserialize, Serialize};

use crate::Disposition;

/// The body of a COEP violation report.
///
/// See <https://fetch.spec.whatwg.org/#queue-a-cross-origin-embedder-policy-corp-violation-report>
/// and <https://html.spec.whatwg.org/multipage/browsers.html#queue-a-cross-origin-embedder-policy-inheritance-violation>.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Body {
    /// The kind of violation: `corp`, `navigation` or `worker initialization`.
    #[serde(rename = "type")]
    pub ty: String,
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
