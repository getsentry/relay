//! Cross-Origin-Opener-Policy (COOP) violation reports.
//!
//! See <https://html.spec.whatwg.org/multipage/browsers.html#reporting>.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::{Disposition, SourceFile};

/// The kind of COOP violation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReportType {
    /// A navigation to the COOP page loaded it in a new browsing context group.
    NavigationToResponse,
    /// A navigation away from the COOP page loaded the next page in a new browsing context group.
    NavigationFromResponse,
    /// The COOP page accessed its opener.
    AccessFromCoopPageToOpener,
    /// The COOP page accessed a window it opened.
    AccessFromCoopPageToOpenee,
    /// The COOP page accessed another window.
    AccessFromCoopPageToOther,
    /// The opener accessed the COOP page.
    AccessToCoopPageFromOpener,
    /// A window opened by the COOP page accessed it.
    AccessToCoopPageFromOpenee,
    /// Another window accessed the COOP page.
    AccessToCoopPageFromOther,
    /// A report type unknown to Relay.
    #[serde(untagged)]
    Unknown(String),
}

impl fmt::Display for ReportType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReportType::NavigationToResponse => f.write_str("navigation-to-response"),
            ReportType::NavigationFromResponse => f.write_str("navigation-from-response"),
            ReportType::AccessFromCoopPageToOpener => {
                f.write_str("access-from-coop-page-to-opener")
            }
            ReportType::AccessFromCoopPageToOpenee => {
                f.write_str("access-from-coop-page-to-openee")
            }
            ReportType::AccessFromCoopPageToOther => f.write_str("access-from-coop-page-to-other"),
            ReportType::AccessToCoopPageFromOpener => {
                f.write_str("access-to-coop-page-from-opener")
            }
            ReportType::AccessToCoopPageFromOpenee => {
                f.write_str("access-to-coop-page-from-openee")
            }
            ReportType::AccessToCoopPageFromOther => f.write_str("access-to-coop-page-from-other"),
            ReportType::Unknown(ty) => f.write_str(ty),
        }
    }
}

/// The body of a COOP violation report.
///
/// Browsers name some fields differently than the spec, both names are accepted.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Body {
    /// The kind of violation, for example `navigation-to-response` or
    /// `access-from-coop-page-to-openee`.
    #[serde(rename = "type")]
    pub ty: ReportType,
    /// Whether the policy was enforced or only reported.
    pub disposition: Disposition,
    /// The policy that caused the report, for example `same-origin`.
    pub effective_policy: String,
    /// The window property that was accessed, for access reports.
    pub property: Option<String>,
    /// The URL of the previous document, for navigations to a COOP page.
    #[serde(rename = "previousResponseURL")]
    pub previous_response_url: Option<String>,
    /// The URL of the next document, for navigations away from a COOP page.
    #[serde(rename = "nextResponseURL")]
    pub next_response_url: Option<String>,
    /// The URL of the opener window, for access reports.
    #[serde(rename = "openerURL")]
    pub opener_url: Option<String>,
    /// The URL of the opened window, for access reports.
    #[serde(rename = "openeeURL", alias = "openedWindowURL")]
    pub openee_url: Option<String>,
    /// The initial URL of the opened window, for access reports.
    #[serde(rename = "initialPopupURL", alias = "openedWindowInitialURL")]
    pub initial_popup_url: Option<String>,
    /// The URL of another window, for access reports.
    #[serde(rename = "otherDocumentURL", alias = "otherURL")]
    pub other_document_url: Option<String>,
    /// The referrer of the document.
    pub referrer: Option<String>,
    /// The script location that caused an access report.
    #[serde(flatten)]
    pub source_file: Option<SourceFile>,
}
