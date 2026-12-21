use std::borrow::Cow;

use chrono::{DateTime, Duration, Utc};

use relay_browser_reporting::{BrowserReport, BrowserReportBody};
use relay_conventions::attributes::*;
use relay_event_schema::protocol::{Attributes, OurLog, Timestamp, TraceId};
use relay_protocol::Annotated;

use url::Url;

macro_rules! add_attribute {
    ($attrs:ident, $name:ident, $value:expr) => {{
        $attrs.insert($name.to_owned(), $value);
    }};
}

macro_rules! add_string_attribute {
    ($attrs:ident, $name:ident, $value:expr) => {{
        let val = $value.to_string();
        if !val.is_empty() {
            $attrs.insert($name.to_owned(), val);
        }
    }};
}

mod coep;
mod coop;
mod csp;
mod integrity;
mod nel;

/// Attributes used in converting browser reports to logs.
///
/// This module is temporary while this project is under development.
/// As part of INGEST-1350, the attributes will be integrated into `sentry-conventions` once
/// they've been nailed down.
mod attributes {
    // Analogous to, and should subsume, `INTEGRITY__BLOCKED_URL`.
    pub const BROWSER__REPORT__BLOCKED_URL: &str = "browser.report.blocked_url";
    // Analogous to, and should subsume, `INTEGRITY__DOCUMENT_URL`.
    // This might be redundant with the URL on reports.
    pub const BROWSER__REPORT__DOCUMENT_URL: &str = "browser.report.document_url";
    // Analogous to, and should subsume, `NEL__REPORT_ONLY`. CSP reports strictly speaking don't
    // have a field for this, they have "disposition" of `enforce` or `report`
    // instead.
    pub const BROWSER__REPORT__REPORT_ONLY: &str = "browser.report.report_only";
    pub const BROWSER__REPORT__CSP__EFFECTIVE_DIRECTIVE: &str =
        "browser.report.csp.effective_directive";
    pub const BROWSER__REPORT__CSP__ORIGINAL_POLICY: &str = "browser.report.csp.original_policy";
    pub const BROWSER__REPORT__CSP__SAMPLE: &str = "browser.report.csp.sample";
    // Analogous to `CODE__LINE__NUMBER` (doesn't exist yet).
    pub const CODE__COLUMN__NUMBER: &str = "code.column.number";
    pub const BROWSER__REPORT__COOP__TYPE: &str = "browser.report.coop.type";
    pub const BROWSER__REPORT__COOP__EFFECTIVE_POLICY: &str =
        "browser.report.coop.effective_policy";
    pub const BROWSER__REPORT__COOP__PROPERTY: &str = "browser.report.coop.property";
    pub const BROWSER__REPORT__COOP__PREVIOUS_RESPONSE_URL: &str =
        "browser.report.coop.previous_response_url";
    pub const BROWSER__REPORT__COOP__NEXT_RESPONSE_URL: &str =
        "browser.report.coop.next_response_url";
    pub const BROWSER__REPORT__COOP__OPENER_URL: &str = "browser.report.coop.opener_url";
    pub const BROWSER__REPORT__COOP__OPENEE_URL: &str = "browser.report.coop.openee_url";
    pub const BROWSER__REPORT__COOP__INITIAL_POPUP_URL: &str =
        "browser.report.coop.initial_popup_url";
    pub const BROWSER__REPORT__COOP__OTHER_DOCUMENT_URL: &str =
        "browser.report.coop.other_document_url";
    pub const BROWSER__REPORT__DESTINATION: &str = "browser.report.destination";
    pub const BROWSER__REPORT__COEP__TYPE: &str = "browser.report.coep.type";
}

/// Extracts the domain or IP address from a server address string.
///
/// e.g. 123.123.123.123 -> 123.123.123.123
/// e.g. https://example.com/foo?bar=1 -> example.com
/// e.g. http://localhost:8080/foo?bar=1 -> localhost
/// e.g. http://\[::1\]:8080/foo -> \[::1\]
#[allow(rustdoc::bare_urls)]
fn extract_server_address(server_address: &str) -> String {
    // Try to parse as URL and extract host
    if let Ok(url) = Url::parse(server_address)
        && let Some(host) = url.host_str()
    {
        return host.to_owned();
    }
    // Fallback: URL parsing failed or no host found, return original
    server_address.to_owned()
}

/// Creates a [`OurLog`] from the provided [`BrowserReport`].
pub fn browser_report_to_sentry_log(
    report: BrowserReport,
    received_at: DateTime<Utc>,
    release: Option<&str>,
    environment: Option<&str>,
) -> Option<OurLog> {
    create_log_with_trace_id(report, received_at, release, environment, None)
}

/// Creates a [`OurLog`] from the provided [`BrowserReport`] with an optional trace ID.
/// If trace_id is `None`, a random one will be generated.
fn create_log_with_trace_id(
    report: BrowserReport,
    received_at: DateTime<Utc>,
    release: Option<&str>,
    environment: Option<&str>,
    trace_id: Option<TraceId>,
) -> Option<OurLog> {
    let BrowserReport {
        age,
        url,
        user_agent,
        body,
    } = report;

    let timestamp = Duration::try_milliseconds(age as i64)
        .and_then(|age| received_at.checked_sub_signed(age))
        .unwrap_or(received_at);

    let mut attributes: Attributes = Default::default();

    add_string_attribute!(attributes, SENTRY__ORIGIN, "auto.http.browser_report");
    add_string_attribute!(attributes, BROWSER__REPORT__TYPE, body.report_type());
    if let Some(user_agent) = user_agent {
        add_string_attribute!(attributes, USER_AGENT__ORIGINAL, user_agent);
    }
    add_string_attribute!(attributes, URL__DOMAIN, extract_server_address(&url));
    add_string_attribute!(attributes, URL__FULL, url);
    if let Some(release) = release {
        add_string_attribute!(attributes, SENTRY__RELEASE, release);
    }
    if let Some(environment) = environment {
        add_string_attribute!(attributes, SENTRY__ENVIRONMENT, environment);
    }

    let log = match body {
        BrowserReportBody::NetworkError(body) => nel::create_log_from_nel_body(body, attributes),
        BrowserReportBody::IntegrityViolation(body) => {
            integrity::create_log_from_integrity_body(body, attributes)
        }
        BrowserReportBody::CspViolation(body) => csp::create_log_from_csp_body(body, attributes),
        BrowserReportBody::Coop(body) => coop::create_log_from_coop_body(body, attributes),
        BrowserReportBody::Coep(body) => coep::create_log_from_coep_body(body, attributes),
        BrowserReportBody::Unsupported => return None,
    };

    Some(OurLog {
        timestamp: Annotated::new(Timestamp::from(timestamp)),
        trace_id: Annotated::new(trace_id.unwrap_or_else(TraceId::random)),
        ..log
    })
}

fn scheme_uses_host(scheme: &str) -> bool {
    // List of schemes with host (netloc) from Python's urlunsplit:
    // see <https://github.com/python/cpython/blob/1eac437e8da106a626efffe9fce1cb47dbf5be35/Lib/urllib/parse.py#L51>
    //
    // Only modification: "" is set to false, since there is a separate check in the urlunsplit
    // implementation that omits the leading "//" in that case.
    matches!(
        scheme,
        "ftp"
            | "http"
            | "gopher"
            | "nntp"
            | "telnet"
            | "imap"
            | "wais"
            | "file"
            | "mms"
            | "https"
            | "shttp"
            | "snews"
            | "prospero"
            | "rtsp"
            | "rtspu"
            | "rsync"
            | "svn"
            | "svn+ssh"
            | "sftp"
            | "nfs"
            | "git"
            | "git+ssh"
            | "ws"
            | "wss"
    )
}

/// Mimicks Python's urlunsplit with all its quirks.
fn unsplit_url(scheme: &str, host: &str) -> String {
    if !host.is_empty() || scheme_uses_host(scheme) {
        format!("{scheme}://{host}")
    } else if !scheme.is_empty() {
        format!("{scheme}:{host}")
    } else {
        String::new()
    }
}

fn url_for_message(value: &str) -> Cow<'_, str> {
    // A lot of these values get reported as literally just the scheme (see
    // <https://w3c.github.io/webappsec-csp/#strip-url-for-use-in-reports>). So a value like 'data'
    // or 'blob', which are valid schemes, just not a uri. So we want to normalize it into a
    // URL.

    if !value.contains(':') {
        return Cow::Owned(unsplit_url(value, ""));
    }

    let url = match Url::parse(value) {
        Ok(url) => url,
        Err(_) => return Cow::Borrowed(value),
    };

    let normalized = match url.scheme() {
        "http" | "https" => Cow::Borrowed(url.host_str().unwrap_or_default()),
        scheme => Cow::Owned(unsplit_url(scheme, url.host_str().unwrap_or_default())),
    };

    Cow::Owned(match url.port() {
        Some(port) => format!("{normalized}:{port}"),
        None => normalized.into_owned(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{DateTime, Utc};
    use relay_protocol::{Annotated, assert_annotated_snapshot};

    #[test]
    fn test_nel_application() {
        let received_at = DateTime::parse_from_rfc3339("2021-04-26T08:00:05+00:00")
            .unwrap()
            .with_timezone(&Utc);

        let report: BrowserReport = serde_json::from_str(
            r#"{
                "age": 5000,
                "type": "network-error",
                "url": "https://example.com/api",
                "user_agent": "Mozilla/5.0",
                "body": {
                    "type": "http.error",
                    "elapsed_time": 1000,
                    "phase": "application",
                    "method": "GET",
                    "protocol": "http/1.1",
                    "referrer": "https://example.com/referer",
                    "server_ip": "192.168.1.1",
                    "status_code": 500,
                    "sampling_fraction": 1.0,
                    "request_headers": {"Accept-Language": ["de-DE"]},
                    "response_headers": {"X-Served-By": ["cache-fra-1", "cache-fra-2"]}
                }
        }"#,
        )
        .unwrap();

        let trace_id: TraceId = "de4e189601a342c6bee991645300852e".parse().unwrap();
        let log =
            create_log_with_trace_id(report, received_at, None, None, Some(trace_id)).unwrap();

        assert_annotated_snapshot!(&Annotated::new(log), @r#"
        {
          "timestamp": 1619424000.0,
          "trace_id": "de4e189601a342c6bee991645300852e",
          "level": "warn",
          "body": "The user agent successfully received a response, but it had a 500 status code",
          "attributes": {
            "browser.report.type": {
              "type": "string",
              "value": "network-error"
            },
            "http.request.duration": {
              "type": "integer",
              "value": 1000
            },
            "http.request.header.accept-language": {
              "type": "array",
              "value": [
                "de-DE"
              ]
            },
            "http.request.header.referer": {
              "type": "array",
              "value": [
                "https://example.com/referer"
              ]
            },
            "http.request.method": {
              "type": "string",
              "value": "GET"
            },
            "http.response.header.x-served-by": {
              "type": "array",
              "value": [
                "cache-fra-1",
                "cache-fra-2"
              ]
            },
            "http.response.status_code": {
              "type": "integer",
              "value": 500
            },
            "nel.phase": {
              "type": "string",
              "value": "application"
            },
            "nel.referrer": {
              "type": "string",
              "value": "https://example.com/referer"
            },
            "nel.sampling_fraction": {
              "type": "double",
              "value": 1.0
            },
            "nel.type": {
              "type": "string",
              "value": "http.error"
            },
            "network.protocol.name": {
              "type": "string",
              "value": "http"
            },
            "network.protocol.version": {
              "type": "string",
              "value": "1.1"
            },
            "sentry.origin": {
              "type": "string",
              "value": "auto.http.browser_report"
            },
            "server.address": {
              "type": "string",
              "value": "192.168.1.1"
            },
            "url.domain": {
              "type": "string",
              "value": "example.com"
            },
            "url.full": {
              "type": "string",
              "value": "https://example.com/api"
            },
            "user_agent.original": {
              "type": "string",
              "value": "Mozilla/5.0"
            }
          }
        }
        "#);
    }

    #[test]
    fn test_nel_dns() {
        let received_at = DateTime::parse_from_rfc3339("2021-04-26T08:00:05+00:00")
            .unwrap()
            .with_timezone(&Utc);

        let report: BrowserReport = serde_json::from_str(
            r#"{
                "age": 1000,
                "type": "network-error",
                "url": "https://api.example.com/v1/users",
                "user_agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)",
                "body": {
                    "type": "dns.unreachable",
                    "elapsed_time": 2000,
                    "phase": "dns",
                    "sampling_fraction": 0.5
                }
            }"#,
        )
        .unwrap();

        let trace_id: TraceId = "825d2fca3bcd40d390a0b39fe7102e90".parse().unwrap();
        let log =
            create_log_with_trace_id(report, received_at, None, None, Some(trace_id)).unwrap();

        assert_annotated_snapshot!(
            &Annotated::new(log),
            @r#"
        {
          "timestamp": 1619424004.0,
          "trace_id": "825d2fca3bcd40d390a0b39fe7102e90",
          "level": "warn",
          "body": "DNS server is unreachable",
          "attributes": {
            "browser.report.type": {
              "type": "string",
              "value": "network-error"
            },
            "http.request.duration": {
              "type": "integer",
              "value": 2000
            },
            "nel.phase": {
              "type": "string",
              "value": "dns"
            },
            "nel.sampling_fraction": {
              "type": "double",
              "value": 0.5
            },
            "nel.type": {
              "type": "string",
              "value": "dns.unreachable"
            },
            "sentry.origin": {
              "type": "string",
              "value": "auto.http.browser_report"
            },
            "url.domain": {
              "type": "string",
              "value": "api.example.com"
            },
            "url.full": {
              "type": "string",
              "value": "https://api.example.com/v1/users"
            },
            "user_agent.original": {
              "type": "string",
              "value": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)"
            }
          }
        }
        "#
        );
    }

    #[test]
    fn test_integrity_block() {
        let received_at = DateTime::parse_from_rfc3339("2026-10-06T12:00:05+00:00")
            .unwrap()
            .with_timezone(&Utc);

        let report: BrowserReport = serde_json::from_str(
            r#"{
                "age": 5000,
                "type": "integrity-violation",
                "url": "https://example.com/index.html",
                "user_agent": "Mozilla/5.0",
                "body": {
                    "documentURL": "https://example.com/index.html",
                    "blockedURL": "https://cdn.example/app.js?access_token=8f3a2b1c9d",
                    "destination": "script",
                    "reportOnly": false
                }
        }"#,
        )
        .unwrap();

        let trace_id: TraceId = "de4e189601a342c6bee991645300852e".parse().unwrap();
        let log =
            create_log_with_trace_id(report, received_at, None, None, Some(trace_id)).unwrap();

        assert_annotated_snapshot!(
            &Annotated::new(log), @r#"
        {
          "timestamp": 1791288000.0,
          "trace_id": "de4e189601a342c6bee991645300852e",
          "level": "warn",
          "body": "Integrity policy blocked script from 'cdn.example'",
          "attributes": {
            "browser.report.type": {
              "type": "string",
              "value": "integrity-violation"
            },
            "integrity.blocked_url": {
              "type": "string",
              "value": "https://cdn.example/app.js?access_token=8f3a2b1c9d"
            },
            "integrity.destination": {
              "type": "string",
              "value": "script"
            },
            "integrity.document_url": {
              "type": "string",
              "value": "https://example.com/index.html"
            },
            "integrity.report_only": {
              "type": "boolean",
              "value": false
            },
            "sentry.origin": {
              "type": "string",
              "value": "auto.http.browser_report"
            },
            "url.domain": {
              "type": "string",
              "value": "example.com"
            },
            "url.full": {
              "type": "string",
              "value": "https://example.com/index.html"
            },
            "user_agent.original": {
              "type": "string",
              "value": "Mozilla/5.0"
            }
          }
        }
        "#);
    }

    #[test]
    fn test_integrity_report_only() {
        let received_at = DateTime::parse_from_rfc3339("2026-10-06T12:00:05+00:00")
            .unwrap()
            .with_timezone(&Utc);

        let report: BrowserReport = serde_json::from_str(
            r#"{
                "age": 5000,
                "type": "integrity-violation",
                "url": "https://example.com/index.html",
                "user_agent": "Mozilla/5.0",
                "body": {
                    "documentURL": "https://example.com/index.html",
                    "blockedURL": "https://cdn.example/app.js?access_token=8f3a2b1c9d",
                    "destination": "script",
                    "reportOnly": true
                }
        }"#,
        )
        .unwrap();

        let trace_id: TraceId = "de4e189601a342c6bee991645300852e".parse().unwrap();
        let log =
            create_log_with_trace_id(report, received_at, None, None, Some(trace_id)).unwrap();

        assert_annotated_snapshot!(
            &Annotated::new(log), @r#"
        {
          "timestamp": 1791288000.0,
          "trace_id": "de4e189601a342c6bee991645300852e",
          "level": "warn",
          "body": "Integrity policy would have blocked script from 'cdn.example', but did not due to report-only configuration",
          "attributes": {
            "browser.report.type": {
              "type": "string",
              "value": "integrity-violation"
            },
            "integrity.blocked_url": {
              "type": "string",
              "value": "https://cdn.example/app.js?access_token=8f3a2b1c9d"
            },
            "integrity.destination": {
              "type": "string",
              "value": "script"
            },
            "integrity.document_url": {
              "type": "string",
              "value": "https://example.com/index.html"
            },
            "integrity.report_only": {
              "type": "boolean",
              "value": true
            },
            "sentry.origin": {
              "type": "string",
              "value": "auto.http.browser_report"
            },
            "url.domain": {
              "type": "string",
              "value": "example.com"
            },
            "url.full": {
              "type": "string",
              "value": "https://example.com/index.html"
            },
            "user_agent.original": {
              "type": "string",
              "value": "Mozilla/5.0"
            }
          }
        }
        "#);
    }

    #[test]
    fn test_csp_real() {
        let received_at = DateTime::parse_from_rfc3339("2026-10-06T12:00:05+00:00")
            .unwrap()
            .with_timezone(&Utc);

        let report: BrowserReport = serde_json::from_str(r#"{
            "age": 0,
            "url": "https://sentry.io/",
            "user_agent": "Mozilla/5.0 (Windows NT 6.1; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/79.0.3945.88 Safari/537.36",
            "type": "csp-violation",
            "body": {
                "documentURL": "https://sentry.io/sentry/csp/issues/88513416/",
                "referrer": "https://sentry.io/sentry/sentry/releases/7329107476ff14cfa19cf013acd8ce47781bb93a/",
                "effectiveDirective": "script-src",
                "originalPolicy": "default-src *; script-src 'make_csp_snapshot' 'unsafe-eval' 'unsafe-inline' e90d271df3e973c7.global.ssl.fastly.net cdn.ravenjs.com assets.zendesk.com ajax.googleapis.com ssl.google-analytics.com www.googleadservices.com analytics.twitter.com platform.twitter.com *.pingdom.net js.stripe.com api.stripe.com statuspage-production.s3.amazonaws.com s3.amazonaws.com *.google.com www.gstatic.com aui-cdn.atlassian.com *.atlassian.net *.jira.com *.zopim.com; font-src * data:; connect-src * wss://*.zopim.com; style-src 'make_csp_snapshot' 'unsafe-inline' e90d271df3e973c7.global.ssl.fastly.net s3.amazonaws.com aui-cdn.atlassian.com fonts.googleapis.com; img-src * data: blob:; report-uri https://sentry.io/api/54785/csp-report/?sentry_key=f724a8a027db45f5b21507e7142ff78e&sentry_release=39662eb9734f68e56b7f202260bb706be2f4cee7",
                "disposition": "enforce",
                "blockedURL": "http://baddomain.com/test.js?_=1515535030116",
                "lineNumber": 24,
                "columnNumber": 66270,
                "sourceFile": "https://e90d271df3e973c7.global.ssl.fastly.net/_static/f0c7c026a4b2a3d2b287ae2d012c9924/sentry/dist/vendor.js",
                "statusCode": 0,
                "script-sample": ""
            }
        }"#).unwrap();

        let trace_id: TraceId = "de4e189601a342c6bee991645300852e".parse().unwrap();
        let log =
            create_log_with_trace_id(report, received_at, None, None, Some(trace_id)).unwrap();

        assert_annotated_snapshot!(
            &Annotated::new(log), @r#"
        {
          "timestamp": 1791288005.0,
          "trace_id": "de4e189601a342c6bee991645300852e",
          "level": "warn",
          "body": "Blocked 'script' from 'baddomain.com'",
          "attributes": {
            "browser.report.blocked_url": {
              "type": "string",
              "value": "http://baddomain.com/test.js?_=1515535030116"
            },
            "browser.report.csp.effective_directive": {
              "type": "string",
              "value": "script-src"
            },
            "browser.report.csp.original_policy": {
              "type": "string",
              "value": "default-src *; script-src 'make_csp_snapshot' 'unsafe-eval' 'unsafe-inline' e90d271df3e973c7.global.ssl.fastly.net cdn.ravenjs.com assets.zendesk.com ajax.googleapis.com ssl.google-analytics.com www.googleadservices.com analytics.twitter.com platform.twitter.com *.pingdom.net js.stripe.com api.stripe.com statuspage-production.s3.amazonaws.com s3.amazonaws.com *.google.com www.gstatic.com aui-cdn.atlassian.com *.atlassian.net *.jira.com *.zopim.com; font-src * data:; connect-src * wss://*.zopim.com; style-src 'make_csp_snapshot' 'unsafe-inline' e90d271df3e973c7.global.ssl.fastly.net s3.amazonaws.com aui-cdn.atlassian.com fonts.googleapis.com; img-src * data: blob:; report-uri https://sentry.io/api/54785/csp-report/?sentry_key=f724a8a027db45f5b21507e7142ff78e&sentry_release=39662eb9734f68e56b7f202260bb706be2f4cee7"
            },
            "browser.report.document_url": {
              "type": "string",
              "value": "https://sentry.io/sentry/csp/issues/88513416/"
            },
            "browser.report.report_only": {
              "type": "boolean",
              "value": false
            },
            "browser.report.type": {
              "type": "string",
              "value": "csp-violation"
            },
            "code.column.number": {
              "type": "integer",
              "value": 66270
            },
            "code.file.path": {
              "type": "string",
              "value": "https://e90d271df3e973c7.global.ssl.fastly.net/_static/f0c7c026a4b2a3d2b287ae2d012c9924/sentry/dist/vendor.js"
            },
            "code.line.number": {
              "type": "integer",
              "value": 24
            },
            "http.request.header.referer": {
              "type": "array",
              "value": [
                "https://sentry.io/sentry/sentry/releases/7329107476ff14cfa19cf013acd8ce47781bb93a/"
              ]
            },
            "http.response.status_code": {
              "type": "integer",
              "value": 0
            },
            "sentry.origin": {
              "type": "string",
              "value": "auto.http.browser_report"
            },
            "url.domain": {
              "type": "string",
              "value": "sentry.io"
            },
            "url.full": {
              "type": "string",
              "value": "https://sentry.io/"
            },
            "user_agent.original": {
              "type": "string",
              "value": "Mozilla/5.0 (Windows NT 6.1; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/79.0.3945.88 Safari/537.36"
            }
          }
        }
        "#);
    }

    #[test]
    fn test_coop_navigation() {
        let received_at = DateTime::parse_from_rfc3339("2026-10-06T12:00:05+00:00")
            .unwrap()
            .with_timezone(&Utc);

        let report: BrowserReport = serde_json::from_str(
            r#"{
                "age": 0,
                "type": "coop",
                "url": "https://example.com/",
                "user_agent": "Mozilla/5.0",
                "body": {
                    "disposition": "reporting",
                    "effectivePolicy": "same-origin",
                    "previousResponseURL": "",
                    "referrer": "https://example.org/",
                    "type": "navigation-to-response"
                }
        }"#,
        )
        .unwrap();

        let trace_id: TraceId = "de4e189601a342c6bee991645300852e".parse().unwrap();
        let log =
            create_log_with_trace_id(report, received_at, None, None, Some(trace_id)).unwrap();

        assert_annotated_snapshot!(
            &Annotated::new(log), @r#"
        {
          "timestamp": 1791288005.0,
          "trace_id": "de4e189601a342c6bee991645300852e",
          "level": "warn",
          "body": "COOP 'same-origin' would have loaded a page in a new browsing context group, but did not due to report-only configuration",
          "attributes": {
            "browser.report.coop.effective_policy": {
              "type": "string",
              "value": "same-origin"
            },
            "browser.report.coop.type": {
              "type": "string",
              "value": "navigation-to-response"
            },
            "browser.report.report_only": {
              "type": "boolean",
              "value": true
            },
            "browser.report.type": {
              "type": "string",
              "value": "coop"
            },
            "http.request.header.referer": {
              "type": "array",
              "value": [
                "https://example.org/"
              ]
            },
            "sentry.origin": {
              "type": "string",
              "value": "auto.http.browser_report"
            },
            "url.domain": {
              "type": "string",
              "value": "example.com"
            },
            "url.full": {
              "type": "string",
              "value": "https://example.com/"
            },
            "user_agent.original": {
              "type": "string",
              "value": "Mozilla/5.0"
            }
          }
        }
        "#);
    }

    #[test]
    fn test_coop_navigation_enforce() {
        let received_at = DateTime::parse_from_rfc3339("2026-10-06T12:00:05+00:00")
            .unwrap()
            .with_timezone(&Utc);

        let report: BrowserReport = serde_json::from_str(
            r#"{
                "age": 0,
                "type": "coop",
                "url": "https://example.com/",
                "user_agent": "Mozilla/5.0",
                "body": {
                    "disposition": "enforce",
                    "effectivePolicy": "same-origin",
                    "nextResponseURL": "https://example.org/",
                    "type": "navigation-from-response"
                }
        }"#,
        )
        .unwrap();

        let trace_id: TraceId = "de4e189601a342c6bee991645300852e".parse().unwrap();
        let log =
            create_log_with_trace_id(report, received_at, None, None, Some(trace_id)).unwrap();

        assert_annotated_snapshot!(
            &Annotated::new(log), @r#"
        {
          "timestamp": 1791288005.0,
          "trace_id": "de4e189601a342c6bee991645300852e",
          "level": "warn",
          "body": "COOP 'same-origin' loaded a page in a new browsing context group",
          "attributes": {
            "browser.report.coop.effective_policy": {
              "type": "string",
              "value": "same-origin"
            },
            "browser.report.coop.next_response_url": {
              "type": "string",
              "value": "https://example.org/"
            },
            "browser.report.coop.type": {
              "type": "string",
              "value": "navigation-from-response"
            },
            "browser.report.report_only": {
              "type": "boolean",
              "value": false
            },
            "browser.report.type": {
              "type": "string",
              "value": "coop"
            },
            "sentry.origin": {
              "type": "string",
              "value": "auto.http.browser_report"
            },
            "url.domain": {
              "type": "string",
              "value": "example.com"
            },
            "url.full": {
              "type": "string",
              "value": "https://example.com/"
            },
            "user_agent.original": {
              "type": "string",
              "value": "Mozilla/5.0"
            }
          }
        }
        "#);
    }

    #[test]
    fn test_coop_access() {
        let received_at = DateTime::parse_from_rfc3339("2026-10-06T12:00:05+00:00")
            .unwrap()
            .with_timezone(&Utc);

        let report: BrowserReport = serde_json::from_str(
            r#"{
                "age": 0,
                "type": "coop",
                "url": "https://example.com/",
                "user_agent": "Mozilla/5.0",
                "body": {
                    "disposition": "reporting",
                    "effectivePolicy": "same-origin",
                    "initialPopupURL": "https://example.org/popup",
                    "openeeURL": "",
                    "property": "postMessage",
                    "sourceFile": "https://example.com/app.js",
                    "lineNumber": 10,
                    "columnNumber": 5,
                    "type": "access-from-coop-page-to-openee"
                }
        }"#,
        )
        .unwrap();

        let trace_id: TraceId = "de4e189601a342c6bee991645300852e".parse().unwrap();
        let log =
            create_log_with_trace_id(report, received_at, None, None, Some(trace_id)).unwrap();

        assert_annotated_snapshot!(
            &Annotated::new(log), @r#"
        {
          "timestamp": 1791288005.0,
          "trace_id": "de4e189601a342c6bee991645300852e",
          "level": "warn",
          "body": "COOP 'same-origin' would have blocked access to 'postMessage', but did not due to report-only configuration",
          "attributes": {
            "browser.report.coop.effective_policy": {
              "type": "string",
              "value": "same-origin"
            },
            "browser.report.coop.initial_popup_url": {
              "type": "string",
              "value": "https://example.org/popup"
            },
            "browser.report.coop.property": {
              "type": "string",
              "value": "postMessage"
            },
            "browser.report.coop.type": {
              "type": "string",
              "value": "access-from-coop-page-to-openee"
            },
            "browser.report.report_only": {
              "type": "boolean",
              "value": true
            },
            "browser.report.type": {
              "type": "string",
              "value": "coop"
            },
            "code.column.number": {
              "type": "integer",
              "value": 5
            },
            "code.file.path": {
              "type": "string",
              "value": "https://example.com/app.js"
            },
            "code.line.number": {
              "type": "integer",
              "value": 10
            },
            "sentry.origin": {
              "type": "string",
              "value": "auto.http.browser_report"
            },
            "url.domain": {
              "type": "string",
              "value": "example.com"
            },
            "url.full": {
              "type": "string",
              "value": "https://example.com/"
            },
            "user_agent.original": {
              "type": "string",
              "value": "Mozilla/5.0"
            }
          }
        }
        "#);
    }

    #[test]
    fn test_coep_corp() {
        let received_at = DateTime::parse_from_rfc3339("2026-10-06T12:00:05+00:00")
            .unwrap()
            .with_timezone(&Utc);

        let report: BrowserReport = serde_json::from_str(
            r#"{
                "age": 0,
                "type": "coep",
                "url": "https://example.com/",
                "user_agent": "Mozilla/5.0",
                "body": {
                    "blockedURL": "https://example.org/img.png?token=8f3a2b1c9d",
                    "destination": "image",
                    "disposition": "reporting",
                    "type": "corp"
                }
        }"#,
        )
        .unwrap();

        let trace_id: TraceId = "de4e189601a342c6bee991645300852e".parse().unwrap();
        let log =
            create_log_with_trace_id(report, received_at, None, None, Some(trace_id)).unwrap();

        assert_annotated_snapshot!(
            &Annotated::new(log), @r#"
        {
          "timestamp": 1791288005.0,
          "trace_id": "de4e189601a342c6bee991645300852e",
          "level": "warn",
          "body": "COEP would have blocked image from 'example.org', but did not due to report-only configuration",
          "attributes": {
            "browser.report.blocked_url": {
              "type": "string",
              "value": "https://example.org/img.png?token=8f3a2b1c9d"
            },
            "browser.report.coep.type": {
              "type": "string",
              "value": "corp"
            },
            "browser.report.destination": {
              "type": "string",
              "value": "image"
            },
            "browser.report.report_only": {
              "type": "boolean",
              "value": true
            },
            "browser.report.type": {
              "type": "string",
              "value": "coep"
            },
            "sentry.origin": {
              "type": "string",
              "value": "auto.http.browser_report"
            },
            "url.domain": {
              "type": "string",
              "value": "example.com"
            },
            "url.full": {
              "type": "string",
              "value": "https://example.com/"
            },
            "user_agent.original": {
              "type": "string",
              "value": "Mozilla/5.0"
            }
          }
        }
        "#);
    }

    #[test]
    fn test_coep_navigation() {
        let received_at = DateTime::parse_from_rfc3339("2026-10-06T12:00:05+00:00")
            .unwrap()
            .with_timezone(&Utc);

        let report: BrowserReport = serde_json::from_str(
            r#"{
                "age": 0,
                "type": "coep",
                "url": "https://example.com/",
                "user_agent": "Mozilla/5.0",
                "body": {
                    "blockedURL": "https://example.org/frame",
                    "disposition": "reporting",
                    "type": "navigation"
                }
        }"#,
        )
        .unwrap();

        let trace_id: TraceId = "de4e189601a342c6bee991645300852e".parse().unwrap();
        let log =
            create_log_with_trace_id(report, received_at, None, None, Some(trace_id)).unwrap();

        assert_annotated_snapshot!(
            &Annotated::new(log), @r#"
        {
          "timestamp": 1791288005.0,
          "trace_id": "de4e189601a342c6bee991645300852e",
          "level": "warn",
          "body": "COEP would have blocked a frame from 'example.org', but did not due to report-only configuration",
          "attributes": {
            "browser.report.blocked_url": {
              "type": "string",
              "value": "https://example.org/frame"
            },
            "browser.report.coep.type": {
              "type": "string",
              "value": "navigation"
            },
            "browser.report.report_only": {
              "type": "boolean",
              "value": true
            },
            "browser.report.type": {
              "type": "string",
              "value": "coep"
            },
            "sentry.origin": {
              "type": "string",
              "value": "auto.http.browser_report"
            },
            "url.domain": {
              "type": "string",
              "value": "example.com"
            },
            "url.full": {
              "type": "string",
              "value": "https://example.com/"
            },
            "user_agent.original": {
              "type": "string",
              "value": "Mozilla/5.0"
            }
          }
        }
        "#);
    }

    #[test]
    fn test_coep_worker_initialization() {
        let received_at = DateTime::parse_from_rfc3339("2026-10-06T12:00:05+00:00")
            .unwrap()
            .with_timezone(&Utc);

        let report: BrowserReport = serde_json::from_str(
            r#"{
                "age": 0,
                "type": "coep",
                "url": "https://example.com/",
                "user_agent": "Mozilla/5.0",
                "body": {
                    "blockedURL": "https://example.com/worker.js",
                    "disposition": "enforce",
                    "type": "worker initialization"
                }
        }"#,
        )
        .unwrap();

        let trace_id: TraceId = "de4e189601a342c6bee991645300852e".parse().unwrap();
        let log =
            create_log_with_trace_id(report, received_at, None, None, Some(trace_id)).unwrap();

        assert_annotated_snapshot!(
            &Annotated::new(log), @r#"
        {
          "timestamp": 1791288005.0,
          "trace_id": "de4e189601a342c6bee991645300852e",
          "level": "warn",
          "body": "COEP blocked a worker from 'example.com'",
          "attributes": {
            "browser.report.blocked_url": {
              "type": "string",
              "value": "https://example.com/worker.js"
            },
            "browser.report.coep.type": {
              "type": "string",
              "value": "worker initialization"
            },
            "browser.report.report_only": {
              "type": "boolean",
              "value": false
            },
            "browser.report.type": {
              "type": "string",
              "value": "coep"
            },
            "sentry.origin": {
              "type": "string",
              "value": "auto.http.browser_report"
            },
            "url.domain": {
              "type": "string",
              "value": "example.com"
            },
            "url.full": {
              "type": "string",
              "value": "https://example.com/"
            },
            "user_agent.original": {
              "type": "string",
              "value": "Mozilla/5.0"
            }
          }
        }
        "#);
    }

    #[test]
    fn test_coep_unknown_disposition() {
        let received_at = DateTime::parse_from_rfc3339("2026-10-06T12:00:05+00:00")
            .unwrap()
            .with_timezone(&Utc);

        let report: BrowserReport = serde_json::from_str(
            r#"{
                "age": 0,
                "type": "coep",
                "url": "https://example.com/",
                "user_agent": "Mozilla/5.0",
                "body": {
                    "blockedURL": "https://example.org/img.png",
                    "destination": "image",
                    "disposition": "report",
                    "type": "corp"
                }
        }"#,
        )
        .unwrap();

        let trace_id: TraceId = "de4e189601a342c6bee991645300852e".parse().unwrap();
        let log =
            create_log_with_trace_id(report, received_at, None, None, Some(trace_id)).unwrap();

        assert_annotated_snapshot!(
            &Annotated::new(log), @r#"
        {
          "timestamp": 1791288005.0,
          "trace_id": "de4e189601a342c6bee991645300852e",
          "level": "warn",
          "body": "COEP violation for image from 'example.org'",
          "attributes": {
            "browser.report.blocked_url": {
              "type": "string",
              "value": "https://example.org/img.png"
            },
            "browser.report.coep.type": {
              "type": "string",
              "value": "corp"
            },
            "browser.report.destination": {
              "type": "string",
              "value": "image"
            },
            "browser.report.type": {
              "type": "string",
              "value": "coep"
            },
            "sentry.origin": {
              "type": "string",
              "value": "auto.http.browser_report"
            },
            "url.domain": {
              "type": "string",
              "value": "example.com"
            },
            "url.full": {
              "type": "string",
              "value": "https://example.com/"
            },
            "user_agent.original": {
              "type": "string",
              "value": "Mozilla/5.0"
            }
          }
        }
        "#);
    }

    #[test]
    fn test_coop_unknown_disposition() {
        let received_at = DateTime::parse_from_rfc3339("2026-10-06T12:00:05+00:00")
            .unwrap()
            .with_timezone(&Utc);

        let report: BrowserReport = serde_json::from_str(
            r#"{
                "age": 0,
                "type": "coop",
                "url": "https://example.com/",
                "user_agent": "Mozilla/5.0",
                "body": {
                    "disposition": "report",
                    "effectivePolicy": "same-origin",
                    "type": "navigation-to-response"
                }
        }"#,
        )
        .unwrap();

        let trace_id: TraceId = "de4e189601a342c6bee991645300852e".parse().unwrap();
        let log =
            create_log_with_trace_id(report, received_at, None, None, Some(trace_id)).unwrap();

        assert_annotated_snapshot!(
            &Annotated::new(log), @r#"
        {
          "timestamp": 1791288005.0,
          "trace_id": "de4e189601a342c6bee991645300852e",
          "level": "warn",
          "body": "COOP 'same-origin' violation (navigation-to-response)",
          "attributes": {
            "browser.report.coop.effective_policy": {
              "type": "string",
              "value": "same-origin"
            },
            "browser.report.coop.type": {
              "type": "string",
              "value": "navigation-to-response"
            },
            "browser.report.type": {
              "type": "string",
              "value": "coop"
            },
            "sentry.origin": {
              "type": "string",
              "value": "auto.http.browser_report"
            },
            "url.domain": {
              "type": "string",
              "value": "example.com"
            },
            "url.full": {
              "type": "string",
              "value": "https://example.com/"
            },
            "user_agent.original": {
              "type": "string",
              "value": "Mozilla/5.0"
            }
          }
        }
        "#);
    }

    #[test]
    fn test_unsupported_report() {
        let received_at = DateTime::parse_from_rfc3339("2021-04-26T08:00:05+00:00")
            .unwrap()
            .with_timezone(&Utc);

        let report: BrowserReport = serde_json::from_str(
            r#"{
                "age": 1000,
                "type": "future-magic",
                "url": "https://api.example.com/v1/users",
                "user_agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)",
                "body": {
                    "frobnicated": true,
                    "mana_used": 477
                }
            }"#,
        )
        .unwrap();

        let trace_id: TraceId = "825d2fca3bcd40d390a0b39fe7102e90".parse().unwrap();
        assert!(
            create_log_with_trace_id(report, received_at, None, None, Some(trace_id)).is_none()
        );
    }
}
