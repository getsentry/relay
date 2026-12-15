//! **Deprecated.** Utilities for extracting common event fields.
//!
//! This utility module is being phased out. Functionality in this module should be moved to the
//! specific normalization file requiring this data access.

use std::f64::consts::SQRT_2;

use relay_conventions::attributes::HTTP__RESPONSE__STATUS_CODE;
use relay_event_schema::protocol::{Event, ParsedIp, ResponseContext, Span, TraceContext, User};
use relay_protocol::Value;

use crate::client_ip::value_without_modifying_remark;

/// Used to decide when to extract mobile-specific tags.
pub const MOBILE_SDKS: [&str; 4] = [
    "sentry.cocoa",
    "sentry.dart.flutter",
    "sentry.java.android",
    "sentry.javascript.react-native",
];

/// Allowed value for main thread name.
pub const MAIN_THREAD_NAME: &str = "main";

/// Maximum duration of a mobile measurement in milliseconds.
///
/// Mobile measurements (app start, TTID, TTFD) that exceed this threshold are considered
/// outliers and removed.
pub const MAX_DURATION_MOBILE_MS: f64 = 180_000.0;

/// Extract the HTTP status code from the span data.
pub fn http_status_code_from_span(span: &Span) -> Option<String> {
    // For SDKs which put the HTTP status code into the span data.
    if let Some(status_code) = span
        .data
        .value()
        .and_then(|data| data.get_value(HTTP__RESPONSE__STATUS_CODE))
        .map(|v| match v {
            Value::String(s) => Some(s.as_str().to_owned()),
            Value::I64(i) => Some(i.to_string()),
            Value::U64(u) => Some(u.to_string()),
            _ => None,
        })
    {
        return status_code;
    }

    // For SDKs which put the HTTP status code into the span tags.
    if let Some(status_code) = span
        .tags
        .value()
        .and_then(|tags| tags.get("http.status_code"))
        .and_then(|v| v.as_str())
        .map(|v| v.to_owned())
    {
        return Some(status_code);
    }

    None
}

/// Extracts the HTTP status code.
pub fn extract_http_status_code(event: &Event) -> Option<String> {
    // For SDKs which put the HTTP status code in the event tags.
    if let Some(status_code) = event.tag_value("http.status_code") {
        return Some(status_code.to_owned());
    }

    if let Some(spans) = event.spans.value() {
        for span in spans {
            if let Some(span_value) = span.value()
                && let Some(status_code) = http_status_code_from_span(span_value)
            {
                return Some(status_code);
            }
        }
    }

    // For SDKs which put the HTTP status code into the breadcrumbs data.
    if let Some(breadcrumbs) = event.breadcrumbs.value()
        && let Some(values) = breadcrumbs.values.value()
    {
        for breadcrumb in values {
            // We need only the `http` type.
            if let Some(crumb) = breadcrumb
                .value()
                .filter(|bc| bc.ty.as_str() == Some("http"))
            {
                // Try to get the status code om the map.
                if let Some(status_code) = crumb.data.value().and_then(|v| v.get("status_code")) {
                    return status_code.value().and_then(|v| v.as_str()).map(Into::into);
                }
            }
        }
    }

    // For SDKs which put the HTTP status code in the `Response` context.
    if let Some(response_context) = event.context::<ResponseContext>() {
        let status_code = response_context
            .status_code
            .value()
            .map(|code| code.to_string());
        return status_code;
    }

    None
}

/// Computes the transaction event's "user" tag from the event's user.
pub fn get_event_user_tag(user: &User) -> Option<String> {
    let ip = value_without_modifying_remark(&user.ip_address);
    format_user_tag(
        user.id.as_user_identifier().map(AsRef::as_ref),
        user.username.as_user_identifier().map(AsRef::as_ref),
        user.email.as_user_identifier().map(String::as_str),
        ip.and_then(|ip| match ip.parsed() {
            ParsedIp::Address(_) => Some(ip.as_str()),
            ParsedIp::Auto | ParsedIp::Replacement => None,
        }),
    )
}

/// Formats the "user" tag from the first available user identifier, as close as possible to how
/// users are determined in the transactions dataset in Snuba. This should produce the exact same
/// user counts as the `user` column in Discover for Transactions, barring:
///
/// * imprecision caused by HLL sketching in Snuba, which we don't have in events
/// * hash collisions in `BucketValue::set_from_display`, which we don't have in events
/// * MD5-collisions caused by `EventUser.hash_from_tag`, which we don't have in metrics
///
///   MD5 is used to efficiently look up the current event user for an event, and if there is a
///   collision it seems that this code will fetch an event user with potentially different values
///   for everything that is in `defaults`:
///   <https://github.com/getsentry/sentry/blob/f621cd76da3a39836f34802ba9b35133bdfbe38b/src/sentry/event_manager.py#L1058-L1060>
///
/// The performance product runs a discover query such as `count_unique(user)`, which maps to two
/// things:
///
/// * `user` metric for the metrics dataset
/// * the "promoted tag" column `user` in the transactions clickhouse table
///
/// A promoted tag is a tag that snuba pulls out into its own column. In this case it pulls out the
/// `sentry:user` tag from the event payload:
/// <https://github.com/getsentry/snuba/blob/430763e67e30957c89126e62127e34051eb52fd6/snuba/datasets/transactions_processor.py#L151>
///
/// Sentry's processing pipeline defers to `sentry.models.EventUser` to produce the `sentry:user` tag
/// here: <https://github.com/getsentry/sentry/blob/f621cd76da3a39836f34802ba9b35133bdfbe38b/src/sentry/event_manager.py#L790-L794>
///
/// `sentry.models.eventuser.KEYWORD_MAP` determines which attributes are looked up in which order, here:
/// <https://github.com/getsentry/sentry/blob/f621cd76da3a39836f34802ba9b35133bdfbe38b/src/sentry/models/eventuser.py#L18>
/// If its order is changed, this function needs to be changed.
pub(crate) fn format_user_tag(
    id: Option<&str>,
    username: Option<&str>,
    email: Option<&str>,
    ip_address: Option<&str>,
) -> Option<String> {
    if let Some(id) = id {
        return Some(format!("id:{id}"));
    }

    if let Some(username) = username {
        return Some(format!("username:{username}"));
    }

    if let Some(email) = email {
        return Some(format!("email:{email}"));
    }

    if let Some(ip_address) = ip_address {
        return Some(format!("ip:{ip_address}"));
    }

    None
}

/// Returns a normalized `op` from the given trace context.
pub fn extract_transaction_op(trace_context: &TraceContext) -> Option<String> {
    let op = trace_context.op.value()?;
    if op == "default" {
        // This was likely set by normalization, so let's treat it as None
        // See https://github.com/getsentry/relay/blob/bb2ac4ee82c25faa07a6d078f93d22d799cfc5d1/relay-general/src/store/transactions.rs#L96

        // Note that this is the opposite behavior of what we do for transaction.status, where
        // we coalesce None to "unknown".
        return None;
    }
    Some(op.to_string())
}

/// The Gauss error function.
///
/// See <https://en.wikipedia.org/wiki/Error_function>.
fn erf(x: f64) -> f64 {
    // constants
    let a1 = 0.254829592;
    let a2 = -0.284496736;
    let a3 = 1.421413741;
    let a4 = -1.453152027;
    let a5 = 1.061405429;
    let p = 0.3275911;
    // Save the sign of x
    let sign = if x < 0.0 { -1.0 } else { 1.0 };
    let x = x.abs();
    // A&S formula 7.1.26
    let t = 1.0 / (1.0 + p * x);
    let y = 1.0 - ((((a5 * t + a4) * t + a3) * t + a2) * t + a1) * t * (-x * x).exp();
    sign * y
}

/// Sigma function for CDF score calculation.
fn calculate_cdf_sigma(p10: f64, p50: f64) -> f64 {
    (p10.ln() - p50.ln()).abs() / (SQRT_2 * 0.9061938024368232)
}

/// Computes the [cumulative distribution function](https://en.wikipedia.org/wiki/Cumulative_distribution_function)
/// of a [log-normal distribution](https://en.wikipedia.org/wiki/Log-normal_distribution) with the given p10 and p50.
///
/// In other words, if `X` is log-normally distributed with 10th and 50th percentile `p10` and `p50`,
/// then `calculate_cdf_score(x, p10, p50) = P(X ≤ x)`.
pub fn calculate_cdf_score(value: f64, p10: f64, p50: f64) -> f64 {
    0.5 * (1.0 - erf((f64::ln(value) - f64::ln(p50)) / (SQRT_2 * calculate_cdf_sigma(p50, p10))))
}

#[cfg(test)]
mod tests {
    use relay_event_schema::protocol::{Span, User};
    use relay_protocol::{Annotated, Remark, RemarkType};

    use crate::utils::{get_event_user_tag, http_status_code_from_span};

    #[test]
    fn test_get_event_user_tag() {
        // Note: If this order changes,
        // https://github.com/getsentry/sentry/blob/f621cd76da3a39836f34802ba9b35133bdfbe38b/src/sentry/models/eventuser.py#L18
        // has to be changed. Though it is probably not a good idea!
        let user = User {
            id: Annotated::new("ident".to_owned().into()),
            username: Annotated::new("username".to_owned().into()),
            email: Annotated::new("email".to_owned()),
            ip_address: Annotated::new("127.0.0.1".parse().unwrap()),
            ..User::default()
        };

        assert_eq!(get_event_user_tag(&user).unwrap(), "id:ident");

        let user = User {
            username: Annotated::new("username".to_owned().into()),
            email: Annotated::new("email".to_owned()),
            ip_address: Annotated::new("127.0.0.1".parse().unwrap()),
            ..User::default()
        };

        assert_eq!(get_event_user_tag(&user).unwrap(), "username:username");

        let user = User {
            id: Annotated::new("".to_owned().into()),
            username: Annotated::new("".to_owned().into()),
            email: Annotated::new("email".to_owned()),
            ip_address: Annotated::new("127.0.0.1".parse().unwrap()),
            ..User::default()
        };

        assert_eq!(get_event_user_tag(&user).unwrap(), "email:email");

        let user = User {
            ip_address: Annotated::new("127.0.0.1".parse().unwrap()),
            ..User::default()
        };

        assert_eq!(get_event_user_tag(&user).unwrap(), "ip:127.0.0.1");

        let user = User::default();

        assert!(get_event_user_tag(&user).is_none());
    }

    #[test]
    fn test_get_event_user_tag_skips_masked_username() {
        let mut user = User {
            username: Annotated::new("*****".to_owned().into()),
            email: Annotated::new("digest".to_owned()),
            ..User::default()
        };
        user.username
            .meta_mut()
            .add_remark(Remark::new(RemarkType::Masked, "@anything:mask"));
        user.email
            .meta_mut()
            .add_remark(Remark::new(RemarkType::Pseudonymized, "@anything:hash"));

        assert_eq!(get_event_user_tag(&user).as_deref(), Some("email:digest"));
    }

    #[test]
    fn test_extracts_http_status_code_when_int() {
        let span = Annotated::<Span>::from_json(
            r#"{
                "data": {
                    "http.response.status_code": 400
                }
            }"#,
        )
        .unwrap()
        .into_value()
        .unwrap();

        let result = http_status_code_from_span(&span);

        assert_eq!(result, Some("400".to_owned()));
    }
}
