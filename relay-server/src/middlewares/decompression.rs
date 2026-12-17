use axum::RequestExt;
use axum::body::Body;
use axum::extract::{MatchedPath, Request};
use axum::http::{HeaderValue, header};
use axum::middleware::Next;
use axum::response::Response;
use futures::StreamExt;
use tower::ServiceExt;
use tower_http::decompression::{DecompressionBody, RequestDecompression};

use crate::endpoints::ENVELOPE_PATH;
use crate::middlewares::metrics;
use crate::utils::DecompressionMetrics;

/// Decompresses request bodies and records the ratio of bytes read after and before decompression.
///
/// Envelope requests without a `Content-Encoding` header are decompressed if their body starts
/// with a gzip or zstd magic number, see [`sniff_encoding`].
///
/// Use this with [`axum::middleware::from_fn`].
pub async fn decompress(mut request: Request, next: Next) -> Response {
    let matched_path = request.extract_parts::<MatchedPath>().await;
    let route = matched_path.as_ref().map_or("unknown", |m| m.as_str());
    let mut sniffed = false;
    if route == ENVELOPE_PATH && !request.headers().contains_key(header::CONTENT_ENCODING) {
        (request, sniffed) = sniff_encoding(request).await;
    }
    let content_encoding = metrics::content_encoding_tag(&request);
    let metrics = DecompressionMetrics::new(route.to_owned().into(), content_encoding, sniffed);
    let request = request.map(|body| metrics.count_encoded(body));
    let decompression =
        RequestDecompression::new(next.map_request(|request: Request<DecompressionBody<_>>| {
            request.map(|body| Body::new(metrics.count_decoded(body)))
        }));
    let Ok(response) = decompression.oneshot(request).await;
    response.map(Body::new)
}

/// Sets `Content-Encoding` from the magic number at the start of the body.
///
/// Browsers cannot send `Content-Encoding` without a CORS preflight, so SDKs may send compressed
/// envelopes without it. An envelope starts with its JSON header, so a gzip or zstd magic number
/// cannot be part of a plain envelope. Brotli has no magic number and is not detected.
///
/// Only the first chunk of the body is inspected. Returns `true` if an encoding was detected.
async fn sniff_encoding(request: Request) -> (Request, bool) {
    let (mut parts, body) = request.into_parts();
    let mut stream = body.into_data_stream();
    let first = stream.next().await;

    let encoding = match &first {
        Some(Ok(chunk)) if chunk.starts_with(&[0x1f, 0x8b]) => Some("gzip"),
        Some(Ok(chunk)) if chunk.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) => Some("zstd"),
        _ => None,
    };
    if let Some(encoding) = encoding {
        let value = HeaderValue::from_static(encoding);
        parts.headers.insert(header::CONTENT_ENCODING, value);
    }

    let body = Body::from_stream(futures::stream::iter(first).chain(stream));
    (Request::from_parts(parts, body), encoding.is_some())
}

/// Map request middleware that removes empty content encoding headers.
///
/// This is to be used along with [`decompress`].
pub fn remove_empty_encoding(mut request: Request) -> Request {
    if let header::Entry::Occupied(entry) = request.headers_mut().entry(header::CONTENT_ENCODING)
        && should_ignore_encoding(entry.get().as_bytes())
    {
        entry.remove();
    }

    request
}

/// Returns `true` if this content-encoding value should be ignored.
fn should_ignore_encoding(value: &[u8]) -> bool {
    // sentry-ruby/5.x sends an empty string
    // sentry.java.android/2.0.0 sends "UTF-8"
    value == b"" || value.eq_ignore_ascii_case(b"utf-8")
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use axum::Router;
    use axum::extract::DefaultBodyLimit;
    use axum::http::StatusCode;
    use axum::routing::post;
    use bytes::Bytes;
    use http_body_util::BodyExt;

    use super::*;

    const ENVELOPE: &[u8] =
        b"{\"event_id\":\"9ec79c33ec9942ab8353589fcb2e04dc\"}\n{\"type\":\"event\"}\n{}\n";
    const LIMIT: usize = 1000;
    const STORE_PATH: &str = "/api/{project_id}/store/";

    fn gzip(data: &[u8]) -> Vec<u8> {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(data).unwrap();
        encoder.finish().unwrap()
    }

    fn zstd(data: &[u8]) -> Vec<u8> {
        zstd::encode_all(data, 0).unwrap()
    }

    /// Sends a request through [`decompress`] and returns the status, the body the handler read,
    /// and the captured metrics.
    fn send(path: &str, encoding: Option<&str>, body: Vec<u8>) -> (StatusCode, Bytes, Vec<String>) {
        let echo =
            || post(|body: Bytes| async move { body }).route_layer(DefaultBodyLimit::max(LIMIT));
        let app = Router::new()
            .route(ENVELOPE_PATH, echo())
            .route(STORE_PATH, echo())
            .layer(axum::middleware::from_fn(decompress));

        let mut request = Request::post(path.replace("{project_id}", "42"));
        if let Some(encoding) = encoding {
            request = request.header(header::CONTENT_ENCODING, encoding);
        }
        let request = request.body(Body::from(body)).unwrap();

        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut result = None;
        let captures = relay_statsd::with_capturing_test_client(|| {
            runtime.block_on(async {
                let response = app.oneshot(request).await.unwrap();
                let status = response.status();
                let body = response.into_body().collect().await.unwrap().to_bytes();
                result = Some((status, body));
            })
        });
        let (status, body) = result.unwrap();
        (status, body, captures)
    }

    fn ratio_tags(captures: &[String]) -> Vec<&str> {
        captures
            .iter()
            .filter_map(|metric| metric.strip_prefix("requests.decompression_ratio:"))
            .filter_map(|metric| metric.split_once("|#").map(|(_, tags)| tags))
            .collect()
    }

    #[test]
    fn sniffs_gzip_envelope() {
        let (status, body, captures) = send(ENVELOPE_PATH, None, gzip(ENVELOPE));
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, ENVELOPE);
        assert_eq!(
            ratio_tags(&captures),
            ["route:/api/{project_id}/envelope/,content_encoding:gzip,sniffed:true"]
        );
    }

    #[test]
    fn sniffs_zstd_envelope() {
        let (status, body, captures) = send(ENVELOPE_PATH, None, zstd(ENVELOPE));
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, ENVELOPE);
        assert_eq!(
            ratio_tags(&captures),
            ["route:/api/{project_id}/envelope/,content_encoding:zstd,sniffed:true"]
        );
    }

    #[test]
    fn passes_plain_envelope() {
        let (status, body, captures) = send(ENVELOPE_PATH, None, ENVELOPE.to_vec());
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, ENVELOPE);
        assert_eq!(
            ratio_tags(&captures),
            ["route:/api/{project_id}/envelope/,content_encoding:other,sniffed:false"]
        );
    }

    #[test]
    fn passes_empty_envelope() {
        let (status, body, _) = send(ENVELOPE_PATH, None, Vec::new());
        assert_eq!(status, StatusCode::OK);
        assert!(body.is_empty());
    }

    #[test]
    fn rejects_invalid_sniffed_body() {
        let mut truncated = gzip(ENVELOPE);
        truncated.truncate(truncated.len() / 2);
        let mut garbage = vec![0x1f, 0x8b];
        garbage.extend_from_slice(b"not gzip");
        let mut zstd_truncated = zstd(ENVELOPE);
        zstd_truncated.truncate(zstd_truncated.len() / 2);

        for body in [truncated, garbage, zstd_truncated] {
            let (status, _, _) = send(ENVELOPE_PATH, None, body);
            assert_eq!(status, StatusCode::BAD_REQUEST);
        }
    }

    #[test]
    fn enforces_limit_on_sniffed_body() {
        let large = vec![b'{'; LIMIT + 1];
        for body in [gzip(&large), zstd(&large)] {
            let (status, _, _) = send(ENVELOPE_PATH, None, body);
            assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        }
    }

    #[test]
    fn keeps_explicit_encoding() {
        // An explicit header wins, even if the body looks compressed.
        let compressed = gzip(ENVELOPE);
        let (status, body, captures) = send(ENVELOPE_PATH, Some("identity"), compressed.clone());
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, compressed);
        assert_eq!(
            ratio_tags(&captures),
            ["route:/api/{project_id}/envelope/,content_encoding:other,sniffed:false"]
        );
    }

    #[test]
    fn sniffs_only_envelope_route() {
        let compressed = gzip(ENVELOPE);
        let (status, body, _) = send(STORE_PATH, None, compressed.clone());
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, compressed);
    }
}
