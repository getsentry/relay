use axum::RequestExt;
use axum::body::Body;
use axum::extract::{MatchedPath, Request};
use axum::http::{HeaderValue, header};
use axum::middleware::Next;
use axum::response::Response;
use tower::ServiceExt;
use tower_http::decompression::{DecompressionBody, RequestDecompression};

use crate::middlewares::metrics;
use crate::utils::DecompressionMetrics;

/// Query parameter that declares the content encoding of the request body.
///
/// Browsers cannot send `Content-Encoding` without a CORS preflight, so they can declare the
/// encoding in the query string instead, like the authentication parameters.
///
/// Only use it together with query-string authentication. Relay treats every `sentry_` query
/// parameter as authentication, so combining it with the `X-Sentry-Auth` header is rejected.
const COMPRESSION_PARAM: &str = "sentry_compression";

/// Decompresses request bodies and records the ratio of bytes read after and before decompression.
///
/// The encoding comes from the `Content-Encoding` header, or from the [`COMPRESSION_PARAM`] query
/// parameter if the header is missing.
///
/// Use this with [`axum::middleware::from_fn`].
pub async fn decompress(mut request: Request, next: Next) -> Response {
    apply_compression_param(&mut request);
    let matched_path = request.extract_parts::<MatchedPath>().await;
    let route = matched_path.as_ref().map_or("unknown", |m| m.as_str());
    let content_encoding = metrics::content_encoding_tag(&request);
    let metrics = DecompressionMetrics::new(route.to_owned().into(), content_encoding);
    let request = request.map(|body| metrics.count_encoded(body));
    let decompression =
        RequestDecompression::new(next.map_request(|request: Request<DecompressionBody<_>>| {
            request.map(|body| Body::new(metrics.count_decoded(body)))
        }));
    let Ok(response) = decompression.oneshot(request).await;
    response.map(Body::new)
}

/// Sets `Content-Encoding` from [`COMPRESSION_PARAM`] if the request has no such header.
///
/// The value is used like a header value, so unsupported encodings are rejected the same way.
fn apply_compression_param(request: &mut Request) {
    if request.headers().contains_key(header::CONTENT_ENCODING) {
        return;
    }

    let Some(query) = request.uri().query() else {
        return;
    };
    let value = url::form_urlencoded::parse(query.as_bytes())
        .find(|(key, _)| key == COMPRESSION_PARAM)
        .map(|(_, value)| value)
        .filter(|value| !should_ignore_encoding(value.as_bytes()))
        .and_then(|value| HeaderValue::from_str(&value).ok());

    if let Some(value) = value {
        request
            .headers_mut()
            .insert(header::CONTENT_ENCODING, value);
    }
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

    fn gzip(data: &[u8]) -> Vec<u8> {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(data).unwrap();
        encoder.finish().unwrap()
    }

    fn zstd(data: &[u8]) -> Vec<u8> {
        zstd::encode_all(data, 0).unwrap()
    }

    /// Sends a request through [`decompress`] and returns the status and the body the handler read.
    async fn send(query: &str, encoding: Option<&str>, body: Vec<u8>) -> (StatusCode, Bytes) {
        let app = Router::new()
            .route(
                "/api/{project_id}/envelope/",
                post(|body: Bytes| async move { body }).route_layer(DefaultBodyLimit::max(LIMIT)),
            )
            .layer(axum::middleware::from_fn(decompress));

        let mut request = Request::post(format!("/api/42/envelope/?{query}"));
        if let Some(encoding) = encoding {
            request = request.header(header::CONTENT_ENCODING, encoding);
        }
        let request = request.body(Body::from(body)).unwrap();

        let response = app.oneshot(request).await.unwrap();
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, body)
    }

    #[tokio::test]
    async fn decompresses_with_param() {
        for (param, body) in [("gzip", gzip(ENVELOPE)), ("zstd", zstd(ENVELOPE))] {
            let query = format!("sentry_key=abc&{COMPRESSION_PARAM}={param}");
            assert_eq!(
                send(&query, None, body).await,
                (StatusCode::OK, ENVELOPE.into())
            );
        }
    }

    #[tokio::test]
    async fn passes_plain_body_without_param() {
        let result = send("sentry_key=abc", None, ENVELOPE.to_vec()).await;
        assert_eq!(result, (StatusCode::OK, ENVELOPE.into()));
    }

    #[tokio::test]
    async fn prefers_header_over_param() {
        let compressed = gzip(ENVELOPE);
        let query = format!("{COMPRESSION_PARAM}=gzip");
        let result = send(&query, Some("identity"), compressed.clone()).await;
        assert_eq!(result, (StatusCode::OK, compressed.into()));
    }

    #[tokio::test]
    async fn rejects_unsupported_param() {
        let query = format!("{COMPRESSION_PARAM}=lz4");
        let (status, _) = send(&query, None, ENVELOPE.to_vec()).await;
        assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }

    #[tokio::test]
    async fn rejects_invalid_body() {
        let mut truncated = gzip(ENVELOPE);
        truncated.truncate(truncated.len() / 2);
        let query = format!("{COMPRESSION_PARAM}=gzip");
        for body in [truncated, ENVELOPE.to_vec()] {
            let (status, _) = send(&query, None, body).await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
        }
    }

    #[tokio::test]
    async fn enforces_limit_with_param() {
        let query = format!("{COMPRESSION_PARAM}=gzip");
        let (status, _) = send(&query, None, gzip(&[b'{'; LIMIT + 1])).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    }
}
