use std::time::Duration;

use axum::http::{HeaderName, Method};
use tower_http::cors::{Any, CorsLayer};

/// Creates a preconfigured CORS middleware builder for ingestion and upload requests.
///
/// Allows Sentry and TUS request headers and exposes their response headers.
pub fn cors() -> CorsLayer {
    CorsLayer::new()
        // This should also contain GET for the /store/ endpoint. Axum emits a correct "allow"
        // header for this. In practice, this is not an issue, so we can be more restrictive.
        .allow_methods([Method::POST, Method::HEAD, Method::PATCH])
        .allow_headers([
            HeaderName::from_static("x-sentry-auth"),
            HeaderName::from_static("x-requested-with"),
            HeaderName::from_static("x-forwarded-for"),
            HeaderName::from_static("origin"),
            HeaderName::from_static("referer"),
            HeaderName::from_static("accept"),
            HeaderName::from_static("content-type"),
            HeaderName::from_static("authentication"),
            HeaderName::from_static("authorization"),
            HeaderName::from_static("content-encoding"),
            HeaderName::from_static("transfer-encoding"),
            HeaderName::from_static("tus-resumable"),
            HeaderName::from_static("upload-length"),
            HeaderName::from_static("upload-defer-length"),
            HeaderName::from_static("upload-offset"),
            HeaderName::from_static("upload-metadata"),
            HeaderName::from_static("x-decoded-content-length"),
        ])
        .allow_origin(Any)
        .expose_headers([
            HeaderName::from_static("x-sentry-error"),
            HeaderName::from_static("x-sentry-rate-limits"),
            HeaderName::from_static("retry-after"),
            HeaderName::from_static("location"),
            HeaderName::from_static("tus-resumable"),
            HeaderName::from_static("tus-version"),
            HeaderName::from_static("tus-extension"),
            HeaderName::from_static("upload-length"),
            HeaderName::from_static("upload-defer-length"),
            HeaderName::from_static("upload-offset"),
            HeaderName::from_static("upload-chunk-granularity"),
            HeaderName::from_static("upload-min-chunk-size"),
            HeaderName::from_static("upload-max-chunk-size"),
        ])
        .max_age(Duration::from_secs(3600))
}
