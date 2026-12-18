use axum::extract::{DefaultBodyLimit, Query};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{MethodRouter, post};
use relay_config::ConfigSnapshot;
use relay_conventions::attributes::{SENTRY__ENVIRONMENT, SENTRY__RELEASE};
use relay_dynamic_config::Feature;
use serde::Deserialize;

use crate::endpoints::common;
use crate::envelope::ContentType;
use crate::extractors::{IntegrationBuilder, RawContentType};
use crate::integrations::LogsIntegration;
use crate::service::ServiceState;

#[derive(Debug, Deserialize)]
struct BrowserReportQuery {
    sentry_release: Option<String>,
    sentry_environment: Option<String>,
}

async fn handle(
    content_type: RawContentType,
    Query(query): Query<BrowserReportQuery>,
    state: ServiceState,
    builder: IntegrationBuilder,
) -> axum::response::Result<impl IntoResponse> {
    if !matches!(
        content_type.as_ref().parse::<ContentType>(),
        Ok(ContentType::BrowserReport | ContentType::CspReport)
    ) {
        return Ok(StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }

    let release = query
        .sentry_release
        .filter(|release| relay_event_normalization::validate_release(release).is_ok());

    let environment = query
        .sentry_environment
        .filter(|env| relay_event_normalization::validate_environment(env).is_ok());

    let envelope = builder
        .with_type(LogsIntegration::BrowserReport)
        .with_header_opt(SENTRY__RELEASE, release)
        .with_header_opt(SENTRY__ENVIRONMENT, environment)
        .with_required_feature(Feature::BrowserReportIngestion)
        .build();

    common::handle_envelope(&state, envelope)
        .await?
        .ignore_rate_limits();

    Ok(StatusCode::OK)
}

fn route(config: &ConfigSnapshot) -> MethodRouter<ServiceState> {
    post(handle).route_layer(DefaultBodyLimit::max(config.max_container_size()))
}

pub fn routes(config: &ConfigSnapshot) -> axum::Router<ServiceState> {
    axum::Router::new()
        .route("/reporting", route(config))
        .route("/reporting/", route(config))
}
