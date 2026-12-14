//! HTTP/WebSocket server surface. Health and metrics are available in every
//! mode; `/v1/stream` is wired to the market-data hub in the streaming module.

use crate::config::{GatewayConfig, token_eq};
use crate::metrics::{Metrics, now_unix_ms};
use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde::Serialize;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone)]
pub struct HttpState {
    pub config: Arc<GatewayConfig>,
    pub metrics: Arc<Metrics>,
}

impl HttpState {
    pub fn new(config: Arc<GatewayConfig>, metrics: Arc<Metrics>) -> Self {
        Self { config, metrics }
    }
}

#[derive(Serialize)]
struct Health {
    status: &'static str,
    service: &'static str,
    protocol: u32,
    ts: i64,
    uptime_ms: i64,
}

pub fn router(state: HttpState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/metrics", get(metrics_text))
        .with_state(state)
}

async fn healthz(State(state): State<HttpState>) -> impl IntoResponse {
    axum::Json(Health {
        status: "ok",
        service: "digitrade-gateway",
        protocol: digitrade_proto::PROTOCOL_VERSION,
        ts: now_unix_ms(),
        uptime_ms: now_unix_ms().saturating_sub(state.metrics.started_unix_ms()),
    })
}

async fn metrics_text(State(state): State<HttpState>, headers: HeaderMap) -> Response {
    // Loopback metrics are unauthenticated for local scrape convenience. If a
    // operator explicitly opts into a non-loopback bind, require the same
    // bearer token as the stream endpoint.
    if state.config.public_bind_warning_acknowledged
        && !bearer_authorized(&headers, &state.config.token)
    {
        return (StatusCode::UNAUTHORIZED, "bearer token required").into_response();
    }
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        state.metrics.render_prometheus(),
    )
        .into_response()
}

pub fn bearer_authorized(headers: &HeaderMap, expected_token: &str) -> bool {
    let Some(value) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let Some(token) = value.strip_prefix("Bearer ") else {
        return false;
    };
    token_eq(token.trim(), expected_token)
}

pub fn origin_allowed(origin: Option<&str>, config: &GatewayConfig) -> bool {
    match origin {
        // Non-browser clients do not send Origin. They still have to present
        // the bearer token in the first protocol frame.
        None => true,
        Some(origin) => config
            .allowed_origins
            .iter()
            .any(|allowed| allowed == origin),
    }
}

pub fn header_origin(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::ORIGIN)
        .and_then(|value| value.to_str().ok())
}

pub fn internal_error(error: impl std::fmt::Display) -> Response<Body> {
    (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response()
}

pub fn unix_ms_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ConfigSources;
    use axum::http::HeaderValue;

    fn test_config() -> GatewayConfig {
        GatewayConfig::from_sources(&ConfigSources::from_pairs([(
            "DIGITRADE_GATEWAY_TOKEN",
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        )]))
        .unwrap()
    }

    #[test]
    fn bearer_header_must_match_exactly() {
        let config = test_config();
        let mut headers = HeaderMap::new();
        assert!(!bearer_authorized(&headers, &config.token));
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer wrong"),
        );
        assert!(!bearer_authorized(&headers, &config.token));
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {}", config.token)).unwrap(),
        );
        assert!(bearer_authorized(&headers, &config.token));
    }

    #[test]
    fn origins_are_exact_match_not_prefix() {
        let config = test_config();
        assert!(origin_allowed(Some("http://localhost:5174"), &config));
        assert!(origin_allowed(Some("digitrade-desktop://app"), &config));
        assert!(!origin_allowed(Some("http://localhost:5174.evil"), &config));
        assert!(!origin_allowed(Some("http://localhost:5174/"), &config));
        assert!(origin_allowed(None, &config));
    }
}
