use std::sync::Arc;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, Method, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use mbx_crypto::constant_time_str_eq;
use mbx_types::{AgentAuth, MbxError};
use zeroize::Zeroizing;

use crate::error::ApiError;

pub const HEADER_AGENT_ID: &str = "x-mbx-agent-id";
pub const HEADER_AGENT_TOKEN: &str = "x-mbx-agent-token";

#[derive(Clone)]
struct LoopbackSecurityState {
    bearer_token: Arc<Zeroizing<String>>,
    allowed_hosts: Arc<Vec<String>>,
}

/// Wraps an Axum router (Agent routes + optional `/mcp` service) with:
/// 1. Strict `Origin` header rejection (`403 Forbidden` if present — blocks browser CSRF)
/// 2. Strict `Host` header allow-list check (`403 Forbidden` — blocks DNS rebinding)
/// 3. Constant-time `Authorization: Bearer <token>` verification (`401 Unauthorized`, exempting `GET /healthz`).
pub fn harden_loopback_router(
    inner: Router,
    bearer_token: Zeroizing<String>,
    allowed_hosts: Vec<String>,
) -> Router {
    let state = LoopbackSecurityState {
        bearer_token: Arc::new(bearer_token),
        allowed_hosts: Arc::new(
            allowed_hosts
                .into_iter()
                .map(|h| h.to_ascii_lowercase())
                .collect(),
        ),
    };
    inner.layer(middleware::from_fn_with_state(state, loopback_guard))
}

async fn loopback_guard(
    State(state): State<LoopbackSecurityState>,
    req: Request,
    next: Next,
) -> Response {
    let headers = req.headers();

    // 1. Browser CSRF defense: reject ANY request carrying an `Origin` header.
    if headers.contains_key(header::ORIGIN) {
        return ApiError(MbxError::Forbidden(
            "browser Origin header is not permitted on local mbx loopback API".into(),
        ))
        .into_response();
    }

    // 2. DNS-rebinding defense: validate Host header (or HTTP/2 :authority URI host).
    let host_raw = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .or_else(|| req.uri().authority().map(|a| a.as_str()));

    let Some(host_str) = host_raw else {
        return ApiError(MbxError::Forbidden("missing Host header".into())).into_response();
    };
    let normalized_host = strip_host_port(host_str).to_ascii_lowercase();
    if !state.allowed_hosts.iter().any(|h| h == &normalized_host) {
        return ApiError(MbxError::Forbidden(format!(
            "Host '{normalized_host}' is not in mbx.http.allowed_hosts"
        )))
        .into_response();
    }

    // 3. Constant-time Bearer token verification (exempting unauthenticated GET /healthz).
    let is_healthz = req.method() == Method::GET && req.uri().path() == "/healthz";
    if !is_healthz {
        let presented = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "));
        match presented {
            Some(tok) if constant_time_str_eq(tok, state.bearer_token.as_str()) => {}
            _ => {
                return ApiError(MbxError::Unauthorized(
                    "missing or invalid Bearer token (see ~/.mbx/mbx.token)".into(),
                ))
                .into_response();
            }
        }
    }

    next.run(req).await
}

fn strip_host_port(authority: &str) -> &str {
    let trimmed = authority.trim();
    if let Some(after_open) = trimmed.strip_prefix('[') {
        if let Some((ipv6, _)) = after_open.split_once(']') {
            return ipv6;
        }
        return trimmed;
    }
    match trimmed.rsplit_once(':') {
        Some((host, port)) if !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()) => host,
        _ => trimmed,
    }
}

/// Extracts optional `AgentAuth` from `X-Mbx-Agent-Id` + `X-Mbx-Agent-Token`
/// (or `Authorization: Bearer <mbx_ag_...>` on UDS when `X-Mbx-Agent-Id` is present).
pub fn extract_optional_agent_auth(headers: &HeaderMap) -> Option<AgentAuth> {
    let agent_id = headers
        .get(HEADER_AGENT_ID)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())?;

    let token = headers
        .get(HEADER_AGENT_TOKEN)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            headers
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.strip_prefix("Bearer "))
                .filter(|s| s.starts_with("mbx_ag_"))
        })?;

    Some(AgentAuth {
        agent_id: agent_id.to_owned(),
        agent_token: token.to_owned(),
    })
}

pub fn extract_required_agent_auth(headers: &HeaderMap) -> Result<AgentAuth, ApiError> {
    extract_optional_agent_auth(headers).ok_or_else(|| {
        ApiError(MbxError::Unauthorized(
            "missing X-Mbx-Agent-Id / X-Mbx-Agent-Token headers".into(),
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::StatusCode;
    use axum::routing::get;
    use tower::ServiceExt;

    #[tokio::test]
    async fn should_enforce_origin_host_and_constant_time_bearer_on_loopback_router() {
        let app = harden_loopback_router(
            Router::new()
                .route("/healthz", get(|| async { "ok" }))
                .route("/v1/agents", get(|| async { "agents" })),
            Zeroizing::new("mbx_tok_secret123".to_owned()),
            vec!["127.0.0.1".into(), "localhost".into()],
        );

        // Origin header -> 403 Forbidden
        let req_origin = Request::builder()
            .uri("/v1/agents")
            .header(header::HOST, "127.0.0.1:8775")
            .header(header::ORIGIN, "https://evil.example")
            .header(header::AUTHORIZATION, "Bearer mbx_tok_secret123")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(req_origin).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );

        // Non-loopback Host (DNS rebinding) -> 403 Forbidden
        let req_bad_host = Request::builder()
            .uri("/v1/agents")
            .header(header::HOST, "rebind.evil.com:8775")
            .header(header::AUTHORIZATION, "Bearer mbx_tok_secret123")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(req_bad_host).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );

        // Missing Bearer token -> 401 Unauthorized (except /healthz -> 200 OK)
        let req_no_tok = Request::builder()
            .uri("/v1/agents")
            .header(header::HOST, "localhost:8775")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(req_no_tok).await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );

        let req_health = Request::builder()
            .uri("/healthz")
            .header(header::HOST, "127.0.0.1:8775")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(req_health).await.unwrap().status(),
            StatusCode::OK
        );

        // Valid loopback Host + Bearer token -> 200 OK
        let req_ok = Request::builder()
            .uri("/v1/agents")
            .header(header::HOST, "127.0.0.1:8775")
            .header(header::AUTHORIZATION, "Bearer mbx_tok_secret123")
            .body(Body::empty())
            .unwrap();
        assert_eq!(app.oneshot(req_ok).await.unwrap().status(), StatusCode::OK);
    }
}
