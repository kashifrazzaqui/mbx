use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use mbx_audit::{AuditAction, AuditFilter};
use mbx_ports::{MbxAdminBackend, MbxBackend};
use mbx_types::MbxError;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::error::ApiError;

#[derive(Clone)]
struct AdminState {
    admin: Arc<dyn MbxAdminBackend>,
    agent: Arc<dyn MbxBackend>,
    shutdown: Option<CancellationToken>,
}

#[derive(Debug, Default, Deserialize)]
struct ReasonBody {
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct DebugToggleBody {
    #[serde(default)]
    enabled: Option<bool>,
}

#[derive(Debug, Default, Deserialize)]
struct AuditQuery {
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    actor: Option<String>,
    #[serde(default)]
    action: Option<AuditAction>,
    #[serde(default)]
    denied_only: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct EvictResponse {
    pub evicted: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DebugToggleResponse {
    pub debug_enabled: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ShutdownResponse {
    pub shutting_down: bool,
}

fn parse_optional_json<T: DeserializeOwned + Default>(body: &Bytes) -> Result<T, ApiError> {
    if body.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(T::default());
    }
    serde_json::from_slice(body)
        .map_err(|e| ApiError(MbxError::InvalidInput(format!("invalid JSON body: {e}"))))
}

/// Builds the Admin-only Axum router (`/healthz`, `/admin/v1/*`).
/// MUST be mounted exclusively on `0600` `<mbx.home>/run/admin.sock` — NEVER on TCP or `mbx.sock`.
pub fn admin_router(
    admin: Arc<dyn MbxAdminBackend>,
    agent: Arc<dyn MbxBackend>,
    shutdown: Option<CancellationToken>,
) -> Router {
    let state = AdminState {
        admin,
        agent,
        shutdown,
    };

    Router::new()
        .route("/healthz", get(healthz))
        .route("/admin/v1/status", get(admin_status))
        .route("/admin/v1/agents/{agent_id}/evict", post(evict_agent))
        .route("/admin/v1/pause", post(pause))
        .route("/admin/v1/resume", post(resume))
        .route("/admin/v1/purge", post(purge))
        .route("/admin/v1/audit", get(recent_audit))
        .route("/admin/v1/audit/verify", get(verify_audit))
        .route("/admin/v1/debug", get(debug_snapshot))
        .route("/admin/v1/debug/toggle", post(debug_toggle))
        .route("/admin/v1/shutdown", post(shutdown_hub))
        .with_state(state)
}

async fn healthz(State(state): State<AdminState>) -> Result<impl IntoResponse, ApiError> {
    let health = state.agent.health().await?;
    Ok(Json(health))
}

async fn admin_status(State(state): State<AdminState>) -> Result<impl IntoResponse, ApiError> {
    let status = state.admin.admin_status().await?;
    Ok(Json(status))
}

async fn evict_agent(
    State(state): State<AdminState>,
    Path(agent_id): Path<String>,
    body: Bytes,
) -> Result<impl IntoResponse, ApiError> {
    let req: ReasonBody = parse_optional_json(&body)?;
    let evicted = state.admin.evict_agent(&agent_id, req.reason).await?;
    Ok(Json(EvictResponse { evicted }))
}

async fn pause(
    State(state): State<AdminState>,
    body: Bytes,
) -> Result<impl IntoResponse, ApiError> {
    let req: ReasonBody = parse_optional_json(&body)?;
    let status = state.admin.pause(req.reason).await?;
    Ok(Json(status))
}

async fn resume(State(state): State<AdminState>) -> Result<impl IntoResponse, ApiError> {
    let status = state.admin.resume().await?;
    Ok(Json(status))
}

async fn purge(State(state): State<AdminState>) -> Result<impl IntoResponse, ApiError> {
    let result = state.admin.purge_expired().await?;
    Ok(Json(result))
}

async fn recent_audit(
    State(state): State<AdminState>,
    Query(query): Query<AuditQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let filter = AuditFilter {
        limit: query.limit,
        actor: query.actor,
        action: query.action,
        denied_only: query.denied_only,
    };
    let entries = state.admin.recent_audit(&filter).await?;
    Ok(Json(entries))
}

async fn verify_audit(State(state): State<AdminState>) -> Result<impl IntoResponse, ApiError> {
    let check = state.admin.verify_audit().await?;
    Ok(Json(check))
}

async fn debug_snapshot(State(state): State<AdminState>) -> Result<impl IntoResponse, ApiError> {
    let snap = state.admin.debug_snapshot().await?;
    Ok(Json(snap))
}

async fn debug_toggle(
    State(state): State<AdminState>,
    body: Bytes,
) -> Result<impl IntoResponse, ApiError> {
    let req: DebugToggleBody = parse_optional_json(&body)?;
    let next = match req.enabled {
        Some(v) => v,
        None => !state.admin.admin_status().await?.debug_enabled,
    };
    let debug_enabled = state.admin.set_debug_enabled(next).await?;
    Ok(Json(DebugToggleResponse { debug_enabled }))
}

async fn shutdown_hub(State(state): State<AdminState>) -> Result<impl IntoResponse, ApiError> {
    let Some(token) = state.shutdown else {
        return Err(ApiError(MbxError::InvalidInput(
            "shutdown is not wired on this admin router".into(),
        )));
    };
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        token.cancel();
    });
    Ok(Json(ShutdownResponse {
        shutting_down: true,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode, header};
    use http_body_util::BodyExt;
    use mbx_audit::AuditLog;
    use mbx_blobs::MemoryBlobStore;
    use mbx_broker::{MbxBroker, MbxBrokerDeps};
    use mbx_clock::FakeClock;
    use mbx_crypto::NodeKeypair;
    use mbx_ports::{NoopPeerSync, NoopScrubber};
    use mbx_project_detect::FakeProcessProbe;
    use mbx_store_sqlite::SqliteMbxStore;
    use mbx_types::{
        AdminStatusResponse, DebugSnapshot, MbxConfig, RegisterRequest, RuntimeCapabilities,
    };
    use mbx_wake::{WakeCoordinator, WakeCoordinatorConfig};
    use tower::ServiceExt;

    async fn make_broker() -> Arc<MbxBroker> {
        let clock = FakeClock::at_epoch_ms(1_700_000_000_000);
        let store = Arc::new(SqliteMbxStore::in_memory().await.unwrap());
        Arc::new(
            MbxBroker::new(MbxBrokerDeps {
                config: MbxConfig::default(),
                store,
                blobs: Arc::new(MemoryBlobStore::new(1024)),
                audit: Arc::new(AuditLog::in_memory(64)),
                clock: clock.shared(),
                keypair: Arc::new(NodeKeypair::generate()),
                scrubber: Arc::new(NoopScrubber),
                wake: Arc::new(WakeCoordinator::empty(
                    clock.shared(),
                    WakeCoordinatorConfig::default(),
                )),
                process_probe: Arc::new(FakeProcessProbe::default()),
                peer_sync: Arc::new(NoopPeerSync),
            })
            .unwrap(),
        )
    }

    #[tokio::test]
    async fn should_expose_admin_routes_gate_debug_until_toggled_and_trigger_shutdown() {
        let broker = make_broker().await;
        let _ = broker
            .register_and_discover_op(RegisterRequest {
                agent_id: Some("evict-me".into()),
                session_uuid: None,
                project_dir: "/tmp/p".into(),
                git_root: None,
                git_repo: None,
                git_branch: None,
                detected_stack: vec![],
                runtime: RuntimeCapabilities {
                    harness: "codex".into(),
                    ..Default::default()
                },
                capabilities: vec![],
                extra_swarms: vec![],
                wake: None,
                pid: None,
                summary: String::new(),
                current_task: None,
            })
            .await
            .unwrap();

        let shutdown = CancellationToken::new();
        let app = admin_router(broker.clone(), broker.clone(), Some(shutdown.clone()));

        // Debug starts disabled -> 403 Forbidden.
        let dbg_403 = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/admin/v1/debug")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(dbg_403.status(), StatusCode::FORBIDDEN);

        // Toggle with empty body enables debug.
        let toggle_on = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/admin/v1/debug/toggle")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(toggle_on.status(), StatusCode::OK);
        let toggled: DebugToggleResponse =
            serde_json::from_slice(&toggle_on.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert!(toggled.debug_enabled);

        // Now debug snapshot returns 200.
        let dbg_200 = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/admin/v1/debug")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(dbg_200.status(), StatusCode::OK);
        let snap: DebugSnapshot =
            serde_json::from_slice(&dbg_200.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(snap.active_cards.len(), 1);

        // Pause -> status reflects paused -> resume.
        let pause_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/admin/v1/pause")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"reason":"maintenance"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(pause_resp.status(), StatusCode::OK);
        let paused_status: AdminStatusResponse =
            serde_json::from_slice(&pause_resp.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert!(paused_status.paused);
        assert_eq!(paused_status.pause_reason.as_deref(), Some("maintenance"));

        let resume_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/admin/v1/resume")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resume_resp.status(), StatusCode::OK);

        // Evict + verify audit.
        let evict_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/admin/v1/agents/evict-me/evict")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(evict_resp.status(), StatusCode::OK);
        let ev: EvictResponse =
            serde_json::from_slice(&evict_resp.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert!(ev.evicted);

        let audit_verify = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/admin/v1/audit/verify")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(audit_verify.status(), StatusCode::OK);
        let chain: mbx_audit::ChainVerification =
            serde_json::from_slice(&audit_verify.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert!(chain.valid);
        assert!(chain.checked_entries >= 4);

        // Shutdown cancels token.
        assert!(!shutdown.is_cancelled());
        let sd_resp = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/admin/v1/shutdown")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(sd_resp.status(), StatusCode::OK);
        tokio::time::timeout(Duration::from_secs(1), shutdown.cancelled())
            .await
            .expect("shutdown token should cancel cleanly");
    }
}
