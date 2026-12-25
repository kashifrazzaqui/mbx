use std::fs;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::Duration;

use axum::Router;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoServerBuilder;
use hyper_util::server::graceful::GracefulShutdown;
use hyper_util::service::TowerToHyperService;
use mbx_types::MbxError;
use tokio::net::{TcpListener, UnixListener};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

/// Binds a `0600` Unix Domain Socket listener, creating its parent directory (`0700`) if needed.
pub fn bind_uds(socket_path: &Path) -> Result<UnixListener, MbxError> {
    if let Some(parent) = socket_path.parent()
        && !parent.as_os_str().is_empty()
        && !parent.exists()
    {
        fs::create_dir_all(parent)
            .map_err(|e| MbxError::Internal(format!("failed to create socket dir: {e}")))?;
        #[cfg(unix)]
        {
            fs::set_permissions(parent, fs::Permissions::from_mode(0o700))
                .map_err(|e| MbxError::Internal(format!("failed to chmod socket dir 0700: {e}")))?;
        }
    }

    let listener = UnixListener::bind(socket_path).map_err(|e| {
        MbxError::Internal(format!("failed to bind UDS {}: {e}", socket_path.display()))
    })?;
    #[cfg(unix)]
    {
        fs::set_permissions(socket_path, fs::Permissions::from_mode(0o600)).map_err(|e| {
            let _ = fs::remove_file(socket_path);
            MbxError::Internal(format!(
                "failed to chmod UDS {} to 0600: {e}",
                socket_path.display()
            ))
        })?;
    }
    Ok(listener)
}

/// Serves an already-bound `UnixListener` until `shutdown` triggers, supporting HTTP/1.1 + HTTP/2.
pub async fn serve_uds_listener(
    listener: UnixListener,
    router: Router,
    shutdown: CancellationToken,
) {
    let graceful = GracefulShutdown::new();
    let builder = AutoServerBuilder::new(TokioExecutor::new());
    let mut conns = JoinSet::new();

    loop {
        while conns.try_join_next().is_some() {}
        tokio::select! {
            _ = shutdown.cancelled() => break,
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((stream, _addr)) => {
                        let io = TokioIo::new(stream);
                        let svc = TowerToHyperService::new(router.clone());
                        let conn = builder.serve_connection_with_upgrades(io, svc);
                        let fut = graceful.watch(conn.into_owned());
                        conns.spawn(async move {
                            if let Err(err) = fut.await {
                                tracing::debug!(error = %err, "UDS connection closed with error");
                            }
                        });
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "UDS accept error");
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                }
            }
        }
    }

    let _ = tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, graceful.shutdown()).await;
    conns.abort_all();
    while conns.join_next().await.is_some() {}
}

/// Binds a `0600` Unix Domain Socket at `socket_path` and serves `router` until `shutdown`.
pub async fn serve_uds(
    socket_path: &Path,
    router: Router,
    shutdown: CancellationToken,
) -> Result<(), MbxError> {
    let listener = bind_uds(socket_path)?;
    serve_uds_listener(listener, router, shutdown).await;
    Ok(())
}

/// Serves an Axum router over TCP supporting HTTP/2 (`h2c`) and HTTP/1.1 auto-detect until `shutdown`.
pub async fn serve_tcp(
    listener: TcpListener,
    router: Router,
    shutdown: CancellationToken,
) -> Result<(), MbxError> {
    let graceful = GracefulShutdown::new();
    let builder = AutoServerBuilder::new(TokioExecutor::new());
    let mut conns = JoinSet::new();

    loop {
        while conns.try_join_next().is_some() {}
        tokio::select! {
            _ = shutdown.cancelled() => break,
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((stream, _addr)) => {
                        let _ = stream.set_nodelay(true);
                        let io = TokioIo::new(stream);
                        let svc = TowerToHyperService::new(router.clone());
                        let conn = builder.serve_connection_with_upgrades(io, svc);
                        let fut = graceful.watch(conn.into_owned());
                        conns.spawn(async move {
                            if let Err(err) = fut.await {
                                tracing::debug!(error = %err, "TCP connection closed with error");
                            }
                        });
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "TCP accept error");
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                }
            }
        }
    }

    let _ = tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, graceful.shutdown()).await;
    conns.abort_all();
    while conns.join_next().await.is_some() {}
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use bytes::Bytes;
    use http::{Method, Request, StatusCode, header};
    use http_body_util::{BodyExt, Full};
    use mbx_audit::AuditLog;
    use mbx_blobs::MemoryBlobStore;
    use mbx_broker::{MbxBroker, MbxBrokerDeps};
    use mbx_clock::FakeClock;
    use mbx_crypto::NodeKeypair;
    use mbx_ports::{NoopPeerSync, NoopScrubber};
    use mbx_project_detect::FakeProcessProbe;
    use mbx_store_sqlite::SqliteMbxStore;
    use mbx_types::{
        MbxConfig, RegisterRequest, RegisterResponse, RuntimeCapabilities, SendRequest,
    };
    use mbx_wake::{WakeCoordinator, WakeCoordinatorConfig};
    use tempfile::TempDir;
    use tokio::net::UnixStream;
    use zeroize::Zeroizing;

    use crate::agent_routes::{HEADER_BLOB_NAME, agent_router};
    use crate::middleware::{HEADER_AGENT_ID, HEADER_AGENT_TOKEN, harden_loopback_router};

    async fn make_broker() -> Arc<MbxBroker> {
        let clock = FakeClock::at_epoch_ms(1_700_000_000_000);
        let store = Arc::new(SqliteMbxStore::in_memory().await.unwrap());
        Arc::new(
            MbxBroker::new(MbxBrokerDeps {
                config: MbxConfig::default(),
                store,
                blobs: Arc::new(MemoryBlobStore::new(64)),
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
    async fn should_serve_agent_router_over_0600_uds_and_h2c_tcp_with_blobs_and_sse() {
        let broker = make_broker().await;
        let dir = TempDir::new().unwrap();
        let sock = dir.path().join("mbx.sock");
        let shutdown = CancellationToken::new();

        // Start UDS server.
        let uds_listener = bind_uds(&sock).unwrap();
        #[cfg(unix)]
        {
            let mode = fs::metadata(&sock).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
        let uds_task = tokio::spawn(serve_uds_listener(
            uds_listener,
            agent_router(broker.clone(), 64),
            shutdown.clone(),
        ));

        // Start hardened loopback TCP server (HTTP/1.1 + HTTP/2 h2c auto).
        let tcp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tcp_addr = tcp_listener.local_addr().unwrap();
        let token = Zeroizing::new("mbx_tok_h2c_test".to_owned());
        let tcp_router = harden_loopback_router(
            agent_router(broker.clone(), 64),
            token.clone(),
            vec!["127.0.0.1".into(), "localhost".into()],
        );
        let tcp_task = tokio::spawn(serve_tcp(tcp_listener, tcp_router, shutdown.clone()));

        // 1. Register over UDS (no Bearer token required).
        let stream = UnixStream::connect(&sock).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });

        let reg_body = serde_json::to_vec(&RegisterRequest {
            agent_id: Some("peer-a".into()),
            session_uuid: None,
            project_dir: dir.path().to_string_lossy().into_owned(),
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
            summary: "UDS peer".into(),
            current_task: None,
        })
        .unwrap();
        let resp = sender
            .send_request(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/agents/register")
                    .header(header::HOST, "localhost")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Full::new(Bytes::from(reg_body)))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let reg: RegisterResponse = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(reg.agent_id, "peer-a");

        // 2. Anti-spoofing path mismatch on PUT /v1/agents/other/card -> 403.
        let spoof_resp = sender
            .send_request(
                Request::builder()
                    .method(Method::PUT)
                    .uri("/v1/agents/other-peer/card")
                    .header(header::HOST, "localhost")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(HEADER_AGENT_ID, "peer-a")
                    .header(HEADER_AGENT_TOKEN, &reg.agent_token)
                    .body(Full::new(Bytes::from_static(b"{}")))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(spoof_resp.status(), StatusCode::FORBIDDEN);

        // 3. Blob upload + download + oversized 413.
        let put_blob_resp = sender
            .send_request(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/blobs")
                    .header(header::HOST, "localhost")
                    .header(HEADER_AGENT_ID, "peer-a")
                    .header(HEADER_AGENT_TOKEN, &reg.agent_token)
                    .header(HEADER_BLOB_NAME, "patch.diff")
                    .header(header::CONTENT_TYPE, "text/x-diff")
                    .body(Full::new(Bytes::from_static(b"diff --git a b")))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(put_blob_resp.status(), StatusCode::OK);
        let blob_ref: mbx_types::BlobRef = serde_json::from_slice(
            &put_blob_resp
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes(),
        )
        .unwrap();
        assert_eq!(blob_ref.name, "patch.diff");

        let too_big_resp = sender
            .send_request(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/blobs")
                    .header(header::HOST, "localhost")
                    .header(HEADER_AGENT_ID, "peer-a")
                    .header(HEADER_AGENT_TOKEN, &reg.agent_token)
                    .body(Full::new(Bytes::from(vec![b'x'; 128])))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(too_big_resp.status(), StatusCode::PAYLOAD_TOO_LARGE);

        // 4. Verify HTTP/2 prior-knowledge (`h2c`) works on loopback TCP AND /admin/v1/status returns 404.
        let h2_client = reqwest::Client::builder()
            .http2_prior_knowledge()
            .build()
            .unwrap();
        let h2_health = h2_client
            .get(format!("http://{tcp_addr}/healthz"))
            .send()
            .await
            .unwrap();
        assert_eq!(h2_health.status(), StatusCode::OK);
        assert_eq!(h2_health.version(), http::Version::HTTP_2);

        let admin_404 = h2_client
            .get(format!("http://{tcp_addr}/admin/v1/status"))
            .header(header::AUTHORIZATION, format!("Bearer {}", token.as_str()))
            .send()
            .await
            .unwrap();
        assert_eq!(admin_404.status(), StatusCode::NOT_FOUND);

        // 5. Verify live SSE event stream delivers live MessageSent event over TCP.
        let mut sse_resp = h2_client
            .get(format!("http://{tcp_addr}/v1/events?agent=peer-a"))
            .header(header::AUTHORIZATION, format!("Bearer {}", token.as_str()))
            .send()
            .await
            .unwrap();
        assert_eq!(sse_resp.status(), StatusCode::OK);

        // Trigger a self-addressed message to emit MessageSent on the broker.
        let _ = broker
            .send_and_wake_op(
                &mbx_types::AgentAuth {
                    agent_id: "peer-a".into(),
                    agent_token: reg.agent_token.clone(),
                },
                SendRequest {
                    to: vec!["peer-a".into()],
                    subject: "SSE test".into(),
                    body_md: "hello sse".into(),
                    priority: mbx_types::MessagePriority::Normal,
                    thread_id: None,
                    reply_to: None,
                    ack_required: false,
                    blobs: vec![],
                    max_hops: None,
                    ttl_secs: None,
                },
            )
            .await
            .unwrap();

        let chunk = tokio::time::timeout(Duration::from_secs(2), sse_resp.chunk())
            .await
            .expect("SSE chunk within timeout")
            .unwrap()
            .expect("non-empty SSE chunk");
        let text = String::from_utf8_lossy(&chunk);
        assert!(text.contains("event: message_sent"), "got SSE: {text}");
        assert!(text.contains("SSE test"), "got SSE: {text}");

        shutdown.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(3), uds_task).await;
        let _ = tokio::time::timeout(Duration::from_secs(3), tcp_task).await;
    }
}
