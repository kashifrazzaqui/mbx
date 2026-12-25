use std::fs;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use mbx_ports::MbxBackend;
use mbx_project_detect::detect_runtime_capabilities;
use mbx_types::{
    AdvertiseRequest, AgentAuth, MbxError, WakeDescriptor, WakePolicy, WakeSignal, WakeStrategy,
};
use rmcp::ServiceExt;
use rmcp::model::{CustomNotification, ServerNotification};
use rmcp::service::{Peer, RoleServer};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;
use tokio_util::sync::CancellationToken;

use crate::config::{MbxMcpConfig, MbxMcpServer};
use crate::tools::{RegisterToolArgs, build_register_request};

const MAX_CHANNEL_FRAME_BYTES: usize = 64 * 1024;

/// Runs the MCP `2026-07-28` server over stdin/stdout pipes:
/// 1. Auto-detects `$PWD` and auto-registers (unless `MBX_NO_AUTO_REGISTER=1`).
/// 2. Optionally binds `config.claude_channel_socket` (`0600` UDS) to forward
///    newline-JSON `WakeSignal` frames as MCP `notifications/claude/channel`.
/// 3. Refreshes agent TTL via periodic heartbeats.
/// 4. On stdin EOF or `shutdown`, calls `unregister_agent` within 1s and removes
///    any channel socket cleanly.
pub async fn run_stdio(
    backend: Arc<dyn MbxBackend>,
    config: MbxMcpConfig,
    shutdown: CancellationToken,
) -> Result<(), MbxError> {
    let transport = rmcp::transport::io::stdio_pipes();
    run_on_transport(backend, config, transport, shutdown, true).await
}

/// Generic AsyncRead/AsyncWrite MCP server runner used by `run_stdio` and in-process tests.
pub async fn run_on_async_rw<R, W>(
    backend: Arc<dyn MbxBackend>,
    config: MbxMcpConfig,
    reader: R,
    writer: W,
    shutdown: CancellationToken,
    auto_register: bool,
) -> Result<(), MbxError>
where
    R: AsyncRead + Send + Unpin + 'static,
    W: AsyncWrite + Send + Unpin + 'static,
{
    run_on_transport(backend, config, (reader, writer), shutdown, auto_register).await
}

async fn run_on_transport<T, E, A>(
    backend: Arc<dyn MbxBackend>,
    mut config: MbxMcpConfig,
    transport: T,
    shutdown: CancellationToken,
    auto_register: bool,
) -> Result<(), MbxError>
where
    T: rmcp::transport::IntoTransport<RoleServer, E, A>,
    E: std::error::Error + Send + Sync + 'static,
{
    let channel_socket_path = config.claude_channel_socket.clone();
    if let Some(ref sock_path) = channel_socket_path
        && config.explicit_wake.is_none()
    {
        config.explicit_wake = Some(WakeDescriptor {
            strategy: WakeStrategy::ClaudeChannel,
            endpoint: Some(format!("unix://{}", sock_path.display())),
            target_id: None,
            auth_token_env: None,
            policy: WakePolicy::DirectAndUrgent,
            cooldown_secs: 10,
        });
    }

    let server = MbxMcpServer::new(backend.clone(), config);

    let env_opt_out = std::env::var("MBX_NO_AUTO_REGISTER")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);

    let mut last_detected_runtime: Option<(Option<String>, Vec<String>)> = None;

    if auto_register && !env_opt_out {
        server.set_auto_rejoin_enabled(true);
        let req = build_register_request(&server, RegisterToolArgs::default());
        let initial_rt = (
            req.runtime.current_model.clone(),
            req.runtime.available_models.clone(),
        );
        match backend.register_and_discover(req).await {
            Ok(resp) => {
                server.set_session_auth(Some(AgentAuth {
                    agent_id: resp.agent_id.clone(),
                    agent_token: resp.agent_token.clone(),
                }));
                server.notify_registered(&resp);
                last_detected_runtime = Some(initial_rt);
            }
            Err(err) => {
                tracing::warn!(error = %err, "mbx mcp stdio auto-register failed; will retry on heartbeat or first tool call");
            }
        }
    }

    let running = match server
        .clone()
        .serve_with_ct(transport, shutdown.child_token())
        .await
    {
        Ok(running) => running,
        Err(err) => {
            if let Some(ref sock_path) = channel_socket_path {
                let _ = fs::remove_file(sock_path);
            }
            if let Some(auth) = server.get_session_auth() {
                let _ = tokio::time::timeout(
                    Duration::from_secs(1),
                    backend.unregister_agent(&auth, Some("mcp stdio closed".into())),
                )
                .await;
                server.notify_unregistered(&auth.agent_id);
                server.set_session_auth(None);
            }
            if matches!(
                err,
                rmcp::service::ServerInitializeError::ConnectionClosed(_)
            ) {
                return Ok(());
            }
            return Err(MbxError::Internal(format!("MCP stdio serve failed: {err}")));
        }
    };

    let child_ct = shutdown.child_token();

    // Optional --claude-channel UDS wake listener.
    let channel_task = if let Some(ref sock_path) = channel_socket_path {
        let peer = running.peer().clone();
        let ct = child_ct.clone();
        let path = sock_path.clone();
        Some(tokio::spawn(async move {
            if let Err(err) = run_claude_channel_uds(path, peer, ct).await {
                tracing::warn!(error = %err, "claude-channel UDS wake listener stopped");
            }
        }))
    } else {
        None
    };

    // Periodic heartbeat to keep stdio session alive beyond card_ttl_secs,
    // recover transparently from TTL expiry / eviction (e.g. after laptop sleep),
    // and sync detected harness model changes when the agent has not set a manual override.
    let hb_server = server.clone();
    let hb_ct = child_ct.clone();
    let heartbeat_task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(60));
        let mut last_rt = last_detected_runtime;
        interval.tick().await;
        loop {
            tokio::select! {
                _ = hb_ct.cancelled() => break,
                _ = interval.tick() => {
                    if let Some(auth) = hb_server.get_session_auth() {
                        let mut adv = AdvertiseRequest::default();
                        let mut pending_rt = None;
                        if !hb_server.has_explicit_model_override() {
                            let detected = detect_runtime_capabilities(
                                &hb_server.config.default_harness,
                                &hb_server.config.working_dir,
                                &[],
                            );
                            let next_rt = (detected.current_model, detected.available_models);
                            if last_rt.as_ref() != Some(&next_rt) {
                                adv.current_model = Some(next_rt.0.clone());
                                adv.available_models = Some(next_rt.1.clone());
                                pending_rt = Some(next_rt);
                            }
                        }
                        match hb_server.backend.advertise_agent(&auth, adv).await {
                            Ok(_) => {
                                if let Some(rt) = pending_rt {
                                    last_rt = Some(rt);
                                }
                            }
                            Err(MbxError::Unauthorized(_)) if hb_server.is_auto_rejoin_enabled() => {
                                if let Ok(_fresh) = hb_server.ensure_stdio_rejoin(Some(&auth)).await {
                                    tracing::info!("mbx mcp stdio session re-registered cleanly after expiry/eviction");
                                    last_rt = None;
                                }
                            }
                            Err(err) => {
                                tracing::debug!(error = %err, "mbx mcp stdio heartbeat warning");
                            }
                        }
                    } else if hb_server.is_auto_rejoin_enabled()
                        && hb_server.ensure_stdio_rejoin(None).await.is_ok()
                    {
                        last_rt = None;
                    }
                }
            }
        }
    });

    // Wait until client closes stdin (EOF) or shutdown token cancels.
    let _ = running.waiting().await;

    child_ct.cancel();
    heartbeat_task.abort();
    if let Some(task) = channel_task {
        task.abort();
    }

    if let Some(ref sock_path) = channel_socket_path {
        let _ = fs::remove_file(sock_path);
    }

    // Immediate clean unregister on EOF / SIGTERM, strictly bounded to 1 second.
    if let Some(auth) = server.get_session_auth() {
        let _ = tokio::time::timeout(
            Duration::from_secs(1),
            backend.unregister_agent(&auth, Some("mcp stdio closed".into())),
        )
        .await;
        server.notify_unregistered(&auth.agent_id);
        server.set_session_auth(None);
    }

    Ok(())
}

async fn run_claude_channel_uds(
    sock_path: PathBuf,
    peer: Peer<RoleServer>,
    shutdown: CancellationToken,
) -> Result<(), std::io::Error> {
    if let Some(parent) = sock_path.parent()
        && !parent.as_os_str().is_empty()
        && !parent.exists()
    {
        fs::create_dir_all(parent)?;
        #[cfg(unix)]
        {
            fs::set_permissions(parent, fs::Permissions::from_mode(0o700))?;
        }
    }
    if sock_path.exists() {
        let _ = fs::remove_file(&sock_path);
    }

    let listener = UnixListener::bind(&sock_path)?;
    #[cfg(unix)]
    {
        fs::set_permissions(&sock_path, fs::Permissions::from_mode(0o600))?;
    }

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            accepted = listener.accept() => {
                let Ok((stream, _)) = accepted else { break };
                let peer_clone = peer.clone();
                tokio::spawn(async move {
                    let (reader, mut writer) = stream.into_split();
                    let br = BufReader::new(reader);
                    let mut buf = Vec::new();
                    let read_res = br
                        .take(MAX_CHANNEL_FRAME_BYTES as u64)
                        .read_until(b'\n', &mut buf)
                        .await;
                    let reply = match read_res {
                        Ok(0) => serde_json::json!({"ok": false, "status": "failed", "detail": "empty frame"}),
                        Ok(_) => match serde_json::from_slice::<WakeSignal>(&buf) {
                            Ok(signal) => {
                                let status = if signal.urgent { "steered" } else { "woken" };
                                let params = serde_json::json!({
                                    "content": signal.prompt,
                                    "meta": {
                                        "sender_id": signal.sender_id,
                                        "summary": signal.summary,
                                        "reference_id": signal.reference_id,
                                        "thread_id": signal.thread_id,
                                        "urgent": signal.urgent,
                                    }
                                });
                                let notif = ServerNotification::CustomNotification(
                                    CustomNotification::new("notifications/claude/channel", Some(params)),
                                );
                                match peer_clone.send_notification(notif).await {
                                    Ok(()) => serde_json::json!({"ok": true, "status": status, "detail": null}),
                                    Err(err) => serde_json::json!({
                                        "ok": false,
                                        "status": "failed",
                                        "detail": format!("failed to emit channel notification: {err}")
                                    }),
                                }
                            }
                            Err(err) => serde_json::json!({
                                "ok": false,
                                "status": "failed",
                                "detail": format!("invalid WakeSignal JSON: {err}")
                            }),
                        },
                        Err(err) => serde_json::json!({
                            "ok": false,
                            "status": "failed",
                            "detail": format!("read error: {err}")
                        }),
                    };
                    let mut out = serde_json::to_vec(&reply).unwrap_or_default();
                    out.push(b'\n');
                    let _ = writer.write_all(&out).await;
                    let _ = writer.flush().await;
                });
            }
        }
    }

    let _ = fs::remove_file(&sock_path);
    Ok(())
}
