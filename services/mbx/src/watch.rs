use std::io::{self, Write};

use chrono::Local;
use mbx_http::MbxClient;
use mbx_ports::MbxBackend;
use mbx_types::{DiscoverRequest, LiveEvent, MbxError};

/// Formats an optional model name cleanly for single-line CLI output,
/// quoting values that contain whitespace so adjacent fields stay readable.
pub fn format_model_field(model: Option<&str>) -> String {
    let Some(m) = model.map(str::trim).filter(|s| !s.is_empty()) else {
        return "-".to_owned();
    };
    if m.chars().any(char::is_whitespace) {
        format!("\"{m}\"")
    } else {
        m.to_owned()
    }
}

/// Formats one `LiveEvent` as a single human-readable terminal line.
pub fn format_live_event_line(ev: &LiveEvent) -> String {
    let ts = Local::now().format("%H:%M:%S");
    match ev {
        LiveEvent::PeerJoined { change_seq, card } => format!(
            "[{ts}] peer.joined #{change_seq} {} ({}) dir={} branch={} model={}",
            card.agent_id,
            card.runtime.harness,
            card.project_dir,
            card.git_branch.as_deref().unwrap_or("-"),
            format_model_field(card.runtime.current_model.as_deref()),
        ),
        LiveEvent::PeerUpdated { change_seq, card } => {
            let task = card
                .current_task
                .as_deref()
                .filter(|s| !s.is_empty())
                .or_else(|| (!card.summary.is_empty()).then_some(card.summary.as_str()))
                .unwrap_or("-");
            format!(
                "[{ts}] peer.updated #{change_seq} {} status={:?} model={} task={}",
                card.agent_id,
                card.status,
                format_model_field(card.runtime.current_model.as_deref()),
                task,
            )
        }
        LiveEvent::PeerLeft {
            change_seq,
            agent_id,
            ..
        } => format!("[{ts}] peer.left #{change_seq} {agent_id}"),
        LiveEvent::FeedPublished {
            feed_event,
            subscriber_ids,
        } => format!(
            "[{ts}] feed.published #{} {} [{}] ({:?}) -> {} subs: {}",
            feed_event.publisher_seq,
            feed_event.publisher_id,
            feed_event.topic,
            feed_event.severity,
            subscriber_ids.len(),
            feed_event.summary,
        ),
        LiveEvent::MessageSent { message } => format!(
            "[{ts}] message.sent {} -> [{}] ({:?}) subject=\"{}\" thread={}",
            message.from,
            message.to.join(","),
            message.priority,
            message.subject,
            message.thread_id,
        ),
        LiveEvent::WakeDispatched {
            recipient_id,
            outcome,
        } => format!(
            "[{ts}] wake.dispatched {recipient_id} via {:?} => {:?}{}",
            outcome.strategy,
            outcome.status,
            outcome
                .detail
                .as_deref()
                .map(|d| format!(" ({d})"))
                .unwrap_or_default(),
        ),
        LiveEvent::BrokerPaused { paused, reason } => format!(
            "[{ts}] broker.paused paused={paused}{}",
            reason
                .as_deref()
                .map(|r| format!(" reason=\"{r}\""))
                .unwrap_or_default(),
        ),
    }
}

/// Streams live broker events from `GET /v1/events` to `writer` until stream EOF,
/// `Ctrl+C`, or `max_events` is reached.
pub async fn run_watch_to_writer<W: Write>(
    client: &MbxClient,
    project: Option<&str>,
    agent: Option<&str>,
    topic: Option<&str>,
    json_mode: bool,
    max_events: Option<usize>,
    mut writer: W,
) -> Result<usize, MbxError> {
    let mut rx = client.watch_events(project, agent, topic).await?;

    if !json_mode {
        let mut filter_parts = Vec::new();
        if let Some(p) = project
            && !p.is_empty()
        {
            filter_parts.push(format!("project={p}"));
        }
        if let Some(a) = agent
            && !a.is_empty()
        {
            filter_parts.push(format!("agent={a}"));
        }
        if let Some(t) = topic
            && !t.is_empty()
        {
            filter_parts.push(format!("topic={t}"));
        }
        let filter_suffix = if filter_parts.is_empty() {
            String::new()
        } else {
            format!(", filters: {}", filter_parts.join(" "))
        };

        let mut peers = client
            .discover_peers(
                None,
                DiscoverRequest {
                    project_glob: project.filter(|s| !s.is_empty()).map(ToOwned::to_owned),
                    ..Default::default()
                },
            )
            .await
            .map(|r| r.peers)
            .unwrap_or_default();
        if let Some(a) = agent.filter(|s| !s.is_empty()) {
            peers.retain(|p| p.card.agent_id == a);
        }

        if peers.is_empty() {
            writeln!(
                writer,
                "Watching mbx live events (0 active agents{filter_suffix}; waiting for activity, Ctrl+C to stop)..."
            )
            .map_err(|e| MbxError::Internal(format!("stdout write error: {e}")))?;
        } else {
            writeln!(
                writer,
                "Watching mbx live events ({} active agent(s){filter_suffix}; Ctrl+C to stop)...",
                peers.len()
            )
            .map_err(|e| MbxError::Internal(format!("stdout write error: {e}")))?;
            for p in &peers {
                let card = &p.card;
                writeln!(
                    writer,
                    "  online: {} ({}) dir={} branch={} model={}",
                    card.agent_id,
                    card.runtime.harness,
                    card.project_dir,
                    card.git_branch.as_deref().unwrap_or("-"),
                    format_model_field(card.runtime.current_model.as_deref()),
                )
                .map_err(|e| MbxError::Internal(format!("stdout write error: {e}")))?;
            }
        }
        let _ = writer.flush();
    }

    let mut count = 0usize;

    loop {
        if let Some(limit) = max_events
            && count >= limit
        {
            break;
        }
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            maybe_ev = rx.recv() => {
                let Some(ev) = maybe_ev else {
                    return Err(MbxError::Internal(
                        "mbx daemon disconnected (event stream closed)".into(),
                    ));
                };
                if json_mode {
                    let line = serde_json::to_string(&ev)
                        .map_err(|e| MbxError::Internal(format!("JSON encode error: {e}")))?;
                    writeln!(writer, "{line}")
                        .map_err(|e| MbxError::Internal(format!("stdout write error: {e}")))?;
                } else {
                    writeln!(writer, "{}", format_live_event_line(&ev))
                        .map_err(|e| MbxError::Internal(format!("stdout write error: {e}")))?;
                }
                let _ = writer.flush();
                count += 1;
            }
        }
    }
    Ok(count)
}

pub async fn run_watch(
    client: &MbxClient,
    project: Option<&str>,
    agent: Option<&str>,
    topic: Option<&str>,
    json_mode: bool,
    max_events: Option<usize>,
) -> Result<usize, MbxError> {
    run_watch_to_writer(
        client,
        project,
        agent,
        topic,
        json_mode,
        max_events,
        io::stdout(),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use mbx_audit::{AuditAction, AuditFilter};
    use mbx_http::MbxAdminClient;
    use mbx_ports::{MbxAdminBackend, MbxBackend};
    use mbx_types::{
        AgentAuth, MbxConfig, MessagePriority, RegisterRequest, RuntimeCapabilities, ScrubMode,
        SendRequest,
    };
    use tempfile::TempDir;

    use crate::daemon::{admin_socket_path, agent_socket_path, start_daemon_hub};

    #[tokio::test]
    async fn should_gate_live_debug_window_until_runtime_toggle_and_stream_live_watch_sse() {
        let dir = TempDir::new().unwrap();
        let mut cfg = MbxConfig::with_home(dir.path().to_path_buf());
        cfg.http_port = 0;
        cfg.scrub_mode = ScrubMode::Off;
        assert!(!cfg.debug_enabled);

        let hub = start_daemon_hub(cfg, false).await.unwrap();
        let tcp_addr = hub.tcp_addr().unwrap();
        let bearer = hub.bearer_token().to_owned();
        let agent_client =
            MbxClient::connect_uds(agent_socket_path(dir.path()), Duration::from_secs(3));
        let admin_client =
            MbxAdminClient::connect_uds(admin_socket_path(dir.path()), Duration::from_secs(3));

        // 1. Live debug snapshot is disabled by default (403 Forbidden) and NEVER exposed on TCP.
        assert!(matches!(
            admin_client.debug_snapshot().await,
            Err(MbxError::Forbidden(_))
        ));
        let tcp_debug = reqwest::Client::new()
            .get(format!("http://{tcp_addr}/admin/v1/debug"))
            .header(reqwest::header::AUTHORIZATION, format!("Bearer {bearer}"))
            .send()
            .await
            .unwrap();
        assert_eq!(tcp_debug.status(), reqwest::StatusCode::NOT_FOUND);

        // 2. Toggle live debug on without restarting daemon -> returns secret-free snapshot + logs audit.
        assert!(admin_client.set_debug_enabled(true).await.unwrap());

        // 3. Start `mbx watch` SSE consumer (JSON mode, expecting 2 live events).
        let watch_client = agent_client.clone();
        let watch_task = tokio::spawn(async move {
            let mut buf = Vec::new();
            let count =
                run_watch_to_writer(&watch_client, None, None, None, true, Some(2), &mut buf)
                    .await
                    .unwrap();
            (count, String::from_utf8(buf).unwrap())
        });
        tokio::time::sleep(Duration::from_millis(80)).await;

        let reg = agent_client
            .register_and_discover(RegisterRequest {
                agent_id: Some("watch-peer".into()),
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
                summary: "Watching".into(),
                current_task: None,
            })
            .await
            .unwrap();
        let auth = AgentAuth {
            agent_id: reg.agent_id.clone(),
            agent_token: reg.agent_token.clone(),
        };
        let _ = agent_client
            .send_and_wake(
                &auth,
                SendRequest {
                    to: vec!["watch-peer".into()],
                    subject: "Live event".into(),
                    body_md: "Streaming!".into(),
                    priority: MessagePriority::Normal,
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

        let (count, ndjson) = tokio::time::timeout(Duration::from_secs(3), watch_task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(count, 2);
        let lines: Vec<&str> = ndjson.lines().collect();
        assert_eq!(lines.len(), 2);
        assert!(lines[0].contains("\"event\":\"peer_joined\""));
        assert!(lines[1].contains("\"event\":\"message_sent\""));

        // 4. Inspect DebugSnapshot: contains active card, ZERO tokens/secrets, and AdminDebugToggle is audited.
        let snap = admin_client.debug_snapshot().await.unwrap();
        assert_eq!(snap.active_cards.len(), 1);
        let snap_json = serde_json::to_string(&snap).unwrap();
        assert!(!snap_json.contains(&reg.agent_token));
        assert!(!snap_json.contains(&bearer));

        let audit = admin_client
            .recent_audit(&AuditFilter {
                action: Some(AuditAction::AdminDebugToggle),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(audit.len(), 1);

        // Toggle back off -> Forbidden again.
        assert!(!admin_client.set_debug_enabled(false).await.unwrap());
        assert!(matches!(
            admin_client.debug_snapshot().await,
            Err(MbxError::Forbidden(_))
        ));

        hub.shutdown_gracefully(Duration::from_secs(2)).await;
    }

    #[tokio::test]
    async fn should_emit_startup_banner_and_active_peers_in_text_watch_mode() {
        let dir = TempDir::new().unwrap();
        let mut cfg = MbxConfig::with_home(dir.path().to_path_buf());
        cfg.http_port = 0;
        cfg.scrub_mode = ScrubMode::Off;
        let hub = start_daemon_hub(cfg, false).await.unwrap();
        let client = MbxClient::connect_uds(agent_socket_path(dir.path()), Duration::from_secs(3));

        // 0 active agents -> prints clear waiting banner immediately.
        let mut empty_buf = Vec::new();
        let n0 = run_watch_to_writer(&client, None, None, None, false, Some(0), &mut empty_buf)
            .await
            .unwrap();
        assert_eq!(n0, 0);
        let empty_text = String::from_utf8(empty_buf).unwrap();
        assert!(empty_text.contains("Watching mbx live events (0 active agents"));
        assert!(empty_text.contains("waiting for activity"));

        // Register one peer -> text watch banner immediately lists online peer; JSON mode emits no banner.
        let _ = client
            .register_and_discover(RegisterRequest {
                agent_id: Some("online-peer".into()),
                session_uuid: None,
                project_dir: dir.path().to_string_lossy().into_owned(),
                git_root: None,
                git_repo: None,
                git_branch: None,
                detected_stack: vec![],
                runtime: RuntimeCapabilities {
                    harness: "codex".into(),
                    current_model: Some("gpt-5.4".into()),
                    ..Default::default()
                },
                capabilities: vec![],
                extra_swarms: vec![],
                wake: None,
                pid: None,
                summary: "Ready".into(),
                current_task: None,
            })
            .await
            .unwrap();

        let mut text_buf = Vec::new();
        let _ = run_watch_to_writer(
            &client,
            None,
            Some("online-peer"),
            None,
            false,
            Some(0),
            &mut text_buf,
        )
        .await
        .unwrap();
        let text_out = String::from_utf8(text_buf).unwrap();
        assert!(text_out.contains("1 active agent(s), filters: agent=online-peer"));
        assert!(text_out.contains("online: online-peer (codex)"));

        let mut json_buf = Vec::new();
        let _ = run_watch_to_writer(&client, None, None, None, true, Some(0), &mut json_buf)
            .await
            .unwrap();
        assert!(json_buf.is_empty(), "JSON mode must not emit banner text");

        hub.shutdown_gracefully(Duration::from_secs(2)).await;
    }

    #[tokio::test]
    async fn should_report_model_on_peer_updated_and_error_when_daemon_disconnects_mid_watch() {
        let dir = TempDir::new().unwrap();
        let mut cfg = MbxConfig::with_home(dir.path().to_path_buf());
        cfg.http_port = 0;
        cfg.scrub_mode = ScrubMode::Off;
        let hub = start_daemon_hub(cfg, false).await.unwrap();
        let client = MbxClient::connect_uds(agent_socket_path(dir.path()), Duration::from_secs(3));

        // 1. Stream 2 events in text mode: peer.joined (model with spaces) + peer.updated (new model).
        let watch_client = client.clone();
        let watch_task = tokio::spawn(async move {
            let mut buf = Vec::new();
            let count =
                run_watch_to_writer(&watch_client, None, None, None, false, Some(2), &mut buf)
                    .await
                    .unwrap();
            (count, String::from_utf8(buf).unwrap())
        });
        tokio::time::sleep(Duration::from_millis(80)).await;

        let reg = client
            .register_and_discover(RegisterRequest {
                agent_id: Some("agy-model-peer".into()),
                session_uuid: None,
                project_dir: dir.path().to_string_lossy().into_owned(),
                git_root: None,
                git_repo: None,
                git_branch: Some("main".into()),
                detected_stack: vec![],
                runtime: RuntimeCapabilities {
                    harness: "agy".into(),
                    current_model: Some("Gemini 4 Neon (XHigh)".into()),
                    available_models: vec![],
                    tools: vec![],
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
        let auth = AgentAuth {
            agent_id: reg.agent_id,
            agent_token: reg.agent_token,
        };
        let _ = client
            .advertise_agent(
                &auth,
                mbx_types::AdvertiseRequest {
                    current_model: Some(Some("claude-opus-4-6".into())),
                    current_task: Some(Some("Testing watch".into())),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let (count, text_out) = tokio::time::timeout(Duration::from_secs(3), watch_task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(count, 2);
        assert!(
            text_out.contains("model=\"Gemini 4 Neon (XHigh)\""),
            "expected quoted model on peer.joined, got:\n{text_out}"
        );
        assert!(
            text_out.contains("peer.updated") && text_out.contains("model=claude-opus-4-6"),
            "expected model on peer.updated, got:\n{text_out}"
        );

        // 2. Start unbounded watch, then shut down hub -> must return Err("disconnected"), not silent Ok!
        let disconnect_client = client.clone();
        let disconnect_task = tokio::spawn(async move {
            let mut buf = Vec::new();
            run_watch_to_writer(&disconnect_client, None, None, None, false, None, &mut buf).await
        });
        tokio::time::sleep(Duration::from_millis(80)).await;

        hub.shutdown_gracefully(Duration::from_secs(2)).await;

        let res = tokio::time::timeout(Duration::from_secs(4), disconnect_task)
            .await
            .expect("watch must exit promptly when daemon shuts down")
            .unwrap();
        let err = res.expect_err("watch must return error when daemon disconnects");
        assert!(
            err.to_string().contains("disconnected"),
            "unexpected disconnect error: {err}"
        );
    }
}
