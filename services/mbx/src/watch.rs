use std::io::{self, Write};

use chrono::Local;
use mbx_http::MbxClient;
use mbx_types::{LiveEvent, MbxError};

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
            card.runtime.current_model.as_deref().unwrap_or("-"),
        ),
        LiveEvent::PeerUpdated { change_seq, card } => format!(
            "[{ts}] peer.updated #{change_seq} {} status={:?} task={}",
            card.agent_id,
            card.status,
            card.current_task.as_deref().unwrap_or(&card.summary),
        ),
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
                    break;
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
}
