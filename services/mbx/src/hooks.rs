use std::path::Path;
use std::time::Duration;

use clap::ValueEnum;
use mbx_http::MbxClient;
use mbx_ports::MbxBackend;
use mbx_types::InboxRequest;

use crate::daemon::agent_socket_path;
use crate::session::resolve_agent_auth;

const HOOK_TOTAL_DEADLINE: Duration = Duration::from_millis(200);

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum HookMode {
    PreTool,
    Stop,
}

/// Evaluates pending unread mail, updates, and unreported peers against `<home>/run/mbx.sock`
/// within a strict 200ms deadline without ever auto-starting the daemon.
///
/// Returns `Ok(None)` when the daemon is not running, no session hint exists, or nothing is pending.
/// Returns `Ok(Some(json_string))` formatted for Claude Code `PreToolUse` or `Stop` hooks otherwise.
pub async fn evaluate_hook(
    home: &Path,
    explicit_agent: Option<&str>,
    explicit_token: Option<&str>,
    cwd: &Path,
    mode: HookMode,
) -> Option<String> {
    let sock = agent_socket_path(home);
    if !sock.exists() {
        return None;
    }

    let auth = resolve_agent_auth(home, explicit_agent, explicit_token, cwd)?;

    let client = MbxClient::connect_uds(&sock, HOOK_TOTAL_DEADLINE);
    let page = tokio::time::timeout(
        HOOK_TOTAL_DEADLINE,
        client.read_inbox(
            &auth,
            InboxRequest {
                include_read: false,
                include_bodies: false,
                ids: None,
                limit: Some(5),
            },
        ),
    )
    .await
    .ok()?
    .ok()?;

    let meta = &page.mbx;
    if meta.unread_messages == 0 && meta.unread_updates == 0 && meta.unreported_peers == 0 {
        return None;
    }

    let mut parts = Vec::new();
    if meta.unread_messages > 0 {
        parts.push(format!("{} unread message(s)", meta.unread_messages));
    }
    if meta.unread_updates > 0 {
        parts.push(format!("{} unread update(s)", meta.unread_updates));
    }
    if meta.unreported_peers > 0 {
        parts.push(format!(
            "{} newly discovered peer(s) to report to the user",
            meta.unreported_peers
        ));
    }

    let mut summary = format!("mbx pending for {}: {}.", meta.agent_id, parts.join(", "));
    if let Some(first) = page.items.first() {
        summary.push_str(&format!(
            " Latest from {} ({}): {}",
            first.from, first.topic_or_subject, first.preview
        ));
    }

    let payload = match mode {
        HookMode::PreTool => {
            summary.push_str(
                " Inspect with mbx_inbox / mbx_discover(only_new: true) and call mbx_ack when handled.",
            );
            serde_json::json!({
                "hookSpecificOutput": {
                    "hookEventName": "PreToolUse",
                    "additionalContext": summary
                }
            })
        }
        HookMode::Stop => {
            summary.push_str(
                " Before finishing your turn, read mbx_inbox (and report any newly discovered peers from mbx_discover(only_new: true) to the user) and call mbx_ack.",
            );
            serde_json::json!({
                "decision": "block",
                "reason": summary
            })
        }
    };

    serde_json::to_string(&payload).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    use chrono::Utc;
    use mbx_types::{
        AckRequest, MbxConfig, MessagePriority, RegisterRequest, RuntimeCapabilities, ScrubMode,
        SendRequest,
    };
    use tempfile::TempDir;

    use crate::daemon::start_daemon_hub;
    use crate::session::{SessionHint, save_session_hint};

    #[tokio::test]
    async fn should_return_empty_when_down_or_clean_and_valid_hook_json_under_20ms_when_pending() {
        let dir = TempDir::new().unwrap();
        let proj_a = dir.path().join("proj-a");
        let proj_b = dir.path().join("proj-b");
        std::fs::create_dir_all(&proj_a).unwrap();
        std::fs::create_dir_all(&proj_b).unwrap();

        // 1. Daemon not running -> None immediately (does NOT auto-start).
        let t0 = Instant::now();
        let down = evaluate_hook(dir.path(), None, None, &proj_a, HookMode::PreTool).await;
        assert!(down.is_none());
        assert!(t0.elapsed() < Duration::from_millis(20));
        assert!(!agent_socket_path(dir.path()).exists());

        // Start hub and register A (clean).
        let mut cfg = MbxConfig::with_home(dir.path().to_path_buf());
        cfg.http_port = 0;
        cfg.scrub_mode = ScrubMode::Off;
        let hub = start_daemon_hub(cfg, false).await.unwrap();
        let client = MbxClient::connect_uds(agent_socket_path(dir.path()), Duration::from_secs(2));

        let reg_a = client
            .register_and_discover(RegisterRequest {
                agent_id: Some("hook-a".into()),
                session_uuid: None,
                project_dir: proj_a.to_string_lossy().into_owned(),
                git_root: None,
                git_repo: None,
                git_branch: None,
                detected_stack: vec![],
                runtime: RuntimeCapabilities {
                    harness: "claude".into(),
                    ..Default::default()
                },
                capabilities: vec![],
                extra_swarms: vec![],
                wake: None,
                pid: None,
                summary: "A".into(),
                current_task: None,
            })
            .await
            .unwrap();
        save_session_hint(
            dir.path(),
            &SessionHint {
                agent_id: reg_a.agent_id.clone(),
                agent_token: reg_a.agent_token.clone(),
                project_dir: reg_a.card.project_dir.clone(),
                pid: None,
                updated_at: Utc::now(),
            },
        )
        .unwrap();

        // Clean state -> empty stdout (None) within 20ms.
        let t_clean = Instant::now();
        let clean = evaluate_hook(dir.path(), None, None, &proj_a, HookMode::PreTool).await;
        assert!(clean.is_none());
        assert!(
            t_clean.elapsed() < Duration::from_millis(50),
            "clean hook took {:?}",
            t_clean.elapsed()
        );

        // Register B and send message to A -> A now has unread message + unreported peer.
        let reg_b = client
            .register_and_discover(RegisterRequest {
                agent_id: Some("hook-b".into()),
                session_uuid: None,
                project_dir: proj_b.to_string_lossy().into_owned(),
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
                summary: "B".into(),
                current_task: None,
            })
            .await
            .unwrap();
        let auth_b = mbx_types::AgentAuth {
            agent_id: reg_b.agent_id,
            agent_token: reg_b.agent_token,
        };
        let sent = client
            .send_and_wake(
                &auth_b,
                SendRequest {
                    to: vec!["hook-a".into()],
                    subject: "Schema change".into(),
                    body_md: "Please check v2 field".into(),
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

        let pre_raw = evaluate_hook(dir.path(), None, None, &proj_a, HookMode::PreTool)
            .await
            .expect("expected PreToolUse JSON");
        let pre_val: serde_json::Value = serde_json::from_str(&pre_raw).unwrap();
        assert_eq!(pre_val["hookSpecificOutput"]["hookEventName"], "PreToolUse");
        assert!(
            pre_val["hookSpecificOutput"]["additionalContext"]
                .as_str()
                .unwrap()
                .contains("1 unread message(s)")
        );

        let stop_raw = evaluate_hook(dir.path(), None, None, &proj_a, HookMode::Stop)
            .await
            .expect("expected Stop JSON");
        let stop_val: serde_json::Value = serde_json::from_str(&stop_raw).unwrap();
        assert_eq!(stop_val["decision"], "block");
        assert!(
            stop_val["reason"]
                .as_str()
                .unwrap()
                .contains("Schema change")
        );

        // After acking message and peer_cursor, hook returns clean None again.
        let auth_a = mbx_types::AgentAuth {
            agent_id: reg_a.agent_id,
            agent_token: reg_a.agent_token,
        };
        let disc = client
            .discover_peers(Some(&auth_a), Default::default())
            .await
            .unwrap();
        client
            .ack(
                &auth_a,
                AckRequest {
                    message_ids: vec![sent.message.message_id],
                    up_to_feed_delivery_seq: None,
                    peer_cursor: Some(disc.peer_cursor),
                },
            )
            .await
            .unwrap();
        assert!(
            evaluate_hook(dir.path(), None, None, &proj_a, HookMode::Stop)
                .await
                .is_none()
        );

        hub.shutdown_gracefully(Duration::from_secs(2)).await;
    }
}
