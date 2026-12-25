pub mod agy;
pub mod claude_pty;
pub mod codex;
pub mod opencode;

use std::path::{Path, PathBuf};
use std::process::ExitStatus;

use chrono::Utc;
use clap::ValueEnum;
use mbx_http::MbxClient;
use mbx_ports::MbxBackend;
use mbx_types::{
    AgentAuth, MbxConfig, MbxError, RegisterRequest, RegisterResponse, RuntimeCapabilities,
    WakeDescriptor,
};

use crate::daemon::{ensure_daemon_running, resolve_home};
use crate::session::{SessionHint, remove_session_hint, save_session_hint};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum HarnessTarget {
    Claude,
    Codex,
    Opencode,
    Agy,
}

#[derive(Debug, Clone)]
pub struct LaunchOptions {
    pub target: HarnessTarget,
    pub agent_id: Option<String>,
    pub acp_endpoint: Option<String>,
    pub extra_args: Vec<String>,
    pub binary_override: Option<PathBuf>,
}

pub(crate) async fn register_for_launch(
    client: &MbxClient,
    home: &Path,
    project_dir: &Path,
    harness: &str,
    agent_id: Option<String>,
    wake: WakeDescriptor,
    pid: Option<u32>,
) -> Result<(RegisterResponse, AgentAuth), MbxError> {
    let project_str = project_dir.to_string_lossy().into_owned();
    let resp = client
        .register_and_discover(RegisterRequest {
            agent_id,
            session_uuid: None,
            project_dir: project_str.clone(),
            git_root: None,
            git_repo: None,
            git_branch: None,
            detected_stack: vec![],
            runtime: RuntimeCapabilities {
                harness: harness.to_owned(),
                current_model: None,
                available_models: vec![],
                tools: vec![],
            },
            capabilities: vec![],
            extra_swarms: vec![],
            wake: Some(wake),
            pid,
            summary: format!("{harness} session launched via mbx run"),
            current_task: None,
        })
        .await?;

    let auth = AgentAuth {
        agent_id: resp.agent_id.clone(),
        agent_token: resp.agent_token.clone(),
    };
    save_session_hint(
        home,
        &SessionHint {
            agent_id: resp.agent_id.clone(),
            agent_token: resp.agent_token.clone(),
            project_dir: resp.card.project_dir.clone(),
            pid: resp.card.pid,
            updated_at: Utc::now(),
        },
    )?;
    Ok((resp, auth))
}

pub(crate) async fn cleanup_launched_agent(
    client: &MbxClient,
    home: &Path,
    auth: &AgentAuth,
    project_dir: &Path,
    reason: &str,
) {
    let _ = client.unregister_agent(auth, Some(reason.to_owned())).await;
    remove_session_hint(home, &auth.agent_id, Some(project_dir));
}

pub(crate) fn status_to_exit_code(status: ExitStatus) -> u8 {
    if let Some(code) = status.code() {
        return code.clamp(0, 255) as u8;
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(sig) = status.signal() {
            return (128u32.saturating_add(sig as u32)).min(255) as u8;
        }
    }
    1
}

/// Runs `mbx run <claude|codex|opencode|agy> [-- args...]` against the local hub,
/// ensuring clean registration, wake setup, exit code forwarding, and unconditional teardown.
pub async fn run_launcher(config: &MbxConfig, opts: LaunchOptions) -> Result<u8, MbxError> {
    let client = ensure_daemon_running(config).await?;
    let home = resolve_home(config);
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    run_launcher_with_client(&client, config, &home, &cwd, opts).await
}

pub async fn run_launcher_with_client(
    client: &MbxClient,
    config: &MbxConfig,
    home: &Path,
    cwd: &Path,
    opts: LaunchOptions,
) -> Result<u8, MbxError> {
    match opts.target {
        HarnessTarget::Codex => codex::run(client, config, home, cwd, opts).await,
        HarnessTarget::Opencode => opencode::run(client, config, home, cwd, opts).await,
        HarnessTarget::Claude => claude_pty::run(client, config, home, cwd, opts).await,
        HarnessTarget::Agy => agy::run(client, config, home, cwd, opts).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mbx_types::{DiscoverRequest, ScrubMode};
    use std::time::Duration;
    use tempfile::TempDir;

    use crate::daemon::{agent_socket_path, start_daemon_hub};

    #[tokio::test]
    async fn should_forward_exit_code_and_unregister_agent_cleanly_on_launcher_exit() {
        let dir = TempDir::new().unwrap();
        let mut cfg = MbxConfig::with_home(dir.path().to_path_buf());
        cfg.http_port = 0;
        cfg.scrub_mode = ScrubMode::Off;
        let hub = start_daemon_hub(cfg.clone(), false).await.unwrap();
        let client = MbxClient::connect_uds(agent_socket_path(dir.path()), Duration::from_secs(3));

        // Launch fake `agy` (/bin/sh) that checks MBX_AGENT_ID env var and exits 42.
        let code = run_launcher_with_client(
            &client,
            &cfg,
            dir.path(),
            dir.path(),
            LaunchOptions {
                target: HarnessTarget::Agy,
                agent_id: Some("agy-launch-test".into()),
                acp_endpoint: None,
                extra_args: vec![
                    "-c".into(),
                    "test \"$MBX_AGENT_ID\" = 'agy-launch-test' && exit 42".into(),
                ],
                binary_override: Some(PathBuf::from("/bin/sh")),
            },
        )
        .await
        .unwrap();
        assert_eq!(code, 42);

        // Agent must be marked offline (not returned in active discovery).
        let active = client
            .discover_peers(None, DiscoverRequest::default())
            .await
            .unwrap();
        assert!(active.peers.is_empty());

        hub.shutdown_gracefully(Duration::from_secs(2)).await;
    }
}
