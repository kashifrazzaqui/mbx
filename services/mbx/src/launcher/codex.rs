use std::fs;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use mbx_http::MbxClient;
use mbx_types::{MbxConfig, MbxError, WakeDescriptor, WakeStrategy};
use tokio::net::UnixStream;
use tokio::process::Command;

use crate::launcher::{
    LaunchOptions, cleanup_launched_agent, register_for_launch, status_to_exit_code,
};

pub async fn run(
    client: &MbxClient,
    config: &MbxConfig,
    home: &Path,
    cwd: &Path,
    opts: LaunchOptions,
) -> Result<u8, MbxError> {
    let bin = opts.binary_override.unwrap_or_else(|| "codex".into());
    let run_dir = home.join("run");
    let _ = fs::create_dir_all(&run_dir);
    let sock_path = run_dir.join(format!("codex-{}.sock", std::process::id()));
    let _ = fs::remove_file(&sock_path);
    let listen_uri = format!("unix://{}", sock_path.display());

    // Start private `codex app-server --listen unix://<sock>`.
    let mut app_server = Command::new(&bin)
        .args(["app-server", "--listen", &listen_uri])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| {
            MbxError::Internal(format!("failed to spawn {} app-server: {e}", bin.display()))
        })?;

    // Wait up to 3s for private socket readiness.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let mut ready = false;
    while tokio::time::Instant::now() < deadline {
        if sock_path.exists() && UnixStream::connect(&sock_path).await.is_ok() {
            ready = true;
            break;
        }
        if let Ok(Some(status)) = app_server.try_wait() {
            let _ = fs::remove_file(&sock_path);
            return Err(MbxError::Internal(format!(
                "codex app-server exited early with status {status}"
            )));
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    if !ready {
        let _ = app_server.kill().await;
        let _ = app_server.wait().await;
        let _ = fs::remove_file(&sock_path);
        return Err(MbxError::Internal(format!(
            "codex app-server socket {} did not become ready within 3s",
            sock_path.display()
        )));
    }

    let wake = WakeDescriptor {
        strategy: WakeStrategy::CodexWs,
        endpoint: Some(listen_uri.clone()),
        target_id: None,
        policy: config.wake_default_policy,
        cooldown_secs: config.wake_default_cooldown_secs,
        auth_token_env: None,
    };

    let (_reg, auth) = match register_for_launch(
        client,
        home,
        cwd,
        "codex",
        opts.agent_id,
        wake,
        Some(std::process::id()),
        &opts.extra_args,
    )
    .await
    {
        Ok(pair) => pair,
        Err(e) => {
            let _ = app_server.kill().await;
            let _ = app_server.wait().await;
            let _ = fs::remove_file(&sock_path);
            return Err(e);
        }
    };

    let mut child = match Command::new(&bin)
        .arg("--remote")
        .arg(&listen_uri)
        .args(&opts.extra_args)
        .env("MBX_HOME", home)
        .env("MBX_AGENT_ID", &auth.agent_id)
        .env("MBX_AGENT_TOKEN", &auth.agent_token)
        .spawn()
    {
        Ok(c) => c,
        Err(e) => {
            cleanup_launched_agent(client, home, &auth, cwd, "spawn_failed").await;
            let _ = app_server.kill().await;
            let _ = app_server.wait().await;
            let _ = fs::remove_file(&sock_path);
            return Err(MbxError::Internal(format!(
                "failed to spawn {}: {e}",
                bin.display()
            )));
        }
    };

    let exit_code = wait_child_with_signals(&mut child).await;
    cleanup_launched_agent(client, home, &auth, cwd, "launcher_exit").await;
    let _ = app_server.kill().await;
    let _ = app_server.wait().await;
    let _ = fs::remove_file(&sock_path);
    Ok(exit_code)
}

pub(crate) async fn wait_child_with_signals(child: &mut tokio::process::Child) -> u8 {
    #[cfg(unix)]
    {
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        tokio::select! {
            res = child.wait() => {
                match res {
                    Ok(st) => status_to_exit_code(st),
                    Err(_) => 1,
                }
            }
            _ = tokio::signal::ctrl_c() => {
                let _ = child.kill().await;
                let _ = child.wait().await;
                130
            }
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                let _ = child.kill().await;
                let _ = child.wait().await;
                143
            }
        }
    }
    #[cfg(not(unix))]
    {
        tokio::select! {
            res = child.wait() => {
                match res {
                    Ok(st) => status_to_exit_code(st),
                    Err(_) => 1,
                }
            }
            _ = tokio::signal::ctrl_c() => {
                let _ = child.kill().await;
                let _ = child.wait().await;
                130
            }
        }
    }
}
