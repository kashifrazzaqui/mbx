use std::net::TcpListener;
use std::path::Path;

use mbx_http::MbxClient;
use mbx_types::{MbxConfig, MbxError, WakeDescriptor, WakeStrategy};
use tokio::process::Command;

use crate::launcher::codex::wait_child_with_signals;
use crate::launcher::{LaunchOptions, cleanup_launched_agent, register_for_launch};

pub async fn run(
    client: &MbxClient,
    config: &MbxConfig,
    home: &Path,
    cwd: &Path,
    opts: LaunchOptions,
) -> Result<u8, MbxError> {
    let bin = opts.binary_override.unwrap_or_else(|| "opencode".into());

    // Discover an unused loopback port, then drop the listener so opencode can bind it.
    let port = {
        let probe = TcpListener::bind("127.0.0.1:0")
            .map_err(|e| MbxError::Internal(format!("failed to probe free loopback port: {e}")))?;
        probe
            .local_addr()
            .map_err(|e| MbxError::Internal(format!("failed to read ephemeral port: {e}")))?
            .port()
    };

    let endpoint = format!("http://127.0.0.1:{port}");
    let wake = WakeDescriptor {
        strategy: WakeStrategy::OpenCodeHttp,
        endpoint: Some(endpoint),
        target_id: None,
        policy: config.wake_default_policy,
        cooldown_secs: config.wake_default_cooldown_secs,
        auth_token_env: None,
    };

    let (_reg, auth) = register_for_launch(
        client,
        home,
        cwd,
        "opencode",
        opts.agent_id,
        wake,
        Some(std::process::id()),
        &opts.extra_args,
    )
    .await?;

    let mut child = match Command::new(&bin)
        .arg("--port")
        .arg(port.to_string())
        .args(&opts.extra_args)
        .env("MBX_HOME", home)
        .env("MBX_AGENT_ID", &auth.agent_id)
        .env("MBX_AGENT_TOKEN", &auth.agent_token)
        .spawn()
    {
        Ok(c) => c,
        Err(e) => {
            cleanup_launched_agent(client, home, &auth, cwd, "spawn_failed").await;
            return Err(MbxError::Internal(format!(
                "failed to spawn {}: {e}",
                bin.display()
            )));
        }
    };

    let exit_code = wait_child_with_signals(&mut child).await;
    cleanup_launched_agent(client, home, &auth, cwd, "launcher_exit").await;
    Ok(exit_code)
}
