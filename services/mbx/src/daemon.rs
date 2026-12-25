use std::fs::{self, OpenOptions};
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
#[cfg(unix)]
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use axum::Router;
use mbx_http::{
    DaemonStartupLock, HostedHub, HubExtensions, HubHandle, HubMode, MbxAdminClient, MbxClient,
    expand_tilde, start_or_attach_hub,
};
use mbx_mcp::{MbxMcpConfig, streamable_http_service};
use mbx_types::{HealthResponse, MbxConfig, MbxError, ScrubMode};

use crate::SKILL_MD;

/// Resolves `<mbx.home>` with `~` expanded against the current environment.
pub fn resolve_home(config: &MbxConfig) -> PathBuf {
    let env_get = |k: &str| std::env::var(k).ok();
    expand_tilde(&config.home, &env_get)
}

pub fn agent_socket_path(home: &Path) -> PathBuf {
    home.join("run").join("mbx.sock")
}

pub fn admin_socket_path(home: &Path) -> PathBuf {
    home.join("run").join("admin.sock")
}

/// Starts a hosted standalone `mbx` hub (`HostOnly`, `bind_tcp: true`, `/mcp` mounted inside
/// `harden_loopback_router`).
pub async fn start_daemon_hub(
    config: MbxConfig,
    under_startup_lock: bool,
) -> Result<HostedHub, MbxError> {
    let wait_max_secs = config.limits_wait_max_secs;
    let allowed_hosts = config.http_allowed_hosts.clone();
    let working_dir = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));

    let ext = HubExtensions {
        bind_tcp: true,
        caller_holds_startup_lock: under_startup_lock,
        extra_tcp_routes: Some(Box::new(move |backend, shutdown| {
            let mcp_cfg = MbxMcpConfig {
                working_dir,
                default_harness: "mcp-http".to_owned(),
                skill_markdown: SKILL_MD.to_owned(),
                wait_max_secs,
                ..Default::default()
            };
            let svc = streamable_http_service(backend, mcp_cfg, allowed_hosts, shutdown);
            Router::new().nest_service("/mcp", svc)
        })),
        ..Default::default()
    };

    match start_or_attach_hub(config, HubMode::HostOnly, ext).await? {
        HubHandle::Hosted(hub) => Ok(hub),
        HubHandle::Attached { .. } => Err(MbxError::Conflict(
            "expected HostOnly hub but attached to existing hub".into(),
        )),
    }
}

/// Runs the standalone foreground daemon (`mbx daemon run`) until `SIGINT`, `SIGTERM`,
/// or `POST /admin/v1/shutdown` over `0600` `admin.sock`.
pub async fn run_daemon(config: MbxConfig, under_startup_lock: bool) -> Result<(), MbxError> {
    let hub = start_daemon_hub(config, under_startup_lock).await?;
    let shutdown = hub.shutdown_token();

    let tcp_display = hub
        .tcp_addr()
        .map(|a| format!("http://{a}"))
        .unwrap_or_else(|| "disabled".to_owned());
    eprintln!(
        "mbx daemon listening (node={} uds={} tcp={}) — Ctrl+C to stop",
        hub.broker().node_id(),
        hub.agent_socket_path().display(),
        tcp_display
    );

    tracing::info!(
        node_id = %hub.broker().node_id(),
        agent_sock = %hub.agent_socket_path().display(),
        admin_sock = %hub.admin_socket_path().display(),
        tcp_addr = ?hub.tcp_addr(),
        "mbx daemon ready"
    );

    wait_for_shutdown_signal(shutdown).await;
    tracing::info!("mbx daemon shutting down gracefully");
    hub.shutdown_gracefully(Duration::from_secs(2)).await;
    eprintln!("mbx daemon stopped cleanly");
    Ok(())
}

async fn wait_for_shutdown_signal(shutdown: tokio_util::sync::CancellationToken) {
    #[cfg(unix)]
    {
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        tokio::select! {
            _ = shutdown.cancelled() => {}
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        tokio::select! {
            _ = shutdown.cancelled() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    }
}

/// Probes `<mbx.home>/run/mbx.sock` without starting a daemon.
pub async fn probe_daemon(config: &MbxConfig) -> Option<HealthResponse> {
    let home = resolve_home(config);
    let sock = agent_socket_path(&home);
    if !sock.exists() {
        return None;
    }
    let client = MbxClient::connect_uds(&sock, Duration::from_secs(5));
    client
        .probe_health(Duration::from_millis(config.daemon_probe_timeout_ms))
        .await
        .ok()
}

/// Probes `<mbx.home>/run/mbx.sock` without starting a daemon, returning a ready
/// `MbxClient` when healthy or `MbxError::NotFound` when the daemon is not running.
pub async fn connect_running_daemon(config: &MbxConfig) -> Result<MbxClient, MbxError> {
    if probe_daemon(config).await.is_none() {
        return Err(MbxError::NotFound(
            "mbx daemon is not running (start with `mbx daemon start`)".into(),
        ));
    }
    let home = resolve_home(config);
    Ok(MbxClient::connect_uds(
        agent_socket_path(&home),
        Duration::from_secs(10),
    ))
}

/// Ensures a healthy hub (standalone `mbx` OR embedded `kcode`) is serving `<mbx.home>/run/mbx.sock`,
/// auto-spawning detached `mbx daemon run` under `DaemonStartupLock` when absent.
pub async fn ensure_daemon_running(config: &MbxConfig) -> Result<MbxClient, MbxError> {
    let exe = std::env::current_exe()
        .map_err(|e| MbxError::Internal(format!("failed to locate mbx executable: {e}")))?;
    ensure_daemon_running_with_exe(config, &exe).await
}

/// Same as `ensure_daemon_running` with an explicit executable path (used by integration tests).
pub async fn ensure_daemon_running_with_exe(
    config: &MbxConfig,
    exe_path: &Path,
) -> Result<MbxClient, MbxError> {
    let home = resolve_home(config);
    let sock = agent_socket_path(&home);
    let probe_timeout = Duration::from_millis(config.daemon_probe_timeout_ms);
    let client = MbxClient::connect_uds(&sock, Duration::from_secs(10));

    // Fast lock-free probe first.
    if sock.exists() && client.probe_health(probe_timeout).await.is_ok() {
        return Ok(client);
    }

    // Acquire exclusive startup lock (bounded) to serialize concurrent CLI calls & embedded kcode.
    let lock_home = home.clone();
    let lock_timeout = Duration::from_millis(config.daemon_startup_timeout_ms.max(1000));
    let _startup_lock = tokio::task::spawn_blocking(move || {
        DaemonStartupLock::acquire_with_timeout(&lock_home, lock_timeout)
    })
    .await
    .map_err(|e| MbxError::Internal(format!("startup lock join failed: {e}")))??;

    // Re-probe under the lock: another process may have just booted the hub.
    if sock.exists() && client.probe_health(probe_timeout).await.is_ok() {
        return Ok(client);
    }

    spawn_detached_daemon(exe_path, config, &home)?;

    let deadline =
        tokio::time::Instant::now() + Duration::from_millis(config.daemon_startup_timeout_ms);
    let poll = Duration::from_millis(config.daemon_startup_poll_ms.max(10));
    loop {
        if sock.exists() && client.probe_health(probe_timeout).await.is_ok() {
            return Ok(client);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(MbxError::Internal(format!(
                "mbx daemon did not become healthy at {} within {}ms (check {})",
                sock.display(),
                config.daemon_startup_timeout_ms,
                home.join("daemon.log").display()
            )));
        }
        tokio::time::sleep(poll).await;
    }
}

fn spawn_detached_daemon(exe_path: &Path, config: &MbxConfig, home: &Path) -> Result<(), MbxError> {
    let log_path = home.join("daemon.log");
    let mut log_opts = OpenOptions::new();
    log_opts.create(true).append(true);
    #[cfg(unix)]
    log_opts.mode(0o600);
    let log_out = log_opts
        .open(&log_path)
        .map_err(|e| MbxError::Internal(format!("failed to open {}: {e}", log_path.display())))?;
    #[cfg(unix)]
    {
        let _ = fs::set_permissions(&log_path, fs::Permissions::from_mode(0o600));
    }
    let log_err = log_out
        .try_clone()
        .map_err(|e| MbxError::Internal(format!("failed to clone daemon log handle: {e}")))?;

    let mut cmd = Command::new(exe_path);
    cmd.arg("--home")
        .arg(home)
        .arg("daemon")
        .arg("run")
        .arg("--under-startup-lock")
        .stdin(Stdio::null())
        .stdout(Stdio::from(log_out))
        .stderr(Stdio::from(log_err))
        .env("MBX_HOME", home)
        .env("MBX_HTTP_BIND_ADDR", &config.http_bind_addr)
        .env("MBX_HTTP_PORT", config.http_port.to_string())
        .env(
            "MBX_SCRUB_MODE",
            match config.scrub_mode {
                ScrubMode::Asec => "asec",
                ScrubMode::Off => "off",
            },
        )
        .env(
            "MBX_DEBUG_ENABLED",
            if config.debug_enabled {
                "true"
            } else {
                "false"
            },
        );

    #[cfg(unix)]
    unsafe {
        cmd.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let _child = cmd.spawn().map_err(|e| {
        MbxError::Internal(format!(
            "failed to spawn detached mbx daemon ({}): {e}",
            exe_path.display()
        ))
    })?;
    Ok(())
}

/// Requests graceful daemon shutdown over `0600` `admin.sock` and polls `/healthz` until down (up to 2s).
pub async fn stop_daemon(config: &MbxConfig) -> Result<bool, MbxError> {
    let home = resolve_home(config);
    let admin_sock = admin_socket_path(&home);
    let agent_sock = agent_socket_path(&home);
    if !admin_sock.exists() && !agent_sock.exists() {
        return Ok(false);
    }

    let admin = MbxAdminClient::connect_uds(&admin_sock, Duration::from_secs(2));
    if let Err(err) = admin.request_shutdown().await {
        if probe_daemon(config).await.is_none() {
            return Ok(false);
        }
        return Err(err);
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if !agent_sock.exists() || probe_daemon(config).await.is_none() {
            return Ok(true);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(MbxError::Internal(
                "daemon accepted shutdown request but did not stop within 2s".into(),
            ));
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
}

/// Generates a user-level macOS LaunchAgent plist (`~/Library/LaunchAgents/io.mbx.daemon.plist`).
pub fn render_launchd_plist(exe_path: &Path, home: &Path) -> String {
    let exe = xml_escape(&exe_path.display().to_string());
    let home_str = xml_escape(&home.display().to_string());
    let log_str = xml_escape(&home.join("daemon.log").display().to_string());
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>io.mbx.daemon</string>
    <key>ProgramArguments</key>
    <array>
        <string>{exe}</string>
        <string>--home</string>
        <string>{home_str}</string>
        <string>daemon</string>
        <string>run</string>
    </array>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <dict>
        <key>SuccessfulExit</key>
        <false/>
    </dict>
    <key>StandardOutPath</key>
    <string>{log_str}</string>
    <key>StandardErrorPath</key>
    <string>{log_str}</string>
</dict>
</plist>
"#
    )
}

/// Generates a user-level Linux systemd service unit (`~/.config/systemd/user/mbx.service`).
pub fn render_systemd_unit(exe_path: &Path, home: &Path) -> String {
    format!(
        "[Unit]\n\
         Description=mbx Agent Message Exchange Daemon\n\
         After=default.target\n\
         \n\
         [Service]\n\
         Type=simple\n\
         ExecStart=\"{}\" --home \"{}\" daemon run\n\
         Restart=on-failure\n\
         RestartSec=2\n\
         \n\
         [Install]\n\
         WantedBy=default.target\n",
        exe_path.display(),
        home.display()
    )
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

pub fn user_service_path() -> Result<PathBuf, MbxError> {
    let user_home = std::env::var("HOME")
        .map(PathBuf::from)
        .map_err(|_| MbxError::Internal("HOME environment variable is not set".into()))?;
    if cfg!(target_os = "macos") {
        Ok(user_home.join("Library/LaunchAgents/io.mbx.daemon.plist"))
    } else {
        Ok(user_home.join(".config/systemd/user/mbx.service"))
    }
}

pub fn install_os_service(config: &MbxConfig) -> Result<PathBuf, MbxError> {
    let exe = std::env::current_exe()
        .map_err(|e| MbxError::Internal(format!("failed to locate mbx executable: {e}")))?;
    let home = resolve_home(config);
    let path = user_service_path()?;
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .map_err(|e| MbxError::Internal(format!("failed to create service dir: {e}")))?;
    }
    let content = if cfg!(target_os = "macos") {
        render_launchd_plist(&exe, &home)
    } else {
        render_systemd_unit(&exe, &home)
    };
    if cfg!(target_os = "macos") {
        // Unload any previously registered plist first so upgrades cleanly restart with the new binary.
        if path.exists() {
            let _ = Command::new("launchctl")
                .args(["unload", "-w"])
                .arg(&path)
                .status();
        }
        fs::write(&path, content)
            .map_err(|e| MbxError::Internal(format!("failed to write {}: {e}", path.display())))?;
        let status = Command::new("launchctl")
            .args(["load", "-w"])
            .arg(&path)
            .status()
            .map_err(|e| MbxError::Internal(format!("failed to execute launchctl load: {e}")))?;
        if !status.success() {
            return Err(MbxError::Internal(format!(
                "launchctl load failed with status {status} for {}",
                path.display()
            )));
        }
    } else {
        fs::write(&path, content)
            .map_err(|e| MbxError::Internal(format!("failed to write {}: {e}", path.display())))?;
        let reload = Command::new("systemctl")
            .args(["--user", "daemon-reload"])
            .status()
            .map_err(|e| {
                MbxError::Internal(format!("failed to execute systemctl daemon-reload: {e}"))
            })?;
        if !reload.success() {
            return Err(MbxError::Internal(format!(
                "systemctl --user daemon-reload failed with status {reload}"
            )));
        }
        let enable = Command::new("systemctl")
            .args(["--user", "enable", "--now", "mbx.service"])
            .status()
            .map_err(|e| MbxError::Internal(format!("failed to execute systemctl enable: {e}")))?;
        if !enable.success() {
            return Err(MbxError::Internal(format!(
                "systemctl --user enable --now mbx.service failed with status {enable}"
            )));
        }
    }
    Ok(path)
}

pub fn uninstall_os_service() -> Result<bool, MbxError> {
    let path = user_service_path()?;
    if !path.exists() {
        return Ok(false);
    }
    if cfg!(target_os = "macos") {
        let _ = Command::new("launchctl")
            .args(["unload", "-w"])
            .arg(&path)
            .status();
    } else {
        let _ = Command::new("systemctl")
            .args(["--user", "disable", "--now", "mbx.service"])
            .status();
    }
    fs::remove_file(&path)
        .map_err(|e| MbxError::Internal(format!("failed to remove {}: {e}", path.display())))?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header;
    use tempfile::TempDir;

    #[tokio::test]
    async fn should_mount_mcp_on_hardened_loopback_tcp_and_stop_gracefully_via_admin_sock() {
        let dir = TempDir::new().unwrap();
        let mut cfg = MbxConfig::with_home(dir.path().to_path_buf());
        cfg.http_port = 0;
        cfg.scrub_mode = ScrubMode::Off;

        let hub = start_daemon_hub(cfg.clone(), false).await.unwrap();
        let tcp_addr = hub.tcp_addr().unwrap();
        let token = hub.bearer_token().to_owned();
        let shutdown = hub.shutdown_token();

        // Spawn shutdown waiter matching run_daemon lifecycle.
        let hub_task = tokio::spawn(async move {
            shutdown.cancelled().await;
            hub.shutdown_gracefully(Duration::from_secs(2)).await;
        });

        // Probe UDS health.
        let health = probe_daemon(&cfg).await.expect("daemon should be healthy");
        assert_eq!(health.status, "ok");

        // Verify /mcp rejects unauthenticated calls (401) and accepts Bearer + MCP 2026 server/discover.
        let http = reqwest::Client::new();
        let discover_body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "server/discover",
            "params": {
                "_meta": {
                    "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                    "io.modelcontextprotocol/clientInfo": { "name": "daemon-test", "version": "1.0" },
                    "io.modelcontextprotocol/clientCapabilities": {}
                }
            }
        });

        let unauth = http
            .post(format!("http://{tcp_addr}/mcp"))
            .header(header::ACCEPT, "application/json, text/event-stream")
            .json(&discover_body)
            .send()
            .await
            .unwrap();
        assert_eq!(unauth.status(), reqwest::StatusCode::UNAUTHORIZED);

        let authed = http
            .post(format!("http://{tcp_addr}/mcp"))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::ACCEPT, "application/json, text/event-stream")
            .header("MCP-Protocol-Version", "2026-07-28")
            .header("Mcp-Method", "server/discover")
            .json(&discover_body)
            .send()
            .await
            .unwrap();
        let status = authed.status();
        let body_text = authed.text().await.unwrap();
        assert_eq!(status, reqwest::StatusCode::OK, "body: {body_text}");
        assert!(
            body_text.contains("io.modelcontextprotocol/skills"),
            "body: {body_text}"
        );

        // Verify stop_daemon gracefully shuts down via admin.sock and cleans sockets.
        assert!(stop_daemon(&cfg).await.unwrap());
        tokio::time::timeout(Duration::from_secs(3), hub_task)
            .await
            .unwrap()
            .unwrap();
        assert!(!agent_socket_path(dir.path()).exists());
        assert!(!admin_socket_path(dir.path()).exists());
    }

    #[test]
    fn should_render_valid_launchd_and_systemd_user_service_templates() {
        let plist = render_launchd_plist(Path::new("/usr/local/bin/mbx"), Path::new("/tmp/h&1"));
        assert!(plist.contains("io.mbx.daemon"));
        assert!(plist.contains("/tmp/h&amp;1"));
        assert!(plist.contains("<key>KeepAlive</key>"));
        assert!(plist.contains("<key>SuccessfulExit</key>"));
        assert!(plist.contains("<false/>"));

        let unit = render_systemd_unit(Path::new("/usr/local/bin/mbx"), Path::new("/tmp/home"));
        assert!(unit.contains("ExecStart=\"/usr/local/bin/mbx\" --home \"/tmp/home\" daemon run"));
        assert!(unit.contains("WantedBy=default.target"));
    }
}
