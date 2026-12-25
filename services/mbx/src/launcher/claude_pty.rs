use std::fs;
use std::io::{IsTerminal, Read, Write};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc as std_mpsc};
use std::time::{Duration, Instant};

use mbx_http::MbxClient;
use mbx_types::{MbxConfig, MbxError, WakeDescriptor, WakeSignal, WakeStrategy};
use mbx_wake::{MAX_UDS_WAKE_FRAME_BYTES, UdsWakeReply};
use portable_pty::{CommandBuilder, PtySize, native_pty_system};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;
use tokio_util::sync::CancellationToken;

use crate::launcher::{LaunchOptions, cleanup_launched_agent, register_for_launch};

const MAX_IDLE_WAIT_MS: u64 = 10_000;

/// Launches `claude` inside a supervised `portable-pty` session with a private `0600`
/// UDS wake socket (`<home>/run/pty-<id>.sock`) that injects prompts only after
/// `config.wake_pty_idle_ms` of quiet terminal output.
pub async fn run(
    client: &MbxClient,
    config: &MbxConfig,
    home: &Path,
    cwd: &Path,
    opts: LaunchOptions,
) -> Result<u8, MbxError> {
    let bin = opts.binary_override.unwrap_or_else(|| "claude".into());
    let run_dir = home.join("run");
    let _ = fs::create_dir_all(&run_dir);
    let sock_path = run_dir.join(format!("pty-{}.sock", std::process::id()));
    let _ = fs::remove_file(&sock_path);

    let wake = WakeDescriptor {
        strategy: WakeStrategy::PtyControl,
        endpoint: Some(format!("unix://{}", sock_path.display())),
        target_id: None,
        policy: config.wake_default_policy,
        cooldown_secs: config.wake_default_cooldown_secs,
        auth_token_env: None,
    };

    let (_reg, auth) = register_for_launch(
        client,
        home,
        cwd,
        "claude",
        opts.agent_id,
        wake,
        Some(std::process::id()),
        &opts.extra_args,
    )
    .await?;

    let mut cmd = CommandBuilder::new(&bin);
    for arg in &opts.extra_args {
        cmd.arg(arg);
    }
    cmd.cwd(cwd);
    cmd.env("MBX_HOME", home.to_string_lossy().as_ref());
    cmd.env("MBX_AGENT_ID", &auth.agent_id);
    cmd.env("MBX_AGENT_TOKEN", &auth.agent_token);

    let result = run_pty_supervised(cmd, &sock_path, config.wake_pty_idle_ms, true, None).await;

    cleanup_launched_agent(client, home, &auth, cwd, "launcher_exit").await;
    let _ = fs::remove_file(&sock_path);
    result
}

/// Supervises a child process inside a `portable-pty` session and exposes a `0600` UDS
/// wake control socket at `sock_path` enforcing `pty_idle_ms` quiet output before injection.
pub async fn run_pty_supervised(
    cmd: CommandBuilder,
    sock_path: &Path,
    pty_idle_ms: u64,
    forward_stdio: bool,
    captured_output: Option<Arc<Mutex<Vec<u8>>>>,
) -> Result<u8, MbxError> {
    if let Some(parent) = sock_path.parent()
        && !parent.exists()
    {
        fs::create_dir_all(parent)
            .map_err(|e| MbxError::Internal(format!("failed to create PTY socket dir: {e}")))?;
    }
    let _ = fs::remove_file(sock_path);

    let listener = UnixListener::bind(sock_path).map_err(|e| {
        MbxError::Internal(format!(
            "failed to bind PTY wake socket {}: {e}",
            sock_path.display()
        ))
    })?;
    #[cfg(unix)]
    {
        fs::set_permissions(sock_path, fs::Permissions::from_mode(0o600)).map_err(|e| {
            let _ = fs::remove_file(sock_path);
            MbxError::Internal(format!("failed to chmod PTY socket 0600: {e}"))
        })?;
    }

    let interactive_tty = forward_stdio && std::io::stdin().is_terminal();
    let _raw_guard = if interactive_tty {
        RawModeGuard::enter()
    } else {
        None
    };

    let pty_system = native_pty_system();
    let pair = pty_system
        .openpty(query_terminal_size(interactive_tty))
        .map_err(|e| {
            let _ = fs::remove_file(sock_path);
            MbxError::Internal(format!("failed to open PTY: {e}"))
        })?;

    let mut child = pair.slave.spawn_command(cmd).map_err(|e| {
        let _ = fs::remove_file(sock_path);
        MbxError::Internal(format!("failed to spawn child in PTY: {e}"))
    })?;
    drop(pair.slave);

    let mut reader = pair.master.try_clone_reader().map_err(|e| {
        let _ = fs::remove_file(sock_path);
        MbxError::Internal(format!("failed to clone PTY reader: {e}"))
    })?;
    let mut writer = pair.master.take_writer().map_err(|e| {
        let _ = fs::remove_file(sock_path);
        MbxError::Internal(format!("failed to take PTY writer: {e}"))
    })?;
    let master = Arc::new(Mutex::new(pair.master));

    let origin = Instant::now();
    let last_output_ms = Arc::new(AtomicU64::new(0));
    let running = Arc::new(AtomicBool::new(true));
    let (write_tx, write_rx) = std_mpsc::sync_channel::<Vec<u8>>(64);

    // 1. Blocking PTY output pump -> stdout (+ optional capture) + updates `last_output_ms`.
    let out_last = last_output_ms.clone();
    let out_running = running.clone();
    let out_capture = captured_output;
    let reader_thread = std::thread::spawn(move || {
        let mut buf = [0u8; 4096];
        while let Ok(n) = reader.read(&mut buf) {
            if n == 0 {
                break;
            }
            let elapsed = origin.elapsed().as_millis() as u64;
            out_last.store(elapsed, Ordering::Relaxed);
            if let Some(ref sink) = out_capture {
                sink.lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .extend_from_slice(&buf[..n]);
            }
            if forward_stdio {
                let mut stdout = std::io::stdout().lock();
                let _ = stdout.write_all(&buf[..n]);
                let _ = stdout.flush();
            }
        }
        out_running.store(false, Ordering::SeqCst);
    });

    // 2. Blocking PTY writer pump receiving both interactive stdin and idle-gated wakes.
    let writer_thread = std::thread::spawn(move || {
        while let Ok(chunk) = write_rx.recv() {
            if writer.write_all(&chunk).is_err() {
                break;
            }
            let _ = writer.flush();
        }
    });

    // 3. Optional interactive stdin pump (detached thread so shutdown does not block on stdin).
    if forward_stdio {
        let stdin_tx = write_tx.clone();
        let stdin_running = running.clone();
        std::thread::spawn(move || {
            let mut stdin = std::io::stdin();
            let mut buf = [0u8; 1024];
            while stdin_running.load(Ordering::Relaxed) {
                match stdin.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if stdin_tx.send(buf[..n].to_vec()).is_err() {
                            break;
                        }
                    }
                }
            }
        });
    }

    // 4. UDS wake listener + optional SIGWINCH resize forwarder for interactive TTYs.
    let shutdown = CancellationToken::new();
    #[cfg(unix)]
    let resize_task = if interactive_tty {
        let resize_sd = shutdown.clone();
        let resize_master = master.clone();
        Some(tokio::spawn(async move {
            if let Ok(mut sigwinch) =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::window_change())
            {
                loop {
                    tokio::select! {
                        _ = resize_sd.cancelled() => break,
                        Some(()) = sigwinch.recv() => {
                            if let Ok(m) = resize_master.lock() {
                                let _ = m.resize(query_terminal_size(true));
                            }
                        }
                    }
                }
            }
        }))
    } else {
        None
    };

    let wake_sd = shutdown.clone();
    let wake_last = last_output_ms.clone();
    let wake_tx = write_tx.clone();
    let wake_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = wake_sd.cancelled() => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else {
                        break;
                    };
                    let last = wake_last.clone();
                    let tx = wake_tx.clone();
                    let sd = wake_sd.clone();
                    tokio::spawn(async move {
                        handle_pty_wake_conn(stream, origin, last, tx, pty_idle_ms, sd).await;
                    });
                }
            }
        }
    });

    // 5. Wait for child exit (blocking wait inside spawn_blocking) or SIGINT/SIGTERM.
    let (exit_tx, exit_rx) = tokio::sync::oneshot::channel::<u8>();
    let killer = child.clone_killer();
    std::thread::spawn(move || {
        let code = match child.wait() {
            Ok(status) => status.exit_code().min(255) as u8,
            Err(_) => 1,
        };
        let _ = exit_tx.send(code);
    });

    let exit_code = await_pty_exit(exit_rx, killer, _raw_guard.is_some()).await;

    running.store(false, Ordering::SeqCst);
    shutdown.cancel();
    #[cfg(unix)]
    if let Some(t) = resize_task {
        t.abort();
        let _ = t.await;
    }
    drop(write_tx);
    drop(master);

    let _ = tokio::time::timeout(Duration::from_secs(1), wake_task).await;
    let _ = reader_thread.join();
    let _ = writer_thread.join();
    let _ = fs::remove_file(sock_path);

    Ok(exit_code)
}

fn query_terminal_size(interactive_tty: bool) -> PtySize {
    #[cfg(unix)]
    if interactive_tty {
        let mut ws = libc::winsize {
            ws_row: 0,
            ws_col: 0,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        let rc = unsafe { libc::ioctl(libc::STDIN_FILENO, libc::TIOCGWINSZ, &mut ws) };
        if rc == 0 && ws.ws_row > 0 && ws.ws_col > 0 {
            return PtySize {
                rows: ws.ws_row,
                cols: ws.ws_col,
                pixel_width: ws.ws_xpixel,
                pixel_height: ws.ws_ypixel,
            };
        }
    }
    let _ = interactive_tty;
    PtySize {
        rows: 30,
        cols: 120,
        pixel_width: 0,
        pixel_height: 0,
    }
}

#[cfg(unix)]
struct RawModeGuard {
    original: libc::termios,
}

#[cfg(unix)]
impl RawModeGuard {
    fn enter() -> Option<Self> {
        let mut orig = std::mem::MaybeUninit::<libc::termios>::uninit();
        if unsafe { libc::tcgetattr(libc::STDIN_FILENO, orig.as_mut_ptr()) } != 0 {
            return None;
        }
        let original = unsafe { orig.assume_init() };
        let mut raw = original;
        unsafe {
            libc::cfmakeraw(&mut raw);
            if libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &raw) != 0 {
                return None;
            }
        }
        Some(Self { original })
    }
}

#[cfg(unix)]
impl Drop for RawModeGuard {
    fn drop(&mut self) {
        unsafe {
            let _ = libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &self.original);
        }
    }
}

#[cfg(not(unix))]
struct RawModeGuard;

#[cfg(not(unix))]
impl RawModeGuard {
    fn enter() -> Option<Self> {
        None
    }
}

async fn await_pty_exit(
    exit_rx: tokio::sync::oneshot::Receiver<u8>,
    mut killer: Box<dyn portable_pty::ChildKiller + Send + Sync>,
    raw_mode_active: bool,
) -> u8 {
    #[cfg(unix)]
    {
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        tokio::select! {
            res = exit_rx => res.unwrap_or(1),
            _ = async {
                if raw_mode_active {
                    std::future::pending::<()>().await;
                } else {
                    let _ = tokio::signal::ctrl_c().await;
                }
            } => {
                let _ = killer.kill();
                130
            }
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                let _ = killer.kill();
                143
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = raw_mode_active;
        tokio::select! {
            res = exit_rx => res.unwrap_or(1),
            _ = tokio::signal::ctrl_c() => {
                let _ = killer.kill();
                130
            }
        }
    }
}

async fn handle_pty_wake_conn(
    stream: tokio::net::UnixStream,
    origin: Instant,
    last_output_ms: Arc<AtomicU64>,
    write_tx: std_mpsc::SyncSender<Vec<u8>>,
    pty_idle_ms: u64,
    shutdown: CancellationToken,
) {
    let (r, mut w) = stream.into_split();
    let mut limited = BufReader::new(r.take((MAX_UDS_WAKE_FRAME_BYTES + 1) as u64));
    let mut line = String::new();
    let read_res = tokio::time::timeout(Duration::from_secs(2), limited.read_line(&mut line)).await;

    let reply = match read_res {
        Ok(Ok(0)) | Err(_) => UdsWakeReply {
            ok: false,
            status: "failed".into(),
            detail: Some("empty or timed-out wake frame".into()),
        },
        Ok(Err(e)) => UdsWakeReply {
            ok: false,
            status: "failed".into(),
            detail: Some(format!("read error: {e}")),
        },
        Ok(Ok(n)) if n > MAX_UDS_WAKE_FRAME_BYTES => UdsWakeReply {
            ok: false,
            status: "failed".into(),
            detail: Some("wake frame exceeds 64 KiB cap".into()),
        },
        Ok(Ok(_)) => match serde_json::from_str::<WakeSignal>(&line) {
            Err(e) => UdsWakeReply {
                ok: false,
                status: "failed".into(),
                detail: Some(format!("invalid WakeSignal JSON: {e}")),
            },
            Ok(sig) => {
                // Wait until terminal output has been quiet for at least `pty_idle_ms` (bounded cap).
                let wait_deadline = Instant::now() + Duration::from_millis(MAX_IDLE_WAIT_MS);
                let mut became_idle = false;
                loop {
                    if shutdown.is_cancelled() {
                        break;
                    }
                    let now_ms = origin.elapsed().as_millis() as u64;
                    let last = last_output_ms.load(Ordering::Relaxed);
                    if now_ms.saturating_sub(last) >= pty_idle_ms {
                        became_idle = true;
                        break;
                    }
                    if Instant::now() >= wait_deadline {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }

                if !became_idle {
                    UdsWakeReply {
                        ok: false,
                        status: "failed".into(),
                        detail: Some("PTY remained busy past idle wait cap".into()),
                    }
                } else {
                    let single_line = sig.prompt.replace(['\r', '\n'], " ").trim().to_owned();
                    let payload = format!("{single_line}\r").into_bytes();
                    match write_tx.try_send(payload) {
                        Ok(()) => UdsWakeReply {
                            ok: true,
                            status: "woken".into(),
                            detail: None,
                        },
                        Err(e) => UdsWakeReply {
                            ok: false,
                            status: "failed".into(),
                            detail: Some(format!("PTY writer queue unavailable: {e}")),
                        },
                    }
                }
            }
        },
    };

    if let Ok(encoded) = serde_json::to_string(&reply) {
        let _ = w.write_all(format!("{encoded}\n").as_bytes()).await;
        let _ = w.flush().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mbx_ports::WakeTransport;
    use mbx_types::{AgentStatus, WakeAttemptResult, WakeTarget, WakeTriggerKind};
    use mbx_wake::PtyWake;
    use tempfile::TempDir;

    #[tokio::test]
    async fn should_inject_wake_prompt_into_supervised_pty_only_after_idle_window_and_cleanup() {
        let dir = TempDir::new().unwrap();
        let sock = dir.path().join("pty-test.sock");
        let captured = Arc::new(Mutex::new(Vec::<u8>::new()));

        // Real shell child inside portable-pty: prints READY, reads one line, echoes GOT:<line>, exits 0.
        let mut cmd = CommandBuilder::new("/bin/sh");
        cmd.args([
            "-c",
            "printf 'READY\\n'; IFS= read -r line; printf 'GOT:%s\\n' \"$line\"",
        ]);

        let sock_for_task = sock.clone();
        let cap_for_task = captured.clone();
        let pty_task = tokio::spawn(async move {
            run_pty_supervised(cmd, &sock_for_task, 120, false, Some(cap_for_task)).await
        });

        // Wait for READY output and socket existence.
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let text = String::from_utf8_lossy(&captured.lock().unwrap()).into_owned();
            if sock.exists() && text.contains("READY") {
                break;
            }
            assert!(Instant::now() < deadline, "PTY child did not become READY");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        #[cfg(unix)]
        {
            let mode = fs::metadata(&sock).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        // Dispatch a real PtyWake from mbx-wake against the supervised PTY control socket.
        let adapter = PtyWake;
        let target = WakeTarget {
            agent_id: "claude-pty".into(),
            status: AgentStatus::Idle,
            wake: WakeDescriptor {
                strategy: WakeStrategy::PtyControl,
                endpoint: Some(format!("unix://{}", sock.display())),
                ..Default::default()
            },
        };
        let signal = WakeSignal {
            trigger: WakeTriggerKind::DirectMessage,
            urgent: false,
            sender_id: "codex-1".into(),
            summary: "Check inbox".into(),
            prompt: "MBX_WAKE_PAYLOAD_42".into(),
            reference_id: "msg-1".into(),
            thread_id: None,
        };
        let t0 = Instant::now();
        let outcome = adapter.wake(&target, &signal).await;
        assert!(
            matches!(outcome, WakeAttemptResult::Woken { .. }),
            "got {outcome:?}"
        );
        assert!(
            t0.elapsed() >= Duration::from_millis(80),
            "expected idle window wait"
        );

        let exit_code = tokio::time::timeout(Duration::from_secs(3), pty_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(exit_code, 0);

        let full_output = String::from_utf8_lossy(&captured.lock().unwrap()).into_owned();
        assert!(
            full_output.contains("GOT:MBX_WAKE_PAYLOAD_42"),
            "unexpected PTY output: {full_output:?}"
        );
        assert!(
            !sock.exists(),
            "PTY control socket must be cleaned up on exit"
        );
    }
}
