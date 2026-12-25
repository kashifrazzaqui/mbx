use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::net::SocketAddr;
#[cfg(unix)]
use std::os::fd::AsRawFd;
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use mbx_audit::AuditLog;
use mbx_blobs::FsBlobStore;
use mbx_broker::{MbxBroker, MbxBrokerDeps};
use mbx_clock::SystemClock;
use mbx_crypto::{NodeKeypair, load_or_create_token};
use mbx_ports::{
    MbxBackend, MessageScrubber, NoopPeerSync, NoopScrubber, PeerSyncPort, WakeTransport,
};
use mbx_project_detect::UnixProcessProbe;
use mbx_scrub_asec::{AsecScrubber, AsecScrubberConfig};
use mbx_store_sqlite::{SqliteMbxStore, SqliteStoreConfig};
use mbx_types::{HealthResponse, MbxConfig, MbxError, ScrubMode};
use mbx_wake::{WakeCoordinator, WakeCoordinatorConfig};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use zeroize::Zeroizing;

use crate::admin_routes::admin_router;
use crate::agent_routes::agent_router_with_shutdown;
use crate::client::{MbxAdminClient, MbxClient};
use crate::config::expand_tilde;
use crate::middleware::harden_loopback_router;
use crate::server::{bind_uds, serve_tcp, serve_uds_listener};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HubMode {
    Auto,
    HostOnly,
    AttachOnly,
}

pub type ExtraTcpRoutesFactory =
    Box<dyn FnOnce(Arc<dyn MbxBackend>, CancellationToken) -> Router + Send>;

#[derive(Default)]
pub struct HubExtensions {
    pub custom_scrubber: Option<Arc<dyn MessageScrubber>>,
    pub extra_wake_adapters: Vec<Arc<dyn WakeTransport>>,
    pub peer_sync: Option<Arc<dyn PeerSyncPort>>,
    pub bind_tcp: bool,
    /// Set to `true` ONLY when a parent process already holds `DaemonStartupLock`
    /// while spawning `mbx daemon run`, preventing a self-deadlock on `daemon.lock`
    /// while `owner.lock` still enforces strict single-host mutual exclusion.
    pub caller_holds_startup_lock: bool,
    /// Optional hook to mount extra routes (e.g. `services/mbx`'s `/mcp` service)
    /// onto the loopback TCP router BEFORE `harden_loopback_router` wraps it with
    /// Origin/Host/Bearer guards. Keeps `mbx-http` completely free of `rmcp`.
    pub extra_tcp_routes: Option<ExtraTcpRoutesFactory>,
}

const DEFAULT_STARTUP_LOCK_TIMEOUT: Duration = Duration::from_secs(10);
const STARTUP_LOCK_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Acquires `<home>/run/daemon.lock` exclusively (RAII guard) so standalone CLI
/// auto-start and embedded `kcode` serialize cleanly without ever blocking unboundedly.
pub struct DaemonStartupLock {
    file: File,
}

impl DaemonStartupLock {
    pub fn acquire(home: &Path) -> Result<Self, MbxError> {
        Self::acquire_with_timeout(home, DEFAULT_STARTUP_LOCK_TIMEOUT)
    }

    pub fn acquire_with_timeout(home: &Path, timeout: Duration) -> Result<Self, MbxError> {
        let run_dir = home.join("run");
        ensure_private_dir(home)?;
        ensure_private_dir(&run_dir)?;
        let lock_path = run_dir.join("daemon.lock");
        let file = open_private_lock_file(&lock_path)?;
        #[cfg(unix)]
        {
            let deadline = std::time::Instant::now() + timeout.max(Duration::from_millis(1));
            loop {
                let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
                if rc == 0 {
                    break;
                }
                let err = std::io::Error::last_os_error();
                let would_block = err.kind() == std::io::ErrorKind::WouldBlock
                    || err.raw_os_error() == Some(libc::EWOULDBLOCK)
                    || err.raw_os_error() == Some(libc::EAGAIN);
                if !would_block {
                    return Err(MbxError::Internal(format!(
                        "failed to acquire daemon startup lock {}: {err}",
                        lock_path.display()
                    )));
                }
                if std::time::Instant::now() >= deadline {
                    return Err(MbxError::Internal(format!(
                        "timed out after {}ms waiting for daemon startup lock {}",
                        timeout.as_millis(),
                        lock_path.display()
                    )));
                }
                std::thread::sleep(STARTUP_LOCK_POLL_INTERVAL);
            }
        }
        Ok(Self { file })
    }
}

impl Drop for DaemonStartupLock {
    fn drop(&mut self) {
        #[cfg(unix)]
        unsafe {
            let _ = libc::flock(self.file.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

struct OwnerLock {
    file: File,
}

impl OwnerLock {
    fn try_acquire(home: &Path) -> Result<Option<Self>, MbxError> {
        let run_dir = home.join("run");
        ensure_private_dir(&run_dir)?;
        let lock_path = run_dir.join("owner.lock");
        let mut file = open_private_lock_file(&lock_path)?;
        #[cfg(unix)]
        {
            let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
            if rc != 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::WouldBlock
                    || err.raw_os_error() == Some(libc::EWOULDBLOCK)
                    || err.raw_os_error() == Some(libc::EAGAIN)
                {
                    return Ok(None);
                }
                return Err(MbxError::Internal(format!(
                    "failed to lock {}: {err}",
                    lock_path.display()
                )));
            }
        }
        let _ = file.set_len(0);
        let _ = writeln!(file, "{}", std::process::id());
        let _ = file.flush();
        Ok(Some(Self { file }))
    }
}

impl Drop for OwnerLock {
    fn drop(&mut self) {
        #[cfg(unix)]
        unsafe {
            let _ = libc::flock(self.file.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

pub enum HubHandle {
    /// Attached to an already-healthy hub (standalone or another embedded host).
    Attached {
        client: Arc<MbxClient>,
        admin_client: Arc<MbxAdminClient>,
        health: HealthResponse,
    },
    /// This process owns `<mbx.home>/run/mbx.sock` + `admin.sock` (+ optional TCP)
    /// and holds the kernel `owner.lock` until `shutdown_gracefully()` or drop.
    Hosted(HostedHub),
}

pub struct HostedHub {
    broker: Arc<MbxBroker>,
    store: Arc<SqliteMbxStore>,
    bearer_token: Zeroizing<String>,
    tcp_addr: Option<SocketAddr>,
    agent_sock: PathBuf,
    admin_sock: PathBuf,
    shutdown: CancellationToken,
    maint_tx: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
    _owner_lock: OwnerLock,
    cleaned_up: bool,
}

impl HostedHub {
    pub fn broker(&self) -> &Arc<MbxBroker> {
        &self.broker
    }

    pub fn bearer_token(&self) -> &str {
        self.bearer_token.as_str()
    }

    pub fn tcp_addr(&self) -> Option<SocketAddr> {
        self.tcp_addr
    }

    pub fn agent_socket_path(&self) -> &Path {
        &self.agent_sock
    }

    pub fn admin_socket_path(&self) -> &Path {
        &self.admin_sock
    }

    pub fn shutdown_token(&self) -> CancellationToken {
        self.shutdown.clone()
    }

    /// Cancels listeners and background reaper, waits up to `timeout` for in-flight
    /// tasks to drain, closes SQLite, unlinks owned socket files, and releases `owner.lock`.
    pub async fn shutdown_gracefully(mut self, timeout: Duration) {
        self.shutdown.cancel();
        let _ = self.maint_tx.send(true);

        let tasks = std::mem::take(&mut self.tasks);
        let drain = async {
            for handle in &tasks {
                let _ = handle.id();
            }
            for handle in tasks {
                let _ = handle.await;
            }
        };
        let _ = tokio::time::timeout(timeout, drain).await;

        self.store.close().await;
        let _ = fs::remove_file(&self.agent_sock);
        let _ = fs::remove_file(&self.admin_sock);
        self.cleaned_up = true;
        // `_owner_lock` drops right after this function returns, AFTER sockets are removed.
    }
}

impl Drop for HostedHub {
    fn drop(&mut self) {
        if !self.cleaned_up {
            self.shutdown.cancel();
            let _ = self.maint_tx.send(true);
            for handle in &self.tasks {
                handle.abort();
            }
            let _ = fs::remove_file(&self.agent_sock);
            let _ = fs::remove_file(&self.admin_sock);
            self.cleaned_up = true;
        }
    }
}

struct SocketRollbackGuard {
    agent_sock: PathBuf,
    admin_sock: PathBuf,
    created_agent: bool,
    created_admin: bool,
    armed: bool,
}

impl SocketRollbackGuard {
    fn new(agent_sock: PathBuf, admin_sock: PathBuf) -> Self {
        Self {
            agent_sock,
            admin_sock,
            created_agent: false,
            created_admin: false,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for SocketRollbackGuard {
    fn drop(&mut self) {
        if self.armed {
            if self.created_agent {
                let _ = fs::remove_file(&self.agent_sock);
            }
            if self.created_admin {
                let _ = fs::remove_file(&self.admin_sock);
            }
        }
    }
}

/// Acquires startup `flock` on `<home>/run/daemon.lock`, arbitrates ownership via
/// non-blocking `owner.lock`, cleans stale sockets only when kernel confirms no live
/// owner, opens SQLite/blobs/audit/keypair, binds `0600` sockets, and returns.
pub async fn start_or_attach_hub(
    mut config: MbxConfig,
    mode: HubMode,
    ext: HubExtensions,
) -> Result<HubHandle, MbxError> {
    let env_get = |k: &str| std::env::var(k).ok();
    config.home = expand_tilde(&config.home, &env_get);
    config.scrub_asec_home = expand_tilde(&config.scrub_asec_home, &env_get);
    config.validate()?;

    let home = config.home.clone();
    let run_dir = home.join("run");
    let blobs_dir = home.join("blobs");
    let sessions_dir = home.join("sessions");
    ensure_private_dir(&home)?;
    ensure_private_dir(&run_dir)?;
    ensure_private_dir(&blobs_dir)?;
    ensure_private_dir(&sessions_dir)?;

    let agent_sock = run_dir.join("mbx.sock");
    let admin_sock = run_dir.join("admin.sock");
    let probe_timeout = Duration::from_millis(config.daemon_probe_timeout_ms);
    let request_timeout = Duration::from_secs(10);

    // Serialize all concurrent startups across standalone CLI & embedded kcode,
    // unless the caller already holds `DaemonStartupLock` for a spawned child.
    let _startup_lock = if ext.caller_holds_startup_lock {
        None
    } else {
        let lock_home = home.clone();
        let lock_timeout = Duration::from_millis(config.daemon_startup_timeout_ms.max(1000));
        Some(
            tokio::task::spawn_blocking(move || {
                DaemonStartupLock::acquire_with_timeout(&lock_home, lock_timeout)
            })
            .await
            .map_err(|e| MbxError::Internal(format!("startup lock join failed: {e}")))??,
        )
    };

    if mode == HubMode::AttachOnly {
        return attach_to_running_hub(&agent_sock, &admin_sock, probe_timeout, request_timeout)
            .await
            .ok_or_else(|| {
                MbxError::NotFound(format!(
                    "no healthy mbx hub running at {}",
                    agent_sock.display()
                ))
            });
    }

    // Attempt non-blocking kernel ownership lock.
    let owner_lock = match OwnerLock::try_acquire(&home)? {
        Some(lock) => lock,
        None => {
            if mode == HubMode::HostOnly {
                return Err(MbxError::Conflict(format!(
                    "another mbx hub already holds {}",
                    run_dir.join("owner.lock").display()
                )));
            }
            // Another live owner holds owner.lock: attach cleanly (polling briefly if still finishing bind).
            let deadline = tokio::time::Instant::now()
                + Duration::from_millis(config.daemon_startup_timeout_ms);
            let poll = Duration::from_millis(config.daemon_startup_poll_ms.max(10));
            loop {
                if let Some(attached) =
                    attach_to_running_hub(&agent_sock, &admin_sock, probe_timeout, request_timeout)
                        .await
                {
                    return Ok(attached);
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(MbxError::Internal(format!(
                        "hub owner.lock is held, but {} did not answer /healthz within {}ms",
                        agent_sock.display(),
                        config.daemon_startup_timeout_ms
                    )));
                }
                tokio::time::sleep(poll).await;
            }
        }
    };

    // Kernel confirmed no live owner holds owner.lock. Clean stale sockets before binding.
    let _ = fs::remove_file(&agent_sock);
    let _ = fs::remove_file(&admin_sock);

    let keypair = Arc::new(
        NodeKeypair::load_or_create(&home.join("node.key"))
            .map_err(|e| MbxError::Internal(format!("failed to load node.key: {e}")))?,
    );
    let bearer_token = load_or_create_token(&home.join("mbx.token"), "mbx_tok_")
        .map_err(|e| MbxError::Internal(format!("failed to load mbx.token: {e}")))?;

    let store = Arc::new(
        SqliteMbxStore::open_file(
            &home.join("mbx.db"),
            SqliteStoreConfig {
                busy_timeout_ms: config.store_sqlite_busy_timeout_ms,
                max_connections: 4,
            },
        )
        .await?,
    );

    let blobs = match FsBlobStore::open(&blobs_dir, config.limits_blob_max_bytes) {
        Ok(b) => Arc::new(b),
        Err(e) => {
            store.close().await;
            return Err(MbxError::StorageError(format!(
                "failed to open blob store: {e}"
            )));
        }
    };

    let audit = match AuditLog::open_file(home.join("audit.jsonl")) {
        Ok(a) => Arc::new(a),
        Err(e) => {
            store.close().await;
            return Err(MbxError::StorageError(format!(
                "failed to open audit log: {e}"
            )));
        }
    };

    let clock = SystemClock::shared();
    let scrubber: Arc<dyn MessageScrubber> = match ext.custom_scrubber {
        Some(custom) => custom,
        None => match config.scrub_mode {
            ScrubMode::Off => Arc::new(NoopScrubber),
            ScrubMode::Asec => Arc::new(AsecScrubber::new(AsecScrubberConfig {
                asec_home: config.scrub_asec_home.clone(),
                timeout_ms: config.scrub_timeout_ms,
            })),
        },
    };

    let mut wake = WakeCoordinator::with_default_adapters(
        clock.clone(),
        WakeCoordinatorConfig {
            request_timeout_ms: config.wake_request_timeout_ms,
            default_policy: config.wake_default_policy,
            default_cooldown_secs: config.wake_default_cooldown_secs,
        },
    );
    for adapter in ext.extra_wake_adapters {
        wake.register_adapter(adapter);
    }

    let peer_sync: Arc<dyn PeerSyncPort> = ext.peer_sync.unwrap_or_else(|| Arc::new(NoopPeerSync));

    let blob_max_bytes = config.limits_blob_max_bytes;
    let bind_addr = config.http_bind_addr.clone();
    let bind_port = config.http_port;
    let allowed_hosts = config.http_allowed_hosts.clone();

    let broker = match MbxBroker::new(MbxBrokerDeps {
        config,
        store: store.clone(),
        blobs,
        audit,
        clock,
        keypair,
        scrubber,
        wake: Arc::new(wake),
        process_probe: Arc::new(UnixProcessProbe),
        peer_sync,
    }) {
        Ok(b) => Arc::new(b),
        Err(e) => {
            store.close().await;
            return Err(e);
        }
    };

    // Bind all listeners with clean rollback if ANY bind fails partway.
    let mut rollback = SocketRollbackGuard::new(agent_sock.clone(), admin_sock.clone());

    let agent_listener = match bind_uds(&agent_sock) {
        Ok(l) => {
            rollback.created_agent = true;
            l
        }
        Err(e) => {
            store.close().await;
            return Err(e);
        }
    };

    let admin_listener = match bind_uds(&admin_sock) {
        Ok(l) => {
            rollback.created_admin = true;
            l
        }
        Err(e) => {
            store.close().await;
            return Err(e);
        }
    };

    let tcp_listener = if ext.bind_tcp {
        match TcpListener::bind((bind_addr.as_str(), bind_port)).await {
            Ok(l) => Some(l),
            Err(e) => {
                store.close().await;
                return Err(MbxError::Internal(format!(
                    "failed to bind loopback TCP {bind_addr}:{bind_port}: {e}"
                )));
            }
        }
    } else {
        None
    };

    let tcp_addr = tcp_listener.as_ref().and_then(|l| l.local_addr().ok());

    // All fallible startup steps succeeded: disarm rollback and launch tasks.
    rollback.disarm();

    let shutdown = CancellationToken::new();
    let (maint_tx, maint_rx) = watch::channel(false);
    let mut tasks = Vec::new();

    // Forward shutdown token cancellation into the broker maintenance watch channel
    // (covers POST /admin/v1/shutdown as well as explicit shutdown_gracefully).
    {
        let sd = shutdown.clone();
        let mtx = maint_tx.clone();
        tokio::spawn(async move {
            sd.cancelled().await;
            let _ = mtx.send(true);
        });
    }

    tasks.push(broker.spawn_maintenance(maint_rx));

    let agent_app = agent_router_with_shutdown(broker.clone(), blob_max_bytes, shutdown.clone());
    tasks.push(tokio::spawn(serve_uds_listener(
        agent_listener,
        agent_app,
        shutdown.clone(),
    )));

    let admin_app = admin_router(broker.clone(), broker.clone(), Some(shutdown.clone()));
    tasks.push(tokio::spawn(serve_uds_listener(
        admin_listener,
        admin_app,
        shutdown.clone(),
    )));

    if let Some(listener) = tcp_listener {
        let mut tcp_app =
            agent_router_with_shutdown(broker.clone(), blob_max_bytes, shutdown.clone());
        if let Some(extra_factory) = ext.extra_tcp_routes {
            let extra = extra_factory(broker.clone(), shutdown.clone());
            tcp_app = tcp_app.merge(extra);
        }
        let hardened = harden_loopback_router(tcp_app, bearer_token.clone(), allowed_hosts);
        let sd = shutdown.clone();
        tasks.push(tokio::spawn(async move {
            let _ = serve_tcp(listener, hardened, sd).await;
        }));
    }

    Ok(HubHandle::Hosted(HostedHub {
        broker,
        store,
        bearer_token,
        tcp_addr,
        agent_sock,
        admin_sock,
        shutdown,
        maint_tx,
        tasks,
        _owner_lock: owner_lock,
        cleaned_up: false,
    }))
}

async fn attach_to_running_hub(
    agent_sock: &Path,
    admin_sock: &Path,
    probe_timeout: Duration,
    request_timeout: Duration,
) -> Option<HubHandle> {
    if !agent_sock.exists() {
        return None;
    }
    let client = Arc::new(MbxClient::connect_uds(agent_sock, request_timeout));
    let health = client.probe_health(probe_timeout).await.ok()?;
    let admin_client = Arc::new(MbxAdminClient::connect_uds(admin_sock, request_timeout));
    Some(HubHandle::Attached {
        client,
        admin_client,
        health,
    })
}

fn ensure_private_dir(path: &Path) -> Result<(), MbxError> {
    if !path.exists() {
        fs::create_dir_all(path).map_err(|e| {
            MbxError::Internal(format!("failed to create dir {}: {e}", path.display()))
        })?;
    }
    #[cfg(unix)]
    {
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).map_err(|e| {
            MbxError::Internal(format!(
                "failed to chmod dir {} to 0700: {e}",
                path.display()
            ))
        })?;
    }
    Ok(())
}

fn open_private_lock_file(path: &Path) -> Result<File, MbxError> {
    let mut opts = OpenOptions::new();
    opts.create(true).read(true).write(true);
    #[cfg(unix)]
    opts.mode(0o600);
    let file = opts.open(path).map_err(|e| {
        MbxError::Internal(format!("failed to open lock file {}: {e}", path.display()))
    })?;
    #[cfg(unix)]
    {
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    }
    Ok(file)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::{StatusCode, header};
    use axum::routing::get;
    use mbx_types::{DiscoverRequest, RegisterRequest, RuntimeCapabilities};
    use tempfile::TempDir;

    fn test_config(home: &Path, port: u16) -> MbxConfig {
        let mut cfg = MbxConfig::with_home(home.to_path_buf());
        cfg.http_port = port;
        cfg.scrub_mode = ScrubMode::Off;
        cfg
    }

    #[tokio::test]
    async fn should_rollback_sockets_and_release_owner_lock_when_tcp_bind_fails_partway() {
        let dir = TempDir::new().unwrap();
        let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let occupied_port = occupied.local_addr().unwrap().port();

        let err = start_or_attach_hub(
            test_config(dir.path(), occupied_port),
            HubMode::HostOnly,
            HubExtensions {
                bind_tcp: true,
                ..Default::default()
            },
        )
        .await;
        assert!(err.is_err(), "expected TCP port conflict failure");

        // Partial-failure guarantee: zero orphan socket files left behind.
        assert!(!dir.path().join("run/mbx.sock").exists());
        assert!(!dir.path().join("run/admin.sock").exists());

        // Subsequent hub startup with an available ephemeral port succeeds immediately
        // (proving owner.lock & daemon.lock were both released on rollback).
        let handle = start_or_attach_hub(
            test_config(dir.path(), 0),
            HubMode::HostOnly,
            HubExtensions {
                bind_tcp: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        match handle {
            HubHandle::Hosted(hub) => {
                assert!(hub.tcp_addr().is_some());
                hub.shutdown_gracefully(Duration::from_secs(2)).await;
            }
            HubHandle::Attached { .. } => panic!("expected Hosted"),
        }
        drop(occupied);
    }

    #[tokio::test]
    async fn should_arbitrate_concurrent_auto_starts_to_exactly_one_host_and_n_attachers() {
        let dir = TempDir::new().unwrap();
        let mut joins = Vec::new();
        for _ in 0..8 {
            let cfg = test_config(dir.path(), 0);
            joins.push(tokio::spawn(async move {
                start_or_attach_hub(cfg, HubMode::Auto, HubExtensions::default()).await
            }));
        }

        let mut hosted = Vec::new();
        let mut attached_node_ids = Vec::new();
        for j in joins {
            match j.await.unwrap().unwrap() {
                HubHandle::Hosted(h) => hosted.push(h),
                HubHandle::Attached { health, .. } => attached_node_ids.push(health.node_id),
            }
        }

        assert_eq!(hosted.len(), 1, "exactly one caller must host");
        assert_eq!(attached_node_ids.len(), 7, "all other callers must attach");
        let host = hosted.pop().unwrap();
        let host_node_id = host.broker().node_id();
        assert!(attached_node_ids.iter().all(|id| id == &host_node_id));

        host.shutdown_gracefully(Duration::from_secs(2)).await;
        assert!(!dir.path().join("run/mbx.sock").exists());
        assert!(!dir.path().join("run/admin.sock").exists());
    }

    #[tokio::test]
    async fn should_recover_stale_sockets_mount_extra_tcp_routes_and_preserve_state_across_handoff()
    {
        let dir = TempDir::new().unwrap();
        let run_dir = dir.path().join("run");
        fs::create_dir_all(&run_dir).unwrap();
        // Plant stale files without holding owner.lock.
        fs::write(run_dir.join("mbx.sock"), b"stale").unwrap();
        fs::write(run_dir.join("admin.sock"), b"stale").unwrap();

        let h1 = start_or_attach_hub(
            test_config(dir.path(), 0),
            HubMode::Auto,
            HubExtensions {
                bind_tcp: true,
                extra_tcp_routes: Some(Box::new(|_backend, _sd| {
                    Router::new().route("/custom-mcp-check", get(|| async { "mcp-ready" }))
                })),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let hub1 = match h1 {
            HubHandle::Hosted(h) => h,
            HubHandle::Attached { .. } => panic!("expected fresh host after stale cleanup"),
        };
        let node_id_1 = hub1.broker().node_id();
        let addr = hub1.tcp_addr().unwrap();
        let token = hub1.bearer_token().to_owned();

        // Extra TCP route is protected by Bearer guard; /admin/v1/status stays 404.
        let http = reqwest::Client::new();
        let unauth = http
            .get(format!("http://{addr}/custom-mcp-check"))
            .send()
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        let authed = http
            .get(format!("http://{addr}/custom-mcp-check"))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .send()
            .await
            .unwrap();
        assert_eq!(authed.status(), StatusCode::OK);
        assert_eq!(authed.text().await.unwrap(), "mcp-ready");

        let admin_on_tcp = http
            .get(format!("http://{addr}/admin/v1/status"))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .send()
            .await
            .unwrap();
        assert_eq!(admin_on_tcp.status(), StatusCode::NOT_FOUND);

        // Register an agent via broker, then shut down gracefully and hand off to hub2.
        let _ = hub1
            .broker()
            .register_and_discover(RegisterRequest {
                agent_id: Some("handoff-peer".into()),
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
                summary: "persisted".into(),
                current_task: None,
            })
            .await
            .unwrap();
        hub1.shutdown_gracefully(Duration::from_secs(2)).await;

        let h2 = start_or_attach_hub(
            test_config(dir.path(), 0),
            HubMode::Auto,
            HubExtensions::default(),
        )
        .await
        .unwrap();
        let hub2 = match h2 {
            HubHandle::Hosted(h) => h,
            HubHandle::Attached { .. } => panic!("expected hub2 to take over cleanly"),
        };
        assert_eq!(hub2.broker().node_id(), node_id_1);
        let peers = hub2
            .broker()
            .discover_peers(
                None,
                DiscoverRequest {
                    include_offline: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(peers.peers.len(), 1);
        assert_eq!(peers.peers[0].card.agent_id, "handoff-peer");

        hub2.shutdown_gracefully(Duration::from_secs(2)).await;
    }

    #[tokio::test]
    async fn should_boot_under_caller_startup_lock_without_deadlock_while_enforcing_owner_lock() {
        let dir = TempDir::new().unwrap();
        let _parent_lock = DaemonStartupLock::acquire(dir.path()).unwrap();

        let h1 = tokio::time::timeout(
            Duration::from_secs(2),
            start_or_attach_hub(
                test_config(dir.path(), 0),
                HubMode::HostOnly,
                HubExtensions {
                    caller_holds_startup_lock: true,
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("must not deadlock when parent holds DaemonStartupLock")
        .unwrap();

        let hub1 = match h1 {
            HubHandle::Hosted(h) => h,
            HubHandle::Attached { .. } => panic!("expected Hosted"),
        };

        // Even with caller_holds_startup_lock, owner.lock still blocks a second HostOnly hub.
        let dup = start_or_attach_hub(
            test_config(dir.path(), 0),
            HubMode::HostOnly,
            HubExtensions {
                caller_holds_startup_lock: true,
                ..Default::default()
            },
        )
        .await;
        assert!(matches!(dup, Err(MbxError::Conflict(_))));

        hub1.shutdown_gracefully(Duration::from_secs(2)).await;
    }

    #[test]
    fn should_time_out_cleanly_when_daemon_startup_lock_is_already_held() {
        let dir = TempDir::new().unwrap();
        let _held = DaemonStartupLock::acquire(dir.path()).unwrap();

        let t0 = std::time::Instant::now();
        let err = DaemonStartupLock::acquire_with_timeout(dir.path(), Duration::from_millis(120))
            .err()
            .expect("second lock acquisition must time out");
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "lock timeout took too long: {:?}",
            t0.elapsed()
        );
        assert!(
            err.to_string().contains("timed out"),
            "unexpected error: {err}"
        );
    }
}
