use std::fs;
use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use clap::{Args, Parser, Subcommand, ValueEnum};
use mbx_audit::{AuditAction, AuditFilter};
use mbx_http::{ConfigOverrides, MbxAdminClient, load_config};
use mbx_mcp::{MbxMcpConfig, SessionLifecycleHook, run_stdio};
use mbx_ports::{MbxAdminBackend, MbxBackend};
use mbx_project_detect::detect_runtime_capabilities;
use mbx_types::{
    AckRequest, AdvertiseRequest, AgentAuth, AgentStatus, BlobRef, DiscoverRequest,
    DomainCapabilityInput, InboxRequest, LifecycleEventKind, MbxConfig, MbxError, MessagePriority,
    PublishRequest, RegisterRequest, RegisterResponse, RuntimeCapabilities, ScrubMode, SendRequest,
    SubscribeRequest, SubscriptionFilter, UpdateSeverity, WaitRequest, WakeDescriptor, WakePolicy,
    WakeStrategy,
};
use serde::Serialize;
use tokio_util::sync::CancellationToken;

use crate::SKILL_MD;
use crate::daemon::{
    admin_socket_path, connect_running_daemon, ensure_daemon_running, install_os_service,
    probe_daemon, resolve_home, run_daemon, stop_daemon, uninstall_os_service,
};
use crate::doctor::run_doctor;
use crate::hooks::{HookMode, evaluate_hook};
use crate::launcher::{HarnessTarget, LaunchOptions, run_launcher};
use crate::session::{SessionHint, remove_session_hint, resolve_agent_auth, save_session_hint};
use crate::watch::{format_live_event_line, format_model_field, run_watch};

#[derive(Debug)]
pub enum CliError {
    Mbx(MbxError),
    WaitTimeout,
    IntegrityFailed(String),
    ExitWithCode(u8),
}

impl From<MbxError> for CliError {
    fn from(value: MbxError) -> Self {
        Self::Mbx(value)
    }
}

pub fn exit_code_for_error(err: &CliError) -> u8 {
    match err {
        CliError::WaitTimeout => 5,
        CliError::IntegrityFailed(_) => 4,
        CliError::ExitWithCode(c) => *c,
        CliError::Mbx(e) => match e {
            MbxError::InvalidInput(_) => 2,
            MbxError::Unauthorized(_) | MbxError::Forbidden(_) => 3,
            MbxError::IntegrityError(_) => 4,
            _ => 1,
        },
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum LogFormat {
    Text,
    Json,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum StatusArg {
    Active,
    Busy,
    Idle,
}

impl From<StatusArg> for AgentStatus {
    fn from(v: StatusArg) -> Self {
        match v {
            StatusArg::Active => AgentStatus::Active,
            StatusArg::Busy => AgentStatus::Busy,
            StatusArg::Idle => AgentStatus::Idle,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum PriorityArg {
    Normal,
    Urgent,
}

impl From<PriorityArg> for MessagePriority {
    fn from(v: PriorityArg) -> Self {
        match v {
            PriorityArg::Normal => MessagePriority::Normal,
            PriorityArg::Urgent => MessagePriority::Urgent,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum SeverityArg {
    Low,
    Normal,
    High,
    Urgent,
}

impl From<SeverityArg> for UpdateSeverity {
    fn from(v: SeverityArg) -> Self {
        match v {
            SeverityArg::Low => UpdateSeverity::Low,
            SeverityArg::Normal => UpdateSeverity::Normal,
            SeverityArg::High => UpdateSeverity::High,
            SeverityArg::Urgent => UpdateSeverity::Urgent,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum WakeStrategyArg {
    None,
    InProcess,
    CodexWs,
    OpenCodeHttp,
    AcpPrompt,
    ClaudeChannel,
    PtyControl,
    Webhook,
}

impl From<WakeStrategyArg> for WakeStrategy {
    fn from(v: WakeStrategyArg) -> Self {
        match v {
            WakeStrategyArg::None => WakeStrategy::None,
            WakeStrategyArg::InProcess => WakeStrategy::InProcess,
            WakeStrategyArg::CodexWs => WakeStrategy::CodexWs,
            WakeStrategyArg::OpenCodeHttp => WakeStrategy::OpenCodeHttp,
            WakeStrategyArg::AcpPrompt => WakeStrategy::AcpPrompt,
            WakeStrategyArg::ClaudeChannel => WakeStrategy::ClaudeChannel,
            WakeStrategyArg::PtyControl => WakeStrategy::PtyControl,
            WakeStrategyArg::Webhook => WakeStrategy::Webhook,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum WakePolicyArg {
    DirectAndUrgent,
    AllSubscribed,
    ManualOnly,
}

impl From<WakePolicyArg> for WakePolicy {
    fn from(v: WakePolicyArg) -> Self {
        match v {
            WakePolicyArg::DirectAndUrgent => WakePolicy::DirectAndUrgent,
            WakePolicyArg::AllSubscribed => WakePolicy::AllSubscribed,
            WakePolicyArg::ManualOnly => WakePolicy::ManualOnly,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum LifecycleArg {
    Joined,
    Updated,
    Left,
}

impl From<LifecycleArg> for LifecycleEventKind {
    fn from(v: LifecycleArg) -> Self {
        match v {
            LifecycleArg::Joined => LifecycleEventKind::PeerJoined,
            LifecycleArg::Updated => LifecycleEventKind::PeerUpdated,
            LifecycleArg::Left => LifecycleEventKind::PeerLeft,
        }
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "mbx",
    version,
    about = "Local multi-agent discovery, pub/sub feeds, mailbox, and idle peer wakeup"
)]
pub struct Cli {
    /// Override mbx home directory (default ~/.mbx or MBX_HOME).
    #[arg(long, global = true, env = "MBX_HOME")]
    pub home: Option<PathBuf>,

    /// Emit machine-readable JSON output.
    #[arg(long, global = true)]
    pub json: bool,

    /// Explicit agent ID (defaults to MBX_AGENT_ID or active session hint).
    #[arg(long, global = true, env = "MBX_AGENT_ID")]
    pub agent: Option<String>,

    /// Explicit agent token (defaults to MBX_AGENT_TOKEN or active session hint).
    #[arg(long, global = true, env = "MBX_AGENT_TOKEN")]
    pub token: Option<String>,

    /// Structured log format written to stderr.
    #[arg(long, global = true, value_enum, default_value_t = LogFormat::Text)]
    pub log_format: LogFormat,

    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Manage the local mbx post-office daemon.
    Daemon {
        #[command(subcommand)]
        action: DaemonAction,
    },
    /// Serve the MCP 2026-07-28 interface over stdio.
    Mcp {
        #[command(subcommand)]
        action: McpAction,
    },
    /// Register an agent and discover active peers.
    Register(RegisterArgs),
    /// Update this agent's advertised card, task, status, or capabilities.
    Advertise(AdvertiseArgs),
    /// Discover active local agents ranked by swarm affinity.
    Discover(DiscoverArgs),
    /// Mark this agent offline cleanly and remove its local session hint.
    Unregister {
        #[arg(long)]
        reason: Option<String>,
    },
    /// Subscribe deliberately to peer updates and lifecycle events.
    Subscribe(SubscribeArgs),
    /// Remove a subscription by ID.
    Unsubscribe { subscription_id: String },
    /// List this agent's active subscriptions.
    Subscriptions,
    /// Publish a causal update to matching subscribers.
    Publish(PublishArgs),
    /// Send a direct or threaded message and wake idle recipients.
    Send(SendArgs),
    /// Inspect unread (or all) inbox items without marking them read.
    Inbox(InboxArgs),
    /// List conversation threads or inspect one thread's full history.
    Threads {
        thread_id: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    /// Acknowledge messages, feed delivery watermark, or discovered peer cursor.
    Ack(AckArgs),
    /// Block up to --timeout seconds waiting for matching messages, feed updates, or peer changes.
    Wait(WaitArgs),
    /// Upload or download verified content-addressed SHA-256 blobs.
    Blob {
        #[command(subcommand)]
        action: BlobAction,
    },
    /// Launch a coding harness with native idle-wake registration and clean teardown.
    Run {
        #[arg(value_enum)]
        target: HarnessTarget,
        #[arg(long)]
        agent_id: Option<String>,
        #[arg(long)]
        acp_endpoint: Option<String>,
        #[arg(last = true)]
        args: Vec<String>,
    },
    /// Fast turn-boundary inbox/peer check (never auto-starts daemon).
    Check {
        /// Emit Claude Code hook JSON when items are pending, or empty stdout when clean.
        #[arg(long)]
        hook: bool,
        #[arg(long, value_enum, default_value_t = HookMode::PreTool)]
        mode: HookMode,
    },
    /// Audit local permissions, daemon/WAL health, audit chain, asec scrubber, and harnesses.
    Doctor {
        /// Print ready-to-paste MCP, hook, and shell alias setup snippets.
        #[arg(long)]
        setup_harnesses: bool,
    },
    /// Stream real-time peer, pub/sub, message, and wake events over SSE.
    Watch {
        #[arg(long)]
        project: Option<String>,
        #[arg(long)]
        agent: Option<String>,
        #[arg(long)]
        topic: Option<String>,
        #[arg(long)]
        max_events: Option<usize>,
    },
    /// Inspect or cryptographically verify the hash-chained audit log.
    Audit(AuditArgs),
    /// Local admin controls routed exclusively over 0600 admin.sock.
    Admin {
        #[command(subcommand)]
        action: AdminAction,
    },
}

#[derive(Debug, Subcommand)]
pub enum DaemonAction {
    /// Run the daemon in the foreground.
    Run {
        #[arg(long)]
        port: Option<u16>,
        #[arg(long)]
        bind_addr: Option<String>,
        #[arg(long)]
        debug: Option<bool>,
        #[arg(long)]
        scrub_off: bool,
        #[arg(long, hide = true)]
        under_startup_lock: bool,
    },
    /// Start the daemon in the background (idempotent).
    Start {
        #[arg(long)]
        port: Option<u16>,
    },
    /// Gracefully stop the running daemon via admin.sock.
    Stop,
    /// Check daemon health without auto-starting it.
    Status,
    /// Install a user-level launchd (macOS) or systemd --user (Linux) service.
    Install,
    /// Remove the installed user-level OS service.
    Uninstall,
}

#[derive(Debug, Subcommand)]
pub enum McpAction {
    /// Run the MCP 2026-07-28 stdio server (auto-starts daemon if absent).
    Serve {
        #[arg(long)]
        agent_id: Option<String>,
        #[arg(long, default_value = "mcp")]
        harness: String,
        #[arg(long)]
        claude_channel: bool,
    },
}

#[derive(Debug, Args)]
pub struct RegisterArgs {
    #[arg(long)]
    pub agent_id: Option<String>,
    #[arg(long)]
    pub project_dir: Option<PathBuf>,
    #[arg(long, default_value = "cli")]
    pub harness: String,
    #[arg(long)]
    pub model: Option<String>,
    #[arg(long = "available-model")]
    pub available_models: Vec<String>,
    #[arg(long = "tool")]
    pub tools: Vec<String>,
    #[arg(long = "capability")]
    pub capabilities: Vec<String>,
    #[arg(long = "swarm")]
    pub extra_swarms: Vec<String>,
    #[arg(long, default_value = "")]
    pub summary: String,
    #[arg(long)]
    pub task: Option<String>,
    #[arg(long, value_enum)]
    pub wake_strategy: Option<WakeStrategyArg>,
    #[arg(long)]
    pub wake_endpoint: Option<String>,
    #[arg(long)]
    pub wake_target: Option<String>,
    #[arg(long, value_enum)]
    pub wake_policy: Option<WakePolicyArg>,
    #[arg(long)]
    pub wake_cooldown: Option<u64>,
    #[arg(long)]
    pub pid: Option<u32>,
}

#[derive(Debug, Args)]
pub struct AdvertiseArgs {
    #[arg(long, value_enum)]
    pub status: Option<StatusArg>,
    #[arg(long)]
    pub accepting_work: Option<bool>,
    #[arg(long)]
    pub summary: Option<String>,
    #[arg(long)]
    pub task: Option<String>,
    #[arg(long)]
    pub clear_task: bool,
    #[arg(long = "capability")]
    pub capabilities: Option<Vec<String>>,
    #[arg(long)]
    pub model: Option<String>,
    #[arg(long = "available-model")]
    pub available_models: Option<Vec<String>>,
    #[arg(long = "tool")]
    pub tools: Option<Vec<String>>,
    #[arg(long)]
    pub branch: Option<String>,
}

#[derive(Debug, Args)]
pub struct DiscoverArgs {
    #[arg(long)]
    pub only_new: bool,
    #[arg(long)]
    pub include_offline: bool,
    #[arg(long)]
    pub capability: Option<String>,
    #[arg(long)]
    pub model: Option<String>,
    #[arg(long)]
    pub harness: Option<String>,
    #[arg(long)]
    pub git_repo: Option<String>,
    #[arg(long)]
    pub project_glob: Option<String>,
}

#[derive(Debug, Args)]
pub struct SubscribeArgs {
    #[arg(long)]
    pub publisher: Option<String>,
    #[arg(long)]
    pub project_glob: Option<String>,
    #[arg(long)]
    pub git_repo: Option<String>,
    #[arg(long)]
    pub capability: Option<String>,
    #[arg(long = "topic")]
    pub topics: Vec<String>,
    #[arg(long = "lifecycle", value_enum)]
    pub lifecycle: Vec<LifecycleArg>,
    #[arg(long)]
    pub wake_on_routine: bool,
    #[arg(long)]
    pub coalesce_ms: Option<u64>,
    #[arg(long)]
    pub max_rate: Option<u32>,
}

#[derive(Debug, Args)]
pub struct PublishArgs {
    #[arg(long)]
    pub topic: String,
    #[arg(long)]
    pub summary: String,
    #[arg(long, default_value = "progress")]
    pub kind: String,
    #[arg(long, value_enum, default_value_t = SeverityArg::Normal)]
    pub severity: SeverityArg,
    #[arg(long)]
    pub body: Option<String>,
    #[arg(long = "attach")]
    pub attach: Vec<PathBuf>,
}

#[derive(Debug, Args)]
pub struct SendArgs {
    #[arg(long = "to", required = true)]
    pub to: Vec<String>,
    #[arg(long)]
    pub subject: String,
    #[arg(long)]
    pub body: String,
    #[arg(long, value_enum, default_value_t = PriorityArg::Normal)]
    pub priority: PriorityArg,
    #[arg(long)]
    pub thread: Option<String>,
    #[arg(long)]
    pub reply_to: Option<String>,
    #[arg(long)]
    pub ack_required: bool,
    #[arg(long = "attach")]
    pub attach: Vec<PathBuf>,
    #[arg(long)]
    pub max_hops: Option<u32>,
    #[arg(long)]
    pub ttl_secs: Option<u64>,
}

#[derive(Debug, Args)]
pub struct InboxArgs {
    #[arg(long)]
    pub bodies: bool,
    #[arg(long)]
    pub all: bool,
    #[arg(long = "ids")]
    pub ids: Vec<String>,
    #[arg(long)]
    pub limit: Option<usize>,
}

#[derive(Debug, Args)]
pub struct AckArgs {
    #[arg(long = "messages")]
    pub messages: Vec<String>,
    #[arg(long)]
    pub feed_seq: Option<i64>,
    #[arg(long)]
    pub peer_cursor: Option<i64>,
}

#[derive(Debug, Args)]
pub struct WaitArgs {
    #[arg(long, default_value_t = 30)]
    pub timeout: u64,
    #[arg(long)]
    pub thread: Option<String>,
    #[arg(long = "topic")]
    pub topics: Vec<String>,
    #[arg(long)]
    pub peers: bool,
    #[arg(long)]
    pub fail_on_timeout: bool,
}

#[derive(Debug, Subcommand)]
pub enum BlobAction {
    Put {
        file: PathBuf,
        #[arg(long)]
        name: Option<String>,
        #[arg(long, default_value = "application/octet-stream")]
        mime: String,
    },
    Get {
        sha256: String,
        #[arg(long)]
        out: Option<PathBuf>,
    },
}

#[derive(Debug, Args)]
pub struct AuditArgs {
    #[arg(long)]
    pub limit: Option<usize>,
    #[arg(long)]
    pub actor: Option<String>,
    #[arg(long)]
    pub action: Option<String>,
    #[arg(long)]
    pub denied_only: bool,
    #[arg(long)]
    pub verify: bool,
}

#[derive(Debug, Subcommand)]
pub enum AdminAction {
    Status,
    Evict {
        agent_id: String,
        #[arg(long)]
        reason: Option<String>,
    },
    Pause {
        #[arg(long)]
        reason: Option<String>,
    },
    Resume,
    Purge,
    Debug,
    DebugToggle {
        #[arg(long, conflicts_with = "disable")]
        enable: bool,
        #[arg(long, conflicts_with = "enable")]
        disable: bool,
    },
}

pub fn init_tracing(format: LogFormat) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn"));
    let builder = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr);
    match format {
        LogFormat::Text => {
            let _ = builder.try_init();
        }
        LogFormat::Json => {
            let _ = builder.json().try_init();
        }
    }
}

pub async fn main_entry() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(c) => c,
        Err(e) => {
            let code = match e.kind() {
                clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion => 0,
                _ => 2,
            };
            let _ = e.print();
            return ExitCode::from(code);
        }
    };

    init_tracing(cli.log_format);
    let json_mode = cli.json;

    match dispatch(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            let code = exit_code_for_error(&err);
            match &err {
                CliError::WaitTimeout => {
                    if !json_mode {
                        eprintln!("mbx wait timed out");
                    }
                }
                CliError::IntegrityFailed(msg) => {
                    if !json_mode {
                        eprintln!("integrity verification failed: {msg}");
                    }
                }
                CliError::ExitWithCode(_) => {}
                CliError::Mbx(e) => {
                    if json_mode {
                        let out = serde_json::json!({
                            "error": { "code": e.code(), "message": e.to_string() }
                        });
                        println!("{out}");
                    } else {
                        eprintln!("mbx error [{}]: {e}", e.code());
                    }
                }
            }
            ExitCode::from(code)
        }
    }
}

fn load_cli_config(
    home: Option<PathBuf>,
    port: Option<u16>,
    bind_addr: Option<String>,
    debug_enabled: Option<bool>,
    scrub_mode: Option<ScrubMode>,
) -> Result<MbxConfig, MbxError> {
    load_config(ConfigOverrides {
        home,
        bind_addr,
        port,
        debug_enabled,
        scrub_mode,
        asec_home: None,
    })
}

fn print_json<T: Serialize>(val: &T) -> Result<(), MbxError> {
    let text = serde_json::to_string_pretty(val)
        .map_err(|e| MbxError::Internal(format!("JSON encode error: {e}")))?;
    println!("{text}");
    Ok(())
}

fn read_offline_audit(
    home: &Path,
    filter: &AuditFilter,
) -> Result<Vec<mbx_audit::AuditEntry>, MbxError> {
    let path = home.join("audit.jsonl");
    if !path.exists() {
        return Ok(Vec::new());
    }
    let log =
        mbx_audit::AuditLog::open_file(&path).map_err(|e| MbxError::StorageError(e.to_string()))?;
    log.recent(filter)
        .map_err(|e| MbxError::StorageError(e.to_string()))
}

fn require_auth(cli: &Cli, home: &Path, cwd: &Path) -> Result<AgentAuth, MbxError> {
    resolve_agent_auth(home, cli.agent.as_deref(), cli.token.as_deref(), cwd).ok_or_else(|| {
        MbxError::Unauthorized(
            "no agent credentials found; run `mbx register` or pass --agent/--token".into(),
        )
    })
}

async fn upload_attachments(
    client: &dyn MbxBackend,
    auth: &AgentAuth,
    paths: &[PathBuf],
) -> Result<Vec<BlobRef>, MbxError> {
    let mut blobs = Vec::with_capacity(paths.len());
    for path in paths {
        let bytes = fs::read(path).map_err(|e| {
            MbxError::InvalidInput(format!("failed to read attachment {}: {e}", path.display()))
        })?;
        let name = path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("attachment")
            .to_owned();
        let mime = guess_mime(&name).to_owned();
        let blob_ref = client.put_blob(auth, name, mime, bytes).await?;
        blobs.push(blob_ref);
    }
    Ok(blobs)
}

fn guess_mime(filename: &str) -> &'static str {
    let lower = filename.to_ascii_lowercase();
    if lower.ends_with(".json") {
        "application/json"
    } else if lower.ends_with(".md") {
        "text/markdown"
    } else if lower.ends_with(".diff") || lower.ends_with(".patch") {
        "text/x-diff"
    } else if lower.ends_with(".txt") || lower.ends_with(".log") {
        "text/plain"
    } else {
        "application/octet-stream"
    }
}

struct FileSessionLifecycleHook {
    home: PathBuf,
}

impl SessionLifecycleHook for FileSessionLifecycleHook {
    fn on_registered(&self, resp: &RegisterResponse) {
        let _ = save_session_hint(
            &self.home,
            &SessionHint {
                agent_id: resp.agent_id.clone(),
                agent_token: resp.agent_token.clone(),
                project_dir: resp.card.project_dir.clone(),
                pid: resp.card.pid,
                updated_at: Utc::now(),
            },
        );
    }

    fn on_unregistered(&self, agent_id: &str, project_dir: &Path) {
        remove_session_hint(&self.home, agent_id, Some(project_dir));
    }
}

pub async fn dispatch(cli: Cli) -> Result<(), CliError> {
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let json = cli.json;

    match &cli.command {
        Commands::Daemon { action } => match action {
            DaemonAction::Run {
                port,
                bind_addr,
                debug,
                scrub_off,
                under_startup_lock,
            } => {
                let scrub = if *scrub_off {
                    Some(ScrubMode::Off)
                } else {
                    None
                };
                let cfg =
                    load_cli_config(cli.home.clone(), *port, bind_addr.clone(), *debug, scrub)?;
                run_daemon(cfg, *under_startup_lock).await?;
                Ok(())
            }
            DaemonAction::Start { port } => {
                let cfg = load_cli_config(cli.home.clone(), *port, None, None, None)?;
                let client = ensure_daemon_running(&cfg).await?;
                let health = client.health().await?;
                if json {
                    print_json(&health)?;
                } else {
                    println!(
                        "mbx daemon running (node={} agents={})",
                        health.node_id, health.active_agents
                    );
                }
                Ok(())
            }
            DaemonAction::Stop => {
                let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
                let stopped = stop_daemon(&cfg).await?;
                if json {
                    print_json(&serde_json::json!({ "stopped": stopped }))?;
                } else if stopped {
                    println!("mbx daemon stopped");
                } else {
                    println!("mbx daemon was not running");
                }
                Ok(())
            }
            DaemonAction::Status => {
                let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
                match probe_daemon(&cfg).await {
                    Some(health) => {
                        if json {
                            print_json(&health)?;
                        } else {
                            println!(
                                "running node={} version={} uptime={}s active_agents={} paused={} scrubber={:?}",
                                health.node_id,
                                health.version,
                                health.uptime_secs,
                                health.active_agents,
                                health.paused,
                                health.scrubber.status
                            );
                        }
                        Ok(())
                    }
                    None => {
                        if json {
                            print_json(&serde_json::json!({ "running": false }))?;
                        } else {
                            println!("not running");
                        }
                        Err(CliError::ExitWithCode(1))
                    }
                }
            }
            DaemonAction::Install => {
                let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
                let path = install_os_service(&cfg)?;
                if json {
                    print_json(&serde_json::json!({ "installed": path }))?;
                } else {
                    println!("installed service at {}", path.display());
                }
                Ok(())
            }
            DaemonAction::Uninstall => {
                let removed = uninstall_os_service()?;
                if json {
                    print_json(&serde_json::json!({ "uninstalled": removed }))?;
                } else if removed {
                    println!("uninstalled mbx service");
                } else {
                    println!("no installed mbx service found");
                }
                Ok(())
            }
        },

        Commands::Mcp { action } => match action {
            McpAction::Serve {
                agent_id,
                harness,
                claude_channel,
            } => {
                let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
                let home = resolve_home(&cfg);
                let client = Arc::new(ensure_daemon_running(&cfg).await?);
                let effective_id = agent_id.clone().or_else(|| cli.agent.clone());
                let ch_sock = if *claude_channel {
                    let suffix = effective_id
                        .as_deref()
                        .unwrap_or("stdio")
                        .replace(|c: char| !c.is_ascii_alphanumeric() && c != '-', "-");
                    Some(
                        home.join("run")
                            .join(format!("claude-ch-{suffix}-{}.sock", std::process::id())),
                    )
                } else {
                    None
                };
                let mcp_cfg = MbxMcpConfig {
                    working_dir: cwd,
                    default_harness: harness.clone(),
                    explicit_agent_id: effective_id,
                    explicit_wake: None,
                    claude_channel_socket: ch_sock,
                    skill_markdown: SKILL_MD.to_owned(),
                    wait_max_secs: cfg.limits_wait_max_secs,
                    session_hook: Some(Arc::new(FileSessionLifecycleHook { home })),
                };
                let shutdown = CancellationToken::new();
                let sd_sig = shutdown.clone();
                tokio::spawn(async move {
                    let _ = tokio::signal::ctrl_c().await;
                    sd_sig.cancel();
                });
                if std::io::stdin().is_terminal() {
                    eprintln!(
                        "mbx mcp serve: listening for MCP JSON-RPC on stdin/stdout (Ctrl+C to stop)"
                    );
                }
                run_stdio(client, mcp_cfg, shutdown).await?;
                Ok(())
            }
        },

        Commands::Register(args) => {
            let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
            let home = resolve_home(&cfg);
            let client = ensure_daemon_running(&cfg).await?;
            let project_dir = args.project_dir.clone().unwrap_or_else(|| cwd.clone());
            let project_dir_str = project_dir.to_string_lossy().into_owned();
            let wake = if args.wake_strategy.is_some()
                || args.wake_endpoint.is_some()
                || args.wake_policy.is_some()
                || args.wake_cooldown.is_some()
            {
                Some(WakeDescriptor {
                    strategy: args
                        .wake_strategy
                        .map(Into::into)
                        .unwrap_or(WakeStrategy::None),
                    endpoint: args.wake_endpoint.clone(),
                    target_id: args.wake_target.clone(),
                    policy: args
                        .wake_policy
                        .map(Into::into)
                        .unwrap_or(cfg.wake_default_policy),
                    cooldown_secs: args.wake_cooldown.unwrap_or(cfg.wake_default_cooldown_secs),
                    auth_token_env: None,
                })
            } else {
                None
            };
            let detected_rt = detect_runtime_capabilities(&args.harness, &project_dir, &[]);
            let current_model = args.model.clone().or(detected_rt.current_model);
            let available_models = if args.available_models.is_empty() {
                detected_rt.available_models
            } else {
                args.available_models.clone()
            };
            let req = RegisterRequest {
                agent_id: args.agent_id.clone().or_else(|| cli.agent.clone()),
                session_uuid: None,
                project_dir: project_dir_str.clone(),
                git_root: None,
                git_repo: None,
                git_branch: None,
                detected_stack: vec![],
                runtime: RuntimeCapabilities {
                    harness: detected_rt.harness,
                    current_model,
                    available_models,
                    tools: args.tools.clone(),
                },
                capabilities: args
                    .capabilities
                    .iter()
                    .cloned()
                    .map(DomainCapabilityInput::Name)
                    .collect(),
                extra_swarms: args.extra_swarms.clone(),
                wake,
                pid: args.pid,
                summary: args.summary.clone(),
                current_task: args.task.clone(),
            };
            let resp = client.register_and_discover(req).await?;
            save_session_hint(
                &home,
                &SessionHint {
                    agent_id: resp.agent_id.clone(),
                    agent_token: resp.agent_token.clone(),
                    project_dir: resp.card.project_dir.clone(),
                    pid: resp.card.pid,
                    updated_at: Utc::now(),
                },
            )?;
            if json {
                print_json(&resp)?;
            } else {
                println!(
                    "registered {} (discovered {} peer(s), cursor={})",
                    resp.agent_id,
                    resp.newly_discovered_peers.len(),
                    resp.peer_cursor
                );
                if resp.newly_discovered_peers.is_empty() {
                    println!("  no other active peers online yet");
                } else {
                    for p in &resp.newly_discovered_peers {
                        println!(
                            "  peer: {} [{}] dir={} model={} summary=\"{}\"",
                            p.card.agent_id,
                            p.card.runtime.harness,
                            p.card.project_dir,
                            format_model_field(p.card.runtime.current_model.as_deref()),
                            p.card.summary
                        );
                    }
                }
            }
            Ok(())
        }

        Commands::Advertise(args) => {
            let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
            let home = resolve_home(&cfg);
            let auth = require_auth(&cli, &home, &cwd)?;
            let client = ensure_daemon_running(&cfg).await?;
            let current_task = if args.clear_task {
                Some(None)
            } else {
                args.task.clone().map(Some)
            };
            let req = AdvertiseRequest {
                status: args.status.map(Into::into),
                accepting_work: args.accepting_work,
                summary: args.summary.clone(),
                current_task,
                capabilities: args.capabilities.as_ref().map(|caps| {
                    caps.iter()
                        .cloned()
                        .map(DomainCapabilityInput::Name)
                        .collect()
                }),
                current_model: args.model.clone().map(Some),
                available_models: args.available_models.clone(),
                tools: args.tools.clone(),
                wake: None,
                git_branch: args.branch.clone().map(Some),
            };
            let resp = client.advertise_agent(&auth, req).await?;
            if json {
                print_json(&resp)?;
            } else {
                println!(
                    "advertised {} seq={} material_change={}",
                    resp.card.agent_id, resp.card.seq, resp.material_change
                );
            }
            Ok(())
        }

        Commands::Discover(args) => {
            let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
            let home = resolve_home(&cfg);
            let auth = resolve_agent_auth(&home, cli.agent.as_deref(), cli.token.as_deref(), &cwd);
            let client = ensure_daemon_running(&cfg).await?;
            let resp = client
                .discover_peers(
                    auth.as_ref(),
                    DiscoverRequest {
                        only_new: args.only_new,
                        include_offline: args.include_offline,
                        capability: args.capability.clone(),
                        model: args.model.clone(),
                        harness: args.harness.clone(),
                        git_repo: args.git_repo.clone(),
                        project_glob: args.project_glob.clone(),
                    },
                )
                .await?;
            if json {
                print_json(&resp)?;
            } else if resp.peers.is_empty() {
                if args.only_new {
                    println!("No newly discovered peers (cursor={}).", resp.peer_cursor);
                } else {
                    println!("No active peers found (cursor={}).", resp.peer_cursor);
                }
            } else {
                println!(
                    "peers={} new={} cursor={}",
                    resp.peers.len(),
                    resp.newly_discovered_peers.len(),
                    resp.peer_cursor
                );
                for p in &resp.peers {
                    println!(
                        "  {} [{}] score={} dir={} branch={} model={} summary=\"{}\"",
                        p.card.agent_id,
                        p.card.runtime.harness,
                        p.affinity_score,
                        p.card.project_dir,
                        p.card.git_branch.as_deref().unwrap_or("-"),
                        format_model_field(p.card.runtime.current_model.as_deref()),
                        p.card.summary
                    );
                }
            }
            Ok(())
        }

        Commands::Unregister { reason } => {
            let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
            let home = resolve_home(&cfg);
            let auth = require_auth(&cli, &home, &cwd)?;
            let client = ensure_daemon_running(&cfg).await?;
            client.unregister_agent(&auth, reason.clone()).await?;
            remove_session_hint(&home, &auth.agent_id, Some(&cwd));
            if json {
                print_json(&serde_json::json!({ "unregistered": auth.agent_id }))?;
            } else {
                println!("unregistered {}", auth.agent_id);
            }
            Ok(())
        }

        Commands::Subscribe(args) => {
            let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
            let home = resolve_home(&cfg);
            let auth = require_auth(&cli, &home, &cwd)?;
            let client = ensure_daemon_running(&cfg).await?;
            let req = SubscribeRequest {
                filter: SubscriptionFilter {
                    publisher_id: args.publisher.clone(),
                    project_glob: args.project_glob.clone(),
                    git_repo: args.git_repo.clone(),
                    capability: args.capability.clone(),
                    topics: args.topics.clone(),
                    lifecycle_events: args.lifecycle.iter().copied().map(Into::into).collect(),
                },
                wake_on_routine: args.wake_on_routine,
                coalesce_window_ms: args.coalesce_ms,
                max_rate_per_min: args.max_rate,
            };
            let resp = client.subscribe(&auth, req).await?;
            if json {
                print_json(&resp)?;
            } else {
                println!("subscribed {}", resp.subscription.subscription_id);
            }
            Ok(())
        }

        Commands::Unsubscribe { subscription_id } => {
            let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
            let home = resolve_home(&cfg);
            let auth = require_auth(&cli, &home, &cwd)?;
            let client = ensure_daemon_running(&cfg).await?;
            let meta = client.unsubscribe(&auth, subscription_id).await?;
            if json {
                print_json(&meta)?;
            } else {
                println!("unsubscribed {subscription_id}");
            }
            Ok(())
        }

        Commands::Subscriptions => {
            let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
            let home = resolve_home(&cfg);
            let auth = require_auth(&cli, &home, &cwd)?;
            let client = ensure_daemon_running(&cfg).await?;
            let subs = client.list_subscriptions(&auth).await?;
            if json {
                print_json(&subs)?;
            } else if subs.is_empty() {
                println!("No active subscriptions.");
            } else {
                for s in &subs {
                    println!(
                        "{} publisher={} topics={:?} lifecycle={:?} wake_on_routine={}",
                        s.subscription_id,
                        s.filter.publisher_id.as_deref().unwrap_or("*"),
                        s.filter.topics,
                        s.filter.lifecycle_events,
                        s.wake_on_routine
                    );
                }
            }
            Ok(())
        }

        Commands::Publish(args) => {
            let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
            let home = resolve_home(&cfg);
            let auth = require_auth(&cli, &home, &cwd)?;
            let client = ensure_daemon_running(&cfg).await?;
            let blobs = upload_attachments(&client, &auth, &args.attach).await?;
            let resp = client
                .publish_and_notify(
                    &auth,
                    PublishRequest {
                        topic: args.topic.clone(),
                        kind: args.kind.clone(),
                        severity: args.severity.into(),
                        summary: args.summary.clone(),
                        body_md: args.body.clone(),
                        blobs,
                    },
                )
                .await?;
            if json {
                print_json(&resp)?;
            } else {
                println!(
                    "published {} seq={} subscribers={} redacted={}",
                    resp.event.event_id,
                    resp.event.publisher_seq,
                    resp.delivered_to_subscribers,
                    resp.redacted_count
                );
            }
            Ok(())
        }

        Commands::Send(args) => {
            let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
            let home = resolve_home(&cfg);
            let auth = require_auth(&cli, &home, &cwd)?;
            let client = ensure_daemon_running(&cfg).await?;
            let blobs = upload_attachments(&client, &auth, &args.attach).await?;
            let resp = client
                .send_and_wake(
                    &auth,
                    SendRequest {
                        to: args.to.clone(),
                        subject: args.subject.clone(),
                        body_md: args.body.clone(),
                        priority: args.priority.into(),
                        thread_id: args.thread.clone(),
                        reply_to: args.reply_to.clone(),
                        ack_required: args.ack_required,
                        blobs,
                        max_hops: args.max_hops,
                        ttl_secs: args.ttl_secs,
                    },
                )
                .await?;
            if json {
                print_json(&resp)?;
            } else {
                println!(
                    "sent {} thread={} delivered={} redacted={}",
                    resp.message.message_id,
                    resp.message.thread_id,
                    resp.delivered_to.join(","),
                    resp.redacted_count
                );
            }
            Ok(())
        }

        Commands::Inbox(args) => {
            let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
            let home = resolve_home(&cfg);
            let auth = require_auth(&cli, &home, &cwd)?;
            let client = ensure_daemon_running(&cfg).await?;
            let ids = if args.ids.is_empty() {
                None
            } else {
                Some(args.ids.clone())
            };
            let page = client
                .read_inbox(
                    &auth,
                    InboxRequest {
                        include_read: args.all,
                        include_bodies: args.bodies,
                        ids,
                        limit: args.limit,
                    },
                )
                .await?;
            if json {
                print_json(&page)?;
            } else if page.items.is_empty() {
                println!(
                    "Inbox is empty (unread_msgs={} unread_updates={} unreported_peers={}).",
                    page.mbx.unread_messages, page.mbx.unread_updates, page.mbx.unreported_peers
                );
            } else {
                let feed_seq_suffix = page
                    .latest_feed_delivery_seq
                    .map(|s| format!(" latest_feed_seq={s}"))
                    .unwrap_or_default();
                println!(
                    "inbox items={} unread_msgs={} unread_updates={} unreported_peers={}{feed_seq_suffix}",
                    page.items.len(),
                    page.mbx.unread_messages,
                    page.mbx.unread_updates,
                    page.mbx.unreported_peers
                );
                for item in &page.items {
                    let seq_tag = item
                        .delivery_seq
                        .map(|s| format!(" feed_seq={s}"))
                        .unwrap_or_default();
                    println!(
                        "  [{:?}] {}{seq_tag} from={} \"{}\" — {}",
                        item.kind, item.id, item.from, item.topic_or_subject, item.preview
                    );
                    if let Some(ref body) = item.body_md {
                        for line in body.lines() {
                            println!("    | {line}");
                        }
                    }
                    for blob in &item.blobs {
                        println!(
                            "    blob: {} ({} bytes, sha256={})",
                            blob.name, blob.size_bytes, blob.sha256
                        );
                    }
                }
            }
            Ok(())
        }

        Commands::Threads { thread_id, limit } => {
            let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
            let home = resolve_home(&cfg);
            let auth = resolve_agent_auth(&home, cli.agent.as_deref(), cli.token.as_deref(), &cwd);
            let client = ensure_daemon_running(&cfg).await?;
            if let Some(tid) = thread_id {
                let view = client.read_thread(auth.as_ref(), tid).await?;
                if json {
                    print_json(&view)?;
                } else {
                    println!(
                        "thread {} \"{}\" ({} messages)",
                        view.thread_id,
                        view.subject,
                        view.messages.len()
                    );
                    for m in &view.messages {
                        println!("  {} -> [{}]: {}", m.from, m.to.join(","), m.body_md);
                    }
                }
            } else {
                let threads = client.list_threads(*limit).await?;
                if json {
                    print_json(&threads)?;
                } else if threads.is_empty() {
                    println!("No threads yet.");
                } else {
                    for t in &threads {
                        println!(
                            "{} ({} msgs) \"{}\"",
                            t.thread_id, t.message_count, t.subject
                        );
                    }
                }
            }
            Ok(())
        }

        Commands::Ack(args) => {
            if args.messages.is_empty() && args.feed_seq.is_none() && args.peer_cursor.is_none() {
                return Err(MbxError::InvalidInput(
                    "specify at least one of --messages, --feed-seq, or --peer-cursor".into(),
                )
                .into());
            }
            let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
            let home = resolve_home(&cfg);
            let auth = require_auth(&cli, &home, &cwd)?;
            let client = ensure_daemon_running(&cfg).await?;
            let resp = client
                .ack(
                    &auth,
                    AckRequest {
                        message_ids: args.messages.clone(),
                        up_to_feed_delivery_seq: args.feed_seq,
                        peer_cursor: args.peer_cursor,
                    },
                )
                .await?;
            if json {
                print_json(&resp)?;
            } else {
                println!(
                    "acked messages={} feed_seq={} peer_cursor={}",
                    resp.acked_messages, resp.read_delivery_seq, resp.seen_peer_seq
                );
            }
            Ok(())
        }

        Commands::Wait(args) => {
            if args.timeout == 0 || args.timeout > 600 {
                return Err(MbxError::InvalidInput(
                    "--timeout must be between 1 and 600 seconds".into(),
                )
                .into());
            }
            let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
            let home = resolve_home(&cfg);
            let auth = require_auth(&cli, &home, &cwd)?;
            let client = ensure_daemon_running(&cfg).await?;
            if !json {
                eprintln!(
                    "Waiting up to {}s for matching events (Ctrl+C to stop)...",
                    args.timeout
                );
            }
            let resp = client
                .wait_for_events(
                    &auth,
                    WaitRequest {
                        timeout_secs: args.timeout,
                        thread_id: args.thread.clone(),
                        topics: args.topics.clone(),
                        include_peer_events: args.peers,
                    },
                )
                .await?;
            if json {
                print_json(&resp)?;
            } else if resp.timed_out {
                println!("timed out after {}s (no matching events)", args.timeout);
            } else {
                println!("received {} event(s):", resp.events.len());
                for ev in &resp.events {
                    println!("  {}", format_live_event_line(ev));
                }
            }
            if resp.timed_out && args.fail_on_timeout {
                return Err(CliError::WaitTimeout);
            }
            Ok(())
        }

        Commands::Blob { action } => {
            let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
            let home = resolve_home(&cfg);
            let client = ensure_daemon_running(&cfg).await?;
            match action {
                BlobAction::Put { file, name, mime } => {
                    let auth = require_auth(&cli, &home, &cwd)?;
                    let bytes = fs::read(file).map_err(|e| {
                        MbxError::InvalidInput(format!("failed to read {}: {e}", file.display()))
                    })?;
                    let blob_name = name.clone().unwrap_or_else(|| {
                        file.file_name()
                            .and_then(|s| s.to_str())
                            .unwrap_or("blob")
                            .to_owned()
                    });
                    let blob_ref = client
                        .put_blob(&auth, blob_name, mime.clone(), bytes)
                        .await?;
                    if json {
                        print_json(&blob_ref)?;
                    } else {
                        println!(
                            "stored {} ({} bytes, {})",
                            blob_ref.sha256, blob_ref.size_bytes, blob_ref.name
                        );
                    }
                    Ok(())
                }
                BlobAction::Get { sha256, out } => {
                    let auth =
                        resolve_agent_auth(&home, cli.agent.as_deref(), cli.token.as_deref(), &cwd);
                    let bytes = client.get_blob(auth.as_ref(), sha256).await?;
                    if let Some(dest) = out {
                        fs::write(dest, &bytes).map_err(|e| {
                            MbxError::Internal(format!("failed to write {}: {e}", dest.display()))
                        })?;
                        if json {
                            print_json(&serde_json::json!({
                                "sha256": sha256,
                                "bytes": bytes.len(),
                                "out": dest
                            }))?;
                        } else {
                            println!("wrote {} bytes to {}", bytes.len(), dest.display());
                        }
                    } else {
                        use std::io::Write;
                        std::io::stdout()
                            .write_all(&bytes)
                            .map_err(|e| MbxError::Internal(format!("stdout write error: {e}")))?;
                    }
                    Ok(())
                }
            }
        }

        Commands::Run {
            target,
            agent_id,
            acp_endpoint,
            args,
        } => {
            let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
            let code = run_launcher(
                &cfg,
                LaunchOptions {
                    target: *target,
                    agent_id: agent_id.clone().or_else(|| cli.agent.clone()),
                    acp_endpoint: acp_endpoint.clone(),
                    extra_args: args.clone(),
                    binary_override: None,
                },
            )
            .await?;
            if code != 0 {
                return Err(CliError::ExitWithCode(code));
            }
            Ok(())
        }

        Commands::Check { hook, mode } => {
            let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
            let home = resolve_home(&cfg);
            if *hook {
                if let Some(payload) = evaluate_hook(
                    &home,
                    cli.agent.as_deref(),
                    cli.token.as_deref(),
                    &cwd,
                    *mode,
                )
                .await
                {
                    println!("{payload}");
                }
                return Ok(());
            }
            let payload = evaluate_hook(
                &home,
                cli.agent.as_deref(),
                cli.token.as_deref(),
                &cwd,
                *mode,
            )
            .await;
            if json {
                print_json(&serde_json::json!({
                    "pending": payload.is_some(),
                    "hook_payload": payload.as_deref().and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())
                }))?;
            } else if let Some(p) = payload {
                println!("{p}");
            } else {
                println!("clean");
            }
            Ok(())
        }

        Commands::Doctor { setup_harnesses } => {
            let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
            let report = run_doctor(&cfg, *setup_harnesses).await;
            if json {
                print_json(&report)?;
            } else {
                println!(
                    "mbx doctor (home={}): {}",
                    report.home,
                    if report.ok { "OK" } else { "ISSUES FOUND" }
                );
                for c in &report.checks {
                    let mark = if c.ok { "OK" } else { "FAIL" };
                    println!("  [{mark}] {}: {}", c.name, c.detail);
                }
                println!("Harnesses:");
                for h in &report.harnesses {
                    println!(
                        "  {} -> {}",
                        h.name,
                        h.path.as_deref().unwrap_or("not found on PATH")
                    );
                }
                if let Some(ref snippets) = report.setup_snippets {
                    println!("\n{snippets}");
                }
            }
            if !report.ok {
                return Err(CliError::ExitWithCode(1));
            }
            Ok(())
        }

        Commands::Watch {
            project,
            agent,
            topic,
            max_events,
        } => {
            let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
            let client = connect_running_daemon(&cfg).await?;
            run_watch(
                &client,
                project.as_deref(),
                agent.as_deref(),
                topic.as_deref(),
                json,
                *max_events,
            )
            .await?;
            Ok(())
        }

        Commands::Audit(args) => {
            let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
            let home = resolve_home(&cfg);
            let admin_sock = admin_socket_path(&home);

            if args.verify {
                let check = if admin_sock.exists() {
                    let admin = MbxAdminClient::connect_uds(&admin_sock, Duration::from_secs(5));
                    match admin.verify_audit().await {
                        Ok(c) => c,
                        Err(_) => mbx_audit::verify_file(&home.join("audit.jsonl"))
                            .map_err(|e| MbxError::StorageError(e.to_string()))?,
                    }
                } else {
                    mbx_audit::verify_file(&home.join("audit.jsonl"))
                        .map_err(|e| MbxError::StorageError(e.to_string()))?
                };
                if json {
                    print_json(&check)?;
                } else {
                    println!("{}", check.detail);
                }
                if !check.valid {
                    return Err(CliError::IntegrityFailed(check.detail));
                }
                return Ok(());
            }

            let parsed_action: Option<AuditAction> = match args.action.as_deref() {
                Some(raw) => Some(serde_json::from_str(&format!("\"{raw}\"")).map_err(|_| {
                    MbxError::InvalidInput(format!("unknown audit action '{raw}'"))
                })?),
                None => None,
            };
            let filter = AuditFilter {
                limit: args.limit,
                actor: args.actor.clone(),
                action: parsed_action,
                denied_only: args.denied_only,
            };
            let entries = if admin_sock.exists() {
                let admin = MbxAdminClient::connect_uds(&admin_sock, Duration::from_secs(5));
                match admin.recent_audit(&filter).await {
                    Ok(e) => e,
                    Err(_) => read_offline_audit(&home, &filter)?,
                }
            } else {
                read_offline_audit(&home, &filter)?
            };
            if json {
                print_json(&entries)?;
            } else if entries.is_empty() {
                println!("No matching audit entries.");
            } else {
                for e in &entries {
                    println!(
                        "#{} {} actor={} action={:?} outcome={:?} detail=\"{}\"",
                        e.seq, e.timestamp, e.actor, e.action, e.outcome, e.detail
                    );
                }
            }
            Ok(())
        }

        Commands::Admin { action } => {
            let cfg = load_cli_config(cli.home.clone(), None, None, None, None)?;
            let home = resolve_home(&cfg);
            let admin_sock = admin_socket_path(&home);
            if !admin_sock.exists() || probe_daemon(&cfg).await.is_none() {
                return Err(MbxError::NotFound(
                    "mbx daemon is not running (start with `mbx daemon start`)".into(),
                )
                .into());
            }
            let admin = MbxAdminClient::connect_uds(admin_sock, Duration::from_secs(5));
            match action {
                AdminAction::Status => {
                    let st = admin.admin_status().await?;
                    if json {
                        print_json(&st)?;
                    } else {
                        println!(
                            "node={} paused={} debug={} active={} offline={} msgs={} feeds={} wal={}",
                            st.node_id,
                            st.paused,
                            st.debug_enabled,
                            st.active_agents,
                            st.offline_agents,
                            st.messages,
                            st.feed_events,
                            st.wal_mode
                        );
                    }
                    Ok(())
                }
                AdminAction::Evict { agent_id, reason } => {
                    let evicted = admin.evict_agent(agent_id, reason.clone()).await?;
                    if json {
                        print_json(&serde_json::json!({ "evicted": evicted }))?;
                    } else {
                        println!("evicted={evicted}");
                    }
                    Ok(())
                }
                AdminAction::Pause { reason } => {
                    let st = admin.pause(reason.clone()).await?;
                    if json {
                        print_json(&st)?;
                    } else {
                        println!("paused={}", st.paused);
                    }
                    Ok(())
                }
                AdminAction::Resume => {
                    let st = admin.resume().await?;
                    if json {
                        print_json(&st)?;
                    } else {
                        println!("paused={}", st.paused);
                    }
                    Ok(())
                }
                AdminAction::Purge => {
                    let res = admin.purge_expired().await?;
                    if json {
                        print_json(&res)?;
                    } else {
                        println!(
                            "purged msgs={} feeds={} offline={} blobs={}",
                            res.messages_deleted,
                            res.feed_events_deleted,
                            res.offline_agents_deleted,
                            res.blobs_deleted
                        );
                    }
                    Ok(())
                }
                AdminAction::Debug => {
                    let snap = admin.debug_snapshot().await?;
                    print_json(&snap)?;
                    Ok(())
                }
                AdminAction::DebugToggle { enable, disable } => {
                    let next = if *enable {
                        true
                    } else if *disable {
                        false
                    } else {
                        !admin.admin_status().await?.debug_enabled
                    };
                    let enabled = admin.set_debug_enabled(next).await?;
                    if json {
                        print_json(&serde_json::json!({ "debug_enabled": enabled }))?;
                    } else {
                        println!("debug_enabled={enabled}");
                    }
                    Ok(())
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_map_errors_to_stable_exit_codes_0_through_5() {
        assert_eq!(
            exit_code_for_error(&CliError::Mbx(MbxError::Internal("x".into()))),
            1
        );
        assert_eq!(
            exit_code_for_error(&CliError::Mbx(MbxError::InvalidInput("x".into()))),
            2
        );
        assert_eq!(
            exit_code_for_error(&CliError::Mbx(MbxError::Unauthorized("x".into()))),
            3
        );
        assert_eq!(
            exit_code_for_error(&CliError::Mbx(MbxError::Forbidden("x".into()))),
            3
        );
        assert_eq!(
            exit_code_for_error(&CliError::Mbx(MbxError::IntegrityError("x".into()))),
            4
        );
        assert_eq!(
            exit_code_for_error(&CliError::IntegrityFailed("bad line".into())),
            4
        );
        assert_eq!(exit_code_for_error(&CliError::WaitTimeout), 5);
    }

    #[test]
    fn should_parse_all_core_cli_subcommands_cleanly() {
        let _ =
            Cli::try_parse_from(["mbx", "--home", "/tmp/h", "--json", "daemon", "status"]).unwrap();
        let _ = Cli::try_parse_from([
            "mbx",
            "send",
            "--to",
            "peer-b",
            "--subject",
            "Hi",
            "--body",
            "Check",
            "--priority",
            "urgent",
            "--ack-required",
        ])
        .unwrap();
        let _ = Cli::try_parse_from([
            "mbx",
            "wait",
            "--timeout",
            "15",
            "--peers",
            "--fail-on-timeout",
        ])
        .unwrap();
        let _ = Cli::try_parse_from(["mbx", "admin", "debug-toggle", "--enable"]).unwrap();
        let _ = Cli::try_parse_from(["mbx", "audit", "--verify"]).unwrap();
    }
}
