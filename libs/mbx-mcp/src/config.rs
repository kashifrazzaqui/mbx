use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

use mbx_ports::MbxBackend;
use mbx_types::{AgentAuth, MbxError, RegisterResponse, WakeDescriptor};
use rmcp::service::{RequestContext, RoleServer};

use crate::tools::{RegisterToolArgs, build_register_request};

pub const DEFAULT_MCP_INSTRUCTIONS: &str = "\
You are connected to mbx (Agent Message Exchange), the local multi-agent discovery, pub/sub, and mailbox hub.\n\
1. Call mbx_register on startup (if not already auto-registered) with your project summary, domain capabilities, and runtime/model info.\n\
2. Whenever mbx_register or mbx_discover returns entries in newly_discovered_peers, briefly tell the user in plain English what other agents are running (agent_id, harness/models, project directory/branch, capabilities, and current task), then call mbx_ack(peer_cursor) so you do not repeat the same report.\n\
3. Check the _mbx footer returned on every mbx_* tool call (unread_messages, unread_updates, unreported_peers).\n\
4. Call mbx_inbox (default preview mode) before fetching full bodies or lazy blobs (mbx://blobs/{sha256}), and call mbx_ack once handled.\n\
5. Subscribe deliberately with mbx_subscribe, keep mbx_publish updates concise (use blobs for large diffs/logs), never paste raw secrets, and keep threaded replies concise to respect max_hops.";

pub const META_AGENT_ID_KEY: &str = "mbx/agent_id";
pub const META_AGENT_TOKEN_KEY: &str = "mbx/agent_token";
pub const HEADER_AGENT_ID: &str = "x-mbx-agent-id";
pub const HEADER_AGENT_TOKEN: &str = "x-mbx-agent-token";

/// Optional lifecycle hook invoked when a stdio MCP session registers or unregisters,
/// allowing the service host to persist and clean up local session hints without coupling
/// `mbx-mcp` to filesystem paths.
pub trait SessionLifecycleHook: Send + Sync {
    fn on_registered(&self, resp: &RegisterResponse);
    fn on_unregistered(&self, agent_id: &str, project_dir: &Path);
}

#[derive(Clone)]
pub struct MbxMcpConfig {
    pub working_dir: PathBuf,
    pub default_harness: String,
    pub explicit_agent_id: Option<String>,
    pub explicit_wake: Option<WakeDescriptor>,
    pub claude_channel_socket: Option<PathBuf>,
    pub skill_markdown: String,
    pub wait_max_secs: u64,
    pub session_hook: Option<Arc<dyn SessionLifecycleHook>>,
}

impl fmt::Debug for MbxMcpConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MbxMcpConfig")
            .field("working_dir", &self.working_dir)
            .field("default_harness", &self.default_harness)
            .field("explicit_agent_id", &self.explicit_agent_id)
            .field("explicit_wake", &self.explicit_wake)
            .field("claude_channel_socket", &self.claude_channel_socket)
            .field("wait_max_secs", &self.wait_max_secs)
            .field("has_session_hook", &self.session_hook.is_some())
            .finish()
    }
}

impl Default for MbxMcpConfig {
    fn default() -> Self {
        Self {
            working_dir: PathBuf::from("."),
            default_harness: "mcp".to_owned(),
            explicit_agent_id: None,
            explicit_wake: None,
            claude_channel_socket: None,
            skill_markdown: DEFAULT_MCP_INSTRUCTIONS.to_owned(),
            wait_max_secs: 120,
            session_hook: None,
        }
    }
}

/// MCP `2026-07-28` (+ `2025-11-25`/`2025-06-18`) server handler over `MbxBackend`.
/// Compile-time isolated from SQLite, private keys, and `MbxAdminBackend`.
#[derive(Clone)]
pub struct MbxMcpServer {
    pub(crate) backend: Arc<dyn MbxBackend>,
    pub(crate) config: Arc<MbxMcpConfig>,
    pub(crate) session_auth: Arc<RwLock<Option<AgentAuth>>>,
    pub(crate) last_agent_id: Arc<RwLock<Option<String>>>,
    pub(crate) explicit_model_override: Arc<AtomicBool>,
    pub(crate) auto_rejoin_enabled: Arc<AtomicBool>,
    pub(crate) rejoin_lock: Arc<tokio::sync::Mutex<()>>,
}

impl MbxMcpServer {
    pub fn new(backend: Arc<dyn MbxBackend>, config: MbxMcpConfig) -> Self {
        Self {
            backend,
            config: Arc::new(config),
            session_auth: Arc::new(RwLock::new(None)),
            last_agent_id: Arc::new(RwLock::new(None)),
            explicit_model_override: Arc::new(AtomicBool::new(false)),
            auto_rejoin_enabled: Arc::new(AtomicBool::new(false)),
            rejoin_lock: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    pub fn set_explicit_model_override(&self, overridden: bool) {
        self.explicit_model_override
            .store(overridden, Ordering::Relaxed);
    }

    pub fn has_explicit_model_override(&self) -> bool {
        self.explicit_model_override.load(Ordering::Relaxed)
    }

    pub fn set_auto_rejoin_enabled(&self, enabled: bool) {
        self.auto_rejoin_enabled.store(enabled, Ordering::Relaxed);
    }

    pub fn is_auto_rejoin_enabled(&self) -> bool {
        self.auto_rejoin_enabled.load(Ordering::Relaxed)
    }

    pub fn set_session_auth(&self, auth: Option<AgentAuth>) {
        if let Some(ref a) = auth {
            let mut id_guard = self
                .last_agent_id
                .write()
                .unwrap_or_else(|e| e.into_inner());
            *id_guard = Some(a.agent_id.clone());
        }
        let mut guard = self.session_auth.write().unwrap_or_else(|e| e.into_inner());
        *guard = auth;
    }

    pub fn get_session_auth(&self) -> Option<AgentAuth> {
        self.session_auth
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn get_last_agent_id(&self) -> Option<String> {
        self.last_agent_id
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(crate) fn notify_registered(&self, resp: &RegisterResponse) {
        if let Some(ref hook) = self.config.session_hook {
            hook.on_registered(resp);
        }
    }

    pub(crate) fn notify_unregistered(&self, agent_id: &str) {
        if let Some(ref hook) = self.config.session_hook {
            hook.on_unregistered(agent_id, &self.config.working_dir);
        }
    }

    /// Re-registers a stdio session after TTL expiry, eviction, or transient startup failure,
    /// serialized under `rejoin_lock` so concurrent tool calls share one fresh token.
    pub(crate) async fn ensure_stdio_rejoin(
        &self,
        failed_auth: Option<&AgentAuth>,
    ) -> Result<AgentAuth, MbxError> {
        let _guard = self.rejoin_lock.lock().await;

        if let Some(current) = self.get_session_auth()
            && failed_auth.is_some_and(|old| old.agent_token != current.agent_token)
        {
            return Ok(current);
        }

        let agent_id = self
            .get_last_agent_id()
            .or_else(|| self.config.explicit_agent_id.clone());
        let req = build_register_request(
            self,
            RegisterToolArgs {
                agent_id,
                ..Default::default()
            },
        );
        let resp = self.backend.register_and_discover(req).await?;
        let auth = AgentAuth {
            agent_id: resp.agent_id.clone(),
            agent_token: resp.agent_token.clone(),
        };
        self.set_session_auth(Some(auth.clone()));
        self.notify_registered(&resp);
        Ok(auth)
    }

    /// Returns `true` when the request uses process-local stdio auth (not stateless `_meta` or HTTP headers).
    pub(crate) fn is_stdio_session_context(context: &RequestContext<RoleServer>) -> bool {
        context.meta.get(META_AGENT_ID_KEY).is_none()
            && context.extensions.get::<http::request::Parts>().is_none()
    }

    /// Resolves `AgentAuth` in strict priority order:
    /// 1. Explicit MCP request `_meta` (`mbx/agent_id` + `mbx/agent_token`)
    /// 2. Streamable HTTP headers (`X-Mbx-Agent-Id` + `X-Mbx-Agent-Token`)
    /// 3. Process-local stdio session state
    pub fn resolve_auth(&self, context: &RequestContext<RoleServer>) -> Option<AgentAuth> {
        if let (Some(id), Some(tok)) = (
            context
                .meta
                .get(META_AGENT_ID_KEY)
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty()),
            context
                .meta
                .get(META_AGENT_TOKEN_KEY)
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty()),
        ) {
            return Some(AgentAuth {
                agent_id: id.to_owned(),
                agent_token: tok.to_owned(),
            });
        }

        if let Some(parts) = context.extensions.get::<http::request::Parts>()
            && let (Some(id), Some(tok)) = (
                parts
                    .headers
                    .get(HEADER_AGENT_ID)
                    .and_then(|v| v.to_str().ok())
                    .filter(|s| !s.is_empty()),
                parts
                    .headers
                    .get(HEADER_AGENT_TOKEN)
                    .and_then(|v| v.to_str().ok())
                    .filter(|s| !s.is_empty()),
            )
        {
            return Some(AgentAuth {
                agent_id: id.to_owned(),
                agent_token: tok.to_owned(),
            });
        }

        self.get_session_auth()
    }
}
