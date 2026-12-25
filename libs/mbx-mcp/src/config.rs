use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

use mbx_ports::MbxBackend;
use mbx_types::{AgentAuth, WakeDescriptor};
use rmcp::service::{RequestContext, RoleServer};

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

#[derive(Debug, Clone)]
pub struct MbxMcpConfig {
    pub working_dir: PathBuf,
    pub default_harness: String,
    pub explicit_agent_id: Option<String>,
    pub explicit_wake: Option<WakeDescriptor>,
    pub claude_channel_socket: Option<PathBuf>,
    pub skill_markdown: String,
    pub wait_max_secs: u64,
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
    pub(crate) explicit_model_override: Arc<AtomicBool>,
}

impl MbxMcpServer {
    pub fn new(backend: Arc<dyn MbxBackend>, config: MbxMcpConfig) -> Self {
        Self {
            backend,
            config: Arc::new(config),
            session_auth: Arc::new(RwLock::new(None)),
            explicit_model_override: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn set_explicit_model_override(&self, overridden: bool) {
        self.explicit_model_override
            .store(overridden, Ordering::Relaxed);
    }

    pub fn has_explicit_model_override(&self) -> bool {
        self.explicit_model_override.load(Ordering::Relaxed)
    }

    pub fn set_session_auth(&self, auth: Option<AgentAuth>) {
        let mut guard = self.session_auth.write().unwrap_or_else(|e| e.into_inner());
        *guard = auth;
    }

    pub fn get_session_auth(&self) -> Option<AgentAuth> {
        self.session_auth
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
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
