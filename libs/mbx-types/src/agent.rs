use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::WakePolicy;

/// Scoped credentials identifying an authenticated local agent.
/// Never logged, audited, or persisted in plaintext inside SQLite.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentAuth {
    pub agent_id: String,
    pub agent_token: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentStatus {
    Active,
    Busy,
    Idle,
    Offline,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DomainCapability {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
}

/// Accepts either shorthand `"api-schema"` or structured `DomainCapability`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum DomainCapabilityInput {
    Name(String),
    Full(DomainCapability),
}

impl DomainCapabilityInput {
    pub fn into_capability(self) -> DomainCapability {
        match self {
            Self::Name(name) => DomainCapability {
                name,
                description: None,
                tags: Vec::new(),
            },
            Self::Full(cap) => cap,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RuntimeCapabilities {
    pub harness: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_model: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub available_models: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tools: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WakeStrategy {
    None,
    InProcess,
    CodexWs,
    OpenCodeHttp,
    AcpPrompt,
    ClaudeChannel,
    PtyControl,
    Webhook,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct WakeDescriptor {
    pub strategy: WakeStrategy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_token_env: Option<String>,
    #[serde(default = "default_wake_policy")]
    pub policy: WakePolicy,
    #[serde(default = "default_wake_cooldown_secs")]
    pub cooldown_secs: u64,
}

fn default_wake_policy() -> WakePolicy {
    WakePolicy::DirectAndUrgent
}

fn default_wake_cooldown_secs() -> u64 {
    10
}

impl Default for WakeDescriptor {
    fn default() -> Self {
        Self {
            strategy: WakeStrategy::None,
            endpoint: None,
            target_id: None,
            auth_token_env: None,
            policy: WakePolicy::DirectAndUrgent,
            cooldown_secs: 10,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentCard {
    pub agent_id: String,
    pub session_uuid: String,
    pub node_id: String,
    pub public_key: String,
    pub seq: u64,
    pub project_dir: String,
    pub git_root: Option<String>,
    pub git_repo: Option<String>,
    pub git_branch: Option<String>,
    pub detected_stack: Vec<String>,
    pub runtime: RuntimeCapabilities,
    pub capabilities: Vec<DomainCapability>,
    pub swarms: Vec<String>,
    pub wake: WakeDescriptor,
    pub pid: Option<u32>,
    pub status: AgentStatus,
    pub accepting_work: bool,
    pub summary: String,
    pub current_task: Option<String>,
    pub registered_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub signature: String,
}

#[derive(Serialize)]
struct CanonicalAgentCard<'a> {
    agent_id: &'a str,
    session_uuid: &'a str,
    node_id: &'a str,
    public_key: &'a str,
    seq: u64,
    project_dir: &'a str,
    git_root: &'a Option<String>,
    git_repo: &'a Option<String>,
    git_branch: &'a Option<String>,
    detected_stack: &'a [String],
    runtime: &'a RuntimeCapabilities,
    capabilities: &'a [DomainCapability],
    swarms: &'a [String],
    wake: &'a WakeDescriptor,
    pid: Option<u32>,
    status: AgentStatus,
    accepting_work: bool,
    summary: &'a str,
    current_task: &'a Option<String>,
    registered_at_ms: i64,
    updated_at_ms: i64,
    expires_at_ms: i64,
}

impl AgentCard {
    /// Deterministic canonical JSON bytes over all fields except `signature`.
    pub fn canonical_signing_bytes(&self) -> Vec<u8> {
        let canonical = CanonicalAgentCard {
            agent_id: &self.agent_id,
            session_uuid: &self.session_uuid,
            node_id: &self.node_id,
            public_key: &self.public_key,
            seq: self.seq,
            project_dir: &self.project_dir,
            git_root: &self.git_root,
            git_repo: &self.git_repo,
            git_branch: &self.git_branch,
            detected_stack: &self.detected_stack,
            runtime: &self.runtime,
            capabilities: &self.capabilities,
            swarms: &self.swarms,
            wake: &self.wake,
            pid: self.pid,
            status: self.status,
            accepting_work: self.accepting_work,
            summary: &self.summary,
            current_task: &self.current_task,
            registered_at_ms: self.registered_at.timestamp_millis(),
            updated_at_ms: self.updated_at.timestamp_millis(),
            expires_at_ms: self.expires_at.timestamp_millis(),
        };
        serde_json::to_vec(&canonical).expect("canonical AgentCard serialization cannot fail")
    }

    /// Returns `true` if a card update changed user-visible discovery state.
    pub fn is_material_change(&self, prev: &AgentCard) -> bool {
        self.project_dir != prev.project_dir
            || self.git_branch != prev.git_branch
            || self.runtime != prev.runtime
            || self.capabilities != prev.capabilities
            || self.status != prev.status
            || self.accepting_work != prev.accepting_work
            || self.summary != prev.summary
            || self.current_task != prev.current_task
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn sample_card() -> AgentCard {
        let ts = Utc.timestamp_millis_opt(1_700_000_000_000).unwrap();
        AgentCard {
            agent_id: "codex-mbx".into(),
            session_uuid: "01940000-0000-7000-8000-000000000001".into(),
            node_id: "ed25519:0123456789abcdef".into(),
            public_key: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".into(),
            seq: 1,
            project_dir: "/Users/dev/mbx".into(),
            git_root: Some("/Users/dev/mbx".into()),
            git_repo: Some("github.com/dev/mbx".into()),
            git_branch: Some("main".into()),
            detected_stack: vec!["rust".into()],
            runtime: RuntimeCapabilities {
                harness: "codex".into(),
                current_model: Some("gpt-5.4".into()),
                available_models: vec!["gpt-5.4".into(), "o3".into()],
                tools: vec!["shell".into()],
            },
            capabilities: vec![DomainCapabilityInput::Name("rust".into()).into_capability()],
            swarms: vec!["machine:local".into()],
            wake: WakeDescriptor::default(),
            pid: Some(4242),
            status: AgentStatus::Active,
            accepting_work: true,
            summary: "Building mbx".into(),
            current_task: Some("Batch 1".into()),
            registered_at: ts,
            updated_at: ts,
            expires_at: ts,
            signature: "ed25519:sigA".into(),
        }
    }

    #[test]
    fn should_produce_identical_canonical_signing_bytes_regardless_of_signature_field() {
        let mut a = sample_card();
        let mut b = sample_card();
        a.signature = "ed25519:first".into();
        b.signature = "ed25519:second".into();
        assert_eq!(a.canonical_signing_bytes(), b.canonical_signing_bytes());

        b.current_task = Some("Batch 2".into());
        assert_ne!(a.canonical_signing_bytes(), b.canonical_signing_bytes());
    }

    #[test]
    fn should_detect_material_card_changes_and_ignore_heartbeat_only_updates() {
        let prev = sample_card();
        let mut heartbeat = prev.clone();
        heartbeat.expires_at = Utc.timestamp_millis_opt(1_700_000_300_000).unwrap();
        heartbeat.updated_at = heartbeat.expires_at;
        assert!(!heartbeat.is_material_change(&prev));

        let mut task_change = prev.clone();
        task_change.current_task = Some("Implementing broker".into());
        assert!(task_change.is_material_change(&prev));
    }

    #[test]
    fn should_deserialize_domain_capability_from_shorthand_string_or_full_object() {
        let short: DomainCapabilityInput = serde_json::from_str(r#""api-schema""#).unwrap();
        assert_eq!(
            short.into_capability(),
            DomainCapability {
                name: "api-schema".into(),
                description: None,
                tags: vec![],
            }
        );

        let full: DomainCapabilityInput = serde_json::from_str(
            r#"{"name":"api-schema","description":"Owns OpenAPI","tags":["rest"]}"#,
        )
        .unwrap();
        assert_eq!(full.into_capability().tags, vec!["rest"]);
    }
}
