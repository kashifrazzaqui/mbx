use chrono::{DateTime, Utc};
use globset::{Glob, GlobSet, GlobSetBuilder};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::{AgentCard, MbxError};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleEventKind {
    PeerJoined,
    PeerUpdated,
    PeerLeft,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SubscriptionFilter {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_glob: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_repo: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<String>,
    #[serde(default)]
    pub topics: Vec<String>,
    #[serde(default)]
    pub lifecycle_events: Vec<LifecycleEventKind>,
}

impl SubscriptionFilter {
    pub fn is_empty(&self) -> bool {
        self.publisher_id.is_none()
            && self.project_glob.is_none()
            && self.git_repo.is_none()
            && self.capability.is_none()
            && self.topics.is_empty()
            && self.lifecycle_events.is_empty()
    }

    pub fn has_feed_criteria(&self) -> bool {
        self.publisher_id.is_some()
            || self.project_glob.is_some()
            || self.git_repo.is_some()
            || self.capability.is_some()
            || !self.topics.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Subscription {
    pub subscription_id: String,
    pub subscriber_id: String,
    pub filter: SubscriptionFilter,
    pub wake_on_routine: bool,
    pub coalesce_window_ms: u64,
    pub max_rate_per_min: u32,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct CompiledSubscriptionFilter {
    publisher_id: Option<String>,
    project_glob: Option<GlobSet>,
    git_repo: Option<String>,
    capability: Option<String>,
    topics: Option<GlobSet>,
    lifecycle_events: Vec<LifecycleEventKind>,
    has_feed_criteria: bool,
}

impl CompiledSubscriptionFilter {
    pub fn compile(filter: &SubscriptionFilter) -> Result<Self, MbxError> {
        let project_glob = match &filter.project_glob {
            Some(pat) => Some(compile_globset(&[pat.as_str()])?),
            None => None,
        };
        let topics = if filter.topics.is_empty() {
            None
        } else {
            let refs: Vec<&str> = filter.topics.iter().map(String::as_str).collect();
            Some(compile_globset(&refs)?)
        };

        Ok(Self {
            publisher_id: filter.publisher_id.clone(),
            project_glob,
            git_repo: filter.git_repo.as_ref().map(|s| s.to_lowercase()),
            capability: filter.capability.as_ref().map(|s| s.to_lowercase()),
            topics,
            lifecycle_events: filter.lifecycle_events.clone(),
            has_feed_criteria: filter.has_feed_criteria(),
        })
    }

    fn matches_agent_fields(&self, agent: &AgentCard) -> bool {
        if let Some(ref pub_id) = self.publisher_id
            && &agent.agent_id != pub_id
        {
            return false;
        }
        if let Some(ref glob) = self.project_glob
            && !glob.is_match(&agent.project_dir)
        {
            return false;
        }
        if let Some(ref want_repo) = self.git_repo {
            match &agent.git_repo {
                Some(repo) if repo.to_lowercase() == *want_repo => {}
                _ => return false,
            }
        }
        if let Some(ref want_cap) = self.capability {
            let has_cap = agent
                .capabilities
                .iter()
                .any(|c| c.name.to_lowercase() == *want_cap);
            if !has_cap {
                return false;
            }
        }
        true
    }

    /// Matches a published feed update against all non-empty filter fields using logical AND.
    /// Returns `false` for lifecycle-only subscriptions (no feed criteria set).
    pub fn matches_feed(&self, publisher: &AgentCard, topic: &str) -> bool {
        if !self.has_feed_criteria {
            return false;
        }
        if !self.matches_agent_fields(publisher) {
            return false;
        }
        if let Some(ref topics) = self.topics
            && !topics.is_match(topic)
        {
            return false;
        }
        true
    }

    /// Matches a peer lifecycle event (`PeerJoined`, `PeerUpdated`, `PeerLeft`).
    pub fn matches_lifecycle(&self, peer: &AgentCard, kind: LifecycleEventKind) -> bool {
        if !self.lifecycle_events.contains(&kind) {
            return false;
        }
        self.matches_agent_fields(peer)
    }
}

pub fn compile_globset(patterns: &[&str]) -> Result<GlobSet, MbxError> {
    let mut builder = GlobSetBuilder::new();
    for pat in patterns {
        let glob = Glob::new(pat)
            .map_err(|e| MbxError::InvalidInput(format!("invalid glob pattern '{pat}': {e}")))?;
        builder.add(glob);
    }
    builder
        .build()
        .map_err(|e| MbxError::InvalidInput(format!("failed to compile globset: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AgentStatus, DomainCapabilityInput, RuntimeCapabilities, WakeDescriptor};
    use chrono::TimeZone;

    fn make_agent(id: &str, dir: &str, repo: Option<&str>, caps: &[&str]) -> AgentCard {
        let ts = Utc.timestamp_millis_opt(1_700_000_000_000).unwrap();
        AgentCard {
            agent_id: id.into(),
            session_uuid: "uuid-1".into(),
            node_id: "ed25519:0123456789abcdef".into(),
            public_key: "pk".into(),
            seq: 1,
            project_dir: dir.into(),
            git_root: Some(dir.into()),
            git_repo: repo.map(str::to_owned),
            git_branch: Some("main".into()),
            detected_stack: vec!["rust".into()],
            runtime: RuntimeCapabilities::default(),
            capabilities: caps
                .iter()
                .map(|c| DomainCapabilityInput::Name((*c).into()).into_capability())
                .collect(),
            swarms: vec![],
            wake: WakeDescriptor::default(),
            pid: None,
            status: AgentStatus::Active,
            accepting_work: true,
            summary: String::new(),
            current_task: None,
            registered_at: ts,
            updated_at: ts,
            expires_at: ts,
            signature: String::new(),
        }
    }

    #[test]
    fn should_match_feed_with_and_semantics_and_exclude_lifecycle_only_subs() {
        let agent = make_agent(
            "api-agent",
            "/Users/dev/code/backend",
            Some("github.com/org/backend"),
            &["api-schema", "rust"],
        );

        let lifecycle_only = CompiledSubscriptionFilter::compile(&SubscriptionFilter {
            lifecycle_events: vec![LifecycleEventKind::PeerJoined, LifecycleEventKind::PeerLeft],
            ..Default::default()
        })
        .unwrap();
        assert!(!lifecycle_only.matches_feed(&agent, "schema/v2"));
        assert!(lifecycle_only.matches_lifecycle(&agent, LifecycleEventKind::PeerJoined));
        assert!(!lifecycle_only.matches_lifecycle(&agent, LifecycleEventKind::PeerUpdated));

        let combined = CompiledSubscriptionFilter::compile(&SubscriptionFilter {
            project_glob: Some("/Users/dev/code/*".into()),
            capability: Some("API-SCHEMA".into()),
            topics: vec!["schema/*".into()],
            ..Default::default()
        })
        .unwrap();
        assert!(combined.matches_feed(&agent, "schema/breaking"));
        assert!(!combined.matches_feed(&agent, "build/status"));

        let wrong_dir = make_agent("other", "/tmp/unrelated", None, &["api-schema"]);
        assert!(!combined.matches_feed(&wrong_dir, "schema/breaking"));
    }

    #[test]
    fn should_reject_invalid_glob_syntax_at_compile_time() {
        let bad = SubscriptionFilter {
            project_glob: Some("[unclosed".into()),
            ..Default::default()
        };
        assert!(matches!(
            CompiledSubscriptionFilter::compile(&bad),
            Err(MbxError::InvalidInput(_))
        ));
    }
}
