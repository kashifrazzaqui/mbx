use std::path::PathBuf;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::MbxError;

pub const MAX_HOPS_HARD_CAP: u32 = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WakePolicy {
    DirectAndUrgent,
    AllSubscribed,
    ManualOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ScrubMode {
    Asec,
    Off,
}

/// Complete flat configuration schema matching the 27 dot-namespaced keys in `docs/architecture.md`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct MbxConfig {
    pub home: PathBuf,
    // mbx.http.*
    pub http_bind_addr: String,
    pub http_port: u16,
    pub http_allowed_hosts: Vec<String>,
    // mbx.daemon.*
    pub daemon_probe_timeout_ms: u64,
    pub daemon_startup_timeout_ms: u64,
    pub daemon_startup_poll_ms: u64,
    // mbx.store.*
    pub store_sqlite_busy_timeout_ms: u64,
    pub store_retention_days: u64,
    // mbx.presence.*
    pub presence_card_ttl_secs: u64,
    pub presence_reap_interval_ms: u64,
    // mbx.limits.*
    pub limits_inline_body_max_bytes: usize,
    pub limits_blob_max_bytes: usize,
    pub limits_max_recipients: usize,
    pub limits_default_max_hops: u32,
    pub limits_inbox_preview_chars: usize,
    pub limits_wait_max_secs: u64,
    // mbx.pubsub.*
    pub pubsub_default_coalesce_window_ms: u64,
    pub pubsub_default_max_rate_per_min: u32,
    // mbx.wake.*
    pub wake_default_policy: WakePolicy,
    pub wake_default_cooldown_secs: u64,
    pub wake_request_timeout_ms: u64,
    pub wake_pty_idle_ms: u64,
    // mbx.scrub.*
    pub scrub_mode: ScrubMode,
    pub scrub_asec_home: PathBuf,
    pub scrub_timeout_ms: u64,
    // mbx.debug.*
    pub debug_enabled: bool,
}

impl Default for MbxConfig {
    fn default() -> Self {
        Self {
            home: PathBuf::from("~/.mbx"),
            http_bind_addr: "127.0.0.1".to_owned(),
            http_port: 8775,
            http_allowed_hosts: vec!["127.0.0.1".to_owned(), "localhost".to_owned()],
            daemon_probe_timeout_ms: 250,
            daemon_startup_timeout_ms: 3_000,
            daemon_startup_poll_ms: 40,
            store_sqlite_busy_timeout_ms: 5_000,
            store_retention_days: 7,
            presence_card_ttl_secs: 300,
            presence_reap_interval_ms: 10_000,
            limits_inline_body_max_bytes: 16_384,
            limits_blob_max_bytes: 4_194_304,
            limits_max_recipients: 10,
            limits_default_max_hops: 8,
            limits_inbox_preview_chars: 120,
            limits_wait_max_secs: 120,
            pubsub_default_coalesce_window_ms: 2_000,
            pubsub_default_max_rate_per_min: 30,
            wake_default_policy: WakePolicy::DirectAndUrgent,
            wake_default_cooldown_secs: 10,
            wake_request_timeout_ms: 3_000,
            wake_pty_idle_ms: 1_500,
            scrub_mode: ScrubMode::Asec,
            scrub_asec_home: PathBuf::from("~/.agent-secrets"),
            scrub_timeout_ms: 200,
            debug_enabled: false,
        }
    }
}

impl MbxConfig {
    pub fn with_home(home: PathBuf) -> Self {
        Self {
            home,
            ..Self::default()
        }
    }

    pub fn validate(&self) -> Result<(), MbxError> {
        if self.home.as_os_str().is_empty() {
            return Err(MbxError::InvalidInput("mbx.home must not be empty".into()));
        }
        if self.http_bind_addr.trim().is_empty() {
            return Err(MbxError::InvalidInput(
                "mbx.http.bind_addr must not be empty".into(),
            ));
        }
        if self.http_allowed_hosts.is_empty() {
            return Err(MbxError::InvalidInput(
                "mbx.http.allowed_hosts must not be empty".into(),
            ));
        }
        if self.presence_card_ttl_secs == 0 {
            return Err(MbxError::InvalidInput(
                "mbx.presence.card_ttl_secs must be > 0".into(),
            ));
        }
        if self.presence_reap_interval_ms == 0 {
            return Err(MbxError::InvalidInput(
                "mbx.presence.reap_interval_ms must be > 0".into(),
            ));
        }
        if self.limits_inline_body_max_bytes == 0 {
            return Err(MbxError::InvalidInput(
                "mbx.limits.inline_body_max_bytes must be > 0".into(),
            ));
        }
        if self.limits_blob_max_bytes == 0 {
            return Err(MbxError::InvalidInput(
                "mbx.limits.blob_max_bytes must be > 0".into(),
            ));
        }
        if self.limits_max_recipients == 0 || self.limits_max_recipients > 100 {
            return Err(MbxError::InvalidInput(
                "mbx.limits.max_recipients must be in 1..=100".into(),
            ));
        }
        if self.limits_default_max_hops == 0 || self.limits_default_max_hops > MAX_HOPS_HARD_CAP {
            return Err(MbxError::InvalidInput(format!(
                "mbx.limits.default_max_hops must be in 1..={MAX_HOPS_HARD_CAP}"
            )));
        }
        if self.limits_wait_max_secs == 0 {
            return Err(MbxError::InvalidInput(
                "mbx.limits.wait_max_secs must be > 0".into(),
            ));
        }
        if self.daemon_probe_timeout_ms == 0 || self.daemon_startup_timeout_ms == 0 {
            return Err(MbxError::InvalidInput("daemon timeouts must be > 0".into()));
        }
        if self.wake_request_timeout_ms == 0 || self.scrub_timeout_ms == 0 {
            return Err(MbxError::InvalidInput(
                "wake and scrub timeouts must be > 0".into(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_validate_default_config_and_reject_out_of_range_bounds() {
        let cfg = MbxConfig::default();
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.http_port, 8775);
        assert!(!cfg.debug_enabled);

        let mut bad_hops = cfg.clone();
        bad_hops.limits_default_max_hops = 33;
        assert!(matches!(
            bad_hops.validate(),
            Err(MbxError::InvalidInput(_))
        ));

        let mut bad_body = cfg.clone();
        bad_body.limits_inline_body_max_bytes = 0;
        assert!(matches!(
            bad_body.validate(),
            Err(MbxError::InvalidInput(_))
        ));

        let mut bad_recipients = cfg;
        bad_recipients.limits_max_recipients = 101;
        assert!(matches!(
            bad_recipients.validate(),
            Err(MbxError::InvalidInput(_))
        ));
    }
}
