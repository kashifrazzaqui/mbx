use std::fs;
use std::path::{Path, PathBuf};

use mbx_types::{MbxConfig, MbxError, ScrubMode, WakePolicy};

#[derive(Debug, Clone, Default)]
pub struct ConfigOverrides {
    pub home: Option<PathBuf>,
    pub bind_addr: Option<String>,
    pub port: Option<u16>,
    pub debug_enabled: Option<bool>,
    pub scrub_mode: Option<ScrubMode>,
    pub asec_home: Option<PathBuf>,
}

/// Resolves `MbxConfig` with strict precedence:
/// `CLI overrides > MBX_* env vars > <mbx.home>/config.toml > MbxConfig::default()`.
pub fn load_config(overrides: ConfigOverrides) -> Result<MbxConfig, MbxError> {
    load_config_with_env(overrides, |key| std::env::var(key).ok())
}

pub fn load_config_with_env<F>(
    overrides: ConfigOverrides,
    env_get: F,
) -> Result<MbxConfig, MbxError>
where
    F: Fn(&str) -> Option<String>,
{
    let mut cfg = MbxConfig::default();

    // Step 1: resolve `home` first so we know where `config.toml` lives.
    let home_raw = overrides
        .home
        .clone()
        .or_else(|| {
            env_get("MBX_HOME")
                .filter(|s| !s.trim().is_empty())
                .map(PathBuf::from)
        })
        .unwrap_or_else(|| cfg.home.clone());
    cfg.home = expand_tilde(&home_raw, &env_get);

    // Step 2: load optional `<home>/config.toml`.
    let toml_path = cfg.home.join("config.toml");
    if toml_path.is_file() {
        let raw = fs::read_to_string(&toml_path).map_err(|e| {
            MbxError::InvalidInput(format!("failed to read {}: {e}", toml_path.display()))
        })?;
        let table: toml::Value = toml::from_str(&raw).map_err(|e| {
            MbxError::InvalidInput(format!("invalid TOML in {}: {e}", toml_path.display()))
        })?;
        apply_toml(&mut cfg, &table)?;
        // Keep home resolved if CLI/env overrode it; expand tilde if config.toml set it.
        if overrides.home.is_none() && env_get("MBX_HOME").is_none() {
            cfg.home = expand_tilde(&cfg.home, &env_get);
        } else {
            cfg.home = expand_tilde(&home_raw, &env_get);
        }
    }

    // Step 3: apply `MBX_*` environment variables.
    if let Some(v) = env_get("MBX_HTTP_BIND_ADDR").filter(|s| !s.is_empty()) {
        cfg.http_bind_addr = v;
    }
    if let Some(v) = env_get("MBX_HTTP_PORT").filter(|s| !s.is_empty()) {
        cfg.http_port = v
            .parse::<u16>()
            .map_err(|_| MbxError::InvalidInput(format!("invalid MBX_HTTP_PORT '{v}'")))?;
    }
    if let Some(v) = env_get("MBX_HTTP_ALLOWED_HOSTS").filter(|s| !s.is_empty()) {
        cfg.http_allowed_hosts = v
            .split(',')
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .collect();
    }
    if let Some(v) = env_get("MBX_DAEMON_PROBE_TIMEOUT_MS").filter(|s| !s.is_empty()) {
        cfg.daemon_probe_timeout_ms = parse_u64_env("MBX_DAEMON_PROBE_TIMEOUT_MS", &v)?;
    }
    if let Some(v) = env_get("MBX_DAEMON_STARTUP_TIMEOUT_MS").filter(|s| !s.is_empty()) {
        cfg.daemon_startup_timeout_ms = parse_u64_env("MBX_DAEMON_STARTUP_TIMEOUT_MS", &v)?;
    }
    if let Some(v) = env_get("MBX_PRESENCE_CARD_TTL_SECS").filter(|s| !s.is_empty()) {
        cfg.presence_card_ttl_secs = parse_u64_env("MBX_PRESENCE_CARD_TTL_SECS", &v)?;
    }
    if let Some(v) = env_get("MBX_PRESENCE_REAP_INTERVAL_MS").filter(|s| !s.is_empty()) {
        cfg.presence_reap_interval_ms = parse_u64_env("MBX_PRESENCE_REAP_INTERVAL_MS", &v)?;
    }
    if let Some(v) = env_get("MBX_SCRUB_MODE").filter(|s| !s.is_empty()) {
        cfg.scrub_mode = parse_scrub_mode(&v)?;
    }
    if let Some(v) = env_get("MBX_SCRUB_ASEC_HOME")
        .or_else(|| env_get("AGENT_SECRETS_HOME"))
        .filter(|s| !s.is_empty())
    {
        cfg.scrub_asec_home = PathBuf::from(v);
    }
    if let Some(v) = env_get("MBX_SCRUB_TIMEOUT_MS").filter(|s| !s.is_empty()) {
        cfg.scrub_timeout_ms = parse_u64_env("MBX_SCRUB_TIMEOUT_MS", &v)?;
    }
    if let Some(v) = env_get("MBX_DEBUG_ENABLED").filter(|s| !s.is_empty()) {
        cfg.debug_enabled = parse_bool_env("MBX_DEBUG_ENABLED", &v)?;
    }

    // Step 4: apply CLI overrides (highest precedence).
    if let Some(home) = overrides.home {
        cfg.home = expand_tilde(&home, &env_get);
    }
    if let Some(bind_addr) = overrides.bind_addr {
        cfg.http_bind_addr = bind_addr;
    }
    if let Some(port) = overrides.port {
        cfg.http_port = port;
    }
    if let Some(debug_enabled) = overrides.debug_enabled {
        cfg.debug_enabled = debug_enabled;
    }
    if let Some(scrub_mode) = overrides.scrub_mode {
        cfg.scrub_mode = scrub_mode;
    }
    if let Some(asec_home) = overrides.asec_home {
        cfg.scrub_asec_home = asec_home;
    }

    cfg.scrub_asec_home = expand_tilde(&cfg.scrub_asec_home, &env_get);
    cfg.validate()?;
    Ok(cfg)
}

pub fn expand_tilde<F>(path: &Path, env_get: &F) -> PathBuf
where
    F: Fn(&str) -> Option<String>,
{
    let Some(s) = path.to_str() else {
        return path.to_path_buf();
    };
    if s == "~" {
        if let Some(home) = env_get("HOME") {
            return PathBuf::from(home);
        }
    } else if let Some(rest) = s.strip_prefix("~/")
        && let Some(home) = env_get("HOME")
    {
        return PathBuf::from(home).join(rest);
    }
    path.to_path_buf()
}

fn lookup<'a>(root: &'a toml::Value, dotted_key: &str) -> Option<&'a toml::Value> {
    // Support both canonical `mbx.http.port` (nested `[mbx.http]`) and shorthand `[http]`.
    if let Some(val) = lookup_path(root, dotted_key) {
        return Some(val);
    }
    if let Some(stripped) = dotted_key.strip_prefix("mbx.") {
        return lookup_path(root, stripped);
    }
    None
}

fn lookup_path<'a>(root: &'a toml::Value, dotted: &str) -> Option<&'a toml::Value> {
    if let Some(direct) = root.get(dotted) {
        return Some(direct);
    }
    let mut cur = root;
    for part in dotted.split('.') {
        cur = cur.get(part)?;
    }
    Some(cur)
}

fn apply_toml(cfg: &mut MbxConfig, root: &toml::Value) -> Result<(), MbxError> {
    if let Some(v) = lookup(root, "mbx.home").and_then(toml::Value::as_str) {
        cfg.home = PathBuf::from(v);
    }
    if let Some(v) = lookup(root, "mbx.http.bind_addr").and_then(toml::Value::as_str) {
        cfg.http_bind_addr = v.to_owned();
    }
    if let Some(v) = lookup(root, "mbx.http.port").and_then(toml::Value::as_integer) {
        cfg.http_port = u16::try_from(v)
            .map_err(|_| MbxError::InvalidInput(format!("invalid mbx.http.port {v}")))?;
    }
    if let Some(arr) = lookup(root, "mbx.http.allowed_hosts").and_then(toml::Value::as_array) {
        cfg.http_allowed_hosts = arr
            .iter()
            .filter_map(toml::Value::as_str)
            .map(str::to_owned)
            .collect();
    }
    if let Some(v) = lookup(root, "mbx.daemon.probe_timeout_ms").and_then(toml::Value::as_integer) {
        cfg.daemon_probe_timeout_ms = to_u64("mbx.daemon.probe_timeout_ms", v)?;
    }
    if let Some(v) = lookup(root, "mbx.daemon.startup_timeout_ms").and_then(toml::Value::as_integer)
    {
        cfg.daemon_startup_timeout_ms = to_u64("mbx.daemon.startup_timeout_ms", v)?;
    }
    if let Some(v) = lookup(root, "mbx.daemon.startup_poll_ms").and_then(toml::Value::as_integer) {
        cfg.daemon_startup_poll_ms = to_u64("mbx.daemon.startup_poll_ms", v)?;
    }
    if let Some(v) =
        lookup(root, "mbx.store.sqlite_busy_timeout_ms").and_then(toml::Value::as_integer)
    {
        cfg.store_sqlite_busy_timeout_ms = to_u64("mbx.store.sqlite_busy_timeout_ms", v)?;
    }
    if let Some(v) = lookup(root, "mbx.store.retention_days").and_then(toml::Value::as_integer) {
        cfg.store_retention_days = to_u64("mbx.store.retention_days", v)?;
    }
    if let Some(v) = lookup(root, "mbx.presence.card_ttl_secs").and_then(toml::Value::as_integer) {
        cfg.presence_card_ttl_secs = to_u64("mbx.presence.card_ttl_secs", v)?;
    }
    if let Some(v) = lookup(root, "mbx.presence.reap_interval_ms").and_then(toml::Value::as_integer)
    {
        cfg.presence_reap_interval_ms = to_u64("mbx.presence.reap_interval_ms", v)?;
    }
    if let Some(v) =
        lookup(root, "mbx.limits.inline_body_max_bytes").and_then(toml::Value::as_integer)
    {
        cfg.limits_inline_body_max_bytes = to_u64("mbx.limits.inline_body_max_bytes", v)? as usize;
    }
    if let Some(v) = lookup(root, "mbx.limits.blob_max_bytes").and_then(toml::Value::as_integer) {
        cfg.limits_blob_max_bytes = to_u64("mbx.limits.blob_max_bytes", v)? as usize;
    }
    if let Some(v) = lookup(root, "mbx.limits.max_recipients").and_then(toml::Value::as_integer) {
        cfg.limits_max_recipients = to_u64("mbx.limits.max_recipients", v)? as usize;
    }
    if let Some(v) = lookup(root, "mbx.limits.default_max_hops").and_then(toml::Value::as_integer) {
        cfg.limits_default_max_hops = to_u64("mbx.limits.default_max_hops", v)? as u32;
    }
    if let Some(v) =
        lookup(root, "mbx.limits.inbox_preview_chars").and_then(toml::Value::as_integer)
    {
        cfg.limits_inbox_preview_chars = to_u64("mbx.limits.inbox_preview_chars", v)? as usize;
    }
    if let Some(v) = lookup(root, "mbx.limits.wait_max_secs").and_then(toml::Value::as_integer) {
        cfg.limits_wait_max_secs = to_u64("mbx.limits.wait_max_secs", v)?;
    }
    if let Some(v) =
        lookup(root, "mbx.pubsub.default_coalesce_window_ms").and_then(toml::Value::as_integer)
    {
        cfg.pubsub_default_coalesce_window_ms = to_u64("mbx.pubsub.default_coalesce_window_ms", v)?;
    }
    if let Some(v) =
        lookup(root, "mbx.pubsub.default_max_rate_per_min").and_then(toml::Value::as_integer)
    {
        cfg.pubsub_default_max_rate_per_min =
            to_u64("mbx.pubsub.default_max_rate_per_min", v)? as u32;
    }
    if let Some(v) = lookup(root, "mbx.wake.default_policy").and_then(toml::Value::as_str) {
        cfg.wake_default_policy = match v {
            "direct_and_urgent" => WakePolicy::DirectAndUrgent,
            "all_subscribed" => WakePolicy::AllSubscribed,
            "manual_only" => WakePolicy::ManualOnly,
            other => {
                return Err(MbxError::InvalidInput(format!(
                    "invalid mbx.wake.default_policy '{other}'"
                )));
            }
        };
    }
    if let Some(v) =
        lookup(root, "mbx.wake.default_cooldown_secs").and_then(toml::Value::as_integer)
    {
        cfg.wake_default_cooldown_secs = to_u64("mbx.wake.default_cooldown_secs", v)?;
    }
    if let Some(v) = lookup(root, "mbx.wake.request_timeout_ms").and_then(toml::Value::as_integer) {
        cfg.wake_request_timeout_ms = to_u64("mbx.wake.request_timeout_ms", v)?;
    }
    if let Some(v) = lookup(root, "mbx.wake.pty_idle_ms").and_then(toml::Value::as_integer) {
        cfg.wake_pty_idle_ms = to_u64("mbx.wake.pty_idle_ms", v)?;
    }
    if let Some(v) = lookup(root, "mbx.scrub.mode").and_then(toml::Value::as_str) {
        cfg.scrub_mode = parse_scrub_mode(v)?;
    }
    if let Some(v) = lookup(root, "mbx.scrub.asec_home").and_then(toml::Value::as_str) {
        cfg.scrub_asec_home = PathBuf::from(v);
    }
    if let Some(v) = lookup(root, "mbx.scrub.timeout_ms").and_then(toml::Value::as_integer) {
        cfg.scrub_timeout_ms = to_u64("mbx.scrub.timeout_ms", v)?;
    }
    if let Some(v) = lookup(root, "mbx.debug.enabled").and_then(toml::Value::as_bool) {
        cfg.debug_enabled = v;
    }
    Ok(())
}

fn to_u64(key: &str, val: i64) -> Result<u64, MbxError> {
    u64::try_from(val).map_err(|_| MbxError::InvalidInput(format!("{key} must be non-negative")))
}

fn parse_u64_env(key: &str, raw: &str) -> Result<u64, MbxError> {
    raw.parse::<u64>()
        .map_err(|_| MbxError::InvalidInput(format!("invalid integer for {key}: '{raw}'")))
}

fn parse_bool_env(key: &str, raw: &str) -> Result<bool, MbxError> {
    match raw.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => Err(MbxError::InvalidInput(format!(
            "invalid boolean for {key}: '{raw}'"
        ))),
    }
}

fn parse_scrub_mode(raw: &str) -> Result<ScrubMode, MbxError> {
    match raw.to_ascii_lowercase().as_str() {
        "asec" => Ok(ScrubMode::Asec),
        "off" => Ok(ScrubMode::Off),
        other => Err(MbxError::InvalidInput(format!(
            "invalid mbx.scrub.mode '{other}' (expected 'asec' or 'off')"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use tempfile::TempDir;

    #[test]
    fn should_resolve_config_with_strict_cli_over_env_over_toml_over_default_precedence() {
        let dir = TempDir::new().unwrap();
        let home = dir.path().join("mbx-home");
        fs::create_dir_all(&home).unwrap();
        fs::write(
            home.join("config.toml"),
            r#"
mbx.http.port = 9001
mbx.presence.card_ttl_secs = 120
mbx.debug.enabled = true
mbx.scrub.mode = "off"
"#,
        )
        .unwrap();

        let mut env = HashMap::new();
        env.insert("HOME".to_owned(), "/Users/tester".to_owned());
        env.insert("MBX_HOME".to_owned(), home.to_string_lossy().into_owned());
        env.insert("MBX_HTTP_PORT".to_owned(), "9002".to_owned());
        env.insert("MBX_DEBUG_ENABLED".to_owned(), "false".to_owned());

        let resolved = load_config_with_env(
            ConfigOverrides {
                port: Some(9003),
                ..Default::default()
            },
            |k| env.get(k).cloned(),
        )
        .unwrap();

        // CLI > env > toml > default
        assert_eq!(resolved.http_port, 9003);
        assert!(!resolved.debug_enabled);
        assert_eq!(resolved.presence_card_ttl_secs, 120);
        assert_eq!(resolved.scrub_mode, ScrubMode::Off);
        assert_eq!(
            resolved.scrub_asec_home,
            PathBuf::from("/Users/tester/.agent-secrets")
        );
    }
}
