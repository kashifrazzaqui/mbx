use std::fs;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use mbx_http::{MbxAdminClient, expand_tilde};
use mbx_ports::{MbxAdminBackend, MessageScrubber};
use mbx_scrub_asec::{AsecScrubber, AsecScrubberConfig};
use mbx_types::{MbxConfig, ScrubMode, ScrubberStatus};
use serde::{Deserialize, Serialize};

use crate::daemon::{admin_socket_path, agent_socket_path, probe_daemon, resolve_home};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoctorCheck {
    pub name: String,
    pub ok: bool,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HarnessDetection {
    pub name: String,
    pub found: bool,
    pub path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoctorReport {
    pub ok: bool,
    pub home: String,
    pub checks: Vec<DoctorCheck>,
    pub harnesses: Vec<HarnessDetection>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub setup_snippets: Option<String>,
}

pub async fn run_doctor(config: &MbxConfig, setup_harnesses: bool) -> DoctorReport {
    let home = resolve_home(config);
    let mut checks = Vec::new();

    // 1. Directory permissions (0700).
    check_mode(&mut checks, "home_dir_perms", &home, 0o700, true);
    check_mode(
        &mut checks,
        "run_dir_perms",
        &home.join("run"),
        0o700,
        false,
    );

    // 2. Private file & socket permissions (0600).
    for (label, rel) in [
        ("node_key_perms", "node.key"),
        ("bearer_token_perms", "mbx.token"),
        ("sqlite_db_perms", "mbx.db"),
        ("audit_log_perms", "audit.jsonl"),
        ("agent_sock_perms", "run/mbx.sock"),
        ("admin_sock_perms", "run/admin.sock"),
    ] {
        check_mode(&mut checks, label, &home.join(rel), 0o600, false);
    }

    // 3. Daemon health + Admin status (SQLite WAL + active agents).
    let health = probe_daemon(config).await;
    match health {
        Some(h) => {
            checks.push(DoctorCheck {
                name: "daemon_health".into(),
                ok: true,
                detail: format!(
                    "healthy node={} version={} active_agents={} paused={}",
                    h.node_id, h.version, h.active_agents, h.paused
                ),
            });
            let admin =
                MbxAdminClient::connect_uds(admin_socket_path(&home), Duration::from_secs(2));
            match admin.admin_status().await {
                Ok(st) => {
                    checks.push(DoctorCheck {
                        name: "sqlite_wal".into(),
                        ok: st.wal_mode,
                        detail: format!(
                            "wal_mode={} active_agents={} offline_agents={} messages={} feeds={}",
                            st.wal_mode,
                            st.active_agents,
                            st.offline_agents,
                            st.messages,
                            st.feed_events
                        ),
                    });
                }
                Err(e) => {
                    checks.push(DoctorCheck {
                        name: "admin_socket".into(),
                        ok: false,
                        detail: format!("admin.sock unreachable: {e}"),
                    });
                }
            }
        }
        None => {
            checks.push(DoctorCheck {
                name: "daemon_health".into(),
                ok: false,
                detail: format!(
                    "daemon not running at {} (start via `mbx daemon start`)",
                    agent_socket_path(&home).display()
                ),
            });
        }
    }

    // 4. Audit hash-chain integrity.
    let audit_path = home.join("audit.jsonl");
    match mbx_audit::verify_file(&audit_path) {
        Ok(v) => checks.push(DoctorCheck {
            name: "audit_chain".into(),
            ok: v.valid,
            detail: v.detail,
        }),
        Err(e) => checks.push(DoctorCheck {
            name: "audit_chain".into(),
            ok: false,
            detail: format!("failed to verify {}: {e}", audit_path.display()),
        }),
    }

    // 5. Blind secret scrubber (`asec` /v1/scrub) reachability.
    match config.scrub_mode {
        ScrubMode::Off => checks.push(DoctorCheck {
            name: "asec_scrubber".into(),
            ok: true,
            detail: "disabled (mbx.scrub.mode = off)".into(),
        }),
        ScrubMode::Asec => {
            let env_get = |k: &str| std::env::var(k).ok();
            let asec_home = expand_tilde(&config.scrub_asec_home, &env_get);
            let scrubber = AsecScrubber::new(AsecScrubberConfig {
                asec_home,
                timeout_ms: config.scrub_timeout_ms,
            });
            let h = scrubber.health().await;
            checks.push(DoctorCheck {
                name: "asec_scrubber".into(),
                ok: h.status == ScrubberStatus::Healthy,
                detail: format!("{:?}: {}", h.status, h.detail),
            });
        }
    }

    // 6. Local coding harness detection.
    let harnesses = ["claude", "codex", "opencode", "agy"]
        .into_iter()
        .map(|name| {
            let path = find_in_path(name);
            HarnessDetection {
                name: name.to_owned(),
                found: path.is_some(),
                path: path.map(|p| p.display().to_string()),
            }
        })
        .collect();

    let overall_ok = checks.iter().all(|c| c.ok || c.name == "asec_scrubber");
    let setup_snippets = if setup_harnesses {
        Some(render_harness_setup_snippets(config, &home))
    } else {
        None
    };

    DoctorReport {
        ok: overall_ok,
        home: home.display().to_string(),
        checks,
        harnesses,
        setup_snippets,
    }
}

fn check_mode(
    checks: &mut Vec<DoctorCheck>,
    name: &str,
    path: &Path,
    expected_mode: u32,
    required: bool,
) {
    if !path.exists() {
        if required {
            checks.push(DoctorCheck {
                name: name.into(),
                ok: false,
                detail: format!("{} does not exist yet", path.display()),
            });
        }
        return;
    }
    #[cfg(unix)]
    {
        match fs::metadata(path) {
            Ok(meta) => {
                let mode = meta.permissions().mode() & 0o777;
                let ok = mode == expected_mode;
                checks.push(DoctorCheck {
                    name: name.into(),
                    ok,
                    detail: format!(
                        "{} mode={:04o} (expected {:04o})",
                        path.display(),
                        mode,
                        expected_mode
                    ),
                });
            }
            Err(e) => checks.push(DoctorCheck {
                name: name.into(),
                ok: false,
                detail: format!("stat {} failed: {e}", path.display()),
            }),
        }
    }
}

fn find_in_path(bin: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(bin);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

pub fn render_harness_setup_snippets(config: &MbxConfig, home: &Path) -> String {
    let port = config.http_port;
    let bind = &config.http_bind_addr;
    let token_path = home.join("mbx.token");
    format!(
        r#"=== 1. MCP Server Configuration (stdio — recommended for claude / codex / opencode / agy) ===
{{
  "mcpServers": {{
    "mbx": {{
      "command": "mbx",
      "args": ["mcp", "serve"]
    }}
  }}
}}

=== 2. MCP Streamable HTTP Endpoint (loopback only, Bearer token from {token}) ===
URL: http://{bind}:{port}/mcp
Header: Authorization: Bearer $(cat {token})

=== 3. Claude Code Turn-Boundary Hooks (~/.claude/settings.json) ===
{{
  "hooks": {{
    "PreToolUse": [
      {{
        "hooks": [
          {{ "type": "command", "command": "mbx check --hook --mode pre-tool" }}
        ]
      }}
    ],
    "Stop": [
      {{
        "hooks": [
          {{ "type": "command", "command": "mbx check --hook --mode stop" }}
        ]
      }}
    ]
  }}
}}

=== 4. Optional Shell Aliases for Instant Idle Peer Wakeup (~/.zshrc) ===
# Avoid aliasing bare `claude`/`codex`/`opencode`/`agy` directly so subcommands
# like `claude mcp list` or `codex mcp list` continue working normally.
alias mclaude="mbx run claude --"
alias mcodex="mbx run codex --"
alias mopencode="mbx run opencode --"
alias magy="mbx run agy --"
"#,
        token = token_path.display()
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use mbx_types::ScrubMode;
    use tempfile::TempDir;

    use crate::daemon::start_daemon_hub;

    #[tokio::test]
    async fn should_audit_healthy_hub_detect_tampered_audit_and_render_setup_snippets() {
        let dir = TempDir::new().unwrap();
        let mut cfg = MbxConfig::with_home(dir.path().to_path_buf());
        cfg.http_port = 0;
        cfg.scrub_mode = ScrubMode::Off;

        let hub = start_daemon_hub(cfg.clone(), false).await.unwrap();
        let report = run_doctor(&cfg, true).await;
        assert!(report.ok, "unexpected failing checks: {:?}", report.checks);
        let snippets = report.setup_snippets.as_deref().unwrap();
        assert!(snippets.contains("\"args\": [\"mcp\", \"serve\"]"));
        assert!(snippets.contains("PreToolUse"));
        assert!(snippets.contains("mbx run codex"));

        // Tamper with audit.jsonl -> doctor must report audit_chain failure.
        let audit_path = dir.path().join("audit.jsonl");
        fs::write(&audit_path, "{corrupt json\n").unwrap();
        let bad_report = run_doctor(&cfg, false).await;
        assert!(!bad_report.ok);
        let audit_check = bad_report
            .checks
            .iter()
            .find(|c| c.name == "audit_chain")
            .unwrap();
        assert!(!audit_check.ok);

        hub.shutdown_gracefully(Duration::from_secs(2)).await;
    }
}
