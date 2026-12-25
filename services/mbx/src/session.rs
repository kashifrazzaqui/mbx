use std::fs::{self, OpenOptions};
use std::io::Write;
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use mbx_crypto::sha256_hex;
use mbx_types::{AgentAuth, MbxError};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionHint {
    pub agent_id: String,
    pub agent_token: String,
    pub project_dir: String,
    pub pid: Option<u32>,
    pub updated_at: DateTime<Utc>,
}

fn sessions_dir(home: &Path) -> PathBuf {
    home.join("sessions")
}

fn ensure_sessions_dir(home: &Path) -> Result<PathBuf, MbxError> {
    let dir = sessions_dir(home);
    if !dir.exists() {
        fs::create_dir_all(&dir)
            .map_err(|e| MbxError::Internal(format!("failed to create {}: {e}", dir.display())))?;
    }
    #[cfg(unix)]
    {
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).map_err(|e| {
            MbxError::Internal(format!("failed to chmod {} 0700: {e}", dir.display()))
        })?;
    }
    Ok(dir)
}

fn agent_hint_path(home: &Path, agent_id: &str) -> PathBuf {
    let digest = sha256_hex(agent_id.as_bytes());
    sessions_dir(home).join(format!("agent-{}.json", &digest[..16]))
}

fn dir_hint_path(home: &Path, project_dir: &Path) -> PathBuf {
    let canonical = fs::canonicalize(project_dir).unwrap_or_else(|_| project_dir.to_path_buf());
    let digest = sha256_hex(canonical.to_string_lossy().as_bytes());
    sessions_dir(home).join(format!("dir-{}.json", &digest[..16]))
}

fn write_atomic_0600(path: &Path, bytes: &[u8]) -> Result<(), MbxError> {
    let parent = path
        .parent()
        .ok_or_else(|| MbxError::Internal("session path missing parent".into()))?;
    let tmp_name = format!(
        ".{}.tmp-{}",
        path.file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("session"),
        std::process::id()
    );
    let tmp_path = parent.join(tmp_name);

    let mut opts = OpenOptions::new();
    opts.create(true).write(true).truncate(true);
    #[cfg(unix)]
    opts.mode(0o600);
    let mut file = opts
        .open(&tmp_path)
        .map_err(|e| MbxError::Internal(format!("failed to write {}: {e}", tmp_path.display())))?;
    #[cfg(unix)]
    {
        let _ = fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600));
    }
    file.write_all(bytes)
        .and_then(|_| file.sync_all())
        .map_err(|e| {
            let _ = fs::remove_file(&tmp_path);
            MbxError::Internal(format!("failed to flush {}: {e}", tmp_path.display()))
        })?;
    drop(file);

    fs::rename(&tmp_path, path).map_err(|e| {
        let _ = fs::remove_file(&tmp_path);
        MbxError::Internal(format!("failed to rename session hint: {e}"))
    })?;
    Ok(())
}

/// Atomically persists `0600` session hints keyed by both `agent_id` and `project_dir`.
pub fn save_session_hint(home: &Path, hint: &SessionHint) -> Result<(), MbxError> {
    ensure_sessions_dir(home)?;
    let payload = serde_json::to_vec(hint)
        .map_err(|e| MbxError::Internal(format!("failed to encode session hint: {e}")))?;
    write_atomic_0600(&agent_hint_path(home, &hint.agent_id), &payload)?;
    write_atomic_0600(&dir_hint_path(home, Path::new(&hint.project_dir)), &payload)?;
    Ok(())
}

pub fn load_session_by_agent(home: &Path, agent_id: &str) -> Option<SessionHint> {
    let raw = fs::read(agent_hint_path(home, agent_id)).ok()?;
    serde_json::from_slice(&raw).ok()
}

pub fn load_session_by_dir(home: &Path, dir: &Path) -> Option<SessionHint> {
    let raw = fs::read(dir_hint_path(home, dir)).ok()?;
    serde_json::from_slice(&raw).ok()
}

/// Removes an agent's hint file and clears the directory pointer if it still references `agent_id`.
pub fn remove_session_hint(home: &Path, agent_id: &str, project_dir: Option<&Path>) {
    let existing = load_session_by_agent(home, agent_id);
    let _ = fs::remove_file(agent_hint_path(home, agent_id));

    let dir_path = project_dir
        .map(PathBuf::from)
        .or_else(|| existing.as_ref().map(|h| PathBuf::from(&h.project_dir)));
    if let Some(dir) = dir_path
        && let Some(dir_hint) = load_session_by_dir(home, &dir)
        && dir_hint.agent_id == agent_id
    {
        let _ = fs::remove_file(dir_hint_path(home, &dir));
    }
}

/// Resolves `AgentAuth` in strict priority order:
/// 1. Explicit `--agent` + `--token` (or `MBX_AGENT_ID` + `MBX_AGENT_TOKEN`)
/// 2. Explicit `--agent` (or `MBX_AGENT_ID`) looked up in `<home>/sessions/`
/// 3. Active session hint for `cwd`
pub fn resolve_agent_auth(
    home: &Path,
    explicit_agent: Option<&str>,
    explicit_token: Option<&str>,
    cwd: &Path,
) -> Option<AgentAuth> {
    if let (Some(id), Some(tok)) = (explicit_agent, explicit_token)
        && !id.trim().is_empty()
        && !tok.trim().is_empty()
    {
        return Some(AgentAuth {
            agent_id: id.trim().to_owned(),
            agent_token: tok.trim().to_owned(),
        });
    }

    if let Some(id) = explicit_agent.map(str::trim).filter(|s| !s.is_empty())
        && let Some(hint) = load_session_by_agent(home, id)
    {
        return Some(AgentAuth {
            agent_id: hint.agent_id,
            agent_token: hint.agent_token,
        });
    }

    load_session_by_dir(home, cwd).map(|hint| AgentAuth {
        agent_id: hint.agent_id,
        agent_token: hint.agent_token,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn should_save_resolve_and_remove_0600_session_hints_by_agent_and_dir() {
        let home = TempDir::new().unwrap();
        let proj = TempDir::new().unwrap();

        let hint = SessionHint {
            agent_id: "codex-demo".into(),
            agent_token: "mbx_ag_secret_abc".into(),
            project_dir: proj.path().to_string_lossy().into_owned(),
            pid: Some(1234),
            updated_at: Utc::now(),
        };
        save_session_hint(home.path(), &hint).unwrap();

        #[cfg(unix)]
        {
            let dir_mode = fs::metadata(sessions_dir(home.path()))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(dir_mode, 0o700);
            let file_mode = fs::metadata(agent_hint_path(home.path(), "codex-demo"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(file_mode, 0o600);
        }

        let by_dir = resolve_agent_auth(home.path(), None, None, proj.path()).unwrap();
        assert_eq!(by_dir.agent_id, "codex-demo");
        assert_eq!(by_dir.agent_token, "mbx_ag_secret_abc");

        let by_id =
            resolve_agent_auth(home.path(), Some("codex-demo"), None, Path::new("/tmp")).unwrap();
        assert_eq!(by_id.agent_token, "mbx_ag_secret_abc");

        let explicit = resolve_agent_auth(
            home.path(),
            Some("override-id"),
            Some("mbx_ag_override"),
            proj.path(),
        )
        .unwrap();
        assert_eq!(explicit.agent_id, "override-id");
        assert_eq!(explicit.agent_token, "mbx_ag_override");

        remove_session_hint(home.path(), "codex-demo", Some(proj.path()));
        assert!(resolve_agent_auth(home.path(), None, None, proj.path()).is_none());
    }
}
