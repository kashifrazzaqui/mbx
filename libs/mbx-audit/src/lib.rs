use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

pub const GENESIS_PREV_HASH: &str =
    "0000000000000000000000000000000000000000000000000000000000000000";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AuditAction {
    Register,
    Advertise,
    Unregister,
    Evict,
    Subscribe,
    Unsubscribe,
    Publish,
    Send,
    Ack,
    BlobPut,
    WakeAttempt,
    ScrubRedaction,
    AdminPause,
    AdminResume,
    AdminPurge,
    AdminDebugToggle,
    AuthDenied,
    LoopGuardBlocked,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AuditOutcome {
    Allowed,
    Denied,
    Degraded,
    Failed,
}

#[derive(Debug, Error)]
pub enum AuditError {
    #[error("audit io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("audit serialization error: {0}")]
    Serialize(#[from] serde_json::Error),
    #[error("corrupt audit log at line {line}: {detail}")]
    CorruptLog { line: usize, detail: String },
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct NewAuditEvent {
    pub actor: String,
    pub action: AuditAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    pub outcome: AuditOutcome,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AuditEntry {
    pub seq: u64,
    pub timestamp: DateTime<Utc>,
    pub actor: String,
    pub action: AuditAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    pub outcome: AuditOutcome,
    pub detail: String,
    pub prev_hash: String,
    pub entry_hash: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct AuditFilter {
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub actor: Option<String>,
    #[serde(default)]
    pub action: Option<AuditAction>,
    #[serde(default)]
    pub denied_only: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ChainVerification {
    pub valid: bool,
    pub checked_entries: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_bad_line: Option<usize>,
    pub detail: String,
}

#[derive(Serialize)]
struct CanonicalAuditHashInput<'a> {
    seq: u64,
    timestamp_ms: i64,
    actor: &'a str,
    action: AuditAction,
    target: &'a Option<String>,
    outcome: AuditOutcome,
    detail: &'a str,
    prev_hash: &'a str,
}

fn compute_entry_hash(entry: &AuditEntry) -> String {
    let payload = CanonicalAuditHashInput {
        seq: entry.seq,
        timestamp_ms: entry.timestamp.timestamp_millis(),
        actor: &entry.actor,
        action: entry.action,
        target: &entry.target,
        outcome: entry.outcome,
        detail: &entry.detail,
        prev_hash: &entry.prev_hash,
    };
    let bytes = serde_json::to_vec(&payload).expect("canonical AuditEntry serialization");
    hex::encode(Sha256::digest(&bytes))
}

enum Backend {
    File {
        path: PathBuf,
    },
    Memory {
        capacity: usize,
        entries: VecDeque<AuditEntry>,
        anchor_prev_hash: String,
        anchor_seq_start: u64,
    },
}

struct AuditState {
    next_seq: u64,
    last_hash: String,
    backend: Backend,
}

/// Append-only SHA-256 hash-chained JSONL audit log (file-backed or bounded in-memory ring).
pub struct AuditLog {
    state: Mutex<AuditState>,
}

impl AuditLog {
    /// Opens or creates an append-only JSONL audit log at `path` (`0600`),
    /// seeding `seq` and `last_hash` from the final entry on disk.
    pub fn open_file(path: impl Into<PathBuf>) -> Result<Self, AuditError> {
        let path = path.into();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
            && !parent.exists()
        {
            fs::create_dir_all(parent)?;
            #[cfg(unix)]
            {
                fs::set_permissions(parent, fs::Permissions::from_mode(0o700))?;
            }
        }

        let (next_seq, last_hash) = if path.exists() {
            read_tail_state(&path)?
        } else {
            let mut opts = OpenOptions::new();
            opts.create(true).append(true);
            #[cfg(unix)]
            opts.mode(0o600);
            let _ = opts.open(&path)?;
            #[cfg(unix)]
            {
                let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o600));
            }
            (1, GENESIS_PREV_HASH.to_owned())
        };

        Ok(Self {
            state: Mutex::new(AuditState {
                next_seq,
                last_hash,
                backend: Backend::File { path },
            }),
        })
    }

    /// Creates a bounded in-memory ring-buffer audit log (zero disk writes).
    pub fn in_memory(capacity: usize) -> Self {
        let cap = capacity.max(1);
        Self {
            state: Mutex::new(AuditState {
                next_seq: 1,
                last_hash: GENESIS_PREV_HASH.to_owned(),
                backend: Backend::Memory {
                    capacity: cap,
                    entries: VecDeque::with_capacity(cap),
                    anchor_prev_hash: GENESIS_PREV_HASH.to_owned(),
                    anchor_seq_start: 1,
                },
            }),
        }
    }

    /// Appends one hash-chained event with `timestamp` and returns the committed entry.
    pub fn append(
        &self,
        event: NewAuditEvent,
        timestamp: DateTime<Utc>,
    ) -> Result<AuditEntry, AuditError> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut entry = AuditEntry {
            seq: guard.next_seq,
            timestamp,
            actor: event.actor,
            action: event.action,
            target: event.target,
            outcome: event.outcome,
            detail: event.detail,
            prev_hash: guard.last_hash.clone(),
            entry_hash: String::new(),
        };
        entry.entry_hash = compute_entry_hash(&entry);

        match &mut guard.backend {
            Backend::File { path } => {
                let mut opts = OpenOptions::new();
                opts.create(true).append(true);
                #[cfg(unix)]
                opts.mode(0o600);
                let mut file = opts.open(path)?;
                let line = serde_json::to_string(&entry)?;
                writeln!(file, "{line}")?;
                file.flush()?;
            }
            Backend::Memory {
                capacity,
                entries,
                anchor_prev_hash,
                anchor_seq_start,
            } => {
                if entries.len() == *capacity
                    && let Some(evicted) = entries.pop_front()
                {
                    *anchor_prev_hash = evicted.entry_hash;
                    *anchor_seq_start = evicted.seq + 1;
                }
                entries.push_back(entry.clone());
            }
        }

        guard.next_seq += 1;
        guard.last_hash = entry.entry_hash.clone();
        Ok(entry)
    }

    /// Reads recent matching entries (newest-first, bounded by `filter.limit`, default 50).
    pub fn recent(&self, filter: &AuditFilter) -> Result<Vec<AuditEntry>, AuditError> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let limit = filter.limit.unwrap_or(50);

        let all: Vec<AuditEntry> = match &guard.backend {
            Backend::File { path } => read_all_entries(path)?,
            Backend::Memory { entries, .. } => entries.iter().cloned().collect(),
        };

        let mut matched: Vec<AuditEntry> = all
            .into_iter()
            .rev()
            .filter(|e| matches_filter(e, filter))
            .take(limit)
            .collect();
        matched.shrink_to_fit();
        Ok(matched)
    }

    /// Verifies the full hash chain from genesis (or ring eviction anchor).
    pub fn verify(&self) -> Result<ChainVerification, AuditError> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        match &guard.backend {
            Backend::File { path } => verify_file(path),
            Backend::Memory {
                entries,
                anchor_prev_hash,
                anchor_seq_start,
                ..
            } => Ok(verify_entries_iter(
                entries
                    .iter()
                    .enumerate()
                    .map(|(i, e)| (i + 1, Ok(e.clone()))),
                anchor_prev_hash,
                *anchor_seq_start,
            )),
        }
    }
}

/// Standalone verifier for any JSONL audit log file on disk.
pub fn verify_file(path: &Path) -> Result<ChainVerification, AuditError> {
    if !path.exists() {
        return Ok(ChainVerification {
            valid: true,
            checked_entries: 0,
            first_bad_line: None,
            detail: "audit log file does not exist yet".into(),
        });
    }
    let file = File::open(path)?;
    let reader = BufReader::new(file);
    let mut parsed = Vec::new();
    for (idx, line_res) in reader.lines().enumerate() {
        let line_no = idx + 1;
        let line = line_res?;
        if line.trim().is_empty() {
            continue;
        }
        let item = serde_json::from_str::<AuditEntry>(&line).map_err(|e| e.to_string());
        parsed.push((line_no, item));
    }
    Ok(verify_entries_iter(
        parsed.into_iter(),
        GENESIS_PREV_HASH,
        1,
    ))
}

fn verify_entries_iter(
    iter: impl Iterator<Item = (usize, Result<AuditEntry, String>)>,
    initial_prev_hash: &str,
    initial_seq: u64,
) -> ChainVerification {
    let mut expected_prev = initial_prev_hash.to_owned();
    let mut checked = 0usize;

    for (expected_seq, (line_no, item)) in (initial_seq..).zip(iter) {
        let entry = match item {
            Ok(e) => e,
            Err(err) => {
                return ChainVerification {
                    valid: false,
                    checked_entries: checked,
                    first_bad_line: Some(line_no),
                    detail: format!("invalid JSON at line {line_no}: {err}"),
                };
            }
        };
        if entry.seq != expected_seq {
            return ChainVerification {
                valid: false,
                checked_entries: checked,
                first_bad_line: Some(line_no),
                detail: format!(
                    "sequence mismatch at line {line_no}: expected {expected_seq}, got {}",
                    entry.seq
                ),
            };
        }
        if entry.prev_hash != expected_prev {
            return ChainVerification {
                valid: false,
                checked_entries: checked,
                first_bad_line: Some(line_no),
                detail: format!("prev_hash mismatch at line {line_no}"),
            };
        }
        let recomputed = compute_entry_hash(&entry);
        if entry.entry_hash != recomputed {
            return ChainVerification {
                valid: false,
                checked_entries: checked,
                first_bad_line: Some(line_no),
                detail: format!("entry_hash mismatch at line {line_no}"),
            };
        }
        expected_prev = entry.entry_hash;
        checked += 1;
    }

    ChainVerification {
        valid: true,
        checked_entries: checked,
        first_bad_line: None,
        detail: format!("verified {checked} entries cleanly"),
    }
}

fn read_tail_state(path: &Path) -> Result<(u64, String), AuditError> {
    let file = File::open(path)?;
    let reader = BufReader::new(file);
    let mut last: Option<(usize, String)> = None;
    for (idx, line_res) in reader.lines().enumerate() {
        let line = line_res?;
        if !line.trim().is_empty() {
            last = Some((idx + 1, line));
        }
    }
    match last {
        None => Ok((1, GENESIS_PREV_HASH.to_owned())),
        Some((line_no, raw)) => {
            let entry: AuditEntry =
                serde_json::from_str(&raw).map_err(|e| AuditError::CorruptLog {
                    line: line_no,
                    detail: e.to_string(),
                })?;
            Ok((entry.seq + 1, entry.entry_hash))
        }
    }
}

fn read_all_entries(path: &Path) -> Result<Vec<AuditEntry>, AuditError> {
    let file = File::open(path)?;
    let reader = BufReader::new(file);
    let mut out = Vec::new();
    for (idx, line_res) in reader.lines().enumerate() {
        let line = line_res?;
        if line.trim().is_empty() {
            continue;
        }
        let entry: AuditEntry =
            serde_json::from_str(&line).map_err(|e| AuditError::CorruptLog {
                line: idx + 1,
                detail: e.to_string(),
            })?;
        out.push(entry);
    }
    Ok(out)
}

fn matches_filter(entry: &AuditEntry, filter: &AuditFilter) -> bool {
    if let Some(ref actor) = filter.actor
        && &entry.actor != actor
    {
        return false;
    }
    if let Some(action) = filter.action
        && entry.action != action
    {
        return false;
    }
    if filter.denied_only && entry.outcome != AuditOutcome::Denied {
        return false;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use tempfile::TempDir;

    fn sample_ts(offset_secs: i64) -> DateTime<Utc> {
        Utc.timestamp_opt(1_700_000_000 + offset_secs, 0).unwrap()
    }

    #[test]
    fn should_append_verify_resume_and_filter_file_backed_audit_chain() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("audit.jsonl");

        let log = AuditLog::open_file(&path).unwrap();
        let e1 = log
            .append(
                NewAuditEvent {
                    actor: "agent-a".into(),
                    action: AuditAction::Register,
                    target: Some("agent-a".into()),
                    outcome: AuditOutcome::Allowed,
                    detail: "registered".into(),
                },
                sample_ts(1),
            )
            .unwrap();
        assert_eq!(e1.seq, 1);
        assert_eq!(e1.prev_hash, GENESIS_PREV_HASH);

        // Reopen from disk and append a second entry continuing the chain.
        let reopened = AuditLog::open_file(&path).unwrap();
        let e2 = reopened
            .append(
                NewAuditEvent {
                    actor: "agent-b".into(),
                    action: AuditAction::AuthDenied,
                    target: Some("agent-a".into()),
                    outcome: AuditOutcome::Denied,
                    detail: "bad token".into(),
                },
                sample_ts(2),
            )
            .unwrap();
        assert_eq!(e2.seq, 2);
        assert_eq!(e2.prev_hash, e1.entry_hash);

        let verified = reopened.verify().unwrap();
        assert!(verified.valid);
        assert_eq!(verified.checked_entries, 2);
        assert_eq!(verified.first_bad_line, None);

        let denied = reopened
            .recent(&AuditFilter {
                denied_only: true,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(denied.len(), 1);
        assert_eq!(denied[0].actor, "agent-b");

        #[cfg(unix)]
        {
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
    }

    #[test]
    fn should_detect_tampered_line_with_exact_1_based_line_number() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("audit.jsonl");
        let log = AuditLog::open_file(&path).unwrap();

        for i in 1..=3 {
            log.append(
                NewAuditEvent {
                    actor: format!("agent-{i}"),
                    action: AuditAction::Send,
                    target: None,
                    outcome: AuditOutcome::Allowed,
                    detail: format!("msg {i}"),
                },
                sample_ts(i),
            )
            .unwrap();
        }

        let original = fs::read_to_string(&path).unwrap();
        let tampered = original.replacen("msg 2", "msg 2 TAMPERED", 1);
        fs::write(&path, tampered).unwrap();

        let check = verify_file(&path).unwrap();
        assert!(!check.valid);
        assert_eq!(check.first_bad_line, Some(2));
    }

    #[test]
    fn should_verify_in_memory_ring_buffer_cleanly_after_eviction() {
        let log = AuditLog::in_memory(3);
        for i in 1..=5 {
            log.append(
                NewAuditEvent {
                    actor: "admin".into(),
                    action: AuditAction::AdminDebugToggle,
                    target: None,
                    outcome: AuditOutcome::Allowed,
                    detail: format!("toggle {i}"),
                },
                sample_ts(i),
            )
            .unwrap();
        }

        let recent = log.recent(&AuditFilter::default()).unwrap();
        assert_eq!(recent.len(), 3);
        assert_eq!(recent[0].seq, 5);
        assert_eq!(recent[2].seq, 3);

        let check = log.verify().unwrap();
        assert!(check.valid);
        assert_eq!(check.checked_entries, 3);
    }
}
