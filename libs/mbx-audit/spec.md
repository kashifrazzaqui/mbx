# `mbx-audit` Specification

## Purpose

Provides an append-only, SHA-256 hash-chained JSONL audit log (plus an in-memory bounded ring-buffer mode for tests/embedded use), filtered inspection, and cryptographic chain verification.

- **Kind:** New leaf library (Tier 0)
- **Internal dependencies:** None
- **Owned config keys:** None (file path comes from `mbx.home`)

---

## Data Structures

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AuditAction {
    Register, Advertise, Unregister, Evict, Subscribe, Unsubscribe,
    Publish, Send, Ack, BlobPut, WakeAttempt, ScrubRedaction,
    AdminPause, AdminResume, AdminPurge, AdminDebugToggle, AuthDenied, LoopGuardBlocked,
}

#[derive(Debug, thiserror::Error)]
pub enum AuditError {
    Io(#[from] std::io::Error),
    Serialize(#[from] serde_json::Error),
    CorruptLog { line: usize, detail: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AuditOutcome { Allowed, Denied, Degraded, Failed }

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct NewAuditEvent {
    pub actor: String,
    pub action: AuditAction,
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
    pub target: Option<String>,
    pub outcome: AuditOutcome,
    pub detail: String,
    pub prev_hash: String,
    pub entry_hash: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct AuditFilter {
    pub limit: Option<usize>,
    pub actor: Option<String>,
    pub action: Option<AuditAction>,
    pub denied_only: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ChainVerification {
    pub valid: bool,
    pub checked_entries: usize,
    pub first_bad_line: Option<usize>,
    pub detail: String,
}
```

---

## Public API

### `audit-log` — Append, Query & Verify

```rust
pub struct AuditLog { /* File-backed or Ring-buffer backed, Mutex-protected */ }

impl AuditLog {
    /// Opens or creates an append-only JSONL audit log at `path` (`0600`),
    /// seeding `seq` and `last_hash` from the final valid entry on disk.
    pub fn open_file(path: impl Into<PathBuf>) -> Result<Self, AuditError>;

    /// Creates a bounded in-memory ring-buffer audit log (zero disk writes).
    pub fn in_memory(capacity: usize) -> Self;

    /// Appends one hash-chained event with `timestamp` and returns the committed entry.
    pub fn append(&self, event: NewAuditEvent, timestamp: DateTime<Utc>) -> Result<AuditEntry, AuditError>;

    /// Reads recent matching entries (newest-first, bounded by `filter.limit`, default 50).
    pub fn recent(&self, filter: &AuditFilter) -> Result<Vec<AuditEntry>, AuditError>;

    /// Verifies the full hash chain from genesis (or ring eviction anchor).
    pub fn verify(&self) -> Result<ChainVerification, AuditError>;
}

/// Standalone verifier for any JSONL audit log file on disk.
pub fn verify_file(path: &Path) -> Result<ChainVerification, AuditError>;
```

---

## Contracts & Invariants

1. **Hash chain:** Genesis `prev_hash` is `"0".repeat(64)`. Each `entry_hash = sha256(canonical_json(seq, timestamp, actor, action, target, outcome, detail, prev_hash))`.
2. **Tamper detection:** Modifying, deleting, or reordering any line causes `verify()` / `verify_file()` to return `valid: false` with exact 1-based `first_bad_line`.
3. **No raw secrets:** Callers MUST never pass raw tokens or secret values in `detail`.
4. **Permissions:** Newly created audit files use Unix mode `0600`.
5. **Ring-buffer eviction anchor:** In-memory mode retains the `prev_hash` of the oldest un-evicted entry so `verify()` stays accurate after eviction.
