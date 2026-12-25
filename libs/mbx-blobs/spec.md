# `mbx-blobs` Specification

## Purpose

Provides an immutable, content-addressed SHA-256 blob store so large diffs, logs, and schema attachments stay out of inline messages and agent context windows until lazily fetched.

- **Kind:** New leaf library (Tier 0)
- **Internal dependencies:** None
- **Owned config keys:** Enforces `mbx.limits.blob_max_bytes` (default `4194304`) and `mbx.store.retention_days` (default `7`) passed via constructor.

---

## Data Structures

```rust
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct BlobMeta {
    pub sha256: String,
    pub size_bytes: u64,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct BlobStats {
    pub blob_count: usize,
    pub total_bytes: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum BlobError {
    TooLarge { max_bytes: usize, actual_bytes: usize },
    NotFound(String),
    InvalidDigest(String),
    DigestMismatch { expected: String, actual: String },
    Io(#[from] std::io::Error),
}
```

---

## Public API

### `blob-store-trait` — Content-Addressed Storage Contract

```rust
pub trait BlobStore: Send + Sync + 'static {
    /// Stores bytes immutably under their lowercase 64-char SHA-256 digest.
    /// Idempotent: storing identical bytes returns existing metadata without rewriting.
    fn put(&self, bytes: &[u8], now: DateTime<Utc>) -> Result<BlobMeta, BlobError>;

    /// Fetches bytes by digest, verifying SHA-256 integrity before returning.
    fn get(&self, sha256: &str) -> Result<Vec<u8>, BlobError>;

    /// Checks whether a valid digest exists in the store.
    fn exists(&self, sha256: &str) -> Result<bool, BlobError>;

    /// Removes a blob by digest; returns `true` if deleted, `false` if absent.
    fn delete(&self, sha256: &str) -> Result<bool, BlobError>;

    /// Deletes blobs NOT in `referenced` whose creation/mtime is older than `cutoff`.
    /// Returns number of deleted blobs.
    fn gc_unreferenced(
        &self,
        referenced: &HashSet<String>,
        cutoff: DateTime<Utc>,
    ) -> Result<usize, BlobError>;

    /// Reports total stored blob count and total byte usage for health/admin diagnostics.
    fn stats(&self) -> Result<BlobStats, BlobError>;
}
```

### `fs-and-memory-stores` — Implementations

```rust
pub struct FsBlobStore { /* root_dir: PathBuf, max_bytes: usize */ }
impl FsBlobStore {
    pub fn open(root_dir: impl Into<PathBuf>, max_bytes: usize) -> Result<Self, BlobError>;
}

pub struct MemoryBlobStore { /* Mutex<HashMap<String, (Vec<u8>, DateTime<Utc>)>>, max_bytes: usize */ }
impl MemoryBlobStore {
    pub fn new(max_bytes: usize) -> Self;
}
```

---

## Contracts & Invariants

1. **Strict digest validation:** Every `sha256` argument MUST be exactly 64 lowercase ASCII hex characters; path traversal strings (`../`, `/`, etc.) are rejected with `BlobError::InvalidDigest`.
2. **Atomic `0600` writes:** `FsBlobStore::put` writes to a `tempfile::NamedTempFile` inside `root_dir`, sets `0600` permissions, fsyncs, and persists atomically so concurrent readers never observe partial files.
3. **Read integrity:** `get()` always recomputes SHA-256 over the loaded bytes and fails with `BlobError::DigestMismatch` if disk corruption occurred.
4. **Size enforcement:** Payloads exceeding `max_bytes` fail immediately with `BlobError::TooLarge` before touching disk.
5. **Deduplication:** Storing identical content twice returns the same `sha256` with zero extra disk usage.
