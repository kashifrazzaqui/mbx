use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::Write;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Mutex;

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;
use thiserror::Error;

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

#[derive(Debug, Error)]
pub enum BlobError {
    #[error("blob size {actual_bytes} exceeds limit of {max_bytes} bytes")]
    TooLarge {
        max_bytes: usize,
        actual_bytes: usize,
    },
    #[error("blob not found: {0}")]
    NotFound(String),
    #[error("invalid sha256 digest: {0}")]
    InvalidDigest(String),
    #[error("blob digest mismatch: expected {expected}, actual {actual}")]
    DigestMismatch { expected: String, actual: String },
    #[error("blob io error: {0}")]
    Io(#[from] std::io::Error),
}

/// Validates that `sha256` is strictly 64 lowercase ASCII hex characters (blocks path traversal).
pub fn validate_digest(sha256: &str) -> Result<(), BlobError> {
    if sha256.len() != 64
        || !sha256
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(BlobError::InvalidDigest(sha256.to_owned()));
    }
    Ok(())
}

/// Computes lowercase 64-char SHA-256 hex digest for blob bytes.
pub fn compute_digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Content-addressed immutable SHA-256 blob store contract.
pub trait BlobStore: Send + Sync + 'static {
    /// Stores bytes immutably under their lowercase 64-char SHA-256 digest.
    fn put(&self, bytes: &[u8], now: DateTime<Utc>) -> Result<BlobMeta, BlobError>;

    /// Fetches bytes by digest, verifying SHA-256 integrity before returning.
    fn get(&self, sha256: &str) -> Result<Vec<u8>, BlobError>;

    /// Checks whether a valid digest exists in the store.
    fn exists(&self, sha256: &str) -> Result<bool, BlobError>;

    /// Removes a blob by digest; returns `true` if deleted, `false` if absent.
    fn delete(&self, sha256: &str) -> Result<bool, BlobError>;

    /// Deletes blobs NOT in `referenced` whose creation/mtime is older than `cutoff`.
    fn gc_unreferenced(
        &self,
        referenced: &HashSet<String>,
        cutoff: DateTime<Utc>,
    ) -> Result<usize, BlobError>;

    /// Reports total stored blob count and total byte usage.
    fn stats(&self) -> Result<BlobStats, BlobError>;
}

/// Filesystem content-addressed blob store (`0700` dir, `0600` atomic temp-file + rename).
pub struct FsBlobStore {
    root_dir: PathBuf,
    max_bytes: usize,
}

impl FsBlobStore {
    pub fn open(root_dir: impl Into<PathBuf>, max_bytes: usize) -> Result<Self, BlobError> {
        let root_dir = root_dir.into();
        if !root_dir.exists() {
            fs::create_dir_all(&root_dir)?;
            #[cfg(unix)]
            {
                fs::set_permissions(&root_dir, fs::Permissions::from_mode(0o700))?;
            }
        }
        Ok(Self {
            root_dir,
            max_bytes,
        })
    }

    fn blob_path(&self, sha256: &str) -> Result<PathBuf, BlobError> {
        validate_digest(sha256)?;
        Ok(self.root_dir.join(sha256))
    }
}

impl BlobStore for FsBlobStore {
    fn put(&self, bytes: &[u8], now: DateTime<Utc>) -> Result<BlobMeta, BlobError> {
        if bytes.len() > self.max_bytes {
            return Err(BlobError::TooLarge {
                max_bytes: self.max_bytes,
                actual_bytes: bytes.len(),
            });
        }
        let sha256 = compute_digest(bytes);
        let dest = self.root_dir.join(&sha256);
        if dest.exists() {
            let meta = fs::metadata(&dest)?;
            let created_at = meta
                .modified()
                .ok()
                .map(DateTime::<Utc>::from)
                .unwrap_or(now);
            return Ok(BlobMeta {
                sha256,
                size_bytes: meta.len(),
                created_at,
            });
        }

        let mut tmp = NamedTempFile::new_in(&self.root_dir)?;
        #[cfg(unix)]
        {
            fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o600))?;
        }
        tmp.write_all(bytes)?;
        tmp.as_file().sync_all()?;

        match tmp.persist_noclobber(&dest) {
            Ok(_) => {}
            Err(err) if err.error.kind() == std::io::ErrorKind::AlreadyExists => {
                // Concurrent identical write succeeded first; content is immutable.
            }
            Err(err) => return Err(err.error.into()),
        }

        Ok(BlobMeta {
            sha256,
            size_bytes: bytes.len() as u64,
            created_at: now,
        })
    }

    fn get(&self, sha256: &str) -> Result<Vec<u8>, BlobError> {
        let path = self.blob_path(sha256)?;
        let bytes = match fs::read(&path) {
            Ok(b) => b,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Err(BlobError::NotFound(sha256.to_owned()));
            }
            Err(err) => return Err(err.into()),
        };
        let actual = compute_digest(&bytes);
        if actual != sha256 {
            return Err(BlobError::DigestMismatch {
                expected: sha256.to_owned(),
                actual,
            });
        }
        Ok(bytes)
    }

    fn exists(&self, sha256: &str) -> Result<bool, BlobError> {
        let path = self.blob_path(sha256)?;
        Ok(path.is_file())
    }

    fn delete(&self, sha256: &str) -> Result<bool, BlobError> {
        let path = self.blob_path(sha256)?;
        match fs::remove_file(&path) {
            Ok(()) => Ok(true),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(err) => Err(err.into()),
        }
    }

    fn gc_unreferenced(
        &self,
        referenced: &HashSet<String>,
        cutoff: DateTime<Utc>,
    ) -> Result<usize, BlobError> {
        let mut deleted = 0usize;
        for entry_res in fs::read_dir(&self.root_dir)? {
            let entry = entry_res?;
            let name = match entry.file_name().into_string() {
                Ok(n) => n,
                Err(_) => continue,
            };
            if validate_digest(&name).is_err() || referenced.contains(&name) {
                continue;
            }
            let meta = entry.metadata()?;
            if !meta.is_file() {
                continue;
            }
            let modified = meta
                .modified()
                .ok()
                .map(DateTime::<Utc>::from)
                .unwrap_or_else(Utc::now);
            if modified < cutoff && fs::remove_file(entry.path()).is_ok() {
                deleted += 1;
            }
        }
        Ok(deleted)
    }

    fn stats(&self) -> Result<BlobStats, BlobError> {
        let mut stats = BlobStats::default();
        for entry_res in fs::read_dir(&self.root_dir)? {
            let entry = entry_res?;
            let name = match entry.file_name().into_string() {
                Ok(n) => n,
                Err(_) => continue,
            };
            if validate_digest(&name).is_err() {
                continue;
            }
            let meta = entry.metadata()?;
            if meta.is_file() {
                stats.blob_count += 1;
                stats.total_bytes = stats.total_bytes.saturating_add(meta.len());
            }
        }
        Ok(stats)
    }
}

type MemoryBlobEntry = (Vec<u8>, DateTime<Utc>);

/// Deterministic in-memory blob store for unit/integration tests and ephemeral sandboxes.
pub struct MemoryBlobStore {
    max_bytes: usize,
    inner: Mutex<HashMap<String, MemoryBlobEntry>>,
}

impl MemoryBlobStore {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            inner: Mutex::new(HashMap::new()),
        }
    }
}

impl BlobStore for MemoryBlobStore {
    fn put(&self, bytes: &[u8], now: DateTime<Utc>) -> Result<BlobMeta, BlobError> {
        if bytes.len() > self.max_bytes {
            return Err(BlobError::TooLarge {
                max_bytes: self.max_bytes,
                actual_bytes: bytes.len(),
            });
        }
        let sha256 = compute_digest(bytes);
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let entry = guard
            .entry(sha256.clone())
            .or_insert_with(|| (bytes.to_vec(), now));
        Ok(BlobMeta {
            sha256,
            size_bytes: entry.0.len() as u64,
            created_at: entry.1,
        })
    }

    fn get(&self, sha256: &str) -> Result<Vec<u8>, BlobError> {
        validate_digest(sha256)?;
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let (bytes, _) = guard
            .get(sha256)
            .ok_or_else(|| BlobError::NotFound(sha256.to_owned()))?;
        let actual = compute_digest(bytes);
        if actual != sha256 {
            return Err(BlobError::DigestMismatch {
                expected: sha256.to_owned(),
                actual,
            });
        }
        Ok(bytes.clone())
    }

    fn exists(&self, sha256: &str) -> Result<bool, BlobError> {
        validate_digest(sha256)?;
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Ok(guard.contains_key(sha256))
    }

    fn delete(&self, sha256: &str) -> Result<bool, BlobError> {
        validate_digest(sha256)?;
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Ok(guard.remove(sha256).is_some())
    }

    fn gc_unreferenced(
        &self,
        referenced: &HashSet<String>,
        cutoff: DateTime<Utc>,
    ) -> Result<usize, BlobError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let before = guard.len();
        guard
            .retain(|digest, (_, created_at)| referenced.contains(digest) || *created_at >= cutoff);
        Ok(before - guard.len())
    }

    fn stats(&self) -> Result<BlobStats, BlobError> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut stats = BlobStats::default();
        for (bytes, _) in guard.values() {
            stats.blob_count += 1;
            stats.total_bytes = stats.total_bytes.saturating_add(bytes.len() as u64);
        }
        Ok(stats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use tempfile::TempDir;

    fn ts(secs: i64) -> DateTime<Utc> {
        Utc.timestamp_opt(1_700_000_000 + secs, 0).unwrap()
    }

    #[test]
    fn should_accept_valid_sha256_and_reject_traversal_or_uppercase() {
        let valid = compute_digest(b"mbx blob payload");
        assert!(validate_digest(&valid).is_ok());
        assert!(matches!(
            validate_digest(&valid.to_uppercase()),
            Err(BlobError::InvalidDigest(_))
        ));
        assert!(matches!(
            validate_digest("../etc/passwd"),
            Err(BlobError::InvalidDigest(_))
        ));
    }

    #[test]
    fn should_store_deduplicate_verify_and_enforce_size_cap_in_fs_blob_store() {
        let dir = TempDir::new().unwrap();
        let store = FsBlobStore::open(dir.path().join("blobs"), 32).unwrap();

        let meta1 = store.put(b"hello diff", ts(1)).unwrap();
        let meta2 = store.put(b"hello diff", ts(2)).unwrap();
        assert_eq!(meta1.sha256, meta2.sha256);
        assert_eq!(store.get(&meta1.sha256).unwrap(), b"hello diff");
        assert!(store.exists(&meta1.sha256).unwrap());

        let stats = store.stats().unwrap();
        assert_eq!(stats.blob_count, 1);
        assert_eq!(stats.total_bytes, 10);

        #[cfg(unix)]
        {
            let mode = fs::metadata(dir.path().join("blobs").join(&meta1.sha256))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }

        // Oversized payload fails before touching disk.
        assert!(matches!(
            store.put(&[0u8; 33], ts(3)),
            Err(BlobError::TooLarge {
                max_bytes: 32,
                actual_bytes: 33
            })
        ));

        // Corrupting the file on disk surfaces DigestMismatch on get().
        fs::write(dir.path().join("blobs").join(&meta1.sha256), b"corrupted!").unwrap();
        assert!(matches!(
            store.get(&meta1.sha256),
            Err(BlobError::DigestMismatch { .. })
        ));
    }

    #[test]
    fn should_gc_only_unreferenced_expired_blobs_in_memory_and_fs_stores() {
        let mem = MemoryBlobStore::new(1024);
        let old_unref = mem.put(b"old-unref", ts(10)).unwrap();
        let old_ref = mem.put(b"old-ref", ts(10)).unwrap();
        let fresh_unref = mem.put(b"fresh-unref", ts(100)).unwrap();

        let mut referenced = HashSet::new();
        referenced.insert(old_ref.sha256.clone());

        let deleted = mem.gc_unreferenced(&referenced, ts(50)).unwrap();
        assert_eq!(deleted, 1);
        assert!(!mem.exists(&old_unref.sha256).unwrap());
        assert!(mem.exists(&old_ref.sha256).unwrap());
        assert!(mem.exists(&fresh_unref.sha256).unwrap());
        assert_eq!(mem.stats().unwrap().blob_count, 2);

        // Also test FsBlobStore GC against a future cutoff.
        let dir = TempDir::new().unwrap();
        let fs_store = FsBlobStore::open(dir.path().join("blobs"), 1024).unwrap();
        let b1 = fs_store.put(b"fs-old-1", Utc::now()).unwrap();
        let b2 = fs_store.put(b"fs-keep-2", Utc::now()).unwrap();
        let mut fs_ref = HashSet::new();
        fs_ref.insert(b2.sha256.clone());
        let future_cutoff = Utc::now() + chrono::Duration::hours(1);
        let fs_deleted = fs_store.gc_unreferenced(&fs_ref, future_cutoff).unwrap();
        assert_eq!(fs_deleted, 1);
        assert!(!fs_store.exists(&b1.sha256).unwrap());
        assert!(fs_store.exists(&b2.sha256).unwrap());
    }
}
