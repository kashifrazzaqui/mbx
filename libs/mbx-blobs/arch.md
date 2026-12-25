# `mbx-blobs` Architecture

## Internal Structure

- `src/lib.rs` — `BlobMeta`, `BlobError`, `BlobStore` trait, `validate_digest`, `FsBlobStore`, and `MemoryBlobStore`.
- Files live flat under `<mbx.home>/blobs/<64-char-sha256>` (local workstation volumes hold thousands—not millions—of blobs, avoiding unnecessary two-level fan-out directories while keeping atomic same-directory temp rename simple).

## Tradeoffs

- `BlobStore` is synchronous (`Send + Sync`) because local blob files are capped at 4 MiB and read/written infrequently on demand; callers on Tokio executors can invoke it directly for small files or wrap large calls in `spawn_blocking`.
- Re-hashing on `get()` adds <2 ms for a 4 MiB blob while providing BitTorrent-grade end-to-end integrity verification (and direct readiness for Phase 2 Iroh blob sync).
