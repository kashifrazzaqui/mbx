# Batch 1 Retrospective (Tier 0 — Foundation Crates)

## Packages Built
- `mbx-clock` (`Clock`, `SystemClock`, `FakeClock`)
- `mbx-crypto` (`NodeKeypair`, `verify_signature`, `node_id_from_public_key_b64`, `sha256_hex`, `generate_token`, `load_or_create_token`, `hash_token`, `constant_time_token_eq`, `constant_time_str_eq`)
- `mbx-types` (`MbxError`, `MbxConfig`, `AgentCard`, `SwarmKey`, `CompiledSubscriptionFilter`, `DirectMessage`, `FeedEvent`, `LiveEvent`, all RPC/Admin/Debug DTOs)
- `mbx-audit` (`AuditLog` file + ring-buffer modes, `verify_file`, `AuditFilter`)
- `mbx-blobs` (`BlobStore`, `FsBlobStore`, `MemoryBlobStore`, digest validation, read integrity check, `gc_unreferenced`, `stats`)

## What Worked
- Running `cargo check --workspace` in pre-flight surfaced the `sqlx 0.9` MSRV (`1.94.0`) requirement immediately before writing any code.
- Pure Tier 0 crates compiled in ~1s incrementally and tested cleanly without any mocks or sleeps (`26` unit tests across 5 crates, all passing).
- Compile-time JSON Schema (`schemars`) + `serde` tests caught an internal tag field collision on `LiveEvent::FeedPublished` right away.

## What Was Harder Than Expected
- `sqlx 0.9.0`/`0.9.1` declared `rust-version = "1.94.0"` while the default `stable` toolchain on the host was `1.93.1`. Pinning `rust-toolchain.toml` to `1.95` (matching `kcode/rust-toolchain.toml`, already installed locally) resolved it cleanly while preserving exact `kcode` `sqlx 0.9` compatibility.
- Shared machine `CARGO_TARGET_DIR` occasionally contended briefly with `kcode`'s build lock; passing `--target-dir` if contention recurs avoids waits.

## Learnings Affecting Later Batches
- `LiveEvent::FeedPublished` uses field name `feed_event: FeedEvent` (not `event`) because `#[serde(tag = "event")]` reserves the JSON key `"event"`. Batch 4 (`mbx-broker`), Batch 5 (`mbx-http`), and Batch 6 (`services/mbx` `mbx watch`) must match `feed_event`.
- `rand` 0.10 exposes `rand::rng().fill_bytes(...)` via `rand::Rng` (no `OsRng` type import needed).
- `ed25519-dalek` 3.0 re-exports `LineEnding` under `ed25519_dalek::pkcs8::spki::der::pem::LineEnding`.

## Spec / Architecture / Plan Changes
- Updated [libs/mbx-types/spec.md](file:///Users/kashifrazzaqui/code/mbx/libs/mbx-types/spec.md) `LiveEvent::FeedPublished` field name to `feed_event`.
- Added [rust-toolchain.toml](file:///Users/kashifrazzaqui/code/mbx/rust-toolchain.toml) (`channel = "1.95"`), updated `rust-version = "1.94"` in [Cargo.toml](file:///Users/kashifrazzaqui/code/mbx/Cargo.toml), and logged the decision in [DECISIONS.md](file:///Users/kashifrazzaqui/code/mbx/DECISIONS.md).
- No changes needed to `implementation-order.yaml` or `docs/tasks.json` structure.
