# Batch 2 Retrospective (Tier 1 — Ports & Local Project Detection)

## Packages Built
- `mbx-ports` (`PayloadSigner`, `MbxStore`, `MessageScrubber` + `NoopScrubber`, `WakeTransport`, `PeerSyncPort` + `NoopPeerSync`, `MbxBackend`, and compile-time segregated `MbxAdminBackend`)
- `mbx-project-detect` (`detect_project`, `normalize_git_remote`, `suggest_agent_id`, `RepoMbxConfig`, `ProcessProbe`, `UnixProcessProbe`, `FakeProcessProbe`)

## What Worked
- Separating `MbxAdminBackend` from `MbxBackend` and passing `&dyn PayloadSigner` into `MbxStore::append_feed_event_tx` kept `mbx-ports` completely free of `mbx-crypto`, `sqlx`, `axum`, and `rmcp`, and all 7 port traits verified `dyn`-compatible on the first build.
- Pure-Rust `.git` parsing in `mbx-project-detect` handles subdirectories, linked worktrees (`gitdir:` + `commondir`), detached HEAD (`HEAD@<sha>`), ancestor `.mbx.toml`, and multibyte UTF-8 directory names cleanly in ~1ms with zero subprocess spawning.

## What Was Harder Than Expected
- `libs/mbx-ports/Cargo.toml` needed `chrono.workspace = true` added explicitly for `DateTime<Utc>` in `MbxStore` signatures.
- Host `~/.cargo/config.toml` shares `[build] build-dir` with `kcode`; running one `cargo` invocation at a time with bounded `NotificationTimeoutSeconds` prevents contention stalls.

## Learnings Affecting Later Batches
- `MbxStore` is cleanly object-safe (`Arc<dyn MbxStore>`), including `&dyn PayloadSigner` inside `append_feed_event_tx`.
- `mbx-project-detect::detect_project` returns `DetectError::InvalidMbxToml` on malformed `.mbx.toml`; `mbx-broker::register_and_discover` should map `DetectError` to `MbxError::InvalidInput`.

## Spec / Architecture / Plan Changes
- Added `chrono.workspace = true` to [libs/mbx-ports/Cargo.toml](file:///Users/kashifrazzaqui/code/mbx/libs/mbx-ports/Cargo.toml).
- No changes needed to `implementation-order.yaml` or `docs/tasks.json`.
