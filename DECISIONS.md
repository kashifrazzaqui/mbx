# Decisions

## 2026-12-25 — Greenfield Inventory & Existing Planning Docs
**Decided by:** Agent  
**Chosen:** Treat `/Users/kashifrazzaqui/code/mbx` as a greenfield Rust Cargo workspace while keeping existing `product-vision.md` and `docs/spec.md` as authoritative inputs refined into the canonical `/m-bup` deliverables (`docs/workflows.md`, `docs/architecture.md`, `docs/implementation-order.yaml`, `DECISIONS.md`). Run all `/m-bup` phases 0–5 without skipping.  
**Alternatives:** Overwrite `product-vision.md`/`docs/spec.md` from scratch; skip Phase 1 decomposition by copying `docs/spec.md`'s initial 6-crate sketch verbatim.  
**Why:** Refining existing docs preserves settled product context while allowing full Phase 1/2 decomposition into pure foundational primitives (`mbx-clock`, `mbx-crypto`, `mbx-types`, `mbx-audit`, `mbx-blobs`, `mbx-ports`, `mbx-project-detect`, `mbx-wake`, `mbx-scrub-asec`) that cleanly support `kcode` embedding and deterministic testing.  
**Trade-offs:** Slightly more crates in the workspace than the initial 6-crate sketch, offset by strict compile-time isolation and zero-sleep testability.  
**Revisit if:** Any leaf crate stays trivial (<100 lines with no distinct abstraction boundary) after `/m-impl`.

---

## 2026-12-25 — Rust Workspace Monorepo & `kcode`-Embeddable Crate Split
**Decided by:** User  
**Chosen:** Build `mbx` as a Rust Cargo workspace (`edition = "2024"`, `rust-version = "1.91"`, `resolver = "3"`) under `/libs/<name>/` and `/services/mbx/` (shipping binaries `mbx` and `agent-mbx`). Keep all core crates (`mbx-clock`, `mbx-crypto`, `mbx-types`, `mbx-audit`, `mbx-blobs`, `mbx-ports`, `mbx-project-detect`, `mbx-store-sqlite`, `mbx-scrub-asec`, `mbx-wake`, `mbx-broker`, `mbx-http`) strictly free of `rmcp`, `clap`, `portable-pty`, and `launchd`/`systemd` so `kcode` can embed them cleanly by pinned git rev, mirroring `kcode/libs/secrets-broker`.  
**Alternatives:** Single monolithic crate; Go or TypeScript daemon; putting HTTP/UDS routing solely inside `services/mbx`.  
**Why:** Matches `~/code/asec` and `~/code/kcode-sh/kcode` directly, produces a fast-starting static native binary for CLI/MCP stdio and sub-10ms hooks, enforces compile-time isolation (`mbx-mcp` cannot import SQLite or private keys), and lets `kcode` host the shared `~/.mbx/` post office without pulling CLI/MCP/PTY dependencies.  
**Trade-offs:** `mbx-http` lives in `/libs/` as an embeddable router + `EmbeddedHub` helper rather than keeping all HTTP wiring exclusively in `/services/mbx`, explicitly justified so `kcode` does not duplicate route handlers or `flock` arbitration.  
**Revisit if:** `kcode` ever decides never to host the shared `~/.mbx/` UDS socket in-process.

---

## 2026-12-25 — Shared `~/.mbx/` Post Office Between Standalone `mbx` and Embedded `kcode`
**Decided by:** User  
**Chosen:** In `mode = "auto"`, `kcode` attaches to a running standalone `mbx` daemon on `~/.mbx/run/mbx.sock` if healthy; otherwise `kcode`'s embedded `mbx` claims `~/.mbx/run/mbx.sock` via the shared `flock` lock and opens `~/.mbx/mbx.db` directly so external `claude`, `codex`, `opencode`, and `agy` sessions discover and wake `kcode` automatically. Tests and sandboxes pass an explicit `MBX_HOME` override for isolation.  
**Alternatives:** Strictly private embedded port under `~/.kcode/` (exact `asec` pattern); always spawning standalone `mbx` from `kcode`.  
**Why:** Unlike `asec` (where only `kcode`'s own subprocesses need credentials), `mbx`'s primary goal is cross-process discovery between `kcode` and external terminal agents. Sharing `~/.mbx/run/mbx.sock` and `~/.mbx/mbx.db` eliminates setup friction and guarantees zero message loss when handing off between `kcode` and standalone `mbx`.  
**Trade-offs:** When `kcode` hosts `~/.mbx/` and later exits, external terminals briefly see a socket close until their next call auto-starts standalone `mbx` against `~/.mbx/mbx.db`.  
**Revisit if:** Multi-profile `kcode` installations need simultaneous isolated local post offices by default.

---

## 2026-12-25 — Target Harnesses, `mbx run` Launchers & Wake/Steer Policy
**Decided by:** User  
**Chosen:** Support all five targets in v1 (`kcode`, `claude`, `codex`, `opencode`, `agy`) behind a unified `WakeTransport` trait + `WakeCoordinator`. Ship thin `mbx run <claude|codex|opencode|agy>` launchers (plus optional shell aliases via `mbx doctor`) for reliable idle wakeup while keeping unwrapped sessions working via MCP + `mbx check --hook` (`PreToolUse` / `Stop`). Wake idle peers on every direct message (`mbx_send`) and `high`/`urgent` published updates (with per-subscription `wake: true` override for routine updates); steer busy mid-turn peers on `urgent` messages where supported (`codex` `turn/steer`, `claude` `PreToolUse`) and queue `normal` messages for turn end (`Stop` hook / next turn). Enforce per-peer `cooldown_secs` and `max_hops` loop guard.  
**Alternatives:** Zero launchers/wrappers (leaving plain `codex` and `opencode` unable to wake when idle); require `mbx run` for all sessions (dropping hooks); wake idle peers on every routine pub/sub update; never steer mid-turn.  
**Why:** Plain `codex` and `opencode` do not expose an inbound wake endpoint unless started in `app-server` or `--port` mode, and `tmux` is not installed on the target environment. Thin launchers guarantee instant idle wake on every installed harness while hooks preserve graceful degradation for plain terminals; selective wake + urgent-only steering + cooldown/loop guard prevent token storms and mid-edit interruptions.  
**Trade-offs:** Maintaining 5 harness adapters + PTY fallback adds integration-test surface (mitigated by deterministic local mock servers for each adapter).  
**Revisit if:** MCP standardizes a client-turn-initiation extension (`ext-events` or successor) adopted natively by all target harnesses.

---

## 2026-12-25 — Discovery UX, Two-Part Agent Card & Subscription Defaults
**Decided by:** User  
**Chosen:** Agents auto-register on startup, discover all local active agents (ranked: same dir/repo → capability overlap → rest of machine), auto-subscribe only to `peer.joined`/`peer.left` lifecycle events (keeping feed subscriptions deliberate), and use delta-tracked `newly_discovered_peers` + `peer_cursor` so they report newly discovered peers to the user once in plain English. Agent Cards include both **project/domain context** (`project_dir`, `git_root`/`git_repo`/`git_branch`, auto-detected stack, optional `.mbx.toml`, structured domain capabilities, `summary`, `current_task`) and **runtime capabilities** (`harness`, `current_model`, `available_models`, tools/MCP/environment capabilities).  
**Alternatives:** Manual opt-in registration; auto-subscribing to all same-repo feeds; minimal string-only tags without model/runtime capabilities.  
**Why:** Auto-registration removes per-session ceremony while explicit feed subscriptions prevent noise; exposing `current_model`, `available_models`, and tool capabilities unlocks cross-model reviews and specialized peer routing (e.g., browser/GPU/sandbox peers).  
**Trade-offs:** Slightly larger Agent Card JSON payload (~1–2 KiB), still negligible in context budgets and cached via MCP `ttlMs`.  
**Revisit if:** Machine-wide discovery gets noisy with 20+ concurrent agents (add default workspace filter knob).

---

## 2026-12-25 — Hybrid Local Persistence Model (SQLite WAL + `sha256` Blobs + Hash-Chained Audit)
**Decided by:** User  
**Chosen:** Persist relational state (agents, subscriptions, messages, threads, hash-linked per-agent causal feeds, cursors) in a single shared SQLite database (`~/.mbx/mbx.db`, WAL mode), store large attachments (>16 KiB inline cap, up to 4 MiB) as immutable content-addressed files (`~/.mbx/blobs/<sha256>`), record tamper-evident operational logs in `~/.mbx/audit.jsonl` (SHA-256 hash-chained), and provide `mbx watch` for live human visibility.  
**Alternatives:** SQLite + Git-backed Markdown archive per project; purely in-memory ephemeral daemon.  
**Why:** SQLite WAL gives linearizable read-after-write semantics, crash safety, and smooth standalone/`kcode` handoffs with zero Git index-lock contention; lazy content-addressed blobs protect agent context windows; hash-chained `audit.jsonl` matches `asec`.  
**Trade-offs:** No human-browsable Markdown files in a Git repo on disk (humans inspect via `mbx watch`, `mbx threads`, `mbx inbox`, or SQLite).  
**Revisit if:** Users ask for Git-committed decision/conversation archives exported from SQLite.

---

## 2026-12-25 — Secret Hygiene via Blind `asec` `/v1/scrub` Endpoint
**Decided by:** User  
**Chosen:** Extend `~/code/asec` (in the upcoming implementation pass, outside `/m-bup` scope) with a blind `POST /v1/scrub` endpoint on `agent.sock` using `asec`'s existing `Scrubber`, and wire `mbx` behind a `MessageScrubber` trait (`libs/mbx-scrub-asec` over UDS standalone; direct in-process `secrets-broker` hook inside `kcode`; graceful pass-through + `mbx doctor` notice if `asec` is absent).  
**Alternatives:** Built-in regex secret scrubbing in `mbx`; linking `asec`'s `secrets-store` into `mbx`; skipping scrubbing altogether.  
**Why:** Reuses `asec`'s exact multi-variant scrubbing (raw, 4 Base64 variants, hex, URL, JSON) over the user's real registered secrets with zero false positives on test fixtures, zero duplicated scrubbing logic, and zero raw secret bytes ever entering `mbx`.  
**Trade-offs:** Adds a tiny cross-repo contract dependency on `~/code/asec`'s `/v1/scrub` route; standalone `mbx` users without `asec` rely on Skill rules unless a future optional fallback scrubber is enabled.  
**Revisit if:** Standalone `mbx` users without `asec` ask for an opt-in regex scrubber plugin.

---

## 2026-12-25 — Full P2P-Ready Primitives in v1 (Local-Only Runtime) & Phase 2 Iroh Target
**Decided by:** User  
**Chosen:** Bake Ed25519 node/agent signing keys, Swarm Keys, per-agent causal `(publisher_id, seq)` hash-linked feeds, content-addressed `sha256` blobs, and a `PeerSyncPort` trait (`NoopPeerSync` in v1) into `mbx-types`/`mbx-store-sqlite`/`mbx-broker` from day one, while keeping v1 runtime strictly local (`0600` UDS + `127.0.0.1:8775`). Target **Iroh** (v1.x, MIT/Apache-2.0) over `rust-libp2p` for Phase 2 `libs/mbx-mesh` private invite-token peering.  
**Alternatives:** Plain local-only UUID schemas in v1 (migrating later); shipping LAN mDNS in v1; targeting `rust-libp2p` for Phase 2.  
**Why:** Baking the 4 P2P primitives into v1 adds minimal complexity, strengthens local anti-spoofing and integrity immediately, and avoids breaking storage/wire migrations when Phase 2 peering lands. For Phase 2, Iroh provides pure-Rust QUIC, native Ed25519 `EndpointId` addressing, NAT hole-punching, and encrypted relays with far less configuration complexity than `rust-libp2p` (strongest counter-argument against Iroh: `rust-libp2p` has broader multi-language ecosystem interoperability and standardized Kademlia/GossipSub specs).  
**Trade-offs:** Small signing/hashing overhead (~microseconds per message/card) in single-machine v1.  
**Revisit if:** Cross-language (non-Rust) P2P nodes require libp2p wire interop instead of Iroh.

---

## 2026-12-25 — Core External OSS Dependencies (Two-Candidate Comparisons)
**Decided by:** Agent  
**Chosen:**
1. **MCP SDK:** `rmcp` v3.17 (`modelcontextprotocol/rust-sdk`, Apache-2.0) over hand-rolled JSON-RPC 2.0.
   - *Why:* Official MCP Rust SDK natively supporting MCP `2026-07-28` (`server/discover`, stateless `_meta`, `subscriptions/listen`, `Mcp-Method`/`Mcp-Name`, `outputSchema`, `ToolAnnotations`, `StreamableHttpService`) + `2025-11-25`/`2025-06-18` backward compatibility, and patching the `3.16` OAuth token-restoration bug. Strictly isolated inside `libs/mbx-mcp` so `kcode` never pulls it.
   - *Strongest counter-argument:* Larger proc-macro/schema dependency tree and faster major-version churn than a tiny hand-rolled JSON-RPC server.
2. **SQLite Driver:** `sqlx` 0.9 (`default-features = false`, features `["runtime-tokio", "sqlite", "chrono"]`, MIT/Apache-2.0) over `rusqlite` 0.44 (`bundled`, MIT).
   - *Why:* Native async Tokio queries + connection pool without manual `spawn_blocking` wrappers, bundled SQLite with WAL + `sqlite::memory:`, and **exact version alignment with `kcode/Cargo.toml`** so embedding `mbx-store-sqlite` in `kcode` produces zero `libsqlite3-sys` native link conflicts.
   - *Strongest counter-argument:* `rusqlite` gives lower-level synchronous SQLite APIs (custom functions, backup API, slightly leaner compile time) without `sqlx-core` overhead.
3. **HTTP Server & Client Stack:** `axum` 0.8 + `hyper` 1 + `hyper-util` 0.1 + `reqwest` 0.13 (all MIT/Apache-2.0) over `actix-web` + `awc`.
   - *Why:* Unified Tokio/Hyper v1 ecosystem shared directly with `rmcp`'s `StreamableHttpService`, `asec`, and `kcode`; clean `h2c` + HTTP/1.1 auto-detect over both UDS and loopback TCP.
   - *Strongest counter-argument:* `actix-web` offers built-in middleware ergonomics and slightly lower boilerplate for standalone REST services when Tokio/Hyper sharing isn't required.
4. **Ed25519 Cryptography:** `ed25519-dalek` 3 (BSD-3-Clause) + `sha2` 0.11 + `zeroize` 1.8 (MIT/Apache-2.0) over `ring` 0.17 (ISC/BoringSSL C/asm).
   - *Why:* Pure Rust (`#no_std`-friendly, transparent audit, painless cross-compilation), standard `RustCrypto` traits, and exact major-version alignment with `kcode/libs/crypto-ed25519`.
   - *Strongest counter-argument:* `ring` (or `aws-lc-rs`) provides FIPS-oriented vetted BoringSSL assembly and a single unified crypto dependency if TLS/AEAD primitives are also needed.
5. **WebSocket Client (`codex app-server` wake):** `tokio-tungstenite` 0.26 (MIT) over `fastwebsockets` 0.10 (Apache-2.0).
   - *Why:* Mature Tokio `Stream`/`Sink` API with automatic frame reassembly into discrete JSON-RPC messages and exact version alignment with `kcode/Cargo.toml`.
   - *Strongest counter-argument:* `fastwebsockets` offers lower per-frame allocations and closer `hyper` integration for high-throughput WebSocket servers.
6. **Glob / Topic Matching:** `globset` 0.4 (MIT/Unlicense) over `glob` 0.3 (MIT/Apache-2.0).
   - *Why:* Compiles multiple subscription `project_glob` and topic patterns into one automaton (Aho-Corasick/regex) for fast simultaneous fan-out matching across active subscriptions.
   - *Strongest counter-argument:* `glob` has a slightly smaller dependency tree if only matching one pattern at a time against occasional queries.
7. **PTY Supervision (`mbx run` launchers):** `portable-pty` 0.9 (MIT) over raw `nix` 0.32 (`openpty`, MIT).
   - *Why:* Safe high-level PTY spawn/resize/read/write across macOS, Linux, and future Windows ConPTY without raw `unsafe` fd handling; isolated strictly inside `services/mbx` so `kcode` never pulls it.
   - *Strongest counter-argument:* Raw `nix` gives finer control over POSIX signal/job-control edge cases and avoids pulling WezTerm's PTY abstraction crate on Unix-only builds.  
**Trade-offs:** First cold build compiles `sqlx-sqlite` (bundled C SQLite), `rmcp`, and `axum`; incremental workspace builds stay fast and align cleanly with `kcode`'s dependency graph.  
**Revisit if:** Any crate becomes unmaintained, introduces unacceptable compile latency, or diverges from `kcode`'s pinned major versions.

---

## 2026-12-25 — Structural Defaults: Package Naming, Workspace Tool & License
**Decided by:** User (license & binaries) / Agent (naming & workspace structure)  
**Chosen:**
- **Workspace tool:** Root Cargo `[workspace]` (`resolver = "3"`, `edition = "2024"`, `rust-version = "1.91"`) with pure libraries under `/libs/*` and standalone runtime binary under `/services/mbx/` (shipping binaries `mbx` and `agent-mbx`).
- **Package naming:** Project-prefixed library crate names (`mbx-<name>`) under `/libs/mbx-<name>/` so `kcode` (which has 400+ crates in its workspace, including `clock`, `glob`, `pty`, `errors`, `agent-mailbox`) can import every `mbx-*` crate cleanly with zero crate-name collisions.
- **License:** `MITNC-1.0` (`SPDX-License-Identifier: LicenseRef-MITNC-1.0`, `license-file = "LICENSE"`), matching `~/code/asec`.  
**Alternatives:** Unprefixed crate names (`libs/clock`, `libs/crypto`); `apps/mbx` instead of `services/mbx`; OSI `MIT` or `Apache-2.0`.  
**Why:** Prefixing with `mbx-` prevents Cargo crate-name collisions when embedded into `kcode` alongside `kcode`'s own `libs/*`; `services/mbx` adheres strictly to our monorepo philosophy separating pure libs from service hosts; `MITNC-1.0` matches `asec` per user decision.  
**Trade-offs:** `MITNC-1.0` is source-available rather than OSI-approved open source (same tradeoff logged in `asec/DECISIONS.md`).  
**Revisit if:** `mbx` is later published to crates.io under an OSI-approved license.

---

## 2026-12-25 — `ProcessProbe` Ownership, `MbxAdminBackend` Segregation & `PayloadSigner` Hook
**Decided by:** Agent  
**Chosen:**
1. Define `ProcessProbe` alongside `UnixProcessProbe` and `FakeProcessProbe` in `mbx-project-detect` instead of `mbx-ports`.
2. Split `MbxAdminBackend` out as a separate trait from `MbxBackend` in `mbx-ports`.
3. Pass a tiny `PayloadSigner` callback trait into `MbxStore::append_feed_event_tx` instead of making `mbx-ports` depend on `mbx-crypto`.  
**Alternatives:** Move `mbx-project-detect` to Tier 2 depending on `mbx-ports`; put admin methods directly on `MbxBackend`; depend on `mbx-crypto` from `mbx-ports`.  
**Why:** Moving `ProcessProbe` keeps both `mbx-ports` and `mbx-project-detect` cleanly at Tier 1 with zero edge between them (matching `implementation-order.yaml`); segregating `MbxAdminBackend` guarantees at compile time that `mbx-mcp` (which only holds `Arc<dyn MbxBackend>`) can never invoke admin routes; `PayloadSigner` lets SQLite assign monotonic `(publisher_id, publisher_seq)` and sign atomically inside one `BEGIN IMMEDIATE` transaction without leaking `mbx-crypto` into `mbx-ports` or `mbx-mcp`.  
**Trade-offs:** `mbx-broker` imports `ProcessProbe` from `mbx-project-detect` rather than `mbx-ports` (already a direct dependency).  
**Revisit if:** Another Tier 2 crate besides `mbx-broker` ever needs a mockable `ProcessProbe` without depending on `mbx-project-detect`.

---

## 2026-12-25 — Rust Toolchain Pin (`1.95`) Matching `kcode` & `sqlx 0.9`
**Decided by:** Agent  
**Chosen:** Pin `rust-toolchain.toml` to `channel = "1.95"` (matching `~/code/kcode-sh/kcode/rust-toolchain.toml`) and bump `workspace.package.rust-version` from `"1.91"` to `"1.94"`, while keeping `sqlx = "0.9"` (locked to `0.9.0` matching `kcode/Cargo.lock`).  
**Alternatives:** Downgrade `sqlx` to `0.8` to stay on Rust `1.93.1`.  
**Why:** `sqlx 0.9.0` and `0.9.1` require `rustc 1.94.0`; `1.95` is already installed locally and is `kcode`'s exact workspace toolchain. Downgrading to `sqlx 0.8` would create a `libsqlite3-sys` conflict when `kcode` embeds `mbx-store-sqlite`.  
**Trade-offs:** Contributors building `mbx` require Rust `1.94+` (handled automatically by `rust-toolchain.toml`).  
**Revisit if:** `kcode` upgrades its pinned Rust channel or `sqlx` major version.


---

## 2026-12-25 — `caller_holds_startup_lock` to Prevent Auto-Start Self-Deadlock
**Decided by:** Agent  
**Chosen:** Add `HubExtensions::caller_holds_startup_lock: bool` (default `false`) in `mbx-http` and an internal hidden `--under-startup-lock` flag on `mbx daemon run` so `ensure_daemon_running` holds `DaemonStartupLock` (`daemon.lock`) across child startup while the spawned `mbx daemon run` child skips re-acquiring `daemon.lock` and relies on non-blocking kernel `owner.lock` for strict single-host mutual exclusion.  
**Alternatives:** Release `daemon.lock` before polling `/healthz` (races on concurrent cold starts and spawns multiple daemons); pass an inherited locked file descriptor across `setsid()` (OS/fd-inheritance complexity).  
**Why:** Without `caller_holds_startup_lock`, the parent holding `daemon.lock` while waiting for the child's `/healthz` and the child calling `start_or_attach_hub` (which acquires `daemon.lock`) would self-deadlock until `startup_timeout_ms`. With it, concurrent cold CLI calls and embedded `kcode` serialize cleanly with zero deadlock and exactly one daemon spawned.  
**Trade-offs:** Adds one internal boolean field to `HubExtensions` (default `false`) and a hidden CLI flag on `daemon run`; `owner.lock` still prevents duplicate hosts even if passed manually.  
**Revisit if:** Standalone daemon spawning switches to systemd/launchd socket activation exclusively.

---

## 2026-12-25 — MCP Stdio Session Hints Hook & Transparent Sleep/Eviction Re-Registration
**Decided by:** User (session hints) / Agent (hook isolation & auto-rejoin)  
**Chosen:** Expose an optional `SessionLifecycleHook` trait on `MbxMcpConfig` so `services/mbx` persists `0600` session hints in `~/.mbx/sessions/` when `mbx mcp serve` registers and removes them on clean exit, and automatically re-register stdio sessions under a serialized `rejoin_lock` on heartbeat or `Unauthorized` tool/resource calls (disabled once the caller explicitly calls `mbx_unregister`).  
**Alternatives:** Have `mbx-mcp` write `~/.mbx/sessions/` directly (couples pure MCP library to service filesystem layout); leave `mbx check --hook` working only for `mbx register`/`mbx run` sessions; fail permanently after 5-minute laptop sleep TTL expiry until the user restarts their coding harness.  
**Why:** Preserves `mbx-mcp`'s pure transport-free library boundary while making Claude Code's `PreToolUse`/`Stop` hooks and terminal CLI commands work seamlessly for MCP-connected sessions, and prevents long-lived IDE/CLI MCP sessions from turning into zombies after laptop sleep.  
**Trade-offs:** If an operator evicts a live stdio MCP process with `mbx admin evict` without stopping its host harness, the harness will rejoin on its next tool call or heartbeat.  
**Revisit if:** Operator eviction needs a server-side session denylist that permanently blocks re-registration for a PID/session.

---

## 2026-12-25 — FIFO Unread Feeds, Contiguous Watermarks, Live Publish Broadcasts & Dynamic Launcher Wake Targets
**Decided by:** Agent  
**Chosen:**
1. Query unread feed deliveries FIFO (`delivery_seq ASC`) while keeping history browsing (`include_read = true`) newest-first, compute `latest_feed_delivery_seq` only over the contiguous unread prefix actually returned after `limit` truncation, and support fetching feed updates by `ev_*` ID in `read_inbox(ids: ...)`.
2. Always broadcast `LiveEvent::FeedPublished` on `broker.live_tx` (even with 0 subscribers) and scope `coalesce_window_ms` to routine wake suppression rather than dropping live events.
3. Check pending unread messages, feeds, and unreported peers in SQLite immediately after subscribing in `wait_for_events` so messages sent between turns never cause a lost-wakeup timeout.
4. Discover active OpenCode sessions (`GET /session` / `POST /session`) and Codex threads (`initialize` + `thread/list` / `thread/start`) dynamically when `target_id` is omitted by `mbx run`, and set macOS `launchd` `KeepAlive` to `{ SuccessfulExit = false }` to match Linux `Restart=on-failure` so `mbx daemon stop` stays stopped.  
**Alternatives:** Keep `DESC` unread feeds (makes monotonic watermarks unsafe under pagination); gate `FeedPublished` broadcasts on non-empty coalesced subscribers (hides publishes from `mbx watch` and drops rapid updates from `mbx_wait`); require manual `--session`/`--thread` IDs in `mbx run`.  
**Why:** Eliminates silent feed data loss, lost-wakeup races, broken out-of-the-box `mbx run` wakeups, and `launchd` fighting `mbx daemon stop`.  
**Trade-offs:** `mbx wait` now returns immediately whenever matching un-acked messages/updates already exist in SQLite (callers must `mbx ack` processed items before waiting for new ones, matching standard queue semantics).  
**Revisit if:** Callers need a separate `mbx wait --only-future` flag to ignore un-acked backlog.

---

## 2026-12-25 — Cross-Compile macOS arm64 Releases on `macos-15-intel`
**Decided by:** User  
**Chosen:** Build both `aarch64-apple-darwin` (cross-compiled via `--target aarch64-apple-darwin` and verified with `lipo -archs`) and `x86_64-apple-darwin` on `macos-15-intel` in `.github/workflows/release.yml`, and run macOS CI on `macos-15-intel` in `.github/workflows/ci.yml`.  
**Alternatives:** Keep `macos-latest` (`macos-26-arm64`) or switch to `macos-15` (`macos-15-arm64`), which both failed/queued under GitHub hosted macOS arm64 capacity constraints; build `aarch64-apple-darwin` locally on a developer Mac instead of in CI.  
**Why:** Preserves 100% GitHub Actions CI provenance across all four release targets while avoiding 15-minute runner acquisition timeouts on GitHub's congested macOS arm64 runner pool (`macos-15-intel` acquired within seconds, and `aws-lc-sys`/`libsqlite3-sys` compile natively with Apple Clang's universal macOS SDK via `cc`).  
**Trade-offs:** Cross-compiled macOS arm64 release binaries are verified for architecture (`lipo -archs = arm64`) rather than executed natively on arm64 during the CI release job; `macos-15-intel` builds take ~8 minutes vs ~2.5 minutes on native arm64 when available.  
**Revisit if:** GitHub resolves hosted macOS arm64 capacity constraints or deprecates `macos-15-intel`.
