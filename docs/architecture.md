# `mbx` Architecture

> **Companion Docs:** [product-vision.md](file:///Users/kashifrazzaqui/code/mbx/product-vision.md), [workflows.md](file:///Users/kashifrazzaqui/code/mbx/docs/workflows.md), [implementation-order.yaml](file:///Users/kashifrazzaqui/code/mbx/docs/implementation-order.yaml), [DECISIONS.md](file:///Users/kashifrazzaqui/code/mbx/DECISIONS.md)

---

## 1. System Overview

`mbx` (Agent Message Exchange) is a local-first Rust agent discovery service, pub/sub feed broker, and durable message exchange shipping one native binary (`mbx` and `agent-mbx`) plus embeddable pure library crates for `kcode`.

### Protocol Positioning

```text
               ┌────────────────────────┐
               │  Editor / IDE / Client │
               └───────────┬────────────┘
                           │  ACP (vertical up: 1:1 Host ↔ Agent,
                           │       prompts, diffs, permissions, terminals)
                           ▼
  ┌──────────────┐   mbx (horizontal local)    ┌──────────────┐
  │ Coding Agent │◄───────────────────────────►│ Coding Agent │ ──► A2A (WAN cloud)
  │  (Process A) │  discovery, pub/sub, mail   │  (Process B) │
  └──────┬───────┘                             └──────────────┘
         │  MCP 2026-07-28 (vertical down: Agent ↔ Tools & Resources)
         ▼
  ┌──────────────┐
  │ Tools / APIs │  (asec, mbx MCP server, git, DBs)
  └──────────────┘
```

### Shared `~/.mbx/` Post Office Model (Standalone + `kcode` Embedded)

Both standalone `mbx` and `kcode` (when embedding `mbx`'s pure crates) converge on one canonical local post office (`~/.mbx/run/mbx.sock` + `~/.mbx/mbx.db`), serialized by `flock` on `~/.mbx/run/daemon.lock`:
- If standalone `mbx` is already running, `kcode` attaches to `~/.mbx/run/mbx.sock` as a client (registering its agents and an in-process/local wake endpoint).
- If no standalone `mbx` is running, `kcode` hosts `~/.mbx/run/mbx.sock` in-process using `mbx-http::EmbeddedHub` against `~/.mbx/mbx.db` so external `claude`, `codex`, `opencode`, and `agy` terminals discover and message `kcode` immediately with zero extra setup.
- When `kcode` shuts down, the next terminal command auto-starts standalone `mbx` against the same `~/.mbx/mbx.db` with zero lost state. Tests and sandboxes pass an explicit `MBX_HOME` override to stay completely isolated.

---

## 2. Component Tree

### Pure Embeddable Libraries (`/libs/*` — Zero `rmcp`, `clap`, or `launchd` Dependencies)

| Crate | Tier | Kind | Hosted By | Purpose, Primitives & Intent-Level Operations |
| --- | --- | --- | --- | --- |
| `mbx-clock` | 0 | New | Callable-only | Time abstraction (`Clock` trait, `SystemClock`, deterministic `FakeClock`) for TTL expiry, heartbeat reaping, wake cooldowns, burst coalescing, and retention GC. |
| `mbx-crypto` | 0 | Thin wrapper (`ed25519-dalek` 3, `sha2` 0.11, `zeroize` 1.8, `rand`) | Callable-only | Ed25519 node/agent keypair generation & `0600` persistence, canonical signing & verification, SHA-256 hashing, random bearer/agent token minting (`mbx_ag_...`), constant-time token comparison. |
| `mbx-types` | 0 | New (`serde`, `schemars`, `globset` 0.4, `thiserror`) | Callable-only | Pure domain/wire types (`AgentCard`, `RuntimeCapabilities`, `DomainCapability`, `SwarmKey`, `WakeDescriptor`, `SubscriptionFilter`, `DirectMessage`, `FeedEvent`, `BlobRef`, `DiscoveryDelta`, `PiggybackMeta`, `MbxError`, `MbxConfig`), Swarm Key derivation, and compiled `globset` filter matching. |
| `mbx-audit` | 0 | New (`sha2`, `serde_json`) | Callable-only | Append-only SHA-256 hash-chained JSONL audit log, bounded in-memory ring-buffer mode (for tests/embedded), `verify_chain`, and filtered log reader. |
| `mbx-blobs` | 0 | New (`sha2`, `tempfile`) | Callable-only | Content-addressed immutable `sha256` blob store (`BlobStore` trait, atomic `FsBlobStore` under `<home>/blobs/`, `MemoryBlobStore` for tests, size cap enforcement, retention GC, digest integrity check on read). |
| `mbx-ports` | 1 | New (interfaces only) | Callable-only | Zero-implementation trait boundaries breaking all cycles: `PayloadSigner`, `MbxStore`, `MessageScrubber` (+ `NoopScrubber`), `WakeTransport`, `PeerSyncPort` (+ `NoopPeerSync` for Phase 2 P2P), `MbxBackend`, and compile-time segregated `MbxAdminBackend`. |
| `mbx-project-detect` | 1 | New (`toml`, `libc`) | Callable-only | Canonicalizes `project_dir`, resolves `git_root`/`git_repo`/`git_branch`, detects project stack (`Cargo.toml`, `package.json`, `pyproject.toml`, `go.mod`, etc.), parses optional `.mbx.toml` repo defaults, and defines `ProcessProbe` (`UnixProcessProbe` via `kill(pid, 0)` + `FakeProcessProbe`). |
| `mbx-store-sqlite` | 2 | Thin wrapper (`sqlx` 0.9 SQLite WAL) | Callable-only | Durable `MbxStore` implementation over SQLite WAL (plus `sqlite::memory:` test mode): transactional migrations, agents, subscriptions, messages, threads, hash-linked per-agent causal `(publisher_id, seq)` feeds, per-agent cursors (`seen_peer_seq`, `read_feed_seq`), and linearizable read-after-write commits. |
| `mbx-scrub-asec` | 2 | New (`hyper` 1, `hyper-util`) | Callable-only | `MessageScrubber` implementation calling `asec`'s blind `POST /v1/scrub` over `<AGENT_SECRETS_HOME or ~/.agent-secrets>/run/agent.sock` with a strict bounded timeout (`200ms`) and graceful pass-through degradation when `asec` is not installed or stopped. Never touches `~/.secrets`. |
| `mbx-wake` | 2 | Thin wrapper (`tokio-tungstenite` 0.26, `reqwest` 0.13, `hyper`) | Callable-only | `WakeTransport` adapters (`InProcessCallbackWake` for `kcode`, `CodexAppServerWake` `turn/start` + `turn/steer`, `OpenCodeHttpWake` `prompt_async`, `AcpPromptWake` `session/prompt`, `ClaudeChannelWake`, `PtyWake`, `WebhookWake`) + `WakeCoordinator` enforcing wake policy (`direct_and_urgent` vs `all_subscribed`), per-peer `cooldown_secs`, and non-blocking error isolation. |
| `mbx-broker` | 3 | Composition lib | Hosted by `mbx-http` / `services/mbx` / `kcode` | Pure, transport-free broker implementing `MbxBackend` over `mbx-ports` traits. **Primitives:** `register_agent`, `advertise_agent`, `discover_peers`, `subscribe`, `unsubscribe`, `publish_update`, `send_message`, `read_inbox`, `read_thread`, `ack`, `wait_for_events`, `put_blob`, `get_blob`, `unregister_agent`, admin ops (`evict`, `pause`/`resume`, `purge`, `verify_audit`, `debug_snapshot`). **Intent-level operations:** `register_and_discover` (W2 — transactional card + token + default lifecycle sub + delta peers, rollback on store error), `publish_and_notify` (W4 — auth + size check + scrub + monotonic causal commit + coalesced fan-out + non-blocking wake), `send_and_wake` (W5 — auth + loop guard + scrub + durable commit + idle wake / urgent steer without rolling back on wake error), `reap_dead_peers` (W3 — PID + TTL check + atomic offline transition + `peer.left`). |
| `mbx-http` | 4 | Thin wrapper (`axum` 0.8, `hyper` 1, `hyper-util` 0.1) | Hosted by `services/mbx` and `kcode` | Embeddable Agent & Admin Axum routers (`/v1/*`, `/v1/events` SSE, `/healthz`, `/admin/v1/*`, live `/admin/v1/debug` + toggle), Host/Origin CSRF & constant-time Bearer middleware, typed UDS/HTTP `MbxClient`, and `EmbeddedHub` (`flock`-serialized `~/.mbx/run/mbx.sock` arbitration) — completely free of `rmcp`, `clap`, `portable-pty`, and `launchd`/`systemd` so `kcode` embeds it cleanly. |

### Standalone MCP Crate (`/libs/mbx-mcp`)

| Crate | Tier | Kind | Hosted By | Purpose |
| --- | --- | --- | --- | --- |
| `mbx-mcp` | 2 | Thin wrapper (`rmcp` v3.17) | Hosted by `services/mbx` | MCP `2026-07-28` server (with `2025-11-25`/`2025-06-18` compat) depending **only** on `mbx-types`, `mbx-ports` (`MbxBackend`), and `mbx-project-detect` (compile-time isolated from SQLite, private keys, and admin routes). Exposes 11 tools with `_mbx` piggyback envelope, 6 resources (including `io.modelcontextprotocol/skills` `SKILL.md`), `server/discover` (`instructions`, `ttlMs`, `cacheScope`), `subscriptions/listen`, stdio shim (auto-detect `$PWD`/git/PID, auto-unregister on EOF, optional `--claude-channel`), and Axum `StreamableHttpService` for `/mcp`. |

### Service Host (`/services/mbx`)

| Service | Tier | Hosted Libs | Transports | Artifact | Harness & Live Debug |
| --- | --- | --- | --- | --- | --- |
| `services/mbx` | 5 | `mbx-http`, `mbx-mcp`, `mbx-broker`, `mbx-wake`, `mbx-store-sqlite`, `mbx-scrub-asec`, `mbx-project-detect`, `mbx-blobs`, `mbx-audit`, `mbx-crypto`, `mbx-clock`, `mbx-types`, `mbx-ports` (+ `clap` 4, `portable-pty` 0.9) | `0600` Agent UDS (`mbx.sock`), `0600` Admin UDS (`admin.sock`, never TCP), Loopback HTTP/2+1.1 (`127.0.0.1:8775` hosting `/v1/*` + `/mcp`), MCP `stdio` | Single static native binary installed as `mbx` and `agent-mbx` (+ `skills/mbx/SKILL.md` & `install.sh`) | **Agent-drivable test harness:** headless CLI (`--json`), UDS/HTTP client, MCP stdio + Streamable HTTP integration tests, and deterministic wake-server test doubles. **Live debug window:** `/admin/v1/debug` (off by default, runtime-toggleable via `POST /admin/v1/debug/toggle` on Admin UDS) + live `mbx watch` SSE stream. |

### External Contract Dependency (Not a Crate in This Repo)
- **`~/code/asec` (`POST /v1/scrub`):** Blind scrubbing route added on `asec`'s local `agent.sock` accepting `{"text": "..."}` and returning `{"text": "...", "redacted_count": N}` using `asec`'s in-RAM `Scrubber`. Never returns raw secret values; `mbx-scrub-asec` degrades gracefully if absent.

---

## 3. Dependency Graph (Strict DAG, Zero Cycles)

```text
Tier 0 (leaf primitives — zero internal deps):
  mbx-clock   mbx-crypto   mbx-types   mbx-audit   mbx-blobs

Tier 1 (interfaces & local detection — depends on Tier 0):
  mbx-ports          ──► mbx-types, mbx-audit, mbx-blobs
  mbx-project-detect ──► mbx-types

Tier 2 (storage, scrubber, wake, MCP — depends on Tiers 0–1):
  mbx-store-sqlite   ──► mbx-types, mbx-clock, mbx-crypto, mbx-ports
  mbx-scrub-asec     ──► mbx-types, mbx-ports
  mbx-wake           ──► mbx-types, mbx-clock, mbx-ports
  mbx-mcp            ──► mbx-types, mbx-ports, mbx-project-detect   (NO store/crypto/admin deps!)

Tier 3 (core broker composition — depends on Tiers 0–2):
  mbx-broker         ──► mbx-types, mbx-clock, mbx-crypto, mbx-audit, mbx-blobs,
                         mbx-ports, mbx-project-detect, mbx-wake

Tier 4 (embeddable HTTP/UDS hub & client — depends on Tiers 0–3, NO rmcp/clap/pty):
  mbx-http           ──► mbx-types, mbx-clock, mbx-crypto, mbx-audit, mbx-blobs,
                         mbx-ports, mbx-project-detect, mbx-store-sqlite,
                         mbx-scrub-asec, mbx-wake, mbx-broker

Tier 5 (standalone service host & CLI — depends on Tiers 0–4):
  services/mbx       ──► mbx-http, mbx-mcp, + all core crates, clap, portable-pty
```

---

## 4. Full Data Model

### 4.1 Persistence Topology
- **Primary relational + causal store:** `~/.mbx/mbx.db` (SQLite in `WAL` mode, `synchronous = NORMAL`, `foreign_keys = ON`, `busy_timeout = 5000ms`).
- **Content-addressed blobs:** `~/.mbx/blobs/<sha256>` (atomic temp-file + rename, immutable, `0600`).
- **Node identity & auth:** `~/.mbx/node.key` (`0600` Ed25519 private key), `~/.mbx/mbx.token` (`0600` default loopback Bearer token).
- **Tamper-evident audit trail:** `~/.mbx/audit.jsonl` (append-only SHA-256 hash-chained JSONL).

### 4.2 SQLite Tables (`mbx-store-sqlite`)

1. **`agents`**
   - `agent_id TEXT PRIMARY KEY` (unique readable slug)
   - `session_uuid TEXT NOT NULL UNIQUE`
   - `node_id TEXT NOT NULL` (Ed25519 public key fingerprint)
   - `public_key TEXT NOT NULL`
   - `token_hash TEXT NOT NULL` (SHA-256 hash of `mbx_ag_...` token; never plaintext)
   - `seq INTEGER NOT NULL` (monotonic card version)
   - `project_dir TEXT NOT NULL`, `git_root TEXT`, `git_repo TEXT`, `git_branch TEXT`
   - `detected_stack_json TEXT NOT NULL` (`string[]`)
   - `runtime_json TEXT NOT NULL` (`{ harness, current_model, available_models[], tools[] }`)
   - `capabilities_json TEXT NOT NULL` (`DomainCapability[]`)
   - `swarms_json TEXT NOT NULL` (`SwarmKey[]`)
   - `wake_json TEXT NOT NULL` (`WakeDescriptor`)
   - `pid INTEGER`
   - `status TEXT NOT NULL` (`active | busy | idle | offline`)
   - `accepting_work INTEGER NOT NULL` (`0 | 1`)
   - `summary TEXT NOT NULL`, `current_task TEXT`
   - `signature TEXT NOT NULL` (Ed25519 signature over canonical card fields)
   - `registered_at INTEGER NOT NULL`, `updated_at INTEGER NOT NULL`, `expires_at INTEGER NOT NULL` (epoch ms)
   - `last_change_seq INTEGER NOT NULL` (global `peer_change_seq` when card last registered or materially changed)
2. **`peer_changes`** (global monotonic sequence for delta discovery)
   - `change_seq INTEGER PRIMARY KEY AUTOINCREMENT`
   - `agent_id TEXT NOT NULL`
   - `event_kind TEXT NOT NULL` (`peer.joined | peer.updated | peer.left`)
   - `card_snapshot_json TEXT NOT NULL`
   - `created_at INTEGER NOT NULL`
3. **`subscriptions`**
   - `subscription_id TEXT PRIMARY KEY`
   - `subscriber_id TEXT NOT NULL` (FK → `agents.agent_id`)
   - `filter_json TEXT NOT NULL` (`publisher_id`, `project_glob`, `git_repo`, `capability`, `topics[]`, `lifecycle_events[]`)
   - `wake_on_routine INTEGER NOT NULL DEFAULT 0`
   - `coalesce_window_ms INTEGER NOT NULL DEFAULT 2000`
   - `max_rate_per_min INTEGER NOT NULL DEFAULT 30`
   - `created_at INTEGER NOT NULL`
4. **`feed_events`** (per-agent append-only causal log)
   - `global_seq INTEGER PRIMARY KEY AUTOINCREMENT`
   - `event_id TEXT NOT NULL UNIQUE`
   - `publisher_id TEXT NOT NULL`
   - `publisher_seq INTEGER NOT NULL` (monotonic `1, 2, 3...` per `publisher_id`; `UNIQUE(publisher_id, publisher_seq)`)
   - `prev_hash TEXT NOT NULL`, `entry_hash TEXT NOT NULL`
   - `topic TEXT NOT NULL`, `kind TEXT NOT NULL`, `severity TEXT NOT NULL` (`low | normal | high | urgent`)
   - `summary TEXT NOT NULL`, `body_md TEXT`, `blobs_json TEXT NOT NULL`
   - `signature TEXT NOT NULL`
   - `created_at INTEGER NOT NULL`
5. **`feed_deliveries`** (strict subscriber fan-out index)
   - `delivery_seq INTEGER PRIMARY KEY AUTOINCREMENT`
   - `subscriber_id TEXT NOT NULL`
   - `event_id TEXT NOT NULL` (FK → `feed_events.event_id`)
   - `subscription_id TEXT NOT NULL`
   - `read_at INTEGER`
   - `created_at INTEGER NOT NULL`
6. **`threads`**
   - `thread_id TEXT PRIMARY KEY`
   - `subject TEXT NOT NULL`
   - `created_by TEXT NOT NULL`
   - `created_at INTEGER NOT NULL`, `updated_at INTEGER NOT NULL`
7. **`messages`** (direct & threaded mailbox)
   - `message_id TEXT PRIMARY KEY`
   - `thread_id TEXT NOT NULL` (FK → `threads.thread_id`)
   - `reply_to TEXT`
   - `sender_id TEXT NOT NULL`
   - `recipients_json TEXT NOT NULL` (`string[]`, max `10`)
   - `subject TEXT NOT NULL`, `body_md TEXT NOT NULL`, `blobs_json TEXT NOT NULL`
   - `priority TEXT NOT NULL` (`normal | urgent`)
   - `ack_required INTEGER NOT NULL DEFAULT 0`
   - `hop_count INTEGER NOT NULL DEFAULT 0`, `max_hops INTEGER NOT NULL DEFAULT 8`
   - `signature TEXT NOT NULL`
   - `created_at INTEGER NOT NULL`, `expires_at INTEGER`
8. **`message_deliveries`** (per-recipient inbox state)
   - `delivery_id INTEGER PRIMARY KEY AUTOINCREMENT`
   - `message_id TEXT NOT NULL` (FK → `messages.message_id`)
   - `recipient_id TEXT NOT NULL`
   - `read_at INTEGER`, `acked_at INTEGER`
   - `wake_status TEXT` (`not_needed | woken | steered | queued | cooldown_skipped | failed`)
   - `created_at INTEGER NOT NULL`
9. **`agent_cursors`**
   - `agent_id TEXT PRIMARY KEY`
   - `seen_peer_seq INTEGER NOT NULL DEFAULT 0`
   - `read_delivery_seq INTEGER NOT NULL DEFAULT 0`
   - `last_wake_at INTEGER` (epoch ms for wake cooldown)

### 4.3 MCP `2026-07-28` Contract Summary (`mbx-mcp`)
- **11 Tools** (deterministic order, JSON Schema 2020-12 `inputSchema` + `outputSchema`, `ToolAnnotations`, and `_mbx` piggyback footer):
  `mbx_register`, `mbx_advertise`, `mbx_discover`, `mbx_subscribe`, `mbx_unsubscribe`, `mbx_publish`, `mbx_send`, `mbx_inbox`, `mbx_ack`, `mbx_wait`, `mbx_unregister`.
- **6 Resources** (with `ttlMs`, `cacheScope`, and `subscriptions/listen` wiring):
  `mbx://agents`, `mbx://inbox/{agent_id}`, `mbx://threads/{thread_id}`, `mbx://subscriptions/{agent_id}`, `mbx://blobs/{sha256}`, `mbx://skills/mbx/SKILL.md` (`io.modelcontextprotocol/skills`).

---

## 5. Workflow Trace Matrix

| Workflow | Serving Component Chain |
| --- | --- |
| **W1** Shared post office auto-start & `kcode` arbitration | `services/mbx` / `mbx-http` (`EmbeddedHub`, `MbxClient`) → `mbx-broker` → `mbx-store-sqlite`, `mbx-crypto`, `mbx-audit`, `mbx-blobs` |
| **W2** Auto-register, rich Agent Card & delta peer reporting | `mbx-mcp` / `services/mbx` → `mbx-http` → `mbx-broker` (`register_and_discover`) → `mbx-project-detect`, `mbx-types`, `mbx-crypto`, `mbx-store-sqlite`, `mbx-audit` |
| **W3** Presence updates, backpressure & dead-peer reaping | `mbx-mcp` / `mbx-http` → `mbx-broker` (`advertise_agent`, `reap_dead_peers`) → `mbx-clock`, `mbx-project-detect`, `mbx-store-sqlite` |
| **W4** Deliberate pub/sub & causal feed publishing | `mbx-mcp` / `mbx-http` → `mbx-broker` (`publish_and_notify`) → `mbx-scrub-asec`, `mbx-blobs`, `mbx-types`, `mbx-store-sqlite`, `mbx-wake`, `mbx-audit` |
| **W5** Direct/threaded mail, idle wakeup & mid-turn steer | `mbx-mcp` / `mbx-http` → `mbx-broker` (`send_and_wake`) → `mbx-scrub-asec`, `mbx-store-sqlite`, `mbx-wake`, `mbx-audit` |
| **W6** Token-efficient inbox, lazy blobs, wait & ack | `mbx-mcp` / `services/mbx` → `mbx-http` → `mbx-broker` → `mbx-store-sqlite`, `mbx-blobs` |
| **W7** `mbx run` launchers & `mbx check --hook` | `services/mbx` → `mbx-http` (`MbxClient`) → `mbx-wake` → `mbx-broker` |
| **W8** Human oversight (`mbx watch`), diagnostics & admin | `services/mbx` → `mbx-http` (Admin UDS router) → `mbx-broker`, `mbx-audit`, `mbx-scrub-asec` |
| **W9** Phase 2 P2P mesh & ACP proxy extension points | `mbx-broker` → `mbx-ports::PeerSyncPort`, `mbx-wake::AcpPromptWake`, `mbx-types` (`SwarmKey`, `AgentCard`, `FeedEvent`), `mbx-blobs` |

---

## 6. Configuration Overview

All tunables use flat, dot-namespaced keys. Precedence at runtime: `CLI flags > environment variables (MBX_*) > config.toml > defaults`.

| Key | Required | Default | Purpose |
| --- | --- | --- | --- |
| `mbx.home` | Optional | `~/.mbx` | Root directory (`0700`) for DB, keys, blobs, audit log, and UDS sockets |
| `mbx.http.bind_addr` | Optional | `127.0.0.1` | Loopback bind address for Agent HTTP/2 API and `/mcp` |
| `mbx.http.port` | Optional | `8775` | Loopback port (chosen not to conflict with `asec` `8765`/`8766`) |
| `mbx.http.allowed_hosts` | Optional | `["127.0.0.1", "localhost"]` | Allowed `Host` header values (DNS-rebinding defense) |
| `mbx.daemon.probe_timeout_ms` | Optional | `250` | Timeout for fast UDS `/healthz` probe before spawning/hosting |
| `mbx.daemon.startup_timeout_ms` | Optional | `3000` | Bounded wait for auto-started daemon readiness |
| `mbx.daemon.startup_poll_ms` | Optional | `40` | Poll interval while awaiting daemon readiness |
| `mbx.store.sqlite_busy_timeout_ms` | Optional | `5000` | SQLite `busy_timeout` for concurrent writers |
| `mbx.store.retention_days` | Optional | `7` | Retention window for expired messages, old feed events, and unreferenced blobs |
| `mbx.presence.card_ttl_secs` | Optional | `300` | Default soft-state TTL for registered Agent Cards |
| `mbx.presence.reap_interval_ms` | Optional | `10000` | Background PID & TTL reaper tick interval |
| `mbx.limits.inline_body_max_bytes` | Optional | `16384` | Maximum inline `body_md` size (16 KiB) to protect agent context windows |
| `mbx.limits.blob_max_bytes` | Optional | `4194304` | Maximum single attachment blob size (4 MiB) |
| `mbx.limits.max_recipients` | Optional | `10` | Maximum explicit recipients on a single `mbx_send` call |
| `mbx.limits.default_max_hops` | Optional | `8` | Default loop-guard hop cap on threaded replies (hard max `32`) |
| `mbx.limits.inbox_preview_chars` | Optional | `120` | Default preview truncation length in `mbx_inbox` |
| `mbx.limits.wait_max_secs` | Optional | `120` | Maximum MCP `mbx_wait` timeout (`600` on CLI) |
| `mbx.pubsub.default_coalesce_window_ms` | Optional | `2000` | Default burst-coalescing window for subscriber feed previews |
| `mbx.pubsub.default_max_rate_per_min` | Optional | `30` | Default per-subscription rate limit |
| `mbx.wake.default_policy` | Optional | `direct_and_urgent` | Default wake policy (`direct_and_urgent \| all_subscribed \| manual_only`) |
| `mbx.wake.default_cooldown_secs` | Optional | `10` | Minimum interval between consecutive wake attempts to the same peer |
| `mbx.wake.request_timeout_ms` | Optional | `3000` | Bounded network/socket timeout for every wake adapter call |
| `mbx.wake.pty_idle_ms` | Optional | `1500` | Quiet output window before `PtyWake` injects a prompt into a supervised PTY |
| `mbx.scrub.mode` | Optional | `asec` | Message scrubbing mode (`asec \| off`) |
| `mbx.scrub.asec_home` | Optional | `~/.agent-secrets` | Path to local `asec` home for blind `POST /v1/scrub` over `agent.sock` |
| `mbx.scrub.timeout_ms` | Optional | `200` | Bounded timeout for calling `asec` `/v1/scrub` before graceful pass-through |
| `mbx.debug.enabled` | Optional | `false` | Runtime-toggleable `/admin/v1/debug` snapshot (always off by default) |

---

## 7. UI Design Language

Not applicable for v1 (`mbx` is a headless daemon, MCP server, and CLI utility with `mbx watch` terminal output; no desktop/web UI). Future `kcode` UI integration will adopt `kcode`'s existing GPUI design system.
