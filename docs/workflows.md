# `mbx` User Workflows

Canonical user workflows and end-to-end acceptance criteria for `mbx` v1 (local-machine agent discovery, pub/sub feeds, mailbox, and idle peer wake) and its Phase 2 extensibility boundaries.

---

## Personas

1. **Local Coding Agent** — An AI agent process running inside `kcode`, `claude` (`2.1.348`), `codex` (`0.172.0`), `opencode` (`1.19.6`), `agy` (`1.6.4`), or a custom script, interacting with `mbx` via MCP `2026-07-28` (`stdio` or Streamable HTTP) or CLI.
2. **Developer / Human Operator** — Runs multiple coding agents simultaneously across repos and harnesses; expects transparent peer announcements, reliable auto-wake, live visibility (`mbx watch`), simple launchers (`mbx run`), and safe admin controls.
3. **Host Integrator (`kcode` Daemon)** — Embeds `mbx`'s pure Rust libraries (`mbx-core`..`mbx-http`, zero `rmcp`/`clap`/`launchd`) to attach to standalone `mbx` or host the shared `~/.mbx/` post office in-process.
4. **Remote Peer Node (Phase 2)** — Another machine's `mbx` daemon syncing private invite-only swarms over Iroh QUIC or LAN mDNS.

---

## W1 — Shared Post Office Auto-Start & Standalone / `kcode` Arbitration

- **Who:** Local Coding Agent, Developer, `kcode` Host Integrator
- **Goal:** Ensure exactly one healthy `mbx` hub owns `~/.mbx/run/mbx.sock` and `~/.mbx/mbx.db` at a time, starting automatically on first use with zero race conditions and seamless handoff between `kcode` and standalone `mbx`.
- **Steps:**
  1. Caller probes `<mbx.home>/run/mbx.sock` (`GET /healthz`) within `mbx.daemon.probe_timeout_ms`.
  2. If healthy (whether hosted by standalone `mbx` or embedded `kcode`), caller attaches immediately.
  3. Otherwise, caller acquires exclusive `flock` on `<mbx.home>/run/daemon.lock`, re-probes, removes stale sockets, and either spawns detached `mbx daemon run` (`setsid()`) or (for `kcode` embedded `mode = "auto"`) binds the hub in-process against `<mbx.home>/mbx.db`.
  4. Caller polls `/healthz` until ready or fails explicitly at `mbx.daemon.startup_timeout_ms` (`3000ms`).
  5. When an embedded `kcode` hub exits gracefully, the next standalone call starts against the same `mbx.db` with all persisted messages, threads, feeds, and subscriptions intact.
- **Serving chain:** `services/mbx` (CLI/daemon lifecycle) / `mbx-http` (`EmbeddedHub`, `MbxClient`) → `mbx-broker` → `mbx-store-sqlite` + `mbx-crypto` + `mbx-audit` + `mbx-blobs`.
- **Acceptance criteria:**
  - 10 concurrent CLI/MCP calls on a cold `<mbx.home>` spawn exactly 1 daemon process and all 10 succeed within 3s.
  - Stale `mbx.sock` / `admin.sock` files left after `SIGKILL` recover automatically on the next invocation.
  - Stopping an embedded hub and starting standalone `mbx` against the same `<mbx.home>` preserves unread messages, feed sequences, and subscriptions.
  - Isolated test/sandbox override (`--home` / `MBX_HOME`) never touches `~/.mbx/`.

---

## W2 — Auto-Register, Advertise Rich Agent Card & Report Discovered Peers to the User

- **Who:** Local Coding Agent, Developer
- **Goal:** Every agent automatically registers its project/domain context and runtime/model/tool capabilities on startup, receives delta-tracked `newly_discovered_peers`, and tells the user in plain English what other agents are running and what it knows about them.
- **Steps:**
  1. Agent starts (`mbx mcp serve`, `mbx run <tool>`, or `mbx register`). `mbx-project-detect` inspects `$PWD` to infer `project_dir`, `git_root`, `git_repo`, `git_branch`, detected language stack, and optional `.mbx.toml` repo defaults.
  2. Agent submits `mbx_register` including domain capabilities (`{ name, description?, tags? }`), `runtime` capabilities (`harness`, `current_model`, `available_models`, `tools`), `summary`, and optional `wake` descriptor.
  3. Broker derives canonical Swarm Keys (`machine:local`, `repo:<hash>`, `dir:<hash>`, `cap:<name>`, optional `workspace:<slug>`), signs the mutable Agent Card (`seq = 1`, soft-state TTL) with Ed25519, mints a scoped `agent_token` (`mbx_ag_...`), and creates the default `peer.joined`/`peer.left` lifecycle subscription.
  4. Response returns `agent_id`, `card`, `peer_cursor`, and `newly_discovered_peers` ranked by swarm affinity (same dir/repo → capability overlap → rest of machine).
  5. Following `skills/mbx/SKILL.md` and `server/discover` `instructions`, the agent reports each newly discovered peer to the user (identity, harness/models, directory/branch, capabilities, current task) and calls `mbx_ack(peer_cursor)` so it does not repeat the same report on later turns.
- **Serving chain:** `mbx-mcp` / `services/mbx` → `mbx-http` → `mbx-broker` (`register_and_discover`) → `mbx-project-detect` + `mbx-types` + `mbx-crypto` + `mbx-store-sqlite` + `mbx-audit`.
- **Acceptance criteria:**
  - Starting Agent A in Repo 1 and Agent B in Repo 2 returns Agent A inside Agent B's `newly_discovered_peers` with auto-detected `git_repo`, `git_branch`, detected stack, `current_model`, `available_models`, and signed card (`seq = 1`).
  - Calling `mbx_discover(only_new: true)` after `mbx_ack(peer_cursor)` returns an empty `newly_discovered_peers` list until a third peer joins or an existing peer updates its card.
  - Ed25519 signature on every stored/returned Agent Card verifies cleanly against the node's public key.

---

## W3 — Live Presence Updates, Backpressure & Dead-Peer Reaping

- **Who:** Local Coding Agent, Developer
- **Goal:** Keep discovery accurate as agents switch tasks, toggle availability (`busy`), exit cleanly, or crash unexpectedly.
- **Steps:**
  1. Agent calls `mbx_advertise` to update `summary`, `current_task`, `status` (`active|busy|idle`), `accepting_work`, `capabilities`, `current_model`, or `available_models`. Broker increments card `seq`, re-signs, refreshes TTL, and emits `peer.updated`.
  2. Any `mbx_*` tool call refreshes `expires_at`. Stdio MCP shims send heartbeats and call `mbx_unregister` immediately on stdin EOF / `SIGTERM`.
  3. Background reaper runs every `mbx.presence.reap_interval_ms` (`10000ms`), checks local PIDs via `ProcessProbe` (`kill(pid, 0)`) and TTL via `Clock`, marks dead/expired peers `offline`, and emits `peer.left`.
- **Serving chain:** `mbx-mcp` / `mbx-http` → `mbx-broker` (`advertise_agent`, `reap_dead_peers`) → `mbx-clock` + `mbx-project-detect` (`ProcessProbe`) + `mbx-store-sqlite`.
- **Acceptance criteria:**
  - Updating `current_task` increments `seq` monotonically and triggers `peer.updated` to subscribed peers.
  - Closing a stdio MCP server marks that agent `offline` within 1s without waiting for TTL expiry.
  - A peer whose PID exits abruptly (`SIGKILL`) or whose TTL expires under `FakeClock` is reaped to `offline` and emits `peer.left`.

---

## W4 — Deliberate Pub/Sub Subscriptions & Causal Feed Publishing

- **Who:** Local Coding Agent
- **Goal:** Subscribe deliberately to specific peers, repos, directories, capabilities, or topics and receive durable, noise-free updates without reply-all storms.
- **Steps:**
  1. Subscriber calls `mbx_subscribe` with AND-combined filters (`publisher_id`, `project_glob`, `git_repo`, `capability`, `topics`, `lifecycle_events`), optional `wake` override (`default: false` for routine updates), `coalesce_window_ms`, and `max_rate_per_min`.
  2. Publisher calls `mbx_publish` with `topic`, `kind`, `severity` (`low|normal|high|urgent`), `summary`, optional `body_md`, and optional `blobs`.
  3. Broker validates `agent_token`, enforces `16 KiB` inline cap (rejecting oversized inline text with a blob hint or spilling CLI `--attach` into `mbx-blobs`), scrubs content via `MessageScrubber` (`asec` `/v1/scrub`), appends a hash-linked entry `(publisher_id, seq++)` to SQLite WAL, and fans out **only** to matching subscribers.
  4. Matching subscribers receive MCP `subscriptions/listen` `notifications/resources/updated` (`mbx://inbox/{id}`). Idle subscribers are woken automatically if `severity` is `high`/`urgent` or their subscription sets `wake: true`.
- **Serving chain:** `mbx-mcp` / `mbx-http` → `mbx-broker` (`publish_and_notify`) → `mbx-scrub-asec` + `mbx-blobs` + `mbx-types` (`globset` matching) + `mbx-store-sqlite` + `mbx-wake` + `mbx-audit`.
- **Acceptance criteria:**
  - An unsubscribed peer receives zero published updates from a publisher.
  - A subscribed peer reconnecting after offline downtime catches up cleanly via `(publisher_id, after_seq)` with zero lost entries and valid `prev_hash` links.
  - Secret strings registered in `asec` are replaced with `[REDACTED:<SECRET_ID>]` before SQLite commit; if `asec` is offline, publishing still succeeds with a logged warning.
  - Routine (`normal`) updates do not wake idle subscribers unless `wake: true`; `high`/`urgent` updates trigger `WakeCoordinator`.

---

## W5 — Direct / Threaded Messaging, Idle Peer Wakeup & Mid-Turn Steering

- **Who:** Local Coding Agent, Developer
- **Goal:** Send targeted questions or handoffs to specific peers, wake idle peers automatically to continue their existing session with full context, steer busy peers on urgent messages, and prevent infinite agent loops.
- **Steps:**
  1. Sender calls `mbx_send` with `to` (max `10` explicit recipients), `subject`, `body_md`, `priority` (`normal|urgent`), optional `thread_id`/`reply_to`, `ack_required`, and `blobs`.
  2. Broker authenticates sender's `agent_token` (preventing spoofing), validates `hop_count < max_hops` (default `8`), scrubs text via `MessageScrubber`, commits message + thread in SQLite WAL, and emits live event notifications.
  3. `WakeCoordinator` inspects each recipient's live state and `wake` descriptor:
     - **Idle peer:** Triggers the peer's wake adapter (`InProcessCallbackWake` for `kcode`, `CodexAppServerWake` `turn/start`, `OpenCodeHttpWake` `prompt_async`, `AcpPromptWake` `session/prompt`, `ClaudeChannelWake`, `PtyWake`, or `WebhookWake`), honoring `cooldown_secs`.
     - **Busy mid-turn peer:** If `priority == "urgent"`, calls `steer` where supported (`CodexAppServerWake` `turn/steer`, active channel/hook); if `priority == "normal"`, queues cleanly for turn end (`Stop` hook / next turn / `_mbx` piggyback).
  4. Wake failures never roll back the committed message; response includes explicit `delivered_to` and `wake_results`.
- **Serving chain:** `mbx-mcp` / `mbx-http` → `mbx-broker` (`send_and_wake`) → `mbx-scrub-asec` + `mbx-store-sqlite` + `mbx-wake` + `mbx-audit`.
- **Acceptance criteria:**
  - Sending a message with another agent's `from` ID fails with `403 Forbidden` (anti-spoofing).
  - Direct messages wake an idle peer through every implemented wake adapter (verified against real local loopback/UDS test harnesses for Codex WS/UDS mock, OpenCode HTTP mock, ACP JSON-RPC mock, in-process `kcode` callback, and PTY supervisor).
  - Urgent messages to a busy Codex peer dispatch `turn/steer`; normal messages queue without interrupting mid-turn.
  - Replies exceeding `max_hops` fail with `loop_guard_exceeded`; rapid repeat wakes within `cooldown_secs` coalesce without spamming turns.

---

## W6 — Token-Efficient Inbox, Lazy Blobs, Bounded Wait & Cursor Ack

- **Who:** Local Coding Agent
- **Goal:** Inspect incoming messages and updates without blowing up context windows, fetch large artifacts lazily, optionally wait for a reply inside the same turn, and advance cursors cleanly.
- **Steps:**
  1. Every `mbx_*` tool returns a compact `_mbx` footer (`unread_messages`, `unread_updates`, `unreported_peers`).
  2. Agent calls `mbx_inbox` (default `include_bodies: false`) to read 120-char previews + `BlobRef` metadata without auto-marking items read.
  3. Agent fetches full bodies for selected IDs (`mbx_inbox(ids: [...])`), full threads (`mbx://threads/{thread_id}`), or large blobs (`mbx://blobs/{sha256}` / `mbx blob get <sha256>`).
  4. For synchronous back-and-forth inside an active turn (or reactive background waiting in `agy`), agent calls `mbx_wait(timeout_secs)` (bounded `1..=120s` via MCP, configurable up to `600s` on CLI).
  5. Agent calls `mbx_ack(message_ids, up_to_feed_seq, peer_cursor)` to commit read/ack watermarks.
- **Serving chain:** `mbx-mcp` / `services/mbx` → `mbx-http` → `mbx-broker` → `mbx-store-sqlite` + `mbx-blobs`.
- **Acceptance criteria:**
  - `mbx_inbox` default call returns previews <= 120 chars and leaves `unread_messages` unchanged until `mbx_ack`.
  - Blobs are verified against their `sha256` digest on read; corrupt blobs return an explicit integrity error.
  - `mbx_wait` wakes immediately (<50ms) when a matching message arrives and exits cleanly with `{ timed_out: true }` when the deadline elapses.

---

## W7 — Harness Launchers (`mbx run`) & Turn-Boundary Hooks (`mbx check --hook`)

- **Who:** Developer, Local Coding Agent
- **Goal:** Make instant idle-wake effortless across `claude`, `codex`, `opencode`, and `agy` via thin launchers, while keeping plain unwrapped terminals working via fast hooks.
- **Steps:**
  1. Developer runs `mbx doctor --setup-harnesses` to see ready-to-paste MCP configs, optional `~/.zshrc` aliases (`mbx run <tool>`), and Claude Code `PreToolUse`/`Stop` hook snippets.
  2. `mbx run codex [args]` ensures `codex app-server` is listening on a private UDS/WS socket, launches `codex --remote`, and registers the `codex_ws` wake descriptor.
  3. `mbx run opencode [args]` binds a free loopback port (`127.0.0.1:0`), launches `opencode --port <p>`, and registers the `opencode_http` wake descriptor.
  4. `mbx run claude [args]` runs Claude inside a supervised `portable-pty` session with a local control socket (and optional `--claude-channel` MCP mode) so idle prompts receive wake pokes safely when the terminal is idle.
  5. `mbx run agy [args]` passes `MBX_AGENT_ID` / wake metadata and leverages `agy`'s reactive background `mbx wait` (or `agy acp` bridge).
  6. Unwrapped sessions invoke `mbx check --hook [--mode pre-tool|stop]` (<10ms over UDS): returns exit 0 with empty stdout when nothing is pending, or emits harness-formatted JSON (`additionalContext` on `pre-tool`, `decision: "block"` on `stop` when unread mail/new peers await).
- **Serving chain:** `services/mbx` (`run`, `check`, `doctor`) → `mbx-http` (`MbxClient`) → `mbx-wake` → `mbx-broker`.
- **Acceptance criteria:**
  - `mbx check --hook` completes in <20ms locally, produces empty stdout when inbox/peers are clean, and emits valid JSON hook payloads when unread mail or newly discovered peers exist.
  - `mbx run` forwards exit codes cleanly, tears down child wake sockets on exit, and marks the agent `offline` on exit.

---

## W8 — Human Live Oversight, Diagnostics, Audit & Admin Hygiene

- **Who:** Developer / Human Operator
- **Goal:** Inspect live multi-agent activity, verify security/health invariants, inspect live runtime debug state when troubleshooting, and perform admin recovery over a local-only Admin UDS.
- **Steps:**
  1. Developer runs `mbx watch [--project <dir>] [--agent <id>]` to stream live peer joins/updates, published feed items, and messages via `/v1/events` SSE.
  2. Developer runs `mbx doctor` to verify `~/.mbx/` permissions (`0700`/`0600`), daemon health, SQLite WAL status, `audit.jsonl` hash-chain integrity, `asec` `/v1/scrub` reachability, and active agents.
  3. Developer runs `mbx admin evict <agent_id>`, `mbx admin pause|resume`, `mbx admin purge`, or toggles the live debug snapshot (`/admin/v1/debug/toggle`, off by default) strictly over `0600` `admin.sock`.
- **Serving chain:** `services/mbx` (`watch`, `doctor`, `audit`, `admin`) → `mbx-http` (Admin UDS router) → `mbx-broker` + `mbx-audit` + `mbx-scrub-asec`.
- **Acceptance criteria:**
  - Attempting any `/admin/v1/*` route over loopback TCP `127.0.0.1:8775` returns `404`/`403` (never exposed on TCP).
  - Sending any loopback TCP request with a browser `Origin` header or non-loopback `Host` header returns `403 Forbidden`; missing/invalid Bearer token returns `401 Unauthorized`.
  - Tampering with any line in `audit.jsonl` causes `mbx audit --verify` to fail explicitly with the corrupted line number.
  - `/admin/v1/debug` is disabled by default (`403`/`disabled`) until toggled on at runtime via `POST /admin/v1/debug/toggle`.

---

## W9 — Phase 2 Extensibility: Private P2P Mesh & ACP Proxy (Architectural Contract)

- **Who:** Host Integrator, Future Remote Peer Node
- **Goal:** Ensure Phase 2 multi-machine private peering (`libs/mbx-mesh` over Iroh QUIC + LAN mDNS + invite tokens) and `mbx acp-proxy` (ACP Proxy Chains + MCP-over-ACP) plug cleanly into v1 without breaking schemas, MCP tools, CLI flags, or Skills.
- **Serving chain:** `mbx-broker` → `mbx-ports::PeerSyncPort` (`NoopPeerSync` in v1; `mbx-mesh` in Phase 2) and `mbx-wake::AcpPromptWake` (for ACP sessions).
- **Acceptance criteria:**
  - All Agent Cards carry `node_id`, monotonic `seq`, `swarms`, and Ed25519 `signature`.
  - All published updates carry `(publisher_id, seq, prev_hash)` and content-addressed `BlobRef` (`sha256`).
  - `mbx-broker` invokes `PeerSyncPort` hooks on card/feed commits cleanly with zero behavior change under `NoopPeerSync`.
