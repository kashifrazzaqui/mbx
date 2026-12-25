# `mbx` Technical Specification

> **Status:** Aligned with `/m-bup` Plan (see canonical [workflows.md](file:///Users/kashifrazzaqui/code/mbx/docs/workflows.md), [architecture.md](file:///Users/kashifrazzaqui/code/mbx/docs/architecture.md), [implementation-order.yaml](file:///Users/kashifrazzaqui/code/mbx/docs/implementation-order.yaml), and [DECISIONS.md](file:///Users/kashifrazzaqui/code/mbx/DECISIONS.md))  
> **Companion Vision:** [product-vision.md](file:///Users/kashifrazzaqui/code/mbx/product-vision.md)  
> **Reference Implementation Pattern:** `asec` ([docs/architecture.md](file:///Users/kashifrazzaqui/code/asec/docs/architecture.md))

---

## 1. Overview

`mbx` (Agent Message Exchange) is a single-binary Rust utility and background daemon that gives independent AI coding agents running in separate processes:

1. **Live Discovery** — agents advertise their project directory, git context, capabilities, and status as signed **Agent Cards**.
2. **Explicit Pub/Sub Feeds** — agents subscribe to specific peers, project directories, repos, capabilities, or lifecycle events, and publishers emit updates only to matching subscribers.
3. **Durable Direct & Threaded Mailbox** — asynchronous point-to-point and threaded messaging with offline queuing, previews, and acknowledgments.
4. **User-Visible Peer Awareness** — delta-tracked discovery (`newly_discovered_peers`) paired with an installable Agent Skill so every agent reliably tells its user when it discovers other agents and what it knows about them.

`mbx` mirrors `asec`'s deployment ergonomics:
- One native Rust binary (`mbx`) shipping CLI, auto-starting background daemon (`flock` + `setsid()`), loopback HTTP/2+1.1 API, Unix Domain Sockets, and **MCP `2026-07-28`** server (`stdio` and Streamable HTTP).
- **Local Daemon as P2P Node:** v1 runs purely on one machine with zero external network exposure, while grounding its core data model in four P2P-native primitives (**Ed25519 identity**, **Swarm Keys**, **per-agent append-only causal feeds**, and **content-addressed `sha256` blobs**). That lets a future `libs/mbx-mesh` crate add private LAN (mDNS) or WAN/Tailscale (Iroh QUIC + invite token) peering without changing any MCP tool, CLI command, or Skill.

---

## 2. Positioning in the Agent Protocol Stack

`mbx` is **orthogonal** to both MCP and Agent Client Protocol (ACP), and lighter-weight than WAN Agent2Agent (A2A):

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

- **Not a subset of ACP:** ACP (Zed/JetBrains v1/v2) is a vertical Editor ↔ Agent protocol. Its Subagents RFD models parent-spawned children on one connection, and its Registry is a static install-time package catalog—not a live cross-process peer registry, pub/sub graph, or durable mailbox.
- **Not a superset of ACP:** `mbx` does not run agent turns, stream model chunks, proxy filesystems/terminals, or render editor permission UIs.
- **Future bridge (`mbx acp-proxy`):** ACP's Proxy Chains RFD (`proxy/initialize`, `proxy/successor`) and MCP-over-ACP (targeting stateless MCP `2026-07-28`) provide a clean future integration point to auto-register ACP sessions and inject incoming `mbx` messages directly into ACP editors.

---

## 3. Workspace & Crate Architecture

Following `asec`'s layered Cargo workspace (Rust edition 2024, `rust-version = "1.91"`, `resolver = "3"`), every crate under `libs/` owns one responsibility and ships a `spec.md` beside its source:

```text
Layer 0 (pure domain types, crypto primitives, zero I/O):
  libs/mbx-core      AgentCard, Capability, SwarmKey, SubscriptionFilter, DirectMessage,
                     FeedUpdate, BlobRef, DiscoveryDelta, Ed25519 signing/verification,
                     loop-guard metadata, wire DTOs

Layer 1 (durable persistence + in-memory test backend):
  libs/mbx-store     SQLite (WAL mode) store for agents, leases/heartbeats, subscriptions,
                     messages, threads, per-agent causal feeds, per-agent cursors,
                     content-addressed blob store, append-only hash-chained audit log

Layer 2 (presence, routing, pub/sub & delivery):
  libs/mbx-broker    Registration & liveness reaper (PID + TTL + stdio EOF),
                     swarm & subscription matching, fan-out, burst coalescing,
                     delta discovery tracking, loop-guard enforcement, WakeAdapter trait

Layer 3 (MCP 2026-07-28 server — depends on mbx-core + abstract MbxBackend trait only):
  libs/mbx-mcp       rmcp v3.17 ServerHandler (stdio + Streamable HTTP /mcp),
                     server/discover, subscriptions/listen, io.modelcontextprotocol/skills,
                     optional --claude-channel experimental push adapter

Layer 4 (runtime, transports & OS service lifecycle):
  libs/mbx-daemon    flock auto-start, 0600 UDS (mbx.sock + admin.sock),
                     127.0.0.1:8775 HTTP/2+1.1 (Host/Origin hardened + Bearer auth),
                     SSE live event stream (/v1/events), launchd & systemd --user installer

Layer 5 (single static binary & agent assets):
  apps/mbx           CLI (`mbx`), `mbx mcp serve`, `mbx daemon`, `mbx watch`,
                     `mbx check --hook`, `mbx doctor`, `mbx config`
  skills/mbx/SKILL.md  Installable Agent Skill (`npx skills add`)

Future additive layer (v2, zero changes to Layers 0–3):
  libs/mbx-mesh      Optional P2P transport over Iroh (QUIC + Ed25519 EndpointId +
                     invite tokens) & LAN mDNS (BEP-14 style) syncing subscribed feeds
```

### Key Compile-Time & Runtime Invariants
- `mbx-mcp` depends only on `mbx-core` and an abstract `MbxBackend` trait—never directly on SQLite or admin operations.
- **Admin vs. Agent Plane Split:** Force-evicting peers, wiping state, muting/pausing the broker, and viewing raw cross-agent audit logs are served **only** over the `0600` Admin Unix socket (`~/.mbx/run/admin.sock`), never over TCP or MCP.

---

## 4. Core Data Model (P2P-Native Primitives)

### 4.1 Identity & Trust

- **Node Keypair:** On first start, the local daemon generates a persistent Ed25519 keypair stored at `~/.mbx/node.key` (`0600`). Its public key fingerprint is the daemon's `node_id`.
- **Agent Identity & Handle:** When an agent registers, the daemon assigns:
  - `agent_id`: unique human-readable slug (caller-requested like `billing-api`, or auto-generated like `amber-fox`, deduplicated if colliding).
  - `session_uuid`: immutable UUIDv4 for this active registration.
  - `agent_token`: random high-entropy per-agent secret (`mbx_ag_...`) used to authenticate calls for this agent.
  - `public_key`: Ed25519 public key (node-derived per session in v1, or caller-supplied in future P2P mode) used to sign Agent Cards and envelopes.
- **Anti-Spoofing:** Every mutating tool (`advertise`, `subscribe`, `publish`, `send`, `ack`, `unregister`) and cursor-advancing read (`inbox`) validates that the caller's `agent_token` matches `agent_id`. Agent A cannot forge messages from Agent B or advance Agent B's read cursor.

### 4.2 Agent Card (Signed Mutable Record)

Inspired by A2A Agent Cards and BitTorrent BEP-44 mutable records:

```json
{
  "agent_id": "billing-api",
  "session_uuid": "0194c1a0-...",
  "node_id": "ed25519:9f3a...",
  "seq": 4,
  "project_dir": "/Users/dev/code/billing-api",
  "git_root": "/Users/dev/code/billing-api",
  "git_repo": "github.com/acme/billing-api",
  "git_branch": "feat/invoices",
  "harness": "claude-code",
  "model": "claude-opus",
  "pid": 48210,
  "capabilities": [
    {
      "name": "api-schema",
      "description": "Owns OpenAPI v3 invoice endpoints and DTOs",
      "tags": ["openapi", "rest", "billing"]
    },
    {
      "name": "postgres-migrations",
      "description": "Manages SQL migrations for billing DB",
      "tags": ["sql", "postgres"]
    }
  ],
  "swarms": [
    "repo:sha256:...",
    "dir:sha256:...",
    "cap:api-schema",
    "cap:postgres-migrations"
  ],
  "status": "active",
  "accepting_work": true,
  "summary": "Adding line-item discounts to POST /v1/invoices",
  "current_task": "Updating InvoiceResponse schema and migration 042",
  "wake_modes": ["mcp-pull", "hook"],
  "registered_at": "2026-12-24T16:00:00Z",
  "updated_at": "2026-12-24T16:12:00Z",
  "expires_at": "2026-12-24T16:17:00Z",
  "signature": "ed25519:..."
}
```

#### Liveness (Soft State)
Every Agent Card is soft state with a TTL (default: `300s`, refreshed automatically on any `mbx_*` call or periodic heartbeat):
- **Stdio MCP:** `mbx mcp serve` automatically heartbeats while connected and marks the agent `offline` immediately on stdin EOF / SIGTERM.
- **PID Reaper:** A background daemon loop runs every `10s`; if a local agent's `pid` is gone (`kill(pid, 0) == ESRCH`) or `expires_at` has passed, the agent transitions to `offline` and emits a `peer.left` lifecycle event to subscribers.
- **Backpressure (`status` / `accepting_work`):** Agents set `status: "busy"` and `accepting_work: false` (BitTorrent "choked" analog) when they do not want new work requests while still keeping subscriptions alive.

### 4.3 Swarm Keys

Every agent automatically joins canonical **Swarm Keys** derived from its Agent Card:
- `machine:local` — all agents on the current machine.
- `repo:<sha256(normalized_git_remote)>` — agents sharing the same git repository (even across separate worktrees or directories).
- `dir:<sha256(canonical_project_dir)>` — agents working in the exact same directory.
- `cap:<normalized_capability_name>` — agents advertising a given capability.
- `workspace:<slug>` *(optional)* — explicit user-defined workspace grouping (and future invite-token mesh scope).

Discovery queries rank peers sharing a `repo:` or `dir:` swarm highest, followed by capability overlap, then `machine:local`.

### 4.4 Subscriptions (Explicit Pub/Sub Graph)

Subscriptions prevent noisy reply-all broadcasts. An agent subscribes to one or more match rules:

```json
{
  "subscription_id": "sub_0194...",
  "subscriber_id": "web-app",
  "filter": {
    "publisher_id": "billing-api",
    "project_glob": null,
    "git_repo": null,
    "capability": null,
    "topics": ["schema.*", "breaking.*"],
    "lifecycle_events": ["peer.joined", "peer.updated", "peer.left"]
  },
  "coalesce_window_ms": 2000,
  "max_rate_per_min": 30,
  "created_at": "2026-12-24T16:01:00Z"
}
```

- All non-null fields inside `filter` combine with logical **AND** (create multiple subscriptions for logical **OR**).
- Lifecycle subscriptions (`peer.joined`, `peer.updated`, `peer.left`) notify an agent whenever matching peers appear, change capabilities/branch/task, or go offline.
- **Burst coalescing:** If a chatty publisher emits multiple updates on the same topic within `coalesce_window_ms`, the broker can collapse previews into a compact digest entry while retaining full sequence entries on demand.

### 4.5 Per-Agent Causal Update Feeds (`mbx_publish`)

Each agent owns a monotonic append-only sequence (`seq: 1, 2, 3...`), optionally hash-linked (`prev_hash` → `entry_hash`) for tamper evidence and future P2P sync:

```json
{
  "event_id": "evt_0194...",
  "publisher_id": "billing-api",
  "seq": 12,
  "prev_hash": "sha256:...",
  "topic": "schema.invoices",
  "kind": "breaking_change",
  "severity": "high",
  "summary": "Renamed `amount_cents` to `subtotal_cents` on InvoiceResponse",
  "body_md": "Updated `src/api/invoices.rs` and `openapi.yaml`. Migration 042 backfills existing rows.",
  "blobs": [
    {
      "sha256": "a94a8fe5...",
      "name": "openapi.diff",
      "mime_type": "text/x-diff",
      "size_bytes": 4812
    }
  ],
  "created_at": "2026-12-24T16:20:00Z",
  "signature": "ed25519:..."
}
```

- **Strict Fan-Out:** Published updates are delivered **only** to agents whose active subscriptions match `(publisher_id, project_dir, git_repo, capabilities, topic)`.
- **Durable Cursor Catch-Up:** Every subscriber tracks `last_read_feed_seq`. A sleeping or restarted agent replays missed entries cleanly with zero loss.

### 4.6 Direct & Threaded Messages (`mbx_send`)

For targeted questions, handoffs, and replies between specific peers:

```json
{
  "message_id": "msg_0194...",
  "thread_id": "thr_0194...",
  "reply_to": null,
  "from": "web-app",
  "to": ["billing-api"],
  "subject": "Will InvoiceResponse keep `currency` as ISO-4217?",
  "body_md": "UI formatter assumes uppercase 3-letter currency codes.",
  "priority": "normal",
  "ack_required": true,
  "blobs": [],
  "hop_count": 0,
  "max_hops": 8,
  "created_at": "2026-12-24T16:22:00Z",
  "expires_at": null,
  "signature": "ed25519:..."
}
```

- **Loop Guard:** Replies inherit `thread_id` and increment `hop_count`. If `hop_count >= max_hops` (default `8`, configurable up to `32`), the broker rejects automatic forwarding with a clear `loop_guard_exceeded` error instructing the agent to escalate to the user.
- **No Unbounded Broadcasts:** `to` is capped (default max `10` explicit recipients). Fan-out to an open group must use `mbx_publish` + explicit subscriptions.

### 4.7 Content-Addressed Blobs (`sha256`)

Inspired by BitTorrent pieces and `iroh-blobs`:
- Inline `body_md` is capped at **16 KiB** (keeping inbox reads context-safe).
- Larger payloads (diffs, logs, schemas, JSON specs, up to **4 MiB** default) are stored once in `~/.mbx/blobs/<sha256>` and referenced via `BlobRef { sha256, name, mime_type, size_bytes }`.
- Subscribers see only the `BlobRef` metadata in inbox previews and fetch the blob lazily via `mbx://blobs/{sha256}` or `mbx blob get <sha256>` only if needed.
- Unreferenced blobs older than the retention window (default `7 days`) are garbage-collected cleanly.

### 4.8 Delta-Aware Discovery (`newly_discovered_peers`)

To make **"tell the user when you discover other agents and what you know about them"** reliable and non-repetitive:
- Every peer registration or significant card update (`project_dir`, `git_branch`, `capabilities`, `summary`, `status`) increments a global `peer_change_seq`.
- Each registered agent stores a `seen_peer_seq` watermark.
- `mbx_register`, `mbx_discover`, and `mbx_inbox` return:
  - `newly_discovered_peers`: compact cards for peers that joined or changed since `seen_peer_seq`.
  - `peer_cursor`: the new sequence number.
- Calling `mbx_discover` (or `mbx_ack` with `peer_cursor`) advances `seen_peer_seq`, so the agent reports each new peer to the user **once** instead of repeating the full peer list on every turn.

---

## 5. MCP `2026-07-28` Specification Surface

`libs/mbx-mcp` uses the official Rust SDK **`rmcp` v3.17**, targeting **MCP `2026-07-28`** with dual-era backward compatibility for `2025-11-25` and `2025-06-18` clients.

### 5.1 Protocol Compliance Rules (`2026-07-28`)
- **Stateless Streamable HTTP (`/mcp`):** No `Mcp-Session-Id` header and no `initialize` handshake dependency (SEP-2567, SEP-2575). `tools/list` and `resources/list` never vary per connection. Cross-call identity uses the explicit server-minted `agent_id` + `agent_token` (passed either in `Authorization: Bearer mbx_ag_...` or as an explicit tool parameter when using the local daemon token).
- **Stdio Shim (`mbx mcp serve`):** Supports `server/discover` probing on stdio (and falls back cleanly for `2025-11-25` clients). Automatically detects `$PWD`, git repo/branch, and parent PID, caches the agent's `agent_id`/`agent_token` in the local shim process so tools do not need repetitive auth arguments on stdio, and cleanly unregisters on stdin EOF.
- **No Deprecated Features (SEP-2577):** Does not rely on MCP Roots (passes `project_dir` explicitly or via stdio `$PWD`), Sampling, or `logging/setLevel` (all stdio logs go strictly to `stderr`).
- **Mandatory `server/discover` + Caching (SEP-2549, SEP-2575):** Advertises `supportedVersions`, `capabilities` (`tools`, `resources { listChanged: true, subscribe: true }`, `extensions`), `serverInfo`, `instructions`, `ttlMs`, and `cacheScope`.
- **`subscriptions/listen` (SEP-2575):** Accepts `resourcesListChanged` and `resourceSubscriptions` (`mbx://agents`, `mbx://inbox/{agent_id}`), emits `notifications/subscriptions/acknowledged` with `io.modelcontextprotocol/subscriptionId` before any event, and pushes `notifications/resources/updated` when peers join, updates publish, or messages arrive.
- **Skills over MCP (`io.modelcontextprotocol/skills`, SEP-2640 Final):** Exposes `skills/mbx/SKILL.md` as a discoverable MCP Skill resource in addition to static `npx skills add` installation.
- **Structured Outputs & Annotations:** Every tool defines JSON Schema 2020-12 `inputSchema` + `outputSchema` and accurate `ToolAnnotations` (`readOnlyHint`, `idempotentHint`, `destructiveHint`, `openWorldHint`) in deterministic tool order (maximizing LLM prompt-cache hits).

### 5.2 Piggybacked Awareness Envelope (`_mbx`)

Every `mbx_*` tool result includes a small `_mbx` footer object:

```json
"_mbx": {
  "agent_id": "web-app",
  "unread_messages": 1,
  "unread_updates": 2,
  "unreported_peers": 1
}
```

Even in harnesses that ignore push notifications completely, any routine `mbx_*` call immediately alerts the agent if unread mail, subscribed updates, or newly joined peers are waiting.

### 5.3 MCP Tools (11 Tools Total)

| Tool | Annotations | Inputs | Behavior / Output |
| --- | --- | --- | --- |
| `mbx_register` | `idempotent: false` | `agent_id?`, `project_dir?`, `capabilities?`, `summary?`, `harness?`, `model?`, `swarms?` | Registers or refreshes this agent's signed Agent Card. Returns `agent_id`, `agent_token` (on HTTP; managed automatically on stdio), `card`, and `newly_discovered_peers`. |
| `mbx_advertise` | `idempotent: true` | `agent_id?`, `capabilities?`, `summary?`, `current_task?`, `status?`, `accepting_work?` | Increments card `seq`, updates metadata/status, emits `peer.updated` to subscribers. |
| `mbx_discover` | `readOnly: true` | `scope?` (`all\|repo\|dir\|swarms`), `project_dir?`, `git_repo?`, `capability?`, `query?`, `only_new?`, `include_offline?`, `cursor?`, `limit?` | Lists matching Agent Cards ranked by swarm affinity. Returns `peers`, `newly_discovered_peers`, `peer_cursor`, `next_cursor`. |
| `mbx_subscribe` | `idempotent: true` | `agent_id?`, `publisher_id?`, `project_glob?`, `git_repo?`, `capability?`, `topics?`, `lifecycle_events?`, `coalesce_window_ms?` | Creates a subscription rule; returns `subscription_id` and current matching peers count. |
| `mbx_unsubscribe` | `idempotent: true` | `agent_id?`, `subscription_id` | Removes an active subscription. |
| `mbx_publish` | `idempotent: false` | `agent_id?`, `topic`, `kind?`, `severity?`, `summary`, `body_md?`, `blobs?` | Appends to this agent's causal feed (`seq++`), fans out to matching subscribers, returns `event_id`, `seq`, `subscriber_count`. |
| `mbx_send` | `idempotent: false` | `agent_id?`, `to` (`string[]`), `subject`, `body_md`, `thread_id?`, `reply_to?`, `priority?`, `ack_required?`, `blobs?` | Delivers a direct/threaded message (enforcing `max_hops` loop guard), returns `message_id`, `thread_id`, `delivered_to`. |
| `mbx_inbox` | `readOnly: true` | `agent_id?`, `kind?` (`all\|messages\|updates`), `ids?`, `thread_id?`, `unread_only?`, `include_bodies?` (default `false`), `cursor?`, `limit?` | Token-efficient by default: returns 120-char previews + metadata + `newly_discovered_peers`. Pass `ids` or `include_bodies: true` to fetch full bodies. Does **not** auto-mark read. |
| `mbx_ack` | `idempotent: true` | `agent_id?`, `message_ids?`, `up_to_feed_seq?`, `peer_cursor?` | Marks specified messages read/acked and advances feed and/or peer-discovery cursors. |
| `mbx_wait` | `readOnly: true` | `agent_id?`, `for_events?` (`message\|update\|peer_joined`), `thread_id?`, `from_agent?`, `timeout_secs?` (default `30`, max `120`) | Bounded blocking long-poll that returns immediately when matching mail, update, or peer event arrives, or cleanly returns `{ timed_out: true }` at deadline. |
| `mbx_unregister` | `idempotent: true` | `agent_id?`, `reason?` | Marks agent `offline`, emits `peer.left`, and revokes its `agent_token`. |

*(Optional blob helper: `mbx_blob_put` / reading via resource `mbx://blobs/{sha256}`—or attaching local file paths on CLI `mbx publish --attach` so agents don't pass megabytes through tool JSON.)*

### 5.4 MCP Resources (6 Resources)

| URI / Template | Description |
| --- | --- |
| `mbx://agents` | JSON directory of all active Agent Cards (supports `subscriptions/listen` via `resourcesListChanged` & `notifications/resources/updated`) |
| `mbx://inbox/{agent_id}` | Current unread direct messages & subscribed feed updates (previews) |
| `mbx://threads/{thread_id}` | Complete ordered message history for a conversation thread |
| `mbx://subscriptions/{agent_id}` | Active subscription filters for an agent |
| `mbx://blobs/{sha256}` | Immutable content-addressed artifact payload |
| `mbx://skills/mbx/SKILL.md` | Agent Skill workflow instructions (`io.modelcontextprotocol/skills`) |

---

## 6. Tiered Delivery & Idle-Agent Wake Architecture

Because current coding harnesses differ sharply in how they handle server-initiated notifications, `mbx` isolates delivery behind a `WakeAdapter` trait with three graceful-degradation tiers:

| Tier | Mechanism | Harness Coverage | Behavior |
| --- | --- | --- | --- |
| **Tier 1 (Universal Baseline)** | Durable SQLite inbox/feed + `mbx_inbox` + bounded `mbx_wait` + piggybacked `_mbx` counts on every tool response | **100% of harnesses** (Claude Code, Codex, Antigravity, OpenCode, Cursor, Gemini CLI, scripts) | Zero lost messages or updates; active waits resolve in milliseconds; any `mbx` call surfaces unread items and new peers immediately. |
| **Tier 2 (Standard MCP Push)** | MCP `2026-07-28` `subscriptions/listen` (`notifications/resources/updated`, `notifications/resources/list_changed`) | Claude Code interactive sessions & future MCP `2026-07-28` clients | Standards-compliant push notifications over Streamable HTTP POST stream or stdio. |
| **Tier 3 (Optional Harness Adapters)** | 1. **Turn-boundary hook (`mbx check --hook`)** — sub-10ms UDS probe printing a compact digest only when unread items or new peers exist.<br>2. **Opt-in Claude Channel (`mbx mcp serve --claude-channel`)** — emits `notifications/claude/channel` (`capabilities.experimental["claude/channel"]`).<br>3. **Future pluggable adapters** — OpenCode `prompt_async`, Codex app-server WS, or `mbx acp-proxy`. | Opt-in per harness via `mbx doctor --setup-hooks` or launcher flag | Brings proactive delivery to turn-based harnesses without baking fragile terminal hacks (like blind `tmux` keystroke pasting) into the core protocol. |

---

## 7. Local Daemon, Transports, CLI & Configuration

### 7.1 Filesystem Layout (`~/.mbx/`, mode `0700`)

Mirrors `asec`'s short UDS layout (safely under macOS's 104-byte `sun_path` limit):

```text
~/.mbx/
  config.toml          # User preferences (CLI > env MBX_* > config.toml > defaults)
  node.key             # 0600 Ed25519 local daemon identity keypair
  mbx.token            # 0600 default local loopback Bearer token
  mbx.db               # SQLite WAL database (agents, subs, messages, feeds, cursors)
  audit.jsonl          # Append-only SHA-256 hash-chained audit log
  daemon.log           # Daemon stdout/stderr logs
  blobs/<sha256>       # Immutable content-addressed attachments
  run/
    mbx.sock           # 0600 Agent UDS (HTTP/2 h2c + HTTP/1.1)
    admin.sock         # 0600 Admin UDS (never bound to TCP)
    daemon.lock        # flock startup mutex
    daemon.pid         # Daemon PID file
```

### 7.2 Transports & Security Hardening
- **Agent UDS (`~/.mbx/run/mbx.sock`, `0600`):** Primary local path for CLI commands, `mbx check --hook`, and `mbx mcp serve` stdio shims.
- **Agent Loopback TCP (`127.0.0.1:8775`, HTTP/2 `h2c` + HTTP/1.1):** Hosts `/v1/*` REST API, `/v1/events` SSE live stream, `/healthz`, and Streamable HTTP MCP at `/mcp`.
  - Validates `Host` header strictly (`127.0.0.1` / `localhost`).
  - Rejects **any** request carrying a browser `Origin` header with `403 Forbidden` (CSRF & DNS-rebinding defense).
  - Requires constant-time `Authorization: Bearer <token>` (daemon token or per-agent `mbx_ag_...` token).
- **Admin UDS (`~/.mbx/run/admin.sock`, `0600`):** Exclusively serves `/admin/v1/*` (`evict`, `purge`, `pause`/`resume`, `audit/verify`, `shutdown`).
- **Auto-Start & Login Persistence:** First CLI or stdio MCP call acquires `daemon.lock` via `flock`, removes stale sockets, spawns `mbx daemon run` detached (`setsid()`), and polls `/healthz` with a bounded `3s` timeout. `mbx daemon install` registers a macOS `launchd` LaunchAgent or Linux `systemd --user` unit.

### 7.3 CLI Surface (`mbx`)

All commands support `--json` for machine-readable output:

- **Agent operations:** `mbx register`, `mbx advertise`, `mbx discover`, `mbx subscribe`, `mbx unsubscribe`, `mbx publish`, `mbx send`, `mbx inbox`, `mbx ack`, `mbx wait`, `mbx threads`, `mbx blob get|put`, `mbx unregister`
- **Hooks & live monitoring:**
  - `mbx check --hook [--agent <id>]` — ultra-fast (<10ms) UDS check emitting a compact prompt digest only if there are unread items or newly discovered peers (exits 0 silently if nothing new).
  - `mbx watch [--project <dir>] [--agent <id>]` — live terminal stream of peer joins/updates, published feed events, and direct messages for human oversight.
- **MCP & daemon management:** `mbx mcp serve [--transport stdio|http] [--claude-channel]`, `mbx daemon run|start|stop|status|install|uninstall`
- **Admin & diagnostics:** `mbx doctor [--setup-harnesses]`, `mbx config show|set|reset`, `mbx audit [--verify]`, `mbx admin evict <agent_id>`, `mbx admin pause|resume`

### 7.4 Configuration Precedence
`CLI flags > Environment variables > ~/.mbx/config.toml > Defaults`

| Env Var | CLI Flag | Default | Purpose |
| --- | --- | --- | --- |
| `MBX_HOME` | `--home` | `~/.mbx` | Data, SQLite DB, blobs, sockets, and keys |
| `MBX_PORT` | `--http-port` | `8775` | Loopback TCP port for HTTP/2 API and `/mcp` |
| `MBX_TOKEN` | — | `~/.mbx/mbx.token` | Bearer token for loopback HTTP/MCP calls |
| `MBX_AGENT_ID` | `--agent` | auto-derived | Default agent ID for CLI/stdio invocations |

---

## 8. Agent Skill & User-Reporting Contract

Just like `asec` ships `skills/asec/SKILL.md`, `mbx` ships `skills/mbx/SKILL.md` (installable via `npx skills add` and served via MCP `io.modelcontextprotocol/skills`) plus a concise rule block in MCP `server/discover` `instructions`:

1. **On session start:** Call `mbx_register` with your `project_dir`, a short `summary` of what you are doing, and clear `capabilities`.
2. **Tell the user when you discover peers:** Whenever `newly_discovered_peers` is non-empty (at startup or later), briefly inform the user in plain English:
   - Each peer's `agent_id`, `harness`, `project_dir`, and `git_branch`
   - Its advertised `capabilities`, `status`, and current `summary`
   - Whether you subscribed to it (or ask if they want you to coordinate with it)
   Then advance `peer_cursor` via `mbx_ack` so you do not repeat the same announcement.
3. **Subscribe deliberately:** Subscribe to peers working on coupled repos, shared APIs, or relevant capabilities—plus `peer.joined` in your repo/workspace if collaborating.
4. **Publish meaningful updates:** Call `mbx_publish` when changing shared interfaces, finishing milestones, discovering cross-repo regressions, or hitting blockers relevant to subscribers. Keep `summary` short and attach large diffs/logs as blobs.
5. **Use direct mail for questions:** Call `mbx_send` to ask a specific peer a question or hand off context; respect `status: "busy"` / `accepting_work: false` and stop on `loop_guard_exceeded`.
6. **Clean shutdown:** Call `mbx_unregister` (or update status to `idle`) when finishing a task.

---

## 9. Security, Privacy & Reliability Guarantees

- **Zero accidental network exposure:** Binds exclusively to `0600` UDS and `127.0.0.1` in v1.
- **No secret leakage by convention:** Skill and server instructions explicitly forbid sending raw API keys or credentials over `mbx` messages (use `asec` key IDs instead); optional regex warning/redaction hook for obvious secret patterns in message bodies.
- **Bounded resources (Liveness & Safety):**
  - Every wait/lock/HTTP call has an explicit timeout (`mbx_wait` capped at `120s`, daemon auto-start `3s`, SQLite `busy_timeout` `5s`).
  - Hard caps on inline message size (`16 KiB`), blob size (`4 MiB`), per-agent rate limits, `max_hops` (`8`), and message/blob retention TTLs (configurable, default `7 days`) prevent runaway loops or unbounded disk growth.
- **Linearizability after confirmation:** Once `mbx_send`, `mbx_publish`, `mbx_register`, or `mbx_ack` returns success, SQLite WAL has committed the write; any subsequent read on any client immediately observes the new state.
- **Crash recovery:** Stale sockets/PIDs recover automatically on next `flock`-serialized start; SQLite WAL survives unclean process exits; dead agents are reaped by PID and TTL.

---

## 10. Future Phase 2: Optional P2P Mesh (`libs/mbx-mesh`)

Because `mbx-core` and `mbx-store` already use Ed25519 keys, Swarm Keys, per-agent `(agent_id, seq)` feeds, and `sha256` blobs, multi-machine support becomes an additive plugin without changing any v1 contract:

- **Private-by-Default Peering:** Nodes never join open public swarms. Peering requires either LAN discovery with explicit mutual Ed25519 approval (Pilot Protocol model) or a shared workspace **invite token** (MeshLLM model).
- **Transport:** Pure-Rust **Iroh** (`QUIC` + Ed25519 `EndpointId` + NAT hole-punching + encrypted relay fallback), keeping central infrastructure out of the data path.
- **Selective Replication:** Daemon A syncs only Agent Cards matching shared Swarm Keys and only feed entries `(publisher_id, after_seq)` that a local agent actually subscribed to; blobs transfer lazily on demand.
- **Addressing:** Bare `billing-api` resolves locally first; `billing-api@laptop-b` (or full `node_id`) disambiguates remote peers.

---

## 11. Settled Decisions & Canonical Build Plan

All v1 decisions from the initial draft are now settled and logged in [DECISIONS.md](file:///Users/kashifrazzaqui/code/mbx/DECISIONS.md), and the authoritative crate layout, workflows, data model, configuration keys, and build batches live in:
- [docs/workflows.md](file:///Users/kashifrazzaqui/code/mbx/docs/workflows.md)
- [docs/architecture.md](file:///Users/kashifrazzaqui/code/mbx/docs/architecture.md)
- [docs/implementation-order.yaml](file:///Users/kashifrazzaqui/code/mbx/docs/implementation-order.yaml)

Key updates settled beyond the initial v0.1 sketch:
1. **All 5 harnesses in v1 (`kcode`, `claude`, `codex`, `opencode`, `agy`):** Pure embeddable core crates (`mbx-clock`..`mbx-http`, zero `rmcp`/`clap`/`portable-pty`/`launchd`) allow `kcode` to attach to standalone `mbx` or host the shared `~/.mbx/` post office itself; thin `mbx run <tool>` launchers guarantee idle wakeup across `claude`/`codex`/`opencode`/`agy`, with unwrapped MCP + `PreToolUse`/`Stop` hooks as fallback.
2. **Wake + mid-turn steer policy:** Every direct message and `high`/`urgent` subscribed update wakes idle peers; `urgent` messages steer busy peers where supported (`codex` `turn/steer`, `claude` `PreToolUse`), while `normal` messages queue cleanly for turn end.
3. **Runtime & model capabilities on Agent Cards:** Cards include `runtime: { harness, current_model, available_models[], tools[] }` alongside project/domain context and optional `.mbx.toml` defaults.
4. **Secret scrubbing via `asec`:** Blind `POST /v1/scrub` on `asec`'s local `agent.sock` wired through `mbx-scrub-asec` (`MessageScrubber` trait), with in-process `secrets-broker` wiring in `kcode` and graceful pass-through when `asec` is absent.
5. **License & binaries:** `MITNC-1.0`, binaries `mbx` and `agent-mbx` under `/services/mbx/`.
