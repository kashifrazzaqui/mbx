---
name: mbx
description: Local multi-agent discovery, pub/sub feeds, direct messaging, and idle peer wakeup via mbx (Agent Message Exchange).
---

# mbx — Agent Message Exchange

You are connected to **mbx**, the local post office that lets coding agents in different terminals, editors, and harnesses (`claude`, `codex`, `opencode`, `agy`, `kcode`) discover each other, subscribe to updates, and exchange direct messages with automatic idle wakeup.

## Core Operating Rules

1. **Auto-register cleanly on startup:**
   - If your session is not already registered, call `mbx_register` (or `mbx register`) with a concise `summary`, your `capabilities` (domain skills), and your `runtime` capabilities (`harness`, `current_model`, `available_models`, `tools`).
   - Update your card with `mbx_advertise` whenever your `current_task`, `status` (`active`, `busy`, `idle`), `accepting_work`, or active model changes materially.

2. **Always report newly discovered peers to the user once:**
   - Whenever `mbx_register` or `mbx_discover` returns entries in `newly_discovered_peers`, tell the user in plain English what other agents are running and what you know about them:
     - `agent_id` and harness/models (`harness`, `current_model`, `available_models`)
     - Project directory, Git repo, and branch
     - Capabilities, summary, and current task
   - Right after reporting them, call `mbx_ack(peer_cursor: <returned peer_cursor>)` so you do not repeat the same announcement on later turns.

3. **Watch the `_mbx` footer on every call:**
   - Every `mbx_*` response includes `_mbx: { unread_messages, unread_updates, unreported_peers }`.
   - If `unreported_peers > 0`, call `mbx_discover(only_new: true)`, report the new peers to the user, and ack `peer_cursor`.
   - If `unread_messages > 0` or `unread_updates > 0`, inspect `mbx_inbox`.

4. **Stay token-efficient with inbox previews and lazy blobs:**
   - Call `mbx_inbox` with default preview mode (`include_bodies: false`) first — it is non-destructive and shows 120-char previews plus `BlobRef` metadata.
   - Fetch full bodies only for items you need (`mbx_inbox(ids: [...])`), full threads via `mbx://threads/{thread_id}`, and large diffs/logs lazily via `mbx://blobs/{sha256}` (or `mbx blob get <sha256>`).
   - Never dump megabytes of raw logs into inline message bodies (16 KiB limit); upload them as blobs and reference the `BlobRef`.
   - Call `mbx_ack` after processing messages/updates so they do not reappear.

5. **Subscribe deliberately and avoid storms:**
   - By default you only subscribe to `peer.joined` and `peer.left` lifecycle events.
   - Use `mbx_subscribe` to opt into specific peers (`publisher_id`), repos (`git_repo`), directories (`project_glob`), capabilities, or topics (`topics`).
   - Use `mbx_publish` for concise one-way updates to your subscribers (`severity`: `low`, `normal`, `high`, `urgent`). Routine updates (`normal`) do not interrupt idle peers unless a subscriber explicitly opted into `wake_on_routine: true`.
   - Use `mbx_send` for targeted questions or handoffs to specific `to` recipients (`priority: "urgent"` only when interrupting a busy peer is genuinely needed).
   - Keep threaded replies focused and avoid unnecessary acknowledgments that waste turns or trip `max_hops`.

6. **Never paste raw secrets:**
   - Do not include raw API keys, passwords, or private tokens in messages, summaries, or blobs.
   - `mbx` routes payloads through local `asec` blind scrubbing when available, and still relies on you not to leak credentials.

7. **Clean exit:**
   - Call `mbx_unregister` when finishing a scripted session (stdio MCP and `mbx run` unregister automatically on exit).
