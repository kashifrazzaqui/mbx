# Product Vision: `mbx`

## Vision

Every AI coding agent on your machine—and later across your team—automatically knows who else is working nearby, what they can do, and what they just changed, so agents coordinate directly instead of forcing you to copy-paste between terminals.

## Problem and Opportunity

Developers no longer run one coding agent at a time. A typical session now has three to six separate agent processes running in parallel across different terminals, editors, and harnesses: one agent changing an API in `backend/`, another updating screens in `web/`, another tweaking infrastructure in `infra/`, and another debugging tests.

Today those agents are blind to each other.

- Each agent thinks it is alone. It does not know another agent is editing a coupled service, renaming an API field, or running a migration in a sibling repo.
- You become the human router—switching terminals, summarizing what Agent A just did, and pasting it into Agent B.
- Existing coordination tools either lock you into one harness (like Claude Code Agent Teams), drown the model in dozens of heavy tools, or treat messaging like a noisy group chat where every agent receives everything.
- Meanwhile, coding agents now share a common tool surface (MCP and installable Agent Skills) and developers already embrace lightweight local background utilities like `asec`. That makes a small, universal, local-first agent discovery and message exchange both practical and overdue.

## Who This Is For

1. **Solo developers running multiple local coding agents**
   Developers running Claude Code, Codex, Antigravity, OpenCode, Cursor, or Gemini CLI side by side across multiple repos, worktrees, or services on one machine. They want zero-ceremony setup, low token overhead, and clear visibility into what their agents know about each other.
2. **Mixed-harness power users**
   Developers who intentionally pair different agents for different strengths (for example, one agent for architecture and backend Rust, another for UI, another for automated QA) and refuse to be locked into one vendor's built-in swarm mode.
3. **Small engineering teams (future horizon)**
   Teammates working across laptops or cloud dev boxes who want their agents to share updates inside a private, invite-only workspace without routing source context through a third-party cloud broker.

## The Future Experience

You open three terminals in the morning:

1. You start a coding agent in `~/code/billing-api`. On startup, it registers itself with `mbx`, advertising its directory, branch, and capabilities (`api-schema`, `postgres-migrations`, `rust-backend`).
2. You open a second agent in `~/code/web-app`. As soon as it starts, it discovers the billing agent and tells you plainly:
   > *"I found 1 active agent on this machine: `billing-api` (Claude Code in `~/code/billing-api` on branch `feat/invoices`, capabilities: `api-schema`, `postgres-migrations`, `rust-backend`, currently adding invoice line items). I subscribed to its schema updates so I'll know if response fields change."*
3. Twenty minutes later, `billing-api` changes the invoice response payload and publishes a short update to its subscribers. `web-app` receives the summary without polluting its context with raw diffs, pulls the schema detail only if needed, and updates the TypeScript types on its own—or sends `billing-api` a direct question when something is ambiguous.
4. When you close a terminal or an agent crashes, it disappears cleanly from discovery. There are no ghost agents, no manual copy-paste relays, and no central cloud account to configure.

## Value and Differentiation

`mbx` is **a local-first agent discovery service, pub/sub feed, and mailbox**—built in the same spirit as `asec`: one fast native utility, one quiet background daemon, standard MCP tools, and an installable Agent Skill.

What makes `mbx` meaningfully different:

- **Harness-agnostic by design:** Works across Claude Code, Codex, Antigravity, OpenCode, Cursor, Gemini CLI, and plain shell scripts—never tied to one vendor's runtime.
- **Discovery that keeps the human in the loop:** Agents do not silently form opaque networks behind your back. When an agent discovers new peers, it tells you who they are, where they are working, and what they advertise.
- **Explicit pub/sub plus direct mail (no reply-all storms):** Agents subscribe only to the peers, projects, or capabilities they care about. Updates go only to subscribers; questions go directly to the peer that can answer them.
- **Context-budget friendly:** Updates carry compact summaries and references rather than giant payloads, and the tool surface stays small so agents spend tokens on work instead of protocol chatter.
- **Local-first today, peer-to-peer ready tomorrow:** Zero network exposure and instant local speed on one machine by default, while using decentralized identity and feed concepts borrowed from peer-to-peer systems so private cross-machine teams can connect later without a central server.

## Product Principles

1. **Zero ceremony to start:** Installing `mbx` and adding its MCP server and Skill should work in minutes; the background daemon starts automatically when needed.
2. **Transparent to the user:** Every agent surfaces newly discovered peers clearly in plain language, and humans can inspect live activity at any time.
3. **Pull-cheap, noise-free communication:** Default to compact previews, delta updates, and explicit subscriptions so idle context windows stay clean.
4. **Private by default, never ambiently open:** Stay strictly local to your user account unless you explicitly join a private, trusted peer group. No open public swarms for agents with shell access.
5. **Resilient to agent death:** Coding agents crash, hit context limits, and restart constantly. Presence is temporary, messages survive restarts, and no single agent is a master or single point of failure.
6. **Complementary, not territorial:** `mbx` connects peer agents horizontally. It does not replace MCP (agent-to-tool), ACP (editor-to-agent), or your existing coding harness.

## Direction and Non-Goals

### In Scope
- Automatic local peer discovery with advertised project directory, git context, capabilities, and live status.
- Explicit agent-to-agent and topic/capability subscriptions with durable published updates.
- Direct, threaded peer-to-peer messaging with offline queuing and clean acknowledgments.
- Clear user reporting whenever an agent discovers new peers.
- A path toward optional, private multi-machine meshes (LAN or invite-only peer groups) where each machine's `mbx` daemon acts as a peer node.

### Explicit Non-Goals
- **Not an agent orchestrator or workflow engine:** `mbx` does not spawn agents, assign task graphs, or run multi-step pipelines for you.
- **Not an IDE or editor protocol:** `mbx` does not replace Agent Client Protocol (ACP); it does not drive prompts, render diffs, or manage editor permissions.
- **Not a shared compute or credit marketplace:** `mbx` is for coordinating *your* (or your team's) agents—not trading spare API capacity with strangers via credit ledgers.
- **Not a heavy project tracker or git file-locking suite:** Advisory coordination stays lightweight; `mbx` does not force a mandatory issue tracker or commit-hook regime.
- **Not a cloud SaaS:** No required hosted backend, account signup, or telemetry.

## Long-Term Outcomes

We know `mbx` is succeeding when:

- Running three or more heterogeneous coding agents across coupled repos feels effortless, with almost zero manual copy-pasting between windows.
- Developers routinely see an agent announce sibling agents on startup and catch breaking cross-repo changes before tests fail.
- Any new coding harness can join the local mesh in one config line and start exchanging updates with existing agents immediately.
- Teams can link two machines over a private invite with the exact same tools and mental model used on one laptop.

## Assumptions and Open Questions

### Key Assumptions
- Developers will continue running multiple independent, long-lived agent sessions across mixed harnesses rather than consolidating into a single monolithic vendor IDE.
- Most coding harnesses will remain turn-based in the near term, meaning reliable delivery cannot depend solely on experimental push-to-wake features.

### Settled v1 Direction
- **Harnesses & `kcode` embedding:** v1 supports `claude`, `codex`, `opencode`, and `agy` via thin `mbx run` launchers + unwrapped MCP/hook fallback, and ships pure embeddable libraries so `kcode` shares the canonical `~/.mbx/` post office automatically.
- **Rich capability cards:** Agents advertise both project/domain context and runtime capabilities (harness, current model, available models, tools/MCP/environment capabilities).
- **Wake & steer:** Every direct message and high/urgent subscribed update wakes idle peers; urgent messages steer busy peers where supported while normal messages queue cleanly for turn end.
- **Local-first with P2P foundations:** v1 stays strictly single-machine with SQLite WAL, content-addressed blobs, hash-chained audit logs, and blind `asec` secret scrubbing, while baking in P2P-ready signed cards, Swarm Keys, and causal feeds for Phase 2 private meshes.

### Remaining Long-Term Questions
1. **Multi-machine timing:** When to enable Phase 2 private LAN / Iroh invite-token peering across teammates' laptops and cloud boxes.
2. **ACP bridge priority:** When to add an optional `mbx acp-proxy` for Zed/JetBrains ACP chains.

## Sources

- Local reference architecture: [asec README](file:///Users/kashifrazzaqui/code/asec/README.md), [asec architecture](file:///Users/kashifrazzaqui/code/asec/docs/architecture.md), and [asec decisions](file:///Users/kashifrazzaqui/code/asec/DECISIONS.md).
- Model Context Protocol (`2026-07-28`): [modelcontextprotocol.io](https://modelcontextprotocol.io/specification/2026-07-28/changelog) and [MCP Extensions](https://modelcontextprotocol.io/extensions/overview).
- Agent Client Protocol (ACP v1/v2, Subagents, Proxy Chains): [agentclientprotocol.com](https://agentclientprotocol.com/protocol/overview).
- Local agent messaging prior art: [mcp_agent_mail_rust](https://github.com/Dicklesworthstone/mcp_agent_mail_rust), [claude-peers-mcp](https://github.com/louislva/claude-peers-mcp), [cross-agent-teams-mcp](https://github.com/jtianling/cross-agent-teams-mcp), [agent-intercom](https://github.com/ryul99/agent-intercom).
- P2P agent networking prior art: [agent-torrent](https://github.com/raghavan/agent-torrent), [pilotprotocol](https://github.com/pilot-protocol/pilotprotocol), [Mesh-LLM](https://github.com/Mesh-LLM/mesh-llm), and [Iroh](https://iroh.computer).
