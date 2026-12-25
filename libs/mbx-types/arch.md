# `mbx-types` Architecture

## Internal Structure

- `src/lib.rs` — re-exports.
- `src/error.rs` — `MbxError`, error codes, validation helpers (`validate_agent_id`, `validate_topic`, `truncate_preview`).
- `src/config.rs` — `MbxConfig` flat dot-namespaced fields, `Default`, validation.
- `src/agent.rs` — `AgentCard`, `DomainCapability`, `DomainCapabilityInput`, `RuntimeCapabilities`, `WakeDescriptor`, `SwarmKey` derivation & affinity scoring.
- `src/subscription.rs` — `Subscription`, `SubscriptionFilter`, `CompiledSubscriptionFilter` over `globset::GlobSet`.
- `src/messaging.rs` — `DirectMessage`, `FeedEvent`, `BlobRef`, `InboxItem`, `InboxPage`, `ThreadView`, `PiggybackMeta`, `DiscoveryDelta`, `LiveEvent`, and RPC request/response DTOs.

## External Dependency Wiring

- `globset` v0.4 compiles topic and `project_glob` patterns into deterministic automata; glob syntax errors fail fast at subscription creation time.
- `schemars` v1 derives JSON Schema 2020-12 directly on DTOs for `mbx-mcp`'s `inputSchema`/`outputSchema`.
- `sha2` + `hex` compute deterministic Swarm Key hashes (`repo:` and `dir:`) without depending on `mbx-crypto`.

## Tradeoffs

- Keeping `MbxConfig` flat and serializable in `mbx-types` lets `mbx-broker`, `mbx-http`, `mbx-wake`, and `services/mbx` all share one typed configuration contract while keeping file/env loading strictly in `mbx-http` / `services/mbx`.
- `DomainCapabilityInput` uses `#[serde(untagged)]` so LLM callers can pass either `["rust", "api-schema"]` or full `{ "name": "api-schema", "description": "..." }` objects seamlessly.
