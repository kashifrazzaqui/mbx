# `mbx-scrub-asec` Specification

## Purpose

Implements `mbx_ports::MessageScrubber` by delegating text scrubbing blindly to the local `agent-secrets` (`asec`) daemon's `POST /v1/scrub` endpoint over Unix Domain Socket (`<asec_home>/run/agent.sock`). Never reads `~/.secrets` or receives raw secret values; degrades gracefully to pass-through with a structured warning if `asec` is absent, stopped, or slow.

- **Kind:** New client library (`hyper` 1, `hyper-util` 0.1, `tokio`) (Tier 2)
- **Internal dependencies:** `mbx-types`, `mbx-ports`
- **Owned config keys:** Uses `mbx.scrub.asec_home` (default `~/.agent-secrets`) and `mbx.scrub.timeout_ms` (default `200`).

---

## Wire Contract (`asec` `POST /v1/scrub` over UDS)

- **Socket path:** `<asec_home>/run/agent.sock`
- **Request:**
  - Method/Path: `POST /v1/scrub` (HTTP/1.1 over UDS, `Host: localhost`, `Content-Type: application/json`)
  - Body: `{ "text": "<arbitrary UTF-8 string>" }`
- **Expected Success Response (`200 OK`):**
  - Body: `{ "text": "<scrubbed text with [REDACTED:<SECRET_ID>]>", "redacted_count": <usize> }`
- **Health Probe:**
  - `GET /healthz` (or `POST /v1/scrub` with `{"text": ""}`) over `<asec_home>/run/agent.sock` bounded by `timeout_ms`.

---

## Public API

### `asec-scrubber` — Blind UDS Scrubber Client

```rust
#[derive(Debug, Clone)]
pub struct AsecScrubberConfig {
    pub asec_home: PathBuf,
    pub timeout_ms: u64, // default 200
}

pub struct AsecScrubber { /* socket_path: PathBuf, timeout: Duration */ }

impl AsecScrubber {
    pub fn new(config: AsecScrubberConfig) -> Self;
    pub fn with_socket_path(socket_path: PathBuf, timeout: Duration) -> Self;
    pub fn socket_path(&self) -> &Path;
}

// Implements `mbx_ports::MessageScrubber`
```

Behavior of `AsecScrubber::scrub(&self, text: &str) -> ScrubOutcome`:
1. Fast-path: if `text.is_empty()`, returns `ScrubOutcome { text: String::new(), redacted_count: 0, degraded: false, warning: None }` without making a socket call.
2. Connects to `socket_path` and sends `POST /v1/scrub` wrapped in `tokio::time::timeout(self.timeout, ...)`.
3. On `200 OK` with valid JSON response, returns `ScrubOutcome { text: resp.text, redacted_count: resp.redacted_count, degraded: false, warning: None }`.
4. On ANY failure (socket file absent, connection refused, `404` on older `asec` without `/v1/scrub`, `5xx`, invalid JSON, or timeout expiry):
   - Logs a throttled `tracing::warn!` (never logging `text`).
   - Returns `ScrubOutcome { text: text.to_owned(), redacted_count: 0, degraded: true, warning: Some("<concise reason>") }`.

Behavior of `AsecScrubber::health(&self) -> ScrubberHealth`:
- Probes `POST /v1/scrub` with `{"text": ""}` bounded by `self.timeout`.
- Returns `ScrubberStatus::Healthy` on `200 OK`, or `ScrubberStatus::Unavailable` with an actionable hint (e.g., `"asec socket not found"`, `"asec does not support POST /v1/scrub — upgrade asec"`, `"timed out"`).

---

## Contracts & Invariants

1. **Zero secret exposure:** `mbx-scrub-asec` NEVER opens `~/.secrets`, never reads env secrets, and NEVER logs request/response `text` bodies.
2. **Strict bounded latency:** Every call completes within `timeout_ms` (`200ms` default) even if the peer socket accepts a connection and stalls forever.
3. **Graceful degradation:** Unavailability of `asec` NEVER causes `mbx_send` or `mbx_publish` to fail; `degraded: true` and `warning` surface cleanly for audit/doctor visibility.
4. **No external network access:** Connects strictly over local Unix Domain Socket (`tokio::net::UnixStream`).
