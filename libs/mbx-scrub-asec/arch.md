# `mbx-scrub-asec` Architecture

## Internal Structure

- `src/lib.rs` — `AsecScrubberConfig`, `AsecScrubber`, HTTP/1.1-over-UDS `hyper` client helper, and `MessageScrubber` trait impl.

## External Dependency Wiring

- Uses `hyper` 1 (`client::conn::http1`) + `hyper-util` (`TokioIo`) over `tokio::net::UnixStream` — lightweight, zero TLS overhead, and avoids pulling custom UDS patches into `reqwest`.
- Wraps both connect and full HTTP request/body read inside a single outer `tokio::time::timeout(self.timeout, ...)` so slow/stalled sockets cannot exceed the latency budget.

## Tradeoffs

- **Fresh UDS connection per call vs persistent pool:** Local UDS connect latency on macOS/Linux is ~0.1ms and avoids stale-socket bugs when `asec` restarts independently of `mbx`.
- **Probing `POST /v1/scrub` for `health()` instead of only `GET /healthz`:** Detects older `asec` versions that are running (`200 /healthz`) but do not yet expose `/v1/scrub` (`404`), giving `mbx doctor` an exact upgrade message.
