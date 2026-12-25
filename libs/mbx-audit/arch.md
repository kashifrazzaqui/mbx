# `mbx-audit` Architecture

## Internal Structure

Single crate (`src/lib.rs`) using an internal `Mutex<AuditBackend>` enum (`File { path, seq, last_hash }` | `Memory { entries: VecDeque<AuditEntry>, capacity, anchor_hash, seq, last_hash }`):
- Mirrors `~/code/asec/libs/secrets-audit` directly.
- File mode opens with `O_APPEND | O_CREAT` (`0600` on Unix) and flushes after each line write so crashed processes never leave half-flushed entries.
- Deterministic canonical JSON hashing uses a private struct with fixed field order serialized via `serde_json::to_vec`.

## Tradeoffs

- Synchronous serialized `Mutex` around tiny JSONL appends (~5 µs/line) keeps ordering strictly monotonic and avoids async file-handle races.
- Returning `ChainVerification` rather than `Err` for tamper detection lets `mbx doctor` and `mbx audit --verify` surface structured diagnostic reports cleanly.
