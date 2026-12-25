# `mbx-crypto` Architecture

## Internal Structure

- `src/lib.rs` — public exports and `CryptoError`.
- `src/keypair.rs` — `NodeKeypair` over `ed25519_dalek::{SigningKey, VerifyingKey, Signature}`, PKCS#8 PEM serialization via `ed25519-dalek` `pkcs8`/`pem` features, and atomic `0600` file persistence.
- `src/tokens.rs` — `sha256_hex`, CSPRNG `generate_token` (`rand::rng()`), `hash_token`, and constant-time XOR-fold token comparisons (`constant_time_token_eq`, `constant_time_str_eq`).

## External Dependency Wiring

- `ed25519-dalek` v3 (`features = ["pkcs8", "pem"]`) matches `kcode/libs/crypto-ed25519` directly and keeps crypto pure Rust.
- `sha2` v0.11 + `hex` v0.4 + `base64` v0.23 (`STANDARD_NO_PAD`) provide deterministic wire encodings.
- `zeroize` v1.8 clears key buffers and temporary PEM strings on drop.

## Tradeoffs

- Hashing both sides before constant-time XOR comparison in `constant_time_str_eq` avoids length-oracle leaks on arbitrary-length tokens at negligible SHA-256 cost.
- `load_or_create` handles concurrent cold-start races cleanly: if `link`/`rename` races with another process creating `node.key`, it reloads the winner's key so one stable `node_id` persists.
