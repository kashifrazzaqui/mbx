# `mbx-crypto` Specification

## Purpose

Provides pure cryptographic identity, Ed25519 signing/verification, SHA-256 content hashing, random bearer/agent token minting, and constant-time token verification for `mbx`.

- **Kind:** Thin wrapper over `ed25519-dalek` 3, `sha2` 0.11, `zeroize` 1.8, `rand` 0.10, `base64` 0.23, `hex` 0.4 (Tier 0)
- **Internal dependencies:** None
- **Owned config keys:** None

---

## Data Structures

```rust
#[derive(Debug, thiserror::Error)]
pub enum CryptoError {
    InvalidKeyFormat(String),
    InvalidSignature(String),
    VerificationFailed,
    Io(#[from] std::io::Error),
}

pub struct NodeKeypair { /* wraps Zeroizing Ed25519 SigningKey */ }
```

---

## Public API

### `node-keypair` — Ed25519 Keypair Lifecycle & Signing

```rust
impl NodeKeypair {
    /// Generates a fresh Ed25519 keypair from OS CSPRNG.
    pub fn generate() -> Self;

    /// Loads an existing PKCS#8 PEM key at `path`, or generates and atomically
    /// writes a new key (`0600` temp file + rename) if `path` does not exist.
    pub fn load_or_create(path: &Path) -> Result<Self, CryptoError>;

    /// Stable node fingerprint: `"ed25519:<first 16 lowercase hex chars of sha256(pub_bytes)>"`.
    pub fn node_id(&self) -> String;

    /// Standard Base64 (no padding) encoding of the 32-byte Ed25519 verifying key.
    pub fn public_key_b64(&self) -> String;

    /// Signs arbitrary canonical bytes, returning `"ed25519:<base64_no_pad_sig>"`.
    pub fn sign_bytes(&self, payload: &[u8]) -> String;
}
```

### `signature-verify` — Detached Signature Verification

```rust
/// Verifies an `"ed25519:<base64_no_pad_sig>"` signature against `public_key_b64` and `payload`.
pub fn verify_signature(
    public_key_b64: &str,
    payload: &[u8],
    signature: &str,
) -> Result<(), CryptoError>;

/// Derives `"ed25519:<16 hex chars>"` from a Base64-encoded verifying key.
pub fn node_id_from_public_key_b64(public_key_b64: &str) -> Result<String, CryptoError>;
```

### `hashing-and-tokens` — SHA-256 & Constant-Time Tokens

```rust
/// Lowercase 64-char SHA-256 hex digest.
pub fn sha256_hex(bytes: &[u8]) -> String;

/// Generates a 256-bit CSPRNG token formatted as `"{prefix}{64 lowercase hex chars}"`.
pub fn generate_token(prefix: &str) -> String;

/// Loads an existing trimmed bearer token from `path`, or generates and atomically
/// persists a new token (`0600` temp file + rename) if `path` does not exist.
pub fn load_or_create_token(
    path: &Path,
    prefix: &str,
) -> Result<zeroize::Zeroizing<String>, CryptoError>;

/// Computes the SHA-256 hex hash of a bearer/agent token for safe persistence.
pub fn hash_token(token: &str) -> String;

/// Constant-time comparison between a raw presented token and a stored SHA-256 hex hash.
pub fn constant_time_token_eq(presented: &str, expected_hash_hex: &str) -> bool;

/// Constant-time comparison between two raw secret strings (hashed before XOR fold).
pub fn constant_time_str_eq(a: &str, b: &str) -> bool;
```

---

## Contracts & Invariants

1. **Key material hygiene:** Private key bytes and intermediate PEM strings are wrapped in `zeroize::Zeroizing` so secrets are zeroed on drop. `NodeKeypair` MUST NOT implement `Debug` printing raw key bytes.
2. **Atomic `0600` persistence:** `load_or_create` creates parent directories if needed, writes the PKCS#8 PEM to a sibling temporary file with mode `0600`, fsyncs, and atomically renames to `path` (using `create_new` race-safe check if created concurrently).
3. **Strict signature prefix:** `verify_signature` rejects signatures missing the `"ed25519:"` prefix or with invalid Base64/length before calling Ed25519 verification.
4. **No JSON/serde coupling:** `mbx-crypto` signs raw `&[u8]`; callers supply canonical byte encodings.
