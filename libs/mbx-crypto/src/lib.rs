use std::fs::{self, OpenOptions};
use std::io::Write;
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;

use base64::Engine;
use base64::engine::general_purpose::STANDARD_NO_PAD;
use ed25519_dalek::pkcs8::{DecodePrivateKey, EncodePrivateKey, spki::der::pem::LineEnding};
use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use rand::Rng;
use sha2::{Digest, Sha256};
use thiserror::Error;
use zeroize::Zeroizing;

pub const ED25519_SIG_PREFIX: &str = "ed25519:";

#[derive(Debug, Error)]
pub enum CryptoError {
    #[error("invalid key format: {0}")]
    InvalidKeyFormat(String),
    #[error("invalid signature format: {0}")]
    InvalidSignature(String),
    #[error("signature verification failed")]
    VerificationFailed,
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

/// Ed25519 node/agent signing keypair with zeroized secret bytes.
/// Intentionally does not implement `Debug` printing raw key material.
pub struct NodeKeypair {
    secret: Zeroizing<[u8; 32]>,
    verifying: VerifyingKey,
}

impl NodeKeypair {
    /// Generates a fresh Ed25519 keypair from CSPRNG.
    pub fn generate() -> Self {
        let mut bytes = Zeroizing::new([0u8; 32]);
        rand::rng().fill_bytes(&mut *bytes);
        Self::from_secret_bytes(bytes)
    }

    fn from_secret_bytes(secret: Zeroizing<[u8; 32]>) -> Self {
        let signing = SigningKey::from_bytes(&secret);
        let verifying = signing.verifying_key();
        Self { secret, verifying }
    }

    /// Loads an existing PKCS#8 PEM key at `path`, or generates and atomically
    /// persists a new key (`0600` sibling temp file + fsync + rename) if absent.
    pub fn load_or_create(path: &Path) -> Result<Self, CryptoError> {
        if path.exists() {
            return Self::load_from_file(path);
        }

        let generated = Self::generate();
        let signing = SigningKey::from_bytes(&generated.secret);
        let pem = signing
            .to_pkcs8_pem(LineEnding::LF)
            .map_err(|e| CryptoError::InvalidKeyFormat(e.to_string()))?;

        match write_secret_file_if_absent(path, pem.as_bytes())? {
            WriteOutcome::Created => Ok(generated),
            WriteOutcome::AlreadyExisted => Self::load_from_file(path),
        }
    }

    fn load_from_file(path: &Path) -> Result<Self, CryptoError> {
        let pem = Zeroizing::new(fs::read_to_string(path)?);
        let signing = SigningKey::from_pkcs8_pem(&pem)
            .map_err(|e| CryptoError::InvalidKeyFormat(e.to_string()))?;
        let secret = Zeroizing::new(signing.to_bytes());
        Ok(Self::from_secret_bytes(secret))
    }

    /// Stable node fingerprint: `"ed25519:<first 16 lowercase hex chars of sha256(pub_bytes)>"`.
    pub fn node_id(&self) -> String {
        node_id_from_pub_bytes(self.verifying.as_bytes())
    }

    /// Standard Base64 (no padding) encoding of the 32-byte Ed25519 verifying key.
    pub fn public_key_b64(&self) -> String {
        STANDARD_NO_PAD.encode(self.verifying.as_bytes())
    }

    /// Signs arbitrary canonical bytes, returning `"ed25519:<base64_no_pad_sig>"`.
    pub fn sign_bytes(&self, payload: &[u8]) -> String {
        let signing = SigningKey::from_bytes(&self.secret);
        let sig: Signature = signing.sign(payload);
        format!(
            "{ED25519_SIG_PREFIX}{}",
            STANDARD_NO_PAD.encode(sig.to_bytes())
        )
    }
}

fn node_id_from_pub_bytes(pub_bytes: &[u8; 32]) -> String {
    let digest = sha256_hex(pub_bytes);
    format!("{ED25519_SIG_PREFIX}{}", &digest[..16])
}

/// Derives `"ed25519:<16 hex chars>"` from a Base64-encoded verifying key.
pub fn node_id_from_public_key_b64(public_key_b64: &str) -> Result<String, CryptoError> {
    let key = decode_verifying_key(public_key_b64)?;
    Ok(node_id_from_pub_bytes(key.as_bytes()))
}

/// Verifies an `"ed25519:<base64_no_pad_sig>"` signature against `public_key_b64` and `payload`.
pub fn verify_signature(
    public_key_b64: &str,
    payload: &[u8],
    signature: &str,
) -> Result<(), CryptoError> {
    let sig_b64 = signature
        .strip_prefix(ED25519_SIG_PREFIX)
        .ok_or_else(|| CryptoError::InvalidSignature("missing ed25519: prefix".into()))?;
    let sig_bytes = STANDARD_NO_PAD
        .decode(sig_b64)
        .map_err(|e| CryptoError::InvalidSignature(e.to_string()))?;
    let sig_arr: [u8; 64] = sig_bytes.try_into().map_err(|v: Vec<u8>| {
        CryptoError::InvalidSignature(format!("expected 64 signature bytes, got {}", v.len()))
    })?;
    let sig = Signature::from_bytes(&sig_arr);
    let verifying = decode_verifying_key(public_key_b64)?;
    verifying
        .verify(payload, &sig)
        .map_err(|_| CryptoError::VerificationFailed)
}

fn decode_verifying_key(public_key_b64: &str) -> Result<VerifyingKey, CryptoError> {
    let pub_bytes = STANDARD_NO_PAD
        .decode(public_key_b64)
        .map_err(|e| CryptoError::InvalidKeyFormat(e.to_string()))?;
    let pub_arr: [u8; 32] = pub_bytes.try_into().map_err(|v: Vec<u8>| {
        CryptoError::InvalidKeyFormat(format!("expected 32 public key bytes, got {}", v.len()))
    })?;
    VerifyingKey::from_bytes(&pub_arr).map_err(|e| CryptoError::InvalidKeyFormat(e.to_string()))
}

/// Lowercase 64-char SHA-256 hex digest.
pub fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

/// Generates a 256-bit CSPRNG token formatted as `"{prefix}{64 lowercase hex chars}"`.
pub fn generate_token(prefix: &str) -> String {
    let mut raw = Zeroizing::new([0u8; 32]);
    rand::rng().fill_bytes(&mut *raw);
    format!("{prefix}{}", hex::encode(*raw))
}

/// Loads an existing trimmed bearer token from `path`, or generates and atomically
/// persists a new token (`0600` temp file + fsync + rename) if `path` does not exist.
pub fn load_or_create_token(path: &Path, prefix: &str) -> Result<Zeroizing<String>, CryptoError> {
    if path.exists() {
        return read_trimmed_token(path);
    }

    let token = Zeroizing::new(generate_token(prefix));
    let content = Zeroizing::new(format!("{}\n", token.as_str()));
    match write_secret_file_if_absent(path, content.as_bytes())? {
        WriteOutcome::Created => Ok(token),
        WriteOutcome::AlreadyExisted => read_trimmed_token(path),
    }
}

fn read_trimmed_token(path: &Path) -> Result<Zeroizing<String>, CryptoError> {
    let raw = Zeroizing::new(fs::read_to_string(path)?);
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(CryptoError::InvalidKeyFormat("token file is empty".into()));
    }
    Ok(Zeroizing::new(trimmed.to_owned()))
}

/// Computes the SHA-256 hex hash of a bearer/agent token for safe persistence.
pub fn hash_token(token: &str) -> String {
    sha256_hex(token.as_bytes())
}

/// Constant-time comparison between a raw presented token and a stored SHA-256 hex hash.
pub fn constant_time_token_eq(presented: &str, expected_hash_hex: &str) -> bool {
    let presented_hash = hash_token(presented);
    constant_time_bytes_eq(presented_hash.as_bytes(), expected_hash_hex.as_bytes())
}

/// Constant-time comparison between two raw secret strings (hashed before XOR fold).
pub fn constant_time_str_eq(a: &str, b: &str) -> bool {
    let ha = Sha256::digest(a.as_bytes());
    let hb = Sha256::digest(b.as_bytes());
    constant_time_bytes_eq(&ha, &hb) && a.len() == b.len()
}

fn constant_time_bytes_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

enum WriteOutcome {
    Created,
    AlreadyExisted,
}

fn write_secret_file_if_absent(path: &Path, bytes: &[u8]) -> Result<WriteOutcome, CryptoError> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    ensure_private_dir(parent)?;

    let mut suffix = [0u8; 8];
    rand::rng().fill_bytes(&mut suffix);
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("secret");
    let tmp_path = parent.join(format!(".{file_name}.tmp-{}", hex::encode(suffix)));

    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    opts.mode(0o600);

    let mut tmp = opts.open(&tmp_path)?;
    if let Err(err) = tmp.write_all(bytes).and_then(|_| tmp.sync_all()) {
        let _ = fs::remove_file(&tmp_path);
        return Err(err.into());
    }
    drop(tmp);

    // Race-safe atomic placement: hard_link fails with AlreadyExists if `path`
    // was concurrently created, avoiding clobbering another process's key/token.
    match fs::hard_link(&tmp_path, path) {
        Ok(()) => {
            let _ = fs::remove_file(&tmp_path);
            #[cfg(unix)]
            {
                let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
            }
            Ok(WriteOutcome::Created)
        }
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
            let _ = fs::remove_file(&tmp_path);
            Ok(WriteOutcome::AlreadyExisted)
        }
        Err(_) => {
            // Fallback for filesystems without hard links.
            if path.exists() {
                let _ = fs::remove_file(&tmp_path);
                return Ok(WriteOutcome::AlreadyExisted);
            }
            fs::rename(&tmp_path, path)?;
            Ok(WriteOutcome::Created)
        }
    }
}

fn ensure_private_dir(dir: &Path) -> Result<(), std::io::Error> {
    if !dir.exists() {
        fs::create_dir_all(dir)?;
        #[cfg(unix)]
        {
            fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn should_persist_and_reload_ed25519_keypair_with_0600_mode_when_load_or_create_called() {
        let dir = TempDir::new().unwrap();
        let key_path = dir.path().join("nested").join("node.key");

        let kp1 = NodeKeypair::load_or_create(&key_path).unwrap();
        let kp2 = NodeKeypair::load_or_create(&key_path).unwrap();

        assert_eq!(kp1.node_id(), kp2.node_id());
        assert_eq!(kp1.public_key_b64(), kp2.public_key_b64());
        assert!(kp1.node_id().starts_with("ed25519:"));
        assert_eq!(kp1.node_id().len(), "ed25519:".len() + 16);

        let sig1 = kp1.sign_bytes(b"hello mbx");
        let sig2 = kp2.sign_bytes(b"hello mbx");
        assert!(sig1.starts_with("ed25519:"));
        assert_eq!(sig1, sig2);

        #[cfg(unix)]
        {
            let mode = fs::metadata(&key_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
    }

    #[test]
    fn should_mint_persist_and_compare_tokens_in_constant_time() {
        let dir = TempDir::new().unwrap();
        let tok_path = dir.path().join("mbx.token");

        let tok1 = load_or_create_token(&tok_path, "mbx_tok_").unwrap();
        let tok2 = load_or_create_token(&tok_path, "mbx_tok_").unwrap();
        assert_eq!(tok1.as_str(), tok2.as_str());
        assert!(tok1.starts_with("mbx_tok_"));
        assert_eq!(tok1.len(), "mbx_tok_".len() + 64);

        let hashed = hash_token(&tok1);
        assert_eq!(hashed.len(), 64);
        assert!(constant_time_token_eq(&tok1, &hashed));
        assert!(!constant_time_token_eq("mbx_tok_wrong", &hashed));
        assert!(constant_time_str_eq(&tok1, &tok2));
        assert!(!constant_time_str_eq(&tok1, "different"));

        #[cfg(unix)]
        {
            let mode = fs::metadata(&tok_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
    }

    #[test]
    fn should_verify_valid_ed25519_signature_and_derive_matching_node_id() {
        let kp = NodeKeypair::generate();
        let payload = br#"{"agent_id":"codex-mbx","seq":1}"#;
        let sig = kp.sign_bytes(payload);

        verify_signature(&kp.public_key_b64(), payload, &sig).unwrap();
        assert_eq!(
            node_id_from_public_key_b64(&kp.public_key_b64()).unwrap(),
            kp.node_id()
        );
    }

    #[test]
    fn should_reject_tampered_payload_wrong_key_and_missing_prefix() {
        let kp1 = NodeKeypair::generate();
        let kp2 = NodeKeypair::generate();
        let payload = b"canonical payload";
        let sig = kp1.sign_bytes(payload);

        assert!(matches!(
            verify_signature(&kp1.public_key_b64(), b"tampered", &sig),
            Err(CryptoError::VerificationFailed)
        ));
        assert!(matches!(
            verify_signature(&kp2.public_key_b64(), payload, &sig),
            Err(CryptoError::VerificationFailed)
        ));
        assert!(matches!(
            verify_signature(
                &kp1.public_key_b64(),
                payload,
                sig.strip_prefix("ed25519:").unwrap()
            ),
            Err(CryptoError::InvalidSignature(_))
        ));
        assert!(matches!(
            node_id_from_public_key_b64("not-valid-base64!!!"),
            Err(CryptoError::InvalidKeyFormat(_))
        ));
    }
}
