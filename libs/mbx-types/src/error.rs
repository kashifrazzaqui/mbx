use thiserror::Error;

/// Canonical typed error returned across `mbx` libraries and services.
#[derive(Debug, Error)]
pub enum MbxError {
    #[error("not found: {0}")]
    NotFound(String),
    #[error("unauthorized: {0}")]
    Unauthorized(String),
    #[error("forbidden: {0}")]
    Forbidden(String),
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error(
        "payload too large: {actual_bytes} bytes exceeds limit of {max_bytes} bytes (attach large content as a blob)"
    )]
    PayloadTooLarge {
        max_bytes: usize,
        actual_bytes: usize,
    },
    #[error("loop guard exceeded: hop_count {hop_count} reached max_hops {max_hops}")]
    LoopGuardExceeded { hop_count: u32, max_hops: u32 },
    #[error("rate limited: {0}")]
    RateLimited(String),
    #[error("broker is paused: {0}")]
    Paused(String),
    #[error("integrity error: {0}")]
    IntegrityError(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("storage error: {0}")]
    StorageError(String),
    #[error("internal error: {0}")]
    Internal(String),
}

impl MbxError {
    /// Stable snake_case machine error code for HTTP/MCP/CLI wire responses.
    pub fn code(&self) -> &'static str {
        match self {
            Self::NotFound(_) => "not_found",
            Self::Unauthorized(_) => "unauthorized",
            Self::Forbidden(_) => "forbidden",
            Self::InvalidInput(_) => "invalid_input",
            Self::PayloadTooLarge { .. } => "payload_too_large",
            Self::LoopGuardExceeded { .. } => "loop_guard_exceeded",
            Self::RateLimited(_) => "rate_limited",
            Self::Paused(_) => "paused",
            Self::IntegrityError(_) => "integrity_error",
            Self::Conflict(_) => "conflict",
            Self::StorageError(_) => "storage_error",
            Self::Internal(_) => "internal",
        }
    }
}

/// Validates an agent ID: 1..=64 ASCII chars `[a-zA-Z0-9._-]`, starting with alphanumeric.
pub fn validate_agent_id(id: &str) -> Result<(), MbxError> {
    if id.is_empty() || id.len() > 64 {
        return Err(MbxError::InvalidInput(
            "agent_id must be 1 to 64 characters".into(),
        ));
    }
    let bytes = id.as_bytes();
    if !bytes[0].is_ascii_alphanumeric() {
        return Err(MbxError::InvalidInput(
            "agent_id must start with an ASCII letter or digit".into(),
        ));
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(MbxError::InvalidInput(
            "agent_id may only contain ASCII letters, digits, '.', '_', and '-'".into(),
        ));
    }
    Ok(())
}

/// Validates a pub/sub topic: 1..=128 ASCII chars `[a-zA-Z0-9._/-]`.
pub fn validate_topic(topic: &str) -> Result<(), MbxError> {
    if topic.is_empty() || topic.len() > 128 {
        return Err(MbxError::InvalidInput(
            "topic must be 1 to 128 characters".into(),
        ));
    }
    if !topic
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'/' | b'-'))
    {
        return Err(MbxError::InvalidInput(
            "topic may only contain ASCII letters, digits, '.', '_', '/', and '-'".into(),
        ));
    }
    Ok(())
}

/// UTF-8 scalar-boundary safe preview truncation.
/// Appends `"..."` when truncated and `max_chars >= 3`. Never panics on multibyte UTF-8.
pub fn truncate_preview(text: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    let char_count = text.chars().count();
    if char_count <= max_chars {
        return text.to_owned();
    }
    if max_chars < 3 {
        return text.chars().take(max_chars).collect();
    }
    let mut out: String = text.chars().take(max_chars - 3).collect();
    out.push_str("...");
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_return_stable_snake_case_error_codes_for_all_variants() {
        assert_eq!(MbxError::NotFound("x".into()).code(), "not_found");
        assert_eq!(MbxError::Unauthorized("x".into()).code(), "unauthorized");
        assert_eq!(MbxError::Forbidden("x".into()).code(), "forbidden");
        assert_eq!(MbxError::InvalidInput("x".into()).code(), "invalid_input");
        assert_eq!(
            MbxError::PayloadTooLarge {
                max_bytes: 16,
                actual_bytes: 32
            }
            .code(),
            "payload_too_large"
        );
        assert_eq!(
            MbxError::LoopGuardExceeded {
                hop_count: 8,
                max_hops: 8
            }
            .code(),
            "loop_guard_exceeded"
        );
        assert_eq!(MbxError::RateLimited("x".into()).code(), "rate_limited");
        assert_eq!(MbxError::Paused("x".into()).code(), "paused");
        assert_eq!(
            MbxError::IntegrityError("x".into()).code(),
            "integrity_error"
        );
        assert_eq!(MbxError::Conflict("x".into()).code(), "conflict");
        assert_eq!(MbxError::StorageError("x".into()).code(), "storage_error");
        assert_eq!(MbxError::Internal("x".into()).code(), "internal");
    }

    #[test]
    fn should_validate_agent_ids_and_topics_strictly() {
        assert!(validate_agent_id("codex-mbx_1.0").is_ok());
        assert!(validate_agent_id("").is_err());
        assert!(validate_agent_id("-leading-dash").is_err());
        assert!(validate_agent_id("bad/slash").is_err());
        assert!(validate_agent_id(&"a".repeat(65)).is_err());

        assert!(validate_topic("schema/v2.breaking_change-1").is_ok());
        assert!(validate_topic("").is_err());
        assert!(validate_topic("has space").is_err());
        assert!(validate_topic(&"t".repeat(129)).is_err());
    }

    #[test]
    fn should_truncate_multibyte_utf8_without_panicking() {
        let emoji = "🚀🔥✨こんにちは世界";
        assert_eq!(truncate_preview(emoji, 0), "");
        assert_eq!(truncate_preview(emoji, 2), "🚀🔥");
        assert_eq!(truncate_preview(emoji, 6), "🚀🔥✨...");
        assert_eq!(truncate_preview(emoji, 20), emoji);
    }
}
