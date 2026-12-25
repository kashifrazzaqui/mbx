use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use mbx_types::MbxError;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorBody {
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorEnvelope {
    pub error: ErrorBody,
}

pub struct ApiError(pub MbxError);

impl From<MbxError> for ApiError {
    fn from(value: MbxError) -> Self {
        Self(value)
    }
}

pub fn status_for_error(err: &MbxError) -> StatusCode {
    match err {
        MbxError::NotFound(_) => StatusCode::NOT_FOUND,
        MbxError::Unauthorized(_) => StatusCode::UNAUTHORIZED,
        MbxError::Forbidden(_) => StatusCode::FORBIDDEN,
        MbxError::InvalidInput(_) => StatusCode::BAD_REQUEST,
        MbxError::PayloadTooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
        MbxError::LoopGuardExceeded { .. } => StatusCode::UNPROCESSABLE_ENTITY,
        MbxError::RateLimited(_) => StatusCode::TOO_MANY_REQUESTS,
        MbxError::Paused(_) => StatusCode::SERVICE_UNAVAILABLE,
        MbxError::Conflict(_) => StatusCode::CONFLICT,
        MbxError::IntegrityError(_) | MbxError::StorageError(_) | MbxError::Internal(_) => {
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = status_for_error(&self.0);
        let body = ErrorEnvelope {
            error: ErrorBody {
                code: self.0.code().to_owned(),
                message: self.0.to_string(),
            },
        };
        (status, Json(body)).into_response()
    }
}

pub fn error_from_http(status: StatusCode, body: &[u8]) -> MbxError {
    if let Ok(env) = serde_json::from_slice::<ErrorEnvelope>(body) {
        let msg = env.error.message;
        return match env.error.code.as_str() {
            "not_found" => MbxError::NotFound(msg),
            "unauthorized" => MbxError::Unauthorized(msg),
            "forbidden" => MbxError::Forbidden(msg),
            "invalid_input" => MbxError::InvalidInput(msg),
            "payload_too_large" => {
                let nums = extract_usize_numbers(&msg);
                MbxError::PayloadTooLarge {
                    actual_bytes: nums.first().copied().unwrap_or(0),
                    max_bytes: nums.get(1).copied().unwrap_or(0),
                }
            }
            "loop_guard_exceeded" => {
                let nums = extract_usize_numbers(&msg);
                MbxError::LoopGuardExceeded {
                    hop_count: nums.first().copied().unwrap_or(0) as u32,
                    max_hops: nums.get(1).copied().unwrap_or(0) as u32,
                }
            }
            "rate_limited" => MbxError::RateLimited(msg),
            "paused" => MbxError::Paused(msg),
            "integrity_error" => MbxError::IntegrityError(msg),
            "conflict" => MbxError::Conflict(msg),
            "storage_error" => MbxError::StorageError(msg),
            _ => MbxError::Internal(msg),
        };
    }

    let text = String::from_utf8_lossy(body).trim().to_owned();
    let fallback = if text.is_empty() {
        format!("HTTP {}", status.as_u16())
    } else {
        text
    };
    match status {
        StatusCode::NOT_FOUND => MbxError::NotFound(fallback),
        StatusCode::UNAUTHORIZED => MbxError::Unauthorized(fallback),
        StatusCode::FORBIDDEN => MbxError::Forbidden(fallback),
        StatusCode::BAD_REQUEST => MbxError::InvalidInput(fallback),
        StatusCode::PAYLOAD_TOO_LARGE => MbxError::PayloadTooLarge {
            max_bytes: 0,
            actual_bytes: 0,
        },
        StatusCode::UNPROCESSABLE_ENTITY => MbxError::LoopGuardExceeded {
            hop_count: 0,
            max_hops: 0,
        },
        StatusCode::CONFLICT => MbxError::Conflict(fallback),
        StatusCode::TOO_MANY_REQUESTS => MbxError::RateLimited(fallback),
        StatusCode::SERVICE_UNAVAILABLE => MbxError::Paused(fallback),
        _ => MbxError::Internal(fallback),
    }
}

fn extract_usize_numbers(s: &str) -> Vec<usize> {
    s.split(|c: char| !c.is_ascii_digit())
        .filter(|tok| !tok.is_empty())
        .filter_map(|tok| tok.parse::<usize>().ok())
        .collect()
}
