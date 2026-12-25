use async_trait::async_trait;
use mbx_ports::WakeTransport;
use mbx_types::{WakeAttemptResult, WakeSignal, WakeStrategy, WakeTarget};

use crate::endpoint::{LocalEndpoint, parse_local_endpoint};

/// Wakes an idle `opencode --port <p>` session via `POST /session/{id}/prompt_async`.
#[derive(Debug, Clone)]
pub struct OpenCodeHttpWake {
    client: reqwest::Client,
}

impl Default for OpenCodeHttpWake {
    fn default() -> Self {
        Self::new()
    }
}

impl OpenCodeHttpWake {
    pub fn new() -> Self {
        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("build loopback reqwest client");
        Self { client }
    }
}

#[async_trait]
impl WakeTransport for OpenCodeHttpWake {
    fn strategy(&self) -> WakeStrategy {
        WakeStrategy::OpenCodeHttp
    }

    async fn wake(&self, target: &WakeTarget, signal: &WakeSignal) -> WakeAttemptResult {
        let Some(ref raw_endpoint) = target.wake.endpoint else {
            return WakeAttemptResult::Failed {
                detail: "opencode_http wake missing endpoint".into(),
            };
        };
        let base = match parse_local_endpoint(raw_endpoint) {
            Ok(LocalEndpoint::LoopbackHttp(base)) => base,
            Ok(_) => {
                return WakeAttemptResult::Failed {
                    detail: "opencode_http expects loopback http:// endpoint".into(),
                };
            }
            Err(err) => {
                return WakeAttemptResult::Failed {
                    detail: err.to_string(),
                };
            }
        };

        let Some(ref session_id) = target.wake.target_id else {
            return WakeAttemptResult::Failed {
                detail: "opencode_http wake missing target_id (session ID)".into(),
            };
        };

        let url = format!(
            "{}/session/{}/prompt_async",
            base.trim_end_matches('/'),
            session_id
        );
        let body = serde_json::json!({
            "parts": [{ "type": "text", "text": signal.prompt }],
        });

        let mut req = self.client.post(&url).json(&body);
        if let Some(ref env_name) = target.wake.auth_token_env
            && !env_name.is_empty()
            && let Ok(token) = std::env::var(env_name)
            && !token.is_empty()
        {
            req = req.bearer_auth(token);
        }

        match req.send().await {
            Ok(resp) if resp.status().is_success() => WakeAttemptResult::Woken {
                detail: Some(format!("opencode HTTP {}", resp.status().as_u16())),
            },
            Ok(resp) => WakeAttemptResult::Failed {
                detail: format!("opencode returned HTTP {}", resp.status().as_u16()),
            },
            Err(err) => WakeAttemptResult::Failed {
                detail: format!("opencode request failed: {err}"),
            },
        }
    }
}
