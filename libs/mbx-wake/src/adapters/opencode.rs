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

        let auth_token = target
            .wake
            .auth_token_env
            .as_deref()
            .filter(|s| !s.is_empty())
            .and_then(|env_name| std::env::var(env_name).ok())
            .filter(|t| !t.is_empty());

        let base_trimmed = base.trim_end_matches('/');
        let session_id = match target.wake.target_id.as_deref().filter(|s| !s.is_empty()) {
            Some(id) => id.to_owned(),
            None => {
                match discover_or_create_session(&self.client, base_trimmed, auth_token.as_deref())
                    .await
                {
                    Ok(id) => id,
                    Err(detail) => return WakeAttemptResult::Failed { detail },
                }
            }
        };

        let url = format!("{base_trimmed}/session/{session_id}/prompt_async");
        let body = serde_json::json!({
            "parts": [{ "type": "text", "text": signal.prompt }],
        });

        let mut req = self.client.post(&url).json(&body);
        if let Some(ref token) = auth_token {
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

async fn discover_or_create_session(
    client: &reqwest::Client,
    base: &str,
    auth_token: Option<&str>,
) -> Result<String, String> {
    let list_url = format!("{base}/session");
    let mut list_req = client.get(&list_url);
    if let Some(tok) = auth_token {
        list_req = list_req.bearer_auth(tok);
    }
    if let Ok(resp) = list_req.send().await
        && resp.status().is_success()
        && let Ok(val) = resp.json::<serde_json::Value>().await
        && let Some(id) = pick_latest_session_id(&val)
    {
        return Ok(id);
    }

    let mut create_req = client.post(&list_url).json(&serde_json::json!({}));
    if let Some(tok) = auth_token {
        create_req = create_req.bearer_auth(tok);
    }
    let resp = create_req
        .send()
        .await
        .map_err(|e| format!("opencode session discovery/create failed: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!(
            "opencode session create returned HTTP {}",
            resp.status().as_u16()
        ));
    }
    let val = resp
        .json::<serde_json::Value>()
        .await
        .map_err(|e| format!("invalid JSON from opencode POST /session: {e}"))?;
    val.get("id")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| "opencode POST /session response missing id".to_owned())
}

fn pick_latest_session_id(val: &serde_json::Value) -> Option<String> {
    let arr = val
        .as_array()
        .or_else(|| val.get("sessions").and_then(|v| v.as_array()))
        .or_else(|| val.get("data").and_then(|v| v.as_array()))?;
    arr.iter()
        .filter_map(|item| {
            let id = item.get("id")?.as_str().filter(|s| !s.is_empty())?;
            let updated = item
                .get("time")
                .and_then(|t| t.get("updated"))
                .and_then(|v| v.as_i64())
                .or_else(|| item.get("updatedAt").and_then(|v| v.as_i64()))
                .unwrap_or(0);
            Some((updated, id))
        })
        .max_by_key(|(updated, _)| *updated)
        .map(|(_, id)| id.to_owned())
}
