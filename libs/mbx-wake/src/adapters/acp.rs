use async_trait::async_trait;
use mbx_ports::WakeTransport;
use mbx_types::{WakeAttemptResult, WakeSignal, WakeStrategy, WakeTarget};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

use crate::endpoint::{LocalEndpoint, parse_local_endpoint};

const MAX_RPC_LINE_BYTES: usize = 64 * 1024;

/// Sends ACP `session/prompt` over local UDS newline-JSON-RPC or loopback HTTP JSON-RPC.
#[derive(Debug, Clone)]
pub struct AcpPromptWake {
    client: reqwest::Client,
}

impl Default for AcpPromptWake {
    fn default() -> Self {
        Self::new()
    }
}

impl AcpPromptWake {
    pub fn new() -> Self {
        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("build loopback reqwest client");
        Self { client }
    }
}

#[async_trait]
impl WakeTransport for AcpPromptWake {
    fn strategy(&self) -> WakeStrategy {
        WakeStrategy::AcpPrompt
    }

    async fn wake(&self, target: &WakeTarget, signal: &WakeSignal) -> WakeAttemptResult {
        let Some(ref raw_endpoint) = target.wake.endpoint else {
            return WakeAttemptResult::Failed {
                detail: "acp_prompt wake missing endpoint".into(),
            };
        };
        let endpoint = match parse_local_endpoint(raw_endpoint) {
            Ok(e) => e,
            Err(err) => {
                return WakeAttemptResult::Failed {
                    detail: err.to_string(),
                };
            }
        };

        let mut params = serde_json::json!({
            "prompt": [{ "type": "text", "text": signal.prompt }],
        });
        if let Some(ref session_id) = target.wake.target_id {
            params["sessionId"] = serde_json::Value::String(session_id.clone());
        }
        let rpc = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "session/prompt",
            "params": params,
        });

        match endpoint {
            LocalEndpoint::Unix(path) => {
                let stream = match UnixStream::connect(&path).await {
                    Ok(s) => s,
                    Err(e) => {
                        return WakeAttemptResult::Failed {
                            detail: format!("acp unix connect failed: {e}"),
                        };
                    }
                };
                let (reader, mut writer) = stream.into_split();
                let mut line = match serde_json::to_string(&rpc) {
                    Ok(s) => s,
                    Err(e) => {
                        return WakeAttemptResult::Failed {
                            detail: format!("acp encode failed: {e}"),
                        };
                    }
                };
                line.push('\n');
                if let Err(e) = writer.write_all(line.as_bytes()).await {
                    return WakeAttemptResult::Failed {
                        detail: format!("acp unix write failed: {e}"),
                    };
                }
                let _ = writer.flush().await;

                let mut buf = Vec::new();
                let mut br = BufReader::new(reader);
                match tokio::io::AsyncReadExt::take(&mut br, MAX_RPC_LINE_BYTES as u64)
                    .read_until(b'\n', &mut buf)
                    .await
                {
                    Ok(0) => WakeAttemptResult::Failed {
                        detail: "acp unix peer closed without response".into(),
                    },
                    Ok(_) => parse_acp_rpc_reply(&buf),
                    Err(e) => WakeAttemptResult::Failed {
                        detail: format!("acp unix read failed: {e}"),
                    },
                }
            }
            LocalEndpoint::LoopbackHttp(url) => {
                match self.client.post(&url).json(&rpc).send().await {
                    Ok(resp) if resp.status().is_success() => match resp.bytes().await {
                        Ok(bytes) => parse_acp_rpc_reply(&bytes),
                        Err(e) => WakeAttemptResult::Failed {
                            detail: format!("acp http read failed: {e}"),
                        },
                    },
                    Ok(resp) => WakeAttemptResult::Failed {
                        detail: format!("acp http returned {}", resp.status().as_u16()),
                    },
                    Err(e) => WakeAttemptResult::Failed {
                        detail: format!("acp http request failed: {e}"),
                    },
                }
            }
            LocalEndpoint::LoopbackWs(_) => WakeAttemptResult::Failed {
                detail: "acp_prompt expects unix:// or loopback http:// endpoint".into(),
            },
        }
    }
}

fn parse_acp_rpc_reply(bytes: &[u8]) -> WakeAttemptResult {
    match serde_json::from_slice::<serde_json::Value>(bytes) {
        Ok(val) if val.get("error").is_some() => WakeAttemptResult::Failed {
            detail: format!("acp RPC error: {}", val["error"]),
        },
        Ok(_) => WakeAttemptResult::Woken {
            detail: Some("acp session/prompt accepted".into()),
        },
        Err(e) => WakeAttemptResult::Failed {
            detail: format!("invalid acp JSON-RPC reply: {e}"),
        },
    }
}
