use async_trait::async_trait;
use futures::{SinkExt, StreamExt};
use mbx_ports::WakeTransport;
use mbx_types::{WakeAttemptResult, WakeSignal, WakeStrategy, WakeTarget};
use tokio::net::UnixStream;
use tokio_tungstenite::tungstenite::Message;

use crate::endpoint::{LocalEndpoint, parse_local_endpoint};

/// Wakes or steers a local `codex app-server` session via JSON-RPC over WS or UDS.
#[derive(Debug, Default, Clone, Copy)]
pub struct CodexAppServerWake;

impl CodexAppServerWake {
    async fn send_rpc(
        &self,
        target: &WakeTarget,
        signal: &WakeSignal,
        method: &str,
        is_steer: bool,
    ) -> WakeAttemptResult {
        let Some(ref raw_endpoint) = target.wake.endpoint else {
            return WakeAttemptResult::Failed {
                detail: "codex_ws wake missing endpoint".into(),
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
            "input": [{ "type": "text", "text": signal.prompt }],
        });
        if let Some(ref thread_id) = target.wake.target_id {
            params["threadId"] = serde_json::Value::String(thread_id.clone());
        }

        let rpc_req = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params,
        });
        let text_frame = match serde_json::to_string(&rpc_req) {
            Ok(s) => s,
            Err(e) => {
                return WakeAttemptResult::Failed {
                    detail: format!("failed to encode codex RPC: {e}"),
                };
            }
        };

        match endpoint {
            LocalEndpoint::LoopbackWs(url) => {
                let (mut ws, _) = match tokio_tungstenite::connect_async(&url).await {
                    Ok(pair) => pair,
                    Err(e) => {
                        return WakeAttemptResult::Failed {
                            detail: format!("codex ws connect failed: {e}"),
                        };
                    }
                };
                exchange_ws_rpc(&mut ws, text_frame, is_steer).await
            }
            LocalEndpoint::Unix(path) => {
                let stream = match UnixStream::connect(&path).await {
                    Ok(s) => s,
                    Err(e) => {
                        return WakeAttemptResult::Failed {
                            detail: format!("codex unix connect failed: {e}"),
                        };
                    }
                };
                let (mut ws, _) =
                    match tokio_tungstenite::client_async("ws://localhost/", stream).await {
                        Ok(pair) => pair,
                        Err(e) => {
                            return WakeAttemptResult::Failed {
                                detail: format!("codex unix ws handshake failed: {e}"),
                            };
                        }
                    };
                exchange_ws_rpc(&mut ws, text_frame, is_steer).await
            }
            LocalEndpoint::LoopbackHttp(_) => WakeAttemptResult::Failed {
                detail: "codex_ws expects ws:// or unix:// endpoint".into(),
            },
        }
    }
}

async fn exchange_ws_rpc<S>(
    ws: &mut tokio_tungstenite::WebSocketStream<S>,
    text_frame: String,
    is_steer: bool,
) -> WakeAttemptResult
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    if let Err(e) = ws.send(Message::Text(text_frame.into())).await {
        return WakeAttemptResult::Failed {
            detail: format!("codex ws send failed: {e}"),
        };
    }

    while let Some(frame_res) = ws.next().await {
        let frame = match frame_res {
            Ok(f) => f,
            Err(e) => {
                return WakeAttemptResult::Failed {
                    detail: format!("codex ws read failed: {e}"),
                };
            }
        };
        let payload = match frame {
            Message::Text(t) => t.to_string(),
            Message::Binary(b) => String::from_utf8_lossy(&b).into_owned(),
            Message::Ping(_) | Message::Pong(_) => continue,
            Message::Close(_) => {
                return WakeAttemptResult::Failed {
                    detail: "codex ws closed before JSON-RPC response".into(),
                };
            }
            _ => continue,
        };

        let val: serde_json::Value = match serde_json::from_str(&payload) {
            Ok(v) => v,
            Err(_) => continue,
        };
        if val.get("id") != Some(&serde_json::json!(1)) {
            continue;
        }
        let _ = ws.close(None).await;
        if let Some(err) = val.get("error") {
            return WakeAttemptResult::Failed {
                detail: format!("codex RPC error: {err}"),
            };
        }
        return if is_steer {
            WakeAttemptResult::Steered {
                detail: Some("codex turn/steer accepted".into()),
            }
        } else {
            WakeAttemptResult::Woken {
                detail: Some("codex turn/start accepted".into()),
            }
        };
    }

    WakeAttemptResult::Failed {
        detail: "codex ws ended without JSON-RPC response".into(),
    }
}

#[async_trait]
impl WakeTransport for CodexAppServerWake {
    fn strategy(&self) -> WakeStrategy {
        WakeStrategy::CodexWs
    }

    async fn wake(&self, target: &WakeTarget, signal: &WakeSignal) -> WakeAttemptResult {
        self.send_rpc(target, signal, "turn/start", false).await
    }

    async fn steer(&self, target: &WakeTarget, signal: &WakeSignal) -> WakeAttemptResult {
        self.send_rpc(target, signal, "turn/steer", true).await
    }
}
