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
                dispatch_over_ws(&mut ws, target, signal, method, is_steer).await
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
                dispatch_over_ws(&mut ws, target, signal, method, is_steer).await
            }
            LocalEndpoint::LoopbackHttp(_) => WakeAttemptResult::Failed {
                detail: "codex_ws expects ws:// or unix:// endpoint".into(),
            },
        }
    }
}

async fn dispatch_over_ws<S>(
    ws: &mut tokio_tungstenite::WebSocketStream<S>,
    target: &WakeTarget,
    signal: &WakeSignal,
    method: &str,
    is_steer: bool,
) -> WakeAttemptResult
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let mut next_id: u64 = 1;

    // When `target_id` is explicitly known, send the turn RPC directly first (keeping
    // lightweight mocks and pre-initialized bridges fast); if the server demands an
    // `initialize` handshake or `target_id` is omitted (as in `mbx run codex`), run
    // `initialize` + `thread/list` (or `thread/start`) to discover the active threadId.
    if let Some(ref tid) = target.wake.target_id
        && !tid.is_empty()
    {
        let params = serde_json::json!({
            "threadId": tid,
            "input": [{ "type": "text", "text": signal.prompt }],
        });
        match rpc_call(ws, &mut next_id, method, params.clone()).await {
            Ok(_) => {
                let _ = ws.close(None).await;
                return success_outcome(is_steer);
            }
            Err(err) if err.to_ascii_lowercase().contains("initializ") => {
                if let Err(init_err) = codex_initialize(ws, &mut next_id).await {
                    let _ = ws.close(None).await;
                    return WakeAttemptResult::Failed { detail: init_err };
                }
                let res = rpc_call(ws, &mut next_id, method, params).await;
                let _ = ws.close(None).await;
                return match res {
                    Ok(_) => success_outcome(is_steer),
                    Err(e) => WakeAttemptResult::Failed { detail: e },
                };
            }
            Err(err) => {
                let _ = ws.close(None).await;
                return WakeAttemptResult::Failed { detail: err };
            }
        }
    }

    if let Err(init_err) = codex_initialize(ws, &mut next_id).await {
        let _ = ws.close(None).await;
        return WakeAttemptResult::Failed { detail: init_err };
    }

    let thread_id = match discover_or_start_thread(ws, &mut next_id).await {
        Ok(id) => id,
        Err(err) => {
            let _ = ws.close(None).await;
            return WakeAttemptResult::Failed { detail: err };
        }
    };

    // Codex `turn/steer` requires `expectedTurnId`; `turn/start` also appends input
    // to an active turn when no explicit `expectedTurnId` is known.
    let params = serde_json::json!({
        "threadId": thread_id,
        "input": [{ "type": "text", "text": signal.prompt }],
    });
    let res = rpc_call(ws, &mut next_id, "turn/start", params).await;
    let _ = ws.close(None).await;
    match res {
        Ok(_) => success_outcome(is_steer),
        Err(detail) => WakeAttemptResult::Failed { detail },
    }
}

fn success_outcome(is_steer: bool) -> WakeAttemptResult {
    if is_steer {
        WakeAttemptResult::Steered {
            detail: Some("codex turn/steer accepted".into()),
        }
    } else {
        WakeAttemptResult::Woken {
            detail: Some("codex turn/start accepted".into()),
        }
    }
}

async fn codex_initialize<S>(
    ws: &mut tokio_tungstenite::WebSocketStream<S>,
    next_id: &mut u64,
) -> Result<(), String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let params = serde_json::json!({
        "clientInfo": {
            "name": "mbx",
            "version": env!("CARGO_PKG_VERSION"),
        }
    });
    rpc_call(ws, next_id, "initialize", params).await?;
    let notif = serde_json::json!({
        "jsonrpc": "2.0",
        "method": "initialized",
        "params": {},
    });
    ws.send(Message::Text(notif.to_string().into()))
        .await
        .map_err(|e| format!("codex ws initialized notification failed: {e}"))?;
    Ok(())
}

async fn discover_or_start_thread<S>(
    ws: &mut tokio_tungstenite::WebSocketStream<S>,
    next_id: &mut u64,
) -> Result<String, String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    if let Ok(list_res) = rpc_call(
        ws,
        next_id,
        "thread/list",
        serde_json::json!({ "limit": 1, "sortKey": "updated_at" }),
    )
    .await
        && let Some(id) = extract_thread_id(&list_res)
    {
        return Ok(id);
    }

    let start_res = rpc_call(ws, next_id, "thread/start", serde_json::json!({})).await?;
    extract_thread_id(&start_res)
        .ok_or_else(|| "codex thread/start response missing thread id".to_owned())
}

fn extract_thread_id(val: &serde_json::Value) -> Option<String> {
    val.get("thread")
        .and_then(|t| t.get("id"))
        .and_then(|v| v.as_str())
        .or_else(|| val.get("id").and_then(|v| v.as_str()))
        .or_else(|| {
            val.get("data")
                .or_else(|| val.get("threads"))
                .and_then(|v| v.as_array())
                .and_then(|arr| arr.first())
                .and_then(|first| first.get("id"))
                .and_then(|v| v.as_str())
        })
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

async fn rpc_call<S>(
    ws: &mut tokio_tungstenite::WebSocketStream<S>,
    next_id: &mut u64,
    method: &str,
    params: serde_json::Value,
) -> Result<serde_json::Value, String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let req_id = *next_id;
    *next_id += 1;
    let rpc_req = serde_json::json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "method": method,
        "params": params,
    });
    let text_frame =
        serde_json::to_string(&rpc_req).map_err(|e| format!("failed to encode codex RPC: {e}"))?;
    ws.send(Message::Text(text_frame.into()))
        .await
        .map_err(|e| format!("codex ws send failed: {e}"))?;

    while let Some(frame_res) = ws.next().await {
        let frame = frame_res.map_err(|e| format!("codex ws read failed: {e}"))?;
        let payload = match frame {
            Message::Text(t) => t.to_string(),
            Message::Binary(b) => String::from_utf8_lossy(&b).into_owned(),
            Message::Ping(_) | Message::Pong(_) => continue,
            Message::Close(_) => {
                return Err("codex ws closed before JSON-RPC response".into());
            }
            _ => continue,
        };
        let Ok(val) = serde_json::from_str::<serde_json::Value>(&payload) else {
            continue;
        };
        if val.get("id") != Some(&serde_json::json!(req_id)) {
            continue;
        }
        if let Some(err) = val.get("error") {
            return Err(format!("codex RPC error: {err}"));
        }
        return Ok(val
            .get("result")
            .cloned()
            .unwrap_or(serde_json::Value::Null));
    }

    Err("codex ws ended without JSON-RPC response".into())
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
