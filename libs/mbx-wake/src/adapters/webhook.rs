use async_trait::async_trait;
use bytes::Bytes;
use http::{Method, Request, header};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use mbx_ports::WakeTransport;
use mbx_types::{WakeAttemptResult, WakeSignal, WakeStrategy, WakeTarget};
use tokio::net::UnixStream;

use crate::endpoint::{LocalEndpoint, parse_local_endpoint};

/// Sends JSON `WakeSignal` via HTTP POST to a strictly local loopback or `unix://` webhook.
#[derive(Debug, Clone)]
pub struct WebhookWake {
    client: reqwest::Client,
}

impl Default for WebhookWake {
    fn default() -> Self {
        Self::new()
    }
}

impl WebhookWake {
    pub fn new() -> Self {
        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("build loopback reqwest client");
        Self { client }
    }
}

#[async_trait]
impl WakeTransport for WebhookWake {
    fn strategy(&self) -> WakeStrategy {
        WakeStrategy::Webhook
    }

    async fn wake(&self, target: &WakeTarget, signal: &WakeSignal) -> WakeAttemptResult {
        let Some(ref raw_endpoint) = target.wake.endpoint else {
            return WakeAttemptResult::Failed {
                detail: "webhook wake missing endpoint".into(),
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
            LocalEndpoint::LoopbackHttp(url) => {
                let mut req = self.client.post(&url).json(signal);
                if let Some(ref env_name) = target.wake.auth_token_env
                    && !env_name.is_empty()
                    && let Ok(token) = std::env::var(env_name)
                    && !token.is_empty()
                {
                    req = req.bearer_auth(token);
                }
                match req.send().await {
                    Ok(resp) if resp.status().is_success() => WakeAttemptResult::Woken {
                        detail: Some(format!("webhook HTTP {}", resp.status().as_u16())),
                    },
                    Ok(resp) => WakeAttemptResult::Failed {
                        detail: format!("webhook returned HTTP {}", resp.status().as_u16()),
                    },
                    Err(e) => WakeAttemptResult::Failed {
                        detail: format!("webhook request failed: {e}"),
                    },
                }
            }
            LocalEndpoint::Unix(path) => {
                let stream = match UnixStream::connect(&path).await {
                    Ok(s) => s,
                    Err(e) => {
                        return WakeAttemptResult::Failed {
                            detail: format!("unix webhook connect failed: {e}"),
                        };
                    }
                };
                let io = TokioIo::new(stream);
                let (mut sender, conn) = match hyper::client::conn::http1::handshake(io).await {
                    Ok(pair) => pair,
                    Err(e) => {
                        return WakeAttemptResult::Failed {
                            detail: format!("unix webhook handshake failed: {e}"),
                        };
                    }
                };
                let conn_task = tokio::spawn(async move {
                    let _ = conn.await;
                });
                let body = match serde_json::to_vec(signal) {
                    Ok(b) => b,
                    Err(e) => {
                        conn_task.abort();
                        return WakeAttemptResult::Failed {
                            detail: format!("webhook encode failed: {e}"),
                        };
                    }
                };
                let req = match Request::builder()
                    .method(Method::POST)
                    .uri("/wake")
                    .header(header::HOST, "localhost")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Full::new(Bytes::from(body)))
                {
                    Ok(r) => r,
                    Err(e) => {
                        conn_task.abort();
                        return WakeAttemptResult::Failed {
                            detail: format!("webhook build failed: {e}"),
                        };
                    }
                };
                let res = match sender.send_request(req).await {
                    Ok(resp) => {
                        let status = resp.status();
                        let _ = resp.into_body().collect().await;
                        if status.is_success() {
                            WakeAttemptResult::Woken {
                                detail: Some(format!("unix webhook HTTP {}", status.as_u16())),
                            }
                        } else {
                            WakeAttemptResult::Failed {
                                detail: format!("unix webhook returned HTTP {}", status.as_u16()),
                            }
                        }
                    }
                    Err(e) => WakeAttemptResult::Failed {
                        detail: format!("unix webhook request failed: {e}"),
                    },
                };
                conn_task.abort();
                res
            }
            LocalEndpoint::LoopbackWs(_) => WakeAttemptResult::Failed {
                detail: "webhook expects loopback http:// or unix:// endpoint".into(),
            },
        }
    }
}
