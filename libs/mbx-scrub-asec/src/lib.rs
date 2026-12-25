use std::path::{Path, PathBuf};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use http::{Method, Request, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use mbx_ports::MessageScrubber;
use mbx_types::{ScrubOutcome, ScrubberHealth, ScrubberStatus};
use serde::{Deserialize, Serialize};
use tokio::net::UnixStream;

#[derive(Debug, Clone)]
pub struct AsecScrubberConfig {
    pub asec_home: PathBuf,
    pub timeout_ms: u64,
}

impl Default for AsecScrubberConfig {
    fn default() -> Self {
        Self {
            asec_home: PathBuf::from("~/.agent-secrets"),
            timeout_ms: 200,
        }
    }
}

#[derive(Serialize)]
struct ScrubRequest<'a> {
    text: &'a str,
}

#[derive(Deserialize)]
struct ScrubResponse {
    text: String,
    redacted_count: usize,
}

/// Blind `MessageScrubber` client calling local `asec` `POST /v1/scrub` over UDS.
/// Never touches `~/.secrets` and degrades gracefully if `asec` is absent or stalled.
#[derive(Debug, Clone)]
pub struct AsecScrubber {
    socket_path: PathBuf,
    timeout: Duration,
}

impl AsecScrubber {
    pub fn new(config: AsecScrubberConfig) -> Self {
        let socket_path = config.asec_home.join("run").join("agent.sock");
        Self {
            socket_path,
            timeout: Duration::from_millis(config.timeout_ms.max(1)),
        }
    }

    pub fn with_socket_path(socket_path: PathBuf, timeout: Duration) -> Self {
        Self {
            socket_path,
            timeout: timeout.max(Duration::from_millis(1)),
        }
    }

    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    async fn call_scrub_endpoint(&self, text: &str) -> Result<ScrubResponse, String> {
        if !self.socket_path.exists() {
            return Err(format!(
                "asec socket not found at {}",
                self.socket_path.display()
            ));
        }

        let fut = async {
            let stream = UnixStream::connect(&self.socket_path)
                .await
                .map_err(|e| format!("failed to connect to asec socket: {e}"))?;
            let io = TokioIo::new(stream);
            let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
                .await
                .map_err(|e| format!("asec HTTP handshake failed: {e}"))?;

            let conn_task = tokio::spawn(async move {
                let _ = conn.await;
            });

            let payload = serde_json::to_vec(&ScrubRequest { text })
                .map_err(|e| format!("failed to encode scrub request: {e}"))?;

            let req = Request::builder()
                .method(Method::POST)
                .uri("/v1/scrub")
                .header(header::HOST, "localhost")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(payload)))
                .map_err(|e| format!("failed to build scrub request: {e}"))?;

            let resp = sender
                .send_request(req)
                .await
                .map_err(|e| format!("asec /v1/scrub request failed: {e}"))?;

            let status = resp.status();
            let body_bytes = resp
                .into_body()
                .collect()
                .await
                .map_err(|e| format!("failed to read asec /v1/scrub response: {e}"))?
                .to_bytes();

            conn_task.abort();

            if status == StatusCode::NOT_FOUND {
                return Err(
                    "asec does not support POST /v1/scrub yet — upgrade asec to enable blind scrubbing"
                        .into(),
                );
            }
            if !status.is_success() {
                return Err(format!("asec /v1/scrub returned HTTP {}", status.as_u16()));
            }

            serde_json::from_slice::<ScrubResponse>(&body_bytes)
                .map_err(|e| format!("invalid JSON from asec /v1/scrub: {e}"))
        };

        tokio::time::timeout(self.timeout, fut).await.map_err(|_| {
            format!(
                "asec /v1/scrub timed out after {}ms",
                self.timeout.as_millis()
            )
        })?
    }
}

#[async_trait]
impl MessageScrubber for AsecScrubber {
    async fn scrub(&self, text: &str) -> ScrubOutcome {
        if text.is_empty() {
            return ScrubOutcome {
                text: String::new(),
                redacted_count: 0,
                degraded: false,
                warning: None,
            };
        }

        match self.call_scrub_endpoint(text).await {
            Ok(resp) => ScrubOutcome {
                text: resp.text,
                redacted_count: resp.redacted_count,
                degraded: false,
                warning: None,
            },
            Err(reason) => {
                tracing::warn!(reason = %reason, "asec blind scrub unavailable; degrading to pass-through");
                ScrubOutcome {
                    text: text.to_owned(),
                    redacted_count: 0,
                    degraded: true,
                    warning: Some(reason),
                }
            }
        }
    }

    async fn health(&self) -> ScrubberHealth {
        match self.call_scrub_endpoint("").await {
            Ok(_) => ScrubberHealth {
                status: ScrubberStatus::Healthy,
                detail: format!("asec /v1/scrub reachable at {}", self.socket_path.display()),
            },
            Err(reason) => ScrubberHealth {
                status: ScrubberStatus::Unavailable,
                detail: reason,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyper::Response;
    use hyper::service::service_fn;
    use tempfile::TempDir;
    use tokio::net::UnixListener;

    async fn spawn_mock_asec<F>(sock_path: PathBuf, handler: F) -> tokio::task::JoinHandle<()>
    where
        F: Fn(Bytes) -> (StatusCode, String) + Send + Sync + 'static,
    {
        let listener = UnixListener::bind(&sock_path).unwrap();
        let handler = std::sync::Arc::new(handler);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let io = TokioIo::new(stream);
                let h = handler.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                        let h = h.clone();
                        async move {
                            let bytes = req.into_body().collect().await.unwrap().to_bytes();
                            let (status, body) = h(bytes);
                            Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .status(status)
                                    .header(header::CONTENT_TYPE, "application/json")
                                    .body(Full::new(Bytes::from(body)))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, svc)
                        .await;
                });
            }
        })
    }

    #[tokio::test]
    async fn should_redact_secrets_via_blind_uds_scrub_and_report_healthy() {
        let dir = TempDir::new().unwrap();
        let sock = dir.path().join("agent.sock");
        let server = spawn_mock_asec(sock.clone(), |body| {
            let req: serde_json::Value = serde_json::from_slice(&body).unwrap();
            let text = req["text"].as_str().unwrap_or("");
            if text.contains("sk-live-secret") {
                let scrubbed = text.replace("sk-live-secret", "[REDACTED:OPENAI_API_KEY]");
                (
                    StatusCode::OK,
                    serde_json::json!({ "text": scrubbed, "redacted_count": 1 }).to_string(),
                )
            } else {
                (
                    StatusCode::OK,
                    serde_json::json!({ "text": text, "redacted_count": 0 }).to_string(),
                )
            }
        })
        .await;

        let scrubber = AsecScrubber::with_socket_path(sock, Duration::from_millis(500));
        assert_eq!(scrubber.health().await.status, ScrubberStatus::Healthy);

        let out = scrubber.scrub("Bearer sk-live-secret done").await;
        assert_eq!(out.text, "Bearer [REDACTED:OPENAI_API_KEY] done");
        assert_eq!(out.redacted_count, 1);
        assert!(!out.degraded);
        assert!(out.warning.is_none());

        server.abort();
    }

    #[tokio::test]
    async fn should_degrade_gracefully_when_socket_missing_404_or_stalled_past_timeout() {
        let dir = TempDir::new().unwrap();

        // 1. Missing socket.
        let missing = AsecScrubber::with_socket_path(
            dir.path().join("missing.sock"),
            Duration::from_millis(100),
        );
        let out = missing.scrub("keep my message").await;
        assert_eq!(out.text, "keep my message");
        assert!(out.degraded);
        assert_eq!(missing.health().await.status, ScrubberStatus::Unavailable);

        // 2. Older asec returning 404 on /v1/scrub.
        let sock_404 = dir.path().join("old-asec.sock");
        let srv_404 = spawn_mock_asec(sock_404.clone(), |_| {
            (StatusCode::NOT_FOUND, r#"{"error":"not found"}"#.into())
        })
        .await;
        let old = AsecScrubber::with_socket_path(sock_404, Duration::from_millis(200));
        let out404 = old.scrub("hello").await;
        assert!(out404.degraded);
        assert!(out404.warning.unwrap().contains("upgrade asec"));
        srv_404.abort();

        // 3. Stalled server accepting UDS connection and hanging forever.
        let sock_stall = dir.path().join("stall.sock");
        let listener = UnixListener::bind(&sock_stall).unwrap();
        let stall_srv = tokio::spawn(async move {
            if let Ok((_stream, _)) = listener.accept().await {
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        });
        let stalled = AsecScrubber::with_socket_path(sock_stall, Duration::from_millis(50));
        let start = std::time::Instant::now();
        let out_stall = stalled.scrub("hello timeout").await;
        assert!(start.elapsed() < Duration::from_millis(400));
        assert!(out_stall.degraded);
        assert_eq!(out_stall.text, "hello timeout");
        assert!(out_stall.warning.unwrap().contains("timed out"));
        stall_srv.abort();
    }
}
