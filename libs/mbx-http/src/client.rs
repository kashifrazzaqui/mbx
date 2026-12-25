use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use http::{Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use mbx_audit::{AuditEntry, AuditFilter, ChainVerification};
use mbx_ports::{MbxAdminBackend, MbxBackend};
use mbx_types::{
    AckRequest, AckResponse, AdminStatusResponse, AdvertiseRequest, AdvertiseResponse, AgentAuth,
    BlobRef, DebugSnapshot, DiscoverRequest, DiscoverResponse, HealthResponse, InboxPage,
    InboxRequest, LiveEvent, MbxError, PiggybackMeta, PublishRequest, PublishResponse, PurgeResult,
    RegisterRequest, RegisterResponse, SendRequest, SendResponse, SubscribeRequest,
    SubscribeResponse, Subscription, ThreadSummary, ThreadView, WaitRequest, WaitResponse,
};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::net::{TcpStream, UnixStream};
use tokio::sync::{broadcast, mpsc};
use zeroize::Zeroizing;

use crate::admin_routes::{DebugToggleResponse, EvictResponse};
use crate::agent_routes::HEADER_BLOB_NAME;
use crate::error::error_from_http;
use crate::middleware::{HEADER_AGENT_ID, HEADER_AGENT_TOKEN};

#[derive(Clone)]
enum ClientTransport {
    Uds {
        socket_path: PathBuf,
    },
    Http {
        addr: String,
        host_header: String,
        base_path: String,
        bearer_token: Arc<Zeroizing<String>>,
    },
}

/// Typed Agent client implementing `MbxBackend` over `0600` UDS (`mbx.sock`) or
/// hardened loopback HTTP (`127.0.0.1:<port>` + Bearer token), plus SSE live streaming.
#[derive(Clone)]
pub struct MbxClient {
    transport: ClientTransport,
    timeout: Duration,
    live_tx: broadcast::Sender<LiveEvent>,
    sse_started: Arc<AtomicBool>,
}

impl MbxClient {
    pub fn connect_uds(socket_path: impl Into<PathBuf>, timeout: Duration) -> Self {
        let (live_tx, _) = broadcast::channel(256);
        Self {
            transport: ClientTransport::Uds {
                socket_path: socket_path.into(),
            },
            timeout: timeout.max(Duration::from_millis(1)),
            live_tx,
            sse_started: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn connect_http(
        base_url: impl Into<String>,
        bearer_token: String,
        timeout: Duration,
    ) -> Self {
        let raw = base_url.into();
        let trimmed = raw.trim().trim_end_matches('/');
        let without_scheme = trimmed
            .strip_prefix("http://")
            .or_else(|| trimmed.strip_prefix("https://"))
            .unwrap_or(trimmed);
        let (authority, base_path) = match without_scheme.find('/') {
            Some(idx) => (&without_scheme[..idx], without_scheme[idx..].to_owned()),
            None => (without_scheme, String::new()),
        };
        let addr = if authority.contains(':') {
            authority.to_owned()
        } else {
            format!("{authority}:80")
        };
        let (live_tx, _) = broadcast::channel(256);
        Self {
            transport: ClientTransport::Http {
                addr,
                host_header: authority.to_owned(),
                base_path,
                bearer_token: Arc::new(Zeroizing::new(bearer_token)),
            },
            timeout: timeout.max(Duration::from_millis(1)),
            live_tx,
            sse_started: Arc::new(AtomicBool::new(false)),
        }
    }

    pub async fn probe_health(&self, timeout: Duration) -> Result<HealthResponse, MbxError> {
        self.request_json_with_timeout::<(), HealthResponse>(
            Method::GET,
            "/healthz",
            None,
            None,
            timeout.max(Duration::from_millis(1)),
        )
        .await
    }

    /// Opens a live SSE stream (`GET /v1/events`) yielding parsed `LiveEvent` frames.
    pub async fn watch_events(
        &self,
        project: Option<&str>,
        agent: Option<&str>,
        topic: Option<&str>,
    ) -> Result<mpsc::Receiver<LiveEvent>, MbxError> {
        let mut params = Vec::new();
        if let Some(p) = project
            && !p.is_empty()
        {
            params.push(format!("project={}", encode_query_component(p)));
        }
        if let Some(a) = agent
            && !a.is_empty()
        {
            params.push(format!("agent={}", encode_query_component(a)));
        }
        if let Some(t) = topic
            && !t.is_empty()
        {
            params.push(format!("topic={}", encode_query_component(t)));
        }
        let path = if params.is_empty() {
            "/v1/events".to_owned()
        } else {
            format!("/v1/events?{}", params.join("&"))
        };

        let (resp, conn_task) = send_raw_request(
            &self.transport,
            Method::GET,
            &path,
            None,
            Vec::new(),
            Bytes::new(),
            self.timeout,
        )
        .await?;

        let status = resp.status();
        if !status.is_success() {
            let body = collect_body_bytes(resp, self.timeout).await?;
            conn_task.abort();
            return Err(error_from_http(status, &body));
        }

        let (tx, rx) = mpsc::channel(256);
        tokio::spawn(async move {
            let mut body = resp.into_body();
            let mut parser = SseLineParser::default();
            while let Some(frame_res) = body.frame().await {
                let Ok(frame) = frame_res else {
                    break;
                };
                let Some(data) = frame.data_ref() else {
                    continue;
                };
                for ev in parser.push(data) {
                    if tx.send(ev).await.is_err() {
                        conn_task.abort();
                        return;
                    }
                }
            }
            conn_task.abort();
        });

        Ok(rx)
    }

    async fn request_json<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        auth: Option<&AgentAuth>,
        body: Option<&Req>,
    ) -> Result<Resp, MbxError> {
        self.request_json_with_timeout(method, path, auth, body, self.timeout)
            .await
    }

    async fn request_json_with_timeout<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        auth: Option<&AgentAuth>,
        body: Option<&Req>,
        timeout: Duration,
    ) -> Result<Resp, MbxError> {
        let mut extra_headers = Vec::new();
        let payload = if let Some(req_body) = body {
            extra_headers.push((header::CONTENT_TYPE.as_str(), "application/json".to_owned()));
            Bytes::from(
                serde_json::to_vec(req_body)
                    .map_err(|e| MbxError::Internal(format!("JSON encode failed: {e}")))?,
            )
        } else {
            Bytes::new()
        };

        let (status, bytes) = execute_request(
            &self.transport,
            method,
            path,
            auth,
            extra_headers,
            payload,
            timeout,
        )
        .await?;
        if !status.is_success() {
            return Err(error_from_http(status, &bytes));
        }
        serde_json::from_slice(&bytes)
            .map_err(|e| MbxError::Internal(format!("invalid JSON response from {path}: {e}")))
    }
}

#[async_trait]
impl MbxBackend for MbxClient {
    async fn register_and_discover(
        &self,
        req: RegisterRequest,
    ) -> Result<RegisterResponse, MbxError> {
        self.request_json(Method::POST, "/v1/agents/register", None, Some(&req))
            .await
    }

    async fn advertise_agent(
        &self,
        auth: &AgentAuth,
        req: AdvertiseRequest,
    ) -> Result<AdvertiseResponse, MbxError> {
        let path = format!("/v1/agents/{}/card", encode_query_component(&auth.agent_id));
        self.request_json(Method::PUT, &path, Some(auth), Some(&req))
            .await
    }

    async fn discover_peers(
        &self,
        auth: Option<&AgentAuth>,
        req: DiscoverRequest,
    ) -> Result<DiscoverResponse, MbxError> {
        let mut params = Vec::new();
        if req.only_new {
            params.push("only_new=true".to_owned());
        }
        if req.include_offline {
            params.push("include_offline=true".to_owned());
        }
        if let Some(ref v) = req.capability {
            params.push(format!("capability={}", encode_query_component(v)));
        }
        if let Some(ref v) = req.model {
            params.push(format!("model={}", encode_query_component(v)));
        }
        if let Some(ref v) = req.harness {
            params.push(format!("harness={}", encode_query_component(v)));
        }
        if let Some(ref v) = req.git_repo {
            params.push(format!("git_repo={}", encode_query_component(v)));
        }
        if let Some(ref v) = req.project_glob {
            params.push(format!("project_glob={}", encode_query_component(v)));
        }
        let path = if params.is_empty() {
            "/v1/agents".to_owned()
        } else {
            format!("/v1/agents?{}", params.join("&"))
        };
        self.request_json::<(), _>(Method::GET, &path, auth, None)
            .await
    }

    async fn subscribe(
        &self,
        auth: &AgentAuth,
        req: SubscribeRequest,
    ) -> Result<SubscribeResponse, MbxError> {
        self.request_json(Method::POST, "/v1/subscriptions", Some(auth), Some(&req))
            .await
    }

    async fn unsubscribe(
        &self,
        auth: &AgentAuth,
        subscription_id: &str,
    ) -> Result<PiggybackMeta, MbxError> {
        let path = format!(
            "/v1/subscriptions/{}",
            encode_query_component(subscription_id)
        );
        self.request_json::<(), _>(Method::DELETE, &path, Some(auth), None)
            .await
    }

    async fn list_subscriptions(&self, auth: &AgentAuth) -> Result<Vec<Subscription>, MbxError> {
        self.request_json::<(), _>(Method::GET, "/v1/subscriptions", Some(auth), None)
            .await
    }

    async fn publish_and_notify(
        &self,
        auth: &AgentAuth,
        req: PublishRequest,
    ) -> Result<PublishResponse, MbxError> {
        self.request_json(Method::POST, "/v1/publish", Some(auth), Some(&req))
            .await
    }

    async fn send_and_wake(
        &self,
        auth: &AgentAuth,
        req: SendRequest,
    ) -> Result<SendResponse, MbxError> {
        self.request_json(Method::POST, "/v1/messages", Some(auth), Some(&req))
            .await
    }

    async fn read_inbox(&self, auth: &AgentAuth, req: InboxRequest) -> Result<InboxPage, MbxError> {
        let mut params = Vec::new();
        if req.include_read {
            params.push("include_read=true".to_owned());
        }
        if req.include_bodies {
            params.push("include_bodies=true".to_owned());
        }
        if let Some(ref ids) = req.ids
            && !ids.is_empty()
        {
            params.push(format!("ids={}", encode_query_component(&ids.join(","))));
        }
        if let Some(limit) = req.limit {
            params.push(format!("limit={limit}"));
        }
        let path = if params.is_empty() {
            "/v1/inbox".to_owned()
        } else {
            format!("/v1/inbox?{}", params.join("&"))
        };
        self.request_json::<(), _>(Method::GET, &path, Some(auth), None)
            .await
    }

    async fn read_thread(
        &self,
        auth: Option<&AgentAuth>,
        thread_id: &str,
    ) -> Result<ThreadView, MbxError> {
        let path = format!("/v1/threads/{}", encode_query_component(thread_id));
        self.request_json::<(), _>(Method::GET, &path, auth, None)
            .await
    }

    async fn list_threads(&self, limit: usize) -> Result<Vec<ThreadSummary>, MbxError> {
        let path = format!("/v1/threads?limit={limit}");
        self.request_json::<(), _>(Method::GET, &path, None, None)
            .await
    }

    async fn ack(&self, auth: &AgentAuth, req: AckRequest) -> Result<AckResponse, MbxError> {
        self.request_json(Method::POST, "/v1/ack", Some(auth), Some(&req))
            .await
    }

    async fn wait_for_events(
        &self,
        auth: &AgentAuth,
        req: WaitRequest,
    ) -> Result<WaitResponse, MbxError> {
        let wait_timeout = self
            .timeout
            .max(Duration::from_secs(req.timeout_secs.saturating_add(5)));
        self.request_json_with_timeout(
            Method::POST,
            "/v1/wait",
            Some(auth),
            Some(&req),
            wait_timeout,
        )
        .await
    }

    async fn put_blob(
        &self,
        auth: &AgentAuth,
        name: String,
        mime_type: String,
        bytes: Vec<u8>,
    ) -> Result<BlobRef, MbxError> {
        let extra = vec![
            (HEADER_BLOB_NAME, name),
            (header::CONTENT_TYPE.as_str(), mime_type),
        ];
        let (status, resp_bytes) = execute_request(
            &self.transport,
            Method::POST,
            "/v1/blobs",
            Some(auth),
            extra,
            Bytes::from(bytes),
            self.timeout,
        )
        .await?;
        if !status.is_success() {
            return Err(error_from_http(status, &resp_bytes));
        }
        serde_json::from_slice(&resp_bytes)
            .map_err(|e| MbxError::Internal(format!("invalid JSON from /v1/blobs: {e}")))
    }

    async fn get_blob(&self, auth: Option<&AgentAuth>, sha256: &str) -> Result<Vec<u8>, MbxError> {
        let path = format!("/v1/blobs/{}", encode_query_component(sha256));
        let (status, resp_bytes) = execute_request(
            &self.transport,
            Method::GET,
            &path,
            auth,
            Vec::new(),
            Bytes::new(),
            self.timeout,
        )
        .await?;
        if !status.is_success() {
            return Err(error_from_http(status, &resp_bytes));
        }
        Ok(resp_bytes.to_vec())
    }

    async fn unregister_agent(
        &self,
        auth: &AgentAuth,
        reason: Option<String>,
    ) -> Result<(), MbxError> {
        let mut path = format!("/v1/agents/{}", encode_query_component(&auth.agent_id));
        if let Some(ref r) = reason {
            path.push_str(&format!("?reason={}", encode_query_component(r)));
        }
        let (status, resp_bytes) = execute_request(
            &self.transport,
            Method::DELETE,
            &path,
            Some(auth),
            Vec::new(),
            Bytes::new(),
            self.timeout,
        )
        .await?;
        if !status.is_success() {
            return Err(error_from_http(status, &resp_bytes));
        }
        Ok(())
    }

    fn subscribe_live_events(&self) -> broadcast::Receiver<LiveEvent> {
        let rx = self.live_tx.subscribe();
        if self
            .sse_started
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let client = self.clone();
                handle.spawn(async move {
                    let mut backoff = Duration::from_millis(200);
                    while client.live_tx.receiver_count() > 0 {
                        match client.watch_events(None, None, None).await {
                            Ok(mut stream_rx) => {
                                backoff = Duration::from_millis(200);
                                while let Some(ev) = stream_rx.recv().await {
                                    if client.live_tx.receiver_count() == 0 {
                                        break;
                                    }
                                    let _ = client.live_tx.send(ev);
                                }
                            }
                            Err(_) => {
                                tokio::time::sleep(backoff).await;
                                backoff = (backoff * 2).min(Duration::from_secs(2));
                            }
                        }
                    }
                    client.sse_started.store(false, Ordering::SeqCst);
                });
            } else {
                self.sse_started.store(false, Ordering::SeqCst);
            }
        }
        rx
    }

    async fn health(&self) -> Result<HealthResponse, MbxError> {
        self.probe_health(self.timeout).await
    }
}

/// Strict UDS-only Admin client targeting `<mbx.home>/run/admin.sock`.
#[derive(Clone)]
pub struct MbxAdminClient {
    transport: ClientTransport,
    timeout: Duration,
}

impl MbxAdminClient {
    pub fn connect_uds(admin_socket_path: impl Into<PathBuf>, timeout: Duration) -> Self {
        Self {
            transport: ClientTransport::Uds {
                socket_path: admin_socket_path.into(),
            },
            timeout: timeout.max(Duration::from_millis(1)),
        }
    }

    pub fn socket_path(&self) -> Option<&Path> {
        match &self.transport {
            ClientTransport::Uds { socket_path } => Some(socket_path.as_path()),
            ClientTransport::Http { .. } => None,
        }
    }

    pub async fn request_shutdown(&self) -> Result<(), MbxError> {
        let (status, bytes) = execute_request(
            &self.transport,
            Method::POST,
            "/admin/v1/shutdown",
            None,
            Vec::new(),
            Bytes::new(),
            self.timeout,
        )
        .await?;
        if !status.is_success() {
            return Err(error_from_http(status, &bytes));
        }
        Ok(())
    }

    async fn request_json<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<&Req>,
    ) -> Result<Resp, MbxError> {
        let mut extra = Vec::new();
        let payload = if let Some(req) = body {
            extra.push((header::CONTENT_TYPE.as_str(), "application/json".to_owned()));
            Bytes::from(
                serde_json::to_vec(req)
                    .map_err(|e| MbxError::Internal(format!("JSON encode failed: {e}")))?,
            )
        } else {
            Bytes::new()
        };

        let (status, bytes) = execute_request(
            &self.transport,
            method,
            path,
            None,
            extra,
            payload,
            self.timeout,
        )
        .await?;
        if !status.is_success() {
            return Err(error_from_http(status, &bytes));
        }
        serde_json::from_slice(&bytes)
            .map_err(|e| MbxError::Internal(format!("invalid JSON response from {path}: {e}")))
    }
}

#[async_trait]
impl MbxAdminBackend for MbxAdminClient {
    async fn admin_status(&self) -> Result<AdminStatusResponse, MbxError> {
        self.request_json::<(), _>(Method::GET, "/admin/v1/status", None)
            .await
    }

    async fn evict_agent(&self, agent_id: &str, reason: Option<String>) -> Result<bool, MbxError> {
        let path = format!(
            "/admin/v1/agents/{}/evict",
            encode_query_component(agent_id)
        );
        let body = serde_json::json!({ "reason": reason });
        let resp: EvictResponse = self.request_json(Method::POST, &path, Some(&body)).await?;
        Ok(resp.evicted)
    }

    async fn pause(&self, reason: Option<String>) -> Result<AdminStatusResponse, MbxError> {
        let body = serde_json::json!({ "reason": reason });
        self.request_json(Method::POST, "/admin/v1/pause", Some(&body))
            .await
    }

    async fn resume(&self) -> Result<AdminStatusResponse, MbxError> {
        self.request_json::<(), _>(Method::POST, "/admin/v1/resume", None)
            .await
    }

    async fn purge_expired(&self) -> Result<PurgeResult, MbxError> {
        self.request_json::<(), _>(Method::POST, "/admin/v1/purge", None)
            .await
    }

    async fn recent_audit(&self, filter: &AuditFilter) -> Result<Vec<AuditEntry>, MbxError> {
        let mut params = Vec::new();
        if let Some(limit) = filter.limit {
            params.push(format!("limit={limit}"));
        }
        if let Some(ref actor) = filter.actor {
            params.push(format!("actor={}", encode_query_component(actor)));
        }
        if let Some(action) = filter.action {
            let encoded = serde_json::to_string(&action)
                .map(|s| s.trim_matches('"').to_owned())
                .unwrap_or_default();
            if !encoded.is_empty() {
                params.push(format!("action={}", encode_query_component(&encoded)));
            }
        }
        if filter.denied_only {
            params.push("denied_only=true".to_owned());
        }
        let path = if params.is_empty() {
            "/admin/v1/audit".to_owned()
        } else {
            format!("/admin/v1/audit?{}", params.join("&"))
        };
        self.request_json::<(), _>(Method::GET, &path, None).await
    }

    async fn verify_audit(&self) -> Result<ChainVerification, MbxError> {
        self.request_json::<(), _>(Method::GET, "/admin/v1/audit/verify", None)
            .await
    }

    async fn debug_snapshot(&self) -> Result<DebugSnapshot, MbxError> {
        self.request_json::<(), _>(Method::GET, "/admin/v1/debug", None)
            .await
    }

    async fn set_debug_enabled(&self, enabled: bool) -> Result<bool, MbxError> {
        let body = serde_json::json!({ "enabled": enabled });
        let resp: DebugToggleResponse = self
            .request_json(Method::POST, "/admin/v1/debug/toggle", Some(&body))
            .await?;
        Ok(resp.debug_enabled)
    }
}

async fn send_raw_request(
    transport: &ClientTransport,
    method: Method,
    path: &str,
    auth: Option<&AgentAuth>,
    extra_headers: Vec<(&str, String)>,
    body: Bytes,
    timeout: Duration,
) -> Result<(Response<Incoming>, tokio::task::JoinHandle<()>), MbxError> {
    tokio::time::timeout(timeout, async {
        let (mut sender, conn_task, host_header, full_path, bearer) = match transport {
            ClientTransport::Uds { socket_path } => {
                let stream = UnixStream::connect(socket_path).await.map_err(|e| {
                    MbxError::Internal(format!(
                        "failed to connect to UDS {}: {e}",
                        socket_path.display()
                    ))
                })?;
                let (sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
                    .await
                    .map_err(|e| MbxError::Internal(format!("UDS HTTP handshake failed: {e}")))?;
                let task = tokio::spawn(async move {
                    let _ = conn.await;
                });
                (sender, task, "localhost".to_owned(), path.to_owned(), None)
            }
            ClientTransport::Http {
                addr,
                host_header,
                base_path,
                bearer_token,
            } => {
                let stream = TcpStream::connect(addr)
                    .await
                    .map_err(|e| MbxError::Internal(format!("failed to connect to {addr}: {e}")))?;
                let _ = stream.set_nodelay(true);
                let (sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
                    .await
                    .map_err(|e| MbxError::Internal(format!("HTTP handshake failed: {e}")))?;
                let task = tokio::spawn(async move {
                    let _ = conn.await;
                });
                let full_path = if base_path.is_empty() {
                    path.to_owned()
                } else {
                    format!("{base_path}{path}")
                };
                (
                    sender,
                    task,
                    host_header.clone(),
                    full_path,
                    Some(bearer_token.as_str().to_owned()),
                )
            }
        };

        let mut req_builder = Request::builder()
            .method(method)
            .uri(full_path)
            .header(header::HOST, host_header);

        if let Some(tok) = bearer {
            req_builder = req_builder.header(header::AUTHORIZATION, format!("Bearer {tok}"));
        }
        if let Some(a) = auth {
            req_builder = req_builder
                .header(HEADER_AGENT_ID, &a.agent_id)
                .header(HEADER_AGENT_TOKEN, &a.agent_token);
        }
        for (name, val) in extra_headers {
            req_builder = req_builder.header(name, val);
        }

        let req = req_builder
            .body(Full::new(body))
            .map_err(|e| MbxError::Internal(format!("failed to build HTTP request: {e}")))?;

        let resp = sender.send_request(req).await.map_err(|e| {
            conn_task.abort();
            MbxError::Internal(format!("HTTP request failed: {e}"))
        })?;
        Ok((resp, conn_task))
    })
    .await
    .map_err(|_| {
        MbxError::Internal(format!(
            "mbx request timed out after {}ms",
            timeout.as_millis()
        ))
    })?
}

async fn collect_body_bytes(
    resp: Response<Incoming>,
    timeout: Duration,
) -> Result<Bytes, MbxError> {
    tokio::time::timeout(timeout, async {
        resp.into_body()
            .collect()
            .await
            .map(|c| c.to_bytes())
            .map_err(|e| MbxError::Internal(format!("failed to read HTTP response body: {e}")))
    })
    .await
    .map_err(|_| MbxError::Internal("timed out reading HTTP response body".into()))?
}

async fn execute_request(
    transport: &ClientTransport,
    method: Method,
    path: &str,
    auth: Option<&AgentAuth>,
    extra_headers: Vec<(&str, String)>,
    body: Bytes,
    timeout: Duration,
) -> Result<(StatusCode, Bytes), MbxError> {
    let (resp, conn_task) =
        send_raw_request(transport, method, path, auth, extra_headers, body, timeout).await?;
    let status = resp.status();
    let bytes = collect_body_bytes(resp, timeout).await;
    conn_task.abort();
    Ok((status, bytes?))
}

fn encode_query_component(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            _ => {
                out.push_str(&format!("%{:02X}", byte));
            }
        }
    }
    out
}

#[derive(Default)]
struct SseLineParser {
    buf: String,
    event_name: Option<String>,
    data_lines: Vec<String>,
}

impl SseLineParser {
    fn push(&mut self, chunk: &[u8]) -> Vec<LiveEvent> {
        self.buf.push_str(&String::from_utf8_lossy(chunk));
        let mut out = Vec::new();
        while let Some(pos) = self.buf.find('\n') {
            let line = self.buf[..pos].trim_end_matches('\r').to_owned();
            self.buf.drain(..=pos);
            if line.is_empty() {
                if let Some(ev) = self.flush_event() {
                    out.push(ev);
                }
            } else if line.starts_with(':') {
                continue;
            } else if let Some(rest) = line.strip_prefix("event:") {
                self.event_name = Some(rest.trim().to_owned());
            } else if let Some(rest) = line.strip_prefix("data:") {
                self.data_lines
                    .push(rest.strip_prefix(' ').unwrap_or(rest).to_owned());
            }
        }
        out
    }

    fn flush_event(&mut self) -> Option<LiveEvent> {
        let name = self.event_name.take();
        if self.data_lines.is_empty() {
            return None;
        }
        let payload = self.data_lines.join("\n");
        self.data_lines.clear();
        if name.as_deref() == Some("resync") {
            return None;
        }
        serde_json::from_str::<LiveEvent>(&payload).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mbx_audit::AuditLog;
    use mbx_blobs::MemoryBlobStore;
    use mbx_broker::{MbxBroker, MbxBrokerDeps};
    use mbx_clock::FakeClock;
    use mbx_crypto::NodeKeypair;
    use mbx_ports::{NoopPeerSync, NoopScrubber};
    use mbx_project_detect::FakeProcessProbe;
    use mbx_store_sqlite::SqliteMbxStore;
    use mbx_types::{
        MbxConfig, MessagePriority, RuntimeCapabilities, SubscriptionFilter, UpdateSeverity,
    };
    use mbx_wake::{WakeCoordinator, WakeCoordinatorConfig};
    use tempfile::TempDir;
    use tokio::net::TcpListener;
    use tokio_util::sync::CancellationToken;

    use crate::admin_routes::admin_router;
    use crate::agent_routes::agent_router;
    use crate::middleware::harden_loopback_router;
    use crate::server::{bind_uds, serve_tcp, serve_uds_listener};

    async fn make_broker() -> Arc<MbxBroker> {
        let clock = FakeClock::at_epoch_ms(1_700_000_000_000);
        let store = Arc::new(SqliteMbxStore::in_memory().await.unwrap());
        Arc::new(
            MbxBroker::new(MbxBrokerDeps {
                config: MbxConfig::default(),
                store,
                blobs: Arc::new(MemoryBlobStore::new(1024 * 1024)),
                audit: Arc::new(AuditLog::in_memory(128)),
                clock: clock.shared(),
                keypair: Arc::new(NodeKeypair::generate()),
                scrubber: Arc::new(NoopScrubber),
                wake: Arc::new(WakeCoordinator::empty(
                    clock.shared(),
                    WakeCoordinatorConfig::default(),
                )),
                process_probe: Arc::new(FakeProcessProbe::default()),
                peer_sync: Arc::new(NoopPeerSync),
            })
            .unwrap(),
        )
    }

    #[tokio::test]
    async fn should_round_trip_full_agent_and_admin_contracts_over_uds_and_http() {
        let broker = make_broker().await;
        let dir = TempDir::new().unwrap();
        let agent_sock = dir.path().join("mbx.sock");
        let admin_sock = dir.path().join("admin.sock");
        let shutdown = CancellationToken::new();

        let agent_uds = bind_uds(&agent_sock).unwrap();
        let admin_uds = bind_uds(&admin_sock).unwrap();
        let tcp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tcp_addr = tcp_listener.local_addr().unwrap();
        let token = "mbx_tok_client_roundtrip".to_owned();

        let t1 = tokio::spawn(serve_uds_listener(
            agent_uds,
            agent_router(broker.clone(), 1024 * 1024),
            shutdown.clone(),
        ));
        let t2 = tokio::spawn(serve_uds_listener(
            admin_uds,
            admin_router(broker.clone(), broker.clone(), Some(shutdown.clone())),
            shutdown.clone(),
        ));
        let t3 = tokio::spawn(serve_tcp(
            tcp_listener,
            harden_loopback_router(
                agent_router(broker.clone(), 1024 * 1024),
                Zeroizing::new(token.clone()),
                vec!["127.0.0.1".into(), "localhost".into()],
            ),
            shutdown.clone(),
        ));

        let uds_client = MbxClient::connect_uds(&agent_sock, Duration::from_secs(3));
        let http_client =
            MbxClient::connect_http(format!("http://{tcp_addr}"), token, Duration::from_secs(3));
        let admin_client = MbxAdminClient::connect_uds(&admin_sock, Duration::from_secs(3));

        // Health over both UDS and HTTP.
        let h_uds = uds_client
            .probe_health(Duration::from_secs(2))
            .await
            .unwrap();
        let h_http = http_client.health().await.unwrap();
        assert_eq!(h_uds.node_id, h_http.node_id);

        // Register peer A over UDS, peer B over HTTP.
        let reg_a = uds_client
            .register_and_discover(RegisterRequest {
                agent_id: Some("peer-a".into()),
                session_uuid: None,
                project_dir: dir.path().to_string_lossy().into_owned(),
                git_root: None,
                git_repo: None,
                git_branch: None,
                detected_stack: vec![],
                runtime: RuntimeCapabilities {
                    harness: "codex".into(),
                    current_model: Some("gpt-5.4".into()),
                    available_models: vec!["gpt-5.4".into()],
                    tools: vec![],
                },
                capabilities: vec![],
                extra_swarms: vec![],
                wake: None,
                pid: None,
                summary: "Alpha 🚀".into(),
                current_task: None,
            })
            .await
            .unwrap();
        let auth_a = AgentAuth {
            agent_id: reg_a.agent_id.clone(),
            agent_token: reg_a.agent_token.clone(),
        };

        let reg_b = http_client
            .register_and_discover(RegisterRequest {
                agent_id: Some("peer-b".into()),
                session_uuid: None,
                project_dir: dir.path().to_string_lossy().into_owned(),
                git_root: None,
                git_repo: None,
                git_branch: None,
                detected_stack: vec![],
                runtime: RuntimeCapabilities {
                    harness: "claude".into(),
                    ..Default::default()
                },
                capabilities: vec![],
                extra_swarms: vec![],
                wake: None,
                pid: None,
                summary: "Beta".into(),
                current_task: None,
            })
            .await
            .unwrap();
        let auth_b = AgentAuth {
            agent_id: reg_b.agent_id.clone(),
            agent_token: reg_b.agent_token.clone(),
        };
        assert_eq!(reg_b.newly_discovered_peers.len(), 1);

        // Subscribe B to A's topics, open SSE stream, publish & send DM + blob.
        let sub = http_client
            .subscribe(
                &auth_b,
                SubscribeRequest {
                    filter: SubscriptionFilter {
                        publisher_id: Some("peer-a".into()),
                        topics: vec!["build/*".into()],
                        ..Default::default()
                    },
                    wake_on_routine: false,
                    coalesce_window_ms: None,
                    max_rate_per_min: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            http_client.list_subscriptions(&auth_b).await.unwrap().len(),
            2
        );

        let mut sse_rx = uds_client
            .watch_events(None, Some("peer-b"), None)
            .await
            .unwrap();

        let blob_ref = uds_client
            .put_blob(
                &auth_a,
                "report.txt".into(),
                "text/plain".into(),
                b"hello blob bytes".to_vec(),
            )
            .await
            .unwrap();
        let fetched_blob = http_client
            .get_blob(Some(&auth_b), &blob_ref.sha256)
            .await
            .unwrap();
        assert_eq!(fetched_blob, b"hello blob bytes");

        let pub_resp = uds_client
            .publish_and_notify(
                &auth_a,
                PublishRequest {
                    topic: "build/green".into(),
                    kind: "progress".into(),
                    severity: UpdateSeverity::Normal,
                    summary: "Build passed".into(),
                    body_md: None,
                    blobs: vec![blob_ref.clone()],
                },
            )
            .await
            .unwrap();
        assert_eq!(pub_resp.delivered_to_subscribers, 1);

        let sse_ev = tokio::time::timeout(Duration::from_secs(2), sse_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(sse_ev, LiveEvent::FeedPublished { .. }));

        let sent = uds_client
            .send_and_wake(
                &auth_a,
                SendRequest {
                    to: vec!["peer-b".into()],
                    subject: "Review".into(),
                    body_md: "Please check report.txt".into(),
                    priority: MessagePriority::Urgent,
                    thread_id: None,
                    reply_to: None,
                    ack_required: true,
                    blobs: vec![blob_ref],
                    max_hops: None,
                    ttl_secs: None,
                },
            )
            .await
            .unwrap();

        let inbox = http_client
            .read_inbox(&auth_b, InboxRequest::default())
            .await
            .unwrap();
        assert_eq!(inbox.items.len(), 2);
        assert!(inbox.items.iter().all(|i| i.body_md.is_none()));

        let threads = http_client.list_threads(10).await.unwrap();
        assert_eq!(threads.len(), 1);
        let thread = http_client
            .read_thread(Some(&auth_b), &sent.message.thread_id)
            .await
            .unwrap();
        assert_eq!(thread.messages.len(), 1);

        let acked = http_client
            .ack(
                &auth_b,
                AckRequest {
                    message_ids: vec![sent.message.message_id],
                    up_to_feed_delivery_seq: inbox.latest_feed_delivery_seq,
                    peer_cursor: Some(reg_b.peer_cursor),
                },
            )
            .await
            .unwrap();
        assert_eq!(acked.acked_messages, 1);

        // Unsubscribe + advertise + unregister.
        let _ = http_client
            .unsubscribe(&auth_b, &sub.subscription.subscription_id)
            .await
            .unwrap();
        let adv = uds_client
            .advertise_agent(
                &auth_a,
                AdvertiseRequest {
                    summary: Some("Updated".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(adv.card.summary, "Updated");

        // Admin client over admin.sock.
        assert!(matches!(
            admin_client.debug_snapshot().await,
            Err(MbxError::Forbidden(_))
        ));
        assert!(admin_client.set_debug_enabled(true).await.unwrap());
        let snap = admin_client.debug_snapshot().await.unwrap();
        assert_eq!(snap.active_cards.len(), 2);

        let st = admin_client.pause(Some("test".into())).await.unwrap();
        assert!(st.paused);
        assert!(!admin_client.resume().await.unwrap().paused);
        assert!(admin_client.evict_agent("peer-b", None).await.unwrap());
        assert!(admin_client.verify_audit().await.unwrap().valid);
        assert!(
            !admin_client
                .recent_audit(&AuditFilter::default())
                .await
                .unwrap()
                .is_empty()
        );

        uds_client
            .unregister_agent(&auth_a, Some("bye".into()))
            .await
            .unwrap();
        admin_client.request_shutdown().await.unwrap();

        tokio::time::timeout(Duration::from_secs(2), shutdown.cancelled())
            .await
            .expect("admin shutdown cancels token");
        let _ = tokio::time::timeout(Duration::from_secs(3), t1).await;
        let _ = tokio::time::timeout(Duration::from_secs(3), t2).await;
        let _ = tokio::time::timeout(Duration::from_secs(3), t3).await;
    }
}
