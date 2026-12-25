use std::sync::Arc;
use std::time::Duration;

use mbx_ports::MbxBackend;
use rmcp::transport::streamable_http_server::{
    StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
};
use tokio_util::sync::CancellationToken;

use crate::config::{MbxMcpConfig, MbxMcpServer};

/// Builds an `rmcp::transport::StreamableHttpService` (standard `tower::Service`)
/// mounted at `/mcp` on loopback `127.0.0.1:8775` by `services/mbx`.
/// Enforces origin rejection and loopback host allow-list in addition to `mbx-http`'s middleware.
pub fn streamable_http_service(
    backend: Arc<dyn MbxBackend>,
    config: MbxMcpConfig,
    allowed_hosts: Vec<String>,
    shutdown: CancellationToken,
) -> StreamableHttpService<MbxMcpServer, LocalSessionManager> {
    let mut http_cfg = StreamableHttpServerConfig::default();
    http_cfg.sse_keep_alive = Some(Duration::from_secs(15));
    http_cfg.legacy_session_mode = false;
    http_cfg.json_response = true;
    http_cfg.cancellation_token = shutdown;
    http_cfg.allowed_hosts = allowed_hosts;
    let http_cfg = http_cfg.enforce_origin_validation();

    StreamableHttpService::new(
        move || Ok(MbxMcpServer::new(backend.clone(), config.clone())),
        Arc::new(LocalSessionManager::default()),
        http_cfg,
    )
}
