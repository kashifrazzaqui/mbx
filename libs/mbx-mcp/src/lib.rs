pub mod config;
pub mod handler;
pub mod http;
pub mod resources;
pub mod stdio;
pub mod tools;

pub use config::{
    DEFAULT_MCP_INSTRUCTIONS, HEADER_AGENT_ID, HEADER_AGENT_TOKEN, META_AGENT_ID_KEY,
    META_AGENT_TOKEN_KEY, MbxMcpConfig, MbxMcpServer, SessionLifecycleHook,
};
pub use http::streamable_http_service;
pub use stdio::{run_on_async_rw, run_stdio};

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;
    use chrono::Utc;
    use mbx_ports::MbxBackend;
    use mbx_types::*;
    use rmcp::ServerHandler;
    use tempfile::TempDir;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixStream;
    use tokio_util::sync::CancellationToken;

    struct RecordingBackend {
        registered: Mutex<Vec<String>>,
        unregistered: Mutex<Vec<String>>,
        live_tx: tokio::sync::broadcast::Sender<LiveEvent>,
    }

    impl RecordingBackend {
        fn new() -> Self {
            let (live_tx, _) = tokio::sync::broadcast::channel(32);
            Self {
                registered: Mutex::new(Vec::new()),
                unregistered: Mutex::new(Vec::new()),
                live_tx,
            }
        }
    }

    #[async_trait]
    impl MbxBackend for RecordingBackend {
        async fn register_and_discover(
            &self,
            req: RegisterRequest,
        ) -> Result<RegisterResponse, MbxError> {
            let id = req.agent_id.unwrap_or_else(|| "stdio-agent".into());
            self.registered.lock().unwrap().push(id.clone());
            let now = Utc::now();
            let card = AgentCard {
                agent_id: id.clone(),
                session_uuid: "uuid-1".into(),
                node_id: "ed25519:0123456789abcdef".into(),
                public_key: "pk".into(),
                seq: 1,
                project_dir: req.project_dir,
                git_root: req.git_root,
                git_repo: req.git_repo,
                git_branch: req.git_branch,
                detected_stack: req.detected_stack,
                runtime: req.runtime,
                capabilities: vec![],
                swarms: vec!["machine:local".into()],
                wake: req.wake.unwrap_or_default(),
                pid: req.pid,
                status: AgentStatus::Active,
                accepting_work: true,
                summary: req.summary,
                current_task: req.current_task,
                registered_at: now,
                updated_at: now,
                expires_at: now + chrono::Duration::seconds(300),
                signature: "ed25519:sig".into(),
            };
            Ok(RegisterResponse {
                agent_id: id.clone(),
                agent_token: "mbx_ag_test_token".into(),
                card,
                default_subscription_id: "sub-1".into(),
                peer_cursor: 1,
                newly_discovered_peers: vec![],
                mbx: PiggybackMeta {
                    agent_id: id,
                    unread_messages: 0,
                    unread_updates: 0,
                    unreported_peers: 0,
                },
            })
        }

        async fn advertise_agent(
            &self,
            _auth: &AgentAuth,
            _req: AdvertiseRequest,
        ) -> Result<AdvertiseResponse, MbxError> {
            Err(MbxError::Internal("unused".into()))
        }

        async fn discover_peers(
            &self,
            auth: Option<&AgentAuth>,
            _req: DiscoverRequest,
        ) -> Result<DiscoverResponse, MbxError> {
            Ok(DiscoverResponse {
                peer_cursor: 1,
                peers: vec![],
                newly_discovered_peers: vec![],
                mbx: auth.map(|a| PiggybackMeta {
                    agent_id: a.agent_id.clone(),
                    unread_messages: 0,
                    unread_updates: 0,
                    unreported_peers: 0,
                }),
            })
        }

        async fn subscribe(
            &self,
            _auth: &AgentAuth,
            _req: SubscribeRequest,
        ) -> Result<SubscribeResponse, MbxError> {
            Err(MbxError::Internal("unused".into()))
        }

        async fn unsubscribe(
            &self,
            _auth: &AgentAuth,
            _subscription_id: &str,
        ) -> Result<PiggybackMeta, MbxError> {
            Err(MbxError::Internal("unused".into()))
        }

        async fn list_subscriptions(
            &self,
            _auth: &AgentAuth,
        ) -> Result<Vec<Subscription>, MbxError> {
            Ok(vec![])
        }

        async fn publish_and_notify(
            &self,
            _auth: &AgentAuth,
            _req: PublishRequest,
        ) -> Result<PublishResponse, MbxError> {
            Err(MbxError::Internal("unused".into()))
        }

        async fn send_and_wake(
            &self,
            _auth: &AgentAuth,
            _req: SendRequest,
        ) -> Result<SendResponse, MbxError> {
            Err(MbxError::Internal("unused".into()))
        }

        async fn read_inbox(
            &self,
            _auth: &AgentAuth,
            _req: InboxRequest,
        ) -> Result<InboxPage, MbxError> {
            Err(MbxError::Internal("unused".into()))
        }

        async fn read_thread(
            &self,
            _auth: Option<&AgentAuth>,
            _thread_id: &str,
        ) -> Result<ThreadView, MbxError> {
            Err(MbxError::Internal("unused".into()))
        }

        async fn list_threads(&self, _limit: usize) -> Result<Vec<ThreadSummary>, MbxError> {
            Ok(vec![])
        }

        async fn ack(&self, _auth: &AgentAuth, _req: AckRequest) -> Result<AckResponse, MbxError> {
            Err(MbxError::Internal("unused".into()))
        }

        async fn wait_for_events(
            &self,
            _auth: &AgentAuth,
            _req: WaitRequest,
        ) -> Result<WaitResponse, MbxError> {
            Err(MbxError::Internal("unused".into()))
        }

        async fn put_blob(
            &self,
            _auth: &AgentAuth,
            _name: String,
            _mime_type: String,
            _bytes: Vec<u8>,
        ) -> Result<BlobRef, MbxError> {
            Err(MbxError::Internal("unused".into()))
        }

        async fn get_blob(
            &self,
            _auth: Option<&AgentAuth>,
            _sha256: &str,
        ) -> Result<Vec<u8>, MbxError> {
            Ok(b"blob content".to_vec())
        }

        async fn unregister_agent(
            &self,
            auth: &AgentAuth,
            _reason: Option<String>,
        ) -> Result<(), MbxError> {
            self.unregistered
                .lock()
                .unwrap()
                .push(auth.agent_id.clone());
            Ok(())
        }

        fn subscribe_live_events(&self) -> tokio::sync::broadcast::Receiver<LiveEvent> {
            self.live_tx.subscribe()
        }

        async fn health(&self) -> Result<HealthResponse, MbxError> {
            Err(MbxError::Internal("unused".into()))
        }
    }

    #[test]
    fn should_define_all_11_tools_in_deterministic_order_and_6_resources_plus_valid_skill() {
        let server = MbxMcpServer::new(Arc::new(RecordingBackend::new()), MbxMcpConfig::default());
        let info = server.get_info();
        assert_eq!(info.server_info.name, "mbx");
        assert!(info.capabilities.supports_skills());

        let defs = tools::tool_definitions();
        let names: Vec<&str> = defs.iter().map(|t| t.name.as_ref()).collect();
        assert_eq!(
            names,
            vec![
                "mbx_register",
                "mbx_advertise",
                "mbx_discover",
                "mbx_subscribe",
                "mbx_unsubscribe",
                "mbx_publish",
                "mbx_send",
                "mbx_inbox",
                "mbx_ack",
                "mbx_wait",
                "mbx_unregister",
            ]
        );
        for t in &defs {
            assert!(t.output_schema.is_some());
            assert!(t.annotations.is_some());
        }

        assert_eq!(resources::static_resources().resources.len(), 2);
        assert_eq!(resources::resource_templates().resource_templates.len(), 4);
        assert!(resources::mbx_skill_entry().validate().is_ok());

        // Construct StreamableHttpService to verify tower wiring compiles cleanly.
        let _svc = streamable_http_service(
            Arc::new(RecordingBackend::new()),
            MbxMcpConfig::default(),
            vec!["127.0.0.1".into(), "localhost".into()],
            CancellationToken::new(),
        );
    }

    #[tokio::test]
    async fn should_serve_mcp_2026_discover_tools_skills_claude_channel_and_unregister_on_eof() {
        let dir = TempDir::new().unwrap();
        let ch_sock = dir.path().join("claude-ch.sock");
        let backend = Arc::new(RecordingBackend::new());

        let (client_write, server_read) = tokio::io::duplex(64 * 1024);
        let (server_write, client_read) = tokio::io::duplex(64 * 1024);
        let ct = CancellationToken::new();

        let cfg = MbxMcpConfig {
            working_dir: dir.path().to_path_buf(),
            default_harness: "claude".into(),
            explicit_agent_id: Some("claude-test".into()),
            claude_channel_socket: Some(ch_sock.clone()),
            skill_markdown: "# mbx skill\nReport discovered peers.".into(),
            ..Default::default()
        };

        let srv_backend = backend.clone();
        let srv_ct = ct.clone();
        let srv_task = tokio::spawn(async move {
            run_on_async_rw(srv_backend, cfg, server_read, server_write, srv_ct, true)
                .await
                .unwrap();
        });

        let mut writer = client_write;
        let mut reader = BufReader::new(client_read);

        // 1. Send MCP 2026-07-28 `server/discover` request (no `initialize` handshake needed!).
        let discover_req = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "server/discover",
            "params": {
                "_meta": {
                    "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                    "io.modelcontextprotocol/clientInfo": { "name": "test-client", "version": "1.0" },
                    "io.modelcontextprotocol/clientCapabilities": {}
                }
            }
        });
        writer
            .write_all(format!("{discover_req}\n").as_bytes())
            .await
            .unwrap();
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        let discover_resp: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(discover_resp["id"], 1);
        assert_eq!(discover_resp["result"]["ttlMs"], 300_000);
        assert!(
            discover_resp["result"]["capabilities"]["extensions"]["io.modelcontextprotocol/skills"]
                .is_object()
        );

        // 2. Call `mbx_wait` with invalid timeout (> 120) -> returns structured isError tool result.
        let bad_wait = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "mbx_wait",
                "arguments": { "timeout_secs": 999 },
                "_meta": {
                    "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                    "io.modelcontextprotocol/clientInfo": { "name": "test-client", "version": "1.0" },
                    "io.modelcontextprotocol/clientCapabilities": {}
                }
            }
        });
        writer
            .write_all(format!("{bad_wait}\n").as_bytes())
            .await
            .unwrap();
        line.clear();
        reader.read_line(&mut line).await.unwrap();
        let wait_resp: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(wait_resp["result"]["isError"], true);

        // 3. Call `resources/read` on `mbx://skills/mbx/SKILL.md`.
        let skill_req = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "resources/read",
            "params": {
                "uri": resources::SKILL_RESOURCE_URI,
                "_meta": {
                    "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                    "io.modelcontextprotocol/clientInfo": { "name": "test-client", "version": "1.0" },
                    "io.modelcontextprotocol/clientCapabilities": {}
                }
            }
        });
        writer
            .write_all(format!("{skill_req}\n").as_bytes())
            .await
            .unwrap();
        line.clear();
        reader.read_line(&mut line).await.unwrap();
        let skill_resp: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert!(
            skill_resp["result"]["contents"][0]["text"]
                .as_str()
                .unwrap()
                .contains("Report discovered peers")
        );

        // 4. Send a UDS wake frame to `--claude-channel` socket and verify notification arrives on MCP wire.
        for _ in 0..40 {
            if ch_sock.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let uds = UnixStream::connect(&ch_sock).await.unwrap();
        let (uds_r, mut uds_w) = uds.into_split();
        let wake_sig = WakeSignal {
            trigger: WakeTriggerKind::DirectMessage,
            urgent: true,
            sender_id: "codex-1".into(),
            summary: "Urgent review".into(),
            prompt: "Please check mbx_inbox".into(),
            reference_id: "m-1".into(),
            thread_id: Some("t-1".into()),
        };
        uds_w
            .write_all(format!("{}\n", serde_json::to_string(&wake_sig).unwrap()).as_bytes())
            .await
            .unwrap();
        let mut uds_reply = String::new();
        BufReader::new(uds_r)
            .read_line(&mut uds_reply)
            .await
            .unwrap();
        let uds_val: serde_json::Value = serde_json::from_str(&uds_reply).unwrap();
        assert_eq!(uds_val["ok"], true);
        assert_eq!(uds_val["status"], "steered");

        line.clear();
        tokio::time::timeout(Duration::from_secs(2), reader.read_line(&mut line))
            .await
            .unwrap()
            .unwrap();
        let notif: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(notif["method"], "notifications/claude/channel");
        assert_eq!(notif["params"]["content"], "Please check mbx_inbox");

        // 5. Close client stdin (EOF) -> server MUST auto-unregister and remove channel socket.
        drop(writer);
        tokio::time::timeout(Duration::from_secs(2), srv_task)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(*backend.registered.lock().unwrap(), vec!["claude-test"]);
        assert_eq!(*backend.unregistered.lock().unwrap(), vec!["claude-test"]);
        assert!(!ch_sock.exists());
    }

    #[tokio::test]
    async fn should_unregister_and_exit_cleanly_when_stdio_closes_right_after_server_discover() {
        let dir = TempDir::new().unwrap();
        let backend = Arc::new(RecordingBackend::new());
        let (mut client_write, server_read) = tokio::io::duplex(16 * 1024);
        let (server_write, client_read) = tokio::io::duplex(16 * 1024);
        let ct = CancellationToken::new();

        let cfg = MbxMcpConfig {
            working_dir: dir.path().to_path_buf(),
            default_harness: "claude".into(),
            explicit_agent_id: Some("discover-only".into()),
            ..Default::default()
        };

        let srv_backend = backend.clone();
        let srv_task = tokio::spawn(async move {
            run_on_async_rw(srv_backend, cfg, server_read, server_write, ct, true).await
        });

        let discover_req = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "server/discover",
            "params": {
                "_meta": {
                    "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                    "io.modelcontextprotocol/clientInfo": { "name": "probe", "version": "1.0" },
                    "io.modelcontextprotocol/clientCapabilities": {}
                }
            }
        });
        client_write
            .write_all(format!("{discover_req}\n").as_bytes())
            .await
            .unwrap();
        let mut reader = BufReader::new(client_read);
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        assert!(line.contains("ttlMs"));

        // Close stdin immediately without sending `initialize`.
        drop(client_write);
        let res = tokio::time::timeout(Duration::from_secs(2), srv_task)
            .await
            .unwrap()
            .unwrap();
        assert!(res.is_ok(), "expected clean EOF Ok(()), got {res:?}");
        assert_eq!(*backend.registered.lock().unwrap(), vec!["discover-only"]);
        assert_eq!(*backend.unregistered.lock().unwrap(), vec!["discover-only"]);
    }
}
