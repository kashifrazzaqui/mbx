pub mod adapters;
pub mod coordinator;
pub mod endpoint;

use std::sync::Arc;

use mbx_clock::Clock;

pub use adapters::{
    AcpPromptWake, ClaudeChannelWake, CodexAppServerWake, InProcessCallbackWake,
    MAX_UDS_WAKE_FRAME_BYTES, OpenCodeHttpWake, PtyWake, UdsWakeReply, WakeCallback, WebhookWake,
};
pub use coordinator::{WakeCoordinator, WakeCoordinatorConfig};
pub use endpoint::{LocalEndpoint, parse_local_endpoint};

impl WakeCoordinator {
    /// Creates a coordinator pre-loaded with all standard local wake adapters.
    pub fn with_default_adapters(clock: Arc<dyn Clock>, config: WakeCoordinatorConfig) -> Self {
        let mut coord = Self::empty(clock, config);
        coord.register_adapter(Arc::new(CodexAppServerWake));
        coord.register_adapter(Arc::new(OpenCodeHttpWake::new()));
        coord.register_adapter(Arc::new(AcpPromptWake::new()));
        coord.register_adapter(Arc::new(ClaudeChannelWake));
        coord.register_adapter(Arc::new(PtyWake));
        coord.register_adapter(Arc::new(WebhookWake::new()));
        coord
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    use axum::routing::post;
    use axum::{Json, Router};
    use futures::{SinkExt, StreamExt};
    use mbx_clock::FakeClock;
    use mbx_types::{
        AgentStatus, WakeAttemptResult, WakeDescriptor, WakePolicy, WakeSignal, WakeStatus,
        WakeStrategy, WakeTarget, WakeTriggerKind,
    };
    use tempfile::TempDir;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::{TcpListener, UnixListener};
    use tokio_tungstenite::tungstenite::Message;

    fn sample_signal(urgent: bool) -> WakeSignal {
        WakeSignal {
            trigger: WakeTriggerKind::DirectMessage,
            urgent,
            sender_id: "alice".into(),
            summary: "Review schema".into(),
            prompt: "You have a new message from alice".into(),
            reference_id: "msg-1".into(),
            thread_id: Some("thr-1".into()),
        }
    }

    #[tokio::test]
    async fn should_wake_and_steer_codex_ws_opencode_http_acp_uds_and_in_process_adapters() {
        let clock = FakeClock::at_epoch_ms(1_700_000_000_000);
        let mut coord = WakeCoordinator::with_default_adapters(
            clock.shared(),
            WakeCoordinatorConfig::default(),
        );

        // 1. InProcessCallbackWake (kcode native hook)
        let seen_in_proc = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen_clone = seen_in_proc.clone();
        coord.register_adapter(Arc::new(InProcessCallbackWake::new(
            Arc::new(move |t, s| {
                let seen = seen_clone.clone();
                Box::pin(async move {
                    seen.lock()
                        .unwrap()
                        .push(format!("{}:{}", t.agent_id, s.reference_id));
                    WakeAttemptResult::Woken { detail: None }
                })
            }),
            None,
        )));

        let in_proc_out = coord
            .dispatch(
                &WakeTarget {
                    agent_id: "kcode-tab".into(),
                    status: AgentStatus::Idle,
                    wake: WakeDescriptor {
                        strategy: WakeStrategy::InProcess,
                        policy: WakePolicy::DirectAndUrgent,
                        cooldown_secs: 0,
                        ..Default::default()
                    },
                },
                &sample_signal(false),
                None,
                false,
            )
            .await;
        assert_eq!(in_proc_out.status, WakeStatus::Woken);
        assert_eq!(*seen_in_proc.lock().unwrap(), vec!["kcode-tab:msg-1"]);

        // 2. CodexAppServerWake (real loopback WebSocket JSON-RPC mock: turn/start + turn/steer)
        let codex_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let codex_addr = codex_listener.local_addr().unwrap();
        let codex_methods = Arc::new(Mutex::new(Vec::<String>::new()));
        let codex_methods_srv = codex_methods.clone();
        let codex_srv = tokio::spawn(async move {
            while let Ok((stream, _)) = codex_listener.accept().await {
                let methods = codex_methods_srv.clone();
                tokio::spawn(async move {
                    let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
                    if let Some(Ok(Message::Text(txt))) = ws.next().await {
                        let req: serde_json::Value = serde_json::from_str(&txt).unwrap();
                        methods
                            .lock()
                            .unwrap()
                            .push(req["method"].as_str().unwrap().to_owned());
                        let reply = serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": req["id"],
                            "result": { "ok": true }
                        });
                        let _ = ws.send(Message::Text(reply.to_string().into())).await;
                    }
                });
            }
        });

        let codex_wake = coord
            .dispatch(
                &WakeTarget {
                    agent_id: "codex-1".into(),
                    status: AgentStatus::Idle,
                    wake: WakeDescriptor {
                        strategy: WakeStrategy::CodexWs,
                        endpoint: Some(format!("ws://{codex_addr}")),
                        target_id: Some("thread-42".into()),
                        policy: WakePolicy::DirectAndUrgent,
                        cooldown_secs: 0,
                        ..Default::default()
                    },
                },
                &sample_signal(false),
                None,
                false,
            )
            .await;
        assert_eq!(codex_wake.status, WakeStatus::Woken);

        let codex_steer = coord
            .dispatch(
                &WakeTarget {
                    agent_id: "codex-1".into(),
                    status: AgentStatus::Busy,
                    wake: WakeDescriptor {
                        strategy: WakeStrategy::CodexWs,
                        endpoint: Some(format!("ws://{codex_addr}")),
                        target_id: Some("thread-42".into()),
                        policy: WakePolicy::DirectAndUrgent,
                        cooldown_secs: 0,
                        ..Default::default()
                    },
                },
                &sample_signal(true),
                None,
                false,
            )
            .await;
        assert_eq!(codex_steer.status, WakeStatus::Steered);
        assert_eq!(
            *codex_methods.lock().unwrap(),
            vec!["turn/start", "turn/steer"]
        );
        codex_srv.abort();

        // 3. OpenCodeHttpWake (real loopback Axum HTTP server)
        let oc_seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let oc_seen_srv = oc_seen.clone();
        let oc_app = Router::new().route(
            "/session/{id}/prompt_async",
            post(
                move |axum::extract::Path(id): axum::extract::Path<String>,
                      Json(body): Json<serde_json::Value>| {
                    let seen = oc_seen_srv.clone();
                    async move {
                        let prompt = body["parts"][0]["text"].as_str().unwrap_or("").to_owned();
                        seen.lock().unwrap().push(format!("{id}:{prompt}"));
                        axum::http::StatusCode::ACCEPTED
                    }
                },
            ),
        );
        let oc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let oc_addr = oc_listener.local_addr().unwrap();
        let oc_srv = tokio::spawn(async move {
            let _ = axum::serve(oc_listener, oc_app).await;
        });

        let oc_out = coord
            .dispatch(
                &WakeTarget {
                    agent_id: "opencode-1".into(),
                    status: AgentStatus::Idle,
                    wake: WakeDescriptor {
                        strategy: WakeStrategy::OpenCodeHttp,
                        endpoint: Some(format!("http://{oc_addr}")),
                        target_id: Some("sess-9".into()),
                        policy: WakePolicy::DirectAndUrgent,
                        cooldown_secs: 0,
                        ..Default::default()
                    },
                },
                &sample_signal(false),
                None,
                false,
            )
            .await;
        assert_eq!(oc_out.status, WakeStatus::Woken);
        assert_eq!(oc_seen.lock().unwrap().len(), 1);
        assert!(oc_seen.lock().unwrap()[0].starts_with("sess-9:"));
        oc_srv.abort();

        // 4. AcpPromptWake (real UDS JSON-RPC mock)
        let dir = TempDir::new().unwrap();
        let acp_sock = dir.path().join("acp.sock");
        let acp_listener = UnixListener::bind(&acp_sock).unwrap();
        let acp_srv = tokio::spawn(async move {
            if let Ok((stream, _)) = acp_listener.accept().await {
                let (r, mut w) = stream.into_split();
                let mut br = BufReader::new(r);
                let mut line = String::new();
                br.read_line(&mut line).await.unwrap();
                let req: serde_json::Value = serde_json::from_str(&line).unwrap();
                assert_eq!(req["method"], "session/prompt");
                assert_eq!(req["params"]["sessionId"], "acp-sess-1");
                w.write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"ok\":true}}\n")
                    .await
                    .unwrap();
            }
        });
        let acp_out = coord
            .dispatch(
                &WakeTarget {
                    agent_id: "acp-1".into(),
                    status: AgentStatus::Idle,
                    wake: WakeDescriptor {
                        strategy: WakeStrategy::AcpPrompt,
                        endpoint: Some(format!("unix://{}", acp_sock.display())),
                        target_id: Some("acp-sess-1".into()),
                        policy: WakePolicy::DirectAndUrgent,
                        cooldown_secs: 0,
                        ..Default::default()
                    },
                },
                &sample_signal(false),
                None,
                false,
            )
            .await;
        assert_eq!(acp_out.status, WakeStatus::Woken);
        acp_srv.abort();
    }

    #[tokio::test]
    async fn should_wake_via_claude_channel_pty_uds_and_loopback_webhook_while_blocking_ssrf() {
        let clock = FakeClock::at_epoch_ms(1_700_000_000_000);
        let coord = WakeCoordinator::with_default_adapters(
            clock.shared(),
            WakeCoordinatorConfig::default(),
        );
        let dir = TempDir::new().unwrap();

        // 1. ClaudeChannelWake + PtyWake newline-JSON UDS server
        let uds_sock = dir.path().join("ctrl.sock");
        let uds_listener = UnixListener::bind(&uds_sock).unwrap();
        let uds_srv = tokio::spawn(async move {
            while let Ok((stream, _)) = uds_listener.accept().await {
                tokio::spawn(async move {
                    let (r, mut w) = stream.into_split();
                    let mut br = BufReader::new(r);
                    let mut line = String::new();
                    br.read_line(&mut line).await.unwrap();
                    let sig: WakeSignal = serde_json::from_str(&line).unwrap();
                    let status = if sig.urgent { "steered" } else { "woken" };
                    let reply = serde_json::to_string(&UdsWakeReply {
                        ok: true,
                        status: status.into(),
                        detail: None,
                    })
                    .unwrap();
                    w.write_all(format!("{reply}\n").as_bytes()).await.unwrap();
                });
            }
        });

        let ch_steer = coord
            .dispatch(
                &WakeTarget {
                    agent_id: "claude-1".into(),
                    status: AgentStatus::Busy,
                    wake: WakeDescriptor {
                        strategy: WakeStrategy::ClaudeChannel,
                        endpoint: Some(format!("unix://{}", uds_sock.display())),
                        policy: WakePolicy::DirectAndUrgent,
                        cooldown_secs: 0,
                        ..Default::default()
                    },
                },
                &sample_signal(true),
                None,
                false,
            )
            .await;
        assert_eq!(ch_steer.status, WakeStatus::Steered);

        let pty_wake = coord
            .dispatch(
                &WakeTarget {
                    agent_id: "claude-pty".into(),
                    status: AgentStatus::Idle,
                    wake: WakeDescriptor {
                        strategy: WakeStrategy::PtyControl,
                        endpoint: Some(format!("unix://{}", uds_sock.display())),
                        policy: WakePolicy::DirectAndUrgent,
                        cooldown_secs: 0,
                        ..Default::default()
                    },
                },
                &sample_signal(false),
                None,
                false,
            )
            .await;
        assert_eq!(pty_wake.status, WakeStatus::Woken);

        // PtyWake refuses mid-turn steer -> gracefully falls back to Queued.
        let pty_busy_urgent = coord
            .dispatch(
                &WakeTarget {
                    agent_id: "claude-pty".into(),
                    status: AgentStatus::Busy,
                    wake: WakeDescriptor {
                        strategy: WakeStrategy::PtyControl,
                        endpoint: Some(format!("unix://{}", uds_sock.display())),
                        policy: WakePolicy::DirectAndUrgent,
                        cooldown_secs: 0,
                        ..Default::default()
                    },
                },
                &sample_signal(true),
                None,
                false,
            )
            .await;
        assert_eq!(pty_busy_urgent.status, WakeStatus::Queued);
        uds_srv.abort();

        // 2. WebhookWake loopback HTTP + SSRF rejection
        let wh_app = Router::new().route(
            "/wake",
            post(|Json(sig): Json<WakeSignal>| async move {
                assert_eq!(sig.sender_id, "alice");
                axum::http::StatusCode::OK
            }),
        );
        let wh_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let wh_addr = wh_listener.local_addr().unwrap();
        let wh_srv = tokio::spawn(async move {
            let _ = axum::serve(wh_listener, wh_app).await;
        });

        let wh_ok = coord
            .dispatch(
                &WakeTarget {
                    agent_id: "custom-1".into(),
                    status: AgentStatus::Idle,
                    wake: WakeDescriptor {
                        strategy: WakeStrategy::Webhook,
                        endpoint: Some(format!("http://{wh_addr}/wake")),
                        policy: WakePolicy::DirectAndUrgent,
                        cooldown_secs: 0,
                        ..Default::default()
                    },
                },
                &sample_signal(false),
                None,
                false,
            )
            .await;
        assert_eq!(wh_ok.status, WakeStatus::Woken);

        let wh_ssrf = coord
            .dispatch(
                &WakeTarget {
                    agent_id: "custom-bad".into(),
                    status: AgentStatus::Idle,
                    wake: WakeDescriptor {
                        strategy: WakeStrategy::Webhook,
                        endpoint: Some("http://169.254.169.254/latest".into()),
                        policy: WakePolicy::DirectAndUrgent,
                        cooldown_secs: 0,
                        ..Default::default()
                    },
                },
                &sample_signal(false),
                None,
                false,
            )
            .await;
        assert_eq!(wh_ssrf.status, WakeStatus::Failed);
        assert!(wh_ssrf.detail.unwrap().contains("SSRF"));
        wh_srv.abort();
    }

    #[tokio::test]
    async fn should_discover_opencode_session_and_codex_thread_dynamically_when_target_id_omitted()
    {
        let clock = FakeClock::at_epoch_ms(1_700_000_000_000);
        let coord = WakeCoordinator::with_default_adapters(
            clock.shared(),
            WakeCoordinatorConfig::default(),
        );

        // 1. OpenCode server returning sessions on GET /session and accepting prompt_async on latest.
        let oc_prompted = Arc::new(Mutex::new(Vec::<String>::new()));
        let oc_prompted_srv = oc_prompted.clone();
        let oc_app = Router::new()
            .route(
                "/session",
                axum::routing::get(|| async {
                    Json(serde_json::json!([
                        { "id": "sess-old", "time": { "updated": 100 } },
                        { "id": "sess-latest", "time": { "updated": 500 } }
                    ]))
                }),
            )
            .route(
                "/session/{id}/prompt_async",
                post(
                    move |axum::extract::Path(id): axum::extract::Path<String>,
                          Json(_body): Json<serde_json::Value>| {
                        let p = oc_prompted_srv.clone();
                        async move {
                            p.lock().unwrap().push(id);
                            axum::http::StatusCode::ACCEPTED
                        }
                    },
                ),
            );
        let oc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let oc_addr = oc_listener.local_addr().unwrap();
        let oc_srv = tokio::spawn(async move {
            let _ = axum::serve(oc_listener, oc_app).await;
        });

        let oc_res = coord
            .dispatch(
                &WakeTarget {
                    agent_id: "oc-auto".into(),
                    status: AgentStatus::Idle,
                    wake: WakeDescriptor {
                        strategy: WakeStrategy::OpenCodeHttp,
                        endpoint: Some(format!("http://{oc_addr}")),
                        target_id: None,
                        policy: WakePolicy::DirectAndUrgent,
                        cooldown_secs: 0,
                        ..Default::default()
                    },
                },
                &sample_signal(false),
                None,
                false,
            )
            .await;
        assert_eq!(oc_res.status, WakeStatus::Woken, "got {oc_res:?}");
        assert_eq!(*oc_prompted.lock().unwrap(), vec!["sess-latest"]);
        oc_srv.abort();

        // 2. Codex server requiring initialize + thread/list before turn/start when target_id is None.
        let codex_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let codex_addr = codex_listener.local_addr().unwrap();
        let codex_log = Arc::new(Mutex::new(Vec::<String>::new()));
        let codex_log_srv = codex_log.clone();
        let codex_srv = tokio::spawn(async move {
            if let Ok((stream, _)) = codex_listener.accept().await {
                let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
                while let Some(Ok(Message::Text(txt))) = ws.next().await {
                    let req: serde_json::Value = serde_json::from_str(&txt).unwrap();
                    let method = req["method"].as_str().unwrap_or("").to_owned();
                    codex_log_srv.lock().unwrap().push(method.clone());
                    let Some(id) = req.get("id").cloned() else {
                        continue; // notification (`initialized`)
                    };
                    let result = match method.as_str() {
                        "initialize" => serde_json::json!({ "userAgent": "codex-mock" }),
                        "thread/list" => {
                            serde_json::json!({ "data": [{ "id": "thr-discovered" }] })
                        }
                        "turn/start" => {
                            assert_eq!(req["params"]["threadId"], "thr-discovered");
                            serde_json::json!({ "turn": { "id": "turn-1" } })
                        }
                        other => panic!("unexpected method {other}"),
                    };
                    let reply = serde_json::json!({ "jsonrpc": "2.0", "id": id, "result": result });
                    let _ = ws.send(Message::Text(reply.to_string().into())).await;
                }
            }
        });

        let codex_res = coord
            .dispatch(
                &WakeTarget {
                    agent_id: "codex-auto".into(),
                    status: AgentStatus::Idle,
                    wake: WakeDescriptor {
                        strategy: WakeStrategy::CodexWs,
                        endpoint: Some(format!("ws://{codex_addr}")),
                        target_id: None,
                        policy: WakePolicy::DirectAndUrgent,
                        cooldown_secs: 0,
                        ..Default::default()
                    },
                },
                &sample_signal(false),
                None,
                false,
            )
            .await;
        assert_eq!(codex_res.status, WakeStatus::Woken, "got {codex_res:?}");
        assert_eq!(
            *codex_log.lock().unwrap(),
            vec!["initialize", "initialized", "thread/list", "turn/start"]
        );
        codex_srv.abort();
    }
}
