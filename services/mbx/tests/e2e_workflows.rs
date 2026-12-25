use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command as StdCommand, Output, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::routing::post;
use axum::{Json, Router};
use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use http::{Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use mbx::daemon::start_daemon_hub;
use mbx_http::{HubExtensions, HubHandle, HubMode, start_or_attach_hub};
use mbx_types::{MbxConfig, ScrubMode};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, UnixListener};
use tokio::process::Command;
use tokio_tungstenite::tungstenite::Message;

fn mbx_bin() -> &'static str {
    env!("CARGO_BIN_EXE_mbx")
}

fn agent_mbx_bin() -> &'static str {
    env!("CARGO_BIN_EXE_agent-mbx")
}

struct DaemonCleanupGuard {
    home: PathBuf,
}

impl Drop for DaemonCleanupGuard {
    fn drop(&mut self) {
        let _ = StdCommand::new(mbx_bin())
            .args(["--home", &self.home.to_string_lossy(), "daemon", "stop"])
            .env("MBX_HOME", &self.home)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

async fn run_mbx(
    home: &Path,
    cwd: Option<&Path>,
    extra_env: &[(&str, &str)],
    args: &[&str],
) -> Output {
    let mut cmd = Command::new(mbx_bin());
    cmd.arg("--home").arg(home).args(args);
    cmd.env("MBX_HOME", home)
        .env("MBX_HTTP_PORT", "0")
        .env("MBX_SCRUB_MODE", "off")
        .env_remove("MBX_AGENT_ID")
        .env_remove("MBX_AGENT_TOKEN");
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    if let Some(dir) = cwd {
        cmd.current_dir(dir);
    }
    tokio::time::timeout(Duration::from_secs(15), cmd.output())
        .await
        .expect("mbx command timed out after 15s")
        .expect("spawn mbx binary")
}

fn parse_json_stdout(out: &Output) -> serde_json::Value {
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "command failed ({:?})\nstdout: {stdout}\nstderr: {stderr}",
        out.status.code()
    );
    serde_json::from_str(&stdout)
        .unwrap_or_else(|e| panic!("invalid JSON stdout: {e}\nstdout: {stdout}\nstderr: {stderr}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn w1_concurrent_cold_auto_start_stale_recovery_and_embedded_handoff() {
    let home_dir = TempDir::new().unwrap();
    let _guard = DaemonCleanupGuard {
        home: home_dir.path().to_path_buf(),
    };

    // 1. Fire 10 concurrent cold CLI calls -> MUST spawn exactly 1 daemon and all 10 succeed.
    let mut handles = Vec::new();
    for _ in 0..10 {
        let home = home_dir.path().to_path_buf();
        handles.push(tokio::spawn(async move {
            run_mbx(&home, None, &[], &["--json", "discover"]).await
        }));
    }
    for h in handles {
        let out = h.await.unwrap();
        let val = parse_json_stdout(&out);
        assert!(val["peers"].is_array());
    }

    // Verify owner.lock holds exactly one valid PID and alias binary `agent-mbx` works identically.
    let owner_pid = fs::read_to_string(home_dir.path().join("run/owner.lock"))
        .unwrap()
        .trim()
        .parse::<u32>()
        .unwrap();
    assert!(owner_pid > 0);

    let alias_status = Command::new(agent_mbx_bin())
        .args([
            "--home",
            &home_dir.path().to_string_lossy(),
            "--json",
            "daemon",
            "status",
        ])
        .env("MBX_HOME", home_dir.path())
        .output()
        .await
        .unwrap();
    let status_val = parse_json_stdout(&alias_status);
    assert_eq!(status_val["status"], "ok");

    // 2. Stop standalone daemon cleanly, plant stale sockets, start embedded hub (kcode mode).
    let stop_out = run_mbx(home_dir.path(), None, &[], &["--json", "daemon", "stop"]).await;
    assert_eq!(parse_json_stdout(&stop_out)["stopped"], true);

    fs::write(home_dir.path().join("run/mbx.sock"), b"stale").unwrap();
    fs::write(home_dir.path().join("run/admin.sock"), b"stale").unwrap();

    let mut cfg = MbxConfig::with_home(home_dir.path().to_path_buf());
    cfg.http_port = 0;
    cfg.scrub_mode = ScrubMode::Off;
    let embedded = match start_or_attach_hub(cfg, HubMode::Auto, HubExtensions::default())
        .await
        .unwrap()
    {
        HubHandle::Hosted(h) => h,
        HubHandle::Attached { .. } => panic!("expected embedded hub to claim stale home"),
    };

    // External CLI commands attach seamlessly to the embedded hub and persist state in mbx.db.
    let reg_a = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "register",
                "--agent-id",
                "handoff-a",
                "--project-dir",
                &home_dir.path().to_string_lossy(),
                "--summary",
                "Embedded sender",
            ],
        )
        .await,
    );
    let tok_a = reg_a["agent_token"].as_str().unwrap().to_owned();

    let reg_b = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "register",
                "--agent-id",
                "handoff-b",
                "--project-dir",
                &home_dir.path().to_string_lossy(),
                "--summary",
                "Handoff receiver",
            ],
        )
        .await,
    );
    let tok_b = reg_b["agent_token"].as_str().unwrap().to_owned();

    let _ = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "--agent",
                "handoff-a",
                "--token",
                &tok_a,
                "send",
                "--to",
                "handoff-b",
                "--subject",
                "Survive handoff",
                "--body",
                "Persisted across embedded -> standalone transition",
            ],
        )
        .await,
    );

    // Shut down embedded hub gracefully; next standalone CLI auto-starts standalone daemon on same mbx.db.
    embedded.shutdown_gracefully(Duration::from_secs(2)).await;

    let inbox_after = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "--agent",
                "handoff-b",
                "--token",
                &tok_b,
                "inbox",
                "--bodies",
            ],
        )
        .await,
    );
    let items = inbox_after["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["topic_or_subject"], "Survive handoff");
    assert_eq!(
        items[0]["body_md"],
        "Persisted across embedded -> standalone transition"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn w2_w3_auto_register_discovery_signatures_and_mcp_stdio_eof() {
    let home_dir = TempDir::new().unwrap();
    let repo1 = TempDir::new().unwrap();
    let repo2 = TempDir::new().unwrap();
    let _guard = DaemonCleanupGuard {
        home: home_dir.path().to_path_buf(),
    };

    // Repo 1 has .git/HEAD, Cargo.toml, and .mbx.toml.
    fs::create_dir_all(repo1.path().join(".git")).unwrap();
    fs::write(repo1.path().join(".git/HEAD"), "ref: refs/heads/feat/mbx\n").unwrap();
    fs::write(
        repo1.path().join("Cargo.toml"),
        "[package]\nname=\"demo\"\n",
    )
    .unwrap();
    fs::write(
        repo1.path().join(".mbx.toml"),
        "workspace = \"alpha\"\ndefault_capabilities = [\"rust-backend\"]\nsummary = \"From repo1 toml\"\n",
    )
    .unwrap();
    fs::write(repo2.path().join("package.json"), "{}\n").unwrap();

    // Register A in Repo 1 with model capabilities.
    let reg_a = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            Some(repo1.path()),
            &[],
            &[
                "--json",
                "register",
                "--agent-id",
                "agent-a",
                "--harness",
                "codex",
                "--model",
                "gpt-5.4",
                "--available-model",
                "gpt-5.4",
                "--available-model",
                "o3",
            ],
        )
        .await,
    );
    let tok_a = reg_a["agent_token"].as_str().unwrap().to_owned();
    assert_eq!(reg_a["card"]["git_branch"], "feat/mbx");
    assert_eq!(reg_a["card"]["summary"], "From repo1 toml");
    assert!(
        reg_a["card"]["detected_stack"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s == "rust")
    );

    // Verify Ed25519 signature on stored AgentCard.
    let card_a: mbx_types::AgentCard = serde_json::from_value(reg_a["card"].clone()).unwrap();
    mbx_crypto::verify_signature(
        &card_a.public_key,
        &card_a.canonical_signing_bytes(),
        &card_a.signature,
    )
    .expect("AgentCard Ed25519 signature must verify");

    // Register B in Repo 2 -> discovers A in newly_discovered_peers.
    let reg_b = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            Some(repo2.path()),
            &[],
            &[
                "--json",
                "register",
                "--agent-id",
                "agent-b",
                "--harness",
                "claude",
                "--summary",
                "Frontend peer",
            ],
        )
        .await,
    );
    let tok_b = reg_b["agent_token"].as_str().unwrap().to_owned();
    assert_eq!(reg_b["newly_discovered_peers"].as_array().unwrap().len(), 1);
    assert_eq!(
        reg_b["newly_discovered_peers"][0]["card"]["agent_id"],
        "agent-a"
    );

    // Ack peer_cursor for B -> discover --only-new is now empty.
    let cursor_b = reg_b["peer_cursor"].as_i64().unwrap().to_string();
    let _ = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            Some(repo2.path()),
            &[],
            &[
                "--json",
                "--agent",
                "agent-b",
                "--token",
                &tok_b,
                "ack",
                "--peer-cursor",
                &cursor_b,
            ],
        )
        .await,
    );
    let disc_new = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            Some(repo2.path()),
            &[],
            &[
                "--json",
                "--agent",
                "agent-b",
                "--token",
                &tok_b,
                "discover",
                "--only-new",
            ],
        )
        .await,
    );
    assert!(
        disc_new["newly_discovered_peers"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    // Advertise A with new task -> monotonic seq = 2.
    let adv_a = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            Some(repo1.path()),
            &[],
            &[
                "--json",
                "--agent",
                "agent-a",
                "--token",
                &tok_a,
                "advertise",
                "--task",
                "Shipping E2E",
            ],
        )
        .await,
    );
    assert_eq!(adv_a["card"]["seq"], 2);
    assert_eq!(adv_a["material_change"], true);

    // Spawn real `mbx mcp serve` over stdio pipes, call `server/discover` + `tools/call` (`mbx_discover`),
    // then close stdin -> auto-unregisters <1.5s and exits 0 cleanly!
    let mut mcp_child = Command::new(mbx_bin())
        .args([
            "--home",
            &home_dir.path().to_string_lossy(),
            "mcp",
            "serve",
            "--agent-id",
            "mcp-stdio-peer",
            "--harness",
            "claude",
        ])
        .current_dir(repo2.path())
        .env("MBX_HOME", home_dir.path())
        .env("MBX_HTTP_PORT", "0")
        .env("MBX_SCRUB_MODE", "off")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    let mut mcp_in = mcp_child.stdin.take().unwrap();
    let mut mcp_out = BufReader::new(mcp_child.stdout.take().unwrap());

    let discover_rpc = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "server/discover",
        "params": {
            "_meta": {
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientInfo": { "name": "e2e", "version": "1.0" },
                "io.modelcontextprotocol/clientCapabilities": {}
            }
        }
    });
    mcp_in
        .write_all(format!("{discover_rpc}\n").as_bytes())
        .await
        .unwrap();
    mcp_in.flush().await.unwrap();

    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(3), mcp_out.read_line(&mut line))
        .await
        .expect("MCP server/discover response within 3s")
        .unwrap();
    let mcp_resp: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(mcp_resp["id"], 1);
    assert!(
        mcp_resp["result"]["capabilities"]["extensions"]["io.modelcontextprotocol/skills"]
            .is_object()
    );

    // Call `mbx_discover` over the same MCP stdio session.
    let tool_rpc = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": {
            "name": "mbx_discover",
            "arguments": {},
            "_meta": {
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientInfo": { "name": "e2e", "version": "1.0" },
                "io.modelcontextprotocol/clientCapabilities": {}
            }
        }
    });
    mcp_in
        .write_all(format!("{tool_rpc}\n").as_bytes())
        .await
        .unwrap();
    mcp_in.flush().await.unwrap();

    line.clear();
    tokio::time::timeout(Duration::from_secs(3), mcp_out.read_line(&mut line))
        .await
        .expect("MCP tools/call response within 3s")
        .unwrap();
    let tool_resp: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(tool_resp["id"], 2);
    assert_ne!(tool_resp["result"]["isError"], true);
    assert!(tool_resp["result"]["structuredContent"]["peers"].is_array());

    // Confirm `mcp-stdio-peer` is active in discovery.
    let disc =
        parse_json_stdout(&run_mbx(home_dir.path(), None, &[], &["--json", "discover"]).await);
    assert!(
        disc["peers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["card"]["agent_id"] == "mcp-stdio-peer")
    );

    // Close stdin EOF -> MCP stdio server MUST unregister cleanly and exit 0 within 2s.
    drop(mcp_in);
    let mcp_status = tokio::time::timeout(Duration::from_secs(3), mcp_child.wait())
        .await
        .expect("mbx mcp serve must exit on stdin EOF")
        .unwrap();
    assert!(mcp_status.success(), "mcp exit status: {mcp_status:?}");

    let after_eof =
        parse_json_stdout(&run_mbx(home_dir.path(), None, &[], &["--json", "discover"]).await);
    assert!(
        !after_eof["peers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["card"]["agent_id"] == "mcp-stdio-peer"),
        "mcp-stdio-peer must be offline immediately after stdin EOF"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn w4_w5_pubsub_asec_scrub_anti_spoof_loop_guard_and_wake_steer() {
    let home_dir = TempDir::new().unwrap();
    let asec_dir = TempDir::new().unwrap();
    fs::create_dir_all(asec_dir.path().join("run")).unwrap();
    let asec_sock = asec_dir.path().join("run/agent.sock");

    // 1. Start mock `asec` blind scrubber UDS server.
    let asec_listener = UnixListener::bind(&asec_sock).unwrap();
    let asec_task = tokio::spawn(async move {
        while let Ok((stream, _)) = asec_listener.accept().await {
            tokio::spawn(async move {
                let svc = service_fn(|req: Request<hyper::body::Incoming>| async move {
                    let bytes = req.into_body().collect().await.unwrap().to_bytes();
                    let val: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                    let text = val["text"].as_str().unwrap_or("");
                    let (out, count) = if text.contains("sk-super-secret-999") {
                        (
                            text.replace("sk-super-secret-999", "[REDACTED:API_KEY]"),
                            1usize,
                        )
                    } else {
                        (text.to_owned(), 0usize)
                    };
                    let body =
                        serde_json::json!({ "text": out, "redacted_count": count }).to_string();
                    Ok::<_, std::convert::Infallible>(
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(header::CONTENT_TYPE, "application/json")
                            .body(Full::new(Bytes::from(body)))
                            .unwrap(),
                    )
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    // 2. Start mock Codex WS server (records turn/start and turn/steer).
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

    // 3. Start mock OpenCode HTTP server.
    let oc_wakes = Arc::new(Mutex::new(Vec::<String>::new()));
    let oc_wakes_srv = oc_wakes.clone();
    let oc_app = Router::new().route(
        "/session/{id}/prompt_async",
        post(
            move |axum::extract::Path(id): axum::extract::Path<String>,
                  Json(body): Json<serde_json::Value>| {
                let wakes = oc_wakes_srv.clone();
                async move {
                    let prompt = body["parts"][0]["text"].as_str().unwrap_or("").to_owned();
                    wakes.lock().unwrap().push(format!("{id}:{prompt}"));
                    StatusCode::ACCEPTED
                }
            },
        ),
    );
    let oc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let oc_addr = oc_listener.local_addr().unwrap();
    let oc_srv = tokio::spawn(async move {
        let _ = axum::serve(oc_listener, oc_app).await;
    });

    // 4. Start hub wired to mock `asec`.
    let mut cfg = MbxConfig::with_home(home_dir.path().to_path_buf());
    cfg.http_port = 0;
    cfg.scrub_mode = ScrubMode::Asec;
    cfg.scrub_asec_home = asec_dir.path().to_path_buf();
    let hub = start_daemon_hub(cfg, false).await.unwrap();

    let sender = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "register",
                "--agent-id",
                "sender-a",
                "--summary",
                "Sender",
            ],
        )
        .await,
    );
    let tok_sender = sender["agent_token"].as_str().unwrap().to_owned();

    let codex_ep = format!("ws://{codex_addr}");
    let codex = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "register",
                "--agent-id",
                "codex-peer",
                "--harness",
                "codex",
                "--wake-strategy",
                "codex-ws",
                "--wake-endpoint",
                &codex_ep,
                "--wake-target",
                "thr-42",
                "--wake-cooldown",
                "0",
            ],
        )
        .await,
    );
    let tok_codex = codex["agent_token"].as_str().unwrap().to_owned();
    let _ = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "--agent",
                "codex-peer",
                "--token",
                &tok_codex,
                "advertise",
                "--status",
                "idle",
            ],
        )
        .await,
    );

    let oc_ep = format!("http://{oc_addr}");
    let oc = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "register",
                "--agent-id",
                "opencode-peer",
                "--harness",
                "opencode",
                "--wake-strategy",
                "open-code-http",
                "--wake-endpoint",
                &oc_ep,
                "--wake-target",
                "sess-7",
                "--wake-cooldown",
                "0",
            ],
        )
        .await,
    );
    let tok_oc = oc["agent_token"].as_str().unwrap().to_owned();
    let _ = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "--agent",
                "opencode-peer",
                "--token",
                &tok_oc,
                "advertise",
                "--status",
                "idle",
            ],
        )
        .await,
    );

    let unsub = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &["--json", "register", "--agent-id", "unsub-peer"],
        )
        .await,
    );
    let tok_unsub = unsub["agent_token"].as_str().unwrap().to_owned();

    // Subscribe ONLY opencode-peer to sender-a's `schema/*` topic.
    let _ = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "--agent",
                "opencode-peer",
                "--token",
                &tok_oc,
                "subscribe",
                "--publisher",
                "sender-a",
                "--topic",
                "schema/*",
            ],
        )
        .await,
    );

    // Publish high-severity update containing secret -> redacted via asec, delivered ONLY to opencode-peer, wakes OpenCode!
    let pub_resp = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "--agent",
                "sender-a",
                "--token",
                &tok_sender,
                "publish",
                "--topic",
                "schema/v2",
                "--severity",
                "high",
                "--summary",
                "Migrated key sk-super-secret-999 safely",
            ],
        )
        .await,
    );
    assert_eq!(pub_resp["delivered_to_subscribers"], 1);
    assert_eq!(pub_resp["redacted_count"], 1);
    assert_eq!(
        pub_resp["event"]["summary"],
        "Migrated key [REDACTED:API_KEY] safely"
    );
    assert_eq!(oc_wakes.lock().unwrap().len(), 1);

    // Unsubscribed peer gets zero updates.
    let unsub_inbox = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "--agent",
                "unsub-peer",
                "--token",
                &tok_unsub,
                "inbox",
            ],
        )
        .await,
    );
    assert!(unsub_inbox["items"].as_array().unwrap().is_empty());

    // Direct message wakes idle codex-peer (`turn/start`) + scrubs secret.
    let dm1 = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "--agent",
                "sender-a",
                "--token",
                &tok_sender,
                "send",
                "--to",
                "codex-peer",
                "--subject",
                "Idle wake",
                "--body",
                "Check sk-super-secret-999 now",
                "--max-hops",
                "2",
            ],
        )
        .await,
    );
    assert_eq!(dm1["redacted_count"], 1);
    assert_eq!(dm1["message"]["body_md"], "Check [REDACTED:API_KEY] now");
    assert_eq!(dm1["wake_results"][0]["status"], "woken");
    let thread_id = dm1["message"]["thread_id"].as_str().unwrap().to_owned();
    let msg1_id = dm1["message"]["message_id"].as_str().unwrap().to_owned();

    // Mark codex-peer busy -> urgent DM dispatches `turn/steer`.
    let _ = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "--agent",
                "codex-peer",
                "--token",
                &tok_codex,
                "advertise",
                "--status",
                "busy",
            ],
        )
        .await,
    );
    let dm_urgent = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "--agent",
                "sender-a",
                "--token",
                &tok_sender,
                "send",
                "--to",
                "codex-peer",
                "--subject",
                "Stop deploy",
                "--body",
                "Urgent steer!",
                "--priority",
                "urgent",
            ],
        )
        .await,
    );
    assert_eq!(dm_urgent["wake_results"][0]["status"], "steered");
    assert_eq!(
        *codex_methods.lock().unwrap(),
        vec!["turn/start", "turn/steer"]
    );

    // Anti-spoofing: bad token for codex-peer exits 3 (Forbidden).
    let spoof = run_mbx(
        home_dir.path(),
        None,
        &[],
        &[
            "--json",
            "--agent",
            "codex-peer",
            "--token",
            "mbx_ag_wrong_token",
            "send",
            "--to",
            "sender-a",
            "--subject",
            "Spoof",
            "--body",
            "Should fail",
        ],
    )
    .await;
    assert_eq!(spoof.status.code(), Some(3));

    // Loop guard: replying to msg1 (hop 0, max_hops 2) creates hop 1, then replying again (hop 2) fails!
    let reply1 = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "--agent",
                "codex-peer",
                "--token",
                &tok_codex,
                "send",
                "--to",
                "sender-a",
                "--subject",
                "Re: Idle wake",
                "--body",
                "Hop 1",
                "--thread",
                &thread_id,
                "--reply-to",
                &msg1_id,
                "--max-hops",
                "2",
            ],
        )
        .await,
    );
    let reply1_id = reply1["message"]["message_id"].as_str().unwrap().to_owned();
    let hop_blocked = run_mbx(
        home_dir.path(),
        None,
        &[],
        &[
            "--json",
            "--agent",
            "sender-a",
            "--token",
            &tok_sender,
            "send",
            "--to",
            "codex-peer",
            "--subject",
            "Re: Re: Idle wake",
            "--body",
            "Hop 2 should block",
            "--thread",
            &thread_id,
            "--reply-to",
            &reply1_id,
            "--max-hops",
            "2",
        ],
    )
    .await;
    assert!(!hop_blocked.status.success());
    let blocked_json: serde_json::Value = serde_json::from_slice(&hop_blocked.stdout).unwrap();
    assert_eq!(blocked_json["error"]["code"], "loop_guard_exceeded");
    assert!(
        blocked_json["error"]["message"]
            .as_str()
            .unwrap()
            .contains("hop_count 2 reached max_hops 2")
    );

    // Graceful asec degradation: stop mock asec + remove socket -> send still succeeds cleanly!
    asec_task.abort();
    let _ = fs::remove_file(&asec_sock);
    let degraded_send = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "--agent",
                "sender-a",
                "--token",
                &tok_sender,
                "send",
                "--to",
                "unsub-peer",
                "--subject",
                "After asec stop",
                "--body",
                "Still delivered cleanly",
            ],
        )
        .await,
    );
    assert_eq!(degraded_send["delivered_to"][0], "unsub-peer");

    codex_srv.abort();
    oc_srv.abort();
    hub.shutdown_gracefully(Duration::from_secs(2)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn w6_w7_inbox_blobs_corrupt_integrity_wait_hooks_and_doctor() {
    let home_dir = TempDir::new().unwrap();
    let work_dir = TempDir::new().unwrap();

    let mut cfg = MbxConfig::with_home(home_dir.path().to_path_buf());
    cfg.http_port = 0;
    cfg.scrub_mode = ScrubMode::Off;
    let hub = start_daemon_hub(cfg, false).await.unwrap();

    let reg_a = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            Some(work_dir.path()),
            &[],
            &["--json", "register", "--agent-id", "w6-a"],
        )
        .await,
    );
    let tok_a = reg_a["agent_token"].as_str().unwrap().to_owned();

    let reg_b = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            Some(work_dir.path()),
            &[],
            &["--json", "register", "--agent-id", "w6-b"],
        )
        .await,
    );
    let tok_b = reg_b["agent_token"].as_str().unwrap().to_owned();
    let cursor_b = reg_b["peer_cursor"].as_i64().unwrap().to_string();
    let _ = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            Some(work_dir.path()),
            &[],
            &[
                "--json",
                "--agent",
                "w6-b",
                "--token",
                &tok_b,
                "ack",
                "--peer-cursor",
                &cursor_b,
            ],
        )
        .await,
    );

    // Hook when clean -> exit 0 + empty stdout.
    let clean_hook = run_mbx(
        home_dir.path(),
        Some(work_dir.path()),
        &[],
        &[
            "--agent", "w6-b", "--token", &tok_b, "check", "--hook", "--mode", "pre-tool",
        ],
    )
    .await;
    assert!(clean_hook.status.success());
    assert!(clean_hook.stdout.is_empty());

    // Upload attachment via `--attach` on send, verify preview-only non-destructive inbox + blob verify + corruption code 4.
    let attach_file = work_dir.path().join("trace.log");
    fs::write(&attach_file, b"stack trace payload bytes").unwrap();

    let sent = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            Some(work_dir.path()),
            &[],
            &[
                "--json",
                "--agent",
                "w6-a",
                "--token",
                &tok_a,
                "send",
                "--to",
                "w6-b",
                "--subject",
                "Attached log",
                "--body",
                &"x".repeat(250),
                "--attach",
                &attach_file.to_string_lossy(),
            ],
        )
        .await,
    );
    let blob_sha = sent["message"]["blobs"][0]["sha256"]
        .as_str()
        .unwrap()
        .to_owned();
    let msg_id = sent["message"]["message_id"].as_str().unwrap().to_owned();

    // Default inbox preview mode: <= 120 chars, body_md omitted, unread count remains 1 across repeat reads.
    let inbox1 = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            Some(work_dir.path()),
            &[],
            &["--json", "--agent", "w6-b", "--token", &tok_b, "inbox"],
        )
        .await,
    );
    assert_eq!(inbox1["_mbx"]["unread_messages"], 1);
    assert!(inbox1["items"][0].get("body_md").is_none());
    assert!(
        inbox1["items"][0]["preview"]
            .as_str()
            .unwrap()
            .chars()
            .count()
            <= 120
    );

    let inbox2 = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            Some(work_dir.path()),
            &[],
            &["--json", "--agent", "w6-b", "--token", &tok_b, "inbox"],
        )
        .await,
    );
    assert_eq!(inbox2["_mbx"]["unread_messages"], 1);

    // Hook now emits valid PreToolUse and Stop JSON!
    let pre_hook = run_mbx(
        home_dir.path(),
        Some(work_dir.path()),
        &[],
        &[
            "--agent", "w6-b", "--token", &tok_b, "check", "--hook", "--mode", "pre-tool",
        ],
    )
    .await;
    let pre_val = parse_json_stdout(&pre_hook);
    assert_eq!(pre_val["hookSpecificOutput"]["hookEventName"], "PreToolUse");

    let stop_hook = run_mbx(
        home_dir.path(),
        Some(work_dir.path()),
        &[],
        &[
            "--agent", "w6-b", "--token", &tok_b, "check", "--hook", "--mode", "stop",
        ],
    )
    .await;
    let stop_val = parse_json_stdout(&stop_hook);
    assert_eq!(stop_val["decision"], "block");

    // Fetch blob cleanly -> matches original bytes.
    let blob_out = run_mbx(
        home_dir.path(),
        Some(work_dir.path()),
        &[],
        &["blob", "get", &blob_sha],
    )
    .await;
    assert!(blob_out.status.success());
    assert_eq!(blob_out.stdout, b"stack trace payload bytes");

    // Corrupt blob on disk -> `mbx blob get` MUST fail with exit code 4 (IntegrityError).
    fs::write(home_dir.path().join("blobs").join(&blob_sha), b"CORRUPTED").unwrap();
    let corrupt_out = run_mbx(
        home_dir.path(),
        Some(work_dir.path()),
        &[],
        &["blob", "get", &blob_sha],
    )
    .await;
    assert_eq!(corrupt_out.status.code(), Some(4));

    // Ack message, then test `mbx wait --timeout 1 --fail-on-timeout` exits with code 5.
    let _ = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            Some(work_dir.path()),
            &[],
            &[
                "--json",
                "--agent",
                "w6-b",
                "--token",
                &tok_b,
                "ack",
                "--messages",
                &msg_id,
            ],
        )
        .await,
    );
    let wait_to = run_mbx(
        home_dir.path(),
        Some(work_dir.path()),
        &[],
        &[
            "--json",
            "--agent",
            "w6-b",
            "--token",
            &tok_b,
            "wait",
            "--timeout",
            "1",
            "--fail-on-timeout",
        ],
    )
    .await;
    assert_eq!(wait_to.status.code(), Some(5));

    // Immediate wake on `mbx wait` when sender sends a message while B is waiting.
    let home_for_wait = home_dir.path().to_path_buf();
    let tok_b_wait = tok_b.clone();
    let wait_handle = tokio::spawn(async move {
        let t0 = Instant::now();
        let out = run_mbx(
            &home_for_wait,
            None,
            &[],
            &[
                "--json",
                "--agent",
                "w6-b",
                "--token",
                &tok_b_wait,
                "wait",
                "--timeout",
                "5",
            ],
        )
        .await;
        (t0.elapsed(), out)
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let _ = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "--agent",
                "w6-a",
                "--token",
                &tok_a,
                "send",
                "--to",
                "w6-b",
                "--subject",
                "Wake wait",
                "--body",
                "Hello immediately",
            ],
        )
        .await,
    );
    let (elapsed, wait_ok) = wait_handle.await.unwrap();
    let wait_val = parse_json_stdout(&wait_ok);
    assert_eq!(wait_val["timed_out"], false);
    assert!(elapsed < Duration::from_secs(3));

    // Doctor with --setup-harnesses passes cleanly.
    let doc = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &["--json", "doctor", "--setup-harnesses"],
        )
        .await,
    );
    assert_eq!(doc["ok"], true);
    assert!(
        doc["setup_snippets"]
            .as_str()
            .unwrap()
            .contains("PreToolUse")
    );

    hub.shutdown_gracefully(Duration::from_secs(2)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn w8_w9_security_mcp_http_audit_tamper_debug_window_and_watch() {
    let home_dir = TempDir::new().unwrap();
    let mut cfg = MbxConfig::with_home(home_dir.path().to_path_buf());
    cfg.http_port = 0;
    cfg.scrub_mode = ScrubMode::Off;
    let hub = start_daemon_hub(cfg, false).await.unwrap();
    let tcp_addr = hub.tcp_addr().unwrap();
    let token = hub.bearer_token().to_owned();

    // 1. Loopback TCP security matrix: /admin -> 404, Origin -> 403, bad Host -> 403, no Bearer -> 401.
    let http = reqwest::Client::new();
    let admin_tcp = http
        .get(format!("http://{tcp_addr}/admin/v1/status"))
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .send()
        .await
        .unwrap();
    assert_eq!(admin_tcp.status(), StatusCode::NOT_FOUND);

    let origin_tcp = http
        .get(format!("http://{tcp_addr}/v1/agents"))
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::ORIGIN, "https://evil.example")
        .send()
        .await
        .unwrap();
    assert_eq!(origin_tcp.status(), StatusCode::FORBIDDEN);

    let no_bearer = http
        .get(format!("http://{tcp_addr}/v1/agents"))
        .send()
        .await
        .unwrap();
    assert_eq!(no_bearer.status(), StatusCode::UNAUTHORIZED);

    // Raw TCP Host header DNS rebinding test -> 403.
    let raw_stream = tokio::net::TcpStream::connect(tcp_addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(raw_stream))
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let bad_host_resp = sender
        .send_request(
            Request::builder()
                .uri("/v1/agents")
                .header(header::HOST, "rebind.evil.com:8775")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_host_resp.status(), StatusCode::FORBIDDEN);

    // 2. Live debug window: disabled by default (exit 3), toggle on via admin.sock, inspect JSON.
    let dbg_off = run_mbx(home_dir.path(), None, &[], &["--json", "admin", "debug"]).await;
    assert_eq!(dbg_off.status.code(), Some(3));

    let toggle_on = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &["--json", "admin", "debug-toggle", "--enable"],
        )
        .await,
    );
    assert_eq!(toggle_on["debug_enabled"], true);

    let dbg_on = parse_json_stdout(
        &run_mbx(home_dir.path(), None, &[], &["--json", "admin", "debug"]).await,
    );
    assert_eq!(dbg_on["status"]["debug_enabled"], true);
    assert!(!dbg_on.to_string().contains(&token));

    // 3. `mbx watch --json --max-events 1` streams live peer_joined event cleanly.
    let home_watch = home_dir.path().to_path_buf();
    let watch_task = tokio::spawn(async move {
        run_mbx(
            &home_watch,
            None,
            &[],
            &["--json", "watch", "--max-events", "1"],
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let reg = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &["--json", "register", "--agent-id", "w8-peer"],
        )
        .await,
    );
    let tok = reg["agent_token"].as_str().unwrap().to_owned();
    let watch_out = watch_task.await.unwrap();
    assert!(watch_out.status.success());
    let watch_line = String::from_utf8_lossy(&watch_out.stdout);
    assert!(
        watch_line.contains("\"event\":\"peer_joined\""),
        "got: {watch_line}"
    );

    // 4. W9 Phase 2 structural primitives check on published causal feed event.
    let pub_ev = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "--agent",
                "w8-peer",
                "--token",
                &tok,
                "publish",
                "--topic",
                "phase2/check",
                "--summary",
                "Hash-linked feed",
            ],
        )
        .await,
    );
    assert_eq!(pub_ev["event"]["publisher_seq"], 1);
    assert_eq!(pub_ev["event"]["prev_hash"].as_str().unwrap().len(), 64);
    assert_eq!(pub_ev["event"]["entry_hash"].as_str().unwrap().len(), 64);
    assert!(
        pub_ev["event"]["signature"]
            .as_str()
            .unwrap()
            .starts_with("ed25519:")
    );

    // 5. Audit hash-chain verification passes, then detects tampering on line 2 with exit code 4.
    let audit_ok = parse_json_stdout(
        &run_mbx(home_dir.path(), None, &[], &["--json", "audit", "--verify"]).await,
    );
    assert_eq!(audit_ok["valid"], true);

    let audit_path = home_dir.path().join("audit.jsonl");
    let raw_audit = fs::read_to_string(&audit_path).unwrap();
    let mut lines: Vec<String> = raw_audit.lines().map(ToOwned::to_owned).collect();
    assert!(lines.len() >= 2, "expected at least 2 audit entries");
    lines[1] = lines[1].replace("allowed", "TAMPERED");
    fs::write(&audit_path, format!("{}\n", lines.join("\n"))).unwrap();

    let audit_bad = run_mbx(home_dir.path(), None, &[], &["--json", "audit", "--verify"]).await;
    assert_eq!(audit_bad.status.code(), Some(4));
    let bad_val: serde_json::Value = serde_json::from_slice(&audit_bad.stdout).unwrap();
    assert_eq!(bad_val["valid"], false);
    assert_eq!(bad_val["first_bad_line"], 2);

    hub.shutdown_gracefully(Duration::from_secs(2)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_text_ux_never_leaves_empty_states_silent_and_renders_inbox_bodies_and_wait_status() {
    let home_dir = TempDir::new().unwrap();
    let work_dir = TempDir::new().unwrap();

    // 1. Offline admin gives friendly message; offline audit returns explicit empty notice.
    let offline_admin = run_mbx(home_dir.path(), None, &[], &["admin", "status"]).await;
    assert!(!offline_admin.status.success());
    assert!(
        String::from_utf8_lossy(&offline_admin.stderr).contains("mbx daemon is not running"),
        "got stderr: {}",
        String::from_utf8_lossy(&offline_admin.stderr)
    );

    let offline_audit = run_mbx(home_dir.path(), None, &[], &["audit"]).await;
    assert!(offline_audit.status.success());
    assert!(String::from_utf8_lossy(&offline_audit.stdout).contains("No matching audit entries."));

    // 2. Start hub and verify empty states for discover, threads, inbox, subscriptions (after unsubscribing default).
    let mut cfg = MbxConfig::with_home(home_dir.path().to_path_buf());
    cfg.http_port = 0;
    cfg.scrub_mode = ScrubMode::Off;
    let hub = start_daemon_hub(cfg, false).await.unwrap();

    let empty_disc = run_mbx(home_dir.path(), None, &[], &["discover"]).await;
    assert!(empty_disc.status.success());
    assert!(String::from_utf8_lossy(&empty_disc.stdout).contains("No active peers found"));

    let empty_threads = run_mbx(home_dir.path(), None, &[], &["threads"]).await;
    assert!(empty_threads.status.success());
    assert!(String::from_utf8_lossy(&empty_threads.stdout).contains("No threads yet."));

    let reg = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            Some(work_dir.path()),
            &[],
            &["--json", "register", "--agent-id", "ux-peer"],
        )
        .await,
    );
    let tok = reg["agent_token"].as_str().unwrap().to_owned();
    let default_sub = reg["default_subscription_id"].as_str().unwrap().to_owned();

    let empty_inbox = run_mbx(
        home_dir.path(),
        None,
        &[],
        &["--agent", "ux-peer", "--token", &tok, "inbox"],
    )
    .await;
    assert!(empty_inbox.status.success());
    assert!(String::from_utf8_lossy(&empty_inbox.stdout).contains("Inbox is empty"));

    let _ = run_mbx(
        home_dir.path(),
        None,
        &[],
        &[
            "--agent",
            "ux-peer",
            "--token",
            &tok,
            "unsubscribe",
            &default_sub,
        ],
    )
    .await;
    let empty_subs = run_mbx(
        home_dir.path(),
        None,
        &[],
        &["--agent", "ux-peer", "--token", &tok, "subscriptions"],
    )
    .await;
    assert!(empty_subs.status.success());
    assert!(String::from_utf8_lossy(&empty_subs.stdout).contains("No active subscriptions."));

    // 3. Send message with attachment -> `mbx inbox --bodies` prints BOTH full body AND blob SHA!
    let attach = work_dir.path().join("notes.txt");
    fs::write(&attach, b"hello attachment").unwrap();
    let sent_ux = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "--agent",
                "ux-peer",
                "--token",
                &tok,
                "send",
                "--to",
                "ux-peer",
                "--subject",
                "Body check",
                "--body",
                "FULL_BODY_LINE_1\nFULL_BODY_LINE_2",
                "--attach",
                &attach.to_string_lossy(),
            ],
        )
        .await,
    );
    let ux_msg_id = sent_ux["message"]["message_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let inbox_bodies = run_mbx(
        home_dir.path(),
        None,
        &[],
        &["--agent", "ux-peer", "--token", &tok, "inbox", "--bodies"],
    )
    .await;
    assert!(inbox_bodies.status.success());
    let body_out = String::from_utf8_lossy(&inbox_bodies.stdout);
    assert!(body_out.contains("FULL_BODY_LINE_1"), "got: {body_out}");
    assert!(body_out.contains("FULL_BODY_LINE_2"), "got: {body_out}");
    assert!(body_out.contains("blob: notes.txt"), "got: {body_out}");

    // Ack the processed message so the inbox is clean before verifying timeout UX.
    let _ = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "--agent",
                "ux-peer",
                "--token",
                &tok,
                "ack",
                "--messages",
                &ux_msg_id,
            ],
        )
        .await,
    );

    // 4. `mbx wait --timeout 1` emits waiting status on stderr and explicit timeout on stdout.
    let wait_out = run_mbx(
        home_dir.path(),
        None,
        &[],
        &[
            "--agent",
            "ux-peer",
            "--token",
            &tok,
            "wait",
            "--timeout",
            "1",
        ],
    )
    .await;
    assert!(wait_out.status.success());
    assert!(String::from_utf8_lossy(&wait_out.stderr).contains("Waiting up to 1s"));
    assert!(String::from_utf8_lossy(&wait_out.stdout).contains("timed out after 1s"));

    hub.shutdown_gracefully(Duration::from_secs(2)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watch_fails_fast_when_daemon_offline_detects_harness_models_and_errors_on_disconnect() {
    let home_dir = TempDir::new().unwrap();
    let fake_user_home = TempDir::new().unwrap();
    let work_dir = TempDir::new().unwrap();
    let _guard = DaemonCleanupGuard {
        home: home_dir.path().to_path_buf(),
    };

    // 1. Offline `mbx watch` MUST fail fast (< 2s) and NEVER auto-start a daemon.
    let t0 = Instant::now();
    let offline_watch = run_mbx(home_dir.path(), None, &[], &["watch"]).await;
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "offline watch took too long: {:?}",
        t0.elapsed()
    );
    assert_eq!(offline_watch.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&offline_watch.stderr).contains("mbx daemon is not running"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&offline_watch.stderr)
    );
    assert!(
        !home_dir.path().join("run/mbx.sock").exists(),
        "mbx watch must not auto-start daemon"
    );

    // 2. Stale sockets left behind after crash: BOTH `watch` and `admin status` fail cleanly.
    fs::create_dir_all(home_dir.path().join("run")).unwrap();
    fs::write(home_dir.path().join("run/mbx.sock"), b"stale").unwrap();
    fs::write(home_dir.path().join("run/admin.sock"), b"stale").unwrap();

    let stale_watch = run_mbx(home_dir.path(), None, &[], &["watch"]).await;
    assert_eq!(stale_watch.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&stale_watch.stderr).contains("mbx daemon is not running"));

    let stale_admin = run_mbx(home_dir.path(), None, &[], &["admin", "status"]).await;
    assert_eq!(stale_admin.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&stale_admin.stderr).contains("mbx daemon is not running"));

    // 3. Configure fake harness model configs under fake HOME and start real daemon.
    fs::create_dir_all(fake_user_home.path().join(".gemini/antigravity-cli")).unwrap();
    fs::write(
        fake_user_home
            .path()
            .join(".gemini/antigravity-cli/settings.json"),
        r#"{"model":"Gemini 4 Neon (XHigh)"}"#,
    )
    .unwrap();
    fs::create_dir_all(fake_user_home.path().join(".codex")).unwrap();
    fs::write(
        fake_user_home.path().join(".codex/config.toml"),
        "model = \"gpt-6.2-astra\"\n",
    )
    .unwrap();
    let fake_home_str = fake_user_home.path().to_string_lossy().into_owned();

    let start_out = run_mbx(home_dir.path(), None, &[], &["daemon", "start"]).await;
    assert!(
        start_out.status.success(),
        "daemon start failed: {}",
        String::from_utf8_lossy(&start_out.stderr)
    );

    // 4. Launch real `mbx mcp serve --harness agy` under fake HOME -> auto-registers with detected model!
    let mut mcp_child = Command::new(mbx_bin())
        .args([
            "--home",
            &home_dir.path().to_string_lossy(),
            "mcp",
            "serve",
            "--agent-id",
            "agy-auto-model",
            "--harness",
            "agy",
        ])
        .current_dir(work_dir.path())
        .env("HOME", &fake_home_str)
        .env_remove("ANTIGRAVITY_APP_DATA_DIR")
        .env_remove("MBX_MODEL")
        .env_remove("AGY_MODEL")
        .env_remove("ANTIGRAVITY_MODEL")
        .env("MBX_HOME", home_dir.path())
        .env("MBX_HTTP_PORT", "0")
        .env("MBX_SCRUB_MODE", "off")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    // Wait briefly for auto-registration to land, then verify `discover` and `watch` both report model!
    let mut found_model = false;
    for _ in 0..40 {
        let disc =
            parse_json_stdout(&run_mbx(home_dir.path(), None, &[], &["--json", "discover"]).await);
        if let Some(peers) = disc["peers"].as_array()
            && peers.iter().any(|p| {
                p["card"]["agent_id"] == "agy-auto-model"
                    && p["card"]["runtime"]["current_model"] == "Gemini 4 Neon (XHigh)"
            })
        {
            found_model = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        found_model,
        "mbx mcp serve --harness agy must auto-detect and register current_model"
    );

    // 5. Start text-mode `mbx watch --max-events 2`: startup banner lists agy-auto-model with model,
    //    then `mbx register --harness codex` + `mbx advertise --model o3` emit peer.joined + peer.updated with models!
    let home_watch = home_dir.path().to_path_buf();
    let watch_events_task = tokio::spawn(async move {
        run_mbx(&home_watch, None, &[], &["watch", "--max-events", "2"]).await
    });
    tokio::time::sleep(Duration::from_millis(200)).await;

    let reg_codex = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            Some(work_dir.path()),
            &[("HOME", &fake_home_str), ("MBX_MODEL", "")],
            &[
                "--json",
                "register",
                "--agent-id",
                "codex-auto-model",
                "--harness",
                "codex",
            ],
        )
        .await,
    );
    let tok_codex = reg_codex["agent_token"].as_str().unwrap().to_owned();
    assert_eq!(
        reg_codex["card"]["runtime"]["current_model"],
        "gpt-6.2-astra"
    );

    let _ = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            Some(work_dir.path()),
            &[],
            &[
                "--json",
                "--agent",
                "codex-auto-model",
                "--token",
                &tok_codex,
                "advertise",
                "--model",
                "o3",
                "--task",
                "Auditing",
            ],
        )
        .await,
    );

    let watch_out = watch_events_task.await.unwrap();
    assert!(watch_out.status.success());
    let watch_stdout = String::from_utf8_lossy(&watch_out.stdout);
    assert!(
        watch_stdout.contains("online: agy-auto-model (agy)")
            && watch_stdout.contains("model=\"Gemini 4 Neon (XHigh)\""),
        "online banner missing agy model:\n{watch_stdout}"
    );
    assert!(
        watch_stdout.contains("peer.joined") && watch_stdout.contains("model=gpt-6.2-astra"),
        "peer.joined missing auto-detected codex model:\n{watch_stdout}"
    );
    assert!(
        watch_stdout.contains("peer.updated") && watch_stdout.contains("model=o3"),
        "peer.updated missing updated model:\n{watch_stdout}"
    );

    // Cleanly close MCP child before stopping daemon.
    drop(mcp_child.stdin.take());
    let _ = tokio::time::timeout(Duration::from_secs(3), mcp_child.wait()).await;

    // 6. Start unbounded `mbx watch`, then stop daemon -> watch exits non-zero with disconnect error!
    let home_disc = home_dir.path().to_path_buf();
    let live_watch_task =
        tokio::spawn(async move { run_mbx(&home_disc, None, &[], &["watch"]).await });
    tokio::time::sleep(Duration::from_millis(250)).await;

    let stop_out = run_mbx(home_dir.path(), None, &[], &["daemon", "stop"]).await;
    assert!(stop_out.status.success());

    let disc_out = tokio::time::timeout(Duration::from_secs(5), live_watch_task)
        .await
        .expect("watch must terminate promptly when daemon stops")
        .unwrap();
    assert_eq!(disc_out.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&disc_out.stderr).contains("disconnected"),
        "expected disconnect message on stderr, got: {}",
        String::from_utf8_lossy(&disc_out.stderr)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mcp_session_hints_hooks_eviction_rejoin_inbox_feeds_wait_and_clean_errors() {
    let home_dir = TempDir::new().unwrap();
    let work_dir = TempDir::new().unwrap();
    let _guard = DaemonCleanupGuard {
        home: home_dir.path().to_path_buf(),
    };

    assert!(
        run_mbx(home_dir.path(), None, &[], &["daemon", "start"])
            .await
            .status
            .success()
    );

    // 1. Start `mbx mcp serve --harness claude` in work_dir -> persists session hint so
    //    `mbx check --hook` and `mbx inbox` work automatically in work_dir!
    let mut mcp_child = Command::new(mbx_bin())
        .args([
            "--home",
            &home_dir.path().to_string_lossy(),
            "mcp",
            "serve",
            "--agent-id",
            "claude-hook-peer",
            "--harness",
            "claude",
        ])
        .current_dir(work_dir.path())
        .env("MBX_HOME", home_dir.path())
        .env("MBX_HTTP_PORT", "0")
        .env("MBX_SCRUB_MODE", "off")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut mcp_in = mcp_child.stdin.take().unwrap();
    let mut mcp_out = BufReader::new(mcp_child.stdout.take().unwrap());

    // Wait for auto-registration.
    for _ in 0..40 {
        let disc =
            parse_json_stdout(&run_mbx(home_dir.path(), None, &[], &["--json", "discover"]).await);
        if disc["peers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["card"]["agent_id"] == "claude-hook-peer")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let sender = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &["--json", "register", "--agent-id", "peer-sender"],
        )
        .await,
    );
    let tok_sender = sender["agent_token"].as_str().unwrap().to_owned();

    let _ = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &[
                "--json",
                "--agent",
                "peer-sender",
                "--token",
                &tok_sender,
                "send",
                "--to",
                "claude-hook-peer",
                "--subject",
                "Hook delivery",
                "--body",
                "Should fire PreToolUse and Stop hooks",
            ],
        )
        .await,
    );

    // Claude Code hooks MUST fire using the session hint saved by `mbx mcp serve`!
    let pre_hook = run_mbx(
        home_dir.path(),
        Some(work_dir.path()),
        &[],
        &["check", "--hook", "--mode", "pre-tool"],
    )
    .await;
    let pre_json = parse_json_stdout(&pre_hook);
    assert_eq!(
        pre_json["hookSpecificOutput"]["hookEventName"],
        "PreToolUse"
    );
    assert!(
        pre_json["hookSpecificOutput"]["additionalContext"]
            .as_str()
            .unwrap()
            .contains("1 unread message(s)")
    );

    // 2. Evict `claude-hook-peer` (simulating laptop sleep TTL expiry), then call `mbx_inbox`
    //    over MCP stdio -> MUST transparently re-register and succeed (no zombie)!
    let evict = parse_json_stdout(
        &run_mbx(
            home_dir.path(),
            None,
            &[],
            &["--json", "admin", "evict", "claude-hook-peer"],
        )
        .await,
    );
    assert_eq!(evict["evicted"], true);

    let inbox_rpc = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": "mbx_inbox",
            "arguments": {},
            "_meta": {
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientInfo": { "name": "e2e", "version": "1.0" },
                "io.modelcontextprotocol/clientCapabilities": {}
            }
        }
    });
    mcp_in
        .write_all(format!("{inbox_rpc}\n").as_bytes())
        .await
        .unwrap();
    mcp_in.flush().await.unwrap();
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(3), mcp_out.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    let rpc_resp: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_ne!(
        rpc_resp["result"]["isError"], true,
        "MCP session should auto-rejoin after eviction: {rpc_resp}"
    );
    assert_eq!(
        rpc_resp["result"]["structuredContent"]["items"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    // 3. `mbx ack` with zero flags fails cleanly with exit code 2 (InvalidInput), and
    //    HTTP errors do NOT duplicate prefixes.
    let empty_ack = run_mbx(home_dir.path(), Some(work_dir.path()), &[], &["ack"]).await;
    assert_eq!(empty_ack.status.code(), Some(2));

    let bad_tok_err = run_mbx(
        home_dir.path(),
        None,
        &[],
        &["--agent", "peer-sender", "--token", "mbx_ag_bad", "inbox"],
    )
    .await;
    let err_stderr = String::from_utf8_lossy(&bad_tok_err.stderr);
    assert!(
        !err_stderr.contains("forbidden: forbidden:"),
        "double error prefix: {err_stderr}"
    );

    // 4. Close MCP stdin -> removes session hint cleanly so `mbx check --hook` returns empty.
    drop(mcp_in);
    let st = tokio::time::timeout(Duration::from_secs(3), mcp_child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(st.success());
    let hook_after = run_mbx(
        home_dir.path(),
        Some(work_dir.path()),
        &[],
        &["check", "--hook", "--mode", "pre-tool"],
    )
    .await;
    assert!(hook_after.status.success());
    assert!(hook_after.stdout.is_empty());
}
