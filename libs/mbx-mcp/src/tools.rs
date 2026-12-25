use std::sync::Arc;

use mbx_project_detect::{detect_project, detect_runtime_capabilities};
use mbx_types::{
    AckRequest, AdvertiseRequest, AgentAuth, DiscoverRequest, DomainCapabilityInput, InboxRequest,
    MbxError, PublishRequest, RegisterRequest, RuntimeCapabilities, SendRequest, SubscribeRequest,
    WaitRequest, WakeDescriptor,
};
use rmcp::ErrorData as McpError;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, JsonObject, Tool,
    ToolAnnotations,
};
use rmcp::service::{RequestContext, RoleServer};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::config::MbxMcpServer;

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct RegisterToolArgs {
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub project_dir: Option<String>,
    #[serde(default)]
    pub runtime: Option<RuntimeCapabilities>,
    #[serde(default)]
    pub capabilities: Vec<DomainCapabilityInput>,
    #[serde(default)]
    pub extra_swarms: Vec<String>,
    #[serde(default)]
    pub wake: Option<WakeDescriptor>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub current_task: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct UnsubscribeToolArgs {
    pub subscription_id: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct UnregisterToolArgs {
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct UnregisterToolResult {
    pub unregistered: bool,
    pub agent_id: String,
}

fn schema_obj<T: JsonSchema>() -> Arc<JsonObject> {
    let schema = schemars::schema_for!(T);
    let value =
        serde_json::to_value(schema).unwrap_or_else(|_| serde_json::json!({"type":"object"}));
    match value {
        serde_json::Value::Object(map) => Arc::new(map),
        _ => Arc::new(JsonObject::new()),
    }
}

fn make_tool<In: JsonSchema, Out: JsonSchema + 'static>(
    name: &'static str,
    title: &str,
    description: &'static str,
    annotations: ToolAnnotations,
) -> Tool {
    Tool::new(name, description, schema_obj::<In>())
        .with_title(title)
        .with_output_schema::<Out>()
        .with_annotations(annotations)
}

/// Returns all 11 deterministic MCP tools in canonical order.
pub fn tool_definitions() -> Vec<Tool> {
    vec![
        make_tool::<RegisterToolArgs, mbx_types::RegisterResponse>(
            "mbx_register",
            "Register Agent & Discover Peers",
            "Register this agent with mbx (auto-detecting Git/stack/.mbx.toml), return scoped credentials, peer_cursor, and newly_discovered_peers ranked by swarm affinity.",
            ToolAnnotations::with_title("Register Agent")
                .read_only(false)
                .destructive(false)
                .idempotent(false)
                .open_world(false),
        ),
        make_tool::<AdvertiseRequest, mbx_types::AdvertiseResponse>(
            "mbx_advertise",
            "Advertise Agent Status & Capabilities",
            "Update this agent's live status (active/busy/idle), accepting_work, current_task, summary, capabilities, current_model, available_models, tools, or wake descriptor.",
            ToolAnnotations::with_title("Advertise Agent")
                .read_only(false)
                .destructive(false)
                .idempotent(true)
                .open_world(false),
        ),
        make_tool::<DiscoverRequest, mbx_types::DiscoverResponse>(
            "mbx_discover",
            "Discover Peer Agents",
            "Discover active agents on this machine (optionally filtering by only_new, capability, model, harness, git_repo, or project_glob) ranked by swarm affinity.",
            ToolAnnotations::with_title("Discover Peers")
                .read_only(true)
                .destructive(false)
                .idempotent(true)
                .open_world(false),
        ),
        make_tool::<SubscribeRequest, mbx_types::SubscribeResponse>(
            "mbx_subscribe",
            "Subscribe to Peer Updates",
            "Create a deliberate pub/sub subscription combining publisher_id, project_glob, git_repo, capability, topics, and lifecycle_events with logical AND.",
            ToolAnnotations::with_title("Subscribe")
                .read_only(false)
                .destructive(false)
                .idempotent(false)
                .open_world(false),
        ),
        make_tool::<UnsubscribeToolArgs, mbx_types::PiggybackMeta>(
            "mbx_unsubscribe",
            "Remove Subscription",
            "Remove an existing pub/sub subscription by subscription_id.",
            ToolAnnotations::with_title("Unsubscribe")
                .read_only(false)
                .destructive(false)
                .idempotent(true)
                .open_world(false),
        ),
        make_tool::<PublishRequest, mbx_types::PublishResponse>(
            "mbx_publish",
            "Publish Feed Update",
            "Publish a causal hash-linked update to matching subscribers (enforces 16 KiB inline cap and blind secret scrubbing; wakes idle peers on high/urgent or wake_on_routine).",
            ToolAnnotations::with_title("Publish Update")
                .read_only(false)
                .destructive(false)
                .idempotent(false)
                .open_world(false),
        ),
        make_tool::<SendRequest, mbx_types::SendResponse>(
            "mbx_send",
            "Send Direct Message",
            "Send a direct or threaded message (max 10 recipients, loop-guarded by max_hops), automatically waking idle peers or steering busy peers on urgent priority.",
            ToolAnnotations::with_title("Send Message")
                .read_only(false)
                .destructive(false)
                .idempotent(false)
                .open_world(false),
        ),
        make_tool::<InboxRequest, mbx_types::InboxPage>(
            "mbx_inbox",
            "Read Inbox Previews or Bodies",
            "Inspect incoming messages and subscribed updates (default preview-only <= 120 chars; non-destructive until mbx_ack is called).",
            ToolAnnotations::with_title("Read Inbox")
                .read_only(true)
                .destructive(false)
                .idempotent(true)
                .open_world(false),
        ),
        make_tool::<AckRequest, mbx_types::AckResponse>(
            "mbx_ack",
            "Acknowledge Messages & Cursors",
            "Mark direct messages read/acked and advance feed delivery and peer_cursor watermarks monotonically.",
            ToolAnnotations::with_title("Acknowledge")
                .read_only(false)
                .destructive(false)
                .idempotent(true)
                .open_world(false),
        ),
        make_tool::<WaitRequest, mbx_types::WaitResponse>(
            "mbx_wait",
            "Wait for Incoming Events",
            "Wait up to timeout_secs (1..=120) for incoming direct messages, subscribed feed updates, or peer lifecycle events.",
            ToolAnnotations::with_title("Wait for Events")
                .read_only(true)
                .destructive(false)
                .idempotent(true)
                .open_world(false),
        ),
        make_tool::<UnregisterToolArgs, UnregisterToolResult>(
            "mbx_unregister",
            "Unregister Agent",
            "Mark this agent offline cleanly and emit peer.left to subscribers.",
            ToolAnnotations::with_title("Unregister Agent")
                .read_only(false)
                .destructive(true)
                .idempotent(true)
                .open_world(false),
        ),
    ]
}

fn parse_args<T: for<'de> Deserialize<'de>>(
    params: &CallToolRequestParams,
) -> Result<T, CallToolResult> {
    let val = match &params.arguments {
        Some(map) => serde_json::Value::Object(map.clone()),
        None => serde_json::Value::Object(serde_json::Map::new()),
    };
    serde_json::from_value(val).map_err(|e| {
        tool_error_result(&MbxError::InvalidInput(format!(
            "invalid arguments for {}: {e}",
            params.name
        )))
    })
}

fn ok_structured<T: Serialize>(value: &T) -> Result<CallToolResponse, McpError> {
    let json_val = serde_json::to_value(value).map_err(|e| {
        McpError::internal_error(format!("failed to serialize tool output: {e}"), None)
    })?;
    let pretty = serde_json::to_string(&json_val).map_err(|e| {
        McpError::internal_error(format!("failed to format tool output: {e}"), None)
    })?;
    let mut result = CallToolResult::structured(json_val);
    result.content = vec![ContentBlock::text(pretty)];
    Ok(CallToolResponse::from(result))
}

fn tool_error_result(err: &MbxError) -> CallToolResult {
    let body = serde_json::json!({
        "error": {
            "code": err.code(),
            "message": err.to_string(),
        }
    });
    CallToolResult::error(vec![ContentBlock::text(body.to_string())])
}

async fn require_auth(
    server: &MbxMcpServer,
    context: &RequestContext<RoleServer>,
) -> Result<AgentAuth, CallToolResult> {
    if let Some(auth) = server.resolve_auth(context) {
        return Ok(auth);
    }
    if MbxMcpServer::is_stdio_session_context(context) && server.is_auto_rejoin_enabled() {
        match server.ensure_stdio_rejoin(None).await {
            Ok(fresh) => return Ok(fresh),
            Err(err) => return Err(tool_error_result(&err)),
        }
    }
    Err(tool_error_result(&MbxError::Unauthorized(
        "agent is not authenticated: call mbx_register first or supply _meta mbx/agent_id + mbx/agent_token".into(),
    )))
}

async fn call_with_stdio_rejoin<T, F, Fut>(
    server: &MbxMcpServer,
    context: &RequestContext<RoleServer>,
    auth: AgentAuth,
    mut op: F,
) -> Result<T, MbxError>
where
    F: FnMut(AgentAuth) -> Fut,
    Fut: std::future::Future<Output = Result<T, MbxError>>,
{
    match op(auth.clone()).await {
        Ok(val) => Ok(val),
        Err(MbxError::Unauthorized(_))
            if MbxMcpServer::is_stdio_session_context(context)
                && server.is_auto_rejoin_enabled() =>
        {
            let fresh = server.ensure_stdio_rejoin(Some(&auth)).await?;
            op(fresh).await
        }
        Err(err) => Err(err),
    }
}

pub async fn dispatch_tool(
    server: &MbxMcpServer,
    params: CallToolRequestParams,
    context: RequestContext<RoleServer>,
) -> Result<CallToolResponse, McpError> {
    match params.name.as_ref() {
        "mbx_register" => {
            let args: RegisterToolArgs = match parse_args(&params) {
                Ok(a) => a,
                Err(err_res) => return Ok(CallToolResponse::from(err_res)),
            };
            let has_explicit_model = args
                .runtime
                .as_ref()
                .and_then(|r| r.current_model.as_deref())
                .is_some_and(|m| !m.trim().is_empty());
            let req = build_register_request(server, args);
            match server.backend.register_and_discover(req).await {
                Ok(resp) => {
                    // Cache session auth for stdio callers when not using stateless per-call auth.
                    if MbxMcpServer::is_stdio_session_context(&context) {
                        server.set_session_auth(Some(AgentAuth {
                            agent_id: resp.agent_id.clone(),
                            agent_token: resp.agent_token.clone(),
                        }));
                        server.set_auto_rejoin_enabled(true);
                        server.notify_registered(&resp);
                        if has_explicit_model {
                            server.set_explicit_model_override(true);
                        }
                    }
                    ok_structured(&resp)
                }
                Err(err) => Ok(CallToolResponse::from(tool_error_result(&err))),
            }
        }
        "mbx_advertise" => {
            let auth = match require_auth(server, &context).await {
                Ok(a) => a,
                Err(err_res) => return Ok(CallToolResponse::from(err_res)),
            };
            let req: AdvertiseRequest = match parse_args(&params) {
                Ok(a) => a,
                Err(err_res) => return Ok(CallToolResponse::from(err_res)),
            };
            let sets_model = req.current_model.is_some();
            match call_with_stdio_rejoin(server, &context, auth, |a| {
                let backend = server.backend.clone();
                let req = req.clone();
                async move { backend.advertise_agent(&a, req).await }
            })
            .await
            {
                Ok(resp) => {
                    if sets_model && MbxMcpServer::is_stdio_session_context(&context) {
                        server.set_explicit_model_override(true);
                    }
                    ok_structured(&resp)
                }
                Err(err) => Ok(CallToolResponse::from(tool_error_result(&err))),
            }
        }
        "mbx_discover" => {
            let auth = server.resolve_auth(&context);
            let req: DiscoverRequest = match parse_args(&params) {
                Ok(a) => a,
                Err(err_res) => return Ok(CallToolResponse::from(err_res)),
            };
            let res = match auth {
                Some(a) => {
                    call_with_stdio_rejoin(server, &context, a, |fresh| {
                        let backend = server.backend.clone();
                        let req = req.clone();
                        async move { backend.discover_peers(Some(&fresh), req).await }
                    })
                    .await
                }
                None => server.backend.discover_peers(None, req).await,
            };
            match res {
                Ok(resp) => ok_structured(&resp),
                Err(err) => Ok(CallToolResponse::from(tool_error_result(&err))),
            }
        }
        "mbx_subscribe" => {
            let auth = match require_auth(server, &context).await {
                Ok(a) => a,
                Err(err_res) => return Ok(CallToolResponse::from(err_res)),
            };
            let req: SubscribeRequest = match parse_args(&params) {
                Ok(a) => a,
                Err(err_res) => return Ok(CallToolResponse::from(err_res)),
            };
            match call_with_stdio_rejoin(server, &context, auth, |a| {
                let backend = server.backend.clone();
                let req = req.clone();
                async move { backend.subscribe(&a, req).await }
            })
            .await
            {
                Ok(resp) => ok_structured(&resp),
                Err(err) => Ok(CallToolResponse::from(tool_error_result(&err))),
            }
        }
        "mbx_unsubscribe" => {
            let auth = match require_auth(server, &context).await {
                Ok(a) => a,
                Err(err_res) => return Ok(CallToolResponse::from(err_res)),
            };
            let args: UnsubscribeToolArgs = match parse_args(&params) {
                Ok(a) => a,
                Err(err_res) => return Ok(CallToolResponse::from(err_res)),
            };
            match call_with_stdio_rejoin(server, &context, auth, |a| {
                let backend = server.backend.clone();
                let sub_id = args.subscription_id.clone();
                async move { backend.unsubscribe(&a, &sub_id).await }
            })
            .await
            {
                Ok(resp) => ok_structured(&resp),
                Err(err) => Ok(CallToolResponse::from(tool_error_result(&err))),
            }
        }
        "mbx_publish" => {
            let auth = match require_auth(server, &context).await {
                Ok(a) => a,
                Err(err_res) => return Ok(CallToolResponse::from(err_res)),
            };
            let req: PublishRequest = match parse_args(&params) {
                Ok(a) => a,
                Err(err_res) => return Ok(CallToolResponse::from(err_res)),
            };
            match call_with_stdio_rejoin(server, &context, auth, |a| {
                let backend = server.backend.clone();
                let req = req.clone();
                async move { backend.publish_and_notify(&a, req).await }
            })
            .await
            {
                Ok(resp) => ok_structured(&resp),
                Err(err) => Ok(CallToolResponse::from(tool_error_result(&err))),
            }
        }
        "mbx_send" => {
            let auth = match require_auth(server, &context).await {
                Ok(a) => a,
                Err(err_res) => return Ok(CallToolResponse::from(err_res)),
            };
            let req: SendRequest = match parse_args(&params) {
                Ok(a) => a,
                Err(err_res) => return Ok(CallToolResponse::from(err_res)),
            };
            match call_with_stdio_rejoin(server, &context, auth, |a| {
                let backend = server.backend.clone();
                let req = req.clone();
                async move { backend.send_and_wake(&a, req).await }
            })
            .await
            {
                Ok(resp) => ok_structured(&resp),
                Err(err) => Ok(CallToolResponse::from(tool_error_result(&err))),
            }
        }
        "mbx_inbox" => {
            let auth = match require_auth(server, &context).await {
                Ok(a) => a,
                Err(err_res) => return Ok(CallToolResponse::from(err_res)),
            };
            let req: InboxRequest = match parse_args(&params) {
                Ok(a) => a,
                Err(err_res) => return Ok(CallToolResponse::from(err_res)),
            };
            match call_with_stdio_rejoin(server, &context, auth, |a| {
                let backend = server.backend.clone();
                let req = req.clone();
                async move { backend.read_inbox(&a, req).await }
            })
            .await
            {
                Ok(resp) => ok_structured(&resp),
                Err(err) => Ok(CallToolResponse::from(tool_error_result(&err))),
            }
        }
        "mbx_ack" => {
            let auth = match require_auth(server, &context).await {
                Ok(a) => a,
                Err(err_res) => return Ok(CallToolResponse::from(err_res)),
            };
            let req: AckRequest = match parse_args(&params) {
                Ok(a) => a,
                Err(err_res) => return Ok(CallToolResponse::from(err_res)),
            };
            match call_with_stdio_rejoin(server, &context, auth, |a| {
                let backend = server.backend.clone();
                let req = req.clone();
                async move { backend.ack(&a, req).await }
            })
            .await
            {
                Ok(resp) => ok_structured(&resp),
                Err(err) => Ok(CallToolResponse::from(tool_error_result(&err))),
            }
        }
        "mbx_wait" => {
            let auth = match require_auth(server, &context).await {
                Ok(a) => a,
                Err(err_res) => return Ok(CallToolResponse::from(err_res)),
            };
            let req: WaitRequest = match parse_args(&params) {
                Ok(a) => a,
                Err(err_res) => return Ok(CallToolResponse::from(err_res)),
            };
            if req.timeout_secs == 0 || req.timeout_secs > server.config.wait_max_secs {
                return Ok(CallToolResponse::from(tool_error_result(
                    &MbxError::InvalidInput(format!(
                        "mbx_wait timeout_secs must be between 1 and {}",
                        server.config.wait_max_secs
                    )),
                )));
            }
            match call_with_stdio_rejoin(server, &context, auth, |a| {
                let backend = server.backend.clone();
                let req = req.clone();
                async move { backend.wait_for_events(&a, req).await }
            })
            .await
            {
                Ok(resp) => ok_structured(&resp),
                Err(err) => Ok(CallToolResponse::from(tool_error_result(&err))),
            }
        }
        "mbx_unregister" => {
            let auth = match require_auth(server, &context).await {
                Ok(a) => a,
                Err(err_res) => return Ok(CallToolResponse::from(err_res)),
            };
            let args: UnregisterToolArgs = match parse_args(&params) {
                Ok(a) => a,
                Err(err_res) => return Ok(CallToolResponse::from(err_res)),
            };
            match server.backend.unregister_agent(&auth, args.reason).await {
                Ok(()) => {
                    if server
                        .get_session_auth()
                        .is_some_and(|a| a.agent_id == auth.agent_id)
                    {
                        server.set_auto_rejoin_enabled(false);
                        server.notify_unregistered(&auth.agent_id);
                        server.set_session_auth(None);
                    }
                    ok_structured(&UnregisterToolResult {
                        unregistered: true,
                        agent_id: auth.agent_id,
                    })
                }
                Err(err) => Ok(CallToolResponse::from(tool_error_result(&err))),
            }
        }
        other => Err(McpError::invalid_params(
            format!("unknown tool '{other}'"),
            None,
        )),
    }
}

pub(crate) fn build_register_request(
    server: &MbxMcpServer,
    args: RegisterToolArgs,
) -> RegisterRequest {
    let dir_path = args
        .project_dir
        .as_deref()
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| server.config.working_dir.clone());

    let detected = detect_project(&dir_path).ok();
    let project_dir = detected
        .as_ref()
        .map(|d| d.project_dir.clone())
        .unwrap_or_else(|| dir_path.to_string_lossy().into_owned());

    let mut capabilities = args.capabilities;
    let mut extra_swarms = args.extra_swarms;
    let mut summary = args.summary.unwrap_or_default();

    if let Some(ref info) = detected
        && let Some(ref toml_cfg) = info.mbx_toml
    {
        if capabilities.is_empty() {
            capabilities = toml_cfg.default_capabilities.clone();
        }
        if let Some(ref ws) = toml_cfg.workspace {
            extra_swarms.push(format!("workspace:{ws}"));
        }
        extra_swarms.extend(toml_cfg.extra_swarms.clone());
        if summary.is_empty()
            && let Some(ref s) = toml_cfg.summary
        {
            summary = s.clone();
        }
    }

    let mut runtime = args.runtime.unwrap_or_else(|| RuntimeCapabilities {
        harness: server.config.default_harness.clone(),
        current_model: None,
        available_models: Vec::new(),
        tools: Vec::new(),
    });
    if runtime.harness.trim().is_empty() {
        runtime.harness = server.config.default_harness.clone();
    }
    let detected_rt = detect_runtime_capabilities(&runtime.harness, &dir_path, &[]);
    if runtime.harness.trim().is_empty() || runtime.harness.eq_ignore_ascii_case("mcp") {
        runtime.harness = detected_rt.harness;
    }
    if runtime
        .current_model
        .as_deref()
        .is_none_or(|m| m.trim().is_empty())
    {
        runtime.current_model = detected_rt.current_model;
    }
    if runtime.available_models.is_empty() {
        runtime.available_models = detected_rt.available_models;
    }

    RegisterRequest {
        agent_id: args
            .agent_id
            .or_else(|| server.config.explicit_agent_id.clone()),
        session_uuid: None,
        project_dir,
        git_root: detected.as_ref().and_then(|d| d.git_root.clone()),
        git_repo: detected.as_ref().and_then(|d| d.git_repo.clone()),
        git_branch: detected.as_ref().and_then(|d| d.git_branch.clone()),
        detected_stack: detected
            .as_ref()
            .map(|d| d.detected_stack.clone())
            .unwrap_or_default(),
        runtime,
        capabilities,
        extra_swarms,
        wake: args.wake.or_else(|| server.config.explicit_wake.clone()),
        pid: Some(std::process::id()),
        summary,
        current_task: args.current_task,
    }
}
