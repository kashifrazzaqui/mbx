use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use mbx_types::{DiscoverRequest, InboxRequest, LiveEvent};
use rmcp::ErrorData as McpError;
use rmcp::model::{
    CacheScope, GetSkillResult, ListResourceTemplatesResult, ListResourcesResult, ListSkillsResult,
    ReadResourceResult, Resource, ResourceContents, ResourceTemplate, Skill, SkillFrontmatter,
    SkillResources, SubscriptionFilter,
};
use rmcp::service::{RequestContext, RoleServer, SubscriptionContext};
use tokio::sync::broadcast::error::RecvError;

use crate::config::MbxMcpServer;

pub const AGENTS_RESOURCE_URI: &str = "mbx://agents";
pub const SKILL_RESOURCE_URI: &str = "mbx://skills/mbx/SKILL.md";

pub fn static_resources() -> ListResourcesResult {
    let mut res = ListResourcesResult::with_all_items(vec![
        Resource::new(AGENTS_RESOURCE_URI, "agents")
            .with_title("Active Peer Agents")
            .with_description("Active agents currently registered on this machine")
            .with_mime_type("application/json"),
        Resource::new(SKILL_RESOURCE_URI, "mbx-skill")
            .with_title("mbx Agent Skill")
            .with_description(
                "Workflow instructions for discovering, announcing, and messaging peer agents",
            )
            .with_mime_type("text/markdown"),
    ]);
    res.ttl_ms = Some(60_000);
    res.cache_scope = Some(CacheScope::Private);
    res
}

pub fn resource_templates() -> ListResourceTemplatesResult {
    let mut res = ListResourceTemplatesResult::with_all_items(vec![
        ResourceTemplate::new("mbx://inbox/{agent_id}", "agent-inbox")
            .with_title("Agent Inbox")
            .with_description("Unread message and feed previews for {agent_id}")
            .with_mime_type("application/json"),
        ResourceTemplate::new("mbx://threads/{thread_id}", "message-thread")
            .with_title("Message Thread")
            .with_description("Full ordered message history for {thread_id}")
            .with_mime_type("application/json"),
        ResourceTemplate::new("mbx://subscriptions/{agent_id}", "agent-subscriptions")
            .with_title("Agent Subscriptions")
            .with_description("Active pub/sub subscriptions for {agent_id}")
            .with_mime_type("application/json"),
        ResourceTemplate::new("mbx://blobs/{sha256}", "content-blob")
            .with_title("Content-Addressed Blob")
            .with_description("Lazy-loaded attachment payload verified against {sha256}")
            .with_mime_type("application/octet-stream"),
    ]);
    res.ttl_ms = Some(300_000);
    res.cache_scope = Some(CacheScope::Public);
    res
}

pub fn mbx_skill_entry() -> Skill {
    Skill::new(
        SKILL_RESOURCE_URI,
        SkillFrontmatter::new(
            "mbx",
            "Discover local peer coding agents, announce new peers to the user, subscribe deliberately, and exchange durable messages with automatic wakeups.",
        ),
        SkillResources::Dynamic,
    )
}

pub fn list_skills() -> ListSkillsResult {
    let mut res = ListSkillsResult::with_all_items(vec![mbx_skill_entry()]);
    res.ttl_ms = Some(300_000);
    res.cache_scope = Some(CacheScope::Public);
    res
}

pub fn get_skill(uri: &str) -> Result<GetSkillResult, McpError> {
    if uri == SKILL_RESOURCE_URI {
        Ok(GetSkillResult::new(mbx_skill_entry())
            .with_ttl_ms(300_000)
            .with_cache_scope(CacheScope::Public))
    } else {
        Err(McpError::invalid_params(
            format!("unknown skill URI: {uri}"),
            None,
        ))
    }
}

pub async fn read_resource(
    server: &MbxMcpServer,
    uri: &str,
    context: RequestContext<RoleServer>,
) -> Result<ReadResourceResult, McpError> {
    if uri == SKILL_RESOURCE_URI {
        return Ok(ReadResourceResult::new(vec![
            ResourceContents::text(server.config.skill_markdown.clone(), uri)
                .with_mime_type("text/markdown"),
        ])
        .with_ttl_ms(300_000)
        .with_cache_scope(CacheScope::Public));
    }

    if uri == AGENTS_RESOURCE_URI {
        let auth = server.resolve_auth(&context);
        let resp = server
            .backend
            .discover_peers(auth.as_ref(), DiscoverRequest::default())
            .await
            .map_err(map_backend_error)?;
        let json = serde_json::to_string_pretty(&resp)
            .map_err(|e| McpError::internal_error(e.to_string(), None))?;
        return Ok(ReadResourceResult::new(vec![
            ResourceContents::text(json, uri).with_mime_type("application/json"),
        ])
        .with_ttl_ms(10_000)
        .with_cache_scope(CacheScope::Private));
    }

    if let Some(agent_id) = uri.strip_prefix("mbx://inbox/") {
        let auth = server.resolve_auth(&context).ok_or_else(|| {
            McpError::invalid_params("authentication required to read inbox", None)
        })?;
        if auth.agent_id != agent_id {
            return Err(McpError::invalid_params(
                "authenticated agent_id does not match requested inbox URI",
                None,
            ));
        }
        let page = match server
            .backend
            .read_inbox(&auth, InboxRequest::default())
            .await
        {
            Ok(p) => p,
            Err(mbx_types::MbxError::Unauthorized(_))
                if MbxMcpServer::is_stdio_session_context(&context)
                    && server.is_auto_rejoin_enabled() =>
            {
                let fresh = server
                    .ensure_stdio_rejoin(Some(&auth))
                    .await
                    .map_err(map_backend_error)?;
                server
                    .backend
                    .read_inbox(&fresh, InboxRequest::default())
                    .await
                    .map_err(map_backend_error)?
            }
            Err(e) => return Err(map_backend_error(e)),
        };
        let json = serde_json::to_string_pretty(&page)
            .map_err(|e| McpError::internal_error(e.to_string(), None))?;
        return Ok(ReadResourceResult::new(vec![
            ResourceContents::text(json, uri).with_mime_type("application/json"),
        ])
        .with_ttl_ms(2_000)
        .with_cache_scope(CacheScope::Private));
    }

    if let Some(thread_id) = uri.strip_prefix("mbx://threads/") {
        let auth = server.resolve_auth(&context);
        let view = server
            .backend
            .read_thread(auth.as_ref(), thread_id)
            .await
            .map_err(map_backend_error)?;
        let json = serde_json::to_string_pretty(&view)
            .map_err(|e| McpError::internal_error(e.to_string(), None))?;
        return Ok(ReadResourceResult::new(vec![
            ResourceContents::text(json, uri).with_mime_type("application/json"),
        ])
        .with_ttl_ms(5_000)
        .with_cache_scope(CacheScope::Private));
    }

    if let Some(agent_id) = uri.strip_prefix("mbx://subscriptions/") {
        let auth = server.resolve_auth(&context).ok_or_else(|| {
            McpError::invalid_params("authentication required to read subscriptions", None)
        })?;
        if auth.agent_id != agent_id {
            return Err(McpError::invalid_params(
                "authenticated agent_id does not match requested subscriptions URI",
                None,
            ));
        }
        let subs = match server.backend.list_subscriptions(&auth).await {
            Ok(s) => s,
            Err(mbx_types::MbxError::Unauthorized(_))
                if MbxMcpServer::is_stdio_session_context(&context)
                    && server.is_auto_rejoin_enabled() =>
            {
                let fresh = server
                    .ensure_stdio_rejoin(Some(&auth))
                    .await
                    .map_err(map_backend_error)?;
                server
                    .backend
                    .list_subscriptions(&fresh)
                    .await
                    .map_err(map_backend_error)?
            }
            Err(e) => return Err(map_backend_error(e)),
        };
        let json = serde_json::to_string_pretty(&subs)
            .map_err(|e| McpError::internal_error(e.to_string(), None))?;
        return Ok(ReadResourceResult::new(vec![
            ResourceContents::text(json, uri).with_mime_type("application/json"),
        ])
        .with_ttl_ms(10_000)
        .with_cache_scope(CacheScope::Private));
    }

    if let Some(sha256) = uri.strip_prefix("mbx://blobs/") {
        let auth = server.resolve_auth(&context);
        let bytes = server
            .backend
            .get_blob(auth.as_ref(), sha256)
            .await
            .map_err(map_backend_error)?;
        let content = match String::from_utf8(bytes) {
            Ok(text) => ResourceContents::text(text, uri).with_mime_type("text/plain"),
            Err(err) => {
                let b64 = STANDARD.encode(err.into_bytes());
                ResourceContents::blob(b64, uri).with_mime_type("application/octet-stream")
            }
        };
        return Ok(ReadResourceResult::new(vec![content])
            .with_ttl_ms(3_600_000)
            .with_cache_scope(CacheScope::Public));
    }

    Err(McpError::resource_not_found(
        format!("unknown mbx resource URI: {uri}"),
        None,
    ))
}

/// Filters `subscriptions/listen` requests to supported `mbx://agents` and `mbx://inbox/{id}` URIs.
pub fn accept_subscription_filter(requested: &SubscriptionFilter) -> Option<SubscriptionFilter> {
    let mut builder = SubscriptionFilter::builder();
    let mut any = false;
    if requested.resources_list_changed == Some(true) {
        builder = builder.resources_list_changed();
        any = true;
    }
    if let Some(ref uris) = requested.resource_subscriptions {
        let valid: Vec<String> = uris
            .iter()
            .filter(|u| *u == AGENTS_RESOURCE_URI || u.starts_with("mbx://inbox/"))
            .cloned()
            .collect();
        if !valid.is_empty() {
            builder = builder.resource_subscriptions(valid);
            any = true;
        }
    }
    if any {
        Some(builder.build())
    } else {
        Some(SubscriptionFilter::default())
    }
}

/// Bridges `backend.subscribe_live_events()` to MCP `notifications/resources/updated`.
pub async fn run_subscription_listener(
    server: &MbxMcpServer,
    context: SubscriptionContext,
) -> Result<(), McpError> {
    let subscribed_uris: Vec<String> = context
        .accepted()
        .resource_subscriptions
        .clone()
        .unwrap_or_default();
    if subscribed_uris.is_empty() {
        context.cancelled().await;
        return Ok(());
    }

    let mut rx = server.backend.subscribe_live_events();
    loop {
        tokio::select! {
            _ = context.cancelled() => break,
            recv = rx.recv() => {
                match recv {
                    Ok(ev) => {
                        for uri in matching_uris_for_event(&ev, &subscribed_uris) {
                            let _ = context.sink().notify_resource_updated(uri).await;
                        }
                    }
                    Err(RecvError::Lagged(_)) => {
                        // Resync signal: notify every subscribed resource URI so client re-reads.
                        for uri in &subscribed_uris {
                            let _ = context.sink().notify_resource_updated(uri.clone()).await;
                        }
                    }
                    Err(RecvError::Closed) => break,
                }
            }
        }
    }
    Ok(())
}

fn matching_uris_for_event(event: &LiveEvent, subscribed: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    match event {
        LiveEvent::PeerJoined { .. }
        | LiveEvent::PeerUpdated { .. }
        | LiveEvent::PeerLeft { .. } => {
            if subscribed.iter().any(|u| u == AGENTS_RESOURCE_URI) {
                out.push(AGENTS_RESOURCE_URI.to_owned());
            }
        }
        LiveEvent::FeedPublished { subscriber_ids, .. } => {
            for sub in subscriber_ids {
                let target = format!("mbx://inbox/{sub}");
                if subscribed.iter().any(|u| u == &target) {
                    out.push(target);
                }
            }
        }
        LiveEvent::MessageSent { message } => {
            for recipient in &message.to {
                let target = format!("mbx://inbox/{recipient}");
                if subscribed.iter().any(|u| u == &target) {
                    out.push(target);
                }
            }
        }
        LiveEvent::WakeDispatched { .. } | LiveEvent::BrokerPaused { .. } => {}
    }
    out
}

fn map_backend_error(err: mbx_types::MbxError) -> McpError {
    match err {
        mbx_types::MbxError::NotFound(msg) => McpError::resource_not_found(msg, None),
        mbx_types::MbxError::InvalidInput(msg)
        | mbx_types::MbxError::Unauthorized(msg)
        | mbx_types::MbxError::Forbidden(msg) => McpError::invalid_params(msg, None),
        other => McpError::internal_error(other.to_string(), None),
    }
}
