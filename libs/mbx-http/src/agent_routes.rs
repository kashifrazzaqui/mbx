use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::IntoResponse;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use futures::stream::{self, Stream};
use mbx_ports::MbxBackend;
use mbx_types::{
    AckRequest, AdvertiseRequest, DiscoverRequest, InboxRequest, LiveEvent, MbxError,
    PublishRequest, RegisterRequest, SendRequest, SubscribeRequest, WaitRequest, compile_globset,
};
use serde::Deserialize;
use tokio::sync::broadcast::error::RecvError;
use tokio_util::sync::CancellationToken;

use crate::error::ApiError;
use crate::middleware::{extract_optional_agent_auth, extract_required_agent_auth};

pub const HEADER_BLOB_NAME: &str = "x-mbx-blob-name";

#[derive(Clone)]
struct AgentState {
    backend: Arc<dyn MbxBackend>,
    blob_max_bytes: usize,
    shutdown: CancellationToken,
}

#[derive(Debug, Default, Deserialize)]
struct DiscoverQuery {
    #[serde(default)]
    only_new: bool,
    #[serde(default)]
    include_offline: bool,
    #[serde(default)]
    capability: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    harness: Option<String>,
    #[serde(default)]
    git_repo: Option<String>,
    #[serde(default)]
    project_glob: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct UnregisterQuery {
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct InboxQuery {
    #[serde(default)]
    include_read: bool,
    #[serde(default)]
    include_bodies: bool,
    #[serde(default)]
    ids: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Debug, Default, Deserialize)]
struct ThreadsQuery {
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Debug, Default, Deserialize)]
struct EventsQuery {
    #[serde(default)]
    project: Option<String>,
    #[serde(default)]
    agent: Option<String>,
    #[serde(default)]
    topic: Option<String>,
}

/// Builds the Agent-facing Axum router (`/healthz`, `/v1/*`).
/// Never mounts `/admin/v1/*`.
pub fn agent_router(backend: Arc<dyn MbxBackend>, blob_max_bytes: usize) -> Router {
    agent_router_with_shutdown(backend, blob_max_bytes, CancellationToken::new())
}

/// Builds the Agent-facing Axum router wired to a hub `shutdown` token so active
/// `/v1/events` SSE streams close cleanly as soon as shutdown starts.
pub fn agent_router_with_shutdown(
    backend: Arc<dyn MbxBackend>,
    blob_max_bytes: usize,
    shutdown: CancellationToken,
) -> Router {
    let state = AgentState {
        backend,
        blob_max_bytes,
        shutdown,
    };

    let blob_upload_route =
        Router::new()
            .route("/v1/blobs", post(put_blob))
            .layer(DefaultBodyLimit::max(
                blob_max_bytes.saturating_add(64 * 1024),
            ));

    Router::new()
        .route("/healthz", get(healthz))
        .route("/v1/agents/register", post(register_agent))
        .route("/v1/agents/{agent_id}/card", put(advertise_agent))
        .route("/v1/agents/{agent_id}", delete(unregister_agent))
        .route("/v1/agents", get(discover_peers))
        .route("/v1/subscriptions", post(subscribe).get(list_subscriptions))
        .route("/v1/subscriptions/{id}", delete(unsubscribe))
        .route("/v1/publish", post(publish))
        .route("/v1/messages", post(send_message))
        .route("/v1/inbox", get(read_inbox))
        .route("/v1/threads", get(list_threads))
        .route("/v1/threads/{thread_id}", get(read_thread))
        .route("/v1/ack", post(ack))
        .route("/v1/wait", post(wait_for_events))
        .route("/v1/blobs/{sha256}", get(get_blob))
        .route("/v1/events", get(stream_events))
        .merge(blob_upload_route)
        .with_state(state)
}

async fn healthz(State(state): State<AgentState>) -> Result<impl IntoResponse, ApiError> {
    let health = state.backend.health().await?;
    Ok(Json(health))
}

async fn register_agent(
    State(state): State<AgentState>,
    Json(req): Json<RegisterRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let resp = state.backend.register_and_discover(req).await?;
    Ok(Json(resp))
}

async fn advertise_agent(
    State(state): State<AgentState>,
    Path(agent_id): Path<String>,
    headers: HeaderMap,
    Json(req): Json<AdvertiseRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let auth = extract_required_agent_auth(&headers)?;
    if auth.agent_id != agent_id {
        return Err(ApiError(MbxError::Forbidden(
            "path agent_id does not match X-Mbx-Agent-Id".into(),
        )));
    }
    let resp = state.backend.advertise_agent(&auth, req).await?;
    Ok(Json(resp))
}

async fn unregister_agent(
    State(state): State<AgentState>,
    Path(agent_id): Path<String>,
    Query(query): Query<UnregisterQuery>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    let auth = extract_required_agent_auth(&headers)?;
    if auth.agent_id != agent_id {
        return Err(ApiError(MbxError::Forbidden(
            "path agent_id does not match X-Mbx-Agent-Id".into(),
        )));
    }
    state.backend.unregister_agent(&auth, query.reason).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn discover_peers(
    State(state): State<AgentState>,
    Query(query): Query<DiscoverQuery>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let auth = extract_optional_agent_auth(&headers);
    let req = DiscoverRequest {
        only_new: query.only_new,
        include_offline: query.include_offline,
        capability: query.capability,
        model: query.model,
        harness: query.harness,
        git_repo: query.git_repo,
        project_glob: query.project_glob,
    };
    let resp = state.backend.discover_peers(auth.as_ref(), req).await?;
    Ok(Json(resp))
}

async fn subscribe(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Json(req): Json<SubscribeRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let auth = extract_required_agent_auth(&headers)?;
    let resp = state.backend.subscribe(&auth, req).await?;
    Ok(Json(resp))
}

async fn list_subscriptions(
    State(state): State<AgentState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let auth = extract_required_agent_auth(&headers)?;
    let resp = state.backend.list_subscriptions(&auth).await?;
    Ok(Json(resp))
}

async fn unsubscribe(
    State(state): State<AgentState>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let auth = extract_required_agent_auth(&headers)?;
    let resp = state.backend.unsubscribe(&auth, &id).await?;
    Ok(Json(resp))
}

async fn publish(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Json(req): Json<PublishRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let auth = extract_required_agent_auth(&headers)?;
    let resp = state.backend.publish_and_notify(&auth, req).await?;
    Ok(Json(resp))
}

async fn send_message(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Json(req): Json<SendRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let auth = extract_required_agent_auth(&headers)?;
    let resp = state.backend.send_and_wake(&auth, req).await?;
    Ok(Json(resp))
}

async fn read_inbox(
    State(state): State<AgentState>,
    Query(query): Query<InboxQuery>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let auth = extract_required_agent_auth(&headers)?;
    let ids = query.ids.and_then(|raw| {
        let parsed: Vec<String> = raw
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .collect();
        if parsed.is_empty() {
            None
        } else {
            Some(parsed)
        }
    });
    let req = InboxRequest {
        include_read: query.include_read,
        include_bodies: query.include_bodies,
        ids,
        limit: query.limit,
    };
    let resp = state.backend.read_inbox(&auth, req).await?;
    Ok(Json(resp))
}

async fn list_threads(
    State(state): State<AgentState>,
    Query(query): Query<ThreadsQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let limit = query.limit.unwrap_or(50).clamp(1, 500);
    let resp = state.backend.list_threads(limit).await?;
    Ok(Json(resp))
}

async fn read_thread(
    State(state): State<AgentState>,
    Path(thread_id): Path<String>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let auth = extract_optional_agent_auth(&headers);
    let resp = state.backend.read_thread(auth.as_ref(), &thread_id).await?;
    Ok(Json(resp))
}

async fn ack(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Json(req): Json<AckRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let auth = extract_required_agent_auth(&headers)?;
    let resp = state.backend.ack(&auth, req).await?;
    Ok(Json(resp))
}

async fn wait_for_events(
    State(state): State<AgentState>,
    headers: HeaderMap,
    Json(req): Json<WaitRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let auth = extract_required_agent_auth(&headers)?;
    let resp = state.backend.wait_for_events(&auth, req).await?;
    Ok(Json(resp))
}

async fn put_blob(
    State(state): State<AgentState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<impl IntoResponse, ApiError> {
    let auth = extract_required_agent_auth(&headers)?;
    if body.len() > state.blob_max_bytes {
        return Err(ApiError(MbxError::PayloadTooLarge {
            max_bytes: state.blob_max_bytes,
            actual_bytes: body.len(),
        }));
    }
    let name = headers
        .get(HEADER_BLOB_NAME)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("blob")
        .to_owned();
    let mime_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("application/octet-stream")
        .to_owned();

    let blob_ref = state
        .backend
        .put_blob(&auth, name, mime_type, body.to_vec())
        .await?;
    Ok(Json(blob_ref))
}

async fn get_blob(
    State(state): State<AgentState>,
    Path(sha256): Path<String>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let auth = extract_optional_agent_auth(&headers);
    let bytes = state.backend.get_blob(auth.as_ref(), &sha256).await?;
    Ok((
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/octet-stream")],
        bytes,
    ))
}

type StrMatcher = Box<dyn Fn(&str) -> bool + Send + Sync>;

struct EventFilters {
    project_raw: Option<String>,
    project_glob: Option<StrMatcher>,
    agent: Option<String>,
    topic_glob: Option<StrMatcher>,
}

impl EventFilters {
    fn from_query(query: EventsQuery) -> Result<Self, MbxError> {
        let project_glob = match query.project.as_deref() {
            Some(p) if !p.trim().is_empty() => {
                let gs = compile_globset(&[p.trim()])?;
                Some(Box::new(move |s: &str| gs.is_match(s)) as StrMatcher)
            }
            _ => None,
        };
        let topic_glob = match query.topic.as_deref() {
            Some(t) if !t.trim().is_empty() => {
                let gs = compile_globset(&[t.trim()])?;
                Some(Box::new(move |s: &str| gs.is_match(s)) as StrMatcher)
            }
            _ => None,
        };
        Ok(Self {
            project_raw: query.project.filter(|s| !s.trim().is_empty()),
            project_glob,
            agent: query.agent.filter(|s| !s.trim().is_empty()),
            topic_glob,
        })
    }

    fn matches(&self, ev: &LiveEvent) -> bool {
        if let Some(ref proj_match) = self.project_glob {
            let ok = match ev {
                LiveEvent::PeerJoined { card, .. }
                | LiveEvent::PeerUpdated { card, .. }
                | LiveEvent::PeerLeft { card, .. } => {
                    proj_match(&card.project_dir)
                        || self
                            .project_raw
                            .as_deref()
                            .is_some_and(|p| card.project_dir.contains(p))
                }
                LiveEvent::BrokerPaused { .. } => true,
                _ => false,
            };
            if !ok {
                return false;
            }
        }

        if let Some(ref agent) = self.agent {
            let ok = match ev {
                LiveEvent::PeerJoined { card, .. } | LiveEvent::PeerUpdated { card, .. } => {
                    &card.agent_id == agent
                }
                LiveEvent::PeerLeft { agent_id, .. } => agent_id == agent,
                LiveEvent::FeedPublished {
                    feed_event,
                    subscriber_ids,
                } => &feed_event.publisher_id == agent || subscriber_ids.iter().any(|s| s == agent),
                LiveEvent::MessageSent { message } => {
                    &message.from == agent || message.to.iter().any(|r| r == agent)
                }
                LiveEvent::WakeDispatched { recipient_id, .. } => recipient_id == agent,
                LiveEvent::BrokerPaused { .. } => true,
            };
            if !ok {
                return false;
            }
        }

        if let Some(ref topic_match) = self.topic_glob {
            let ok = match ev {
                LiveEvent::FeedPublished { feed_event, .. } => topic_match(&feed_event.topic),
                LiveEvent::BrokerPaused { .. } => true,
                _ => false,
            };
            if !ok {
                return false;
            }
        }

        true
    }
}

fn live_event_name(ev: &LiveEvent) -> &'static str {
    match ev {
        LiveEvent::PeerJoined { .. } => "peer_joined",
        LiveEvent::PeerUpdated { .. } => "peer_updated",
        LiveEvent::PeerLeft { .. } => "peer_left",
        LiveEvent::FeedPublished { .. } => "feed_published",
        LiveEvent::MessageSent { .. } => "message_sent",
        LiveEvent::WakeDispatched { .. } => "wake_dispatched",
        LiveEvent::BrokerPaused { .. } => "broker_paused",
    }
}

async fn stream_events(
    State(state): State<AgentState>,
    Query(query): Query<EventsQuery>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let filters = EventFilters::from_query(query)?;
    let rx = state.backend.subscribe_live_events();
    let shutdown = state.shutdown.clone();

    let sse_stream = stream::unfold(
        (rx, filters, shutdown),
        |(mut rx, filters, shutdown)| async move {
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => return None,
                    recv = rx.recv() => match recv {
                        Ok(ev) => {
                            if !filters.matches(&ev) {
                                continue;
                            }
                            let Ok(json) = serde_json::to_string(&ev) else {
                                continue;
                            };
                            let frame = Event::default().event(live_event_name(&ev)).data(json);
                            return Some((Ok(frame), (rx, filters, shutdown)));
                        }
                        Err(RecvError::Lagged(skipped)) => {
                            let frame = Event::default()
                                .event("resync")
                                .data(serde_json::json!({ "skipped": skipped }).to_string());
                            return Some((Ok(frame), (rx, filters, shutdown)));
                        }
                        Err(RecvError::Closed) => return None,
                    }
                }
            }
        },
    );

    Ok(Sse::new(sse_stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("keep-alive"),
    ))
}
