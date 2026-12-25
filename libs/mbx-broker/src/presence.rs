use std::collections::HashSet;
use std::path::Path;

use chrono::{DateTime, Duration, Utc};
use mbx_audit::{AuditAction, AuditOutcome, NewAuditEvent};
use mbx_crypto::{generate_token, hash_token};
use mbx_ports::RegisterAgentStoreInput;
use mbx_project_detect::{DetectError, detect_project, suggest_agent_id};
use mbx_types::{
    AdvertiseRequest, AdvertiseResponse, AgentAuth, AgentCard, AgentStatus,
    CompiledSubscriptionFilter, DiscoverRequest, DiscoverResponse, DiscoveredPeer,
    LifecycleEventKind, LiveEvent, MbxError, RegisterRequest, RegisterResponse, Subscription,
    SubscriptionFilter, WakeDescriptor, WakeSignal, WakeStatus, WakeStrategy, WakeTarget,
    WakeTriggerKind, compile_globset, derive_swarm_keys, swarm_affinity_score, validate_agent_id,
};
use mbx_wake::parse_local_endpoint;
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::MbxBroker;
use crate::auth::{authenticate_agent, build_piggyback_meta};

pub(crate) async fn register_and_discover(
    broker: &MbxBroker,
    req: RegisterRequest,
) -> Result<RegisterResponse, MbxError> {
    let now = broker.clock.now_utc();

    // Auto-fill project metadata & optional .mbx.toml defaults if caller didn't pre-fill them.
    let detected = if req.git_root.is_none()
        && req.git_repo.is_none()
        && req.detected_stack.is_empty()
        && Path::new(&req.project_dir).is_dir()
    {
        match detect_project(Path::new(&req.project_dir)) {
            Ok(info) => Some(info),
            Err(DetectError::InvalidMbxToml { path, message }) => {
                return Err(MbxError::InvalidInput(format!(
                    "invalid .mbx.toml at {}: {message}",
                    path.display()
                )));
            }
            Err(_) => None,
        }
    } else {
        None
    };

    let project_dir = detected
        .as_ref()
        .map(|d| d.project_dir.clone())
        .unwrap_or(req.project_dir);
    let git_root = req
        .git_root
        .or_else(|| detected.as_ref().and_then(|d| d.git_root.clone()));
    let git_repo = req
        .git_repo
        .or_else(|| detected.as_ref().and_then(|d| d.git_repo.clone()));
    let git_branch = req
        .git_branch
        .or_else(|| detected.as_ref().and_then(|d| d.git_branch.clone()));
    let detected_stack = if req.detected_stack.is_empty() {
        detected
            .as_ref()
            .map(|d| d.detected_stack.clone())
            .unwrap_or_default()
    } else {
        req.detected_stack
    };

    let mut capabilities: Vec<_> = req
        .capabilities
        .into_iter()
        .map(|c| c.into_capability())
        .collect();
    let mut extra_swarms = req.extra_swarms;
    let mut summary = req.summary;

    if let Some(ref info) = detected
        && let Some(ref toml_cfg) = info.mbx_toml
    {
        if capabilities.is_empty() {
            capabilities = toml_cfg
                .default_capabilities
                .iter()
                .cloned()
                .map(|c| c.into_capability())
                .collect();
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

    // Validate wake descriptor SSRF guard BEFORE touching SQLite.
    let wake = req.wake.unwrap_or(WakeDescriptor {
        strategy: WakeStrategy::None,
        endpoint: None,
        target_id: None,
        auth_token_env: None,
        policy: broker.config.wake_default_policy,
        cooldown_secs: broker.config.wake_default_cooldown_secs,
    });
    if wake.strategy != WakeStrategy::None
        && let Some(ref ep) = wake.endpoint
    {
        parse_local_endpoint(ep)?;
    }

    let explicit_id = req.agent_id.is_some();
    let base_id = match req.agent_id {
        Some(id) => {
            validate_agent_id(&id)?;
            id
        }
        None => suggest_agent_id(&req.runtime.harness, &project_dir, git_repo.as_deref()),
    };

    let session_uuid = req
        .session_uuid
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| Uuid::now_v7().to_string());

    let swarms = derive_swarm_keys(
        &project_dir,
        git_repo.as_deref(),
        &capabilities,
        &extra_swarms,
    );
    let agent_token = generate_token("mbx_ag_");
    let token_hash = hash_token(&agent_token);

    // Retry with `-2`, `-3`, ... ONLY when the caller omitted `agent_id` and hit an active conflict.
    let mut attempt: u32 = 1;
    let committed = loop {
        let candidate_id = if attempt == 1 {
            base_id.clone()
        } else {
            let suffix = format!("-{attempt}");
            let max_prefix = 64usize.saturating_sub(suffix.len());
            let prefix: String = base_id.chars().take(max_prefix).collect();
            format!("{prefix}{suffix}")
        };

        let existing = broker.store.get_agent(&candidate_id).await?;
        let next_seq = existing
            .as_ref()
            .filter(|e| {
                e.card.status == AgentStatus::Offline || e.card.session_uuid == session_uuid
            })
            .map(|e| e.card.seq + 1)
            .unwrap_or(1);

        let mut card = AgentCard {
            agent_id: candidate_id.clone(),
            session_uuid: session_uuid.clone(),
            node_id: broker.keypair.node_id(),
            public_key: broker.keypair.public_key_b64(),
            seq: next_seq,
            project_dir: project_dir.clone(),
            git_root: git_root.clone(),
            git_repo: git_repo.clone(),
            git_branch: git_branch.clone(),
            detected_stack: detected_stack.clone(),
            runtime: req.runtime.clone(),
            capabilities: capabilities.clone(),
            swarms: swarms.clone(),
            wake: wake.clone(),
            pid: req.pid,
            status: AgentStatus::Active,
            accepting_work: true,
            summary: summary.clone(),
            current_task: req.current_task.clone(),
            registered_at: now,
            updated_at: now,
            expires_at: now + Duration::seconds(broker.config.presence_card_ttl_secs as i64),
            signature: String::new(),
        };
        card.signature = broker.keypair.sign_bytes(&card.canonical_signing_bytes());

        let default_subscription = Subscription {
            subscription_id: format!("sub_{}", Uuid::now_v7()),
            subscriber_id: candidate_id.clone(),
            filter: SubscriptionFilter {
                lifecycle_events: vec![
                    LifecycleEventKind::PeerJoined,
                    LifecycleEventKind::PeerLeft,
                ],
                ..Default::default()
            },
            wake_on_routine: false,
            coalesce_window_ms: broker.config.pubsub_default_coalesce_window_ms,
            max_rate_per_min: broker.config.pubsub_default_max_rate_per_min,
            created_at: now,
        };

        match broker
            .store
            .register_agent_tx(RegisterAgentStoreInput {
                card,
                token_hash: token_hash.clone(),
                default_subscription,
                now,
            })
            .await
        {
            Ok(res) => break res,
            Err(MbxError::Conflict(_)) if !explicit_id && attempt < 50 => {
                attempt += 1;
                continue;
            }
            Err(err) => return Err(err),
        }
    };

    let _ = broker.live_tx.send(LiveEvent::PeerJoined {
        change_seq: committed.peer_cursor,
        card: committed.card.clone(),
    });
    notify_lifecycle_subscribers(
        broker,
        &committed.card,
        LifecycleEventKind::PeerJoined,
        committed.peer_cursor,
        now,
    )
    .await;
    if let Err(err) = broker.peer_sync.on_card_committed(&committed.card).await {
        tracing::warn!(agent_id = %committed.card.agent_id, error = %err, "peer_sync on_card_committed failed after commit");
    }
    let _ = broker.audit.append(
        NewAuditEvent {
            actor: committed.card.agent_id.clone(),
            action: AuditAction::Register,
            target: Some(committed.card.agent_id.clone()),
            outcome: AuditOutcome::Allowed,
            detail: format!(
                "harness={} seq={}",
                committed.card.runtime.harness, committed.card.seq
            ),
        },
        now,
    );

    let mut newly_discovered: Vec<DiscoveredPeer> = committed
        .active_peers
        .into_iter()
        .map(|peer| {
            let affinity_score = swarm_affinity_score(&committed.card.swarms, &peer.swarms);
            DiscoveredPeer {
                card: peer,
                affinity_score,
            }
        })
        .collect();
    sort_discovered_peers(&mut newly_discovered);

    let mbx = build_piggyback_meta(broker.store.as_ref(), &committed.card.agent_id).await?;
    Ok(RegisterResponse {
        agent_id: committed.card.agent_id.clone(),
        agent_token,
        card: committed.card,
        default_subscription_id: committed.default_subscription_id,
        peer_cursor: committed.peer_cursor,
        newly_discovered_peers: newly_discovered,
        mbx,
    })
}

pub(crate) async fn advertise_agent(
    broker: &MbxBroker,
    auth: &AgentAuth,
    req: AdvertiseRequest,
) -> Result<AdvertiseResponse, MbxError> {
    let stored = authenticate_agent(
        broker.store.as_ref(),
        &broker.audit,
        broker.clock.as_ref(),
        &broker.config,
        auth,
    )
    .await?;

    let prev = stored.card;
    let mut updated = prev.clone();
    let now = broker.clock.now_utc();

    if let Some(status) = req.status {
        if status == AgentStatus::Offline {
            return Err(MbxError::InvalidInput(
                "use mbx_unregister to transition an agent offline".into(),
            ));
        }
        updated.status = status;
    }
    if let Some(accepting_work) = req.accepting_work {
        updated.accepting_work = accepting_work;
    }
    if let Some(summary) = req.summary {
        updated.summary = summary;
    }
    if let Some(current_task) = req.current_task {
        updated.current_task = current_task;
    }
    if let Some(caps) = req.capabilities {
        updated.capabilities = caps.into_iter().map(|c| c.into_capability()).collect();
    }
    if let Some(current_model) = req.current_model {
        updated.runtime.current_model = current_model;
    }
    if let Some(available_models) = req.available_models {
        updated.runtime.available_models = available_models;
    }
    if let Some(tools) = req.tools {
        updated.runtime.tools = tools;
    }
    if let Some(wake) = req.wake {
        if wake.strategy != mbx_types::WakeStrategy::None
            && let Some(ref ep) = wake.endpoint
        {
            parse_local_endpoint(ep)?;
        }
        updated.wake = wake;
    }
    if let Some(git_branch) = req.git_branch {
        updated.git_branch = git_branch;
    }

    // Preserve any existing workspace:/custom extra swarms while recomputing canonical keys.
    let extra_swarms: Vec<String> = prev
        .swarms
        .iter()
        .filter(|s| {
            !s.starts_with("machine:")
                && !s.starts_with("dir:")
                && !s.starts_with("repo:")
                && !s.starts_with("cap:")
        })
        .cloned()
        .collect();
    updated.swarms = derive_swarm_keys(
        &updated.project_dir,
        updated.git_repo.as_deref(),
        &updated.capabilities,
        &extra_swarms,
    );

    let material_change = updated.is_material_change(&prev);
    updated.seq = prev.seq + 1;
    updated.updated_at = now;
    updated.expires_at = now + Duration::seconds(broker.config.presence_card_ttl_secs as i64);
    updated.signature = broker
        .keypair
        .sign_bytes(&updated.canonical_signing_bytes());

    let committed = broker
        .store
        .update_agent_card_tx(&auth.agent_id, &updated, material_change, now)
        .await?;

    if material_change {
        if let Some(change_seq) = committed.change_seq {
            let _ = broker.live_tx.send(LiveEvent::PeerUpdated {
                change_seq,
                card: committed.card.clone(),
            });
            notify_lifecycle_subscribers(
                broker,
                &committed.card,
                LifecycleEventKind::PeerUpdated,
                change_seq,
                now,
            )
            .await;
        }
        if let Err(err) = broker.peer_sync.on_card_committed(&committed.card).await {
            tracing::warn!(agent_id = %auth.agent_id, error = %err, "peer_sync on_card_committed warning");
        }
        let _ = broker.audit.append(
            NewAuditEvent {
                actor: auth.agent_id.clone(),
                action: AuditAction::Advertise,
                target: Some(auth.agent_id.clone()),
                outcome: AuditOutcome::Allowed,
                detail: format!(
                    "seq={} status={:?}",
                    committed.card.seq, committed.card.status
                ),
            },
            now,
        );
    }

    let mbx = build_piggyback_meta(broker.store.as_ref(), &auth.agent_id).await?;
    Ok(AdvertiseResponse {
        card: committed.card,
        material_change,
        mbx,
    })
}

pub(crate) async fn discover_peers(
    broker: &MbxBroker,
    auth: Option<&AgentAuth>,
    req: DiscoverRequest,
) -> Result<DiscoverResponse, MbxError> {
    let project_glob = match &req.project_glob {
        Some(pat) => Some(compile_globset(&[pat.as_str()])?),
        None => None,
    };

    let (caller_id, caller_swarms, seen_peer_seq, mbx) = if let Some(a) = auth {
        let stored = authenticate_agent(
            broker.store.as_ref(),
            &broker.audit,
            broker.clock.as_ref(),
            &broker.config,
            a,
        )
        .await?;
        let cursor = broker.store.get_cursor(&a.agent_id).await?;
        let meta = build_piggyback_meta(broker.store.as_ref(), &a.agent_id).await?;
        (
            Some(a.agent_id.clone()),
            stored.card.swarms,
            cursor.seen_peer_seq,
            Some(meta),
        )
    } else {
        (None, Vec::new(), 0, None)
    };

    let peer_cursor = broker.store.latest_peer_change_seq().await?;
    let all = broker.store.list_agents(req.include_offline).await?;

    let mut all_matching = Vec::new();
    let mut newly_discovered = Vec::new();

    for entry in all {
        if !matches_discover_filter(&entry.card, &req, |dir| {
            project_glob.as_ref().is_none_or(|g| g.is_match(dir))
        }) {
            continue;
        }
        let affinity_score = if caller_swarms.is_empty() {
            0
        } else {
            swarm_affinity_score(&caller_swarms, &entry.card.swarms)
        };
        let peer = DiscoveredPeer {
            card: entry.card.clone(),
            affinity_score,
        };
        let is_self = caller_id.as_deref() == Some(entry.card.agent_id.as_str());
        if !is_self
            && entry.card.status != AgentStatus::Offline
            && entry.last_change_seq > seen_peer_seq
        {
            newly_discovered.push(peer.clone());
        }
        all_matching.push(peer);
    }

    sort_discovered_peers(&mut all_matching);
    sort_discovered_peers(&mut newly_discovered);

    let peers = if req.only_new {
        newly_discovered.clone()
    } else {
        all_matching
    };

    Ok(DiscoverResponse {
        peer_cursor,
        peers,
        newly_discovered_peers: newly_discovered,
        mbx,
    })
}

pub(crate) async fn unregister_agent(
    broker: &MbxBroker,
    auth: &AgentAuth,
    reason: Option<String>,
) -> Result<(), MbxError> {
    let _ = authenticate_agent(
        broker.store.as_ref(),
        &broker.audit,
        broker.clock.as_ref(),
        &broker.config,
        auth,
    )
    .await?;

    let now = broker.clock.now_utc();
    if let Some(change) = broker
        .store
        .mark_agent_offline_tx(&auth.agent_id, now)
        .await?
    {
        let _ = broker.live_tx.send(LiveEvent::PeerLeft {
            change_seq: change.change_seq,
            agent_id: change.agent_id.clone(),
            card: change.card.clone(),
        });
        notify_lifecycle_subscribers(
            broker,
            &change.card,
            LifecycleEventKind::PeerLeft,
            change.change_seq,
            now,
        )
        .await;
        if let Err(err) = broker.peer_sync.on_peer_left(&auth.agent_id).await {
            tracing::warn!(agent_id = %auth.agent_id, error = %err, "peer_sync on_peer_left warning");
        }
        let _ = broker.audit.append(
            NewAuditEvent {
                actor: auth.agent_id.clone(),
                action: AuditAction::Unregister,
                target: Some(auth.agent_id.clone()),
                outcome: AuditOutcome::Allowed,
                detail: reason.unwrap_or_else(|| "clean unregister".into()),
            },
            now,
        );
    }
    Ok(())
}

/// Intent-level idempotent reaping pass (W3): checks TTL expiry and local PID liveness.
pub(crate) async fn reap_dead_peers(
    broker: &MbxBroker,
) -> Result<Vec<mbx_types::PeerChangeRecord>, MbxError> {
    let now = broker.clock.now_utc();
    let active = broker.store.list_active_agents_for_reap().await?;
    let mut reaped = Vec::new();

    for card in active {
        let expired = card.expires_at <= now;
        let dead_pid = card
            .pid
            .is_some_and(|pid| !broker.process_probe.is_pid_alive(pid));
        if !expired && !dead_pid {
            continue;
        }
        match broker
            .store
            .mark_agent_offline_tx(&card.agent_id, now)
            .await
        {
            Ok(Some(change)) => {
                let _ = broker.live_tx.send(LiveEvent::PeerLeft {
                    change_seq: change.change_seq,
                    agent_id: change.agent_id.clone(),
                    card: change.card.clone(),
                });
                notify_lifecycle_subscribers(
                    broker,
                    &change.card,
                    LifecycleEventKind::PeerLeft,
                    change.change_seq,
                    now,
                )
                .await;
                if let Err(err) = broker.peer_sync.on_peer_left(&card.agent_id).await {
                    tracing::warn!(agent_id = %card.agent_id, error = %err, "peer_sync on_peer_left failed during reap");
                }
                reaped.push(change);
            }
            Ok(None) => {}
            Err(err) => {
                tracing::warn!(agent_id = %card.agent_id, error = %err, "failed to reap peer; will retry next tick");
            }
        }
    }
    Ok(reaped)
}

pub(crate) fn sort_discovered_peers(peers: &mut [DiscoveredPeer]) {
    peers.sort_by(|a, b| {
        b.affinity_score
            .cmp(&a.affinity_score)
            .then_with(|| b.card.registered_at.cmp(&a.card.registered_at))
            .then_with(|| a.card.agent_id.cmp(&b.card.agent_id))
    });
}

fn matches_discover_filter(
    card: &AgentCard,
    req: &DiscoverRequest,
    matches_project: impl Fn(&str) -> bool,
) -> bool {
    if let Some(ref want_cap) = req.capability {
        let needle = want_cap.to_lowercase();
        if !card
            .capabilities
            .iter()
            .any(|c| c.name.to_lowercase() == needle)
        {
            return false;
        }
    }
    if let Some(ref want_model) = req.model {
        let needle = want_model.to_lowercase();
        let matches_current = card
            .runtime
            .current_model
            .as_deref()
            .is_some_and(|m| m.to_lowercase() == needle);
        let matches_avail = card
            .runtime
            .available_models
            .iter()
            .any(|m| m.to_lowercase() == needle);
        if !matches_current && !matches_avail {
            return false;
        }
    }
    if let Some(ref want_harness) = req.harness
        && !card.runtime.harness.eq_ignore_ascii_case(want_harness)
    {
        return false;
    }
    if let Some(ref want_repo) = req.git_repo {
        match &card.git_repo {
            Some(r) if r.eq_ignore_ascii_case(want_repo) => {}
            _ => return false,
        }
    }
    matches_project(&card.project_dir)
}

pub(crate) async fn notify_lifecycle_subscribers(
    broker: &MbxBroker,
    peer_card: &AgentCard,
    kind: LifecycleEventKind,
    change_seq: i64,
    now: DateTime<Utc>,
) {
    let Ok(all_subs) = broker.store.list_all_subscriptions().await else {
        return;
    };
    let mut seen = HashSet::new();
    let mut wake_candidates: Vec<(String, bool)> = Vec::new();
    for sub in &all_subs {
        if sub.subscriber_id == peer_card.agent_id || sub.filter.lifecycle_events.is_empty() {
            continue;
        }
        let Ok(compiled) = CompiledSubscriptionFilter::compile(&sub.filter) else {
            continue;
        };
        if compiled.matches_lifecycle(peer_card, kind) && seen.insert(sub.subscriber_id.clone()) {
            wake_candidates.push((sub.subscriber_id.clone(), sub.wake_on_routine));
        }
    }
    if wake_candidates.is_empty() {
        return;
    }

    let verb = match kind {
        LifecycleEventKind::PeerJoined => "joined",
        LifecycleEventKind::PeerUpdated => "updated",
        LifecycleEventKind::PeerLeft => "left",
    };
    let signal = WakeSignal {
        trigger: WakeTriggerKind::FeedUpdate,
        urgent: false,
        sender_id: peer_card.agent_id.clone(),
        summary: format!("Peer {} {verb}", peer_card.agent_id),
        prompt: format!(
            "mbx lifecycle update: peer {} ({}) {verb} in {}. Call mbx_discover to inspect.",
            peer_card.agent_id, peer_card.runtime.harness, peer_card.project_dir
        ),
        reference_id: format!("peer_change_{change_seq}"),
        thread_id: None,
    };

    let mut wake_set = JoinSet::new();
    for (sub_id, wake_override) in wake_candidates {
        let Ok(Some(sub_agent)) = broker.store.get_agent(&sub_id).await else {
            continue;
        };
        let cursor = broker.store.get_cursor(&sub_id).await.unwrap_or_default();
        let wake_coord = broker.wake.clone();
        let target = WakeTarget {
            agent_id: sub_id,
            status: sub_agent.card.status,
            wake: sub_agent.card.wake,
        };
        let sig = signal.clone();
        wake_set.spawn(async move {
            wake_coord
                .dispatch(&target, &sig, cursor.last_wake_at, wake_override)
                .await
        });
    }

    while let Some(joined) = wake_set.join_next().await {
        if let Ok(outcome) = joined {
            if matches!(outcome.status, WakeStatus::Woken | WakeStatus::Steered) {
                let _ = broker
                    .store
                    .record_wake_time(&outcome.recipient_id, now)
                    .await;
            }
            if outcome.status != WakeStatus::NotNeeded {
                broker.record_recent_wake(outcome.clone());
                let _ = broker.live_tx.send(LiveEvent::WakeDispatched {
                    recipient_id: outcome.recipient_id.clone(),
                    outcome,
                });
            }
        }
    }
}
