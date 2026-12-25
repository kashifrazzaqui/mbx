use std::sync::Arc;

use mbx_audit::{AuditAction, AuditLog, AuditOutcome, NewAuditEvent};
use mbx_clock::Clock;
use mbx_crypto::{NodeKeypair, constant_time_token_eq};
use mbx_ports::{MbxStore, PayloadSigner, StoredAgent};
use mbx_types::{AgentAuth, AgentStatus, MbxConfig, MbxError, PiggybackMeta};

/// Bridges `Arc<NodeKeypair>` to `mbx_ports::PayloadSigner` for transactional feed commits.
pub(crate) struct NodeKeypairSigner(pub Arc<NodeKeypair>);

impl PayloadSigner for NodeKeypairSigner {
    fn sign(&self, payload: &[u8]) -> String {
        self.0.sign_bytes(payload)
    }
}

/// Verifies `AgentAuth` in constant time against `StoredAgent.token_hash`, rejects
/// offline sessions, audits failures without raw tokens, and refreshes `expires_at`.
pub(crate) async fn authenticate_agent(
    store: &dyn MbxStore,
    audit: &AuditLog,
    clock: &dyn Clock,
    config: &MbxConfig,
    auth: &AgentAuth,
) -> Result<StoredAgent, MbxError> {
    let now = clock.now_utc();
    let Some(stored) = store.get_agent(&auth.agent_id).await? else {
        let _ = audit.append(
            NewAuditEvent {
                actor: auth.agent_id.clone(),
                action: AuditAction::AuthDenied,
                target: Some(auth.agent_id.clone()),
                outcome: AuditOutcome::Denied,
                detail: "unknown agent_id".into(),
            },
            now,
        );
        return Err(MbxError::Unauthorized(format!(
            "unknown agent_id '{}'; call mbx_register first",
            auth.agent_id
        )));
    };

    if !constant_time_token_eq(&auth.agent_token, &stored.token_hash) {
        let _ = audit.append(
            NewAuditEvent {
                actor: auth.agent_id.clone(),
                action: AuditAction::AuthDenied,
                target: Some(auth.agent_id.clone()),
                outcome: AuditOutcome::Denied,
                detail: "invalid agent token".into(),
            },
            now,
        );
        return Err(MbxError::Forbidden(format!(
            "invalid agent_token for agent_id '{}'",
            auth.agent_id
        )));
    }

    if stored.card.status == AgentStatus::Offline {
        return Err(MbxError::Unauthorized(format!(
            "agent '{}' is offline; call mbx_register to rejoin",
            auth.agent_id
        )));
    }

    let expires_at = now + chrono::Duration::seconds(config.presence_card_ttl_secs as i64);
    let _ = store
        .touch_agent_expiry(&auth.agent_id, now, expires_at)
        .await;

    Ok(stored)
}

/// Builds the compact `_mbx` footer attached to every agent tool/API response.
pub(crate) async fn build_piggyback_meta(
    store: &dyn MbxStore,
    agent_id: &str,
) -> Result<PiggybackMeta, MbxError> {
    let unread_messages = store.count_unread_messages(agent_id).await?;
    let unread_updates = store.count_unread_feed_deliveries(agent_id).await?;
    let unreported_peers = store.count_unreported_peers(agent_id).await?;
    Ok(PiggybackMeta {
        agent_id: agent_id.to_owned(),
        unread_messages,
        unread_updates,
        unreported_peers,
    })
}
