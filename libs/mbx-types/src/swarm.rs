use std::collections::BTreeSet;

use sha2::{Digest, Sha256};

use crate::DomainCapability;

fn short_hash_16(input: &str) -> String {
    let digest = Sha256::digest(input.as_bytes());
    hex::encode(&digest[..8])
}

/// Derives deterministic canonical Swarm Keys for discovery affinity and future P2P routing.
pub fn derive_swarm_keys(
    project_dir: &str,
    git_repo: Option<&str>,
    capabilities: &[DomainCapability],
    extra_swarms: &[String],
) -> Vec<String> {
    let mut keys = BTreeSet::new();
    keys.insert("machine:local".to_owned());
    keys.insert(format!("dir:{}", short_hash_16(project_dir)));
    if let Some(repo) = git_repo {
        let trimmed = repo.trim();
        if !trimmed.is_empty() {
            keys.insert(format!("repo:{}", short_hash_16(&trimmed.to_lowercase())));
        }
    }
    for cap in capabilities {
        let name = cap.name.trim().to_lowercase();
        if !name.is_empty() {
            keys.insert(format!("cap:{name}"));
        }
    }
    for extra in extra_swarms {
        let trimmed = extra.trim();
        if !trimmed.is_empty() {
            keys.insert(trimmed.to_owned());
        }
    }
    keys.into_iter().collect()
}

/// Ranks affinity between two agents based on shared Swarm Keys.
/// Weights: shared `dir:` (+100), `repo:` (+50), `workspace:` (+30), each `cap:` (+10), `machine:` (+1).
pub fn swarm_affinity_score(mine: &[String], peer: &[String]) -> u32 {
    let peer_set: BTreeSet<&str> = peer.iter().map(String::as_str).collect();
    let mut score: u32 = 0;
    let mut seen: BTreeSet<&str> = BTreeSet::new();

    for key in mine {
        let k = key.as_str();
        if !seen.insert(k) || !peer_set.contains(k) {
            continue;
        }
        let weight = if k.starts_with("dir:") {
            100
        } else if k.starts_with("repo:") {
            50
        } else if k.starts_with("workspace:") {
            30
        } else if k.starts_with("cap:") {
            10
        } else if k.starts_with("machine:") {
            1
        } else {
            5
        };
        score = score.saturating_add(weight);
    }
    score
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DomainCapabilityInput;

    #[test]
    fn should_derive_deterministic_swarm_keys_and_rank_by_affinity() {
        let caps_a = vec![
            DomainCapabilityInput::Name("Rust".into()).into_capability(),
            DomainCapabilityInput::Name("api-schema".into()).into_capability(),
        ];
        let caps_b = vec![DomainCapabilityInput::Name("api-schema".into()).into_capability()];

        let a = derive_swarm_keys(
            "/code/mbx",
            Some("github.com/dev/mbx"),
            &caps_a,
            &["workspace:core".into()],
        );
        let same_dir = derive_swarm_keys("/code/mbx", Some("github.com/dev/mbx"), &caps_b, &[]);
        let same_repo = derive_swarm_keys(
            "/code/mbx/sub",
            Some("github.com/dev/mbx"),
            &caps_b,
            &["workspace:core".into()],
        );
        let other_repo = derive_swarm_keys("/code/other", Some("github.com/dev/other"), &[], &[]);

        assert!(a.contains(&"machine:local".to_owned()));
        assert!(a.contains(&"cap:rust".to_owned()));
        assert!(a.contains(&"cap:api-schema".to_owned()));
        assert!(a.contains(&"workspace:core".to_owned()));

        let s_dir = swarm_affinity_score(&a, &same_dir);
        let s_repo = swarm_affinity_score(&a, &same_repo);
        let s_other = swarm_affinity_score(&a, &other_repo);

        assert_eq!(s_dir, 100 + 50 + 10 + 1);
        assert_eq!(s_repo, 50 + 30 + 10 + 1);
        assert_eq!(s_other, 1);
        assert!(s_dir > s_repo && s_repo > s_other);
    }
}
