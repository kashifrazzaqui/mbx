use std::fs;
use std::path::{Path, PathBuf};

use mbx_types::DomainCapabilityInput;
use serde::{Deserialize, Serialize};

use crate::DetectError;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepoMbxConfig {
    #[serde(default)]
    pub default_capabilities: Vec<DomainCapabilityInput>,
    #[serde(default)]
    pub workspace: Option<String>,
    #[serde(default)]
    pub extra_swarms: Vec<String>,
    #[serde(default)]
    pub summary: Option<String>,
}

/// Walks upward from `project_dir` stopping at `stop_at` (inclusive) to load the
/// nearest `.mbx.toml`. Returns `Err(DetectError::InvalidMbxToml)` if malformed.
pub fn load_nearest_mbx_toml(
    project_dir: &Path,
    stop_at: Option<&Path>,
) -> Result<Option<RepoMbxConfig>, DetectError> {
    let boundary = stop_at.unwrap_or(project_dir);
    let mut current: Option<&Path> = Some(project_dir);

    while let Some(dir) = current {
        let candidate: PathBuf = dir.join(".mbx.toml");
        if candidate.is_file() {
            let content = fs::read_to_string(&candidate)?;
            let parsed: RepoMbxConfig =
                toml::from_str(&content).map_err(|e| DetectError::InvalidMbxToml {
                    path: candidate,
                    message: e.to_string(),
                })?;
            return Ok(Some(parsed));
        }
        if dir == boundary {
            break;
        }
        current = dir.parent();
    }
    Ok(None)
}
