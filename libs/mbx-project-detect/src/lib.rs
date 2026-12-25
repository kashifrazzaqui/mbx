pub mod config;
pub mod git;
pub mod process;
pub mod runtime;
pub mod slug;
pub mod stack;

use std::fs;
use std::path::{Path, PathBuf};

use thiserror::Error;

pub use config::RepoMbxConfig;
pub use git::normalize_git_remote;
pub use process::{FakeProcessProbe, ProcessProbe, UnixProcessProbe};
pub use runtime::{detect_runtime_capabilities, detect_runtime_capabilities_with_env};
pub use slug::suggest_agent_id;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectInfo {
    pub project_dir: String,
    pub git_root: Option<String>,
    pub git_repo: Option<String>,
    pub git_branch: Option<String>,
    pub detected_stack: Vec<String>,
    pub mbx_toml: Option<RepoMbxConfig>,
}

#[derive(Debug, Error)]
pub enum DetectError {
    #[error("project directory not found: {0}")]
    DirectoryNotFound(PathBuf),
    #[error("invalid .mbx.toml at {path}: {message}")]
    InvalidMbxToml { path: PathBuf, message: String },
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

/// Inspects `dir` (including subdirectories, worktrees, detached HEAD, non-Git folders,
/// and multibyte UTF-8 paths) without spawning external `git` subprocesses.
pub fn detect_project(dir: &Path) -> Result<ProjectInfo, DetectError> {
    if !dir.is_dir() {
        return Err(DetectError::DirectoryNotFound(dir.to_path_buf()));
    }
    let canonical = fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
    let git_info = git::inspect_git(&canonical);
    let git_root_path = git_info.git_root.as_deref().map(Path::new);
    let detected_stack = stack::detect_stack(&canonical, git_root_path);
    let mbx_toml = config::load_nearest_mbx_toml(&canonical, git_root_path)?;

    Ok(ProjectInfo {
        project_dir: canonical.to_string_lossy().into_owned(),
        git_root: git_info.git_root,
        git_repo: git_info.git_repo,
        git_branch: git_info.git_branch,
        detected_stack,
        mbx_toml,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use mbx_types::validate_agent_id;
    use tempfile::TempDir;

    #[test]
    fn should_normalize_ssh_https_and_scp_git_remote_urls() {
        assert_eq!(
            normalize_git_remote("git@github.com:org/repo.git"),
            "github.com/org/repo"
        );
        assert_eq!(
            normalize_git_remote("https://github.com/org/repo.git"),
            "github.com/org/repo"
        );
        assert_eq!(
            normalize_git_remote("ssh://git@gitlab.com:2222/team/service.git"),
            "gitlab.com/team/service"
        );
    }

    #[test]
    fn should_detect_git_branch_stack_and_nested_mbx_toml_from_subdirectory() {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        fs::create_dir_all(root.join(".git")).unwrap();
        fs::write(root.join(".git/HEAD"), "ref: refs/heads/feat/mbx-v1\n").unwrap();
        fs::write(
            root.join(".git/config"),
            "[core]\n\trepositoryformatversion = 0\n[remote \"origin\"]\n\turl = git@github.com:dev/mbx.git\n",
        )
        .unwrap();
        fs::write(root.join("Cargo.toml"), "[workspace]\n").unwrap();
        fs::write(
            root.join(".mbx.toml"),
            "workspace = \"core\"\ndefault_capabilities = [\"rust\", \"api-schema\"]\nsummary = \"Core repo\"\n",
        )
        .unwrap();

        let sub = root.join("services/web");
        fs::create_dir_all(&sub).unwrap();
        fs::write(sub.join("package.json"), "{}").unwrap();
        fs::write(sub.join("tsconfig.json"), "{}").unwrap();

        let info = detect_project(&sub).unwrap();
        assert_eq!(info.git_repo.as_deref(), Some("github.com/dev/mbx"));
        assert_eq!(info.git_branch.as_deref(), Some("feat/mbx-v1"));
        assert!(info.detected_stack.contains(&"rust".to_owned()));
        assert!(info.detected_stack.contains(&"typescript".to_owned()));
        assert!(info.detected_stack.contains(&"node".to_owned()));
        let cfg = info.mbx_toml.expect("should load ancestor .mbx.toml");
        assert_eq!(cfg.workspace.as_deref(), Some("core"));
        assert_eq!(cfg.default_capabilities.len(), 2);
    }

    #[test]
    fn should_handle_detached_head_linked_worktree_multibyte_utf8_and_invalid_toml() {
        let dir = TempDir::new().unwrap();
        let main_git = dir.path().join("main-git");
        let wt_git = main_git.join("worktrees/wt1");
        fs::create_dir_all(&wt_git).unwrap();
        fs::write(
            main_git.join("config"),
            "[remote \"origin\"]\n\turl = https://github.com/org/utf8-repo.git\n",
        )
        .unwrap();
        fs::write(wt_git.join("commondir"), "../..\n").unwrap();
        fs::write(
            wt_git.join("HEAD"),
            "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678\n",
        )
        .unwrap();

        let utf8_dir = dir.path().join("プロジェクト-🚀");
        fs::create_dir_all(&utf8_dir).unwrap();
        fs::write(
            utf8_dir.join(".git"),
            format!("gitdir: {}\n", wt_git.display()),
        )
        .unwrap();

        let info = detect_project(&utf8_dir).unwrap();
        assert_eq!(info.git_branch.as_deref(), Some("HEAD@a1b2c3d4"));
        assert_eq!(info.git_repo.as_deref(), Some("github.com/org/utf8-repo"));
        assert!(info.project_dir.contains("プロジェクト-🚀"));

        let slug = suggest_agent_id("codex", &info.project_dir, None);
        assert!(validate_agent_id(&slug).is_ok());

        let pure_non_ascii = suggest_agent_id("", "/tmp/日本語", None);
        assert_eq!(pure_non_ascii, "agent");
        assert!(validate_agent_id(&pure_non_ascii).is_ok());

        // Malformed .mbx.toml must fail explicitly rather than silently falling back.
        fs::write(
            utf8_dir.join(".mbx.toml"),
            "default_capabilities = [unclosed",
        )
        .unwrap();
        assert!(matches!(
            detect_project(&utf8_dir),
            Err(DetectError::InvalidMbxToml { .. })
        ));
    }

    #[test]
    fn should_probe_current_pid_safely_and_support_fake_process_probe() {
        let unix = UnixProcessProbe;
        assert!(unix.is_pid_alive(std::process::id()));
        assert!(!unix.is_pid_alive(0));
        assert!(!unix.is_pid_alive(u32::MAX));

        let fake = FakeProcessProbe::new([101, 202]);
        assert!(fake.is_pid_alive(101));
        assert!(!fake.is_pid_alive(303));
        fake.mark_dead(101);
        assert!(!fake.is_pid_alive(101));
        fake.mark_alive(303);
        assert!(fake.is_pid_alive(303));
    }
}
