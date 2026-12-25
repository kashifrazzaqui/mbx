# `mbx-project-detect` Specification

## Purpose

Inspects a local working directory to infer canonical `project_dir`, Git metadata (`git_root`, `git_repo`, `git_branch` including detached HEAD), detected language/build stack, optional `.mbx.toml` repo defaults, and deterministic readable agent IDs — and provides the `ProcessProbe` abstraction for local PID liveness checks.

- **Kind:** New leaf-adjacent library (`serde`, `toml`, `libc`, `thiserror`) (Tier 1)
- **Internal dependencies:** `mbx-types`
- **Owned config keys:** Reads optional repository-local `.mbx.toml` (not global daemon config).

---

## Data Structures

```rust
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectInfo {
    pub project_dir: String,
    pub git_root: Option<String>,
    pub git_repo: Option<String>,
    pub git_branch: Option<String>,
    pub detected_stack: Vec<String>,
    pub mbx_toml: Option<RepoMbxConfig>,
}

#[derive(Debug, thiserror::Error)]
pub enum DetectError {
    DirectoryNotFound(PathBuf),
    InvalidMbxToml { path: PathBuf, message: String },
    Io(#[from] std::io::Error),
}
```

---

## Public API

### `project-inspection` — Workspace, Git, Stack & `.mbx.toml` Detection

```rust
/// Inspects `dir` (which may be a subdirectory of a Git repository or a non-Git folder).
/// Canonicalizes `project_dir`, resolves Git metadata without shelling out if `.git` is
/// readable directly (supporting worktrees and detached HEAD), detects language stack,
/// and loads the nearest `.mbx.toml` walking up to `git_root` (or `dir` if non-Git).
pub fn detect_project(dir: &Path) -> Result<ProjectInfo, DetectError>;

/// Normalizes common Git remote URLs (`git@host:org/repo.git`, `https://host/org/repo.git`,
/// `ssh://git@host/org/repo`) into canonical `"host/org/repo"` form.
pub fn normalize_git_remote(remote_url: &str) -> String;

/// Derives a valid, human-readable `agent_id` slug (matching `mbx_types::validate_agent_id`)
/// from `harness`, `project_dir`, and optional `git_repo` (e.g., `"codex-mbx"`).
pub fn suggest_agent_id(harness: &str, project_dir: &str, git_repo: Option<&str>) -> String;

/// Detects harness identity, active model, and available models from CLI overrides,
/// environment variables, and standard non-secret local harness config files
/// (`agy`, `claude`, `codex`, `opencode`, `kcode`).
pub fn detect_runtime_capabilities(
    harness: &str,
    project_dir: &Path,
    extra_args: &[String],
) -> RuntimeCapabilities;
```

Detection rules:
- **Git discovery (no slow/flaky subprocess spawn required for `.git` inspection):**
  - Walks upward from canonicalized `project_dir` looking for `.git` (directory or gitfile `gitdir: ...` for worktrees/submodules).
  - Reads `HEAD`: if `ref: refs/heads/<branch>`, extracts `<branch>`; if raw commit SHA (detached HEAD), returns `"HEAD@<first 8 hex chars>"`.
  - Reads `.git/config` `[remote "origin"]` `url` (checking commondir for worktrees) and normalizes via `normalize_git_remote`; if no `origin` remote exists, falls back to the `git_root` directory basename.
- **Stack markers** (inspected in `project_dir` and `git_root`, returned sorted & deduplicated):
  - `Cargo.toml` → `"rust"`
  - `tsconfig.json` → `"typescript"`
  - `package.json` → `"javascript"` (plus `"node"`)
  - `pyproject.toml` / `requirements.txt` / `setup.py` → `"python"`
  - `go.mod` → `"go"`
  - `Package.swift` → `"swift"`
  - `pom.xml` / `build.gradle` / `build.gradle.kts` → `"java"`
  - `Gemfile` → `"ruby"`
  - `build.zig` → `"zig"`
  - `Dockerfile` / `compose.yaml` / `docker-compose.yml` → `"docker"`
  - `flake.nix` → `"nix"`
- **`.mbx.toml` discovery:** Walks upward from `project_dir` stopping at `git_root` (inclusive) or `project_dir` alone if outside Git. Malformed `.mbx.toml` returns `DetectError::InvalidMbxToml` (never silently ignored).
- **Multibyte UTF-8 paths:** Non-ASCII directory names are preserved in `project_dir` and sanitized safely into ASCII slugs in `suggest_agent_id` (falling back to `"agent"` if no ASCII alphanumerics remain).

### `process-probe` — Local PID Liveness Abstraction

```rust
/// Checks whether a local OS process ID is still alive.
pub trait ProcessProbe: Send + Sync + 'static {
    fn is_pid_alive(&self, pid: u32) -> bool;
}

/// Production Unix probe using `libc::kill(pid, 0)`.
#[derive(Debug, Default, Clone, Copy)]
pub struct UnixProcessProbe;

/// Deterministic test double backed by an in-memory set of alive PIDs.
#[derive(Debug, Default, Clone)]
pub struct FakeProcessProbe { /* Arc<Mutex<HashSet<u32>>> */ }

impl FakeProcessProbe {
    pub fn new(alive_pids: impl IntoIterator<Item = u32>) -> Self;
    pub fn mark_alive(&self, pid: u32);
    pub fn mark_dead(&self, pid: u32);
}
```

---

## Contracts & Invariants

1. **Zero subprocess hangs:** Git metadata inspection reads `.git` files directly in pure Rust with bounded file-size reads (<= 256 KiB), never blocking on external `git` binaries or credential prompts.
2. **Non-default repo safety:** Works identically in subdirectories, dirty working trees, detached HEAD checkouts, linked `git worktree` checkouts, non-Git directories, and paths containing multibyte UTF-8 characters.
3. **Safe `UnixProcessProbe`:** Rejects `pid == 0` and `pid > i32::MAX as u32` as `false` (never accidentally signaling process group `0` or `-1` via `kill`). Returns `true` when `kill(pid, 0)` succeeds or sets `EPERM`, and `false` on `ESRCH`.
4. **Always-valid `suggest_agent_id`:** Output ALWAYS passes `mbx_types::validate_agent_id`.
