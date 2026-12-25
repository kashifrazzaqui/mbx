use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

const MAX_GIT_FILE_BYTES: u64 = 256 * 1024;

#[derive(Debug, Clone, Default)]
pub struct GitInfo {
    pub git_root: Option<String>,
    pub git_repo: Option<String>,
    pub git_branch: Option<String>,
}

/// Pure-Rust `.git` inspector (supporting regular repos, subdirectories, linked
/// worktrees/submodules, and detached HEAD) with zero subprocess spawning.
pub fn inspect_git(canonical_dir: &Path) -> GitInfo {
    let Some((worktree_root, dot_git_path)) = find_git_root(canonical_dir) else {
        return GitInfo::default();
    };

    let git_dir = resolve_git_dir(&worktree_root, &dot_git_path);
    let common_dir = resolve_common_dir(&git_dir);

    let git_branch = read_head_branch(&git_dir);
    let remote_url = read_origin_url(&common_dir).or_else(|| read_origin_url(&git_dir));
    let git_repo = remote_url
        .map(|u| normalize_git_remote(&u))
        .filter(|s| !s.is_empty())
        .or_else(|| {
            worktree_root
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
        });

    GitInfo {
        git_root: Some(worktree_root.to_string_lossy().into_owned()),
        git_repo,
        git_branch,
    }
}

fn find_git_root(start: &Path) -> Option<(PathBuf, PathBuf)> {
    let mut current = Some(start);
    while let Some(dir) = current {
        let candidate = dir.join(".git");
        if candidate.exists() {
            return Some((dir.to_path_buf(), candidate));
        }
        current = dir.parent();
    }
    None
}

fn resolve_git_dir(worktree_root: &Path, dot_git: &Path) -> PathBuf {
    if dot_git.is_dir() {
        return dot_git.to_path_buf();
    }
    // Worktrees and submodules store a `.git` file with `gitdir: <path>`.
    if let Some(content) = read_bounded_string(dot_git)
        && let Some(raw_dir) = content
            .lines()
            .next()
            .and_then(|l| l.trim().strip_prefix("gitdir:"))
    {
        let p = PathBuf::from(raw_dir.trim());
        return if p.is_absolute() {
            p
        } else {
            worktree_root.join(p)
        };
    }
    dot_git.to_path_buf()
}

fn resolve_common_dir(git_dir: &Path) -> PathBuf {
    let commondir_file = git_dir.join("commondir");
    if let Some(content) = read_bounded_string(&commondir_file) {
        let rel = content.trim();
        if !rel.is_empty() {
            let p = PathBuf::from(rel);
            return if p.is_absolute() { p } else { git_dir.join(p) };
        }
    }
    git_dir.to_path_buf()
}

fn read_head_branch(git_dir: &Path) -> Option<String> {
    let head = read_bounded_string(&git_dir.join("HEAD"))?;
    let trimmed = head.trim();
    if let Some(ref_path) = trimmed.strip_prefix("ref:") {
        let ref_name = ref_path.trim();
        let branch = ref_name
            .strip_prefix("refs/heads/")
            .unwrap_or(ref_name)
            .to_owned();
        if !branch.is_empty() {
            return Some(branch);
        }
    }
    // Detached HEAD: raw hex commit SHA.
    if trimmed.len() >= 8 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Some(format!("HEAD@{}", &trimmed[..8].to_lowercase()));
    }
    None
}

fn read_origin_url(git_dir: &Path) -> Option<String> {
    let config = read_bounded_string(&git_dir.join("config"))?;
    let mut in_origin = false;
    for raw_line in config.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            let header = &line[1..line.len() - 1].trim();
            in_origin = header.eq_ignore_ascii_case(r#"remote "origin""#);
            continue;
        }
        if in_origin
            && let Some((key, value)) = line.split_once('=')
            && key.trim().eq_ignore_ascii_case("url")
        {
            let url = value.trim();
            if !url.is_empty() {
                return Some(url.to_owned());
            }
        }
    }
    None
}

fn read_bounded_string(path: &Path) -> Option<String> {
    let file = fs::File::open(path).ok()?;
    let mut limited = file.take(MAX_GIT_FILE_BYTES);
    let mut buf = String::new();
    limited.read_to_string(&mut buf).ok()?;
    Some(buf)
}

/// Normalizes common Git remote URLs (`git@host:org/repo.git`, `https://host/org/repo.git`,
/// `ssh://git@host/org/repo`) into canonical `"host/org/repo"` form.
pub fn normalize_git_remote(remote_url: &str) -> String {
    let trimmed = remote_url.trim();
    let without_scheme = if let Some(rest) = trimmed.strip_prefix("https://") {
        rest
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        rest
    } else if let Some(rest) = trimmed.strip_prefix("ssh://") {
        rest
    } else if let Some(rest) = trimmed.strip_prefix("git://") {
        rest
    } else {
        trimmed
    };

    // Strip optional `user@` prefix (e.g. `git@github.com:org/repo.git`).
    let without_user = match without_scheme.split_once('@') {
        Some((_, after_at)) => after_at,
        None => without_scheme,
    };

    // Convert SCP-style `host:org/repo` into `host/org/repo` (ignoring `host:port/org/repo`).
    let normalized_sep = if let Some((host, rest)) = without_user.split_once(':') {
        if host.contains('/') {
            without_user.to_owned()
        } else if let Some((_, path_after_port)) = rest
            .split_once('/')
            .filter(|(port, _)| !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()))
        {
            format!("{host}/{path_after_port}")
        } else {
            format!("{host}/{rest}")
        }
    } else {
        without_user.to_owned()
    };

    normalized_sep
        .trim_end_matches('/')
        .strip_suffix(".git")
        .unwrap_or(normalized_sep.trim_end_matches('/'))
        .to_owned()
}
