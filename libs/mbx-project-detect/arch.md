# `mbx-project-detect` Architecture

## Internal Structure

- `src/lib.rs` — re-exports `ProjectInfo`, `RepoMbxConfig`, `DetectError`, `detect_project`, `normalize_git_remote`, `suggest_agent_id`, `ProcessProbe`, `UnixProcessProbe`, `FakeProcessProbe`.
- `src/git.rs` — pure-Rust `.git` directory/worktree resolver, `HEAD` parser (branch & detached HEAD), minimal `.git/config` `[remote "origin"]` extractor, and `normalize_git_remote`.
- `src/stack.rs` — manifest probe table mapping marker filenames to canonical stack tags.
- `src/config.rs` — upward `.mbx.toml` locator and `toml` parser.
- `src/slug.rs` — UTF-8-safe ASCII slugifier for `suggest_agent_id`.
- `src/process.rs` — `ProcessProbe`, `UnixProcessProbe` (`libc::kill`), and `FakeProcessProbe`.

## Tradeoffs

- **Direct `.git` file parsing over `Command::new("git")`:** Reading `.git/HEAD` and `.git/config` directly executes in microseconds, never spawns a subprocess on hot paths (`mbx check --hook` / `mbx mcp serve` startup), and cannot hang on broken hooks or missing `git` binaries. Tradeoff: exotic reftable-only Git repos fall back gracefully to `git_branch: None` rather than failing detection.
- **Owning `ProcessProbe` in `mbx-project-detect`:** Keeps both `mbx-ports` and `mbx-project-detect` cleanly at Tier 1 with zero dependency between them; `mbx-broker` imports `ProcessProbe` directly from `mbx-project-detect`.
