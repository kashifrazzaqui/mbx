use std::collections::BTreeSet;
use std::path::Path;

const STACK_MARKERS: &[(&str, &[&str])] = &[
    ("Cargo.toml", &["rust"]),
    ("tsconfig.json", &["typescript"]),
    ("package.json", &["javascript", "node"]),
    ("pyproject.toml", &["python"]),
    ("requirements.txt", &["python"]),
    ("setup.py", &["python"]),
    ("go.mod", &["go"]),
    ("Package.swift", &["swift"]),
    ("pom.xml", &["java"]),
    ("build.gradle", &["java"]),
    ("build.gradle.kts", &["java"]),
    ("Gemfile", &["ruby"]),
    ("build.zig", &["zig"]),
    ("Dockerfile", &["docker"]),
    ("compose.yaml", &["docker"]),
    ("docker-compose.yml", &["docker"]),
    ("flake.nix", &["nix"]),
];

/// Detects language/build stack markers in `project_dir` and optional `git_root`,
/// returning sorted, deduplicated tags.
pub fn detect_stack(project_dir: &Path, git_root: Option<&Path>) -> Vec<String> {
    let mut tags = BTreeSet::new();
    probe_dir(project_dir, &mut tags);
    if let Some(root) = git_root
        && root != project_dir
    {
        probe_dir(root, &mut tags);
    }
    tags.into_iter().collect()
}

fn probe_dir(dir: &Path, tags: &mut BTreeSet<String>) {
    for (marker, stack_tags) in STACK_MARKERS {
        if dir.join(marker).exists() {
            for tag in *stack_tags {
                tags.insert((*tag).to_owned());
            }
        }
    }
}
