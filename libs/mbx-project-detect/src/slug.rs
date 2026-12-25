use std::path::Path;

/// Derives a valid, readable `agent_id` slug guaranteed to pass `mbx_types::validate_agent_id`.
pub fn suggest_agent_id(harness: &str, project_dir: &str, git_repo: Option<&str>) -> String {
    let harness_slug = slugify_segment(harness);
    let project_name = git_repo
        .and_then(|r| r.rsplit('/').next())
        .filter(|s| !s.is_empty())
        .or_else(|| Path::new(project_dir).file_name().and_then(|n| n.to_str()))
        .unwrap_or("workspace");
    let project_slug = slugify_segment(project_name);

    let combined = match (harness_slug.is_empty(), project_slug.is_empty()) {
        (false, false) => format!("{harness_slug}-{project_slug}"),
        (false, true) => harness_slug,
        (true, false) => project_slug,
        (true, true) => "agent".to_owned(),
    };

    let mut trimmed = combined.chars().take(64).collect::<String>();
    while trimmed.ends_with(['-', '_', '.']) {
        trimmed.pop();
    }
    if trimmed.is_empty() || !trimmed.as_bytes()[0].is_ascii_alphanumeric() {
        return "agent".to_owned();
    }
    trimmed
}

fn slugify_segment(raw: &str) -> String {
    let mut out = String::new();
    let mut prev_dash = false;
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            prev_dash = false;
        } else if !out.is_empty() && !prev_dash {
            out.push('-');
            prev_dash = true;
        }
    }
    while out.ends_with('-') {
        out.pop();
    }
    out
}
