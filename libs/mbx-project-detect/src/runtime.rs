use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};

use mbx_types::RuntimeCapabilities;

const MAX_CONFIG_BYTES: u64 = 256 * 1024;

/// Detects harness identity, active model, and available models from CLI overrides,
/// environment variables, and standard local harness configuration files.
///
/// Strictly read-only and never fails registration on missing or unreadable config files.
/// Only reads non-secret model keys (`model`, `small_model`, `availableModels`,
/// `modelSettings` keys, `provider.<name>.models` keys).
pub fn detect_runtime_capabilities(
    harness: &str,
    project_dir: &Path,
    extra_args: &[String],
) -> RuntimeCapabilities {
    detect_runtime_capabilities_with_env(harness, project_dir, extra_args, |k| {
        std::env::var(k).ok()
    })
}

/// Deterministic testable version of [`detect_runtime_capabilities`] accepting an env reader.
pub fn detect_runtime_capabilities_with_env<F>(
    harness: &str,
    project_dir: &Path,
    extra_args: &[String],
    env_get: F,
) -> RuntimeCapabilities
where
    F: Fn(&str) -> Option<String>,
{
    let resolved_harness = resolve_harness(harness, &env_get);
    let mut current_model =
        extract_model_from_args(extra_args).or_else(|| non_empty_env(&env_get, "MBX_MODEL"));
    let mut available_models = parse_csv_env(&env_get, "MBX_AVAILABLE_MODELS");

    let home_dir = non_empty_env(&env_get, "HOME").map(PathBuf::from);
    let norm = resolved_harness.to_ascii_lowercase();

    match norm.as_str() {
        "agy" | "antigravity" => {
            if current_model.is_none() {
                current_model = non_empty_env(&env_get, "AGY_MODEL")
                    .or_else(|| non_empty_env(&env_get, "ANTIGRAVITY_MODEL"));
            }
            let mut candidates = Vec::new();
            if let Some(app_data) = non_empty_env(&env_get, "ANTIGRAVITY_APP_DATA_DIR") {
                candidates.push(PathBuf::from(app_data).join("settings.json"));
            }
            if let Some(ref home) = home_dir {
                candidates.push(home.join(".gemini/antigravity-cli/settings.json"));
                candidates.push(home.join(".gemini/antigravity/settings.json"));
            }
            for path in candidates {
                let (model, avail) = read_generic_json_models(&path);
                if current_model.is_none() {
                    current_model = model;
                }
                extend_unique(&mut available_models, avail);
            }
        }
        "claude" | "claude-code" => {
            if current_model.is_none() {
                current_model = non_empty_env(&env_get, "ANTHROPIC_MODEL")
                    .or_else(|| non_empty_env(&env_get, "CLAUDE_MODEL"));
            }
            let mut candidates = vec![
                project_dir.join(".claude/settings.local.json"),
                project_dir.join(".claude/settings.json"),
            ];
            if let Some(ref home) = home_dir {
                candidates.push(home.join(".claude/settings.json"));
            }
            for path in candidates {
                let (model, avail) = read_claude_json_models(&path);
                if current_model.is_none() {
                    current_model = model;
                }
                extend_unique(&mut available_models, avail);
            }
        }
        "codex" => {
            if current_model.is_none() {
                current_model = non_empty_env(&env_get, "CODEX_MODEL")
                    .or_else(|| non_empty_env(&env_get, "OPENAI_MODEL"));
            }
            let mut candidates = vec![project_dir.join(".codex/config.toml")];
            if let Some(codex_home) = non_empty_env(&env_get, "CODEX_HOME") {
                candidates.push(PathBuf::from(codex_home).join("config.toml"));
            }
            if let Some(ref home) = home_dir {
                candidates.push(home.join(".codex/config.toml"));
            }
            for path in candidates {
                let (model, avail) = read_codex_toml_models(&path);
                if current_model.is_none() {
                    current_model = model;
                }
                extend_unique(&mut available_models, avail);
            }
        }
        "opencode" => {
            if current_model.is_none() {
                current_model = non_empty_env(&env_get, "OPENCODE_MODEL");
            }
            let mut candidates = vec![project_dir.join("opencode.json")];
            if let Some(xdg) = non_empty_env(&env_get, "XDG_CONFIG_HOME") {
                candidates.push(PathBuf::from(xdg).join("opencode/opencode.json"));
            }
            if let Some(ref home) = home_dir {
                candidates.push(home.join(".config/opencode/opencode.json"));
            }
            for path in candidates {
                let (model, avail) = read_opencode_json_models(&path);
                if current_model.is_none() {
                    current_model = model;
                }
                extend_unique(&mut available_models, avail);
            }
        }
        "kcode" if current_model.is_none() => {
            current_model = non_empty_env(&env_get, "KCODE_MODEL");
        }
        _ => {}
    }

    RuntimeCapabilities {
        harness: resolved_harness,
        current_model,
        available_models,
        tools: Vec::new(),
    }
}

fn resolve_harness<F>(raw: &str, env_get: &F) -> String
where
    F: Fn(&str) -> Option<String>,
{
    let trimmed = raw.trim();
    if !trimmed.is_empty() && !trimmed.eq_ignore_ascii_case("mcp") {
        return trimmed.to_owned();
    }
    if let Some(explicit) = non_empty_env(env_get, "MBX_HARNESS") {
        return explicit;
    }
    if non_empty_env(env_get, "ANTIGRAVITY_AGENT").is_some()
        || non_empty_env(env_get, "ANTIGRAVITY_APP_DATA_DIR").is_some()
        || non_empty_env(env_get, "ANTIGRAVITY_CONVERSATION_ID").is_some()
    {
        return "agy".to_owned();
    }
    if non_empty_env(env_get, "CLAUDECODE").is_some()
        || non_empty_env(env_get, "CLAUDE_CODE_ENTRYPOINT").is_some()
        || non_empty_env(env_get, "CLAUDE_CODE_SESSION_ID").is_some()
    {
        return "claude".to_owned();
    }
    if non_empty_env(env_get, "CODEX_SANDBOX").is_some()
        || non_empty_env(env_get, "CODEX_CI").is_some()
        || non_empty_env(env_get, "CODEX_THREAD_ID").is_some()
        || non_empty_env(env_get, "CODEX_HOME").is_some()
    {
        return "codex".to_owned();
    }
    if non_empty_env(env_get, "OPENCODE").is_some()
        || non_empty_env(env_get, "OPENCODE_CLIENT").is_some()
    {
        return "opencode".to_owned();
    }
    if non_empty_env(env_get, "KCODE_SESSION").is_some()
        || non_empty_env(env_get, "KCODE_HOME").is_some()
    {
        return "kcode".to_owned();
    }
    if trimmed.is_empty() {
        "unknown".to_owned()
    } else {
        trimmed.to_owned()
    }
}

fn extract_model_from_args(args: &[String]) -> Option<String> {
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg == "--model" || arg == "-m" {
            if let Some(val) = iter.next() {
                let v = val.trim();
                if !v.is_empty() && !v.starts_with('-') {
                    return Some(v.to_owned());
                }
            }
        } else if let Some(rest) = arg
            .strip_prefix("--model=")
            .or_else(|| arg.strip_prefix("-m="))
        {
            let v = rest.trim();
            if !v.is_empty() {
                return Some(v.to_owned());
            }
        }
    }
    None
}

fn non_empty_env<F>(env_get: &F, key: &str) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    env_get(key)
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

fn parse_csv_env<F>(env_get: &F, key: &str) -> Vec<String>
where
    F: Fn(&str) -> Option<String>,
{
    let Some(raw) = non_empty_env(env_get, key) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in raw.split(',') {
        let s = item.trim();
        if !s.is_empty() && !out.iter().any(|existing| existing == s) {
            out.push(s.to_owned());
        }
    }
    out
}

fn read_bounded_utf8(path: &Path) -> Option<String> {
    let meta = fs::metadata(path).ok()?;
    if !meta.is_file() || meta.len() > MAX_CONFIG_BYTES {
        return None;
    }
    let file = File::open(path).ok()?;
    let mut buf = String::new();
    file.take(MAX_CONFIG_BYTES).read_to_string(&mut buf).ok()?;
    Some(buf)
}

fn read_generic_json_models(path: &Path) -> (Option<String>, Vec<String>) {
    let Some(raw) = read_bounded_utf8(path) else {
        return (None, Vec::new());
    };
    let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return (None, Vec::new());
    };
    let model = json_non_empty_str(val.get("model"))
        .or_else(|| json_non_empty_str(val.get("defaultModel")));
    let mut avail = Vec::new();
    collect_json_str_array(val.get("availableModels"), &mut avail);
    (model, avail)
}

fn read_claude_json_models(path: &Path) -> (Option<String>, Vec<String>) {
    let Some(raw) = read_bounded_utf8(path) else {
        return (None, Vec::new());
    };
    let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return (None, Vec::new());
    };
    let model = json_non_empty_str(val.get("model"))
        .or_else(|| json_non_empty_str(val.get("defaultModel")));
    let mut avail = Vec::new();
    collect_json_str_array(val.get("availableModels"), &mut avail);
    if let Some(obj) = val.get("modelSettings").and_then(|v| v.as_object()) {
        let mut keys: Vec<&str> = obj
            .keys()
            .map(String::as_str)
            .filter(|k| !k.trim().is_empty())
            .collect();
        keys.sort_unstable();
        extend_unique(&mut avail, keys.into_iter().map(str::to_owned));
    }
    (model, avail)
}

fn read_codex_toml_models(path: &Path) -> (Option<String>, Vec<String>) {
    let Some(raw) = read_bounded_utf8(path) else {
        return (None, Vec::new());
    };
    let Ok(val) = toml::from_str::<toml::Value>(&raw) else {
        return (None, Vec::new());
    };
    let profile_model = val
        .get("profile")
        .and_then(toml::Value::as_str)
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .and_then(|profile| {
            val.get("profiles")
                .and_then(|ps| ps.get(profile))
                .and_then(|p| p.get("model"))
                .and_then(toml::Value::as_str)
                .map(str::trim)
                .filter(|m| !m.is_empty())
                .map(str::to_owned)
        });
    let top_model = val
        .get("model")
        .and_then(toml::Value::as_str)
        .map(str::trim)
        .filter(|m| !m.is_empty())
        .map(str::to_owned);

    let mut avail = Vec::new();
    if let Some(profiles) = val.get("profiles").and_then(toml::Value::as_table) {
        let mut names: Vec<&String> = profiles.keys().collect();
        names.sort();
        for name in names {
            if let Some(m) = profiles
                .get(name)
                .and_then(|p| p.get("model"))
                .and_then(toml::Value::as_str)
                .map(str::trim)
                .filter(|m| !m.is_empty())
            {
                extend_unique(&mut avail, std::iter::once(m.to_owned()));
            }
        }
    }

    (profile_model.or(top_model), avail)
}

fn read_opencode_json_models(path: &Path) -> (Option<String>, Vec<String>) {
    let Some(raw) = read_bounded_utf8(path) else {
        return (None, Vec::new());
    };
    let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return (None, Vec::new());
    };
    let model = json_non_empty_str(val.get("model"));
    let mut avail = Vec::new();
    if let Some(small) = json_non_empty_str(val.get("small_model")) {
        extend_unique(&mut avail, std::iter::once(small));
    }
    if let Some(providers) = val.get("provider").and_then(|v| v.as_object()) {
        let mut pnames: Vec<&String> = providers.keys().collect();
        pnames.sort();
        for pname in pnames {
            if let Some(models) = providers
                .get(pname)
                .and_then(|p| p.get("models"))
                .and_then(|m| m.as_object())
            {
                let mut mnames: Vec<&String> = models.keys().collect();
                mnames.sort();
                for mname in mnames {
                    let trimmed = mname.trim();
                    if !trimmed.is_empty() {
                        let qualified = if trimmed.starts_with(&format!("{pname}/")) {
                            trimmed.to_owned()
                        } else {
                            format!("{pname}/{trimmed}")
                        };
                        extend_unique(&mut avail, std::iter::once(qualified));
                    }
                }
            }
        }
    }
    (model, avail)
}

fn json_non_empty_str(val: Option<&serde_json::Value>) -> Option<String> {
    val.and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn collect_json_str_array(val: Option<&serde_json::Value>, out: &mut Vec<String>) {
    let Some(arr) = val.and_then(|v| v.as_array()) else {
        return;
    };
    let items = arr
        .iter()
        .filter_map(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    extend_unique(out, items);
}

fn extend_unique<I: IntoIterator<Item = String>>(target: &mut Vec<String>, items: I) {
    for item in items {
        if !target.iter().any(|existing| existing == &item) {
            target.push(item);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use tempfile::TempDir;

    #[test]
    fn should_detect_models_for_agy_claude_codex_and_opencode_without_reading_secrets() {
        let home = TempDir::new().unwrap();
        let proj = TempDir::new().unwrap();

        // 1. Agy settings.json
        fs::create_dir_all(home.path().join(".gemini/antigravity-cli")).unwrap();
        fs::write(
            home.path().join(".gemini/antigravity-cli/settings.json"),
            r#"{"model":"Gemini 4 Neon (XHigh)","apiKey":"SECRET_DO_NOT_USE"}"#,
        )
        .unwrap();

        // 2. Claude settings.json + project override
        fs::create_dir_all(home.path().join(".claude")).unwrap();
        fs::write(
            home.path().join(".claude/settings.json"),
            r#"{"model":"opus","modelSettings":{"claude-opus-5-5":{},"claude-fable-5-2":{}}}"#,
        )
        .unwrap();

        // 3. Codex config.toml
        fs::create_dir_all(home.path().join(".codex")).unwrap();
        fs::write(
            home.path().join(".codex/config.toml"),
            "model = \"gpt-6.2-astra\"\n[profiles.fast]\nmodel = \"o4-mini\"\n",
        )
        .unwrap();

        // 4. OpenCode opencode.json
        fs::create_dir_all(home.path().join(".config/opencode")).unwrap();
        fs::write(
            home.path().join(".config/opencode/opencode.json"),
            r#"{
                "model": "fireworks/glm-5p2",
                "provider": {
                    "openai": {"options": {"apiKey": "sk-secret"}, "models": {"gpt-5.6": {}}},
                    "fireworks": {"models": {"glm-5p2": {}, "deepseek-v4": {}}}
                }
            }"#,
        )
        .unwrap();

        let mut env = HashMap::new();
        env.insert(
            "HOME".to_owned(),
            home.path().to_string_lossy().into_owned(),
        );

        let agy =
            detect_runtime_capabilities_with_env("agy", proj.path(), &[], |k| env.get(k).cloned());
        assert_eq!(agy.harness, "agy");
        assert_eq!(agy.current_model.as_deref(), Some("Gemini 4 Neon (XHigh)"));

        let claude = detect_runtime_capabilities_with_env("claude", proj.path(), &[], |k| {
            env.get(k).cloned()
        });
        assert_eq!(claude.current_model.as_deref(), Some("opus"));
        assert_eq!(
            claude.available_models,
            vec!["claude-fable-5-2", "claude-opus-5-5"]
        );

        let codex = detect_runtime_capabilities_with_env("codex", proj.path(), &[], |k| {
            env.get(k).cloned()
        });
        assert_eq!(codex.current_model.as_deref(), Some("gpt-6.2-astra"));
        assert_eq!(codex.available_models, vec!["o4-mini"]);

        let opencode = detect_runtime_capabilities_with_env("opencode", proj.path(), &[], |k| {
            env.get(k).cloned()
        });
        assert_eq!(opencode.current_model.as_deref(), Some("fireworks/glm-5p2"));
        assert_eq!(
            opencode.available_models,
            vec![
                "fireworks/deepseek-v4",
                "fireworks/glm-5p2",
                "openai/gpt-5.6"
            ]
        );
    }

    #[test]
    fn should_prefer_cli_args_over_mbx_env_over_harness_config_and_auto_detect_harness_for_mcp() {
        let home = TempDir::new().unwrap();
        let proj = TempDir::new().unwrap();
        fs::create_dir_all(home.path().join(".gemini/antigravity-cli")).unwrap();
        fs::write(
            home.path().join(".gemini/antigravity-cli/settings.json"),
            r#"{"model":"Gemini 4 Neon (XHigh)"}"#,
        )
        .unwrap();

        let mut env = HashMap::new();
        env.insert(
            "HOME".to_owned(),
            home.path().to_string_lossy().into_owned(),
        );
        env.insert("ANTIGRAVITY_AGENT".to_owned(), "1".to_owned());

        // Bare "mcp" harness auto-detects "agy" and its configured model.
        let auto =
            detect_runtime_capabilities_with_env("mcp", proj.path(), &[], |k| env.get(k).cloned());
        assert_eq!(auto.harness, "agy");
        assert_eq!(auto.current_model.as_deref(), Some("Gemini 4 Neon (XHigh)"));

        // MBX_MODEL overrides harness config.
        env.insert("MBX_MODEL".to_owned(), "override-env-model".to_owned());
        env.insert("MBX_AVAILABLE_MODELS".to_owned(), "m1, m2, m1".to_owned());
        let env_rt =
            detect_runtime_capabilities_with_env("agy", proj.path(), &[], |k| env.get(k).cloned());
        assert_eq!(env_rt.current_model.as_deref(), Some("override-env-model"));
        assert_eq!(env_rt.available_models, vec!["m1", "m2"]);

        // CLI `--model` / `-m` overrides MBX_MODEL.
        let cli_rt = detect_runtime_capabilities_with_env(
            "claude",
            proj.path(),
            &["--model".into(), "claude-sonnet-4-6".into()],
            |k| env.get(k).cloned(),
        );
        assert_eq!(cli_rt.current_model.as_deref(), Some("claude-sonnet-4-6"));
    }
}
