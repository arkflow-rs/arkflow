//! Startup configuration file support for the standalone `arkflow-server`
//! Hub binary (`--config <FILE>`).
//!
//! A [`HubStartupConfig`] carries the full startup surface: every
//! [`ServerConfig`] field (flattened at the top level, including `logging`
//! and `observability`), a `hub` section with `operator_token`, and an `ha`
//! section. Loading resolves secret references
/// (`${env:VAR}`/`${file:PATH}`/`${secret:NAME}`) through the same core
/// resolver the engine config uses, rejects unknown top-level keys (serde
/// `flatten` cannot `deny_unknown_fields`, so the key set is checked
/// against the serialized default), and — after secret resolution — never
/// echoes resolved values in type errors.
use crate::api::ServerConfig;
use crate::hub::{Hub, HubConfig, HubHaConfig};
use arkflow_core::config::ConfigFormat;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

/// The full `arkflow-server` startup configuration.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct HubStartupConfig {
    /// Every `ServerConfig` field at the top level of the file.
    #[serde(flatten)]
    pub server: ServerConfig,
    /// Hub-specific section (fields not already part of `ServerConfig`).
    #[serde(default)]
    pub hub: HubFileConfig,
    /// HA lease-election configuration.
    #[serde(default)]
    pub ha: HubHaConfig,
}

impl HubStartupConfig {
    /// Runtime settings shared by the serving path and offline validation.
    pub fn hub_config(&self) -> HubConfig {
        HubConfig {
            operator_token: self.hub.operator_token.clone(),
            node_token: self.server.node_token.clone(),
            insecure_local: self.server.insecure_local,
            lease_ttl_ms: self.server.lease_ttl_ms,
            poll_interval_ms: self.server.poll_interval_ms,
            session_ttl_ms: self.server.session_ttl_ms,
            approval_required: self.server.approval_required,
            approval_ttl_ms: self.server.approval_ttl_ms,
        }
    }

    /// Validate configured startup settings without opening storage, binding
    /// sockets, starting telemetry, or contacting a remote service. Configured
    /// local TLS material is parsed using the same code as actual startup.
    pub fn check_offline(&self) -> Result<(), StartupConfigError> {
        crate::bootstrap::validate_ha_config(&self.ha, &self.server).map_err(StartupConfigError)?;
        let hub = Hub::new(self.hub_config());
        let address = self.server.hub_bind_address().map_err(|_| {
            StartupConfigError(
                "invalid Hub bind address: address must be an IP address and port".into(),
            )
        })?;
        self.server
            .validate_hub_settings(&hub, self.server.hub_storage.is_some(), address)
            .map_err(|error| StartupConfigError(error.to_string()))?;
        crate::api::build_hub_tls_acceptor(&self.server).map_err(|_| {
            StartupConfigError(
                "Invalid Hub TLS settings: check tls_cert, tls_key, tls_ca, tls_client_auth and referenced PEM files".into(),
            )
        })?;
        Ok(())
    }
}

/// Hub-specific startup fields.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct HubFileConfig {
    /// Operator token for human/admin API access. Supports the same
    /// structured `role|token` credential format as `ARKFLOW_OPERATOR_TOKEN`.
    #[serde(default)]
    pub operator_token: Option<String>,
}

/// A startup configuration failure; the message is user-facing and printed
/// to stderr before any subscriber exists.
#[derive(Debug)]
pub struct StartupConfigError(pub String);

impl std::fmt::Display for StartupConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for StartupConfigError {}

/// Loads and parses the startup configuration file (YAML/JSON/TOML by
/// extension), resolving secret references.
pub fn load_startup_config(path: &str) -> Result<HubStartupConfig, StartupConfigError> {
    load_config(path, false)
}

/// A value-safe mode for command output. Parser errors may quote entire
/// credential-bearing TOML or YAML lines, even without secret references.
pub fn load_config_for_check(
    path: &str,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<HubStartupConfig, StartupConfigError> {
    let mut startup = load_config(path, true)?;
    apply_env_overrides_inner(&mut startup, env, true);
    Ok(startup)
}

fn load_config(path: &str, offline: bool) -> Result<HubStartupConfig, StartupConfigError> {
    let content = std::fs::read_to_string(path).map_err(|error| {
        StartupConfigError(format!("Failed to read config file '{path}': {error}"))
    })?;
    let format = format_from_path(path).ok_or_else(|| {
        StartupConfigError(format!(
            "Unsupported config file extension for '{path}' (expected .yaml, .yml, .json, or .toml)"
        ))
    })?;
    let value = parse_document_value(&content, format, offline)?;
    check_unknown_keys(&value)?;
    if offline {
        check_section_keys(&value)?;
    }
    // After secret resolution a type error would embed resolved values in
    // serde's message; use a fixed, value-independent message like the
    // engine loader (`parse_engine_config`) does. Without references the
    // detailed serde error is safe to surface.
    let had_refs = content.contains("${");
    serde_json::from_value(value).map_err(|error| {
        if had_refs {
            StartupConfigError(
                "Configuration error: validation failed after secret resolution".to_string(),
            )
        } else if offline {
            StartupConfigError(
                "Configuration parsing error: a field has an invalid type or value".into(),
            )
        } else {
            StartupConfigError(format!("Configuration parsing error: {error}"))
        }
    })
}

/// Parses file content into a JSON value tree, resolving secret references
/// when present (mirrors the engine loader's `resolve_document` path).
fn parse_document_value(
    content: &str,
    format: ConfigFormat,
    offline: bool,
) -> Result<Value, StartupConfigError> {
    let diagnostic = |stage: &str, error: &dyn std::fmt::Display| {
        StartupConfigError(if offline {
            stage.to_owned()
        } else {
            format!("{stage}: {error}")
        })
    };
    let mut value: Value = match format {
        ConfigFormat::YAML => serde_yaml::from_str(content)
            .map_err(|error| diagnostic("YAML parsing error", &error))?,
        ConfigFormat::JSON => serde_json::from_str(content)
            .map_err(|error| diagnostic("JSON parsing error", &error))?,
        ConfigFormat::TOML => {
            let document: toml::Value = toml::from_str(content)
                .map_err(|error| diagnostic("TOML parsing error", &error))?;
            serde_json::to_value(document)
                .map_err(|error| diagnostic("TOML conversion error", &error))?
        }
    };
    if content.contains("${") {
        arkflow_core::secret::resolve_value(&mut value)
            .map_err(|error| diagnostic("Failed to resolve secret references", &error))?;
    }
    Ok(value)
}

/// Rejects unknown top-level keys by comparing against the keys the default
/// configuration serializes (which enumerates every real field, including
/// the flattened `ServerConfig`), so a typo like `adress:` fails startup
/// instead of being silently swallowed by `flatten`.
fn check_unknown_keys(value: &Value) -> Result<(), StartupConfigError> {
    let Value::Object(keys) = value else {
        return Err(StartupConfigError(
            "Configuration error: the startup configuration must be a mapping".to_string(),
        ));
    };
    let defaults = serde_json::to_value(HubStartupConfig::default())
        .map_err(|error| StartupConfigError(format!("Configuration error: {error}")))?;
    let Value::Object(default_keys) = defaults else {
        return Err(StartupConfigError(
            "Configuration error: internal default serialization mismatch".to_string(),
        ));
    };
    let known: BTreeSet<&str> = default_keys.keys().map(String::as_str).collect();
    let unknown: Vec<&str> = keys
        .keys()
        .map(String::as_str)
        .filter(|key| !known.contains(key))
        .collect();
    if unknown.is_empty() {
        Ok(())
    } else {
        Err(StartupConfigError(format!(
            "Unknown configuration keys: {}",
            unknown.join(", ")
        )))
    }
}

// These sections have closed schemas and serialize every field (including
// None). Keep new deserialization aliases/omitted fields in sync here.
// Do not recursively interpret arbitrary
// values or maps as startup field names; the actual deserializer owns them.
fn check_section_keys(value: &Value) -> Result<(), StartupConfigError> {
    let defaults = serde_json::to_value(HubStartupConfig::default())
        .map_err(|_| StartupConfigError("Cannot inspect default Hub settings".into()))?;
    for section in [
        "hub",
        "ha",
        "ai",
        "rate_limit",
        "logging",
        "observability",
        "observability.tracing",
    ] {
        let pointer = format!("/{}", section.replace('.', "/"));
        if let (Some(actual), Some(known)) = (
            value.pointer(&pointer).and_then(Value::as_object),
            defaults.pointer(&pointer).and_then(Value::as_object),
        ) {
            if let Some(key) = actual.keys().find(|key| !known.contains_key(*key)) {
                return Err(StartupConfigError(format!(
                    "Unknown configuration key: {section}.{key}"
                )));
            }
        }
    }
    Ok(())
}

/// Applies environment variables over the loaded configuration: a set
/// variable overrides; an invalid value warns on stderr and keeps the
/// underlying value (file value, or the built-in default when no file was
/// loaded). With no file this reproduces the previous env-only binary
/// behavior field by field (see the regression tests).
pub fn apply_env_overrides(cfg: &mut HubStartupConfig, env: &dyn Fn(&str) -> Option<String>) {
    apply_env_overrides_inner(cfg, env, false);
}

// Serving keeps its previous diagnostics. Only preflight suppresses the raw
// value of malformed flags and numbers in case a credential was pasted there.
fn warn_override(name: &str, value: &str, expected: &str, fallback: &str, redact: bool) {
    if redact {
        eprintln!("warning: {name} is not {expected}; {fallback}");
    } else {
        eprintln!("warning: {name}='{value}' is not {expected}; {fallback}");
    }
}

fn apply_env_overrides_inner(
    cfg: &mut HubStartupConfig,
    env: &dyn Fn(&str) -> Option<String>,
    redact: bool,
) {
    let warn = |name: &str, value: &str, expected: &str| {
        warn_override(
            name,
            value,
            expected,
            "keeping the underlying value",
            redact,
        );
    };
    let text = |name: &str| env(name).filter(|value| !value.is_empty());
    // An invalid spelling warns and leaves the target untouched (the file
    // value, or the built-in default without a file).
    let flag = |name: &str, target: &mut bool| {
        if let Some(value) = env(name) {
            match value.as_str() {
                "1" | "true" | "yes" => *target = true,
                "0" | "false" | "no" => *target = false,
                _ => warn(name, &value, "one of 1/true/yes/0/false/no"),
            }
        }
    };
    let number = |name: &str| -> Option<u64> {
        env(name).and_then(|value| match value.parse::<u64>() {
            Ok(parsed) => Some(parsed),
            Err(_) => {
                warn(name, &value, "a number");
                None
            }
        })
    };

    if let Some(value) = env("ARKFLOW_HUB_ADDRESS") {
        cfg.server.address = value;
    }
    if let Some(value) = text("ARKFLOW_NODE_TOKEN") {
        cfg.server.node_token = Some(value);
    }
    if let Some(value) = text("ARKFLOW_HUB_STORAGE") {
        cfg.server.hub_storage = Some(value);
    }
    if let Some(value) = text("ARKFLOW_HUB_TLS_CERT") {
        cfg.server.tls_cert = Some(value);
    }
    if let Some(value) = text("ARKFLOW_HUB_TLS_KEY") {
        cfg.server.tls_key = Some(value);
    }
    if let Some(value) = text("ARKFLOW_HUB_TLS_CA") {
        cfg.server.tls_ca = Some(value);
    }
    if let Some(value) = text("ARKFLOW_HUB_TLS_CLIENT_AUTH") {
        cfg.server.tls_client_auth = Some(value);
    }
    flag(
        "ARKFLOW_HUB_NODE_BOOTSTRAP_DISABLED",
        &mut cfg.server.node_bootstrap_disabled,
    );
    flag(
        "ARKFLOW_ALLOW_SHARED_NODE_TOKEN_BREAK_GLASS",
        &mut cfg.server.allow_shared_node_token_break_glass,
    );
    flag("ARKFLOW_HUB_INSECURE_LOCAL", &mut cfg.server.insecure_local);
    flag(
        "ARKFLOW_APPROVAL_REQUIRED",
        &mut cfg.server.approval_required,
    );
    if let Some(value) = number("ARKFLOW_APPROVAL_TTL_MS") {
        // A sub-floor value does not apply: the env value is rejected and
        // the underlying value (file, else default) stands.
        if value >= 1_000 {
            cfg.server.approval_ttl_ms = value;
        }
    }
    apply_rate_limit_overrides(&mut cfg.server.rate_limit, env, redact);

    if let Some(value) = text("ARKFLOW_OPERATOR_TOKEN") {
        cfg.hub.operator_token = Some(value);
    }

    flag("ARKFLOW_HUB_HA_ENABLED", &mut cfg.ha.enabled);
    if let Some(value) = number("ARKFLOW_HUB_HA_LEASE_TTL_MS") {
        if value >= 1_000 {
            cfg.ha.lease_ttl_ms = value;
        }
    }
    if let Some(value) = text("ARKFLOW_HUB_HA_HOLDER_ID") {
        cfg.ha.holder_id = Some(value);
    }
    if let Some(value) = env("ARKFLOW_HUB_HA_ADVERTISE_URL") {
        cfg.ha.advertise_url = Some(value.trim().to_owned()).filter(|v| !v.is_empty());
    }

    if let Some(value) = text("ARKFLOW_LOG_LEVEL") {
        cfg.server.logging.level = value;
    }
    flag(
        "ARKFLOW_OTEL_TRACING_ENABLED",
        &mut cfg.server.observability.tracing.enabled,
    );
    if let Some(value) = text("ARKFLOW_OTEL_ENDPOINT") {
        cfg.server.observability.tracing.endpoint = value;
    }
    if let Some(value) = text("ARKFLOW_OTEL_SERVICE_NAME") {
        cfg.server.observability.tracing.service_name = value;
    }
    apply_ai_overrides(&mut cfg.server.ai, env, redact);
}

fn apply_ai_overrides(
    cfg: &mut crate::AiCopilotConfig,
    env: &dyn Fn(&str) -> Option<String>,
    redact: bool,
) {
    let warn = |name: &str, value: &str, expected: &str| {
        warn_override(
            name,
            value,
            expected,
            "keeping the underlying value",
            redact,
        );
    };
    let text = |name: &str| env(name).filter(|value| !value.trim().is_empty());
    if let Some(value) = env("ARKFLOW_AI_ENABLED") {
        match value.as_str() {
            "1" | "true" | "yes" => cfg.enabled = true,
            "0" | "false" | "no" => cfg.enabled = false,
            _ => warn("ARKFLOW_AI_ENABLED", &value, "one of 1/true/yes/0/false/no"),
        }
    }
    if let Some(value) = text("ARKFLOW_AI_API_BASE") {
        cfg.api_base = Some(value);
    }
    if let Some(value) = text("ARKFLOW_AI_MODEL") {
        cfg.model = Some(value);
    }
    if let Some(value) = text("ARKFLOW_AI_API_KEY") {
        cfg.api_key = Some(value);
    }
    if let Some(raw) = env("ARKFLOW_AI_TIMEOUT_MS") {
        match raw.parse::<u64>() {
            Ok(v) => cfg.timeout_ms = v,
            Err(_) => warn("ARKFLOW_AI_TIMEOUT_MS", &raw, "a positive integer"),
        }
    }
    if let Some(raw) = env("ARKFLOW_AI_MAX_TOOL_ROUNDS") {
        match raw.parse::<usize>() {
            Ok(v) => cfg.max_tool_rounds = v,
            Err(_) => warn("ARKFLOW_AI_MAX_TOOL_ROUNDS", &raw, "a positive integer"),
        }
    }
    if let Some(raw) = env("ARKFLOW_AI_MAX_TOKENS") {
        match raw.parse::<u32>() {
            Ok(v) => cfg.max_tokens = Some(v),
            Err(_) => warn("ARKFLOW_AI_MAX_TOKENS", &raw, "a positive integer"),
        }
    }
    if let Some(raw) = env("ARKFLOW_AI_REQUESTS_PER_MINUTE") {
        match raw.parse::<u32>() {
            Ok(v) => cfg.requests_per_minute = v,
            Err(_) => warn("ARKFLOW_AI_REQUESTS_PER_MINUTE", &raw, "a positive integer"),
        }
    }
    if let Some(raw) = env("ARKFLOW_AI_BURST") {
        match raw.parse::<u32>() {
            Ok(v) => cfg.burst = v,
            Err(_) => warn("ARKFLOW_AI_BURST", &raw, "a positive integer"),
        }
    }
}

/// Rate-limit overrides; the warn-on-invalid spelling matches the previous
/// binary parser. Unset variables keep the underlying (file or default)
/// value.
fn apply_rate_limit_overrides(
    cfg: &mut arkflow_core::config::RateLimitConfig,
    env: &dyn Fn(&str) -> Option<String>,
    redact: bool,
) {
    let warn = |name: &str, value: &str, expected: &str| {
        warn_override(name, value, expected, "using the default", redact);
    };
    let flag = |name: &str, target: &mut bool| {
        if let Some(value) = env(name) {
            match value.as_str() {
                "1" | "true" | "yes" => *target = true,
                "0" | "false" | "no" => *target = false,
                _ => warn(name, &value, "one of 1/true/yes/0/false/no"),
            }
        }
    };
    let number = |name: &str| -> Option<f64> {
        match env(name) {
            Some(value) => match value.parse::<f64>() {
                Ok(parsed) => Some(parsed),
                Err(_) => {
                    warn(name, &value, "a number");
                    None
                }
            },
            None => None,
        }
    };
    flag("ARKFLOW_RATE_LIMIT_ENABLED", &mut cfg.enabled);
    if let Some(value) = number("ARKFLOW_RATE_LIMIT_PRINCIPAL_RPS") {
        cfg.principal_rps = value;
    }
    if let Some(value) = number("ARKFLOW_RATE_LIMIT_PRINCIPAL_BURST") {
        cfg.principal_burst = value;
    }
    if let Some(value) = number("ARKFLOW_RATE_LIMIT_NODE_RPS") {
        cfg.node_rps = value;
    }
    if let Some(value) = number("ARKFLOW_RATE_LIMIT_NODE_BURST") {
        cfg.node_burst = value;
    }
}

fn format_from_path(path: &str) -> Option<ConfigFormat> {
    let path = path.to_lowercase();
    if path.ends_with(".yaml") || path.ends_with(".yml") {
        Some(ConfigFormat::YAML)
    } else if path.ends_with(".json") {
        Some(ConfigFormat::JSON)
    } else if path.ends_with(".toml") {
        Some(ConfigFormat::TOML)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn startup_file_accepts_ai_section_and_env_overrides() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("hub.yaml");
        std::fs::write(
            &path,
            r#"
address: 127.0.0.1:8080
ai:
  enabled: true
  api_base: https://api.openai.com/v1
  model: gpt-4o-mini
  timeout_ms: 45000
  max_tool_rounds: 6
"#,
        )
        .unwrap();

        let mut loaded = load_startup_config(path.to_str().unwrap()).unwrap();
        assert!(loaded.server.ai.enabled);
        assert_eq!(
            loaded.server.ai.api_base.as_deref(),
            Some("https://api.openai.com/v1")
        );
        assert_eq!(loaded.server.ai.model.as_deref(), Some("gpt-4o-mini"));
        assert_eq!(loaded.server.ai.timeout_ms, 45_000);
        assert_eq!(loaded.server.ai.max_tool_rounds, 6);

        let overrides: HashMap<&str, &str> = [
            ("ARKFLOW_AI_MODEL", "qwen2.5:32b"),
            ("ARKFLOW_AI_API_KEY", "sk-override"),
            ("ARKFLOW_AI_MAX_TOOL_ROUNDS", "10"),
        ]
        .into_iter()
        .collect();
        apply_env_overrides(&mut loaded, &|k| overrides.get(k).map(|v| (*v).to_owned()));
        assert_eq!(loaded.server.ai.model.as_deref(), Some("qwen2.5:32b"));
        assert_eq!(loaded.server.ai.api_key.as_deref(), Some("sk-override"));
        assert_eq!(loaded.server.ai.max_tool_rounds, 10);
    }
}
