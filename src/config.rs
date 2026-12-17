use std::collections::{BTreeMap, HashSet};
use std::net::SocketAddr;
use std::path::PathBuf;

use clap::{Parser, ValueEnum};
use serde::Deserialize;

use crate::error::AppError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Profile {
    Cloud,
    Local,
    Vm,
}

impl Profile {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cloud => "cloud",
            Self::Local => "local",
            Self::Vm => "vm",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StoreBackendKind {
    Firestore,
    Redb,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelTierConfig {
    pub provider: String,
    #[serde(default)]
    pub base_url: Option<String>,
    pub upstream_model: String,
    #[serde(default)]
    pub local_canary: bool,
    #[serde(default = "default_true")]
    pub supports_chat: bool,
    #[serde(default)]
    pub supports_embeddings: bool,
    #[serde(default)]
    pub supports_images: bool,
    #[serde(default)]
    pub supports_tools: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SecretNamesConfig {
    #[serde(default = "default_signing_keys_secret")]
    pub signing_keys: String,
    #[serde(default = "default_srevar_secret")]
    pub srevar_token: String,
    #[serde(default = "default_v1_secret")]
    pub v1_gateway_key: Option<String>,
    #[serde(default = "default_webhook_secret")]
    pub webhook_hmac: Option<String>,
    #[serde(default = "default_relay_secret")]
    pub cloud_relay_token: Option<String>,
    #[serde(default = "default_gemini_secrets")]
    pub gemini_keys: Vec<String>,
}

impl Default for SecretNamesConfig {
    fn default() -> Self {
        Self {
            signing_keys: default_signing_keys_secret(),
            srevar_token: default_srevar_secret(),
            v1_gateway_key: default_v1_secret(),
            webhook_hmac: default_webhook_secret(),
            cloud_relay_token: default_relay_secret(),
            gemini_keys: default_gemini_secrets(),
        }
    }
}

fn default_signing_keys_secret() -> String {
    "swarm-srevar-signing-keys".to_string()
}
fn default_srevar_secret() -> String {
    "swarm-srevar-token".to_string()
}
fn default_v1_secret() -> Option<String> {
    Some("swarm-v1-gateway-key".to_string())
}
fn default_webhook_secret() -> Option<String> {
    Some("swarm-webhook-hmac".to_string())
}
fn default_relay_secret() -> Option<String> {
    Some("swarm-cloud-relay-token".to_string())
}
fn default_gemini_secrets() -> Vec<String> {
    vec![
        "grandkeep-aiza-key-1".to_string(),
        "grandkeep-aiza-key-2".to_string(),
    ]
}

#[derive(Debug, Clone, Default, Parser)]
#[command(name = "grandkeep-server", about = "Unified Rust hub/worker binary")]
pub struct CliArgs {
    /// Required boot profile (`cloud`, `local`, or `vm`). Never defaulted.
    #[arg(long, value_enum)]
    pub profile: Option<Profile>,

    /// Optional TOML config file parsed with `deny_unknown_fields`.
    #[arg(long)]
    pub config: Option<PathBuf>,

    /// Explicit HTTP bind address override.
    #[arg(long)]
    pub bind: Option<SocketAddr>,

    /// Explicit store backend override (`firestore` or `redb`).
    #[arg(long, value_enum)]
    pub store: Option<StoreBackendKind>,

    /// Local embedded data directory for `redb` and sandbox worktrees.
    #[arg(long)]
    pub data_dir: Option<PathBuf>,

    /// GCP project ID for Firestore / Secret Manager / Pub/Sub.
    #[arg(long)]
    pub gcp_project: Option<String>,

    /// Opt-in `.env` file loading (dev-only under `--profile local` + `dev-env-file`).
    #[arg(long, default_value_t = false)]
    pub allow_env_file: bool,

    /// Disable static `/v1/*` gateway-key fallback and require `vault-oauth`.
    #[arg(long)]
    pub strict_v1_auth: Option<bool>,

    /// Enable stateful `Mcp-Session-Id` SSE sessions (only safe when `max-instances=1` / `local` / `vm`).
    #[arg(long)]
    pub mcp_stateful: Option<bool>,

    /// Idle close duration (seconds) for `/ws/worker` under `--profile cloud`.
    #[arg(long)]
    pub ws_idle_close_secs: Option<u64>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileConfig {
    pub profile: Option<Profile>,
    pub bind: Option<SocketAddr>,
    pub store: Option<StoreBackendKind>,
    pub data_dir: Option<PathBuf>,
    pub gcp_project: Option<String>,
    pub use_secret_manager: Option<bool>,
    pub strict_v1_auth: Option<bool>,
    pub mcp_stateful: Option<bool>,
    pub ws_idle_close_secs: Option<u64>,
    pub drain_budget_secs: Option<u64>,
    pub allowed_ws_origins: Option<Vec<String>>,
    pub allowed_cors_origins: Option<Vec<String>>,
    pub transfer_roots: Option<Vec<PathBuf>>,
    pub model_table: Option<BTreeMap<String, ModelTierConfig>>,
    pub secret_names: Option<SecretNamesConfig>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    pub profile: Profile,
    pub bind: SocketAddr,
    pub store: StoreBackendKind,
    pub data_dir: PathBuf,
    pub gcp_project: Option<String>,
    pub use_secret_manager: bool,
    pub allow_env_file: bool,
    pub strict_v1_auth: bool,
    pub mcp_stateful: bool,
    pub ws_idle_close_secs: Option<u64>,
    pub drain_budget_secs: u64,
    pub allowed_ws_origins: Vec<String>,
    pub allowed_cors_origins: Vec<String>,
    pub transfer_roots: Vec<PathBuf>,
    pub model_table: BTreeMap<String, ModelTierConfig>,
    pub secret_names: SecretNamesConfig,
    pub warnings: Vec<String>,
}

const KNOWN_GRAND_ENV_KEYS: &[&str] = &[
    "GRAND_PROFILE",
    "GRAND_CONFIG",
    "GRAND_BIND",
    "GRAND_STORE",
    "GRAND_DATA_DIR",
    "GRAND_GCP_PROJECT",
    "GRAND_USE_SECRET_MANAGER",
    "GRAND_ALLOW_ENV_FILE",
    "GRAND_STRICT_V1_AUTH",
    "GRAND_MCP_STATEFUL",
    "GRAND_WS_IDLE_CLOSE_SECS",
    "GRAND_DRAIN_BUDGET_SECS",
    "GRAND_MODEL_TABLE",
    "GRAND_ALLOWED_WS_ORIGINS",
    "GRAND_ALLOWED_CORS_ORIGINS",
    "GRAND_SREVAR_TOKEN",
    "GRAND_V1_GATEWAY_KEY",
    "GRAND_WEBHOOK_HMAC",
    "GRAND_CLOUD_RELAY_TOKEN",
    "GRAND_GEMINI_KEYS",
    "GRAND_TEST_FIRESTORE",
    "GRAND_LIVE_GCP_TEST",
];

impl Settings {
    /// Loads settings from CLI flags, process env, and optional TOML file.
    pub fn load(cli: CliArgs) -> Result<Self, AppError> {
        let env_vars: Vec<(String, String)> = std::env::vars().collect();
        let config_path = cli.config.clone().or_else(|| {
            env_vars
                .iter()
                .find(|(k, _)| k == "GRAND_CONFIG")
                .map(|(_, v)| PathBuf::from(v))
        });
        let file_toml = match config_path {
            Some(path) => Some(std::fs::read_to_string(&path).map_err(|e| {
                AppError::Config(format!(
                    "failed reading config file {}: {e}",
                    path.display()
                ))
            })?),
            None => None,
        };
        Self::load_from(cli, &env_vars, file_toml.as_deref())
    }

    /// Pure deterministic loader supporting unit tests (`flags > env > config.toml > profile defaults`).
    pub fn load_from(
        cli: CliArgs,
        env_vars: &[(String, String)],
        file_toml: Option<&str>,
    ) -> Result<Self, AppError> {
        let mut warnings = Vec::new();
        let known_set: HashSet<&str> = KNOWN_GRAND_ENV_KEYS.iter().copied().collect();
        for (k, _) in env_vars {
            if k.starts_with("GRAND_") && !known_set.contains(k.as_str()) {
                warnings.push(format!("unknown environment variable '{k}' ignored"));
            }
        }

        let env_get = |name: &str| -> Option<&str> {
            env_vars
                .iter()
                .rev()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.as_str())
                .filter(|v| !v.trim().is_empty())
        };

        let file_cfg: FileConfig = match file_toml {
            Some(raw) => toml::from_str(raw)
                .map_err(|e| AppError::Config(format!("invalid TOML config: {e}")))?,
            None => FileConfig::default(),
        };

        // Profile is strictly required (flags > env > config.toml, NEVER defaulted).
        let env_profile = match env_get("GRAND_PROFILE") {
            Some(raw) => Some(parse_profile(raw)?),
            None => None,
        };
        let profile = cli
            .profile
            .or(env_profile)
            .or(file_cfg.profile)
            .ok_or_else(|| {
                AppError::Config(
                    "missing required boot profile (--profile cloud|local|vm or GRAND_PROFILE)"
                        .into(),
                )
            })?;

        // Defaults per profile
        let default_port: u16 = match env_get("PORT") {
            Some(raw) => raw
                .parse::<u16>()
                .map_err(|e| AppError::Config(format!("invalid PORT '{raw}': {e}")))?,
            None => 8080,
        };
        let default_bind: SocketAddr = match profile {
            Profile::Cloud => SocketAddr::from(([0, 0, 0, 0], default_port)),
            Profile::Local => SocketAddr::from(([127, 0, 0, 1], 8790)),
            Profile::Vm => SocketAddr::from(([0, 0, 0, 0], 8080)),
        };
        let default_store = match profile {
            Profile::Cloud => StoreBackendKind::Firestore,
            Profile::Local | Profile::Vm => StoreBackendKind::Redb,
        };
        let default_mcp_stateful = match profile {
            Profile::Cloud => false,
            Profile::Local | Profile::Vm => true,
        };
        let default_ws_idle_close = match profile {
            Profile::Cloud => Some(900u64),
            Profile::Local | Profile::Vm => None,
        };
        let default_use_sm = match profile {
            Profile::Local | Profile::Vm => true,
            Profile::Cloud => false,
        };

        // Precedence: flags > env > config.toml > defaults
        let env_bind = match env_get("GRAND_BIND") {
            Some(raw) => Some(
                raw.parse::<SocketAddr>()
                    .map_err(|e| AppError::Config(format!("invalid GRAND_BIND '{raw}': {e}")))?,
            ),
            None => None,
        };
        let bind = cli
            .bind
            .or(env_bind)
            .or(file_cfg.bind)
            .unwrap_or(default_bind);

        let env_store = match env_get("GRAND_STORE") {
            Some(raw) => Some(parse_store(raw)?),
            None => None,
        };
        let store = cli
            .store
            .or(env_store)
            .or(file_cfg.store)
            .unwrap_or(default_store);
        if store != default_store {
            warnings.push(format!(
                "profile '{}' default store is '{:?}', overridden to '{:?}'",
                profile.as_str(),
                default_store,
                store
            ));
        }

        let data_dir = cli
            .data_dir
            .or_else(|| env_get("GRAND_DATA_DIR").map(PathBuf::from))
            .or(file_cfg.data_dir)
            .unwrap_or_else(|| PathBuf::from("./data"));

        let gcp_project = cli
            .gcp_project
            .or_else(|| env_get("GRAND_GCP_PROJECT").map(ToString::to_string))
            .or(file_cfg.gcp_project);

        if store == StoreBackendKind::Firestore && gcp_project.as_deref().unwrap_or("").is_empty() {
            return Err(AppError::Config(
                "store=firestore requires gcp_project (--gcp-project / GRAND_GCP_PROJECT)".into(),
            ));
        }

        let env_allow_env = match env_get("GRAND_ALLOW_ENV_FILE") {
            Some(raw) => parse_bool("GRAND_ALLOW_ENV_FILE", raw)?,
            None => false,
        };
        let allow_env_file = cli.allow_env_file || env_allow_env;
        if allow_env_file && profile != Profile::Local {
            return Err(AppError::Config(format!(
                "--allow-env-file is forbidden under --profile {}",
                profile.as_str()
            )));
        }

        let env_use_sm = match env_get("GRAND_USE_SECRET_MANAGER") {
            Some(raw) => Some(parse_bool("GRAND_USE_SECRET_MANAGER", raw)?),
            None => None,
        };
        let use_secret_manager = env_use_sm
            .or(file_cfg.use_secret_manager)
            .unwrap_or(default_use_sm);

        let env_strict_v1 = match env_get("GRAND_STRICT_V1_AUTH") {
            Some(raw) => Some(parse_bool("GRAND_STRICT_V1_AUTH", raw)?),
            None => None,
        };
        let strict_v1_auth = cli
            .strict_v1_auth
            .or(env_strict_v1)
            .or(file_cfg.strict_v1_auth)
            .unwrap_or(false);

        let env_mcp_stateful = match env_get("GRAND_MCP_STATEFUL") {
            Some(raw) => Some(parse_bool("GRAND_MCP_STATEFUL", raw)?),
            None => None,
        };
        let mcp_stateful = cli
            .mcp_stateful
            .or(env_mcp_stateful)
            .or(file_cfg.mcp_stateful)
            .unwrap_or(default_mcp_stateful);

        let env_ws_idle = match env_get("GRAND_WS_IDLE_CLOSE_SECS") {
            Some(raw) => Some(parse_u64("GRAND_WS_IDLE_CLOSE_SECS", raw)?),
            None => None,
        };
        let ws_idle_close_secs = cli
            .ws_idle_close_secs
            .or(env_ws_idle)
            .or(file_cfg.ws_idle_close_secs)
            .or(default_ws_idle_close);

        let env_drain = match env_get("GRAND_DRAIN_BUDGET_SECS") {
            Some(raw) => Some(parse_u64("GRAND_DRAIN_BUDGET_SECS", raw)?),
            None => None,
        };
        let drain_budget_secs = env_drain.or(file_cfg.drain_budget_secs).unwrap_or(8);

        let allowed_ws_origins = env_get("GRAND_ALLOWED_WS_ORIGINS")
            .map(split_csv)
            .or(file_cfg.allowed_ws_origins)
            .unwrap_or_default();

        let allowed_cors_origins = env_get("GRAND_ALLOWED_CORS_ORIGINS")
            .map(split_csv)
            .or(file_cfg.allowed_cors_origins)
            .unwrap_or_default();

        let transfer_roots = file_cfg.transfer_roots.unwrap_or_default();

        // Fail-loud: model_table cannot be omitted or empty.
        let model_table: BTreeMap<String, ModelTierConfig> = match env_get("GRAND_MODEL_TABLE") {
            Some(raw) => serde_json::from_str(raw)
                .map_err(|e| AppError::Config(format!("invalid GRAND_MODEL_TABLE JSON: {e}")))?,
            None => file_cfg.model_table.unwrap_or_default(),
        };
        if model_table.is_empty() {
            return Err(AppError::Config(
                "model_table is required and cannot be empty (no silent router fallback)".into(),
            ));
        }

        for (tier_name, tier) in &model_table {
            if matches!(tier.provider.as_str(), "openai_compat" | "comfy")
                && tier.base_url.as_deref().unwrap_or("").trim().is_empty()
            {
                return Err(AppError::Config(format!(
                    "model tier '{tier_name}' (provider '{}') requires a non-empty base_url",
                    tier.provider
                )));
            }
        }

        let secret_names = file_cfg.secret_names.unwrap_or_default();

        // Fail-loud check on signing_keys source: must have SIGNING_KEYS in env OR Secret Manager enabled on local/vm.
        let has_signing_env = env_get("SIGNING_KEYS").is_some();
        let can_fetch_sm = matches!(profile, Profile::Local | Profile::Vm)
            && use_secret_manager
            && gcp_project.is_some();
        if !has_signing_env && !can_fetch_sm {
            return Err(AppError::Config(
                "SIGNING_KEYS is required (or enable Secret Manager fetch with gcp_project in local/vm)"
                    .into(),
            ));
        }

        Ok(Self {
            profile,
            bind,
            store,
            data_dir,
            gcp_project,
            use_secret_manager,
            allow_env_file,
            strict_v1_auth,
            mcp_stateful,
            ws_idle_close_secs,
            drain_budget_secs,
            allowed_ws_origins,
            allowed_cors_origins,
            transfer_roots,
            model_table,
            secret_names,
            warnings,
        })
    }
}

fn parse_profile(raw: &str) -> Result<Profile, AppError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "cloud" => Ok(Profile::Cloud),
        "local" => Ok(Profile::Local),
        "vm" => Ok(Profile::Vm),
        other => Err(AppError::Config(format!(
            "invalid profile '{other}' (expected cloud|local|vm)"
        ))),
    }
}

fn parse_store(raw: &str) -> Result<StoreBackendKind, AppError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "firestore" => Ok(StoreBackendKind::Firestore),
        "redb" => Ok(StoreBackendKind::Redb),
        other => Err(AppError::Config(format!(
            "invalid store '{other}' (expected firestore|redb)"
        ))),
    }
}

fn parse_bool(name: &str, raw: &str) -> Result<bool, AppError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        other => Err(AppError::Config(format!(
            "invalid boolean for {name}: '{other}'"
        ))),
    }
}

fn parse_u64(name: &str, raw: &str) -> Result<u64, AppError> {
    raw.trim()
        .parse::<u64>()
        .map_err(|e| AppError::Config(format!("invalid u64 for {name} '{raw}': {e}")))
}

fn split_csv(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE_TOML: &str = r#"
bind = "127.0.0.1:9000"
gcp_project = "grandkeep-hosted"

[model_table.gemini-flash]
provider = "gemini"
upstream_model = "gemini-2.5-flash"
"#;

    fn base_env() -> Vec<(String, String)> {
        vec![("SIGNING_KEYS".into(), "v1:test-secret".into())]
    }

    #[test]
    fn missing_profile_fails_loudly() {
        let res = Settings::load_from(CliArgs::default(), &base_env(), Some(BASE_TOML));
        assert!(matches!(res, Err(AppError::Config(_))));
    }

    #[test]
    fn precedence_flags_gt_env_gt_toml_gt_defaults() {
        let mut env = base_env();
        env.push(("GRAND_PROFILE".into(), "local".into()));
        env.push(("GRAND_BIND".into(), "127.0.0.1:9100".into()));

        // env overrides toml
        let s1 = Settings::load_from(CliArgs::default(), &env, Some(BASE_TOML)).unwrap();
        assert_eq!(s1.bind, "127.0.0.1:9100".parse::<SocketAddr>().unwrap());

        // flag overrides env and toml
        let cli = CliArgs {
            profile: Some(Profile::Vm),
            bind: Some("0.0.0.0:9200".parse().unwrap()),
            ..CliArgs::default()
        };
        let s2 = Settings::load_from(cli, &env, Some(BASE_TOML)).unwrap();
        assert_eq!(s2.profile, Profile::Vm);
        assert_eq!(s2.bind, "0.0.0.0:9200".parse::<SocketAddr>().unwrap());
    }

    #[test]
    fn unknown_toml_field_is_hard_error() {
        let bad_toml = format!("{BASE_TOML}\nunknown_key = true\n");
        let cli = CliArgs {
            profile: Some(Profile::Local),
            ..CliArgs::default()
        };
        let res = Settings::load_from(cli, &base_env(), Some(&bad_toml));
        assert!(matches!(res, Err(AppError::Config(_))));
    }

    #[test]
    fn unknown_grand_env_and_override_emit_warnings() {
        let mut env = base_env();
        env.push(("GRAND_UNKNOWN_FOO".into(), "bar".into()));
        let cli = CliArgs {
            profile: Some(Profile::Local),
            store: Some(StoreBackendKind::Firestore),
            ..CliArgs::default()
        };
        let s = Settings::load_from(cli, &env, Some(BASE_TOML)).unwrap();
        assert!(s.warnings.iter().any(|w| w.contains("GRAND_UNKNOWN_FOO")));
        assert!(s.warnings.iter().any(|w| w.contains("overridden")));
    }

    #[test]
    fn cloud_profile_forbids_allow_env_file() {
        let cli = CliArgs {
            profile: Some(Profile::Cloud),
            allow_env_file: true,
            ..CliArgs::default()
        };
        let res = Settings::load_from(cli, &base_env(), Some(BASE_TOML));
        assert!(matches!(res, Err(AppError::Config(_))));
    }

    #[test]
    fn empty_model_table_and_missing_signing_keys_fail_loudly() {
        let no_models = r#"gcp_project = "grandkeep-hosted""#;
        let cli = CliArgs {
            profile: Some(Profile::Cloud),
            ..CliArgs::default()
        };
        assert!(Settings::load_from(cli.clone(), &base_env(), Some(no_models)).is_err());

        // Cloud without SIGNING_KEYS fails loudly
        let env_no_keys: Vec<(String, String)> = vec![];
        assert!(Settings::load_from(cli, &env_no_keys, Some(BASE_TOML)).is_err());
    }
}
