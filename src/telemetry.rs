use serde::Serialize;
use tracing_subscriber::EnvFilter;

use crate::config::Profile;

#[derive(Debug, Clone, Serialize)]
pub struct BuildInfo {
    pub name: &'static str,
    pub version: &'static str,
    pub rust_version: &'static str,
    pub profile: &'static str,
    pub mcp_protocol: &'static str,
    pub git_sha: &'static str,
}

impl BuildInfo {
    pub fn for_profile(profile: Profile) -> Self {
        Self {
            name: env!("CARGO_PKG_NAME"),
            version: env!("CARGO_PKG_VERSION"),
            rust_version: option_env!("CARGO_PKG_RUST_VERSION").unwrap_or("1.100.1"),
            profile: profile.as_str(),
            mcp_protocol: "2025-03-26",
            git_sha: option_env!("GRAND_GIT_SHA").unwrap_or("dev"),
        }
    }
}

/// Initializes structured tracing (`json()` for Cloud Logging on `cloud`/`vm`, human-readable on `local`).
pub fn init_telemetry(profile: Profile) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    match profile {
        Profile::Cloud | Profile::Vm => {
            let _ = tracing_subscriber::fmt()
                .json()
                .with_current_span(true)
                .with_span_list(false)
                .with_env_filter(filter)
                .try_init();
        }
        Profile::Local => {
            let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
        }
    }
}
