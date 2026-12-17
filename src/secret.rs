use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::Deserialize;
use tokio::sync::RwLock;
use zeroize::{Zeroize, ZeroizeOnDrop};

use crate::config::{Profile, Settings};
use crate::error::AppError;
use crate::util::now_unix_secs;

/// Zeroized-on-drop UTF-8 secret wrapper that never reveals contents in Debug/Display.
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct SecretString(String);

impl SecretString {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl fmt::Display for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Zeroized-on-drop raw byte secret wrapper that never reveals contents in Debug/Display.
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct SecretBytes(Vec<u8>);

impl SecretBytes {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    pub fn expose(&self) -> &[u8] {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for SecretBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl fmt::Display for SecretBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Named HMAC signing key entry (`kid` + raw key bytes) supporting keyring rotation.
#[derive(Clone, Debug)]
pub struct SigningKeyEntry {
    pub kid: String,
    pub key: SecretBytes,
}

/// Parses `SIGNING_KEYS="v2:<secret>,v1:<prev>"` preserving entry order (`[0]` is primary mint key).
pub fn parse_signing_keys(raw: &str) -> Result<Vec<SigningKeyEntry>, AppError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(AppError::Secret("SIGNING_KEYS cannot be empty".into()));
    }
    let mut seen_kids = HashSet::new();
    let mut entries = Vec::new();
    for segment in trimmed.split(',') {
        let seg = segment.trim();
        if seg.is_empty() {
            return Err(AppError::Secret(
                "SIGNING_KEYS contains an empty segment".into(),
            ));
        }
        let Some((kid_raw, secret_raw)) = seg.split_once(':') else {
            return Err(AppError::Secret(format!(
                "SIGNING_KEYS entry '{seg}' missing ':' separator"
            )));
        };
        let kid = kid_raw.trim();
        let secret = secret_raw.trim();
        if kid.is_empty() || secret.is_empty() {
            return Err(AppError::Secret(
                "SIGNING_KEYS entries must have non-empty kid and secret".into(),
            ));
        }
        if !seen_kids.insert(kid.to_string()) {
            return Err(AppError::Secret(format!(
                "SIGNING_KEYS contains duplicate kid '{kid}'"
            )));
        }
        entries.push(SigningKeyEntry {
            kid: kid.to_string(),
            key: SecretBytes::new(secret.as_bytes().to_vec()),
        });
    }
    if entries.is_empty() {
        return Err(AppError::Secret("SIGNING_KEYS yielded no keys".into()));
    }
    Ok(entries)
}

/// In-memory secret bundle loaded once at startup (never persisted to disk).
#[derive(Clone, Debug)]
pub struct SecretBundle {
    pub signing_keys: Vec<SigningKeyEntry>,
    pub srevar_bootstrap: SecretString,
    pub v1_gateway_key: Option<SecretString>,
    pub webhook_hmac: Option<SecretBytes>,
    pub cloud_relay_token: Option<SecretString>,
    pub gemini_keys: Vec<SecretString>,
}

#[derive(Clone)]
struct CachedToken {
    token: SecretString,
    expires_at: u64,
}

#[derive(Deserialize)]
struct MetadataTokenResp {
    access_token: String,
    expires_in: u64,
}

/// Application Default Credentials token provider (Cloud Run Metadata Server, local `gcloud`, or test double).
#[derive(Clone)]
pub struct AdcTokenProvider(AdcInner);

#[derive(Clone)]
enum AdcInner {
    MetadataServer {
        client: reqwest::Client,
        endpoint: String,
        cache: Arc<RwLock<Option<CachedToken>>>,
    },
    GcloudCli {
        cache: Arc<RwLock<Option<CachedToken>>>,
    },
    StaticForTest(SecretString),
}

impl fmt::Debug for AdcTokenProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            AdcInner::MetadataServer { endpoint, .. } => f
                .debug_struct("MetadataServer")
                .field("endpoint", endpoint)
                .finish(),
            AdcInner::GcloudCli { .. } => f.write_str("GcloudCli"),
            AdcInner::StaticForTest(_) => f.write_str("StaticForTest([REDACTED])"),
        }
    }
}

impl AdcTokenProvider {
    pub const DEFAULT_METADATA_URL: &'static str = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token";

    pub fn metadata_server(client: reqwest::Client) -> Self {
        Self(AdcInner::MetadataServer {
            client,
            endpoint: Self::DEFAULT_METADATA_URL.to_string(),
            cache: Arc::new(RwLock::new(None)),
        })
    }

    pub fn metadata_server_with_url(client: reqwest::Client, endpoint: impl Into<String>) -> Self {
        Self(AdcInner::MetadataServer {
            client,
            endpoint: endpoint.into(),
            cache: Arc::new(RwLock::new(None)),
        })
    }

    pub fn gcloud_cli() -> Self {
        Self(AdcInner::GcloudCli {
            cache: Arc::new(RwLock::new(None)),
        })
    }

    pub fn static_for_test(token: impl Into<String>) -> Self {
        Self(AdcInner::StaticForTest(SecretString::new(token)))
    }

    /// Returns a cached bearer token, refreshing automatically 120 seconds prior to expiry.
    pub async fn bearer_token(&self) -> Result<SecretString, AppError> {
        let now = now_unix_secs();
        match &self.0 {
            AdcInner::StaticForTest(tok) => Ok(tok.clone()),
            AdcInner::MetadataServer {
                client,
                endpoint,
                cache,
            } => {
                if let Some(cached) = cache.read().await.as_ref()
                    && cached.expires_at > now + 120
                {
                    return Ok(cached.token.clone());
                }
                let mut guard = cache.write().await;
                let now = now_unix_secs();
                if let Some(cached) = guard.as_ref()
                    && cached.expires_at > now + 120
                {
                    return Ok(cached.token.clone());
                }
                let resp = client
                    .get(endpoint)
                    .header("Metadata-Flavor", "Google")
                    .send()
                    .await
                    .map_err(|e| AppError::Secret(format!("metadata ADC request failed: {e}")))?;
                if !resp.status().is_success() {
                    return Err(AppError::Secret(format!(
                        "metadata ADC HTTP {}",
                        resp.status()
                    )));
                }
                let body: MetadataTokenResp = resp
                    .json()
                    .await
                    .map_err(|e| AppError::Secret(format!("metadata ADC parse failed: {e}")))?;
                let expires_at = now.saturating_add(body.expires_in);
                let token = SecretString::new(body.access_token);
                *guard = Some(CachedToken {
                    token: token.clone(),
                    expires_at,
                });
                Ok(token)
            }
            AdcInner::GcloudCli { cache } => {
                if let Some(cached) = cache.read().await.as_ref()
                    && cached.expires_at > now + 120
                {
                    return Ok(cached.token.clone());
                }
                let mut guard = cache.write().await;
                let now = now_unix_secs();
                if let Some(cached) = guard.as_ref()
                    && cached.expires_at > now + 120
                {
                    return Ok(cached.token.clone());
                }
                let out = tokio::process::Command::new("gcloud")
                    .args(["auth", "print-access-token"])
                    .output()
                    .await
                    .map_err(|e| AppError::Secret(format!("failed spawning gcloud ADC: {e}")))?;
                if !out.status.success() {
                    let err = String::from_utf8_lossy(&out.stderr);
                    return Err(AppError::Secret(format!(
                        "gcloud auth print-access-token failed: {}",
                        err.trim()
                    )));
                }
                let raw = String::from_utf8(out.stdout)
                    .map_err(|_| AppError::Secret("non-UTF8 gcloud access token".into()))?;
                let trimmed = raw.trim().to_string();
                if trimmed.is_empty() {
                    return Err(AppError::Secret("empty gcloud access token".into()));
                }
                let token = SecretString::new(trimmed);
                *guard = Some(CachedToken {
                    token: token.clone(),
                    expires_at: now + 3000,
                });
                Ok(token)
            }
        }
    }
}

#[derive(Deserialize)]
struct SecretManagerPayload {
    payload: SecretPayloadData,
}

#[derive(Deserialize)]
struct SecretPayloadData {
    data: String,
}

pub struct SecretLoader;

impl SecretLoader {
    pub async fn load(
        profile: Profile,
        settings: &Settings,
        adc: Option<&AdcTokenProvider>,
    ) -> Result<SecretBundle, AppError> {
        if settings.allow_env_file {
            if profile != Profile::Local {
                return Err(AppError::Secret(
                    ".env files are strictly forbidden outside --profile local".into(),
                ));
            }
            #[cfg(feature = "dev-env-file")]
            {
                let _ = dotenvy::dotenv();
            }
            #[cfg(not(feature = "dev-env-file"))]
            {
                return Err(AppError::Secret(
                    "--allow-env-file requires building with --features dev-env-file".into(),
                ));
            }
        }

        let signing_raw = Self::fetch_required(
            profile,
            settings,
            adc,
            "SIGNING_KEYS",
            &settings.secret_names.signing_keys,
        )
        .await?;
        let signing_keys = parse_signing_keys(signing_raw.expose())?;

        let srevar_bootstrap = Self::fetch_required(
            profile,
            settings,
            adc,
            "GRAND_SREVAR_TOKEN",
            &settings.secret_names.srevar_token,
        )
        .await?;

        let v1_gateway_key = Self::fetch_optional(
            profile,
            settings,
            adc,
            "GRAND_V1_GATEWAY_KEY",
            settings.secret_names.v1_gateway_key.as_deref(),
        )
        .await?;

        let webhook_hmac = Self::fetch_optional(
            profile,
            settings,
            adc,
            "GRAND_WEBHOOK_HMAC",
            settings.secret_names.webhook_hmac.as_deref(),
        )
        .await?
        .map(|s| SecretBytes::new(s.expose().as_bytes().to_vec()));

        let cloud_relay_token = Self::fetch_optional(
            profile,
            settings,
            adc,
            "GRAND_CLOUD_RELAY_TOKEN",
            settings.secret_names.cloud_relay_token.as_deref(),
        )
        .await?;

        let mut gemini_keys = Vec::new();
        if let Ok(raw) = std::env::var("GRAND_GEMINI_KEYS") {
            for k in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                gemini_keys.push(SecretString::new(k.to_string()));
            }
        } else if matches!(profile, Profile::Local | Profile::Vm) {
            for name in &settings.secret_names.gemini_keys {
                if let Some(val) = Self::fetch_from_gcp(profile, settings, adc, name).await? {
                    gemini_keys.push(val);
                }
            }
        }

        Ok(SecretBundle {
            signing_keys,
            srevar_bootstrap,
            v1_gateway_key,
            webhook_hmac,
            cloud_relay_token,
            gemini_keys,
        })
    }

    async fn fetch_required(
        profile: Profile,
        settings: &Settings,
        adc: Option<&AdcTokenProvider>,
        env_key: &str,
        secret_name: &str,
    ) -> Result<SecretString, AppError> {
        if let Some(val) =
            Self::fetch_optional(profile, settings, adc, env_key, Some(secret_name)).await?
        {
            return Ok(val);
        }
        Err(AppError::Secret(format!(
            "missing required secret '{env_key}' (or Secret Manager '{secret_name}')"
        )))
    }

    async fn fetch_optional(
        profile: Profile,
        settings: &Settings,
        adc: Option<&AdcTokenProvider>,
        env_key: &str,
        secret_name: Option<&str>,
    ) -> Result<Option<SecretString>, AppError> {
        if let Ok(val) = std::env::var(env_key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Ok(Some(SecretString::new(trimmed.to_string())));
            }
        }
        if matches!(profile, Profile::Local | Profile::Vm)
            && let Some(name) = secret_name
            && settings.use_secret_manager
        {
            return Self::fetch_from_gcp(profile, settings, adc, name).await;
        }
        Ok(None)
    }

    async fn fetch_from_gcp(
        profile: Profile,
        settings: &Settings,
        adc: Option<&AdcTokenProvider>,
        secret_name: &str,
    ) -> Result<Option<SecretString>, AppError> {
        match profile {
            Profile::Cloud => Ok(None),
            Profile::Local => {
                let project = settings.gcp_project.as_deref().ok_or_else(|| {
                    AppError::Secret("gcp_project required for Secret Manager fetch".into())
                })?;
                let out = tokio::process::Command::new("gcloud")
                    .args([
                        "secrets",
                        "versions",
                        "access",
                        "latest",
                        "--secret",
                        secret_name,
                        "--project",
                        project,
                    ])
                    .output()
                    .await
                    .map_err(|e| {
                        AppError::Secret(format!("failed spawning gcloud secrets: {e}"))
                    })?;
                if !out.status.success() {
                    return Ok(None);
                }
                let raw = String::from_utf8(out.stdout)
                    .map_err(|_| AppError::Secret("non-UTF8 secret payload".into()))?;
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(SecretString::new(trimmed.to_string())))
                }
            }
            Profile::Vm => {
                let project = settings.gcp_project.as_deref().ok_or_else(|| {
                    AppError::Secret("gcp_project required for VM Secret Manager fetch".into())
                })?;
                let Some(provider) = adc else {
                    return Ok(None);
                };
                let token = provider.bearer_token().await?;
                let url = format!(
                    "https://secretmanager.googleapis.com/v1/projects/{project}/secrets/{secret_name}/versions/latest:access"
                );
                let client = reqwest::Client::new();
                let resp = client
                    .get(url)
                    .bearer_auth(token.expose())
                    .send()
                    .await
                    .map_err(|e| {
                        AppError::Secret(format!("Secret Manager REST call failed: {e}"))
                    })?;
                if resp.status() == reqwest::StatusCode::NOT_FOUND {
                    return Ok(None);
                }
                if !resp.status().is_success() {
                    return Err(AppError::Secret(format!(
                        "Secret Manager REST HTTP {}",
                        resp.status()
                    )));
                }
                let payload: SecretManagerPayload = resp
                    .json()
                    .await
                    .map_err(|e| AppError::Secret(format!("Secret Manager parse failed: {e}")))?;
                let decoded = STANDARD
                    .decode(payload.payload.data.trim())
                    .map_err(|e| AppError::Secret(format!("base64 decode failed: {e}")))?;
                let text = String::from_utf8(decoded)
                    .map_err(|_| AppError::Secret("Secret Manager value not UTF-8".into()))?;
                Ok(Some(SecretString::new(text.trim().to_string())))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_debug_and_display_are_redacted() {
        let s = SecretString::new("super-secret-value-123");
        let b = SecretBytes::new(b"raw-secret-bytes".to_vec());
        assert_eq!(format!("{s:?}"), "[REDACTED]");
        assert_eq!(format!("{s}"), "[REDACTED]");
        assert_eq!(format!("{b:?}"), "[REDACTED]");
        assert_eq!(format!("{b}"), "[REDACTED]");
        assert_eq!(s.expose(), "super-secret-value-123");
    }

    #[test]
    fn parse_signing_keys_valid_and_edge_cases() {
        let parsed = parse_signing_keys("v2:alpha:beta, v1:gamma").unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].kid, "v2");
        assert_eq!(parsed[0].key.expose(), b"alpha:beta");
        assert_eq!(parsed[1].kid, "v1");
        assert_eq!(parsed[1].key.expose(), b"gamma");

        assert!(parse_signing_keys("").is_err());
        assert!(parse_signing_keys("   ").is_err());
        assert!(parse_signing_keys("v1").is_err());
        assert!(parse_signing_keys(":secret").is_err());
        assert!(parse_signing_keys("v1:").is_err());
        assert!(parse_signing_keys("v1:a,v1:b").is_err());
        assert!(parse_signing_keys("v1:a,").is_err());
    }
}
