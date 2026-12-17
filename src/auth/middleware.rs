use std::time::Duration;

use axum::Json;
use axum::extract::State;
use axum::http::HeaderMap;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;

use crate::auth::keyring::Keyring;
use crate::auth::tickets::{TicketMeta, mint_ws_ticket};
use crate::auth::tokens::{
    Audience, CLOCK_SKEW_SECS, Claims, JtiMemoryCache, MAX_TOKEN_TTL_SECS, mint_token, verify_token,
};
use crate::error::{AppError, RouterError};
use crate::secret::{SecretBundle, SecretBytes, SecretString};
use crate::store::StoreError;
use crate::store::repos::ReplayRepo;
use crate::util::now_unix_secs;

#[derive(Debug, Clone)]
pub enum V1Principal {
    VaultOAuth(Claims),
    StaticGatewayKey,
}

#[derive(Debug)]
struct BucketState {
    tokens: u32,
    window_start: u64,
}

/// Simple constant-time fallback rate limiter per client key (fixed 1-second refill bucket).
#[derive(Debug)]
pub struct TokenBucketRateLimiter {
    buckets: DashMap<String, BucketState>,
    capacity: u32,
    window_secs: u64,
}

impl TokenBucketRateLimiter {
    pub fn new(capacity: u32, window_secs: u64) -> Self {
        Self {
            buckets: DashMap::new(),
            capacity: capacity.max(1),
            window_secs: window_secs.max(1),
        }
    }

    pub fn check_rate_limit(&self, key: &str, now: u64) -> Result<(), RouterError> {
        let mut entry = self.buckets.entry(key.to_string()).or_insert(BucketState {
            tokens: self.capacity,
            window_start: now,
        });
        if now.saturating_sub(entry.window_start) >= self.window_secs {
            entry.tokens = self.capacity;
            entry.window_start = now;
        }
        if entry.tokens == 0 {
            return Err(RouterError::RateLimited);
        }
        entry.tokens -= 1;
        Ok(())
    }
}

#[derive(Clone)]
pub struct AuthService {
    pub keyring: Keyring,
    srevar_bootstrap: SecretString,
    v1_gateway_key: Option<SecretString>,
    webhook_hmac: Option<SecretBytes>,
    pub replay_repo: ReplayRepo,
    jti_cache: std::sync::Arc<JtiMemoryCache>,
    v1_rate_limiter: std::sync::Arc<TokenBucketRateLimiter>,
    pub allowed_ws_origins: Vec<String>,
    pub strict_v1_auth: bool,
    pub allow_iam_oidc_header: bool,
}

impl AuthService {
    pub fn new(
        secrets: &SecretBundle,
        replay_repo: ReplayRepo,
        allowed_ws_origins: Vec<String>,
        strict_v1_auth: bool,
        allow_iam_oidc_header: bool,
        v1_static_rpm: u32,
    ) -> Result<Self, AppError> {
        let keyring = Keyring::new(secrets.signing_keys.clone())?;
        Ok(Self {
            keyring,
            srevar_bootstrap: secrets.srevar_bootstrap.clone(),
            v1_gateway_key: secrets.v1_gateway_key.clone(),
            webhook_hmac: secrets.webhook_hmac.clone(),
            replay_repo,
            jti_cache: std::sync::Arc::new(JtiMemoryCache::new(10_000)),
            v1_rate_limiter: std::sync::Arc::new(TokenBucketRateLimiter::new(v1_static_rpm, 60)),
            allowed_ws_origins,
            strict_v1_auth,
            allow_iam_oidc_header,
        })
    }

    pub fn webhook_hmac(&self) -> Option<&[u8]> {
        self.webhook_hmac.as_ref().map(SecretBytes::expose)
    }

    pub fn extract_bearer(headers: &HeaderMap) -> Result<&str, RouterError> {
        let raw = headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| RouterError::Unauthorized("missing Authorization header".into()))?;
        let token = raw
            .strip_prefix("Bearer ")
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| RouterError::Unauthorized("expected Bearer authorization".into()))?;
        Ok(token)
    }

    pub fn verify_bootstrap(&self, headers: &HeaderMap) -> Result<String, RouterError> {
        if self.allow_iam_oidc_header
            && let Some(iam_sub) = headers
                .get("x-goog-authenticated-user-email")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
        {
            return Ok(iam_sub.to_string());
        }

        let bearer = Self::extract_bearer(headers)?;
        if ct_eq_str(bearer, self.srevar_bootstrap.expose()) {
            Ok("bootstrap:srevar".to_string())
        } else {
            Err(RouterError::Unauthorized(
                "invalid bootstrap credential".into(),
            ))
        }
    }

    /// Verifies a `vault-oauth` token (`kid`, `<=15m`, `aud`, `scope`) and checks replay defense.
    /// Mutating/sensitive ops persist `jti:<id>` to `ReplayRepo`; high-QPS reads use `JtiMemoryCache`.
    pub async fn verify_vault_request(
        &self,
        headers: &HeaderMap,
        expected_aud: Audience,
        required_scope: Option<&str>,
        persist_replay: bool,
    ) -> Result<Claims, RouterError> {
        let bearer = Self::extract_bearer(headers)?;
        let now = now_unix_secs();
        let claims = verify_token(&self.keyring, bearer, expected_aud, required_scope, now)?;
        let exp_skew = claims.exp.saturating_add(CLOCK_SKEW_SECS);

        if persist_replay {
            let ttl_secs = exp_skew.saturating_sub(now).max(1);
            match self
                .replay_repo
                .record_jti(&claims.jti, Duration::from_secs(ttl_secs))
                .await
            {
                Ok(_) => {}
                Err(StoreError::Conflict) => {
                    return Err(RouterError::Unauthorized("replayed token jti".into()));
                }
                Err(e) => return Err(RouterError::from(e)),
            }
        } else if !self.jti_cache.check_and_insert(&claims.jti, exp_skew, now) {
            return Err(RouterError::Unauthorized("replayed token jti".into()));
        }

        Ok(claims)
    }

    /// Authenticates `/v1/*` via `vault-oauth` (`aud=v1`, `scope=llm:invoke`) or constant-time rate-limited static gateway key.
    pub async fn verify_v1_request(
        &self,
        headers: &HeaderMap,
        rate_key: &str,
    ) -> Result<V1Principal, RouterError> {
        let bearer = Self::extract_bearer(headers)?;
        if !self.strict_v1_auth
            && let Some(ref static_key) = self.v1_gateway_key
            && ct_eq_str(bearer, static_key.expose())
        {
            self.v1_rate_limiter
                .check_rate_limit(rate_key, now_unix_secs())?;
            return Ok(V1Principal::StaticGatewayKey);
        }

        let claims = self
            .verify_vault_request(headers, Audience::V1, Some("llm:invoke"), false)
            .await?;
        Ok(V1Principal::VaultOAuth(claims))
    }
}

pub fn ct_eq_str(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    ab.len() == bb.len() && bool::from(ab.ct_eq(bb))
}

#[derive(Debug, Deserialize)]
pub struct MintTokenRequest {
    pub sub: Option<String>,
    pub aud: Audience,
    #[serde(default)]
    pub scopes: Vec<String>,
    pub ttl_secs: Option<u64>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub node_id: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct MintTokenResponse {
    pub token: String,
    pub kid: String,
    pub expires_in: u64,
    pub jti: String,
}

pub async fn handle_mint_token(
    State(auth): State<std::sync::Arc<AuthService>>,
    headers: HeaderMap,
    Json(req): Json<MintTokenRequest>,
) -> Result<Json<MintTokenResponse>, RouterError> {
    let default_sub = auth.verify_bootstrap(&headers)?;
    let sub = req.sub.unwrap_or(default_sub);
    let ttl = req.ttl_secs.unwrap_or(MAX_TOKEN_TTL_SECS);
    let (token, claims) = mint_token(
        &auth.keyring,
        sub,
        req.aud,
        req.scopes,
        ttl,
        req.session_id,
        req.node_id,
        now_unix_secs(),
    )?;
    Ok(Json(MintTokenResponse {
        token,
        kid: claims.kid,
        expires_in: claims.exp - claims.iat,
        jti: claims.jti,
    }))
}

#[derive(Debug, Deserialize)]
pub struct MintWsTicketRequest {
    pub aud: Audience,
    #[serde(default)]
    pub scopes: Vec<String>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub node_id: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct MintWsTicketResponse {
    pub ticket: String,
    pub expires_in: u64,
}

pub async fn handle_mint_ws_ticket(
    State(auth): State<std::sync::Arc<AuthService>>,
    headers: HeaderMap,
    Json(req): Json<MintWsTicketRequest>,
) -> Result<Json<MintWsTicketResponse>, RouterError> {
    if !matches!(req.aud, Audience::Acp | Audience::Worker) {
        return Err(RouterError::BadRequest(
            "ws-ticket audience must be 'acp' or 'worker'".into(),
        ));
    }
    let claims = auth
        .verify_vault_request(&headers, req.aud, None, true)
        .await?;
    let meta = TicketMeta {
        aud: req.aud,
        sub: claims.sub,
        scopes: if req.scopes.is_empty() {
            claims.scopes
        } else {
            req.scopes
        },
        session_id: req.session_id.or(claims.session_id),
        node_id: req.node_id.or(claims.node_id),
    };
    let ticket = mint_ws_ticket(&auth.replay_repo, meta).await?;
    Ok(Json(MintWsTicketResponse {
        ticket,
        expires_in: crate::auth::tickets::WS_TICKET_TTL_SECS,
    }))
}
