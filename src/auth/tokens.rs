use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::auth::keyring::Keyring;
use crate::error::RouterError;

pub const MAX_TOKEN_TTL_SECS: u64 = 900;
pub const CLOCK_SKEW_SECS: u64 = 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Audience {
    V1,
    A2a,
    Mcp,
    Acp,
    Worker,
    Dispatch,
    Nodes,
    Inbox,
    Servant,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Claims {
    pub kid: String,
    pub sub: String,
    pub aud: Audience,
    pub scopes: Vec<String>,
    pub iat: u64,
    pub nbf: u64,
    pub exp: u64,
    pub jti: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
}

#[allow(clippy::too_many_arguments)]
pub fn mint_token(
    keyring: &Keyring,
    sub: impl Into<String>,
    aud: Audience,
    scopes: Vec<String>,
    ttl_secs: u64,
    session_id: Option<String>,
    node_id: Option<String>,
    now: u64,
) -> Result<(String, Claims), RouterError> {
    if ttl_secs == 0 || ttl_secs > MAX_TOKEN_TTL_SECS {
        return Err(RouterError::BadRequest(format!(
            "token ttl_secs must be within 1..={MAX_TOKEN_TTL_SECS}"
        )));
    }
    let sub = sub.into();
    if sub.trim().is_empty() {
        return Err(RouterError::BadRequest("token sub cannot be empty".into()));
    }

    let claims = Claims {
        kid: keyring.primary_kid().to_string(),
        sub,
        aud,
        scopes,
        iat: now,
        nbf: now,
        exp: now.saturating_add(ttl_secs),
        jti: Uuid::new_v4().to_string(),
        session_id,
        node_id,
    };

    let claims_json = serde_json::to_vec(&claims)
        .map_err(|e| RouterError::Internal(format!("serialize claims failed: {e}")))?;
    let payload_b64 = URL_SAFE_NO_PAD.encode(&claims_json);
    let (_, sig) = keyring.sign(payload_b64.as_bytes())?;
    let sig_b64 = URL_SAFE_NO_PAD.encode(sig);
    Ok((format!("{payload_b64}.{sig_b64}"), claims))
}

pub fn verify_token(
    keyring: &Keyring,
    token: &str,
    expected_aud: Audience,
    required_scope: Option<&str>,
    now: u64,
) -> Result<Claims, RouterError> {
    let (payload_b64, sig_b64) = token
        .trim()
        .split_once('.')
        .ok_or_else(|| RouterError::Unauthorized("malformed bearer token".into()))?;
    if payload_b64.is_empty() || sig_b64.is_empty() || sig_b64.contains('.') {
        return Err(RouterError::Unauthorized("malformed bearer token".into()));
    }

    let payload_bytes = URL_SAFE_NO_PAD
        .decode(payload_b64.as_bytes())
        .map_err(|_| RouterError::Unauthorized("invalid base64 claims".into()))?;
    let sig_bytes = URL_SAFE_NO_PAD
        .decode(sig_b64.as_bytes())
        .map_err(|_| RouterError::Unauthorized("invalid base64 signature".into()))?;

    let claims: Claims = serde_json::from_slice(&payload_bytes)
        .map_err(|_| RouterError::Unauthorized("invalid token claims schema".into()))?;
    if claims.kid.trim().is_empty() {
        return Err(RouterError::Unauthorized(
            "missing mandatory kid in claims".into(),
        ));
    }

    keyring.verify(&claims.kid, payload_b64.as_bytes(), &sig_bytes)?;

    if claims.exp < claims.iat || claims.exp - claims.iat > MAX_TOKEN_TTL_SECS {
        return Err(RouterError::Unauthorized(
            "token lifetime exceeds 15m maximum".into(),
        ));
    }
    if now > claims.exp.saturating_add(CLOCK_SKEW_SECS) {
        return Err(RouterError::Unauthorized("token expired".into()));
    }
    if now.saturating_add(CLOCK_SKEW_SECS) < claims.nbf {
        return Err(RouterError::Unauthorized(
            "token not yet valid (nbf)".into(),
        ));
    }
    if now.saturating_add(CLOCK_SKEW_SECS) < claims.iat {
        return Err(RouterError::Unauthorized(
            "token issued in future (iat)".into(),
        ));
    }
    if claims.jti.trim().is_empty() {
        return Err(RouterError::Unauthorized("missing jti claim".into()));
    }
    if claims.aud != expected_aud {
        return Err(RouterError::Forbidden("token audience mismatch".into()));
    }
    if let Some(req) = required_scope
        && !claims.scopes.iter().any(|s| s == req || s == "*")
    {
        return Err(RouterError::Forbidden(format!(
            "missing required scope '{req}'"
        )));
    }

    Ok(claims)
}

/// Bounded per-instance in-memory replay cache used on read endpoints to stay inside Firestore free-tier quotas.
#[derive(Debug)]
pub struct JtiMemoryCache {
    seen: DashMap<String, u64>,
    max_entries: usize,
}

impl JtiMemoryCache {
    pub fn new(max_entries: usize) -> Self {
        Self {
            seen: DashMap::new(),
            max_entries: max_entries.max(64),
        }
    }

    /// Returns `true` if `jti` has not been seen yet (and records it until `expires_at_with_skew`).
    pub fn check_and_insert(&self, jti: &str, expires_at_with_skew: u64, now: u64) -> bool {
        if self.seen.len() >= self.max_entries {
            self.seen.retain(|_, exp| *exp > now);
            if self.seen.len() >= self.max_entries {
                let mut to_evict = self.seen.len() / 4;
                let keys: Vec<String> = self
                    .seen
                    .iter()
                    .take(to_evict)
                    .map(|entry| entry.key().clone())
                    .collect();
                for k in keys {
                    if to_evict == 0 {
                        break;
                    }
                    self.seen.remove(&k);
                    to_evict -= 1;
                }
            }
        }
        use dashmap::mapref::entry::Entry;
        match self.seen.entry(jti.to_string()) {
            Entry::Occupied(mut occ) => {
                if *occ.get() <= now {
                    occ.insert(expires_at_with_skew);
                    true
                } else {
                    false
                }
            }
            Entry::Vacant(vac) => {
                vac.insert(expires_at_with_skew);
                true
            }
        }
    }
}
