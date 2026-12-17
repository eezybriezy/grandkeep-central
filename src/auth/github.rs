use std::time::Duration;

use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;

use crate::error::RouterError;
use crate::store::repos::ReplayRepo;
use crate::store::{Expect, StoreError, Version};
use crate::util::{hex_decode, now_unix_secs};

type HmacSha256 = Hmac<Sha256>;

pub const GITHUB_DELIVERY_TTL_SECS: u64 = 24 * 60 * 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GithubDeliveryStatus {
    Processing,
    Done,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GithubDeliveryState {
    pub status: GithubDeliveryStatus,
    pub updated_at: u64,
}

#[derive(Debug, Clone)]
pub enum GithubClaim {
    Proceed(Version),
    DuplicateDone,
}

/// Verifies `X-Hub-Signature-256: sha256=<hex>` in constant time over raw request bytes.
pub fn verify_github_signature(
    secret: &[u8],
    raw_body: &[u8],
    sig_header: Option<&str>,
) -> Result<(), RouterError> {
    let header = sig_header
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| RouterError::Unauthorized("missing X-Hub-Signature-256".into()))?;
    let hex_sig = header
        .strip_prefix("sha256=")
        .ok_or_else(|| RouterError::Unauthorized("malformed X-Hub-Signature-256".into()))?;
    let sig_bytes = hex_decode(hex_sig)
        .ok_or_else(|| RouterError::Unauthorized("invalid hex in X-Hub-Signature-256".into()))?;

    let mut mac = HmacSha256::new_from_slice(secret)
        .map_err(|e| RouterError::Internal(format!("GitHub HMAC init failed: {e}")))?;
    mac.update(raw_body);
    mac.verify_slice(&sig_bytes)
        .map_err(|_| RouterError::Unauthorized("invalid GitHub webhook signature".into()))
}

/// Tracks `X-GitHub-Delivery` so `done` replays drop cleanly while `processing`/`failed` deliveries can retry.
pub async fn claim_github_delivery(
    replay: &ReplayRepo,
    delivery_id: &str,
) -> Result<GithubClaim, RouterError> {
    let delivery_id = delivery_id.trim();
    if delivery_id.is_empty() {
        return Err(RouterError::BadRequest(
            "missing X-GitHub-Delivery header".into(),
        ));
    }

    let ttl = Duration::from_secs(GITHUB_DELIVERY_TTL_SECS);
    let state = GithubDeliveryState {
        status: GithubDeliveryStatus::Processing,
        updated_at: now_unix_secs(),
    };
    let payload = serde_json::to_value(&state)
        .map_err(|e| RouterError::Internal(format!("serialize github state: {e}")))?;

    match replay
        .put_github_delivery(delivery_id, Expect::Absent, payload.clone(), ttl)
        .await
    {
        Ok(ver) => Ok(GithubClaim::Proceed(ver)),
        Err(StoreError::Conflict) => {
            let existing = replay
                .get_github_delivery(delivery_id)
                .await
                .map_err(RouterError::from)?
                .ok_or_else(|| RouterError::Conflict("delivery state vanished".into()))?;
            let parsed: GithubDeliveryState = serde_json::from_value(existing.payload)
                .map_err(|e| RouterError::Internal(format!("decode github delivery state: {e}")))?;
            if parsed.status == GithubDeliveryStatus::Done {
                return Ok(GithubClaim::DuplicateDone);
            }
            let new_ver = replay
                .put_github_delivery(delivery_id, Expect::Version(existing.version), payload, ttl)
                .await
                .map_err(RouterError::from)?;
            Ok(GithubClaim::Proceed(new_ver))
        }
        Err(e) => Err(RouterError::from(e)),
    }
}

pub async fn finish_github_delivery(
    replay: &ReplayRepo,
    delivery_id: &str,
    version: Version,
    status: GithubDeliveryStatus,
) -> Result<(), RouterError> {
    let state = GithubDeliveryState {
        status,
        updated_at: now_unix_secs(),
    };
    let payload = serde_json::to_value(&state)
        .map_err(|e| RouterError::Internal(format!("serialize github state: {e}")))?;
    replay
        .put_github_delivery(
            delivery_id,
            Expect::Version(version),
            payload,
            Duration::from_secs(GITHUB_DELIVERY_TTL_SECS),
        )
        .await
        .map(|_| ())
        .map_err(RouterError::from)
}
