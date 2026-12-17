use hmac::{Hmac, Mac};
use sha2::Sha256;

use crate::error::{AppError, RouterError};
use crate::secret::SigningKeyEntry;

type HmacSha256 = Hmac<Sha256>;

/// Keyring supporting zero-downtime `kid` rotation (`entries[0]` is primary mint key).
#[derive(Clone, Debug)]
pub struct Keyring {
    entries: Vec<SigningKeyEntry>,
}

impl Keyring {
    pub fn new(entries: Vec<SigningKeyEntry>) -> Result<Self, AppError> {
        if entries.is_empty() {
            return Err(AppError::Secret(
                "Keyring requires at least one signing key".into(),
            ));
        }
        Ok(Self { entries })
    }

    pub fn primary_kid(&self) -> &str {
        &self.entries[0].kid
    }

    pub fn sign(&self, payload: &[u8]) -> Result<(String, Vec<u8>), RouterError> {
        let primary = &self.entries[0];
        let mut mac = HmacSha256::new_from_slice(primary.key.expose())
            .map_err(|e| RouterError::Internal(format!("HMAC key init failed: {e}")))?;
        mac.update(payload);
        let sig = mac.finalize().into_bytes().to_vec();
        Ok((primary.kid.clone(), sig))
    }

    pub fn verify(&self, kid: &str, payload: &[u8], signature: &[u8]) -> Result<(), RouterError> {
        let entry = self
            .entries
            .iter()
            .find(|e| e.kid == kid)
            .ok_or_else(|| RouterError::Unauthorized("unknown signing key id".into()))?;
        let mut mac = HmacSha256::new_from_slice(entry.key.expose())
            .map_err(|e| RouterError::Internal(format!("HMAC verify init failed: {e}")))?;
        mac.update(payload);
        mac.verify_slice(signature)
            .map_err(|_| RouterError::Unauthorized("invalid token signature".into()))
    }
}
