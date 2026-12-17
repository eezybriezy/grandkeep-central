use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use futures_util::StreamExt;
use serde_json::Value;
use tokio::sync::{Mutex, RwLock};

use crate::config::Settings;
use crate::error::{AppError, RouterError};
use crate::providers::gemini::GeminiProvider;
use crate::providers::openai_compat::OpenAiCompatProvider;
use crate::providers::{
    ChatRequest, HealthState, ModelDescriptor, ProviderBackend, ProviderCaps, RawByteStream,
    RawJsonResponse,
};
use crate::secret::SecretBundle;
use crate::util::now_unix_secs;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CircuitState {
    Closed,
    Open { open_until: u64 },
    HalfOpen,
}

#[derive(Debug)]
pub struct CircuitBreaker {
    failure_threshold: u32,
    cooldown_secs: u64,
    consecutive_failures: u32,
    state: CircuitState,
}

impl CircuitBreaker {
    pub fn new(failure_threshold: u32, cooldown_secs: u64) -> Self {
        Self {
            failure_threshold: failure_threshold.max(1),
            cooldown_secs: cooldown_secs.max(1),
            consecutive_failures: 0,
            state: CircuitState::Closed,
        }
    }

    pub fn allow_request(&mut self, now: u64) -> bool {
        match self.state {
            CircuitState::Closed | CircuitState::HalfOpen => true,
            CircuitState::Open { open_until } => {
                if now >= open_until {
                    self.state = CircuitState::HalfOpen;
                    true
                } else {
                    false
                }
            }
        }
    }

    pub fn record_success(&mut self) {
        self.consecutive_failures = 0;
        self.state = CircuitState::Closed;
    }

    pub fn record_failure(&mut self, now: u64) {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        if self.consecutive_failures >= self.failure_threshold {
            self.state = CircuitState::Open {
                open_until: now.saturating_add(self.cooldown_secs),
            };
        }
    }
}

#[derive(Debug, Clone)]
pub struct StreamStats {
    pub request_id: String,
    pub model: String,
    pub provider: String,
    pub key_index: usize,
    pub chunks: u64,
    pub bytes: u64,
    pub ttft_ms: Option<u64>,
    pub finished: bool,
    pub error: Option<String>,
}

/// Bifrost-style lightweight streaming accumulator keyed by `request_id` (zero body buffering).
#[derive(Debug, Default)]
pub struct StreamAccumulator {
    stats: DashMap<String, StreamStats>,
}

impl StreamAccumulator {
    pub fn new() -> Self {
        Self {
            stats: DashMap::new(),
        }
    }

    pub fn start(&self, request_id: &str, model: &str, provider: &str, key_index: usize) {
        self.stats.insert(
            request_id.to_string(),
            StreamStats {
                request_id: request_id.to_string(),
                model: model.to_string(),
                provider: provider.to_string(),
                key_index,
                chunks: 0,
                bytes: 0,
                ttft_ms: None,
                finished: false,
                error: None,
            },
        );
    }

    pub fn record_chunk(&self, request_id: &str, byte_len: usize, elapsed_ms: u64) {
        if let Some(mut entry) = self.stats.get_mut(request_id) {
            entry.chunks = entry.chunks.saturating_add(1);
            entry.bytes = entry.bytes.saturating_add(byte_len as u64);
            if entry.ttft_ms.is_none() {
                entry.ttft_ms = Some(elapsed_ms);
            }
        }
    }

    pub fn finish(&self, request_id: &str, error: Option<String>) {
        if let Some(mut entry) = self.stats.get_mut(request_id) {
            entry.finished = true;
            entry.error = error;
        }
    }

    pub fn get(&self, request_id: &str) -> Option<StreamStats> {
        self.stats.get(request_id).map(|e| e.clone())
    }
}

pub struct TierEntry {
    pub model_id: String,
    pub upstream_model: String,
    pub backend: ProviderBackend,
    pub local_canary: bool,
    pub health: RwLock<HealthState>,
    pub breaker: Mutex<CircuitBreaker>,
}

impl TierEntry {
    pub fn new(
        model_id: impl Into<String>,
        upstream_model: impl Into<String>,
        backend: ProviderBackend,
        local_canary: bool,
    ) -> Self {
        Self {
            model_id: model_id.into(),
            upstream_model: upstream_model.into(),
            backend,
            local_canary,
            health: RwLock::new(HealthState::Healthy),
            breaker: Mutex::new(CircuitBreaker::new(3, 30)),
        }
    }
}

pub struct TierRouter {
    tiers: RwLock<BTreeMap<String, Arc<TierEntry>>>,
    pub accumulator: Arc<StreamAccumulator>,
}

impl TierRouter {
    pub fn empty() -> Self {
        Self {
            tiers: RwLock::new(BTreeMap::new()),
            accumulator: Arc::new(StreamAccumulator::new()),
        }
    }

    pub fn from_settings(settings: &Settings, secrets: &SecretBundle) -> Result<Self, AppError> {
        let mut map = BTreeMap::new();
        for (model_id, cfg) in &settings.model_table {
            let caps = ProviderCaps {
                supports_chat: cfg.supports_chat,
                supports_embeddings: cfg.supports_embeddings,
                supports_images: cfg.supports_images,
                supports_tools: cfg.supports_tools,
            };
            let backend = match cfg.provider.as_str() {
                "gemini" => ProviderBackend::Gemini(Arc::new(GeminiProvider::new(
                    &cfg.upstream_model,
                    secrets.gemini_keys.clone(),
                    caps,
                ))),
                "openai_compat" => {
                    let base_url = cfg.base_url.as_deref().ok_or_else(|| {
                        AppError::Config(format!("tier '{model_id}' missing base_url"))
                    })?;
                    ProviderBackend::OpenAiCompat(Arc::new(OpenAiCompatProvider::new(
                        base_url,
                        &cfg.upstream_model,
                        Vec::new(),
                        caps,
                        Duration::from_secs(60),
                    )))
                }
                #[cfg(feature = "vertex")]
                "vertex" => {
                    ProviderBackend::Vertex(Arc::new(crate::providers::vertex::VertexProvider))
                }
                #[cfg(feature = "comfy")]
                "comfy" => ProviderBackend::Comfy(Arc::new(crate::providers::comfy::ComfyProvider)),
                other => {
                    return Err(AppError::Config(format!(
                        "unsupported provider '{other}' for tier '{model_id}'"
                    )));
                }
            };
            map.insert(
                model_id.clone(),
                Arc::new(TierEntry::new(
                    model_id.clone(),
                    cfg.upstream_model.clone(),
                    backend,
                    cfg.local_canary,
                )),
            );
        }
        Ok(Self {
            tiers: RwLock::new(map),
            accumulator: Arc::new(StreamAccumulator::new()),
        })
    }

    pub async fn insert_tier(&self, entry: TierEntry) {
        self.tiers
            .write()
            .await
            .insert(entry.model_id.clone(), Arc::new(entry));
    }

    /// Resolves explicit `model` without any silent `router` fallback.
    pub async fn resolve(&self, model: Option<&str>) -> Result<Arc<TierEntry>, RouterError> {
        let tiers = self.tiers.read().await;
        let available: Vec<String> = tiers.keys().cloned().collect();
        let requested = model.unwrap_or("").trim();
        if requested.is_empty() {
            return Err(RouterError::ModelNotFound {
                requested: String::new(),
                available,
            });
        }
        tiers
            .get(requested)
            .cloned()
            .ok_or_else(|| RouterError::ModelNotFound {
                requested: requested.to_string(),
                available,
            })
    }

    async fn check_tier_ready(tier: &TierEntry) -> Result<(), RouterError> {
        let health = tier.health.read().await.clone();
        if let HealthState::Quarantined { reason, .. } = health {
            return Err(RouterError::UpstreamUnavailable(format!(
                "tier '{}' quarantined: {reason}",
                tier.model_id
            )));
        }
        let now = now_unix_secs();
        let allowed = tier.breaker.lock().await.allow_request(now);
        if !allowed {
            return Err(RouterError::UpstreamUnavailable(format!(
                "circuit open for tier '{}'",
                tier.model_id
            )));
        }
        Ok(())
    }

    fn is_retryable(err: &RouterError) -> bool {
        matches!(
            err,
            RouterError::RateLimited
                | RouterError::UpstreamTimeout
                | RouterError::UpstreamUnavailable(_)
        )
    }

    pub async fn chat(
        &self,
        model: Option<&str>,
        body: Value,
    ) -> Result<RawJsonResponse, RouterError> {
        let tier = self.resolve(model).await?;
        Self::check_tier_ready(&tier).await?;
        let req = ChatRequest {
            model: tier.model_id.clone(),
            stream: false,
            body,
        };
        let key_count = tier.backend.key_count();
        let mut last_err = RouterError::UpstreamUnavailable("no upstream keys".into());

        for key_idx in 0..key_count {
            match tier.backend.chat(&req, key_idx).await {
                Ok(resp) => {
                    tier.breaker.lock().await.record_success();
                    return Ok(resp);
                }
                Err(err) => {
                    let retry = Self::is_retryable(&err);
                    if retry {
                        tier.breaker.lock().await.record_failure(now_unix_secs());
                    }
                    last_err = err;
                    if !retry || key_idx + 1 >= key_count {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10u64 << key_idx.min(4))).await;
                }
            }
        }
        Err(last_err)
    }

    pub async fn chat_stream(
        &self,
        model: Option<&str>,
        body: Value,
        request_id: &str,
    ) -> Result<RawByteStream, RouterError> {
        let tier = self.resolve(model).await?;
        Self::check_tier_ready(&tier).await?;
        let req = ChatRequest {
            model: tier.model_id.clone(),
            stream: true,
            body,
        };
        let key_count = tier.backend.key_count();
        let mut last_err = RouterError::UpstreamUnavailable("no upstream keys".into());

        for key_idx in 0..key_count {
            // Idempotent pre-step reset per attempt (Bifrost fallback lesson)
            self.accumulator.start(
                request_id,
                &tier.model_id,
                tier.backend.provider_name(),
                key_idx,
            );
            match tier.backend.chat_stream(&req, key_idx).await {
                Ok(stream) => {
                    tier.breaker.lock().await.record_success();
                    let acc = self.accumulator.clone();
                    let req_id = request_id.to_string();
                    let start = Instant::now();
                    let wrapped =
                        futures_util::stream::unfold((stream, false), move |(mut s, done)| {
                            let acc = acc.clone();
                            let req_id = req_id.clone();
                            async move {
                                if done {
                                    return None;
                                }
                                match s.next().await {
                                    Some(Ok(bytes)) => {
                                        acc.record_chunk(
                                            &req_id,
                                            bytes.len(),
                                            start.elapsed().as_millis() as u64,
                                        );
                                        Some((Ok(bytes), (s, false)))
                                    }
                                    Some(Err(err)) => {
                                        acc.finish(&req_id, Some(err.to_string()));
                                        Some((Err(err), (s, true)))
                                    }
                                    None => {
                                        acc.finish(&req_id, None);
                                        None
                                    }
                                }
                            }
                        });
                    return Ok(Box::pin(wrapped));
                }
                Err(err) => {
                    let retry = Self::is_retryable(&err);
                    if retry {
                        tier.breaker.lock().await.record_failure(now_unix_secs());
                    }
                    self.accumulator.finish(request_id, Some(err.to_string()));
                    last_err = err;
                    if !retry || key_idx + 1 >= key_count {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10u64 << key_idx.min(4))).await;
                }
            }
        }
        Err(last_err)
    }

    pub async fn embeddings(
        &self,
        model: Option<&str>,
        body: Value,
    ) -> Result<RawJsonResponse, RouterError> {
        let tier = self.resolve(model).await?;
        let key_count = tier.backend.key_count();
        let mut last_err = RouterError::UpstreamUnavailable("no upstream keys".into());
        for key_idx in 0..key_count {
            match tier.backend.embeddings(&body, key_idx).await {
                Ok(resp) => return Ok(resp),
                Err(err) => {
                    let retry = Self::is_retryable(&err);
                    last_err = err;
                    if !retry || key_idx + 1 >= key_count {
                        break;
                    }
                }
            }
        }
        Err(last_err)
    }

    pub async fn images(
        &self,
        model: Option<&str>,
        body: Value,
    ) -> Result<RawJsonResponse, RouterError> {
        let tier = self.resolve(model).await?;
        Self::check_tier_ready(&tier).await?;
        let key_count = tier.backend.key_count();
        let mut last_err = RouterError::UpstreamUnavailable("no upstream keys".into());
        for key_idx in 0..key_count {
            match tier.backend.images(&body, key_idx).await {
                Ok(resp) => {
                    tier.breaker.lock().await.record_success();
                    return Ok(resp);
                }
                Err(err) => {
                    let retry = Self::is_retryable(&err);
                    if retry {
                        tier.breaker.lock().await.record_failure(now_unix_secs());
                    }
                    last_err = err;
                    if !retry || key_idx + 1 >= key_count {
                        break;
                    }
                }
            }
        }
        Err(last_err)
    }

    pub async fn list_models(&self) -> Vec<ModelDescriptor> {
        let tiers: Vec<Arc<TierEntry>> = self.tiers.read().await.values().cloned().collect();
        let mut out = Vec::with_capacity(tiers.len());
        for tier in tiers {
            let health = tier.health.read().await.clone();
            if matches!(health, HealthState::Quarantined { .. }) {
                continue;
            }
            out.push(ModelDescriptor {
                id: tier.model_id.clone(),
                provider: tier.backend.provider_name().to_string(),
                caps: tier.backend.caps(),
                health: health.label(),
            });
        }
        out
    }

    /// Runs the 1-token chat canary ONLY on tiers marked `local_canary = true` (never paid Gemini).
    pub async fn run_local_canaries(&self) {
        let tiers: Vec<Arc<TierEntry>> = self.tiers.read().await.values().cloned().collect();
        for tier in tiers {
            if !tier.local_canary {
                continue;
            }
            match tier.backend.health_probe().await {
                Ok(()) => {
                    *tier.health.write().await = HealthState::Healthy;
                }
                Err(reason) => {
                    tracing::warn!(tier = %tier.model_id, reason = %reason, "quarantining local tier after canary failure");
                    *tier.health.write().await = HealthState::Quarantined {
                        reason,
                        retry_after: now_unix_secs().saturating_add(60),
                    };
                }
            }
        }
    }
}
