use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::error::RouterError;
use crate::protocols::WakePublisher;
use crate::secret::AdcTokenProvider;

pub const DEFAULT_PUBSUB_BASE_URL: &str = "https://pubsub.googleapis.com";
const DEFAULT_DEDUPE_CAPACITY: usize = 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WakeMessage {
    pub ack_id: String,
    pub message_id: String,
    pub from: String,
    pub kind: String,
    pub target_node: Option<String>,
    pub payload: Value,
    pub attributes: HashMap<String, String>,
}

struct DedupeRing {
    capacity: usize,
    order: VecDeque<String>,
    set: HashSet<String>,
}

impl DedupeRing {
    fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(16),
            order: VecDeque::new(),
            set: HashSet::new(),
        }
    }

    /// Returns `true` if `id` is newly seen, `false` if duplicate.
    fn insert(&mut self, id: String) -> bool {
        if !self.set.insert(id.clone()) {
            return false;
        }
        self.order.push_back(id);
        while self.order.len() > self.capacity {
            if let Some(evicted) = self.order.pop_front() {
                self.set.remove(&evicted);
            }
        }
        true
    }
}

enum AuthSource {
    Adc(AdcTokenProvider),
    StaticBearer(String),
}

pub struct PubSubWakeBus {
    base_url: String,
    project: String,
    topic: String,
    from_role: String,
    client: reqwest::Client,
    auth: AuthSource,
    dedupe: Mutex<DedupeRing>,
}

impl PubSubWakeBus {
    pub fn new(
        project: impl Into<String>,
        topic: impl Into<String>,
        from_role: impl Into<String>,
        adc: AdcTokenProvider,
    ) -> Self {
        Self {
            base_url: DEFAULT_PUBSUB_BASE_URL.to_string(),
            project: project.into(),
            topic: topic.into(),
            from_role: from_role.into(),
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(35))
                .build()
                .unwrap_or_else(|_| reqwest::Client::new()),
            auth: AuthSource::Adc(adc),
            dedupe: Mutex::new(DedupeRing::new(DEFAULT_DEDUPE_CAPACITY)),
        }
    }

    pub fn with_mock_endpoint(
        base_url: impl Into<String>,
        project: impl Into<String>,
        topic: impl Into<String>,
        from_role: impl Into<String>,
        bearer: impl Into<String>,
    ) -> Self {
        Self {
            base_url: base_url.into().trim_end_matches('/').to_string(),
            project: project.into(),
            topic: topic.into(),
            from_role: from_role.into(),
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(15))
                .build()
                .unwrap_or_else(|_| reqwest::Client::new()),
            auth: AuthSource::StaticBearer(bearer.into()),
            dedupe: Mutex::new(DedupeRing::new(DEFAULT_DEDUPE_CAPACITY)),
        }
    }

    async fn bearer_token(&self) -> Result<String, RouterError> {
        match &self.auth {
            AuthSource::Adc(adc) => adc
                .bearer_token()
                .await
                .map(|s| s.expose().to_string())
                .map_err(|e| RouterError::UpstreamUnavailable(format!("Pub/Sub ADC token: {e}"))),
            AuthSource::StaticBearer(tok) => Ok(tok.clone()),
        }
    }

    /// Publishes a wake/control event to `projects/{project}/topics/{topic}:publish`.
    pub async fn publish_wake(
        &self,
        from: &str,
        kind: &str,
        target_node: Option<&str>,
        payload: Value,
    ) -> Result<String, RouterError> {
        let token = self.bearer_token().await?;
        let url = format!(
            "{}/v1/projects/{}/topics/{}:publish",
            self.base_url, self.project, self.topic
        );

        let mut attributes = HashMap::new();
        attributes.insert("from".to_string(), from.to_string());
        attributes.insert("kind".to_string(), kind.to_string());
        if let Some(node) = target_node {
            attributes.insert("target_node".to_string(), node.to_string());
        }

        let raw_json = serde_json::to_vec(&payload)
            .map_err(|e| RouterError::Internal(format!("serialize wake payload: {e}")))?;
        let data_b64 = STANDARD.encode(raw_json);

        let body = json!({
            "messages": [{
                "data": data_b64,
                "attributes": attributes,
            }]
        });

        let resp = self
            .client
            .post(url)
            .bearer_auth(token)
            .json(&body)
            .send()
            .await
            .map_err(|e| {
                RouterError::UpstreamUnavailable(format!("Pub/Sub publish failed: {e}"))
            })?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(RouterError::UpstreamUnavailable(format!(
                "Pub/Sub publish HTTP {status}: {text}"
            )));
        }

        let parsed: Value = resp
            .json()
            .await
            .map_err(|e| RouterError::UpstreamUnavailable(format!("Pub/Sub publish JSON: {e}")))?;
        let msg_id = parsed["messageIds"][0]
            .as_str()
            .unwrap_or("unknown")
            .to_string();
        Ok(msg_id)
    }

    /// Pulls messages from `subscriptions/{sub}:pull`, filters out self-originated (`from == my_role`)
    /// and mismatched `target_node` messages, and dedupes `messageId` in a bounded ring cache.
    ///
    /// Self-echoed and duplicate messages are returned in `auto_ack_ids` so callers can ack them
    /// immediately while actionable `WakeMessage`s are acked ONLY after handling completes.
    pub async fn pull_and_filter(
        &self,
        subscription: &str,
        my_role: &str,
        my_node_id: Option<&str>,
        max_messages: u32,
    ) -> Result<(Vec<WakeMessage>, Vec<String>), RouterError> {
        let token = self.bearer_token().await?;
        let url = format!(
            "{}/v1/projects/{}/subscriptions/{}:pull",
            self.base_url, self.project, subscription
        );

        let resp = self
            .client
            .post(url)
            .bearer_auth(token)
            .json(&json!({ "maxMessages": max_messages.clamp(1, 50) }))
            .send()
            .await
            .map_err(|e| RouterError::UpstreamUnavailable(format!("Pub/Sub pull failed: {e}")))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(RouterError::UpstreamUnavailable(format!(
                "Pub/Sub pull HTTP {status}: {text}"
            )));
        }

        let parsed: Value = resp
            .json()
            .await
            .map_err(|e| RouterError::UpstreamUnavailable(format!("Pub/Sub pull JSON: {e}")))?;

        let mut actionable = Vec::new();
        let mut auto_ack = Vec::new();

        let Some(received) = parsed.get("receivedMessages").and_then(Value::as_array) else {
            return Ok((actionable, auto_ack));
        };

        for item in received {
            let Some(ack_id) = item.get("ackId").and_then(Value::as_str) else {
                continue;
            };
            let msg = &item["message"];
            let msg_id = msg
                .get("messageId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();

            let mut attrs = HashMap::new();
            if let Some(obj) = msg.get("attributes").and_then(Value::as_object) {
                for (k, v) in obj {
                    if let Some(s) = v.as_str() {
                        attrs.insert(k.clone(), s.to_string());
                    }
                }
            }

            let from = attrs.get("from").cloned().unwrap_or_default();
            let kind = attrs
                .get("kind")
                .cloned()
                .unwrap_or_else(|| "wake".to_string());
            let target_node = attrs.get("target_node").cloned();

            // Filter fan-out self-echoes and messages targeted at other nodes
            if from.eq_ignore_ascii_case(my_role) {
                auto_ack.push(ack_id.to_string());
                continue;
            }
            if let (Some(target), Some(mine)) = (target_node.as_deref(), my_node_id)
                && !target.is_empty()
                && target != "*"
                && target != mine
            {
                auto_ack.push(ack_id.to_string());
                continue;
            }

            // Bounded LRU dedupe on messageId (Pub/Sub at-least-once delivery)
            if !msg_id.is_empty() {
                let is_new = self.dedupe.lock().unwrap().insert(msg_id.clone());
                if !is_new {
                    auto_ack.push(ack_id.to_string());
                    continue;
                }
            }

            let payload = msg
                .get("data")
                .and_then(Value::as_str)
                .and_then(|b64| STANDARD.decode(b64).ok())
                .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                .unwrap_or_else(|| json!({}));

            actionable.push(WakeMessage {
                ack_id: ack_id.to_string(),
                message_id: msg_id,
                from,
                kind,
                target_node,
                payload,
                attributes: attrs,
            });
        }

        Ok((actionable, auto_ack))
    }

    /// Extends the ack deadline while a long handler is still running.
    pub async fn modify_ack_deadline(
        &self,
        subscription: &str,
        ack_ids: &[String],
        ack_deadline_seconds: u32,
    ) -> Result<(), RouterError> {
        if ack_ids.is_empty() {
            return Ok(());
        }
        let token = self.bearer_token().await?;
        let url = format!(
            "{}/v1/projects/{}/subscriptions/{}:modifyAckDeadline",
            self.base_url, self.project, subscription
        );
        let resp = self
            .client
            .post(url)
            .bearer_auth(token)
            .json(&json!({
                "ackIds": ack_ids,
                "ackDeadlineSeconds": ack_deadline_seconds.min(600),
            }))
            .send()
            .await
            .map_err(|e| {
                RouterError::UpstreamUnavailable(format!("Pub/Sub modifyAckDeadline failed: {e}"))
            })?;
        if !resp.status().is_success() {
            return Err(RouterError::UpstreamUnavailable(format!(
                "Pub/Sub modifyAckDeadline HTTP {}",
                resp.status()
            )));
        }
        Ok(())
    }

    /// Acknowledges handled messages (must be called only AFTER handling succeeds).
    pub async fn acknowledge(
        &self,
        subscription: &str,
        ack_ids: &[String],
    ) -> Result<(), RouterError> {
        if ack_ids.is_empty() {
            return Ok(());
        }
        let token = self.bearer_token().await?;
        let url = format!(
            "{}/v1/projects/{}/subscriptions/{}:acknowledge",
            self.base_url, self.project, subscription
        );
        let resp = self
            .client
            .post(url)
            .bearer_auth(token)
            .json(&json!({ "ackIds": ack_ids }))
            .send()
            .await
            .map_err(|e| {
                RouterError::UpstreamUnavailable(format!("Pub/Sub acknowledge failed: {e}"))
            })?;
        if !resp.status().is_success() {
            return Err(RouterError::UpstreamUnavailable(format!(
                "Pub/Sub acknowledge HTTP {}",
                resp.status()
            )));
        }
        Ok(())
    }
}

impl WakePublisher for PubSubWakeBus {
    fn publish_wake<'a>(
        &'a self,
        reason: &'a str,
        target_node: Option<&'a str>,
        payload: Value,
    ) -> Pin<Box<dyn Future<Output = Result<(), RouterError>> + Send + 'a>> {
        Box::pin(async move {
            let _ =
                PubSubWakeBus::publish_wake(self, &self.from_role, reason, target_node, payload)
                    .await?;
            Ok(())
        })
    }
}
