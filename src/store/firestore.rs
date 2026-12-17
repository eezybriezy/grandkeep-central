use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::StatusCode;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::secret::AdcTokenProvider;
use crate::store::{Expect, Namespace, Page, StoreError, StoredRecord, Version, is_expired};

pub const DEFAULT_FIRESTORE_BASE_URL: &str = "https://firestore.googleapis.com/v1";

#[derive(Clone)]
pub struct FsStore {
    project_id: String,
    database_id: String,
    base_url: String,
    adc: AdcTokenProvider,
    client: reqwest::Client,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FsDocument {
    #[serde(default)]
    name: String,
    #[serde(default)]
    fields: Option<FsFields>,
    #[serde(default)]
    update_time: Option<String>,
}

#[derive(Debug, Deserialize)]
struct FsFields {
    #[serde(default)]
    expires_at: Option<FsValue>,
    #[serde(default)]
    payload_json: Option<FsValue>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FsValue {
    #[serde(default)]
    integer_value: Option<String>,
    #[serde(default)]
    string_value: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CommitResponse {
    #[serde(default)]
    write_results: Vec<WriteResult>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WriteResult {
    #[serde(default)]
    update_time: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RunQueryRow {
    #[serde(default)]
    document: Option<FsDocument>,
}

impl FsStore {
    pub fn new(
        project_id: impl Into<String>,
        database_id: impl Into<String>,
        base_url: impl Into<String>,
        adc: AdcTokenProvider,
        client: reqwest::Client,
    ) -> Self {
        Self {
            project_id: project_id.into(),
            database_id: database_id.into(),
            base_url: base_url.into().trim_end_matches('/').to_string(),
            adc,
            client,
        }
    }

    pub fn for_grandkeep(project_id: impl Into<String>, adc: AdcTokenProvider) -> Self {
        Self::new(
            project_id,
            "(default)",
            DEFAULT_FIRESTORE_BASE_URL,
            adc,
            reqwest::Client::new(),
        )
    }

    fn docs_root_path(&self) -> String {
        format!(
            "projects/{}/databases/{}/documents",
            self.project_id, self.database_id
        )
    }

    fn encode_doc_id_for_url(key: &str) -> String {
        utf8_percent_encode(key, NON_ALPHANUMERIC).to_string()
    }

    fn decode_doc_id(doc_name: &str) -> Result<String, StoreError> {
        doc_name
            .rsplit('/')
            .next()
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .ok_or_else(|| StoreError::Backend(format!("malformed document name '{doc_name}'")))
    }

    fn doc_path(&self, ns: Namespace, key: &str) -> String {
        format!("{}/{}/{}", self.docs_root_path(), ns.collection_name(), key)
    }

    fn doc_url(&self, ns: Namespace, key: &str) -> String {
        format!(
            "{}/{}/{}/{}",
            self.base_url,
            self.docs_root_path(),
            ns.collection_name(),
            Self::encode_doc_id_for_url(key)
        )
    }

    fn parse_record(doc: FsDocument) -> Result<StoredRecord, StoreError> {
        let version = Version(doc.update_time.unwrap_or_default());
        let fields = doc
            .fields
            .ok_or_else(|| StoreError::Backend("missing Firestore document fields".into()))?;
        let expires_at = match fields.expires_at.and_then(|v| v.integer_value) {
            Some(raw) => Some(
                raw.parse::<u64>()
                    .map_err(|e| StoreError::Backend(format!("invalid expires_at '{raw}': {e}")))?,
            ),
            None => None,
        };
        let payload_str = fields
            .payload_json
            .and_then(|v| v.string_value)
            .ok_or_else(|| StoreError::Backend("missing payload_json stringValue".into()))?;
        let payload: Value = serde_json::from_str(&payload_str)
            .map_err(|e| StoreError::Backend(format!("invalid payload_json: {e}")))?;
        Ok(StoredRecord {
            version,
            expires_at,
            payload,
        })
    }

    fn map_commit_conflict(status: StatusCode, body: &str) -> StoreError {
        if status == StatusCode::CONFLICT
            || status == StatusCode::PRECONDITION_FAILED
            || status == StatusCode::NOT_FOUND
            || (status == StatusCode::BAD_REQUEST
                && (body.contains("FAILED_PRECONDITION") || body.contains("ALREADY_EXISTS")))
            || body.contains("ALREADY_EXISTS")
            || body.contains("FAILED_PRECONDITION")
        {
            StoreError::Conflict
        } else {
            StoreError::Backend(format!("Firestore commit HTTP {status}: {body}"))
        }
    }

    pub async fn get(
        &self,
        ns: Namespace,
        key: &str,
        now: u64,
    ) -> Result<Option<StoredRecord>, StoreError> {
        let token = self
            .adc
            .bearer_token()
            .await
            .map_err(|e| StoreError::Backend(e.to_string()))?;
        let resp = self
            .client
            .get(self.doc_url(ns, key))
            .bearer_auth(token.expose())
            .send()
            .await
            .map_err(|e| StoreError::Backend(format!("Firestore GET failed: {e}")))?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(StoreError::Backend(format!(
                "Firestore GET HTTP {status}: {text}"
            )));
        }
        let doc: FsDocument = resp
            .json()
            .await
            .map_err(|e| StoreError::Backend(format!("Firestore GET parse failed: {e}")))?;
        let rec = Self::parse_record(doc)?;
        if is_expired(rec.expires_at, now) {
            return Ok(None);
        }
        Ok(Some(rec))
    }

    pub async fn put_expecting(
        &self,
        ns: Namespace,
        key: &str,
        expect: Expect,
        expires_at: Option<u64>,
        payload_json: String,
    ) -> Result<Version, StoreError> {
        let token = self
            .adc
            .bearer_token()
            .await
            .map_err(|e| StoreError::Backend(e.to_string()))?;
        let expires_field = match expires_at {
            Some(ts) => json!({ "integerValue": ts.to_string() }),
            None => json!({ "nullValue": null }),
        };
        let mut write = json!({
            "update": {
                "name": self.doc_path(ns, key),
                "fields": {
                    "expires_at": expires_field,
                    "payload_json": { "stringValue": payload_json }
                }
            }
        });
        match expect {
            Expect::Absent => {
                write["currentDocument"] = json!({ "exists": false });
            }
            Expect::Version(v) => {
                write["currentDocument"] = json!({ "updateTime": v.0 });
            }
            Expect::Any => {}
        }

        let url = format!("{}/{}:commit", self.base_url, self.docs_root_path());
        let resp = self
            .client
            .post(url)
            .bearer_auth(token.expose())
            .json(&json!({ "writes": [write] }))
            .send()
            .await
            .map_err(|e| StoreError::Backend(format!("Firestore commit failed: {e}")))?;

        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(Self::map_commit_conflict(status, &text));
        }

        let commit_resp: CommitResponse = resp
            .json()
            .await
            .map_err(|e| StoreError::Backend(format!("Firestore commit parse failed: {e}")))?;
        let update_time = commit_resp
            .write_results
            .into_iter()
            .next()
            .and_then(|w| w.update_time)
            .unwrap_or_default();
        Ok(Version(update_time))
    }

    pub async fn delete(&self, ns: Namespace, key: &str) -> Result<bool, StoreError> {
        let token = self
            .adc
            .bearer_token()
            .await
            .map_err(|e| StoreError::Backend(e.to_string()))?;
        let resp = self
            .client
            .delete(self.doc_url(ns, key))
            .bearer_auth(token.expose())
            .send()
            .await
            .map_err(|e| StoreError::Backend(format!("Firestore DELETE failed: {e}")))?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(false);
        }
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(StoreError::Backend(format!(
                "Firestore DELETE HTTP {status}: {text}"
            )));
        }
        Ok(true)
    }

    pub async fn take(
        &self,
        ns: Namespace,
        key: &str,
        expect: Expect,
        now: u64,
    ) -> Result<Option<StoredRecord>, StoreError> {
        let token = self
            .adc
            .bearer_token()
            .await
            .map_err(|e| StoreError::Backend(e.to_string()))?;
        let get_resp = self
            .client
            .get(self.doc_url(ns, key))
            .bearer_auth(token.expose())
            .send()
            .await
            .map_err(|e| StoreError::Backend(format!("Firestore take GET failed: {e}")))?;
        if get_resp.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !get_resp.status().is_success() {
            let status = get_resp.status();
            let text = get_resp.text().await.unwrap_or_default();
            return Err(StoreError::Backend(format!(
                "Firestore take GET HTTP {status}: {text}"
            )));
        }

        let doc: FsDocument = get_resp
            .json()
            .await
            .map_err(|e| StoreError::Backend(format!("Firestore take GET parse failed: {e}")))?;
        let rec = Self::parse_record(doc)?;
        let expired = is_expired(rec.expires_at, now);

        if expired {
            let commit_url = format!("{}/{}:commit", self.base_url, self.docs_root_path());
            let _ = self
                .client
                .post(commit_url)
                .bearer_auth(token.expose())
                .json(&json!({
                    "writes": [{
                        "delete": self.doc_path(ns, key),
                        "currentDocument": { "updateTime": rec.version.0 }
                    }]
                }))
                .send()
                .await;
            return if matches!(expect, Expect::Version(_)) {
                Err(StoreError::Conflict)
            } else {
                Ok(None)
            };
        }

        if let Expect::Version(ref expected) = expect
            && rec.version.0 != expected.0
        {
            return Err(StoreError::Conflict);
        }

        let commit_url = format!("{}/{}:commit", self.base_url, self.docs_root_path());
        let del_resp = self
            .client
            .post(commit_url)
            .bearer_auth(token.expose())
            .json(&json!({
                "writes": [{
                    "delete": self.doc_path(ns, key),
                    "currentDocument": { "updateTime": rec.version.0 }
                }]
            }))
            .send()
            .await
            .map_err(|e| StoreError::Backend(format!("Firestore take commit failed: {e}")))?;

        let status = del_resp.status();
        if status.is_success() {
            return Ok(Some(rec));
        }

        let body = del_resp.text().await.unwrap_or_default();
        let err = Self::map_commit_conflict(status, &body);
        if matches!(err, StoreError::Conflict) {
            if matches!(expect, Expect::Version(_)) {
                Err(StoreError::Conflict)
            } else {
                // Another concurrent instance redeemed the record first.
                Ok(None)
            }
        } else {
            Err(err)
        }
    }

    pub async fn list(
        &self,
        ns: Namespace,
        after: Option<String>,
        limit: usize,
        now: u64,
    ) -> Result<Page, StoreError> {
        let token = self
            .adc
            .bearer_token()
            .await
            .map_err(|e| StoreError::Backend(e.to_string()))?;
        let url = format!("{}/{}:runQuery", self.base_url, self.docs_root_path());
        let mut collected = Vec::with_capacity(limit);
        let mut next_after = after;

        loop {
            let remaining = limit - collected.len();
            let batch_limit = remaining.saturating_add(1).min(1000);
            let mut query = json!({
                "from": [{ "collectionId": ns.collection_name() }],
                "orderBy": [{ "field": { "fieldPath": "__name__" }, "direction": "ASCENDING" }],
                "limit": batch_limit,
            });
            if let Some(ref cursor_key) = next_after {
                query["startAt"] = json!({
                    "values": [{ "referenceValue": self.doc_path(ns, cursor_key) }],
                    "before": false
                });
            }

            let resp = self
                .client
                .post(&url)
                .bearer_auth(token.expose())
                .json(&json!({ "structuredQuery": query }))
                .send()
                .await
                .map_err(|e| StoreError::Backend(format!("Firestore runQuery failed: {e}")))?;

            if !resp.status().is_success() {
                let status = resp.status();
                let text = resp.text().await.unwrap_or_default();
                return Err(StoreError::Backend(format!(
                    "Firestore runQuery HTTP {status}: {text}"
                )));
            }

            let rows: Vec<RunQueryRow> = resp.json().await.map_err(|e| {
                StoreError::Backend(format!("Firestore runQuery parse failed: {e}"))
            })?;
            let docs: Vec<FsDocument> = rows.into_iter().filter_map(|r| r.document).collect();
            let fetched_count = docs.len();
            let mut last_fetched_key = None;
            let mut saw_extra = false;

            for doc in docs {
                let key = Self::decode_doc_id(&doc.name)?;
                last_fetched_key = Some(key.clone());
                let rec = Self::parse_record(doc)?;
                if is_expired(rec.expires_at, now) {
                    continue;
                }
                if collected.len() == limit {
                    saw_extra = true;
                    break;
                }
                collected.push((key, rec));
            }

            if saw_extra {
                let cursor = collected.last().map(|(k, _)| k.clone());
                return Ok(Page {
                    records: collected,
                    cursor,
                });
            }
            if fetched_count < batch_limit || collected.len() == limit {
                // If we hit limit exactly on batch_limit? No, batch_limit = remaining + 1 (except when remaining == 1000, where batch_limit == 1000).
                let cursor = if fetched_count == batch_limit && collected.len() == limit {
                    collected.last().map(|(k, _)| k.clone())
                } else {
                    None
                };
                return Ok(Page {
                    records: collected,
                    cursor,
                });
            }
            next_after = last_fetched_key;
            if next_after.is_none() {
                return Ok(Page {
                    records: collected,
                    cursor: None,
                });
            }
        }
    }

    pub async fn sweep_expired(&self, ns: Namespace, now: u64) -> Result<usize, StoreError> {
        let token = self
            .adc
            .bearer_token()
            .await
            .map_err(|e| StoreError::Backend(e.to_string()))?;
        let query_url = format!("{}/{}:runQuery", self.base_url, self.docs_root_path());
        let query = json!({
            "structuredQuery": {
                "from": [{ "collectionId": ns.collection_name() }],
                "where": {
                    "fieldFilter": {
                        "field": { "fieldPath": "expires_at" },
                        "op": "LESS_THAN_OR_EQUAL",
                        "value": { "integerValue": now.to_string() }
                    }
                },
                "limit": 500
            }
        });
        let resp = self
            .client
            .post(query_url)
            .bearer_auth(token.expose())
            .json(&query)
            .send()
            .await
            .map_err(|e| StoreError::Backend(format!("Firestore sweep query failed: {e}")))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(StoreError::Backend(format!(
                "Firestore sweep HTTP {status}: {text}"
            )));
        }

        let rows: Vec<RunQueryRow> = resp
            .json()
            .await
            .map_err(|e| StoreError::Backend(format!("Firestore sweep parse failed: {e}")))?;
        let writes: Vec<Value> = rows
            .into_iter()
            .filter_map(|r| r.document)
            .filter(|d| !d.name.is_empty())
            .map(|d| json!({ "delete": d.name }))
            .collect();
        let count = writes.len();
        if count == 0 {
            return Ok(0);
        }

        let commit_url = format!("{}/{}:commit", self.base_url, self.docs_root_path());
        let del_resp = self
            .client
            .post(commit_url)
            .bearer_auth(token.expose())
            .json(&json!({ "writes": writes }))
            .send()
            .await
            .map_err(|e| StoreError::Backend(format!("Firestore sweep commit failed: {e}")))?;

        if !del_resp.status().is_success() {
            let status = del_resp.status();
            let text = del_resp.text().await.unwrap_or_default();
            return Err(StoreError::Backend(format!(
                "Firestore sweep commit HTTP {status}: {text}"
            )));
        }
        Ok(count)
    }
}
