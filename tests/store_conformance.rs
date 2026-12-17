use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use uuid::Uuid;

use grandkeep_server::secret::AdcTokenProvider;
use grandkeep_server::store::firestore::FsStore;
use grandkeep_server::store::redb_store::RedbStore;
use grandkeep_server::store::repos::{AcpSessionRecord, SessionRepo, TaskRepo};
use grandkeep_server::store::{
    Expect, MAX_PAGE_LIMIT, MAX_PAYLOAD_BYTES, Namespace, Store, StoreError, StoredRecord, Version,
};
use grandkeep_server::util::now_unix_secs;

struct TempDbGuard(PathBuf);

impl Drop for TempDbGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[derive(Clone)]
struct FakeDoc {
    expires_at: Option<String>,
    payload_json: String,
    update_time: String,
}

#[derive(Default)]
struct FakeFsState {
    seq: u64,
    // collection -> encoded_doc_id -> FakeDoc
    cols: HashMap<String, BTreeMap<String, FakeDoc>>,
}

impl FakeFsState {
    fn next_update_time(&mut self) -> String {
        self.seq += 1;
        format!(
            "2026-12-17T03:00:{:02}.{:06}Z",
            (self.seq / 1000) % 60,
            self.seq % 1_000_000
        )
    }
}

fn doc_to_json(project: &str, db: &str, col: &str, doc_id: &str, doc: &FakeDoc) -> Value {
    let expires_field = match &doc.expires_at {
        Some(ts) => json!({ "integerValue": ts }),
        None => json!({ "nullValue": null }),
    };
    json!({
        "name": format!("projects/{project}/databases/{db}/documents/{col}/{doc_id}"),
        "fields": {
            "expires_at": expires_field,
            "payload_json": { "stringValue": doc.payload_json }
        },
        "updateTime": doc.update_time
    })
}

fn split_doc_name(name: &str) -> Option<(String, String)> {
    let marker = "/documents/";
    let idx = name.find(marker)?;
    let rest = &name[idx + marker.len()..];
    let (col, id) = rest.split_once('/')?;
    Some((col.to_string(), id.to_string()))
}

async fn fake_get(
    State(state): State<Arc<Mutex<FakeFsState>>>,
    Path((project, db, col, doc_id)): Path<(String, String, String, String)>,
) -> (StatusCode, Json<Value>) {
    let guard = state.lock().unwrap();
    if let Some(doc) = guard.cols.get(&col).and_then(|m| m.get(&doc_id)) {
        (
            StatusCode::OK,
            Json(doc_to_json(&project, &db, &col, &doc_id, doc)),
        )
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": { "status": "NOT_FOUND" } })),
        )
    }
}

async fn fake_delete(
    State(state): State<Arc<Mutex<FakeFsState>>>,
    Path((_project, _db, col, doc_id)): Path<(String, String, String, String)>,
) -> StatusCode {
    let mut guard = state.lock().unwrap();
    let existed = guard
        .cols
        .get_mut(&col)
        .and_then(|m| m.remove(&doc_id))
        .is_some();
    if existed {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    }
}

async fn fake_post(
    State(state): State<Arc<Mutex<FakeFsState>>>,
    Path((project, db, tail)): Path<(String, String, String)>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    if tail.ends_with(":commit") {
        let mut guard = state.lock().unwrap();
        let writes = body["writes"].as_array().cloned().unwrap_or_default();
        let mut results = Vec::with_capacity(writes.len());

        for w in writes {
            if let Some(update) = w.get("update") {
                let name = update["name"].as_str().unwrap_or_default();
                let Some((col, doc_id)) = split_doc_name(name) else {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(json!({ "error": { "message": "bad name" } })),
                    );
                };
                if let Some(precond) = w.get("currentDocument") {
                    let existing = guard.cols.get(&col).and_then(|m| m.get(&doc_id));
                    if let Some(exists_flag) = precond.get("exists").and_then(Value::as_bool)
                        && !exists_flag
                        && existing.is_some()
                    {
                        return (
                            StatusCode::CONFLICT,
                            Json(json!({ "error": { "status": "ALREADY_EXISTS" } })),
                        );
                    }
                    if let Some(expected_ut) = precond.get("updateTime").and_then(Value::as_str) {
                        match existing {
                            Some(doc) if doc.update_time == expected_ut => {}
                            _ => {
                                return (
                                    StatusCode::BAD_REQUEST,
                                    Json(json!({ "error": { "status": "FAILED_PRECONDITION" } })),
                                );
                            }
                        }
                    }
                }
                let fields = &update["fields"];
                let expires_at = fields["expires_at"]["integerValue"]
                    .as_str()
                    .map(ToString::to_string);
                let payload_json = fields["payload_json"]["stringValue"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string();
                let ut = guard.next_update_time();
                guard.cols.entry(col).or_default().insert(
                    doc_id,
                    FakeDoc {
                        expires_at,
                        payload_json,
                        update_time: ut.clone(),
                    },
                );
                results.push(json!({ "updateTime": ut }));
            } else if let Some(del_name) = w.get("delete").and_then(Value::as_str) {
                let Some((col, doc_id)) = split_doc_name(del_name) else {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(json!({ "error": { "message": "bad name" } })),
                    );
                };
                if let Some(precond) = w.get("currentDocument")
                    && let Some(expected_ut) = precond.get("updateTime").and_then(Value::as_str)
                {
                    let matches = guard
                        .cols
                        .get(&col)
                        .and_then(|m| m.get(&doc_id))
                        .is_some_and(|d| d.update_time == expected_ut);
                    if !matches {
                        return (
                            StatusCode::BAD_REQUEST,
                            Json(json!({ "error": { "status": "FAILED_PRECONDITION" } })),
                        );
                    }
                }
                if let Some(map) = guard.cols.get_mut(&col) {
                    map.remove(&doc_id);
                }
                results.push(json!({}));
            }
        }
        return (StatusCode::OK, Json(json!({ "writeResults": results })));
    }

    if tail.ends_with(":runQuery") {
        let guard = state.lock().unwrap();
        let sq = &body["structuredQuery"];
        let col = sq["from"][0]["collectionId"].as_str().unwrap_or_default();
        let limit = sq["limit"].as_u64().unwrap_or(1000) as usize;
        let start_after_id = sq
            .get("startAt")
            .and_then(|sa| sa["values"][0]["referenceValue"].as_str())
            .and_then(split_doc_name)
            .map(|(_, id)| id);
        let filter_lte = sq
            .get("where")
            .and_then(|w| w["fieldFilter"]["value"]["integerValue"].as_str())
            .and_then(|s| s.parse::<u64>().ok());

        let mut rows = Vec::new();
        if let Some(map) = guard.cols.get(col) {
            for (doc_id, doc) in map {
                if let Some(ref after_id) = start_after_id
                    && doc_id <= after_id
                {
                    continue;
                }
                if let Some(cutoff) = filter_lte {
                    let Some(ref exp_str) = doc.expires_at else {
                        continue;
                    };
                    let Ok(exp) = exp_str.parse::<u64>() else {
                        continue;
                    };
                    if exp > cutoff {
                        continue;
                    }
                }
                rows.push(json!({
                    "document": doc_to_json(&project, &db, col, doc_id, doc)
                }));
                if rows.len() >= limit {
                    break;
                }
            }
        }
        if rows.is_empty() {
            return (StatusCode::OK, Json(json!([{}])));
        }
        return (StatusCode::OK, Json(Value::Array(rows)));
    }

    (StatusCode::NOT_FOUND, Json(json!({})))
}

async fn spawn_fake_firestore() -> String {
    let state = Arc::new(Mutex::new(FakeFsState::default()));
    let app = Router::new()
        .route(
            "/v1/projects/{project}/databases/{db}/documents/{collection}/{doc_id}",
            get(fake_get).delete(fake_delete),
        )
        .route(
            "/v1/projects/{project}/databases/{db}/{tail}",
            post(fake_post),
        )
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}/v1")
}

fn deep_nested_payload() -> Value {
    let mut val = json!([[[1, 2], [3, 4]], "leaf"]);
    for i in 0..26 {
        val = json!({ format!("level_{i}"): val });
    }
    val
}

async fn run_store_conformance(store: &Store, prefix: &str) {
    let k = |suffix: &str| format!("{prefix}-{suffix}");

    // 1. Put + Get round-trip with nested arrays & depth > 25
    let nested = deep_nested_payload();
    let v1 = store
        .put(
            Namespace::Nodes,
            &k("nested"),
            StoredRecord::new(nested.clone()),
            None,
        )
        .await
        .expect("put nested");
    assert!(!v1.0.is_empty());
    let got = store
        .get(Namespace::Nodes, &k("nested"))
        .await
        .expect("get nested")
        .expect("record exists");
    assert_eq!(got.payload, nested);
    assert_eq!(got.version, v1);

    // 2. Expect::Absent succeeds once, then conflicts
    let v_abs = store
        .put_expecting(
            Namespace::A2aTasks,
            &k("once"),
            Expect::Absent,
            StoredRecord::new(json!({"step": 1})),
            None,
        )
        .await
        .expect("first Expect::Absent succeeds");
    let conflict_abs = store
        .put_expecting(
            Namespace::A2aTasks,
            &k("once"),
            Expect::Absent,
            StoredRecord::new(json!({"step": 2})),
            None,
        )
        .await;
    assert!(matches!(conflict_abs, Err(StoreError::Conflict)));

    // 3. Expect::Version(v) succeeds with fresh version, fails with stale version
    let v2 = store
        .put_expecting(
            Namespace::A2aTasks,
            &k("once"),
            Expect::Version(v_abs.clone()),
            StoredRecord::new(json!({"step": 2})),
            None,
        )
        .await
        .expect("fresh version CAS succeeds");
    assert_ne!(v2, v_abs);
    let stale = store
        .put_expecting(
            Namespace::A2aTasks,
            &k("once"),
            Expect::Version(v_abs),
            StoredRecord::new(json!({"step": 3})),
            None,
        )
        .await;
    assert!(matches!(stale, Err(StoreError::Conflict)));

    let stale_take = store
        .take(
            Namespace::A2aTasks,
            &k("once"),
            Expect::Version(Version("stale-ver".into())),
        )
        .await;
    assert!(matches!(stale_take, Err(StoreError::Conflict)));

    // 4. 10-way concurrent take race yields exactly 1 winner
    let race_key = k("ticket-race");
    store
        .put_expecting(
            Namespace::JtiReplay,
            &race_key,
            Expect::Absent,
            StoredRecord::new(json!({"aud": "worker"})),
            Some(Duration::from_secs(60)),
        )
        .await
        .expect("insert race ticket");

    let mut handles = Vec::new();
    for _ in 0..10 {
        let s = store.clone();
        let rk = race_key.clone();
        handles.push(tokio::spawn(async move {
            s.take(Namespace::JtiReplay, &rk, Expect::Any).await
        }));
    }
    let mut winners = 0usize;
    let mut none_count = 0usize;
    for h in handles {
        match h.await.unwrap().unwrap() {
            Some(_) => winners += 1,
            None => none_count += 1,
        }
    }
    assert_eq!(winners, 1, "exactly one racer must win atomic take");
    assert_eq!(none_count, 9);

    // 5. Lexicographic list + cursor pagination across 25 items (limit = 7)
    for i in 0..25 {
        let key = format!("{prefix}-list-{i:02}");
        store
            .put(
                Namespace::ReviewInbox,
                &key,
                StoredRecord::new(json!({ "idx": i })),
                None,
            )
            .await
            .unwrap();
    }
    let mut all_keys = Vec::new();
    let mut cursor: Option<String> = None;
    let mut pages = 0usize;
    loop {
        let page = store
            .list(Namespace::ReviewInbox, cursor.clone(), 7)
            .await
            .unwrap();
        pages += 1;
        for (key, _) in &page.records {
            if key.starts_with(&format!("{prefix}-list-")) {
                all_keys.push(key.clone());
            }
        }
        cursor = page.cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert!(pages >= 4);
    let expected_keys: Vec<String> = (0..25).map(|i| format!("{prefix}-list-{i:02}")).collect();
    assert_eq!(all_keys, expected_keys);

    assert!(matches!(
        store.list(Namespace::ReviewInbox, None, 0).await,
        Err(StoreError::InvalidLimit(0))
    ));
    assert!(matches!(
        store
            .list(Namespace::ReviewInbox, None, MAX_PAGE_LIMIT + 1)
            .await,
        Err(StoreError::InvalidLimit(_))
    ));

    // 6. Expiry filtering + sweep_expired
    let now = now_unix_secs();
    let expired_key = k("expired-item");
    store
        .put(
            Namespace::Sessions,
            &expired_key,
            StoredRecord::with_expires_at(json!({"stale": true}), Some(now.saturating_sub(10))),
            None,
        )
        .await
        .unwrap();
    assert!(
        store
            .get(Namespace::Sessions, &expired_key)
            .await
            .unwrap()
            .is_none()
    );
    let listed = store.list(Namespace::Sessions, None, 50).await.unwrap();
    assert!(!listed.records.iter().any(|(rk, _)| rk == &expired_key));
    let swept = store.sweep_expired(Namespace::Sessions, now).await.unwrap();
    assert!(swept >= 1);

    // 7. Key validation & 900 KiB payload bounds
    for bad_key in [
        "".to_string(),
        "x".repeat(1501),
        "bad/slash".to_string(),
        ".".to_string(),
        "..".to_string(),
        "__reserved__".to_string(),
    ] {
        let res = store
            .put(
                Namespace::Nodes,
                &bad_key,
                StoredRecord::new(json!({})),
                None,
            )
            .await;
        assert!(
            matches!(res, Err(StoreError::InvalidKey(_))),
            "expected InvalidKey for '{bad_key}'"
        );
    }

    let oversized = Value::String("a".repeat(MAX_PAYLOAD_BYTES + 1));
    let res = store
        .put(
            Namespace::Nodes,
            &k("too-big"),
            StoredRecord::new(oversized),
            None,
        )
        .await;
    assert!(matches!(res, Err(StoreError::PayloadTooLarge(_))));

    // 8. Repo checks: TaskRepo idempotency + SessionRepo 12-turn cap
    let store_arc = Arc::new(store.clone());
    let task_repo = TaskRepo::new(store_arc.clone());
    let task_id = format!("{prefix}-{}", TaskRepo::new_task_id());
    let (_, created) = task_repo
        .create_idempotent(&task_id, json!({"status": "submitted"}), None)
        .await
        .unwrap();
    assert!(created);
    let (existing, created_again) = task_repo
        .create_idempotent(&task_id, json!({"status": "duplicate"}), None)
        .await
        .unwrap();
    assert!(!created_again);
    assert_eq!(existing.payload["status"], "submitted");

    let session_repo = SessionRepo::new(store_arc);
    let mut sess = AcpSessionRecord {
        session_id: k("acp-1"),
        turns: Vec::new(),
        updated_at: now,
    };
    for idx in 0..15 {
        sess.push_turn(json!({ "turn": idx }), now + idx as u64);
    }
    session_repo.put_acp(&sess, None).await.unwrap();
    let loaded = session_repo.get_acp(&k("acp-1")).await.unwrap().unwrap();
    assert_eq!(loaded.turns.len(), 12);
    assert_eq!(loaded.turns[0]["turn"], 3);
    assert_eq!(loaded.turns[11]["turn"], 14);

    // Cleanup test keys
    let _ = store.delete(Namespace::Nodes, &k("nested")).await;
    let _ = store.delete(Namespace::A2aTasks, &k("once")).await;
    let _ = store.delete(Namespace::A2aTasks, &task_id).await;
    let _ = store
        .delete(Namespace::Sessions, &SessionRepo::acp_key(&k("acp-1")))
        .await;
    for key in expected_keys {
        let _ = store.delete(Namespace::ReviewInbox, &key).await;
    }
}

#[tokio::test]
async fn redb_store_conformance() {
    let path = std::env::temp_dir().join(format!("grandkeep-test-{}.redb", Uuid::new_v4()));
    let _guard = TempDbGuard(path.clone());
    let store = Store::Redb(RedbStore::open(&path).expect("open redb"));
    run_store_conformance(&store, "redb").await;
}

#[tokio::test]
async fn firestore_store_conformance_via_rest_mock() {
    let base_url = spawn_fake_firestore().await;
    let fs = FsStore::new(
        "grandkeep-hosted",
        "(default)",
        base_url,
        AdcTokenProvider::static_for_test("test-adc-token"),
        reqwest::Client::new(),
    );
    let store = Store::Firestore(fs);
    run_store_conformance(&store, "fs").await;
}

#[tokio::test]
async fn firestore_live_conformance_when_enabled() {
    if std::env::var("GRAND_TEST_FIRESTORE").as_deref() != Ok("1") {
        return;
    }
    let project = std::env::var("GRAND_GCP_PROJECT").unwrap_or_else(|_| "grandkeep-hosted".into());
    let fs = FsStore::for_grandkeep(project, AdcTokenProvider::gcloud_cli());
    let store = Store::Firestore(fs);
    let prefix = format!("ci-{}", Uuid::new_v4());
    run_store_conformance(&store, &prefix).await;
}
