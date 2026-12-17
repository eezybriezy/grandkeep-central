# Messaging, Scheduling & Storage

**Status on `grandkeep-hosted`:** `firestore.googleapis.com`, `storage.googleapis.com`, `pubsub.googleapis.com`, `cloudscheduler.googleapis.com`, `cloudtasks.googleapis.com`, `sqladmin.googleapis.com` enabled.

## 1. Live Firestore Database (`FREE_TIER: True`)
- **Database:** `projects/grandkeep-hosted/databases/(default)`
- **Location:** `us-central1` | **Type:** `FIRESTORE_NATIVE` | **Free Tier:** `True` (1 GiB storage, 50k reads, 20k writes, 20k deletes/day Always Free).
- **Agreed Unified `Store` Trait Contract (Cross-Reviewed w/ SubQ `08-store-trait.md`):**
  - **Shape:** `enum Store { Firestore(FsStore), Redb(RedbStore) }` wrapped by typed repos (`NodeRepo`, `TaskRepo`, `SessionRepo`, `InboxRepo`, `ReplayRepo`).
  - **Namespaces:** `Nodes`, `A2aTasks`, `AcpSessions`, `ReviewInbox`, `JtiReplay` (`grandlink` stays separate in v1).
  - **Envelope (100% Parity):** Store `{ version, expires_at (int64/Timestamp top-level), payload_json (string/bytes) }` in both `redb` and Firestore—avoids Firestore's nested-array/depth limits while keeping `expires_at` indexed for `sweep_expired`.
  - **CAS & `Version`:** Use opaque `Version(String)` (Firestore maps native `currentDocument.updateTime` for 1-RPC CAS without read-modify-write transactions; `redb` uses monotonic `u64.to_string()`). `get()` must return `Option<StoredRecord { version, expires_at, payload }>` so callers can pass `version` to `put_expecting(Expect::Version(v))`. `Expect::Absent` maps to Firestore `currentDocument.exists = false`. Add **`Store::take(ns, key, expect) -> Option<StoredRecord>`** (atomic get+delete) for single-use WS tickets, with typed prefixes inside `JtiReplay` (`ticket:<sha256>`, `jti:<id>`, `gh:<delivery>`).
  - **Bounds & Key Rules:** Cap payload at **900 KiB** (leaves metadata headroom under Firestore's 1 MiB doc limit); enforce `validate_key()` (no `/`, `.`, `..`, `__.*__`, max 1500B UTF-8); `A2aTasks` keeps `<task_id>` (or ULID) as primary key rather than mutable `task:<status>:<id>`.
  - **Firestore Free Tier / Binary Size Notes:**
    - Use Firestore **REST v1** over existing `reqwest` + Cloud Run Metadata Server ADC token (avoids heavy gRPC/prost bloat).
    - Scope `JtiReplay` writes to mutating/sensitive endpoints (or one-time tickets/dispatches) so high-QPS reads don't burn the 20k/day free write/delete quota.
- **Why Firestore over Cloud SQL:** Zero idle cost (Cloud SQL Postgres starts at ~\$10+/mo minimum), native REST access via ADC, and fits well inside the Always Free daily quotas.

## 2. Live Cloud Storage Staging Bucket (`grandkeep-hosted-temp-junk`)
- **Bucket:** `gs://grandkeep-hosted-temp-junk`
- **Location:** `US-CENTRAL1` (Standard class; co-located with Firestore & Cloud Run)
- **Intended Workflow (Load → Pick Good Bits → Move to Drive → Wipe):**
  - **Ingress is \$0** (uploading from local disks to GCS is free).
  - **Always Free:** 5 GB regional storage in `us-central1` + 100 GB/mo North America egress (check if downloading huge archives exceeds 100 GB; server-side triage/filtering in `us-central1` Cloud Run or Gemini Batch API avoids downloading junk back out).
  - **Safety Net:** Set a lifecycle auto-delete rule (e.g., delete objects older than 14 or 30 days) or wipe cleanly with `gcloud storage rm -r gs://grandkeep-hosted-temp-junk/**` once keepers are in Google Drive.
- **Other Buckets Present:** `grandkeep-hosted_cloudbuild` (`US`), `828696366958-global-cloudbuild-logs` (`US`).
