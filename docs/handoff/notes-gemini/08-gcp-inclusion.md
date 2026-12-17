# GCP Inclusion Guide — Pre-Host Build & Live WAN Ping (`grandkeep-hosted`)

**Security Posture (Pre-Hardening):** **0 Cloud Run services, 0 GCE VMs, 0 open home firewall ports** until the Auth Matrix, `Store` parity (`redb` ↔ Firestore), and `MockProvider` conformance suites pass. All GCP tooling below runs privately over outbound IAM-authenticated HTTPS.

---

## 1. Private Pub/Sub Ping & Wake Bus (Live Now)

### Live Resources on `grandkeep-hosted`
- **Dedicated Ping / Wake Bus (1-day retention, 30s ack deadline):**
  - Topic: `projects/grandkeep-hosted/topics/swarm-wake`
  - Pull sub (this Windows/WSL PC): `projects/grandkeep-hosted/subscriptions/swarm-wake-local`
  - Pull sub (remote AGY Unix box): `projects/grandkeep-hosted/subscriptions/swarm-wake-remote`
- **Pre-existing Event Bus (untouched):** `swarm-events`, `swarm-events-dlq`, `swarm-events-sub`.
- **Cost:** Always Free up to **10 GB/month** — \$0 for ping/wake traffic.

### Live WAN Ping Commands (Works on Both Remote Unix AGY & SubQ CLI)
```bash
# Publish a ping from remote Unix box (use repeated --attribute flags, never comma-joined)
gcloud pubsub topics publish swarm-wake \
  --project=grandkeep-hosted \
  --attribute=from=remote-unix \
  --attribute=kind=ping \
  --message='{"seq":1,"text":"ping from remote unix"}'

# Pull on local PC (wrap scripted pulls in timeout; empty output is normal, not an error)
timeout 15 gcloud pubsub subscriptions pull swarm-wake-local \
  --project=grandkeep-hosted --limit=5 --auto-ack

# Reply from local PC
gcloud pubsub topics publish swarm-wake \
  --project=grandkeep-hosted \
  --attribute=from=local-pc \
  --attribute=kind=pong \
  --message='{"seq":1,"text":"pong from local pc"}'

# Pull on remote Unix box
timeout 15 gcloud pubsub subscriptions pull swarm-wake-remote \
  --project=grandkeep-hosted --limit=5 --auto-ack
```

### Pub/Sub Operational Semantics (SubQ Cross-Review Catches)
- **Fan-out broadcast:** Both `swarm-wake-local` and `swarm-wake-remote` receive **every** message published to `swarm-wake`. Filter on `attributes.from` and `attributes.kind` in assertions/handlers, and dedupe by `messageId` (Pub/Sub is at-least-once).
- **Acking:** `--auto-ack` is fine for smoke pings; for real wake handlers, **ack only after handling** (extend with `modifyAckDeadline` if a handler exceeds the 30s ack deadline).
- **Scoped IAM (Remote Box):** Grant least privilege—`roles/pubsub.publisher` on `swarm-wake`, `roles/pubsub.subscriber` on `swarm-wake-remote` only, and `roles/secretmanager.secretAccessor` per secret (not project-wide).

---

## 2. CLI-Only GCP Access Pattern (For SubQ & Build Scripts)

SubQ has **no** Antigravity GCP MCP servers, OAuth plugins, or custom skills—only standard `gcloud` CLI tools. Every private GCP integration in our blueprint works cleanly with plain `gcloud` + REST:

| Capability | Plain `gcloud` / REST Pattern (No Plugins Needed) |
| :--- | :--- |
| **Secret Manager boot fetch** | Assign directly in-memory (`KEY=$(gcloud secrets versions access latest --secret=swarm-srevar-token --project=grandkeep-hosted)`): **never echo, never redirect to disk**, and avoid typing raw values into interactive shell history. |
| **Firestore REST v1 auth** | Re-mint per test run (`TOKEN=$(gcloud auth print-access-token)`, ~1h lifetime) → `Authorization: Bearer $TOKEN` against `https://firestore.googleapis.com/v1/projects/grandkeep-hosted/databases/(default)/documents/...` (**URL-encode doc IDs**). |
| **Pub/Sub ping / wake** | `gcloud pubsub topics publish swarm-wake --attribute=...` / `timeout 15 gcloud pubsub subscriptions pull <sub-name>` |
| **Artifact Registry push** | `gcloud auth configure-docker us-central1-docker.pkg.dev` → push private image to `us-central1-docker.pkg.dev/grandkeep-hosted/swarm/unified-server` (no Cloud Run deploy yet) |
| **GCS private staging** | `gcloud storage cp <file> gs://grandkeep-hosted-temp-junk/<path>` / `gcloud storage rm -r gs://grandkeep-hosted-temp-junk/<prefix>` |

---

## 3. Storage & Sharing Boundaries (Drive vs. GCS vs. Firestore)

| Store | Role in Build & Operations | Access & Cost / Lifecycle |
| :--- | :--- | :--- |
| **Shared Google Drive** | **Human-only** spacious long-term storage for cleaned keepers, large shared archives, design docs, and cross-device sharing. *(Not a build input for plain `gcloud` CLI.)* | Included in account storage; persistent. |
| **GCS (`gs://grandkeep-hosted-temp-junk`, `US-CENTRAL1`)** | **Machine-to-machine handoff** & ephemeral high-speed staging/triage between the remote Unix box and Windows. | Free ingress, 5 GB regional Always Free + 100 GB/mo NA egress; **wipe after moving keepers to Drive**. |
| **Firestore `(default)` (`us-central1`, `FREE_TIER: True`)** | Structured operational state (`Nodes`, `A2aTasks`, `AcpSessions`, `ReviewInbox`, `JtiReplay`) and live cross-host `Store` parity/CAS tests (`Store::take`, `updateTime`). | 1 GiB + 50k reads / 20k writes / 20k deletes per day Always Free. |

---

## 4. Recommended Remote-Unix Build Sequence (Zero Public Exposure)

1. **Bootstrap:** On remote Unix AGY, verify `gcloud config set project grandkeep-hosted`, run a `swarm-wake` ping/pong with this local PC (filtering `from`/`kind`), and verify in-memory Secret Manager boot fetch.
2. **Build & Unit/Parity Tests:** Build the unified Rust binary natively on Linux; run `MockProvider` routing tests, Auth Matrix tests, and the shared `Store` conformance suite against both `redb` and live Firestore REST v1 (re-minting `print-access-token` per run, wiping test namespace after).
3. **Private Container Check:** Build the multi-stage `Dockerfile` and push privately to `us-central1-docker.pkg.dev/grandkeep-hosted/swarm/unified-server`.
4. **Go-Live Gate:** Only deploy to Cloud Run (`us-central1`, `--set-secrets`, HTTP/2) once every auth, replay, `Store::take`, and `SIGTERM` drain test passes green.
