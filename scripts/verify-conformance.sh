#!/usr/bin/env bash
set -euo pipefail

echo "==> [1/5] cargo fmt --check"
cargo fmt --check

echo "==> [2/5] cargo clippy (all targets, all features)"
cargo clippy --all-targets --all-features -- -D warnings

echo "==> [3/5] cargo clippy (cloud profile: store-firestore,worker-tunnel)"
cargo clippy --no-default-features --features store-firestore,worker-tunnel -- -D warnings

echo "==> [4/5] cargo test --all-features (offline conformance suites)"
cargo test --all-features

if [[ "${GRAND_LIVE_GCP_TEST:-0}" == "1" ]]; then
  echo "==> [5/5] Live GCP Firestore Store conformance (project=${GRAND_GCP_PROJECT:-grandkeep-hosted})"
  GRAND_TEST_FIRESTORE=1 GRAND_GCP_PROJECT="${GRAND_GCP_PROJECT:-grandkeep-hosted}" \
    cargo test --test store_conformance firestore_live_conformance_when_enabled -- --nocapture
else
  echo "==> [5/5] Skipping live GCP Firestore gate (set GRAND_LIVE_GCP_TEST=1 to enable)"
fi

echo "==> All conformance gates passed."
