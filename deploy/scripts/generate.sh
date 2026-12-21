#!/usr/bin/env bash
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

SCRIPT_PATH="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
SCRIPT_DIR="$(cd "$(dirname "${SCRIPT_PATH}")" && pwd)"
DEPLOY_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
ROOT_DIR="$(cd "${DEPLOY_DIR}/.." && pwd)"

KWOK_REPO="${KWOK_REPO:-${ROOT_DIR}/kwok}"
KUEUE_REPO="${KUEUE_REPO:-${ROOT_DIR}/kueue}"
JOBSET_REPO="${JOBSET_REPO:-${ROOT_DIR}/jobset}"

log_repo_rev() {
  local name="$1" dir="$2"
  if [[ -d "${dir}/.git" ]] || [[ -f "${dir}/.git" ]]; then
    local sha desc
    sha="$(git -C "${dir}" rev-parse HEAD 2>/dev/null || echo unknown)"
    desc="$(git -C "${dir}" describe --tags --always --dirty 2>/dev/null || echo unknown)"
    echo "  - ${name}: ${desc} (${sha})"
  fi
}

echo "==> Upstream source revisions:"
log_repo_rev "kwok" "${KWOK_REPO}"
log_repo_rev "kueue" "${KUEUE_REPO}"
log_repo_rev "jobset" "${JOBSET_REPO}"

BASE_DIR="${DEPLOY_DIR}/base"
CONFIG_DIR="${BASE_DIR}/config"
MANIFESTS_DIR="${BASE_DIR}/manifests"

NAMESPACE="${NAMESPACE:-${HOST_NAMESPACE:-kueue-optimizer-chamber-01}}"
KUEUE_SVC="${KUEUE_SVC:-kwok-kueue}"
JOBSET_SVC="${JOBSET_SVC:-kwok-jobset}"
NODE_COUNT="${NODE_COUNT:-10}"
NODE_CPU="${NODE_CPU:-4}"
NODE_MEMORY_GB="${NODE_MEMORY_GB:-16}"
PROMETHEUS_SCRAPE_INTERVAL="${PROMETHEUS_SCRAPE_INTERVAL:-10s}"
if [[ "${PROMETHEUS_SCRAPE_INTERVAL}" =~ ^[0-9]+$ ]]; then
  PROMETHEUS_SCRAPE_INTERVAL="${PROMETHEUS_SCRAPE_INTERVAL}s"
fi

# Always rebuild the unified Go CLI so source changes are never shadowed by a stale binary.
(cd "${ROOT_DIR}" && go build -o ./bin/kueue-optimizer ./cmd/kueue-optimizer)

run_upstream_manifests() {
  "${ROOT_DIR}/bin/kueue-optimizer" upstream-manifests "$@"
}

mkdir -p "${CONFIG_DIR}" "${MANIFESTS_DIR}"

echo "==> [1/5] Configuring target namespace '${NAMESPACE}' across Kustomize manifests..."
cat > "${CONFIG_DIR}/prometheus.yaml" <<EOF
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

global:
  scrape_interval: ${PROMETHEUS_SCRAPE_INTERVAL}
  evaluation_interval: ${PROMETHEUS_SCRAPE_INTERVAL}

scrape_configs:
- job_name: kueue-metrics
  scrape_interval: ${PROMETHEUS_SCRAPE_INTERVAL}
  metrics_path: /metrics
  scheme: https
  authorization:
    type: Bearer
    credentials_file: /etc/kubernetes/pki/metrics-reader-token
  tls_config:
    ca_file: /etc/kubernetes/pki/ca.crt
    server_name: ${KUEUE_SVC}
  static_configs:
  - targets:
    - ${KUEUE_SVC}:8443
    labels:
      component: kueue-controller-manager
EOF

run_upstream_manifests set-namespace \
  --deploy-dir "${DEPLOY_DIR}" \
  --namespace "${NAMESPACE}" \
  --scrape-interval "${PROMETHEUS_SCRAPE_INTERVAL}"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

# Private/public keys and certificates are never stored in the repository; they are
# either fetched from Secret/kwok-pki in the cluster or generated ad-hoc at deploy time.
CA_B64="__KWOK_CA_BUNDLE__"

echo "==> [2/5] Building KWOK CRDs, custom pod/node stages, config, and simulated nodes from ${KWOK_REPO}..."
kubectl --kubeconfig=/dev/null kustomize "${KWOK_REPO}/kustomize/crd" > "${MANIFESTS_DIR}/kwok-crds.yaml"
kubectl --kubeconfig=/dev/null kustomize "${KWOK_REPO}/kustomize/stage/node/heartbeat-with-lease" | \
  run_upstream_manifests update-kwok-heartbeat --stages-path "${MANIFESTS_DIR}/kwok-stages.yaml"
cp "${KWOK_REPO}/kustomize/kwok/kwok.yaml" "${CONFIG_DIR}/kwok.yaml"
run_upstream_manifests patch-kwok-config --config-path "${CONFIG_DIR}/kwok.yaml"
run_upstream_manifests render-kwok-nodes \
  --node-count "${NODE_COUNT}" \
  --node-cpu "${NODE_CPU}" \
  --node-memory-gb "${NODE_MEMORY_GB}" \
  --out "${MANIFESTS_DIR}/kwok-nodes.yaml"

echo "==> [3/5] Building and transforming Kueue manifests from ${KUEUE_REPO}..."
RAW_KUEUE_MANIFEST="${TMP_DIR}/kueue-raw.yaml"
kubectl --kubeconfig=/dev/null kustomize "${KUEUE_REPO}/config/default" > "${RAW_KUEUE_MANIFEST}"
if [[ -d "${KUEUE_REPO}/config/components/crd/alpha" ]]; then
  printf '\n---\n' >> "${RAW_KUEUE_MANIFEST}"
  kubectl --kubeconfig=/dev/null kustomize "${KUEUE_REPO}/config/components/crd/alpha" >> "${RAW_KUEUE_MANIFEST}"
fi
run_upstream_manifests transform-kueue \
  --raw-manifest "${RAW_KUEUE_MANIFEST}" \
  --ca-bundle "${CA_B64}" \
  --external-name "${KUEUE_SVC}" \
  --out-config "${CONFIG_DIR}/controller_manager_config.yaml" \
  --out-crds "${MANIFESTS_DIR}/kueue-crds.yaml" \
  --out-workloads-crd "${MANIFESTS_DIR}/kueue-workloads-crd.json" \
  --out-bootstrap "${MANIFESTS_DIR}/kueue-bootstrap.yaml"

echo "==> [4/5] Building and transforming JobSet manifests from ${JOBSET_REPO}..."
RAW_JOBSET_MANIFEST="${TMP_DIR}/jobset-raw.yaml"
kubectl --kubeconfig=/dev/null kustomize "${JOBSET_REPO}/config/default" > "${RAW_JOBSET_MANIFEST}"
run_upstream_manifests transform-jobset \
  --raw-manifest "${RAW_JOBSET_MANIFEST}" \
  --ca-bundle "${CA_B64}" \
  --external-name "${JOBSET_SVC}" \
  --out-config "${CONFIG_DIR}/jobset_controller_manager_config.yaml" \
  --out-crds "${MANIFESTS_DIR}/jobset-crds.json" \
  --out-bootstrap "${MANIFESTS_DIR}/jobset-bootstrap.yaml"

echo "==> [5/5] Done! All artifacts generated for namespace '${NAMESPACE}'."
