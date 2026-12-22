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

# Smoke test for ax-server with --runtime=agent-sandbox on a throwaway Kind
# cluster. Installs agent-sandbox v1.0.15 core only, builds and pushes
# ax-server and ax-runner-volume to a throwaway local registry, and exercises
# create -> resume -> suspend -> resume -> delete on a single Task with no
# Gateway, Workspace, Model, or credentials.
#
# Always uses an isolated kubeconfig (passed via --kubeconfig on every kind and
# kubectl call) and never touches ~/.kube/config or other Kind clusters.

set -euo pipefail
export GOWORK=off

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="${REPO_ROOT:-$(cd "${SCRIPT_DIR}/../.." && pwd)}"
MANIFEST_DIR="${MANIFEST_DIR:-${SCRIPT_DIR}}"

readonly CLUSTER_NAME="ax-sbx-poc"
readonly WORK_DIR="/tmp/ax-sbx-poc"
readonly KUBECONFIG_PATH="${WORK_DIR}/kubeconfig"
readonly REGISTRY_NAME="${CLUSTER_NAME}-registry"
KIND="${KIND:-kind}"
KUBECTL="${KUBECTL:-kubectl}"
CONTAINER_CLI="${CONTAINER_CLI:-docker}"

AGENT_SANDBOX_VERSION="${AGENT_SANDBOX_VERSION:-v1.0.15}"
AGENT_SANDBOX_MANIFEST="https://github.com/kubernetes-sigs/agent-sandbox/releases/download/${AGENT_SANDBOX_VERSION}/sandbox.yaml"
KIND_NODE_IMAGE="${KIND_NODE_IMAGE:-kindest/node:v1.36.1@sha256:3489c7674813ba5d8b1a9977baea8a6e553784dab7b84759d1014dbd78f7ebd5}"
REGISTRY_IMAGE="${REGISTRY_IMAGE:-registry:3@sha256:82f6ff4a7f982960c8aa51617fea3aabc485df6e55cce80d22deb1de36f1bc3c}"
TASK_NS="${TASK_NS:-smoke-tasks}"
TASK_NAME="${TASK_NAME:-sbx-smoke}"

mkdir -p "${WORK_DIR}/bin" "${WORK_DIR}/build" "${WORK_DIR}/docker-config"
[[ -f "${WORK_DIR}/docker-config/config.json" ]] || printf '{}\n' > "${WORK_DIR}/docker-config/config.json"
export DOCKER_CONFIG="${WORK_DIR}/docker-config"

pf_pid=""
created_cluster=false
created_registry=false
PF_PORT=""

log() {
  printf '\n==> %s\n' "$*" >&2
}

k() {
  "${KUBECTL}" --kubeconfig "${KUBECONFIG_PATH}" "$@"
}

ax() {
  "${WORK_DIR}/bin/ax" --server "http://127.0.0.1:${PF_PORT}" -a "${TASK_NS}" "$@"
}

task_state() {
  ax describe task "${TASK_NAME}" | awk '$1 == "State:" { print $2; exit }'
}

wait_for_state() {
  local want="$1" timeout_s="${2:-120}" got=""
  for _ in $(seq 1 "${timeout_s}"); do
    got="$(task_state 2> /dev/null || true)"
    if [[ "${got}" == "${want}" ]]; then
      return 0
    fi
    sleep 1
  done
  echo "timed out waiting for task ${TASK_NS}/${TASK_NAME} state=${want} (last=${got})" >&2
  return 1
}

assert_absent() {
  local ns="$1" kind="$2" name="$3" out
  out="$(k -n "${ns}" get "${kind}" "${name}" --ignore-not-found -o name)"
  if [[ -n "${out}" ]]; then
    echo "expected ${kind}/${name} in ${ns} to be absent, found ${out}" >&2
    return 1
  fi
}

cleanup() {
  local status=$?
  if [[ -n "${pf_pid}" ]]; then
    kill "${pf_pid}" > /dev/null 2>&1 || true
    wait "${pf_pid}" > /dev/null 2>&1 || true
  fi
  if ((status != 0)) && [[ "${created_cluster}" == "true" ]] && [[ -f "${KUBECONFIG_PATH}" ]]; then
    log "Smoke failed (exit ${status}); dumping cluster diagnostics"
    k get pods -A -o wide >&2 || true
    k -n "${TASK_NS}" get sandboxes,pvc -o wide >&2 || true
    k -n "${TASK_NS}" describe sandbox "${TASK_NAME}" >&2 || true
    k -n "${TASK_NS}" describe pod "${TASK_NAME}" >&2 || true
    k -n "${TASK_NS}" logs "${TASK_NAME}" --tail=100 >&2 || true
    k -n ax-system logs deployment/ax-server --tail=100 >&2 || true
    k -n agent-sandbox-system logs -l app.kubernetes.io/name=agent-sandbox --tail=100 >&2 || true
  fi
  if [[ "${created_cluster}" == "true" ]]; then
    log "Deleting Kind cluster ${CLUSTER_NAME}"
    "${KIND}" delete cluster --name "${CLUSTER_NAME}" --kubeconfig "${KUBECONFIG_PATH}" >&2 || true
  fi
  if [[ "${created_registry}" == "true" ]]; then
    log "Removing registry container ${REGISTRY_NAME}"
    "${CONTAINER_CLI}" rm -f -v "${REGISTRY_NAME}" > /dev/null 2>&1 || true
  fi
  exit "${status}"
}
trap cleanup EXIT

task_image="$(awk '$1 == "image:" { gsub(/"/, "", $2); print $2; exit }' "${REPO_ROOT}/examples/simple.yaml")"
if [[ "${task_image}" != *@sha256:* ]]; then
  echo "cannot read digest-pinned task image from examples/simple.yaml (got '${task_image}')" >&2
  exit 1
fi

log "Preflighting throwaway resources (${CLUSTER_NAME}, ${REGISTRY_NAME})"
if "${CONTAINER_CLI}" container inspect "${REGISTRY_NAME}" > /dev/null 2>&1; then
  echo "refusing to run: registry container ${REGISTRY_NAME} already exists" >&2
  exit 1
fi
if "${CONTAINER_CLI}" container inspect "${CLUSTER_NAME}-control-plane" > /dev/null 2>&1; then
  echo "refusing to run: Kind cluster ${CLUSTER_NAME} already exists" >&2
  exit 1
fi

log "Starting throwaway registry container ${REGISTRY_NAME}"
created_registry=true
"${CONTAINER_CLI}" run -d -p "127.0.0.1:0:5000" --name "${REGISTRY_NAME}" "${REGISTRY_IMAGE}" > /dev/null
registry_port="$("${CONTAINER_CLI}" port "${REGISTRY_NAME}" 5000/tcp | head -n1 | sed 's/.*://')"
for _ in $(seq 1 30); do
  curl -fsS -o /dev/null "http://127.0.0.1:${registry_port}/v2/" 2> /dev/null && break
  sleep 1
done

arch="$(go env GOARCH)"
log "Building ax, ax-server, and ax-runner for linux/${arch}"
mkdir -p "${WORK_DIR}/build/bin/linux_${arch}"
(
  cd "${REPO_ROOT}"
  CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o "${WORK_DIR}/bin/ax" ./cmd/ax
  CGO_ENABLED=0 GOOS=linux GOARCH="${arch}" go build -trimpath -ldflags="-s -w" -o "${WORK_DIR}/build/bin/linux_${arch}/ax-server" ./cmd/ax-server
  CGO_ENABLED=0 GOOS=linux GOARCH="${arch}" go build -trimpath -ldflags="-s -w" -o "${WORK_DIR}/build/bin/linux_${arch}/ax-runner" ./cmd/ax-runner
)
cp "${REPO_ROOT}/Dockerfile.server" "${REPO_ROOT}/Dockerfile.runner-volume" "${WORK_DIR}/build/"

server_tag="localhost:${registry_port}/ax-server:smoke"
runner_tag="localhost:${registry_port}/ax-runner-volume:smoke"
log "Building and pushing images to localhost:${registry_port}"
"${CONTAINER_CLI}" build --platform "linux/${arch}" --build-arg "TARGETARCH=${arch}" -t "${server_tag}" -f "${WORK_DIR}/build/Dockerfile.server" "${WORK_DIR}/build"
"${CONTAINER_CLI}" build --platform "linux/${arch}" --build-arg "TARGETARCH=${arch}" -t "${runner_tag}" -f "${WORK_DIR}/build/Dockerfile.runner-volume" "${WORK_DIR}/build"
"${CONTAINER_CLI}" push "${server_tag}"
"${CONTAINER_CLI}" push "${runner_tag}"

server_digest="$("${CONTAINER_CLI}" image inspect --format '{{range .RepoDigests}}{{println .}}{{end}}' "${server_tag}" | grep "^localhost:${registry_port}/ax-server@" | head -n1)"
runner_digest="$("${CONTAINER_CLI}" image inspect --format '{{range .RepoDigests}}{{println .}}{{end}}' "${runner_tag}" | grep "^localhost:${registry_port}/ax-runner-volume@" | head -n1)"
if [[ -z "${server_digest}" || -z "${runner_digest}" ]]; then
  echo "failed to resolve pushed image digests (server='${server_digest}', runner='${runner_digest}')" >&2
  exit 1
fi
log "Pushed ${server_digest} and ${runner_digest}"

log "Creating Kind cluster ${CLUSTER_NAME} (${KIND_NODE_IMAGE})"
rm -f "${KUBECONFIG_PATH}"
created_cluster=true
"${KIND}" create cluster --name "${CLUSTER_NAME}" --image "${KIND_NODE_IMAGE}" --kubeconfig "${KUBECONFIG_PATH}" --wait 180s

log "Connecting ${REGISTRY_NAME} to kind network and configuring containerd"
"${CONTAINER_CLI}" network connect kind "${REGISTRY_NAME}" 2> /dev/null || true
"${CONTAINER_CLI}" exec -i "${CLUSTER_NAME}-control-plane" sh -c 'mkdir -p "$1" && cat > "$1/hosts.toml"' sh "/etc/containerd/certs.d/localhost:${registry_port}" << EOF
server = "http://${REGISTRY_NAME}:5000"

[host."http://${REGISTRY_NAME}:5000"]
  capabilities = ["pull", "resolve"]
EOF

log "Installing agent-sandbox ${AGENT_SANDBOX_VERSION} core from ${AGENT_SANDBOX_MANIFEST}"
k apply -f "${AGENT_SANDBOX_MANIFEST}"
k -n agent-sandbox-system wait --for=condition=Available deployment --all --timeout=180s

log "Deploying Postgres and ax-server (--runtime=agent-sandbox)"
k create namespace ax-system --dry-run=client -o yaml | k apply -f -
pg_pw="$(cat /proc/sys/kernel/random/uuid)"
k -n ax-system create secret generic ax-postgres --from-literal=password="${pg_pw}" --dry-run=client -o yaml | k apply -f -
k apply -f "${REPO_ROOT}/deploy/postgres.yaml"
k -n ax-system rollout status statefulset/ax-postgres --timeout=180s

sed \
  -e "s|\${AX_SERVER_IMAGE}|${server_digest}|g" \
  -e "s|\${AX_RUNNER_VOLUME_IMAGE}|${runner_digest}|g" \
  "${MANIFEST_DIR}/ax-server.yaml" | k apply -f -
k -n ax-system rollout status deployment/ax-server --timeout=180s

log "Starting port-forward to svc/ax-server"
pf_log="${WORK_DIR}/port-forward.log"
rm -f "${pf_log}"
k -n ax-system port-forward --address 127.0.0.1 svc/ax-server :8080 > "${pf_log}" 2>&1 &
pf_pid=$!
for _ in $(seq 1 30); do
  PF_PORT="$(sed -n 's/.*127\.0\.0\.1:\([0-9]*\) -> 8080.*/\1/p' "${pf_log}" | head -n1)"
  if [[ -n "${PF_PORT}" ]] && curl -fsS -o /dev/null "http://127.0.0.1:${PF_PORT}/healthz" 2> /dev/null; then
    break
  fi
  sleep 1
done
if [[ -z "${PF_PORT}" ]]; then
  echo "port-forward failed to start:" >&2
  cat "${pf_log}" >&2 || true
  exit 1
fi
log "ax-server reachable at http://127.0.0.1:${PF_PORT}"

log "Step 1: create task ${TASK_NS}/${TASK_NAME} (expect SUSPENDED and no Pod)"
ax create -f - << EOF
apiVersion: ax.io/v1alpha1
kind: Task
metadata:
  name: ${TASK_NAME}
  atespace: ${TASK_NS}
spec:
  profile:
    image: "${task_image}"
  commands:
    - sh
    - -c
    - "if [ ! -f /workspace/marker ]; then cat /proc/sys/kernel/random/uuid > /workspace/marker; fi; sleep infinity"
EOF
wait_for_state "Suspended" 60
susp_cond="$(k -n "${TASK_NS}" get sandbox "${TASK_NAME}" -o jsonpath='{.status.conditions[?(@.type=="Suspended")].status}')"
if [[ "${susp_cond}" != "True" ]]; then
  echo "expected Sandbox Suspended=True, got '${susp_cond}'" >&2
  exit 1
fi
assert_absent "${TASK_NS}" pod "${TASK_NAME}"
log "ASSUMPTION 1 CONFIRMED: Sandbox created in Suspended started no Pod and reported Suspended=True"

log "Step 2: first resume (expect RUNNING and /workspace/marker written)"
ax resume task "${TASK_NAME}"
wait_for_state "Running" 180
k -n "${TASK_NS}" exec "${TASK_NAME}" -- test -x /opt/ax/ax-runner
log "ASSUMPTION 2 CONFIRMED: image volume mounted /opt/ax/ax-runner on Kind node"
log "ASSUMPTION 4 CONFIRMED: ax-server reached Pod IP on port 80 and pushed task"

marker1=""
for _ in $(seq 1 30); do
  marker1="$(k -n "${TASK_NS}" exec "${TASK_NAME}" -- sh -c 'test -s /workspace/marker && cat /workspace/marker' 2> /dev/null | tr -d '\r\n' || true)"
  [[ -n "${marker1}" ]] && break
  sleep 1
done
if [[ -z "${marker1}" ]]; then
  echo "expected /workspace/marker to exist and be non-empty after first resume" >&2
  exit 1
fi
log "First resume marker=${marker1}"

log "Step 3: suspend (expect SUSPENDED, Pod gone, PVC retained)"
ax suspend task "${TASK_NAME}"
wait_for_state "Suspended" 120
assert_absent "${TASK_NS}" pod "${TASK_NAME}"
k -n "${TASK_NS}" get pvc "workspace-${TASK_NAME}" > /dev/null

log "Step 4: second resume (expect RUNNING and same /workspace/marker)"
ax resume task "${TASK_NAME}"
wait_for_state "Running" 180
marker2="$(k -n "${TASK_NS}" exec "${TASK_NAME}" -- cat /workspace/marker | tr -d '\r\n')"
if [[ "${marker2}" != "${marker1}" ]]; then
  echo "marker mismatch after second resume: got '${marker2}', want '${marker1}'" >&2
  exit 1
fi
log "ASSUMPTION 3 CONFIRMED: workspace PVC reattached on resume with marker=${marker2}"

log "Step 5: delete (expect Sandbox and PVC removed)"
ax delete task "${TASK_NAME}"
assert_absent "${TASK_NS}" sandbox "${TASK_NAME}"
pvc_gone=false
for _ in $(seq 1 60); do
  if pvc_out="$(k -n "${TASK_NS}" get pvc "workspace-${TASK_NAME}" --ignore-not-found -o name)" && [[ -z "${pvc_out}" ]]; then
    pvc_gone=true
    break
  fi
  sleep 1
done
if [[ "${pvc_gone}" != "true" ]]; then
  echo "expected PVC workspace-${TASK_NAME} to be garbage-collected after delete" >&2
  exit 1
fi

log "ALL SMOKE CHECKS PASSED"
