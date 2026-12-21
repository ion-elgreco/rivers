#!/usr/bin/env bash
# Run Armada next to the k3d test cluster, with that cluster as its one worker
# cluster, for the Armada integration tests (RIVERS_K8S_ARMADA=1).
#
# Armada publishes no Helm chart for a whole installation; its own CI runs it
# from _local/compose/full.yaml of its repository. This script does the same
# with the released images, and changes only what the k3d cluster needs.
#
# Armada's images exist for amd64 only: run this on an amd64 host.
#
# Prints the address of Armada's API as pods of the cluster reach it; all other
# output goes to stderr.

set -euo pipefail

CLUSTER_NAME="${RIVERS_K3D_CLUSTER:-rivers-test}"
ARMADA_VERSION="${RIVERS_ARMADA_VERSION:-0.22.26}"
QUEUE="${RIVERS_ARMADA_TEST_QUEUE:-rivers-test}"
# Counted by Armada for the pool test: one unit, so two jobs that each ask
# for it cannot run at the same time.
FLOATING_RESOURCE="${RIVERS_ARMADA_TEST_RESOURCE:-rivers-armada-test}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
SRC="${RIVERS_ARMADA_SRC:-${SCRIPT_DIR}/.armada-src}"
NETWORK="k3d-${CLUSTER_NAME}"
KCTX="k3d-${CLUSTER_NAME}"

log() { echo "$@" >&2; }

if [ ! -d "${SRC}/_local" ]; then
    log "==> [armada] Fetching Armada v${ARMADA_VERSION}'s local configuration"
    rm -rf "${SRC}"
    git clone --quiet --depth 1 --branch "v${ARMADA_VERSION}" \
        --filter=blob:none --sparse https://github.com/armadaproject/armada "${SRC}" >&2
    git -C "${SRC}" sparse-checkout set _local >&2
fi

log "==> [armada] Priority classes Armada gives its pods"
kubectl --context "${KCTX}" apply -f "${SRC}/_local/kind/priorityclasses.yaml" >&2

# The executor runs as a container on the cluster's network: it reaches the
# API server by the server node's name, not by the port published on the host.
mkdir -p "${SRC}/.kube/internal"
k3d kubeconfig get "${CLUSTER_NAME}" \
    | sed -E "s#server: https://[^[:space:]]+#server: https://k3d-${CLUSTER_NAME}-server-0:6443#" \
    > "${SRC}/.kube/internal/config"
chmod 644 "${SRC}/.kube/internal/config"

scheduler_config="${SRC}/_local/scheduler/config.yaml"
if ! grep -q 'floatingResources:' "${scheduler_config}"; then
    sed -i "s/^scheduling:\$/scheduling:\n  floatingResources:\n    - name: ${FLOATING_RESOURCE}\n      resolution: \"1\"\n      pools:\n        - name: default\n          quantity: 1/" \
        "${scheduler_config}"
    grep -q 'floatingResources:' "${scheduler_config}" || {
        log "!! [armada] ${scheduler_config} has no 'scheduling:' block to extend"
        exit 1
    }
fi

log "==> [armada] Starting Armada v${ARMADA_VERSION}"
compose=(docker compose -f "${SRC}/_local/compose/full.yaml" -f "${SCRIPT_DIR}/compose.override.yaml")
# Lookout, Binoculars and tracing are left out: nothing in the tests uses them.
RIVERS_K3D_NETWORK="${NETWORK}" ARMADA_IMAGE_TAG="${ARMADA_VERSION}" \
    "${compose[@]}" up -d server scheduler scheduleringester eventingester executor >&2

log "==> [armada] Waiting for the API, then creating queue '${QUEUE}'"
api="http://127.0.0.1:8081"
created=""
for _ in $(seq 1 60); do
    if curl -fsS "${api}/v1/queue/${QUEUE}" >/dev/null 2>&1; then
        created=1
        break
    fi
    curl -fsS -X POST "${api}/v1/queue/${QUEUE}" \
        -H 'content-type: application/json' \
        -d "{\"name\":\"${QUEUE}\",\"priorityFactor\":1}" >/dev/null 2>&1 || true
    sleep 3
done
if [ -z "${created}" ]; then
    log "!! [armada] queue '${QUEUE}' could not be created"
    RIVERS_K3D_NETWORK="${NETWORK}" ARMADA_IMAGE_TAG="${ARMADA_VERSION}" \
        "${compose[@]}" ps >&2 || true
    docker logs --tail 80 server >&2 || true
    exit 1
fi

# Pods resolve names through the cluster's DNS, which does not know Docker's
# container names: hand out the address.
ip="$(docker inspect -f "{{(index .NetworkSettings.Networks \"${NETWORK}\").IPAddress}}" server)"
if [ -z "${ip}" ]; then
    log "!! [armada] the server container has no address on network ${NETWORK}"
    exit 1
fi
log "==> [armada] API at ${ip}:50051"
echo "${ip}:50051"
