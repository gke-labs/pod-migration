#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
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
#
# Benchmark CRIU (runc) against GKE Pod Snapshots (gVisor) on the same
# migration scenarios (#354):
#
#   B1  busybox counter: an in-memory id and count served over HTTP. The
#       state survives when the replacement keeps the id and counts on.
#   B2  redis:7-alpine with 50,000 keys and live writes: a nonce key, the key
#       count and redis' run_id must survive, and the pmprofiler continuity
#       probe writes a sequence the whole time; no acknowledged write may be
#       lost.
#
# For each engine x scenario the script runs 1 warmup trial (not measured),
# then N measured trials, each on a fresh pod: delete the descriptors the trial
# before left, drain the pod's node with a pod selector, wait for the
# PodMigrationJob and the Ready replacement,
# uncordon, and record the app checks. One `pmprofiler collect` per engine x
# scenario records the measured trials; `pmprofiler analyze` and `report`
# turn them into run.json files, an HTML report and the markdown table.
#
# --publish writes docs/benchmarks/v0.1.0-alpha.md only when every trial
# completed (a cold start counts as completed and shows in the table), every
# engine x scenario has exactly N trials and N state checks (and N continuity
# checks for B2), no trial reported as restored failed a check, the controller
# evaluated invariants and found none, and the release image digests are
# recorded. See verification-suite/README.md.
#
# Usage:
#   verification-suite/run_benchmark_compare.sh --self-test
#   verification-suite/run_benchmark_compare.sh --context <KUBE_CONTEXT> \
#     --gvisor-location gs://<YOUR_GVISOR_BUCKET>[/<prefix>] \
#     --criu-location gs://<YOUR_CRIU_BUCKET>[/<prefix>] \
#     --busybox-image busybox:1.36@sha256:<DIGEST> \
#     --redis-image redis:7-alpine@sha256:<DIGEST> [--trials 10] [--publish]
#
# Run --help for every flag. Needs kubectl, jq and go (or --pmprofiler-bin).

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
PMPROFILER_SRC="${REPO_ROOT}/tools/pmprofiler"

# ---- configuration (flags override the environment) ---------------------------
KUBE_CONTEXT="${KUBE_CONTEXT:-}"
TRIALS="${TRIALS:-10}"
WARMUP="${WARMUP:-1}"
ENGINES="${ENGINES:-criu,gvisor}"
SCENARIOS="${SCENARIOS:-B1,B2}"
OUT_DIR="${OUT_DIR:-}" # default: a fresh mktemp -d directory (resolve_out_dir)
NS_PREFIX="${NS_PREFIX:-pm-bench}"
CONTROLLER_NS="${CONTROLLER_NS:-pod-migration-system}"
CRIU_NS="${CRIU_NS:-pod-migration-criu-system}"
CRIU_API_GROUP="${CRIU_API_GROUP:-criu.podmigration.gke.io}"
BUSYBOX_IMAGE="${BUSYBOX_IMAGE:-}"
REDIS_IMAGE="${REDIS_IMAGE:-}"
GVISOR_LOCATION="${GVISOR_LOCATION:-}"
CRIU_LOCATION="${CRIU_LOCATION:-}"
GVISOR_TOKEN_SOURCE="${GVISOR_TOKEN_SOURCE:-}"
CONTROLLER_IMAGE="${CONTROLLER_IMAGE:-}"
CRIU_ENGINE_IMAGE="${CRIU_ENGINE_IMAGE:-}"
CRIU_HOLDER_IMAGE="${CRIU_HOLDER_IMAGE:-}"
REDIS_KEYS="${REDIS_KEYS:-50000}"
TIMEOUT="${TIMEOUT:-600}"
PUBLISH="${PUBLISH:-false}"
PUBLISH_PATH="${PUBLISH_PATH:-${REPO_ROOT}/docs/benchmarks/v0.1.0-alpha.md}"
PMPROFILER_BIN="${PMPROFILER_BIN:-}"
KEEP_NAMESPACES="${KEEP_NAMESPACES:-false}"
MODE="run" # run | preflight | report | self-test

GVISOR_NODE_LABEL="sandbox.gke.io/runtime=gvisor"
CRIU_NODE_LABEL="pod-migrate.io.node-restriction.kubernetes.io/criu-node"
CRIU_READY_ANNOTATION="pod-migrate.io/criu-ready"
ENGINE_ANNOTATION="pod-migration.gke.io/engine"
GATE="gke.io/pod-migration-gate"
ROUTES_ANNOTATION="pod-migration.gke.io/runtime-class-engines"
OWNER_LABEL="pod-migration.gke.io/benchmark-owner"
OWNER_VALUE="run_benchmark_compare"

# ---- runtime state ---------------------------------------------------------------
CORDONED=""
PINNED_KUBECONFIG=""
COLLECT_PID=""
PROBE_PID=""
LEDGER=""

log() { printf '\033[1;36m[%s]\033[0m %s\n' "$(date -u +%H:%M:%S)" "$*" >&2; }
warn() { printf '\033[1;33m[WARN]\033[0m %s\n' "$*" >&2; }
fail() {
  printf '\033[1;31m[FAIL]\033[0m %s\n' "$*" >&2
  exit 1
}

usage() {
  cat <<'EOF'
Usage: run_benchmark_compare.sh [mode] [flags]

Modes (default: run the benchmark):
  --self-test               Offline: argument parsing, manifest rendering, node
                            counting, report generation and the publish check
                            against fixture runs. Needs go (or --pmprofiler-bin)
                            and jq; no cluster.
  --preflight-only          Check the cluster and exit.
  --report-only             Re-generate the report from --out-dir (with --publish,
                            run the publish check and publish).

Cluster:
  --context <name>          kubectl context to run against (required; the script
                            drains nodes and refuses any other current context)
  --controller-ns <ns>      controller namespace (default pod-migration-system)
  --criu-ns <ns>            CRIU engine namespace (default pod-migration-criu-system)
  --criu-api-group <group>  CRIU engine API group (default criu.podmigration.gke.io)
  --gvisor-location <gs://> GKE Pod Snapshots storage, gs://<bucket>[/<prefix>];
                            each namespace stores under gs://<bucket>/<namespace>[/<prefix>]
                            (the controller requires the namespace first)
  --gvisor-token-source <s> spec.storage.tokenSource for the gVisor namespaces
                            (podKSA or federatedP4SA; default: the controller's)
  --criu-location <gs://>   CRIU storage, gs://<bucket>[/<prefix>], laid out the same
                            way; use a bucket only the CRIU engine uses
  --controller-image <ref>  expected controller image (digest); required by --publish
  --criu-engine-image <ref> expected CRIU engine image (digest); required by --publish
  --criu-holder-image <ref> optional cross-check for CRIU holder image (digest);
                            when CRIU is tested, the Deployment must have --holder-image
                            pinned by digest (and matches this flag if passed)

Workloads:
  --busybox-image <ref>     B1 image, by digest (busybox:1.36@sha256:...)
  --redis-image <ref>       B2 image, by digest (redis:7-alpine@sha256:...)
  --redis-keys <n>          B2 keys to load (default 50000)

Run:
  --engines <list>          criu,gvisor (default both)
  --scenarios <list>        B1,B2 (default both)
  --trials <n>              measured trials per engine x scenario (default 10)
  --warmup <n>              unmeasured warmup trials first (default 1)
  --timeout <s>             per-wait timeout in seconds (default 600)
  --out-dir <dir>           each run writes into a fresh private run.XXXXXX
                            directory inside it (default: inside a new
                            mktemp -d directory). It must be yours, not a
                            symlink, and not group- or world-writable; a
                            missing one is created mode 700 (its parent must
                            exist). --report-only takes the run.XXXXXX
                            directory of an earlier run.
  --ns-prefix <p>           namespace prefix (default pm-bench); namespaces are
                            <prefix>-<engine>-<scenario>, e.g. pm-bench-gvisor-b1
  --keep-namespaces         don't delete the benchmark namespaces after each cell
                            (each trial still deletes the descriptors the one
                            before left, so only the last trial's remain)
  --pmprofiler-bin <path>   use this pmprofiler instead of building it
  --publish                 after the run, publish the markdown table if the
                            publish check passes (needs --controller-image,
                            --criu-engine-image, and running CRIU holder pinned
                            by digest; --report-only uses the run's
                            environment.json, with optional --criu-holder-image
                            backfill for legacy runs)
  --publish-path <path>     where --publish writes (default
                            docs/benchmarks/v0.1.0-alpha.md)
EOF
}

# ---- argument parsing --------------------------------------------------------------
need_value() { [[ $# -ge 2 && -n "$2" ]] || fail "$1 needs a value"; }

parse_args() {
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --self-test) MODE="self-test" ;;
      --preflight-only) MODE="preflight" ;;
      --report-only) MODE="report" ;;
      --publish) PUBLISH=true ;;
      --keep-namespaces) KEEP_NAMESPACES=true ;;
      -h | --help)
        usage
        exit 0
        ;;
      --context | --controller-ns | --criu-ns | --criu-api-group | --gvisor-location | \
        --gvisor-token-source | --criu-location | --controller-image | --criu-engine-image | --criu-holder-image | \
        --busybox-image | --redis-image | --redis-keys | --engines | --scenarios | --trials | \
        --warmup | --timeout | --out-dir | --ns-prefix | --pmprofiler-bin | --publish-path)
        need_value "$@"
        case "$1" in
          --context) KUBE_CONTEXT="$2" ;;
          --controller-ns) CONTROLLER_NS="$2" ;;
          --criu-ns) CRIU_NS="$2" ;;
          --criu-api-group) CRIU_API_GROUP="$2" ;;
          --gvisor-location) GVISOR_LOCATION="$2" ;;
          --gvisor-token-source) GVISOR_TOKEN_SOURCE="$2" ;;
          --criu-location) CRIU_LOCATION="$2" ;;
          --controller-image) CONTROLLER_IMAGE="$2" ;;
          --criu-engine-image) CRIU_ENGINE_IMAGE="$2" ;;
          --criu-holder-image) CRIU_HOLDER_IMAGE="$2" ;;
          --busybox-image) BUSYBOX_IMAGE="$2" ;;
          --redis-image) REDIS_IMAGE="$2" ;;
          --redis-keys) REDIS_KEYS="$2" ;;
          --engines) ENGINES="$2" ;;
          --scenarios) SCENARIOS="$2" ;;
          --trials) TRIALS="$2" ;;
          --warmup) WARMUP="$2" ;;
          --timeout) TIMEOUT="$2" ;;
          --out-dir) OUT_DIR="$2" ;;
          --ns-prefix) NS_PREFIX="$2" ;;
          --pmprofiler-bin) PMPROFILER_BIN="$2" ;;
          --publish-path) PUBLISH_PATH="$2" ;;
        esac
        shift
        ;;
      *) fail "unknown argument: $1 (see --help)" ;;
    esac
    shift
  done
  validate_args
}

is_uint() { [[ "$1" =~ ^[0-9]+$ ]]; }
is_posint() { [[ "$1" =~ ^[0-9]+$ ]] && (("$1" > 0)); }

validate_args() {
  is_posint "${TRIALS}" || fail "--trials must be a positive integer, got '${TRIALS}'"
  is_uint "${WARMUP}" || fail "--warmup must be a non-negative integer, got '${WARMUP}'"
  is_posint "${TIMEOUT}" || fail "--timeout must be a positive integer, got '${TIMEOUT}'"
  is_posint "${REDIS_KEYS}" || fail "--redis-keys must be a positive integer, got '${REDIS_KEYS}'"
  [[ "${NS_PREFIX}" =~ ^[a-z0-9]([-a-z0-9]*[a-z0-9])?$ ]] || fail "--ns-prefix must be a DNS label, got '${NS_PREFIX}'"
  local e s
  for e in $(list_items "${ENGINES}"); do
    case "${e}" in criu | gvisor) ;; *) fail "unknown engine '${e}' (want criu or gvisor)" ;; esac
  done
  for s in $(list_items "${SCENARIOS}"); do
    case "${s}" in B1 | B2) ;; *) fail "unknown scenario '${s}' (want B1 or B2)" ;; esac
  done
  [[ -n "$(list_items "${ENGINES}")" ]] || fail "--engines is empty"
  [[ -n "$(list_items "${SCENARIOS}")" ]] || fail "--scenarios is empty"
  case "${GVISOR_TOKEN_SOURCE}" in "" | podKSA | federatedP4SA) ;; *) fail "--gvisor-token-source must be podKSA or federatedP4SA" ;; esac
}

# list_items "a,b c": one item per line.
list_items() { tr -s ', ' '\n' <<<"$1" | sed '/^$/d'; }

# ---- naming ------------------------------------------------------------------------
# engine_name <criu|gvisor>: the controller's engine name, as the job's
# pod-migration.gke.io/engine annotation records it.
engine_name() {
  case "$1" in
    criu) echo criu ;;
    gvisor) echo gke-pod-snapshots ;;
    *) fail "unknown engine $1" ;;
  esac
}

scenario_label() {
  case "$1" in
    B1) echo "B1 busybox counter" ;;
    B2) echo "B2 redis:7-alpine, ${REDIS_KEYS} keys, live writes" ;;
    *) fail "unknown scenario $1" ;;
  esac
}

lower() { tr '[:upper:]' '[:lower:]' <<<"$1"; }
cell_id() { echo "$1-$(lower "$2")"; }                     # gvisor-b1
cell_ns() { echo "${NS_PREFIX}-$(cell_id "$1" "$2")"; }    # pm-bench-gvisor-b1
cell_app() { echo "bench-$(cell_id "$1" "$2")"; }          # bench-gvisor-b1
location_for() { if [[ "$1" == criu ]]; then echo "${CRIU_LOCATION%/}"; else echo "${GVISOR_LOCATION%/}"; fi; }

# storage_location <engine> <namespace>: the namespace's PodMigration storage
# location, gs://<bucket>/<namespace>[/<prefix>]. The controller
# (ValidateStorageLocationForNamespace) and the pod-migration-storage-location
# admission policy require the namespace as the first path segment.
storage_location() {
  local rest bucket prefix=""
  rest="$(location_for "$1")"
  rest="${rest#gs://}"
  bucket="${rest%%/*}"
  [[ "${rest}" != */* ]] || prefix="${rest#*/}"
  echo "gs://${bucket}/$2${prefix:+/${prefix}}"
}

# ---- validation helpers (pure; covered by --self-test) -------------------------------
is_digest_ref() { [[ "$1" =~ ^[^@[:space:]]+@sha256:[0-9a-f]{64}$ ]]; }
# is_gs_location <loc>: gs://<bucket>[/<path>] (one trailing / allowed),
# with no empty, "." or ".." path segment, as the controller parses it.
is_gs_location() {
  [[ "$1" =~ ^gs://[a-z0-9][-_.a-z0-9]*[a-z0-9](/[^[:space:]]*)?$ ]] || return 1
  [[ "${1#gs://}" == */* ]] || return 0
  local path="${1#gs://*/}" seg segs
  path="${path%/}"
  [[ -n "${path}" ]] || return 0
  [[ "${path}" != *//* && "${path}" != /* ]] || return 1
  IFS=/ read -r -a segs <<<"${path}"
  for seg in "${segs[@]}"; do
    [[ -n "${seg}" && "${seg}" != . && "${seg}" != .. ]] || return 1
  done
}

# location_problem <engine> <namespace>: why the namespace's storage
# location would be refused, or nothing.
location_problem() {
  local loc
  is_gs_location "$(location_for "$1")" || {
    echo "--$1-location must be gs://<bucket>[/<prefix>] with no empty, '.' or '..' segment, got '$(location_for "$1")'"
    return
  }
  loc="$(storage_location "$1" "$2")"
  is_gs_location "${loc}" || echo "storage location ${loc} for namespace $2 is not a valid gs:// location"
  [[ "${loc#gs://*/}" == "$2" || "${loc#gs://*/}" == "$2"/* ]] ||
    echo "storage location ${loc} must start its path with namespace $2"
}

# count_usable_nodes <selector-kind> <nodes-json>: Ready, schedulable nodes of
# a pool. gvisor = sandbox.gke.io/runtime=gvisor; criu = the CRIU opt-in label
# and the agent's criu-ready annotation.
count_usable_nodes() {
  jq --arg kind "$1" --arg criuLabel "${CRIU_NODE_LABEL}" --arg criuReady "${CRIU_READY_ANNOTATION}" '
    [.items[]
     | select(.spec.unschedulable != true)
     | select(any(.status.conditions[]?; .type == "Ready" and .status == "True"))
     | select(if $kind == "gvisor" then .metadata.labels["sandbox.gke.io/runtime"] == "gvisor"
              else (.metadata.labels[$criuLabel] == "true" and .metadata.annotations[$criuReady] == "true") end)
    ] | length' <<<"$2"
}

# image_running <image-ref> <pods-json>: true when a running container's
# image or imageID matches the ref's digest.
image_running() {
  local digest="${1##*@}"
  [[ "$(jq --arg d "${digest}" --arg ref "$1" '
    [.items[] | .spec.containers[]?.image, .status.containerStatuses[]?.imageID]
    | map(select(. == $ref or endswith($d))) | length' <<<"$2")" -gt 0 ]]
}

# daemonset_image_ids <pods-json>: the distinct running image digests
# (imageID) of the containers of DaemonSet pods, comma-separated: for the
# CRIU namespace, the node agent that carries the CRIU binary.
daemonset_image_ids() {
  jq -r '[.items[] | select(any(.metadata.ownerReferences[]?; .kind == "DaemonSet"))
          | .status.containerStatuses[]?.imageID | select(test("@sha256:[0-9a-f]{64}$"))]
         | unique | join(",")' <<<"$1"
}

# stale_controller_pods <pods-json> <crd-creation-time>: the running pods,
# space-separated, with a container that started before the CRD was created.
# The controller picks the snapshot CRDs it watches when it starts, so such a
# pod polls the CRIU snapshots every 30 s instead of watching them, which adds
# up to 30 s to every CRIU pause.
stale_controller_pods() {
  jq -r --arg created "$2" '($created | fromdateiso8601) as $c
    | [.items[] | select(.status.phase == "Running")
       | select(any(.status.containerStatuses[]?; (.state.running.startedAt // "") != ""
                    and (.state.running.startedAt | fromdateiso8601) < $c))
       | .metadata.name] | join(" ")' <<<"$1"
}

# controller_flag <flag> <deployments-json>: the value of --<flag> on the
# controller Deployments' containers (--flag=value or --flag value), empty
# when no container sets it.
controller_flag() {
  jq -r --arg f "--$1" '
    [.items[].spec.template.spec.containers[] | ((.command // []) + (.args // []))
     | to_entries as $a | $a[]
     | if (.value | startswith($f + "=")) then (.value | ltrimstr($f + "="))
       elif .value == $f then ($a[.key + 1].value // "")
       else empty end] | first // ""' <<<"$2"
}

# deployment_holder_image <deployments-json>: the CRIU engine Deployment's
# configured holder image (--holder-image flag, falling back to container env
# HOLDER_IMAGE).
deployment_holder_image() {
  jq -r '
    ([.items[].spec.template.spec.containers[] | ((.command // []) + (.args // []))
      | to_entries as $a | $a[]
      | if (.value | startswith("--holder-image=")) then (.value | ltrimstr("--holder-image="))
        elif .value == "--holder-image" then ($a[.key + 1].value // "")
        else empty end] | first) //
    ([.items[].spec.template.spec.containers[].env[]?
      | select(.name == "HOLDER_IMAGE") | .value] | first) // ""' <<<"$1"
}

# holder_images_match <ref1> <ref2>: true when both references match exactly
# or share the same @sha256:... digest suffix.
holder_images_match() {
  local r1="$1" r2="$2"
  [[ -n "$r1" && -n "$r2" ]] || return 1
  [[ "$r1" == "$r2" ]] && return 0
  if [[ "$r1" == *@* && "$r2" == *@* ]]; then
    local d1="${r1##*@}" d2="${r2##*@}"
    [[ "$d1" == "$d2" && "$d1" =~ ^sha256:[0-9a-f]{64}$ ]] && return 0
  fi
  return 1
}

# criu_holder_problems <cli-holder> <deployments-json> <publish>:
# checks that the CRIU holder image is configured on the engine Deployment
# and agrees with any explicitly passed --criu-holder-image.
criu_holder_problems() {
  local cli_holder="$1" deploys="$2" publish="$3"
  local deploy_holder
  deploy_holder="$(deployment_holder_image "${deploys}")"

  if [[ -n "${cli_holder}" && -z "${deploy_holder}" ]]; then
    echo "cannot verify --criu-holder-image: no holder image found on CRIU engine deployment (set --holder-image or HOLDER_IMAGE env)"
  elif [[ -n "${cli_holder}" && -n "${deploy_holder}" ]]; then
    if ! holder_images_match "${cli_holder}" "${deploy_holder}"; then
      echo "CRIU engine deployment has holder image ${deploy_holder}, but --criu-holder-image was passed as ${cli_holder}"
    fi
  fi

  if [[ "${publish}" == true ]]; then
    if [[ -z "${deploy_holder}" ]]; then
      echo "--publish needs the CRIU engine deployment to have --holder-image pinned by digest"
    elif ! is_digest_ref "${deploy_holder}"; then
      echo "--publish needs the CRIU engine deployment to have --holder-image pinned by digest, got '${deploy_holder}'"
    fi
  fi
}

# has_item <list> <item>: the comma-separated list holds item.
has_item() { [[ ",$1," == *",$2,"* ]]; }

# controller_problems <deployments-json>: one line per controller setting
# the benchmark can't run with. Invariants must be evaluated (the table
# reports their count), and the engines under test must be migrated and
# registered.
controller_problems() {
  local mode classes routes group e
  mode="$(controller_flag invariant-mode "$1")"
  classes="$(controller_flag migratable-runtime-classes "$1")"
  routes="$(controller_flag runtime-class-engines "$1")"
  group="$(controller_flag criu-api-group "$1")"
  case "${mode}" in
    observe | strict) ;;
    *) echo "controller --invariant-mode is '${mode:-disabled}': run it with observe or strict, or the invariant column has no evidence" ;;
  esac
  for e in $(list_items "${ENGINES}"); do
    if [[ "${e}" == gvisor ]] && ! has_item "${classes:-gvisor}" gvisor; then
      echo "controller --migratable-runtime-classes '${classes:-gvisor}' doesn't migrate gvisor pods"
    fi
    if [[ "${e}" == criu ]]; then
      has_item "${classes:-gvisor}" @default || echo "controller --migratable-runtime-classes '${classes:-gvisor}' doesn't migrate @default (runc) pods, which the CRIU trials use"
      [[ "${routes}" == *=criu* || -n "${group}" ]] || echo "controller doesn't register the CRIU engine: set --runtime-class-engines with a route to criu (e.g. gvisor=gke-pod-snapshots,@default=criu)"
    fi
  done
}

# ---- manifests -----------------------------------------------------------------------
# render_workload <engine> <scenario> <namespace>: the namespace's PodMigration
# and the workload StatefulSet (one replica, explicit command: CRIU requires
# one; the gVisor engine doesn't mind).
render_workload() {
  local engine=$1 scenario=$2 ns=$3 app image placement token="" route
  app="$(cell_app "${engine}" "${scenario}")"
  # Route this namespace's pods to the engine under test explicitly.
  if [[ "${engine}" == gvisor ]]; then route="gvisor=gke-pod-snapshots"; else route="@default=criu"; fi
  if [[ "${engine}" == gvisor && -n "${GVISOR_TOKEN_SOURCE}" ]]; then
    token="    tokenSource: ${GVISOR_TOKEN_SOURCE}"
  fi
  if [[ "${engine}" == gvisor ]]; then
    placement="      runtimeClassName: gvisor
      nodeSelector: {sandbox.gke.io/runtime: gvisor}
      tolerations: [{key: sandbox.gke.io/runtime, operator: Equal, value: gvisor, effect: NoSchedule}]"
  else
    placement="      nodeSelector: {${CRIU_NODE_LABEL}: \"true\"}"
  fi
  cat <<EOF
apiVersion: podmigration.gke.io/v1alpha1
kind: PodMigration
metadata:
  name: default
  namespace: ${ns}
  annotations:
    ${ROUTES_ANNOTATION}: "${route}"
spec:
  storage:
    location: $(storage_location "${engine}" "${ns}")
${token}
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: ${app}
  namespace: ${ns}
spec:
  serviceName: ${app}
  replicas: 1
  selector:
    matchLabels: {app: ${app}}
  template:
    metadata:
      labels:
        app: ${app}
        bench-cell: ${app}
        pod-migration.gke.io/enabled: "true"
    spec:
      terminationGracePeriodSeconds: 5
${placement}
      containers:
EOF
  if [[ "${scenario}" == B1 ]]; then
    image="${BUSYBOX_IMAGE}"
    cat <<EOF
      - name: counter
        image: ${image}
        command: ["/bin/sh", "-c"]
        args:
        - |
          id=\$(cat /proc/sys/kernel/random/uuid); n=0
          mkdir -p /www && httpd -p 8080 -h /www
          while true; do n=\$((n + 1)); echo "\$id \$n" >/www/state; sleep 1; done
        ports: [{containerPort: 8080}]
        resources: {requests: {cpu: 50m, memory: 32Mi}}
        readinessProbe: {tcpSocket: {port: 8080}, periodSeconds: 1}
EOF
  else
    image="${REDIS_IMAGE}"
    cat <<EOF
      - name: redis
        image: ${image}
        command: ["redis-server"]
        args: ["--save", "", "--appendonly", "no"]
        ports: [{containerPort: 6379}]
        resources: {requests: {cpu: 250m, memory: 256Mi}, limits: {memory: 512Mi}}
        readinessProbe: {tcpSocket: {port: 6379}, periodSeconds: 1}
EOF
  fi
}

# ---- output directory and kubeconfig -----------------------------------------------
# check_private_dir <dir> <what>: dir is a real directory (not a symlink),
# owned by this user, and not group- or world-writable, so nobody else can
# add, replace or remove entries in it.
check_private_dir() {
  [[ ! -L "$1" ]] || fail "$2 $1 is a symlink; pass a real directory"
  [[ -d "$1" ]] || fail "$2 $1 is not a directory"
  [[ -O "$1" ]] || fail "$2 $1 is not owned by you; pass a directory you own"
  [[ -z "$(find "$1" -maxdepth 0 \( -perm -0020 -o -perm -0002 \))" ]] ||
    fail "$2 $1 is writable by others; chmod go-w it or pass another"
}

# resolve_out_dir: points OUT_DIR at a fresh private run directory,
# mktemp -d "<base>/run.XXXXXX", that everything of this run is written to.
# The base is --out-dir, or a fresh mktemp -d directory. A missing --out-dir
# is created with mkdir -m 700 (no -p: it fails if anything appeared at the
# path meanwhile) and checked like an existing one. mktemp creates the run
# directory atomically, mode 700, so nothing can be planted in it.
resolve_out_dir() {
  local base="${OUT_DIR}"
  if [[ -z "${base}" ]]; then
    base="$(mktemp -d "${TMPDIR:-/tmp}/pm-benchmark.XXXXXX")" || fail "could not create an output directory"
  elif [[ ! -e "${base}" && ! -L "${base}" ]]; then
    mkdir -m 700 "${base}" || fail "could not create --out-dir ${base} (its parent must exist)"
  fi
  check_private_dir "${base}" "--out-dir"
  OUT_DIR="$(mktemp -d "${base}/run.XXXXXX")" || fail "could not create a run directory in ${base}"
  check_private_dir "${OUT_DIR}" "run directory"
  log "output directory ${OUT_DIR}"
}

# use_existing_run_dir: --report-only works in the run directory of an
# earlier run (its run.XXXXXX), which must be private.
use_existing_run_dir() {
  [[ -n "${OUT_DIR}" ]] || fail "--report-only needs --out-dir: the run directory (run.XXXXXX) of an earlier run"
  check_private_dir "${OUT_DIR}" "--out-dir"
}

# pin_kubeconfig <file>: a single-context, flattened (credentials inlined)
# kubeconfig for KUBE_CONTEXT, created mode 600 from the start.
# The run directory is private and fresh; noclobber (set -C) still refuses
# to write through anything already at the path.
pin_kubeconfig() {
  (umask 077 && set -C && kubectl config view --minify --flatten --context "${KUBE_CONTEXT}" >"$1") ||
    fail "could not write a kubeconfig for context ${KUBE_CONTEXT}"
  PINNED_KUBECONFIG="$1"
}

# ---- pmprofiler --------------------------------------------------------------------
ensure_pmprofiler() {
  if [[ -n "${PMPROFILER_BIN}" ]]; then
    [[ -x "${PMPROFILER_BIN}" ]] || fail "--pmprofiler-bin ${PMPROFILER_BIN} is not executable"
    return
  fi
  command -v go >/dev/null || fail "go is required to build pmprofiler (or pass --pmprofiler-bin)"
  mkdir -p "${OUT_DIR}/bin"
  PMPROFILER_BIN="${OUT_DIR}/bin/pmprofiler"
  log "building pmprofiler -> ${PMPROFILER_BIN}"
  (cd "${PMPROFILER_SRC}" && go build -o "${PMPROFILER_BIN}" ./cmd/pmprofiler)
}

start_collector() { # <run-dir> <label> <namespace> <location>
  local args=(collect --run "$1" --context "${KUBE_CONTEXT}" --scenario "$2" --namespace "$3" --controller-ns "${CONTROLLER_NS}"
    --snapshot-groups "podsnapshot.gke.io,${CRIU_API_GROUP}")
  if [[ -n "$4" ]]; then
    args+=(--gcs-bucket "$4" --gcs-interval 5s)
  fi
  mkdir -p "$1"
  "${PMPROFILER_BIN}" "${args[@]}" >"$1/collector.log" 2>&1 &
  COLLECT_PID=$!
  sleep 3
  kill -0 "${COLLECT_PID}" 2>/dev/null || {
    cat "$1/collector.log" >&2
    fail "pmprofiler collect exited early"
  }
}

stop_bg() { # <pid>
  if [[ -n "$1" ]] && kill -0 "$1" 2>/dev/null; then
    kill -INT "$1" 2>/dev/null || true
    wait "$1" 2>/dev/null || true
  fi
}

cleanup() {
  stop_bg "${PROBE_PID}"
  PROBE_PID=""
  stop_bg "${COLLECT_PID}"
  COLLECT_PID=""
  if [[ -n "${CORDONED}" ]]; then
    kubectl --context "${KUBE_CONTEXT}" uncordon "${CORDONED}" >/dev/null 2>&1 || warn "could not uncordon ${CORDONED}: uncordon it by hand"
    CORDONED=""
  fi
  # The pinned kubeconfig holds inlined credentials: never leave it behind.
  if [[ -n "${PINNED_KUBECONFIG}" ]]; then
    rm -f "${PINNED_KUBECONFIG}"
    PINNED_KUBECONFIG=""
  fi
}

# ---- cluster helpers ------------------------------------------------------------------
k() { kubectl --context "${KUBE_CONTEXT}" "$@"; }

wait_until() { # <what> <command...>
  local deadline=$((SECONDS + TIMEOUT)) what=$1
  shift
  until "$@" >/dev/null 2>&1; do
    ((SECONDS < deadline)) || {
      warn "timed out after ${TIMEOUT}s waiting for ${what}"
      return 1
    }
    sleep 2
  done
}

job_for() { # <ns> <source pod uid>
  k -n "$1" get podmigrationjobs.podmigration.gke.io -o json |
    jq -c --arg uid "$2" '[.items[] | select(.spec.targetPodUID == $uid)] | last // empty'
}

job_concluded() {
  [[ "$(job_for "$1" "$2" | jq -r '.status.phase // ""')" =~ ^(Succeeded|SucceededWithoutRestore|Failed)$ ]]
}

replacement_ready() { # <ns> <pod> <source uid>
  [[ "$(k -n "$1" get pod "$2" -o json | jq -r --arg uid "$3" \
    'select(.metadata.uid != $uid) | .status.conditions[]? | select(.type == "Ready") | .status')" == True ]]
}

pod_gone() { ! k -n "$1" get pod "$2" >/dev/null 2>&1; }

clean_namespace() { # <ns>: delete it, after its snapshot descriptors
  local ns=$1 r owner
  if k get namespace "${ns}" >/dev/null 2>&1; then
    owner="$(k get namespace "${ns}" -o json | jq -r --arg l "${OWNER_LABEL}" '.metadata.labels[$l] // ""')"
    [[ "${owner}" == "${OWNER_VALUE}" ]] ||
      fail "namespace ${ns} exists but this script didn't create it (no ${OWNER_LABEL}=${OWNER_VALUE}); delete it yourself or pick another --ns-prefix"
    for r in $(descriptor_resources); do
      k -n "${ns}" delete "${r}" --all --ignore-not-found --wait=false >/dev/null 2>&1 || true
    done
    k delete namespace "${ns}" --ignore-not-found --wait --timeout="${TIMEOUT}s" >/dev/null
  fi
}

# descriptor_resources: the migration descriptors of both engines.
descriptor_resources() {
  echo podmigrationjobs.podmigration.gke.io podsnapshotmanualtriggers.podsnapshot.gke.io \
    podsnapshots.podsnapshot.gke.io "podsnapshotmanualtriggers.${CRIU_API_GROUP}" "podsnapshots.${CRIU_API_GROUP}"
}

# clear_descriptors <ns>: delete the namespace's migration descriptors and wait
# for them to go. Every trial starts this way: it recreates its StatefulSet
# under the same name, and a job left from the trial before would still name
# the pod by that name, now owned by the new StatefulSet, which the
# controller's invariants report as ParentControllerUIDMismatch (I6). Fails
# when a job is still there afterwards. A delete of a kind whose CRD isn't
# installed fails harmlessly, so delete errors alone don't count.
clear_descriptors() {
  local r left
  for r in $(descriptor_resources); do
    k -n "$1" delete "${r}" --all --ignore-not-found --timeout="${TIMEOUT}s" >/dev/null 2>&1 || true
  done
  left="$(k -n "$1" get podmigrationjobs.podmigration.gke.io -o name 2>/dev/null)" || left="(could not list the jobs)"
  [[ -z "${left}" ]] || {
    warn "migration jobs still in $1 after deleting them: ${left//$'\n'/ }"
    return 1
  }
}

# ---- preflight ------------------------------------------------------------------------
preflight() {
  local e problems=() nodes pods
  # gcloud: the collector samples archive sizes with `gcloud storage du`.
  for tool in kubectl jq gcloud; do command -v "${tool}" >/dev/null || problems+=("${tool} not found"); done
  ((${#problems[@]} == 0)) || fail "preflight: ${problems[*]}"
  [[ -n "${KUBE_CONTEXT}" ]] || fail "preflight: --context is required (the benchmark drains nodes)"
  [[ "$(kubectl config current-context)" == "${KUBE_CONTEXT}" ]] ||
    fail "preflight: current kubectl context is '$(kubectl config current-context)', not --context '${KUBE_CONTEXT}'"

  for e in $(list_items "${SCENARIOS}"); do
    case "${e}" in
      B1) is_digest_ref "${BUSYBOX_IMAGE}" || problems+=("--busybox-image must be pinned by digest (<image>@sha256:<64 hex>), got '${BUSYBOX_IMAGE}'") ;;
      B2) is_digest_ref "${REDIS_IMAGE}" || problems+=("--redis-image must be pinned by digest (redis:7-alpine@sha256:<64 hex>), got '${REDIS_IMAGE}'")
        [[ "${REDIS_IMAGE}" == *redis:7-alpine@* ]] || warn "--redis-image is not redis:7-alpine: ${REDIS_IMAGE}" ;;
    esac
  done
  if [[ "${PUBLISH}" == true ]]; then
    is_digest_ref "${CONTROLLER_IMAGE}" || problems+=("--publish needs --controller-image pinned by digest")
    is_digest_ref "${CRIU_ENGINE_IMAGE}" || problems+=("--publish needs --criu-engine-image pinned by digest")
  fi

  k get crd podmigrationjobs.podmigration.gke.io >/dev/null 2>&1 || problems+=("CRD podmigrationjobs.podmigration.gke.io missing: install the controller")
  local deploys line sc agent_images=""
  deploys="$(k -n "${CONTROLLER_NS}" get deploy -o json 2>/dev/null || echo '{"items":[]}')"
  if ! jq -e '[.items[] | select((.status.readyReplicas // 0) > 0)] | length > 0' >/dev/null <<<"${deploys}"; then
    problems+=("no ready controller Deployment in ${CONTROLLER_NS}")
  fi
  while IFS= read -r line; do [[ -z "${line}" ]] || problems+=("${line}"); done < <(controller_problems "${deploys}")
  nodes="$(k get nodes -o json)"
  for e in $(list_items "${ENGINES}"); do
    for sc in $(list_items "${SCENARIOS}"); do
      line="$(location_problem "${e}" "$(cell_ns "${e}" "${sc}")")"
      [[ -z "${line}" ]] || problems+=("${line}")
    done
    if [[ "${e}" == gvisor ]]; then
      k get crd podsnapshots.podsnapshot.gke.io >/dev/null 2>&1 || problems+=("CRD podsnapshots.podsnapshot.gke.io missing: enable GKE Pod Snapshots")
      (($(count_usable_nodes gvisor "${nodes}") >= 2)) || problems+=("need 2+ Ready, schedulable nodes labeled ${GVISOR_NODE_LABEL} (a gVisor pool with Pod Snapshots)")
    else
      k get crd "podsnapshots.${CRIU_API_GROUP}" >/dev/null 2>&1 || problems+=("CRD podsnapshots.${CRIU_API_GROUP} missing: install engines/criu")
      if ! k -n "${CRIU_NS}" get daemonset -o json 2>/dev/null | jq -e '[.items[] | select((.status.numberReady // 0) > 0)] | length > 0' >/dev/null; then
        problems+=("no ready CRIU node agent DaemonSet in ${CRIU_NS}")
      fi
      (($(count_usable_nodes criu "${nodes}") >= 2)) || problems+=("need 2+ Ready, schedulable nodes labeled ${CRIU_NODE_LABEL}=true and annotated ${CRIU_READY_ANNOTATION}=true")
    fi
  done
  if [[ -n "${CONTROLLER_IMAGE}" ]]; then
    pods="$(k -n "${CONTROLLER_NS}" get pods -o json)"
    image_running "${CONTROLLER_IMAGE}" "${pods}" || problems+=("controller image ${CONTROLLER_IMAGE} is not running in ${CONTROLLER_NS}")
  fi
  if has_item "$(list_items "${ENGINES}" | paste -sd, -)" criu; then
    pods="$(k -n "${CRIU_NS}" get pods -o json)"
    if [[ -n "${CRIU_ENGINE_IMAGE}" ]]; then
      image_running "${CRIU_ENGINE_IMAGE}" "${pods}" || problems+=("CRIU engine image ${CRIU_ENGINE_IMAGE} is not running in ${CRIU_NS}")
    fi
    agent_images="$(daemonset_image_ids "${pods}")"
    [[ -n "${agent_images}" ]] || problems+=("no running CRIU node agent image digest in ${CRIU_NS}")
    local criu_deploys deploy_holder
    criu_deploys="$(k -n "${CRIU_NS}" get deploy -o json 2>/dev/null || echo '{"items":[]}')"
    deploy_holder="$(deployment_holder_image "${criu_deploys}")"
    while IFS= read -r line; do [[ -z "${line}" ]] || problems+=("${line}"); done < <(criu_holder_problems "${CRIU_HOLDER_IMAGE}" "${criu_deploys}" "${PUBLISH}")
    if [[ -n "${deploy_holder}" ]]; then
      CRIU_HOLDER_IMAGE="${deploy_holder}"
    fi
    local crd_created stale
    crd_created="$(k get crd "podsnapshots.${CRIU_API_GROUP}" -o jsonpath='{.metadata.creationTimestamp}' 2>/dev/null || true)"
    if [[ -n "${crd_created}" ]]; then
      stale="$(stale_controller_pods "$(k -n "${CONTROLLER_NS}" get pods -o json)" "${crd_created}")"
      [[ -z "${stale}" ]] || problems+=("controller pod(s) ${stale} started before CRD podsnapshots.${CRIU_API_GROUP} was created, so they poll CRIU snapshots every 30 s instead of watching them: restart them (kubectl -n ${CONTROLLER_NS} rollout restart deployment)")
    fi
  fi
  if ((${#problems[@]} > 0)); then
    printf '  - %s\n' "${problems[@]}" >&2
    fail "preflight found ${#problems[@]} problem(s)"
  fi
  mkdir -p "${OUT_DIR}"
  jq -n --arg busybox "${BUSYBOX_IMAGE}" --arg redis "${REDIS_IMAGE}" \
    --arg controller "${CONTROLLER_IMAGE}" --arg criu "${CRIU_ENGINE_IMAGE}" --arg holder "${CRIU_HOLDER_IMAGE}" --arg agent "${agent_images}" --arg trials "${TRIALS}" \
    --arg server "$(k version -o json 2>/dev/null | jq -r '.serverVersion.gitVersion // ""')" \
    --arg mode "$(controller_flag invariant-mode "${deploys}")" \
    --arg classes "$(controller_flag migratable-runtime-classes "${deploys}")" \
    --arg routes "$(controller_flag runtime-class-engines "${deploys}")" \
    '{serverVersion: $server, trials: ($trials | tonumber),
      controller: {invariantMode: $mode, migratableRuntimeClasses: $classes, runtimeClassEngines: $routes},
      images: {busybox: $busybox, redis: $redis, controller: $controller, criuEngine: $criu, criuHolder: $holder, criuNodeAgent: $agent}}' \
    >"${OUT_DIR}/environment.json"
  log "preflight ok (${OUT_DIR}/environment.json)"
}

# ---- one trial ------------------------------------------------------------------------
# ledger_add <engine> <scenario> <trial> <ok|failed> <detail>
ledger_add() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"${LEDGER}"; }

redis() { k -n "$1" exec "$2" -c redis -- redis-cli "${@:3}"; }
counter_state() { k -n "$1" exec "$2" -c counter -- wget -qO- http://127.0.0.1:8080/state; }

# record_check <run-dir|""> <name> <group> <pass:true|false> <detail>
record_check() {
  [[ -n "$1" ]] || return 0
  local args=(check --run "$1" --name "$2" --group "$3" --value "$([[ "$4" == true ]] && echo 1 || echo 0)" --total 1 --detail "$5")
  [[ "$4" == true ]] && args+=(--pass)
  "${PMPROFILER_BIN}" "${args[@]}"
}

# run_trial <engine> <scenario> <label> <run-dir|""> : one migration of a fresh
# pod. An empty run dir is a warmup: nothing is recorded. Returns non-zero
# when the trial didn't complete (the app checks are measurements, recorded
# either way).
run_trial() {
  local engine=$1 scenario=$2 label=$3 run_dir=$4
  local ns app pod src_node src_uid job phase got_engine before after nonce run_id keys trace
  ns="$(cell_ns "${engine}" "${scenario}")"
  app="$(cell_app "${engine}" "${scenario}")"
  pod="${app}-0"
  log "-- ${label}: fresh ${pod} in ${ns}"
  clear_descriptors "${ns}" || return 1
  k -n "${ns}" delete statefulset "${app}" --ignore-not-found --wait >/dev/null
  wait_until "old ${pod} to go" pod_gone "${ns}" "${pod}" || return 1
  render_workload "${engine}" "${scenario}" "${ns}" | k apply -f - >/dev/null
  k -n "${ns}" rollout status "statefulset/${app}" --timeout="${TIMEOUT}s" >/dev/null || return 1
  k -n "${ns}" wait "pod/${pod}" --for=condition=Ready --timeout="${TIMEOUT}s" >/dev/null || return 1
  # run_trial runs under `if`, where errexit is off: check every step.
  src_node="$(k -n "${ns}" get pod "${pod}" -o jsonpath='{.spec.nodeName}')" || return 1
  src_uid="$(k -n "${ns}" get pod "${pod}" -o jsonpath='{.metadata.uid}')" || return 1
  [[ -n "${src_node}" && -n "${src_uid}" ]] || return 1

  if [[ "${scenario}" == B1 ]]; then
    sleep 3
    before="$(counter_state "${ns}" "${pod}")" || return 1
  else
    nonce="bench-$(date +%s)-${RANDOM}"
    redis "${ns}" "${pod}" EVAL "for i=1,tonumber(ARGV[1]) do redis.call('SET','key:'..i,ARGV[2]..i) end return 1" 0 "${REDIS_KEYS}" "${nonce}" >/dev/null || return 1
    redis "${ns}" "${pod}" SET bench:nonce "${nonce}" >/dev/null || return 1
    run_id="$(redis "${ns}" "${pod}" INFO server | tr -d '\r' | sed -n 's/^run_id://p')" || return 1
    [[ -n "${run_id}" ]] || return 1
    if [[ -n "${run_dir}" ]]; then
      trace="${run_dir}/continuity-${label// /_}.ndjson"
      "${PMPROFILER_BIN}" continuity --probe --trace "${trace}" --workload redis --namespace "${ns}" \
        --pod-selector "app=${app}" --steps 2 --phase pre-checkpoint >>"${trace}.log" 2>&1 || return 1
      "${PMPROFILER_BIN}" continuity --probe --trace "${trace}" --workload redis --namespace "${ns}" \
        --pod-selector "app=${app}" --interval 250ms --phase migrating >>"${trace}.log" 2>&1 &
      PROBE_PID=$!
    fi
  fi

  log "   ${pod} on ${src_node}: draining ${src_node} (pod selector bench-cell=${app})"
  CORDONED="${src_node}"
  if ! k drain "${src_node}" --pod-selector="bench-cell=${app}" --ignore-daemonsets --delete-emptydir-data \
    --timeout="${TIMEOUT}s" >"${OUT_DIR}/drain.log" 2>&1; then
    cat "${OUT_DIR}/drain.log" >&2
    warn "drain of ${src_node} failed"
    release_after_failed_drain "${src_node}"
    return 1
  fi
  local ok=true
  wait_until "the job to conclude" job_concluded "${ns}" "${src_uid}" || ok=false
  if [[ "${ok}" == true ]]; then
    wait_until "the replacement to be Ready" replacement_ready "${ns}" "${pod}" "${src_uid}" || ok=false
  fi
  if ! k uncordon "${src_node}" >/dev/null; then
    # Stop the run: the next drain would overwrite CORDONED. exit runs the
    # EXIT trap, whose cleanup retries the uncordon.
    fail "could not uncordon ${src_node}; stopping (cleanup retries it)"
  fi
  CORDONED=""
  # The controller fills the app pause of a FallbackToColdStart job on a
  # requeue; give it a bounded moment before the next trial replaces the pod.
  local w
  for ((w = 0; w < 15; w++)); do
    job="$(job_for "${ns}" "${src_uid}")"
    [[ "$(jq -r '.status.phase // ""' <<<"${job:-null}")" =~ ^Succeeded ]] || break
    [[ -z "$(jq -r '.status.applicationPauseDuration // ""' <<<"${job:-null}")" ]] || break
    sleep 2
  done
  job="$(job_for "${ns}" "${src_uid}")"
  phase="$(jq -r '.status.phase // "none"' <<<"${job:-null}")"
  got_engine="$(jq -r --arg a "${ENGINE_ANNOTATION}" '.metadata.annotations[$a] // ""' <<<"${job:-null}")"

  local check_name check_pass=false detail
  if [[ "${scenario}" == B1 ]]; then
    check_name="state survived (B1 counter id and count)"
    after="$(counter_state "${ns}" "${pod}" 2>/dev/null || true)"
    if [[ "${after}" =~ ^[^\ ]+\ [0-9]+$ && "${before}" =~ ^[^\ ]+\ [0-9]+$ && "${after% *}" == "${before% *}" ]] &&
      ((${after#* } >= ${before#* })); then check_pass=true; fi
    detail="before '${before}', after '${after}'"
  else
    check_name="state survived (B2 nonce, ${REDIS_KEYS} keys, run_id)"
    if [[ -n "${run_dir}" ]]; then
      stop_bg "${PROBE_PID}"
      PROBE_PID=""
      "${PMPROFILER_BIN}" continuity --probe --trace "${trace}" --workload redis --namespace "${ns}" \
        --pod-selector "app=${app}" --steps 2 --phase post-restore >>"${trace}.log" 2>&1 || true
      # Records a write-continuity check in the run either way; a failure is
      # a measurement, shown in the table.
      "${PMPROFILER_BIN}" continuity --run "${run_dir}" --trace "${trace}" --group "${scenario}" || true
    fi
    local got_nonce got_keys got_run_id
    got_nonce="$(redis "${ns}" "${pod}" GET bench:nonce 2>/dev/null | tr -d '\r' || true)"
    got_keys="$(redis "${ns}" "${pod}" DBSIZE 2>/dev/null | tr -dc '0-9' || true)"
    got_run_id="$(redis "${ns}" "${pod}" INFO server 2>/dev/null | tr -d '\r' | sed -n 's/^run_id://p' || true)"
    keys=$((REDIS_KEYS + 1))
    if [[ "${got_nonce}" == "${nonce}" && "${got_run_id}" == "${run_id}" ]] && ((${got_keys:-0} >= keys)); then check_pass=true; fi
    detail="nonce $([[ "${got_nonce}" == "${nonce}" ]] && echo kept || echo lost), keys ${got_keys:-0}/${keys}+, run_id $([[ "${got_run_id}" == "${run_id}" ]] && echo kept || echo changed)"
  fi
  record_check "${run_dir}" "${check_name}" "${scenario}" "${check_pass}" "${label}: ${detail}"
  log "   job ${phase}, engine '${got_engine}', state survived=${check_pass} (${detail})"

  local reason=""
  [[ "${ok}" == true ]] || reason="timed out"
  [[ "${phase}" == Failed || "${phase}" == none ]] && reason="job phase ${phase}"
  [[ -z "${reason}" && "${got_engine}" != "$(engine_name "${engine}")" ]] &&
    reason="served by engine '${got_engine}', want '$(engine_name "${engine}")' (check the controller's engine routing)"
  if [[ -n "${run_dir}" ]]; then
    if [[ -z "${reason}" ]]; then ledger_add "${engine}" "${scenario}" "${label}" ok "${phase}"; else ledger_add "${engine}" "${scenario}" "${label}" failed "${reason}"; fi
  fi
  [[ -z "${reason}" ]] || {
    warn "${label}: ${reason}"
    return 1
  }
}

# release_after_failed_drain <node>: stop the probe and uncordon. If the
# uncordon fails, CORDONED stays set and the run stops, so the EXIT trap's
# cleanup retries it (the next drain would otherwise overwrite CORDONED).
release_after_failed_drain() {
  stop_bg "${PROBE_PID}"
  PROBE_PID=""
  if ! k uncordon "$1" >/dev/null 2>&1; then
    fail "could not uncordon $1 after a failed drain; stopping (cleanup retries it)"
  fi
  CORDONED=""
}

# ---- one engine x scenario cell -------------------------------------------------------
run_cell() {
  local engine=$1 scenario=$2 ns app label run_dir loc i
  ns="$(cell_ns "${engine}" "${scenario}")"
  app="$(cell_app "${engine}" "${scenario}")"
  label="$(scenario_label "${scenario}")"
  run_dir="${OUT_DIR}/runs/$(cell_id "${engine}" "${scenario}")"
  loc="$(storage_location "${engine}" "${ns}")"
  log "== ${engine} / ${label}: namespace ${ns}"
  clean_namespace "${ns}"
  k create namespace "${ns}" >/dev/null
  k label namespace "${ns}" pod-migration.gke.io/managed=true "${OWNER_LABEL}=${OWNER_VALUE}" >/dev/null
  render_workload "${engine}" "${scenario}" "${ns}" | sed '/^---$/,$d' | k apply -f - >/dev/null
  k -n "${ns}" wait podmigration/default --for=condition=Ready --timeout="${TIMEOUT}s" >/dev/null ||
    fail "PodMigration in ${ns} never became Ready (storage location ${loc})"

  for ((i = 1; i <= WARMUP; i++)); do
    run_trial "${engine}" "${scenario}" "warmup ${i}" "" || warn "warmup ${i} did not complete (not measured)"
  done
  # Measured trials start from a namespace without the warmup's descriptors,
  # cleared before the collector starts so they aren't recorded.
  clear_descriptors "${ns}" || fail "could not clear the warmup's migration jobs in ${ns}"

  rm -rf "${run_dir}"
  start_collector "${run_dir}" "${label}" "${ns}" "${loc}"
  local lines
  for ((i = 1; i <= TRIALS; i++)); do
    lines="$(wc -l <"${LEDGER}")"
    if ! run_trial "${engine}" "${scenario}" "trial ${i}" "${run_dir}"; then
      # A trial that stopped before its verdict still counts as failed.
      if (($(wc -l <"${LEDGER}") == lines)); then
        ledger_add "${engine}" "${scenario}" "trial ${i}" failed "did not reach a verdict (see the log)"
      fi
    fi
  done
  sleep 5 # let the last job and snapshot updates land
  stop_bg "${COLLECT_PID}"
  COLLECT_PID=""
  # Gates run at publish time; analyze always writes run.json here.
  "${PMPROFILER_BIN}" analyze --run "${run_dir}" --controller-ns "${CONTROLLER_NS}" \
    --pod-prefix "${app}-" --assert-zero-invariants=false
  local gated
  gated="$(k -n "${ns}" get pods -o json | jq -r --arg g "${GATE}" '.items[] | select(any(.spec.schedulingGates[]?; .name == $g)) | .metadata.name')"
  [[ -z "${gated}" ]] || warn "pods in ${ns} still held by ${GATE}: ${gated}"
  [[ "${KEEP_NAMESPACES}" == true ]] || clean_namespace "${ns}"
}

# ---- report and publish -------------------------------------------------------------
# current_runs: the run.json of each engine x scenario of this invocation, so
# a leftover cell in --out-dir never reaches the report.
CURRENT_RUNS=()
current_runs() {
  local e s f
  CURRENT_RUNS=()
  for s in $(list_items "${SCENARIOS}"); do
    for e in $(list_items "${ENGINES}"); do
      f="${OUT_DIR}/runs/$(cell_id "${e}" "${s}")/run.json"
      [[ -s "${f}" ]] || fail "missing ${f}"
      CURRENT_RUNS+=("${f}")
    done
  done
}

generate_report() {
  local env=()
  current_runs
  [[ ! -s "${OUT_DIR}/environment.json" ]] || env=(--environment "${OUT_DIR}/environment.json")
  "${PMPROFILER_BIN}" report --out "${OUT_DIR}/report.html" --markdown-out "${OUT_DIR}/benchmark.md" \
    --title "Pod migration engine comparison" ${env[@]+"${env[@]}"} "${CURRENT_RUNS[@]}"
}

# environment_problems <environment.json>: what keeps the recorded
# environment from backing a published table.
environment_problems() {
  [[ -s "$1" ]] || {
    echo "no $1 (the preflight writes it; --report-only needs the earlier run's run.XXXXXX directory)"
    return
  }
  local controller criu mode agent holder
  controller="$(jq -r '.images.controller // ""' "$1")"
  criu="$(jq -r '.images.criuEngine // ""' "$1")"
  agent="$(jq -r '.images.criuNodeAgent // ""' "$1")"
  holder="$(jq -r '.images.criuHolder // ""' "$1")"
  mode="$(jq -r '.controller.invariantMode // ""' "$1")"
  is_digest_ref "${controller}" || echo "$1 has no controller image digest (run with --controller-image)"
  if has_item "$(list_items "${ENGINES}" | paste -sd, -)" criu; then
    is_digest_ref "${criu}" || echo "$1 has no CRIU engine image digest (run with --criu-engine-image)"
    [[ "${agent}" == *@sha256:* ]] || echo "$1 has no CRIU node agent image digest"
    if ! jq -e '.images | has("criuHolder")' "$1" >/dev/null 2>&1; then
      # Legacy runs recorded before criuHolder gate existed are exempt.
      :
    else
      is_digest_ref "${holder}" || echo "$1 has no CRIU holder image digest"
    fi
  fi
  [[ "${mode}" == observe || "${mode}" == strict ]] || echo "$1 records invariant mode '${mode:-disabled}', want observe or strict"
}

# publish_check <ledger> <trials> <engines> <scenarios>: the driver's own
# record must show exactly <trials> completed trials for every engine x
# scenario, and no failed one.
publish_check() {
  local ledger=$1 trials=$2 engines=$3 scenarios=$4 e s ok failed errs=0
  [[ -s "${ledger}" ]] || {
    warn "publish check: no trial ledger at ${ledger}"
    return 1
  }
  for e in $(list_items "${engines}"); do
    for s in $(list_items "${scenarios}"); do
      ok="$(awk -F'\t' -v e="${e}" -v s="${s}" '$1 == e && $2 == s && $4 == "ok"' "${ledger}" | wc -l | tr -d ' ')"
      failed="$(awk -F'\t' -v e="${e}" -v s="${s}" '$1 == e && $2 == s && $4 != "ok"' "${ledger}" | wc -l | tr -d ' ')"
      if ((failed > 0)); then
        warn "publish check: ${e} / ${s}: ${failed} failed trial(s):"
        awk -F'\t' -v e="${e}" -v s="${s}" '$1 == e && $2 == s && $4 != "ok" {print "    " $3 ": " $5}' "${ledger}" >&2
        errs=$((errs + 1))
      fi
      if ((ok != trials)); then
        warn "publish check: ${e} / ${s}: ${ok} completed trial(s), want ${trials}"
        errs=$((errs + 1))
      fi
    done
  done
  ((errs == 0))
}

# publish: the ledger check, then pmprofiler's gate on the analyzed runs, then
# the table goes to PUBLISH_PATH. Nothing is written unless both pass.
publish() {
  local engine_names="" e tmp env_problems continuity=""
  publish_check "${LEDGER}" "${TRIALS}" "${ENGINES}" "${SCENARIOS}" || fail "not publishing ${PUBLISH_PATH}: the trial ledger doesn't match"
  env_problems="$(environment_problems "${OUT_DIR}/environment.json")"
  [[ -z "${env_problems}" ]] || fail "not publishing ${PUBLISH_PATH}:"$'\n'"${env_problems}"
  for e in $(list_items "${ENGINES}"); do engine_names+="${engine_names:+,}$(engine_name "${e}")"; done
  has_item "$(list_items "${SCENARIOS}" | paste -sd, -)" B2 && continuity=B2
  current_runs
  mkdir -p "$(dirname "${PUBLISH_PATH}")"
  # Same directory as the target, so the final mv is a rename.
  tmp="$(mktemp "$(dirname "${PUBLISH_PATH}")/.publish.XXXXXX")"
  if ! "${PMPROFILER_BIN}" report --out "" --markdown-out "${tmp}" --title "v0.1.0-alpha engine benchmark" \
    --environment "${OUT_DIR}/environment.json" --require-trials "${TRIALS}" --require-engines "${engine_names}" \
    --require-continuity "${continuity}" "${CURRENT_RUNS[@]}"; then
    rm -f "${tmp}"
    fail "not publishing ${PUBLISH_PATH}: the analyzed runs don't pass the publish gate"
  fi
  mv "${tmp}" "${PUBLISH_PATH}"
  log "published ${PUBLISH_PATH}"
}

# ---- self-test ------------------------------------------------------------------------
st_pass=0
st_ok() {
  st_pass=$((st_pass + 1))
  log "  ok: $*"
}
st_expect_fail() { # <what> <command...>: the command must fail
  local what=$1
  shift
  if ("$@") >/dev/null 2>&1; then fail "self-test: ${what} should have failed"; fi
  st_ok "${what} is refused"
}

# fail_line <n> <ledger>: the ledger with line n marked failed.
fail_line() { awk -F'\t' -v OFS='\t' -v n="$1" 'NR == n { $4 = "failed" } 1' "$2"; }

# st_cell <dir> <engine> <scenario-label> <group> <trials> <bad-trial|0>:
# synthetic collector records for one cell, as the controller and engines
# write them.
st_cell() {
  local dir=$1 engine=$2 label=$3 group=$4 n=$5 bad=$6 t phase cond m
  mkdir -p "${dir}"
  printf '{"scenario":"%s","startedAt":"2026-12-01T09:59:00Z","serverVersion":"v1.36.0-gke.100","nodes":[{"name":"n1","machineType":"n2-standard-4","pool":"%s-pool","kubelet":"v1.36.0-gke.100","runtime":"containerd://2.1"}]}\n' \
    "${label}" "${engine}" >"${dir}/meta.json"
  : >"${dir}/records.ndjson"
  rm -f "${dir}/checks.ndjson" "${dir}/run.json"
  for ((t = 1; t <= n; t++)); do
    m="$(printf '%02d' "${t}")"
    phase=Succeeded
    cond='{"type":"Restored","status":"True","reason":"RestoreVerified"}'
    if [[ "${engine}" == "gke-pod-snapshots" ]]; then
      cond='{"type":"Restored","status":"True","reason":"RestoreInferred"}'
    fi
    if ((t == bad)); then
      phase=Failed
      cond='{"type":"Ready","status":"False","reason":"SnapshotFailed"}'
    fi
    cat >>"${dir}/records.ndjson" <<EOF
{"ts":"2026-12-01T10:${m}:00Z","type":"list","gvr":"pods.v1","obj":{"metadata":{"name":"bench-0","uid":"src-${t}","creationTimestamp":"2026-12-01T10:${m}:00Z","labels":{"app":"bench","pod-migration.gke.io/enabled":"true"}},"spec":{"nodeName":"node-a"},"status":{"conditions":[{"type":"Ready","status":"True","lastTransitionTime":"2026-12-01T10:${m}:01Z"}]}}}
{"ts":"2026-12-01T10:${m}:10Z","type":"add","gvr":"podmigrationjobs.v1alpha1.podmigration.gke.io","obj":{"metadata":{"name":"pmj-${t}","uid":"pmj-uid-${t}","creationTimestamp":"2026-12-01T10:${m}:10Z","annotations":{"pod-migration.gke.io/engine":"${engine}"}},"spec":{"podRef":{"name":"bench-0"},"targetPodUID":"src-${t}"},"status":{"phase":"Pending"}}}
{"ts":"2026-12-01T10:${m}:13Z","type":"add","gvr":"podsnapshots.v1.${group}","obj":{"metadata":{"name":"ps-${t}","creationTimestamp":"2026-12-01T10:${m}:12Z"},"spec":{"sourcePod":"bench-0"},"status":{"conditions":[{"type":"Ready","status":"True","reason":"Succeeded","lastTransitionTime":"2026-12-01T10:${m}:1${t}Z"}]}}}
{"ts":"2026-12-01T10:${m}:20Z","type":"delete","gvr":"pods.v1","obj":{"metadata":{"name":"bench-0","uid":"src-${t}","creationTimestamp":"2026-12-01T10:${m}:00Z","labels":{"app":"bench"}},"spec":{"nodeName":"node-a"},"status":{}}}
{"ts":"2026-12-01T10:${m}:21Z","type":"add","gvr":"pods.v1","obj":{"metadata":{"name":"bench-0","uid":"dst-${t}","creationTimestamp":"2026-12-01T10:${m}:21Z","labels":{"app":"bench"}},"spec":{"nodeName":"node-b"},"status":{"conditions":[{"type":"Ready","status":"True","lastTransitionTime":"2026-12-01T10:${m}:25Z"}]}}}
{"ts":"2026-12-01T10:${m}:26Z","type":"update","gvr":"podmigrationjobs.v1alpha1.podmigration.gke.io","obj":{"metadata":{"name":"pmj-${t}","uid":"pmj-uid-${t}","creationTimestamp":"2026-12-01T10:${m}:10Z","annotations":{"pod-migration.gke.io/engine":"${engine}"}},"spec":{"podRef":{"name":"bench-0"},"targetPodUID":"src-${t}"},"status":{"phase":"${phase}","snapshotRef":"ps-${t}","snapshottingStartTime":"2026-12-01T10:${m}:11Z","completionTime":"2026-12-01T10:${m}:26Z","applicationPauseDuration":"${t}.5s","conditions":[${cond}]}}}
EOF
    "${PMPROFILER_BIN}" check --run "${dir}" --name "state survived (self-test)" --group "${label}" --pass --value 1 --total 1
  done
  printf '{"ts":"2026-12-01T10:59:00Z","type":"prommetrics","gvr":"metrics.prometheus","obj":{"pod":"ctrl-0","body":"pod_migration_active 0\\n"}}\n' >>"${dir}/records.ndjson"
  "${PMPROFILER_BIN}" analyze --run "${dir}" --assert-zero-invariants=false 2>/dev/null
}

# st_continuity <run-dir> <n>: n passing write-continuity checks, re-analyzed.
st_continuity() {
  local t
  for ((t = 1; t <= $2; t++)); do
    "${PMPROFILER_BIN}" check --run "$1" --name "write continuity (self-test)" --group B2 --pass --value 8 --total 8
  done
  "${PMPROFILER_BIN}" analyze --run "$1" --assert-zero-invariants=false 2>/dev/null
}

run_self_test() {
  log "self-test (offline)"
  command -v jq >/dev/null || fail "self-test needs jq"
  local d64
  d64="$(printf 'a%.0s' {1..64})"

  # 1. Argument parsing.
  # shellcheck disable=SC2030,SC2031 # each case parses in its own subshell
  [[ "$(parse_args && echo "${TRIALS}/${WARMUP}/${ENGINES}/${SCENARIOS}/${PUBLISH}")" == "10/1/criu,gvisor/B1,B2/false" ]] || fail "self-test: defaults"
  st_ok "defaults: 10 trials, 1 warmup, both engines, B1 and B2"
  # shellcheck disable=SC2030,SC2031
  [[ "$(parse_args --trials 2 --engines criu --scenarios B2 --publish --context c --criu-holder-image "h@sha256:${d64}" && echo "${TRIALS}/${ENGINES}/${SCENARIOS}/${PUBLISH}/${KUBE_CONTEXT}/${CRIU_HOLDER_IMAGE}")" == "2/criu/B2/true/c/h@sha256:${d64}" ]] || fail "self-test: flags"
  st_ok "flags parsed"
  st_expect_fail "--trials 0" parse_args --trials 0
  st_expect_fail "--trials x" parse_args --trials x
  st_expect_fail "--engines runsc" parse_args --engines runsc
  st_expect_fail "--scenarios B3" parse_args --scenarios B3
  st_expect_fail "an unknown flag" parse_args --bogus
  st_expect_fail "a flag without a value" parse_args --trials
  st_expect_fail "--gvisor-token-source bad" parse_args --gvisor-token-source bad

  # 2. Validation helpers.
  is_digest_ref "redis:7-alpine@sha256:${d64}" || fail "self-test: digest ref rejected"
  ! is_digest_ref "redis:7-alpine" || fail "self-test: tag accepted as digest"
  ! is_digest_ref "redis@sha256:abc" || fail "self-test: short digest accepted"
  st_ok "images must be pinned by digest"
  local l
  for l in gs://my-bucket gs://my-bucket/ gs://my-bucket/bench gs://my-bucket/a/b/; do
    is_gs_location "${l}" || fail "self-test: ${l} rejected"
  done
  for l in s3://b/x gs:// gs://b//x gs://b/a//b gs://b/./x gs://b/x/.. gs://b//; do
    ! is_gs_location "${l}" || fail "self-test: ${l} accepted"
  done
  # shellcheck disable=SC2030,SC2031
  [[ "$(GVISOR_LOCATION=gs://gv-b storage_location gvisor ns1)" == gs://gv-b/ns1 &&
    "$(CRIU_LOCATION=gs://cr-b/bench/ storage_location criu ns2)" == gs://cr-b/ns2/bench &&
    "$(CRIU_LOCATION=gs://cr-b/a/b storage_location criu ns3)" == gs://cr-b/ns3/a/b ]] || fail "self-test: storage_location"
  # shellcheck disable=SC2030,SC2031
  [[ -z "$(CRIU_LOCATION=gs://cr-b/bench location_problem criu pm-bench-criu-b1)" &&
    "$(CRIU_LOCATION=gs://cr-b/../x location_problem criu pm-bench-criu-b1)" == *"no empty, '.' or '..'"* ]] ||
    fail "self-test: location_problem"
  st_ok "storage locations: gs://<bucket>/<namespace>[/<prefix>], no empty, '.' or '..' segments"
  local nodes
  nodes='{"items":[
    {"metadata":{"labels":{"sandbox.gke.io/runtime":"gvisor"}},"spec":{},"status":{"conditions":[{"type":"Ready","status":"True"}]}},
    {"metadata":{"labels":{"sandbox.gke.io/runtime":"gvisor"}},"spec":{"unschedulable":true},"status":{"conditions":[{"type":"Ready","status":"True"}]}},
    {"metadata":{"labels":{"sandbox.gke.io/runtime":"gvisor"}},"spec":{},"status":{"conditions":[{"type":"Ready","status":"False"}]}},
    {"metadata":{"labels":{"pod-migrate.io.node-restriction.kubernetes.io/criu-node":"true"},"annotations":{"pod-migrate.io/criu-ready":"true"}},"spec":{},"status":{"conditions":[{"type":"Ready","status":"True"}]}},
    {"metadata":{"labels":{"pod-migrate.io.node-restriction.kubernetes.io/criu-node":"true"},"annotations":{}},"spec":{},"status":{"conditions":[{"type":"Ready","status":"True"}]}}]}'
  [[ "$(count_usable_nodes gvisor "${nodes}")" == 1 && "$(count_usable_nodes criu "${nodes}")" == 1 ]] ||
    fail "self-test: node counting (gvisor=$(count_usable_nodes gvisor "${nodes}"), criu=$(count_usable_nodes criu "${nodes}"))"
  st_ok "node pools count only Ready, schedulable (and CRIU-ready) nodes"
  image_running "ctl@sha256:${d64}" '{"items":[{"spec":{"containers":[{"image":"x"}]},"status":{"containerStatuses":[{"imageID":"reg/ctl@sha256:'"${d64}"'"}]}}]}' ||
    fail "self-test: running image not found by digest"
  ! image_running "ctl@sha256:${d64}" '{"items":[{"spec":{"containers":[{"image":"ctl:v1"}]},"status":{}}]}' ||
    fail "self-test: unrelated image matched"
  st_ok "release images are matched by digest"
  [[ "$(daemonset_image_ids '{"items":[
    {"metadata":{"ownerReferences":[{"kind":"DaemonSet"}]},"status":{"containerStatuses":[{"imageID":"reg/agent@sha256:'"${d64}"'"},{"imageID":"reg/agent@sha256:'"${d64}"'"}]}},
    {"metadata":{"ownerReferences":[{"kind":"ReplicaSet"}]},"status":{"containerStatuses":[{"imageID":"reg/ctl@sha256:'"${d64}"'"}]}}]}')" == "reg/agent@sha256:${d64}" ]] ||
    fail "self-test: CRIU node agent image digest"
  st_ok "the CRIU node agent's running image digest is recorded"
  # A failed drain whose uncordon also fails keeps CORDONED for the EXIT
  # trap and stops the run; a successful uncordon clears it.
  local kstub
  kstub="$(mktemp -d "${TMPDIR:-/tmp}/pm-benchmark-kstub.XXXXXX")"
  # shellcheck disable=SC2016 # expanded by the stub, not here
  printf '#!/bin/sh\nexit "${UNCORDON_RC:-0}"\n' >"${kstub}/kubectl"
  chmod +x "${kstub}/kubectl"
  local drained
  drained="$(PATH="${kstub}:${PATH}" UNCORDON_RC=1 bash -c "$(declare -f log fail warn stop_bg k release_after_failed_drain)
    KUBE_CONTEXT=c; PROBE_PID=''; CORDONED=n1; trap 'echo \"cordoned=\${CORDONED}\"' EXIT
    release_after_failed_drain n1; echo continued" 2>/dev/null || true)"
  [[ "${drained}" == "cordoned=n1" ]] || { rm -rf "${kstub}"; fail "self-test: failed uncordon after a failed drain: '${drained}'"; }
  drained="$(PATH="${kstub}:${PATH}" UNCORDON_RC=0 bash -c "$(declare -f log fail warn stop_bg k release_after_failed_drain)
    KUBE_CONTEXT=c; PROBE_PID=''; CORDONED=n1; release_after_failed_drain n1; echo \"cordoned=\${CORDONED}\"" 2>/dev/null || true)"
  rm -rf "${kstub}"
  [[ "${drained}" == "cordoned=" ]] || fail "self-test: uncordon after a failed drain: '${drained}'"
  st_ok "a failed drain whose uncordon fails stops the run and leaves the node for the EXIT trap"
  # Every trial first clears the namespace's descriptors of both engines and
  # waits for them to go: a job left from the trial before would name the pod
  # of the recreated StatefulSet, which the controller reports under I6. A job
  # still listed afterwards fails the trial.
  local dstub calls cleared
  dstub="$(mktemp -d "${TMPDIR:-/tmp}/pm-benchmark-dstub.XXXXXX")"
  # shellcheck disable=SC2016 # expanded by the stub, not here
  printf '#!/bin/sh\necho "$*" >>"%s/calls"\ncase "$*" in *" get "*) [ -n "${LEFT:-}" ] && echo "${LEFT}" ;; esac\nexit 0\n' \
    "${dstub}" >"${dstub}/kubectl"
  chmod +x "${dstub}/kubectl"
  cleared="$(PATH="${dstub}:${PATH}" bash -c "$(declare -f k log warn descriptor_resources clear_descriptors)
    KUBE_CONTEXT=c; CRIU_API_GROUP=criu.podmigration.gke.io; TIMEOUT=600; clear_descriptors ns1 && echo cleared" 2>/dev/null)" || true
  calls="$(cat "${dstub}/calls")"
  [[ "${cleared}" == cleared &&
    "$(grep -c -E -- '^--context c -n ns1 delete [^ ]+ --all --ignore-not-found --timeout=600s$' <<<"${calls}")" == 5 &&
    "${calls}" == *" podmigrationjobs.podmigration.gke.io "* && "${calls}" == *" podsnapshots.podsnapshot.gke.io "* &&
    "${calls}" == *" podsnapshots.criu.podmigration.gke.io "* &&
    "${calls}" == *"-n ns1 get podmigrationjobs.podmigration.gke.io -o name"* ]] ||
    { rm -rf "${dstub}"; fail "self-test: clear_descriptors (${cleared}):"$'\n'"${calls}"; }
  cleared="$(PATH="${dstub}:${PATH}" LEFT=podmigrationjob.podmigration.gke.io/pmj-1 bash -c "$(declare -f k log warn descriptor_resources clear_descriptors)
    KUBE_CONTEXT=c; CRIU_API_GROUP=criu.podmigration.gke.io; TIMEOUT=600; clear_descriptors ns1 && echo cleared" 2>/dev/null)" || true
  rm -rf "${dstub}"
  [[ -z "${cleared}" ]] || fail "self-test: clear_descriptors passed with a job left in the namespace"
  local body
  body="$(declare -f run_trial)"
  [[ "${body}" == *"clear_descriptors \"\${ns}\" || return 1"*"delete statefulset"* ]] ||
    fail "self-test: run_trial doesn't clear the descriptors before it recreates the StatefulSet"
  st_ok "every trial clears the descriptors of both engines before it recreates its StatefulSet, and fails if a job is left"
  local deploys
  deploys='{"items":[{"spec":{"template":{"spec":{"containers":[{"command":["/manager"],"args":["--invariant-mode=strict","--migratable-runtime-classes","gvisor,@default","--runtime-class-engines=gvisor=gke-pod-snapshots,@default=criu"]}]}}}}]}'
  [[ "$(controller_flag invariant-mode "${deploys}")" == strict &&
    "$(controller_flag migratable-runtime-classes "${deploys}")" == "gvisor,@default" ]] || fail "self-test: controller_flag"
  # shellcheck disable=SC2030,SC2031
  [[ -z "$(ENGINES=criu,gvisor controller_problems "${deploys}")" ]] || fail "self-test: good controller flagged: $(ENGINES=criu,gvisor controller_problems "${deploys}")"
  local stock problems
  stock='{"items":[{"spec":{"template":{"spec":{"containers":[{"args":["--leader-elect"]}]}}}}]}'
  # shellcheck disable=SC2030,SC2031
  problems="$(ENGINES=criu,gvisor controller_problems "${stock}")"
  [[ "${problems}" == *"--invariant-mode is 'disabled'"* && "${problems}" == *"doesn't migrate @default"* &&
    "${problems}" == *"doesn't register the CRIU engine"* && "${problems}" != *"doesn't migrate gvisor"* ]] ||
    fail "self-test: stock controller problems:"$'\n'"${problems}"
  st_ok "preflight requires invariant evaluation and a controller that migrates and routes CRIU pods"
  local cpods
  cpods='{"items":[
    {"metadata":{"name":"ctl-old"},"status":{"phase":"Running","containerStatuses":[{"state":{"running":{"startedAt":"2026-12-07T17:29:36Z"}}}]}},
    {"metadata":{"name":"ctl-new"},"status":{"phase":"Running","containerStatuses":[{"state":{"running":{"startedAt":"2026-12-07T17:51:10Z"}}}]}},
    {"metadata":{"name":"ctl-done"},"status":{"phase":"Succeeded","containerStatuses":[{"state":{"terminated":{"startedAt":"2026-12-07T17:00:00Z"}}}]}}]}'
  [[ "$(stale_controller_pods "${cpods}" 2026-12-07T17:30:14Z)" == ctl-old &&
    -z "$(stale_controller_pods "${cpods}" 2026-12-07T17:00:00Z)" ]] ||
    fail "self-test: stale_controller_pods: '$(stale_controller_pods "${cpods}" 2026-12-07T17:30:14Z)'"
  st_ok "preflight refuses a controller that started before the CRIU CRDs and so polls them"
  local criu_dep_flag criu_dep_env criu_dep_tag criu_dep_none
  criu_dep_flag='{"items":[{"spec":{"template":{"spec":{"containers":[{"args":["--holder-image=ghcr.io/gke-labs/pod-migration-criu-holder:v0.1.0-alpha@sha256:'"${d64}"'"]}]}}}}]}'
  criu_dep_env='{"items":[{"spec":{"template":{"spec":{"containers":[{"env":[{"name":"HOLDER_IMAGE","value":"ghcr.io/gke-labs/pod-migration-criu-holder@sha256:'"${d64}"'"}]}]}}}}]}'
  criu_dep_tag='{"items":[{"spec":{"template":{"spec":{"containers":[{"args":["--holder-image=ghcr.io/gke-labs/pod-migration-criu-holder:v0.1.0-alpha"]}]}}}}]}'
  criu_dep_none='{"items":[{"spec":{"template":{"spec":{"containers":[{}]}}}}]}'

  [[ "$(deployment_holder_image "${criu_dep_flag}")" == "ghcr.io/gke-labs/pod-migration-criu-holder:v0.1.0-alpha@sha256:${d64}" ]] ||
    fail "self-test: deployment_holder_image flag"
  [[ "$(deployment_holder_image "${criu_dep_env}")" == "ghcr.io/gke-labs/pod-migration-criu-holder@sha256:${d64}" ]] ||
    fail "self-test: deployment_holder_image env"
  [[ "$(deployment_holder_image "${criu_dep_none}")" == "" ]] ||
    fail "self-test: deployment_holder_image empty"

  holder_images_match "ghcr.io/gke-labs/pod-migration-criu-holder@sha256:${d64}" "ghcr.io/gke-labs/pod-migration-criu-holder:v0.1.0-alpha@sha256:${d64}" ||
    fail "self-test: holder_images_match tag+digest vs bare digest"
  ! holder_images_match "holder@sha256:${d64}" "holder@sha256:${d64%?}b" ||
    fail "self-test: holder_images_match accepted mismatched digest"

  # Good Deployment matching bare digest CLI flag
  [[ -z "$(criu_holder_problems "ghcr.io/gke-labs/pod-migration-criu-holder@sha256:${d64}" "${criu_dep_flag}" true)" ]] ||
    fail "self-test: good holder flagged problem: $(criu_holder_problems "ghcr.io/gke-labs/pod-migration-criu-holder@sha256:${d64}" "${criu_dep_flag}" true)"
  # Deployment with no holder image rejects explicit CLI flag
  [[ "$(criu_holder_problems "holder@sha256:${d64}" "${criu_dep_none}" false)" == *"cannot verify --criu-holder-image"* ]] ||
    fail "self-test: empty deployment should reject --criu-holder-image"
  # Disagreeing CLI flag is rejected
  [[ "$(criu_holder_problems "holder@sha256:${d64%?}b" "${criu_dep_flag}" false)" == *"CRIU engine deployment has holder image"* ]] ||
    fail "self-test: disagreeing --criu-holder-image not flagged"
  # Tagged deployment rejected for publish
  [[ "$(criu_holder_problems "" "${criu_dep_tag}" true)" == *"--publish needs the CRIU engine deployment to have --holder-image pinned by digest"* ]] ||
    fail "self-test: tagged holder accepted for publish"
  st_ok "preflight verifies CRIU holder image against Deployment (flags, env, tag+digest match, and publish digest requirement)"

  # 3. Manifests.
  local y
  # shellcheck disable=SC2030,SC2031
  y="$(BUSYBOX_IMAGE="busybox:1.36@sha256:${d64}" CRIU_LOCATION=gs://criu-b/x/ GVISOR_LOCATION=gs://gv-b GVISOR_TOKEN_SOURCE=podKSA render_workload gvisor B1 pm-bench-gvisor-b1)"
  [[ "${y}" == *"runtimeClassName: gvisor"* && "${y}" == *"location: gs://gv-b/pm-bench-gvisor-b1"$'\n'* &&
    "${y}" == *"tokenSource: podKSA"* && "${y}" == *"image: busybox:1.36@sha256:${d64}"* &&
    "${y}" == *"name: bench-gvisor-b1"* && "${y}" == *"${ROUTES_ANNOTATION}: \"gvisor=gke-pod-snapshots\""* ]] || fail "self-test: gVisor B1 manifest:"$'\n'"${y}"
  # shellcheck disable=SC2030,SC2031
  y="$(REDIS_IMAGE="redis:7-alpine@sha256:${d64}" CRIU_LOCATION=gs://criu-b/x/ GVISOR_TOKEN_SOURCE=podKSA render_workload criu B2 pm-bench-criu-b2)"
  [[ "${y}" != *runtimeClassName* && "${y}" != *tokenSource* && "${y}" == *"${CRIU_NODE_LABEL}: \"true\""* &&
    "${y}" == *'command: ["redis-server"]'* && "${y}" == *"location: gs://criu-b/pm-bench-criu-b2/x"$'\n'* &&
    "${y}" == *"${ROUTES_ANNOTATION}: \"@default=criu\""* ]] ||
    fail "self-test: CRIU B2 manifest:"$'\n'"${y}"
  st_ok "manifests: gVisor runtime class vs CRIU node opt-in, explicit routes and commands, per-namespace locations"

  # 4. Output directory and pinned kubeconfig.
  local st_root
  st_root="$(mktemp -d "${TMPDIR:-/tmp}/pm-benchmark-selftest.XXXXXX")"
  # shellcheck disable=SC2064 # expand now: the self-test's own directory
  trap "rm -rf '${st_root}'" EXIT
  local got rd_fns
  rd_fns="$(declare -f log fail check_private_dir resolve_out_dir use_existing_run_dir)"
  # Default: a run directory inside a fresh mktemp -d base, both mode 700.
  # shellcheck disable=SC2030,SC2031
  got="$(OUT_DIR="" && TMPDIR="${st_root}" && resolve_out_dir 2>/dev/null && echo "${OUT_DIR}")"
  [[ "${got}" == "${st_root}"/pm-benchmark.*/run.* && -n "$(find "${got}" "${got%/*}" -maxdepth 0 -perm 0700 | sed -n 2p)" ]] ||
    fail "self-test: default run directory '${got}' is not a private mktemp directory in a private base"
  # A missing --out-dir is created mode 700 (one level, no -p); each run gets
  # its own fresh run directory, even when the base already has entries.
  local first second
  # shellcheck disable=SC2030,SC2031
  first="$(OUT_DIR="${st_root}/out" && resolve_out_dir 2>/dev/null && echo "${OUT_DIR}")"
  : >"${st_root}/out/kubeconfig"
  # shellcheck disable=SC2030,SC2031
  second="$(OUT_DIR="${st_root}/out" && resolve_out_dir 2>/dev/null && echo "${OUT_DIR}")"
  [[ -n "$(find "${st_root}/out" -maxdepth 0 -perm 0700)" && "${first}" == "${st_root}/out/run."* &&
    "${second}" == "${st_root}/out/run."* && "${first}" != "${second}" && -d "${second}" ]] ||
    fail "self-test: --out-dir runs: '${first}' '${second}'"
  st_expect_fail "an --out-dir whose parent is missing" env OUT_DIR="${st_root}/no/such" bash -c "${rd_fns}; resolve_out_dir"
  ln -s "${st_root}/out" "${st_root}/link"
  st_expect_fail "a symlinked --out-dir" env OUT_DIR="${st_root}/link" bash -c "${rd_fns}; resolve_out_dir"
  mkdir -p "${st_root}/open" && chmod 777 "${st_root}/open"
  st_expect_fail "a world-writable --out-dir" env OUT_DIR="${st_root}/open" bash -c "${rd_fns}; resolve_out_dir"
  st_expect_fail "a world-writable --report-only directory" env OUT_DIR="${st_root}/open" bash -c "${rd_fns}; use_existing_run_dir"
  st_expect_fail "--report-only without --out-dir" env OUT_DIR="" bash -c "${rd_fns}; use_existing_run_dir"
  if [[ -O /etc ]]; then warn "running as the owner of /etc: skipping the foreign --out-dir check"; else
    st_expect_fail "an --out-dir owned by someone else" env OUT_DIR=/etc bash -c "${rd_fns}; resolve_out_dir"
  fi
  st_ok "output directory: fresh private run directory per run, owner, symlink and permission checks"
  # A stub kubectl that writes credentials: the file must be 600 at once and
  # gone after cleanup.
  mkdir -p "${st_root}/stub"
  printf '#!/bin/sh\necho "users: [{name: u, user: {token: secret}}]"\n' >"${st_root}/stub/kubectl"
  chmod +x "${st_root}/stub/kubectl"
  local kc="${second}/kubeconfig"
  # shellcheck disable=SC2030,SC2031
  got="$(PATH="${st_root}/stub:${PATH}" KUBE_CONTEXT=c bash -c "umask 022; $(declare -f log fail warn stop_bg cleanup pin_kubeconfig)
    pin_kubeconfig '${kc}'; find '${kc}' -perm 0600; grep -c secret '${kc}'; cleanup; [ -e '${kc}' ] && echo left || echo gone")"
  [[ "${got}" == "${kc}"$'\n1\ngone' ]] || fail "self-test: pinned kubeconfig: ${got}"
  # Never written through something already at the path.
  ln -s "${st_root}/target" "${second}/kubeconfig"
  # shellcheck disable=SC2030,SC2031
  if PATH="${st_root}/stub:${PATH}" KUBE_CONTEXT=c bash -c "$(declare -f log fail pin_kubeconfig); pin_kubeconfig '${kc}'" >/dev/null 2>&1 ||
    [[ -e "${st_root}/target" ]]; then
    fail "self-test: pin_kubeconfig wrote through a planted symlink"
  fi
  rm -f "${second}/kubeconfig"
  st_ok "pinned kubeconfig: created mode 600 under a permissive umask, never through a planted path, deleted by the cleanup trap"

  # 5. Report generation against fixture runs, then the publish checks.
  OUT_DIR="${st_root}/run"
  mkdir -p "${OUT_DIR}"
  chmod 0700 "${OUT_DIR}"
  ensure_pmprofiler
  local n=2
  st_cell "${OUT_DIR}/runs/criu-b1" criu "B1 busybox counter" criu.podmigration.gke.io "${n}" 0
  st_cell "${OUT_DIR}/runs/gvisor-b1" gke-pod-snapshots "B1 busybox counter" podsnapshot.gke.io "${n}" 0
  st_cell "${OUT_DIR}/runs/criu-b2" criu "B2 redis" criu.podmigration.gke.io "${n}" 0
  st_cell "${OUT_DIR}/runs/gvisor-b2" gke-pod-snapshots "B2 redis" podsnapshot.gke.io "${n}" 0
  st_continuity "${OUT_DIR}/runs/criu-b2" "${n}"
  st_continuity "${OUT_DIR}/runs/gvisor-b2" "${n}"
  # A leftover cell from an earlier run in the same out-dir.
  st_cell "${OUT_DIR}/runs/stale-b9" other "B9 stale" podsnapshot.gke.io 1 1
  jq -n --arg d "${d64}" '{serverVersion: "v1.36.0-gke.100", controller: {invariantMode: "observe"},
    images: {controller: ("ctl@sha256:" + $d), criuEngine: ("criu@sha256:" + $d), criuHolder: ("holder@sha256:" + $d), criuNodeAgent: ("reg/agent@sha256:" + $d)}}' >"${OUT_DIR}/environment.json"
  # shellcheck disable=SC2030,SC2031
  (ENGINES=criu,gvisor SCENARIOS=B1,B2 generate_report) 2>/dev/null
  local md
  md="$(cat "${OUT_DIR}/benchmark.md")"
  # Trial 1: checkpoint 10:01:11 -> 10:01:11 (Ready LTT ...:11), pause 1.5s;
  # trial 2: 10:02:11 -> 10:02:12 (1s), pause 2.5s.
  [[ "${md}" == *"| CRIU (runc) | B1 busybox counter | 2 | 2 | 0 s / 1 s | n/r | 2 s / 2 s | 15 s / 15 s | 2/2 | n/a | 0/2 (0%) | 0 |"* &&
    "${md}" == *"| GKE Pod Snapshots (gVisor) | B2 redis | 2 | 2 (inferred) |"* && "${md}" == *"| 2/2 | 2/2 | 0/2 (0%) | 0 |"* &&
    "${md}" == *"images.controller: \`ctl@sha256:${d64}\`"* &&
    "${md}" == *"images.criuHolder: \`holder@sha256:${d64}\`"* &&
    "${md}" == *"controller.invariantMode: \`observe\`"* &&
    "${md}" != *"B9 stale"* ]] ||
    fail "self-test: markdown table:"$'\n'"${md}"
  [[ -s "${OUT_DIR}/report.html" ]] || fail "self-test: no HTML report"
  st_ok "report: markdown table per engine x scenario with the recorded environment, no leftover cells, and the HTML report"

  local target="${OUT_DIR}/docs/v0.1.0-alpha.md"
  LEDGER="${OUT_DIR}/ledger.tsv"
  local e s t
  : >"${LEDGER}"
  for e in criu gvisor; do for s in B1 B2; do for ((t = 1; t <= n; t++)); do
    printf '%s\t%s\ttrial %s\tok\tSucceeded\n' "${e}" "${s}" "${t}" >>"${LEDGER}"
  done; done; done
  # shellcheck disable=SC2030,SC2031
  (TRIALS=${n} ENGINES=criu,gvisor SCENARIOS=B1,B2 PUBLISH_PATH="${target}" publish) 2>/dev/null ||
    fail "self-test: clean run was not published"
  [[ -s "${target}" && "$(cat "${target}")" == *"# v0.1.0-alpha engine benchmark"* ]] || fail "self-test: published file missing"
  st_ok "publish: a clean run is published"
  rm -f "${target}"

  cp "${OUT_DIR}/environment.json" "${OUT_DIR}/environment.good"
  jq '.controller.invariantMode = "disabled"' "${OUT_DIR}/environment.good" >"${OUT_DIR}/environment.json"
  # shellcheck disable=SC2030,SC2031
  if (TRIALS=${n} ENGINES=criu,gvisor SCENARIOS=B1,B2 PUBLISH_PATH="${target}" publish) >/dev/null 2>&1 || [[ -e "${target}" ]]; then
    fail "self-test: published with invariants disabled"
  fi
  jq '.images.controller = "ctl:latest"' "${OUT_DIR}/environment.good" >"${OUT_DIR}/environment.json"
  # shellcheck disable=SC2030,SC2031
  if (TRIALS=${n} ENGINES=criu,gvisor SCENARIOS=B1,B2 PUBLISH_PATH="${target}" publish) >/dev/null 2>&1 || [[ -e "${target}" ]]; then
    fail "self-test: published without a controller image digest"
  fi
  jq '.images.criuNodeAgent = ""' "${OUT_DIR}/environment.good" >"${OUT_DIR}/environment.json"
  # shellcheck disable=SC2030,SC2031
  if (TRIALS=${n} ENGINES=criu,gvisor SCENARIOS=B1,B2 PUBLISH_PATH="${target}" publish) >/dev/null 2>&1 || [[ -e "${target}" ]]; then
    fail "self-test: published without a CRIU node agent image digest"
  fi
  jq '.images.criuHolder = ""' "${OUT_DIR}/environment.good" >"${OUT_DIR}/environment.json"
  # shellcheck disable=SC2030,SC2031
  if (TRIALS=${n} ENGINES=criu,gvisor SCENARIOS=B1,B2 PUBLISH_PATH="${target}" publish) >/dev/null 2>&1 || [[ -e "${target}" ]]; then
    fail "self-test: published without a CRIU holder image digest"
  fi
  # Legacy environment without criuHolder key is exempt when no holder image is passed
  jq 'del(.images.criuHolder)' "${OUT_DIR}/environment.good" >"${OUT_DIR}/environment.json"
  rm -f "${target}"
  # shellcheck disable=SC2030,SC2031
  if ! (TRIALS=${n} ENGINES=criu,gvisor SCENARIOS=B1,B2 PUBLISH_PATH="${target}" publish) >/dev/null 2>&1; then
    fail "self-test: legacy environment without criuHolder should be exempt"
  fi
  rm -f "${target}"
  # Supplying --criu-holder-image on legacy report-only without --publish leaves environment.json unchanged
  # shellcheck disable=SC2030,SC2031
  (main --report-only --out-dir "${OUT_DIR}" --trials "${n}" --publish-path "${target}" --criu-holder-image "holder@sha256:${d64}") >/dev/null 2>&1
  [[ "$(jq -r '.images | has("criuHolder")' "${OUT_DIR}/environment.json")" == "false" ]] ||
    fail "self-test: report-only without --publish should not mutate environment.json"
  # Supplying --criu-holder-image on legacy report-only with --publish backfills the key and succeeds
  # shellcheck disable=SC2030,SC2031
  (main --report-only --out-dir "${OUT_DIR}" --trials "${n}" --publish-path "${target}" --criu-holder-image "holder@sha256:${d64}" --publish) >/dev/null 2>&1
  [[ -s "${target}" ]] || fail "self-test: report-only publish did not write target"
  grep -q "images.criuHolder: \`holder@sha256:${d64}\`" "${target}" || fail "self-test: target missing backfilled criuHolder image"
  [[ "$(jq -r '.images.criuHolder // ""' "${OUT_DIR}/environment.json")" == "holder@sha256:${d64}" ]] || fail "self-test: report-only did not backfill CRIU_HOLDER_IMAGE"
  rm -f "${target}"
  # Disagreeing --criu-holder-image on report-only fails
  # shellcheck disable=SC2030,SC2031
  if (main --report-only --out-dir "${OUT_DIR}" --trials "${n}" --publish-path "${target}" --criu-holder-image "holder@sha256:${d64%?}b" --publish) >/dev/null 2>&1; then
    fail "self-test: report-only with disagreeing --criu-holder-image should fail"
  fi
  # Non-legacy run with empty criuHolder cannot be backfilled
  jq '.images.criuHolder = ""' "${OUT_DIR}/environment.good" >"${OUT_DIR}/environment.json"
  # shellcheck disable=SC2030,SC2031
  if (main --report-only --out-dir "${OUT_DIR}" --trials "${n}" --publish-path "${target}" --criu-holder-image "holder@sha256:${d64}" --publish) >/dev/null 2>&1; then
    fail "self-test: report-only on non-legacy empty criuHolder should fail"
  fi
  cp "${OUT_DIR}/environment.good" "${OUT_DIR}/environment.json"
  st_ok "publish: refused without invariant evaluation or release image digests (controller, CRIU engine, CRIU holder, CRIU node agent)"
  st_ok "publish: legacy runs without criuHolder are exempt and report-only backfills --criu-holder-image"

  st_expect_fail "publish check with a ledger short one trial" publish_check <(head -n 7 "${LEDGER}") "${n}" criu,gvisor B1,B2
  st_expect_fail "publish check with a failed trial" publish_check <(fail_line 3 "${LEDGER}") "${n}" criu,gvisor B1,B2
  st_expect_fail "publish check with the wrong trial count" publish_check "${LEDGER}" 3 criu,gvisor B1,B2
  st_expect_fail "publish check with a missing engine" publish_check <(grep -v '^gvisor' "${LEDGER}") "${n}" criu,gvisor B1,B2
  # A run whose analyzed outcomes include a failed job is refused by the
  # pmprofiler gate even when the ledger says ok.
  st_cell "${OUT_DIR}/runs/gvisor-b2" gke-pod-snapshots "B2 redis" podsnapshot.gke.io "${n}" 2
  st_continuity "${OUT_DIR}/runs/gvisor-b2" "${n}"
  # shellcheck disable=SC2030,SC2031
  local why
  why="$( (TRIALS=${n} ENGINES=criu,gvisor SCENARIOS=B1,B2 PUBLISH_PATH="${target}" publish) 2>&1 >/dev/null || true)"
  [[ "${why}" == *"gke-pod-snapshots / B2 redis: failed trials (1 failed)"* && "${why}" != *continuity* ]] ||
    fail "self-test: wrong refusal for a failed job:"$'\n'"${why}"
  # shellcheck disable=SC2030,SC2031
  if (TRIALS=${n} ENGINES=criu,gvisor SCENARIOS=B1,B2 PUBLISH_PATH="${target}" publish) >/dev/null 2>&1; then
    fail "self-test: a run with a failed job was published"
  fi
  [[ ! -e "${target}" ]] || fail "self-test: a refused publish wrote ${target}"
  st_ok "publish: a failed job in the analyzed runs is refused and nothing is written"
  # And a ledger failure stops publish before the gate.
  fail_line 3 "${LEDGER}" >"${LEDGER}.new" && mv "${LEDGER}.new" "${LEDGER}"
  st_cell "${OUT_DIR}/runs/gvisor-b2" gke-pod-snapshots "B2 redis" podsnapshot.gke.io "${n}" 0
  st_continuity "${OUT_DIR}/runs/gvisor-b2" "${n}"
  # shellcheck disable=SC2030,SC2031
  if (TRIALS=${n} ENGINES=criu,gvisor SCENARIOS=B1,B2 PUBLISH_PATH="${target}" publish) >/dev/null 2>&1; then
    fail "self-test: a ledger with a failed trial was published"
  fi
  [[ ! -e "${target}" ]] || fail "self-test: a refused publish wrote ${target}"
  st_ok "publish: a failed trial in the ledger is refused and nothing is written"

  log "PASS: self-test (${st_pass} checks)"
}

# ---- main -----------------------------------------------------------------------------
main() {
  parse_args "$@"
  if [[ "${MODE}" == self-test ]]; then
    run_self_test
    return
  fi
  if [[ "${MODE}" == report ]]; then use_existing_run_dir; else resolve_out_dir; fi
  LEDGER="${OUT_DIR}/ledger.tsv"
  if [[ "${MODE}" == report ]]; then
    if [[ -n "${CRIU_HOLDER_IMAGE}" && -s "${OUT_DIR}/environment.json" ]]; then
      is_digest_ref "${CRIU_HOLDER_IMAGE}" || fail "--criu-holder-image must be a digest reference"
      local recorded_holder
      recorded_holder="$(jq -r '.images.criuHolder // ""' "${OUT_DIR}/environment.json")"
      if [[ -n "${recorded_holder}" ]]; then
        if ! holder_images_match "${CRIU_HOLDER_IMAGE}" "${recorded_holder}"; then
          fail "recorded environment has images.criuHolder=${recorded_holder}, but --criu-holder-image was passed as ${CRIU_HOLDER_IMAGE}"
        fi
      elif ! jq -e '.images | has("criuHolder")' "${OUT_DIR}/environment.json" >/dev/null 2>&1; then
        if [[ "${PUBLISH}" == true ]] && has_item "$(list_items "${ENGINES}" | paste -sd, -)" criu; then
          local updated_env
          updated_env="$(jq --arg h "${CRIU_HOLDER_IMAGE}" '.images.criuHolder = $h' "${OUT_DIR}/environment.json")"
          echo "${updated_env}" >"${OUT_DIR}/environment.json"
        fi
      else
        fail "--criu-holder-image cannot backfill run whose environment.json recorded empty criuHolder"
      fi
    fi
    ensure_pmprofiler
    generate_report
    [[ "${PUBLISH}" != true ]] || publish
    return
  fi
  trap cleanup EXIT
  preflight
  [[ "${MODE}" == preflight ]] && return
  # Pin the context for every kubectl and pmprofiler call from here on, so a
  # `kubectl config use-context` elsewhere can't redirect the run.
  pin_kubeconfig "${OUT_DIR}/kubeconfig"
  export KUBECONFIG="${PINNED_KUBECONFIG}"
  ensure_pmprofiler
  mkdir -p "${OUT_DIR}/runs"
  : >"${LEDGER}"
  local e s
  for s in $(list_items "${SCENARIOS}"); do
    for e in $(list_items "${ENGINES}"); do
      run_cell "${e}" "${s}"
    done
  done
  generate_report
  log "ledger: $(awk -F'\t' '$4 == "ok"' "${LEDGER}" | wc -l | tr -d ' ') completed, $(awk -F'\t' '$4 != "ok"' "${LEDGER}" | wc -l | tr -d ' ') failed (${LEDGER})"
  log "report: ${OUT_DIR}/report.html, table: ${OUT_DIR}/benchmark.md"
  [[ "${PUBLISH}" != true ]] || publish
}

main "$@"
