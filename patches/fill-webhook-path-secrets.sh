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

# Fills in the controller's webhook path secrets.
#
# Usage:
#   patches/fill-webhook-path-secrets.sh [--rotate eviction|mutating|both] \
#     [--context CONTEXT] < controller-install.yaml > filled.yaml
#
# The controller serves each admission webhook only at its path followed by a
# secret: the eviction webhook has a secret of its own, and the mutating
# webhooks share the other. This reads a manifest that holds the
# <YOUR_EVICTION_WEBHOOK_PATH_SECRET> and <YOUR_MUTATING_WEBHOOK_PATH_SECRET>
# placeholders (the release's controller-install.yaml or install.yaml, or
# controller/deploy.yaml) on stdin, and writes it with both filled in:
#
#   - A secret that the cluster's pod-migration-webhook-path Secret already
#     holds is kept, so that applying the output leaves the paths that the
#     running controller serves as they are. The cluster is kubectl's current
#     context, or CONTEXT.
#   - A secret that the cluster doesn't hold yet, or that --rotate names, gets
#     a new value from `openssl rand -hex 32`, or the value of
#     EVICTION_WEBHOOK_PATH_SECRET or MUTATING_WEBHOOK_PATH_SECRET when set.
#     Otherwise, either variable must match the cluster's secret.
#
# It never prints a secret or puts one on a command line, and writes nothing
# to stdout unless every check passes. The output holds the secrets: keep it
# out of version control and shared storage. When rotating secrets on a running
# cluster, the controller reloads them dynamically (see
# docs/runbooks/webhook-path-secret-rotation.md).

set -euo pipefail

readonly NAMESPACE="pod-migration-system"
readonly SECRET_NAME="pod-migration-webhook-path"
readonly EVICTION_PLACEHOLDER="<YOUR_EVICTION_WEBHOOK_PATH_SECRET>"
readonly MUTATING_PLACEHOLDER="<YOUR_MUTATING_WEBHOOK_PATH_SECRET>"

usage() {
  cat >&2 <<'EOF'
Usage: patches/fill-webhook-path-secrets.sh [--rotate eviction|mutating|both]
         [--context CONTEXT] < MANIFEST > FILLED

Fills in the controller's webhook path secrets in MANIFEST, keeping the ones in
the cluster's pod-migration-webhook-path Secret, and generating them for a
cluster that doesn't have it yet.

Options:
  --rotate WHICH     Give the eviction secret, the mutating secret, or both a
                     new value. Running controller replicas reload dynamically
                     (see docs/runbooks/webhook-path-secret-rotation.md).
  --context CONTEXT  kubectl context of the cluster (default: current context);
                     apply the output with the same context
  -h, --help         Show this help message

Environment:
  EVICTION_WEBHOOK_PATH_SECRET, MUTATING_WEBHOOK_PATH_SECRET
                     Set a secret that gets a new value (the cluster has no
                     Secret yet, or --rotate names it) instead of generating
                     it. Otherwise each must match the cluster's secret, or the
                     script fails.
EOF
  exit "$1"
}

ROTATE=""
KUBECTL=(kubectl --request-timeout=5s)
while [[ $# -gt 0 ]]; do
  case "$1" in
    --rotate)
      if [[ $# -lt 2 || -z "$2" ]]; then
        echo "ERROR: --rotate needs eviction, mutating or both" >&2
        exit 1
      fi
      ROTATE="$2"
      shift 2
      ;;
    --context)
      if [[ $# -lt 2 || -z "$2" ]]; then
        echo "ERROR: --context needs a kubectl context" >&2
        exit 1
      fi
      KUBECTL+=(--context "$2")
      shift 2
      ;;
    -h|--help)
      usage 0
      ;;
    *)
      echo "ERROR: unknown argument: $1" >&2
      usage 1
      ;;
  esac
done
case "${ROTATE}" in
  ""|eviction|mutating|both) ;;
  *)
    echo "ERROR: --rotate takes eviction, mutating or both" >&2
    exit 1
    ;;
esac

# rotating WHICH succeeds when --rotate names WHICH (eviction or mutating).
rotating() {
  [[ "${ROTATE}" == "both" || "${ROTATE}" == "$1" ]]
}

# valid SECRET succeeds for a secret that the controller and the API server
# accept: 32 to 128 lowercase letters, digits and '-', starting and ending
# with a letter or digit.
valid() {
  [[ "$1" =~ ^[a-z0-9][a-z0-9-]{30,126}[a-z0-9]$ ]]
}

# When keeping existing secrets, the cluster's Secret is required.
CLUSTER_HAS_SECRET=0
if ! rotating eviction || ! rotating mutating; then
  if ! found="$("${KUBECTL[@]}" -n "${NAMESPACE}" get secret "${SECRET_NAME}" --ignore-not-found -o name)"; then
    echo "ERROR: couldn't read the ${SECRET_NAME} Secret: check kubectl's context. For a cluster without the controller, --rotate both generates fresh values; on a running controller, restart it after applying (see docs/runbooks/webhook-path-secret-rotation.md)" >&2
    exit 1
  fi
  if [[ -n "${found}" ]]; then
    CLUSTER_HAS_SECRET=1
  else
    # Without the Secret, new secrets are only safe if no controller serves
    # secret paths yet, as on a new cluster or after a release without them.
    if ! paths="$("${KUBECTL[@]}" get validatingwebhookconfiguration validating-webhook-configuration --ignore-not-found -o "jsonpath={.webhooks[*].clientConfig.service.path}")"; then
      echo "ERROR: couldn't read validating-webhook-configuration: check kubectl's context" >&2
      exit 1
    fi
    for path in ${paths}; do
      if [[ "${path}" == /*/* ]] && valid "${path##*/}"; then
        echo "ERROR: the cluster has no ${SECRET_NAME} Secret in ${NAMESPACE}, but validating-webhook-configuration already calls the controller on a secret path, so a running controller may serve secrets that this script can't read. Restore the Secret, or pass --rotate both and restart the controller after applying the output." >&2
        exit 1
      fi
    done
  fi
else
  # Both secrets are rotating. If the cluster is reachable and already has the
  # Secret, running controller replicas will reload it dynamically.
  if found="$("${KUBECTL[@]}" -n "${NAMESPACE}" get secret "${SECRET_NAME}" --ignore-not-found -o name 2>/dev/null)" && [[ -n "${found}" ]]; then
    CLUSTER_HAS_SECRET=1
  fi
fi

# cluster_value WHICH prints the cluster's WHICH secret.
cluster_value() {
  local encoded
  encoded="$("${KUBECTL[@]}" -n "${NAMESPACE}" get secret "${SECRET_NAME}" -o "jsonpath={.data.$1}")" || return 1
  printf '%s' "${encoded}" | base64 --decode
}

# resolve WHICH VAR sets RESOLVED to the WHICH secret, and SOURCE to where it
# comes from; VAR is the environment variable that can set it.
resolve() {
  local which="$1" var="$2" current
  if ! rotating "${which}" && [[ "${CLUSTER_HAS_SECRET}" -eq 1 ]]; then
    if ! current="$(cluster_value "${which}")"; then
      echo "ERROR: couldn't read the ${which} key of the ${SECRET_NAME} Secret" >&2
      exit 1
    fi
    if ! valid "${current}"; then
      local other="mutating"
      if [[ "${which}" == "mutating" ]]; then other="eviction"; fi
      local other_val
      if ! rotating "${other}" && other_val="$(cluster_value "${other}" 2>/dev/null || true)" && ! valid "${other_val}"; then
        echo "ERROR: the ${SECRET_NAME} Secret has no valid ${which} or ${other} key: pass --rotate both to give them new values" >&2
        exit 1
      fi
      echo "ERROR: the ${SECRET_NAME} Secret has no valid ${which} key: pass --rotate ${which} to give it a new value" >&2
      exit 1
    fi
    if [[ -n "${!var+x}" && "${!var}" != "${current}" ]]; then
      echo "ERROR: ${var} differs from the cluster's ${which} webhook path secret: unset it to keep the cluster's, or pass --rotate ${which} to change it (see docs/runbooks/webhook-path-secret-rotation.md)" >&2
      exit 1
    fi
    RESOLVED="${current}"
    SOURCE="kept the cluster's"
    return
  fi
  if [[ -n "${!var+x}" ]]; then
    if ! valid "${!var}"; then
      echo "ERROR: ${var} must be 32 to 128 lowercase letters, digits and '-', starting and ending with a letter or digit (for example from 'openssl rand -hex 32')" >&2
      exit 1
    fi
    RESOLVED="${!var}"
    SOURCE="from ${var}"
    return
  fi
  RESOLVED="$(openssl rand -hex 32)"
  SOURCE="new"
}

resolve eviction EVICTION_WEBHOOK_PATH_SECRET
EVICTION_SECRET="${RESOLVED}"
EVICTION_SOURCE="${SOURCE}"
resolve mutating MUTATING_WEBHOOK_PATH_SECRET
MUTATING_SECRET="${RESOLVED}"
MUTATING_SOURCE="${SOURCE}"
if [[ "${EVICTION_SECRET}" == "${MUTATING_SECRET}" ]]; then
  echo "ERROR: the eviction and mutating webhook path secrets are the same; they must differ" >&2
  exit 1
fi

WORK="$(mktemp -d)"
trap 'rm -rf "${WORK}"' EXIT
cat >"${WORK}/in"
for placeholder in "${EVICTION_PLACEHOLDER}" "${MUTATING_PLACEHOLDER}"; do
  if ! grep -Fq -- "${placeholder}" "${WORK}/in"; then
    echo "ERROR: the manifest on stdin has no ${placeholder}: pass the release's controller-install.yaml or install.yaml, or controller/deploy.yaml" >&2
    exit 1
  fi
done
# The secrets reach awk through its environment, not its command line.
PM_EVICTION_SECRET="${EVICTION_SECRET}" PM_MUTATING_SECRET="${MUTATING_SECRET}" awk '{
  gsub(/<YOUR_EVICTION_WEBHOOK_PATH_SECRET>/, ENVIRON["PM_EVICTION_SECRET"])
  gsub(/<YOUR_MUTATING_WEBHOOK_PATH_SECRET>/, ENVIRON["PM_MUTATING_SECRET"])
  print
}' "${WORK}/in" >"${WORK}/out"
cat "${WORK}/out"
echo "Webhook path secrets: eviction ${EVICTION_SOURCE}, mutating ${MUTATING_SOURCE}." >&2
if [[ "${EVICTION_SOURCE}" != "kept the cluster's" || "${MUTATING_SOURCE}" != "kept the cluster's" ]]; then
  if [[ "${CLUSTER_HAS_SECRET}" -eq 1 ]]; then
    echo "Running controller replicas reload the Secret dynamically. Apply the Secret first, wait for replicas to reload, then apply the webhook configurations (see docs/runbooks/webhook-path-secret-rotation.md)." >&2
  else
    echo "If the controller is already running, restart it after applying the output: kubectl -n ${NAMESPACE} rollout restart deployment/pod-migration-controller" >&2
  fi
fi
