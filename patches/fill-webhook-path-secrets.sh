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

# Fills in the controller and CRIU engine webhook path secrets.
#
# Usage:
#   patches/fill-webhook-path-secrets.sh [--rotate eviction|mutating|criu|both|all] \
#     [--context CONTEXT] < MANIFEST > FILLED
#
# The controller serves each admission webhook only at its path followed by a
# secret: the eviction webhook has a secret of its own, and the mutating
# webhooks share the other. The CRIU engine serves /psengine-restore-inject only
# at its path followed by its secret. This reads a manifest that holds the
# <YOUR_EVICTION_WEBHOOK_PATH_SECRET>, <YOUR_MUTATING_WEBHOOK_PATH_SECRET>, or
# <YOUR_WEBHOOK_PATH_SECRET> placeholders (the release's controller-install.yaml,
# criu-engine-install.yaml, install.yaml, or deploy.yaml) on stdin, and writes
# it with the placeholders filled in:
#
#   - A secret that the cluster's pod-migration-webhook-path or
#     pod-migrate-psengine-webhook-path Secret already holds is kept, so that
#     applying the output leaves the paths that the running servers serve as
#     they are. The cluster is kubectl's current context, or CONTEXT.
#   - A secret that the cluster doesn't hold yet, or that --rotate names, gets
#     a new value from `openssl rand -hex 32`, or the value of
#     EVICTION_WEBHOOK_PATH_SECRET, MUTATING_WEBHOOK_PATH_SECRET, or
#     CRIU_WEBHOOK_PATH_SECRET when set. Otherwise, the variable must match the
#     cluster's secret.
#   - The secrets must all differ from each other.
#
# It never prints a secret or puts one on a command line, and writes nothing
# to stdout unless every check passes. The output holds the secrets: keep it
# out of version control and shared storage. When rotating secrets on a running
# cluster, the controller reloads them dynamically (see
# docs/runbooks/webhook-path-secret-rotation.md); after changing the CRIU engine's
# secret, restart the engine.

set -euo pipefail

readonly NAMESPACE="pod-migration-system"
readonly SECRET_NAME="pod-migration-webhook-path"
readonly CRIU_NAMESPACE="pod-migration-criu-system"
readonly CRIU_SECRET_NAME="pod-migrate-psengine-webhook-path"
readonly EVICTION_PLACEHOLDER="<YOUR_EVICTION_WEBHOOK_PATH_SECRET>"
readonly MUTATING_PLACEHOLDER="<YOUR_MUTATING_WEBHOOK_PATH_SECRET>"
readonly CRIU_PLACEHOLDER="<YOUR_WEBHOOK_PATH_SECRET>"

usage() {
  cat >&2 <<'EOF'
Usage: patches/fill-webhook-path-secrets.sh [--rotate eviction|mutating|criu|both|all]
         [--context CONTEXT] < MANIFEST > FILLED

Fills in the webhook path secrets in MANIFEST, keeping the ones in the
cluster's pod-migration-webhook-path and pod-migrate-psengine-webhook-path
Secrets, and generating them for a cluster that doesn't have them yet.

Options:
  --rotate WHICH     Give the eviction secret, the mutating secret, the CRIU
                     engine secret, both controller secrets, or all secrets a
                     new value. With both or all, the respective cluster Secrets
                     aren't read. Running controller replicas reload dynamically
                     (see docs/runbooks/webhook-path-secret-rotation.md); restart
                     the CRIU engine after applying its new secret.
  --context CONTEXT  kubectl context of the cluster (default: current context);
                     apply the output with the same context
  -h, --help         Show this help message

Environment:
  EVICTION_WEBHOOK_PATH_SECRET, MUTATING_WEBHOOK_PATH_SECRET, CRIU_WEBHOOK_PATH_SECRET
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
        echo "ERROR: --rotate needs eviction, mutating, criu, both or all" >&2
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
  ""|eviction|mutating|criu|both|all) ;;
  *)
    echo "ERROR: --rotate takes eviction, mutating, criu, both or all" >&2
    exit 1
    ;;
esac

# rotating WHICH succeeds when --rotate names WHICH.
rotating() {
  case "$1" in
    eviction|mutating)
      [[ "${ROTATE}" == "all" || "${ROTATE}" == "both" || "${ROTATE}" == "$1" ]]
      ;;
    criu)
      [[ "${ROTATE}" == "all" || "${ROTATE}" == "criu" ]]
      ;;
  esac
}

# valid SECRET succeeds for a secret that the server and the API server
# accept: 32 to 128 lowercase letters, digits and '-', starting and ending
# with a letter or digit.
valid() {
  [[ "$1" =~ ^[a-z0-9][a-z0-9-]{30,126}[a-z0-9]$ ]]
}

WORK="$(mktemp -d)"
trap 'rm -rf "${WORK}"' EXIT
cat >"${WORK}/in"

HAS_EVICTION=0
HAS_MUTATING=0
HAS_CRIU=0
if grep -Fq -- "${EVICTION_PLACEHOLDER}" "${WORK}/in"; then HAS_EVICTION=1; fi
if grep -Fq -- "${MUTATING_PLACEHOLDER}" "${WORK}/in"; then HAS_MUTATING=1; fi
if grep -Fq -- "${CRIU_PLACEHOLDER}" "${WORK}/in"; then HAS_CRIU=1; fi

if [[ "${HAS_EVICTION}" -eq 0 && "${HAS_MUTATING}" -eq 0 && "${HAS_CRIU}" -eq 0 ]]; then
  echo "ERROR: the manifest on stdin has no webhook path placeholders (<YOUR_EVICTION_WEBHOOK_PATH_SECRET>, <YOUR_MUTATING_WEBHOOK_PATH_SECRET>, or <YOUR_WEBHOOK_PATH_SECRET>): pass the release's controller-install.yaml, criu-engine-install.yaml, install.yaml, or deploy.yaml" >&2
  exit 1
fi

if [[ "${HAS_EVICTION}" -ne "${HAS_MUTATING}" ]]; then
  echo "ERROR: the manifest on stdin must have both <YOUR_EVICTION_WEBHOOK_PATH_SECRET> and <YOUR_MUTATING_WEBHOOK_PATH_SECRET>" >&2
  exit 1
fi

if [[ "${ROTATE}" =~ ^(eviction|mutating|both)$ ]] && [[ "${HAS_EVICTION}" -eq 0 ]]; then
  echo "ERROR: --rotate ${ROTATE} was requested, but the manifest on stdin has no controller webhook path placeholders" >&2
  exit 1
fi
if [[ "${ROTATE}" == "criu" ]] && [[ "${HAS_CRIU}" -eq 0 ]]; then
  echo "ERROR: --rotate criu was requested, but the manifest on stdin has no CRIU webhook path placeholder (<YOUR_WEBHOOK_PATH_SECRET>)" >&2
  exit 1
fi

EVICTION_SECRET=""
EVICTION_SOURCE=""
MUTATING_SECRET=""
MUTATING_SOURCE=""
CRIU_SECRET=""
CRIU_SOURCE=""

# cluster_value WHICH prints the cluster's WHICH secret.
cluster_value() {
  local encoded
  encoded="$("${KUBECTL[@]}" -n "${NAMESPACE}" get secret "${SECRET_NAME}" -o "jsonpath={.data.$1}")" || return 1
  printf '%s' "${encoded}" | base64 --decode
}

# Resolve controller secrets if present in the manifest.
if [[ "${HAS_EVICTION}" -eq 1 ]]; then
  CLUSTER_HAS_SECRET=0
  if ! rotating eviction || ! rotating mutating; then
    if ! found="$("${KUBECTL[@]}" -n "${NAMESPACE}" get secret "${SECRET_NAME}" --ignore-not-found -o name)"; then
      echo "ERROR: couldn't read the ${SECRET_NAME} Secret: check kubectl's context. For a cluster without the controller, --rotate both gives both secrets new values without reading it; on a running controller, restart it after applying (see docs/runbooks/webhook-path-secret-rotation.md)" >&2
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

  resolve_ctrl() {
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

  resolve_ctrl eviction EVICTION_WEBHOOK_PATH_SECRET
  EVICTION_SECRET="${RESOLVED}"
  EVICTION_SOURCE="${SOURCE}"
  resolve_ctrl mutating MUTATING_WEBHOOK_PATH_SECRET
  MUTATING_SECRET="${RESOLVED}"
  MUTATING_SOURCE="${SOURCE}"
  if [[ "${EVICTION_SECRET}" == "${MUTATING_SECRET}" ]]; then
    echo "ERROR: the eviction and mutating webhook path secrets are the same; they must differ" >&2
    exit 1
  fi
fi

# Resolve CRIU secret if present in the manifest.
if [[ "${HAS_CRIU}" -eq 1 ]]; then
  CLUSTER_HAS_CRIU_SECRET=0
  if ! rotating criu; then
    if ! found_criu="$("${KUBECTL[@]}" -n "${CRIU_NAMESPACE}" get secret "${CRIU_SECRET_NAME}" --ignore-not-found -o name)"; then
      echo "ERROR: couldn't read the ${CRIU_SECRET_NAME} Secret: check kubectl's context. For a cluster without the CRIU engine, --rotate criu gives the secret a new value without reading it; on a running engine, restart it after applying." >&2
      exit 1
    fi
    if [[ -n "${found_criu}" ]]; then
      CLUSTER_HAS_CRIU_SECRET=1
    else
      if ! paths="$("${KUBECTL[@]}" get mutatingwebhookconfiguration pod-migrate-psengine-restore-inject --ignore-not-found -o "jsonpath={.webhooks[*].clientConfig.service.path}")"; then
        echo "ERROR: couldn't read mutatingwebhookconfiguration pod-migrate-psengine-restore-inject: check kubectl's context" >&2
        exit 1
      fi
      for path in ${paths}; do
        if [[ "${path}" == /*/* ]] && valid "${path##*/}"; then
          echo "ERROR: the cluster has no ${CRIU_SECRET_NAME} Secret in ${CRIU_NAMESPACE}, but pod-migrate-psengine-restore-inject already calls the engine on a secret path, so a running engine may serve secrets that this script can't read. Restore the Secret, or pass --rotate criu and restart the engine after applying the output." >&2
          exit 1
        fi
      done
    fi
  fi

  if ! rotating criu && [[ "${CLUSTER_HAS_CRIU_SECRET}" -eq 1 ]]; then
    if ! encoded="$("${KUBECTL[@]}" -n "${CRIU_NAMESPACE}" get secret "${CRIU_SECRET_NAME}" -o "jsonpath={.data.secret}")"; then
      echo "ERROR: couldn't read the secret key of the ${CRIU_SECRET_NAME} Secret" >&2
      exit 1
    fi
    current="$(printf '%s' "${encoded}" | base64 --decode)"
    if ! valid "${current}"; then
      echo "ERROR: the ${CRIU_SECRET_NAME} Secret has no valid secret key: pass --rotate criu to give it a new value" >&2
      exit 1
    fi
    if [[ -n "${CRIU_WEBHOOK_PATH_SECRET+x}" && "${CRIU_WEBHOOK_PATH_SECRET}" != "${current}" ]]; then
      echo "ERROR: CRIU_WEBHOOK_PATH_SECRET differs from the cluster's CRIU webhook path secret: unset it to keep the cluster's, or pass --rotate criu to change it" >&2
      exit 1
    fi
    CRIU_SECRET="${current}"
    CRIU_SOURCE="kept the cluster's"
  elif [[ -n "${CRIU_WEBHOOK_PATH_SECRET+x}" ]]; then
    if ! valid "${CRIU_WEBHOOK_PATH_SECRET}"; then
      echo "ERROR: CRIU_WEBHOOK_PATH_SECRET must be 32 to 128 lowercase letters, digits and '-', starting and ending with a letter or digit (for example from 'openssl rand -hex 32')" >&2
      exit 1
    fi
    CRIU_SECRET="${CRIU_WEBHOOK_PATH_SECRET}"
    CRIU_SOURCE="from CRIU_WEBHOOK_PATH_SECRET"
  else
    CRIU_SECRET="$(openssl rand -hex 32)"
    CRIU_SOURCE="new"
  fi

  # Refuse a CRIU secret equal to the controller's eviction or mutating secret.
  COMPARE_EVICTION="${EVICTION_SECRET}"
  COMPARE_MUTATING="${MUTATING_SECRET}"
  if [[ -z "${COMPARE_EVICTION}" ]]; then
    if [[ -n "${EVICTION_WEBHOOK_PATH_SECRET+x}" ]]; then
      COMPARE_EVICTION="${EVICTION_WEBHOOK_PATH_SECRET}"
    else
      COMPARE_EVICTION="$(cluster_value eviction 2>/dev/null || true)"
    fi
  fi
  if [[ -z "${COMPARE_MUTATING}" ]]; then
    if [[ -n "${MUTATING_WEBHOOK_PATH_SECRET+x}" ]]; then
      COMPARE_MUTATING="${MUTATING_WEBHOOK_PATH_SECRET}"
    else
      COMPARE_MUTATING="$(cluster_value mutating 2>/dev/null || true)"
    fi
  fi
  if [[ -n "${COMPARE_EVICTION}" && "${CRIU_SECRET}" == "${COMPARE_EVICTION}" ]]; then
    echo "ERROR: the CRIU webhook path secret is equal to the controller's eviction webhook path secret; they must differ" >&2
    exit 1
  fi
  if [[ -n "${COMPARE_MUTATING}" && "${CRIU_SECRET}" == "${COMPARE_MUTATING}" ]]; then
    echo "ERROR: the CRIU webhook path secret is equal to the controller's mutating webhook path secret; they must differ" >&2
    exit 1
  fi
fi

# The secrets reach awk through its environment, not its command line.
PM_EVICTION_SECRET="${EVICTION_SECRET}" PM_MUTATING_SECRET="${MUTATING_SECRET}" PM_CRIU_SECRET="${CRIU_SECRET}" awk '{
  if (ENVIRON["PM_EVICTION_SECRET"] != "") {
    gsub(/<YOUR_EVICTION_WEBHOOK_PATH_SECRET>/, ENVIRON["PM_EVICTION_SECRET"])
  }
  if (ENVIRON["PM_MUTATING_SECRET"] != "") {
    gsub(/<YOUR_MUTATING_WEBHOOK_PATH_SECRET>/, ENVIRON["PM_MUTATING_SECRET"])
  }
  if (ENVIRON["PM_CRIU_SECRET"] != "") {
    gsub(/<YOUR_WEBHOOK_PATH_SECRET>/, ENVIRON["PM_CRIU_SECRET"])
  }
  print
}' "${WORK}/in" >"${WORK}/out"

cat "${WORK}/out"

# Stderr reporting:
summary=""
if [[ "${HAS_EVICTION}" -eq 1 ]]; then
  summary="eviction ${EVICTION_SOURCE}, mutating ${MUTATING_SOURCE}"
fi
if [[ "${HAS_CRIU}" -eq 1 ]]; then
  if [[ -n "${summary}" ]]; then
    summary="${summary}; CRIU ${CRIU_SOURCE}"
  else
    summary="CRIU ${CRIU_SOURCE}"
  fi
fi
echo "Webhook path secrets: ${summary}." >&2

if [[ "${HAS_EVICTION}" -eq 1 && ("${EVICTION_SOURCE}" != "kept the cluster's" || "${MUTATING_SOURCE}" != "kept the cluster's") ]]; then
  if [[ "${CLUSTER_HAS_SECRET}" -eq 1 ]]; then
    echo "Running controller replicas reload the Secret dynamically. Apply the Secret first, wait for replicas to reload, then apply the webhook configurations (see docs/runbooks/webhook-path-secret-rotation.md)." >&2
  else
    echo "If the controller is already running, restart it after applying the output: kubectl -n ${NAMESPACE} rollout restart deployment/pod-migration-controller" >&2
  fi
fi
if [[ "${HAS_CRIU}" -eq 1 && "${CRIU_SOURCE}" != "kept the cluster's" ]]; then
  echo "If the CRIU engine is already running, restart it after applying the output: kubectl -n ${CRIU_NAMESPACE} rollout restart deployment/pod-migrate-psengine" >&2
fi
