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
# Deterministically renders version- and optionally digest-pinned Kubernetes
# install manifests for pod-migration releases, along with SHA-256 checksums.
#
# Produces in --output-dir:
#   controller-install.yaml       Controller CRDs + controller deployment manifest
#   controller-install.yaml.sha256
#   criu-engine-install.yaml      CRIU engine CRDs + CRIU engine/agent manifest
#   criu-engine-install.yaml.sha256
#   install.yaml                  Combined controller + CRIU engine manifest
#   install.yaml.sha256
#
# Usage:
#   tools/release/render_manifests.sh --version <tag> [--registry <registry>] \
#     [--digests-file <file>] [--output-dir <dir>]
#   EVICTION_WEBHOOK_PATH_SECRET=<secret> MUTATING_WEBHOOK_PATH_SECRET=<secret> \
#     CRIU_WEBHOOK_PATH_SECRET=<secret> \
#     tools/release/render_manifests.sh --version <tag> --webhook-path-secrets-from-env [...]
#
# Without --webhook-path-secrets-from-env, controller-install.yaml, criu-engine-install.yaml
# and install.yaml keep their <YOUR_EVICTION_WEBHOOK_PATH_SECRET>,
# <YOUR_MUTATING_WEBHOOK_PATH_SECRET>, and <YOUR_WEBHOOK_PATH_SECRET> placeholders,
# which operators fill in at install time with patches/fill-webhook-path-secrets.sh
# and the CRIU install steps; release builds must keep them. The secrets are read
# from the environment, and only when asked for, so that they stay out of process
# listings and shell history and never reach a release by accident.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

# Load canonical registry coordinates and image names.
# shellcheck source=tools/release/images.env
source "${SCRIPT_DIR}/images.env"

CANONICAL_SOURCE_REGISTRY="ghcr.io/gke-labs"
TARGET_VERSION=""
TARGET_REGISTRY="${CANONICAL_SOURCE_REGISTRY}"
DIGESTS_FILE=""
OUTPUT_DIR="${REPO_ROOT}/dist"
SOURCE_ROOT="${REPO_ROOT}"
WORKLOAD_POOL="<YOUR_WORKLOAD_POOL>"
IDENTITY_PROVIDER="<YOUR_IDENTITY_PROVIDER>"
WORKLOAD_POOL_SET=0
IDENTITY_PROVIDER_SET=0
WEBHOOK_PATH_SECRETS_FROM_ENV=0

usage() {
  local code="${1:-0}"
  cat <<EOF
Usage: $(basename "$0") --version <tag> [OPTIONS]

Deterministically renders version- and digest-pinned install manifests for
pod-migration (controller + CRIU snapshot engine) with SHA-256 checksums.

Options:
  --version TAG                 Required SemVer release tag (e.g. v0.1.0-alpha)
  --registry REGISTRY           Target container registry prefix (default: ${CANONICAL_SOURCE_REGISTRY})
  --digests-file FILE           Optional file mapping all 4 release images to @sha256:... digests
  --output-dir DIR              Output directory for rendered manifests (default: ./dist)
  --workload-pool POOL          Optional GKE Workload Identity pool for CRIU agent (requires --identity-provider)
  --identity-provider PROVIDER  Optional GKE identity provider for CRIU agent (requires --workload-pool)
  --source-root DIR             Repository root containing source manifests (default: repo root)
  --webhook-path-secrets-from-env
                                Render the EVICTION_WEBHOOK_PATH_SECRET and MUTATING_WEBHOOK_PATH_SECRET
                                environment variables (two different values, each 32 to 128 lowercase
                                letters, digits and '-', e.g. from 'openssl rand -hex 32') in place of
                                <YOUR_EVICTION_WEBHOOK_PATH_SECRET> and <YOUR_MUTATING_WEBHOOK_PATH_SECRET>.
                                Never for release builds.
  -h, --help                    Show this help message
EOF
  exit "${code}"
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --version)
      [[ $# -ge 2 ]] || { echo "ERROR: --version requires an argument" >&2; exit 1; }
      TARGET_VERSION="$2"
      shift 2
      ;;
    --registry)
      [[ $# -ge 2 ]] || { echo "ERROR: --registry requires an argument" >&2; exit 1; }
      TARGET_REGISTRY="$2"
      shift 2
      ;;
    --digests-file)
      [[ $# -ge 2 ]] || { echo "ERROR: --digests-file requires an argument" >&2; exit 1; }
      DIGESTS_FILE="$2"
      shift 2
      ;;
    --output-dir)
      [[ $# -ge 2 ]] || { echo "ERROR: --output-dir requires an argument" >&2; exit 1; }
      OUTPUT_DIR="$2"
      shift 2
      ;;
    --workload-pool)
      [[ $# -ge 2 ]] || { echo "ERROR: --workload-pool requires an argument" >&2; exit 1; }
      WORKLOAD_POOL="$2"
      WORKLOAD_POOL_SET=1
      shift 2
      ;;
    --identity-provider)
      [[ $# -ge 2 ]] || { echo "ERROR: --identity-provider requires an argument" >&2; exit 1; }
      IDENTITY_PROVIDER="$2"
      IDENTITY_PROVIDER_SET=1
      shift 2
      ;;
    --source-root)
      [[ $# -ge 2 ]] || { echo "ERROR: --source-root requires an argument" >&2; exit 1; }
      SOURCE_ROOT="$2"
      shift 2
      ;;
    --webhook-path-secrets-from-env)
      WEBHOOK_PATH_SECRETS_FROM_ENV=1
      shift
      ;;
    -h|--help)
      usage 0
      ;;
    *)
      echo "ERROR: unknown option: $1" >&2
      usage 1
      ;;
  esac
done

if [[ -z "${TARGET_VERSION}" ]]; then
  echo "ERROR: --version is required" >&2
  usage 1
fi

if [[ ! "${TARGET_VERSION}" =~ ${IMAGE_TAG_REGEX} ]]; then
  echo "ERROR: --version '${TARGET_VERSION}' does not match required SemVer format (${IMAGE_TAG_REGEX})" >&2
  exit 1
fi

TARGET_REGISTRY="${TARGET_REGISTRY%/}"
if [[ -z "${TARGET_REGISTRY}" ]]; then
  echo "ERROR: --registry must not be empty" >&2
  exit 1
fi
if [[ ! "${TARGET_REGISTRY}" =~ ^[A-Za-z0-9._-]+(:[0-9]+)?(/[A-Za-z0-9._-]+)*$ ]] || \
   [[ "${TARGET_REGISTRY%%/*}" != *.* && "${TARGET_REGISTRY%%/*}" != *:* ]]; then
  echo "ERROR: --registry '${TARGET_REGISTRY}' must be a valid registry host/prefix (e.g. ghcr.io/gke-labs)" >&2
  exit 1
fi

if [[ "${WORKLOAD_POOL_SET}" -ne "${IDENTITY_PROVIDER_SET}" ]]; then
  echo "ERROR: --workload-pool and --identity-provider must be provided together" >&2
  exit 1
fi
if [[ "${WORKLOAD_POOL_SET}" -eq 1 ]]; then
  if [[ -z "${WORKLOAD_POOL//[[:space:]]/}" ]] || [[ "${WORKLOAD_POOL}" == *"<"* || "${WORKLOAD_POOL}" == *">"* ]]; then
    echo "ERROR: --workload-pool must be a non-empty value without '<' or '>'" >&2
    exit 1
  fi
  if [[ -z "${IDENTITY_PROVIDER//[[:space:]]/}" ]] || [[ "${IDENTITY_PROVIDER}" == *"<"* || "${IDENTITY_PROVIDER}" == *">"* ]]; then
    echo "ERROR: --identity-provider must be a non-empty value without '<' or '>'" >&2
    exit 1
  fi
fi

# The controller and CRIU engine only serve webhooks at paths that end with these
# secrets, and the API server only accepts DNS-1123 path segments. Never echo them.
WEBHOOK_PATH_SECRETS_SET=0
if [[ "${WEBHOOK_PATH_SECRETS_FROM_ENV}" -eq 1 ]]; then
  for var in EVICTION_WEBHOOK_PATH_SECRET MUTATING_WEBHOOK_PATH_SECRET CRIU_WEBHOOK_PATH_SECRET; do
    if [[ -z "${!var+x}" ]]; then
      echo "ERROR: --webhook-path-secrets-from-env needs the ${var} environment variable" >&2
      exit 1
    fi
    if [[ ! "${!var}" =~ ^[a-z0-9][a-z0-9-]{30,126}[a-z0-9]$ ]]; then
      echo "ERROR: ${var} must be 32 to 128 lowercase letters, digits and '-', starting and ending with a letter or digit (for example from 'openssl rand -hex 32')" >&2
      exit 1
    fi
  done
  if [[ "${EVICTION_WEBHOOK_PATH_SECRET}" == "${MUTATING_WEBHOOK_PATH_SECRET}" || \
        "${EVICTION_WEBHOOK_PATH_SECRET}" == "${CRIU_WEBHOOK_PATH_SECRET}" || \
        "${MUTATING_WEBHOOK_PATH_SECRET}" == "${CRIU_WEBHOOK_PATH_SECRET}" ]]; then
    echo "ERROR: EVICTION_WEBHOOK_PATH_SECRET, MUTATING_WEBHOOK_PATH_SECRET, and CRIU_WEBHOOK_PATH_SECRET must all differ" >&2
    exit 1
  fi
  WEBHOOK_PATH_SECRETS_SET=1
  export EVICTION_WEBHOOK_PATH_SECRET MUTATING_WEBHOOK_PATH_SECRET CRIU_WEBHOOK_PATH_SECRET
else
  for var in EVICTION_WEBHOOK_PATH_SECRET MUTATING_WEBHOOK_PATH_SECRET CRIU_WEBHOOK_PATH_SECRET; do
    if [[ -n "${!var+x}" ]]; then
      echo "NOTE: ignoring ${var} without --webhook-path-secrets-from-env; the manifests keep its placeholder" >&2
      unset "${var}"
    fi
  done
fi

if [[ -n "${DIGESTS_FILE}" && ! -f "${DIGESTS_FILE}" ]]; then
  echo "ERROR: --digests-file not found: ${DIGESTS_FILE}" >&2
  exit 1
fi

CTRL_CRD_DIR="${SOURCE_ROOT}/controller/config/crd/bases"
CTRL_DEPLOY_FILE="${SOURCE_ROOT}/controller/deploy.yaml"
CRIU_CRDS_FILE="${SOURCE_ROOT}/engines/criu/deploy/crds.yaml"
CRIU_DEPLOY_FILE="${SOURCE_ROOT}/engines/criu/deploy/deploy.yaml"

for req_path in "${CTRL_CRD_DIR}" "${CTRL_DEPLOY_FILE}" "${CRIU_CRDS_FILE}" "${CRIU_DEPLOY_FILE}"; do
  if [[ ! -e "${req_path}" ]]; then
    echo "ERROR: required source manifest path not found: ${req_path}" >&2
    exit 1
  fi
done

declare -A IMAGE_DIGESTS=()

if [[ -n "${DIGESTS_FILE}" ]]; then
  while IFS= read -r raw_line || [[ -n "${raw_line}" ]]; do
    # Strip leading/trailing whitespace and comments.
    line="${raw_line%%#*}"
    line="$(printf '%s' "${line}" | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//')"
    [[ -z "${line}" ]] && continue

    img_key=""
    digest_val=""
    if [[ "${line}" == *"="* ]]; then
      img_key="${line%%=*}"
      digest_val="${line#*=}"
    elif [[ "${line}" =~ ^([^[:space:]]+)[[:space:]]+([^[:space:]]+)$ ]]; then
      img_key="${BASH_REMATCH[1]}"
      digest_val="${BASH_REMATCH[2]}"
    elif [[ "${line}" == *"@sha256:"* ]]; then
      img_key="${line%%@sha256:*}"
      digest_val="sha256:${line#*@sha256:}"
    else
      echo "ERROR: unrecognized line in digests file '${DIGESTS_FILE}': ${raw_line}" >&2
      exit 1
    fi

    img_key="$(printf '%s' "${img_key}" | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//')"
    digest_val="$(printf '%s' "${digest_val}" | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//')"
    # Normalize full image reference (e.g. ghcr.io/gke-labs/pod-migration-controller:v0.1.0) to base image name.
    img_key="${img_key##*/}"
    img_key="${img_key%%:*}"
    # Normalize optional leading '@'.
    digest_val="${digest_val#@}"

    if [[ ! "${digest_val}" =~ ^sha256:[0-9a-f]{64}$ ]]; then
      echo "ERROR: invalid sha256 digest for '${img_key}': '${digest_val}'" >&2
      exit 1
    fi

    IMAGE_DIGESTS["${img_key}"]="@${digest_val}"
  done < "${DIGESTS_FILE}"

  for img_name in \
    "${CONTROLLER_IMAGE_NAME}" \
    "${CRIU_ENGINE_IMAGE_NAME}" \
    "${CRIU_AGENT_IMAGE_NAME}" \
    "${CRIU_HOLDER_IMAGE_NAME}"; do
    if [[ -z "${IMAGE_DIGESTS[${img_name}]:-}" ]]; then
      echo "ERROR: digests file '${DIGESTS_FILE}' is missing required digest for '${img_name}'" >&2
      exit 1
    fi
  done
fi

CTRL_REF="${TARGET_REGISTRY}/${CONTROLLER_IMAGE_NAME}:${TARGET_VERSION}${IMAGE_DIGESTS[${CONTROLLER_IMAGE_NAME}]:-}"
ENGINE_REF="${TARGET_REGISTRY}/${CRIU_ENGINE_IMAGE_NAME}:${TARGET_VERSION}${IMAGE_DIGESTS[${CRIU_ENGINE_IMAGE_NAME}]:-}"
AGENT_REF="${TARGET_REGISTRY}/${CRIU_AGENT_IMAGE_NAME}:${TARGET_VERSION}${IMAGE_DIGESTS[${CRIU_AGENT_IMAGE_NAME}]:-}"
HOLDER_REF="${TARGET_REGISTRY}/${CRIU_HOLDER_IMAGE_NAME}:${TARGET_VERSION}${IMAGE_DIGESTS[${CRIU_HOLDER_IMAGE_NAME}]:-}"

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/render-manifests.XXXXXX")"
trap 'rm -rf "${TMP_DIR}"' EXIT

render_yaml_bundle() {
  local out_file="$1"
  shift
  python3 - \
    "${out_file}" \
    "<YOUR_CONTROLLER_IMAGE>" "${CTRL_REF}" \
    "<YOUR_CRIU_ENGINE_IMAGE>" "${ENGINE_REF}" \
    "<YOUR_CRIU_AGENT_IMAGE>" "${AGENT_REF}" \
    "<YOUR_CRIU_HOLDER_IMAGE>" "${HOLDER_REF}" \
    "${WORKLOAD_POOL}" "${IDENTITY_PROVIDER}" \
    "${WORKLOAD_POOL_SET}" \
    "${WEBHOOK_PATH_SECRETS_SET}" \
    "$@" <<'PY'
import os
import sys

out_file = sys.argv[1]
replacements = [
    (sys.argv[2], sys.argv[3]),
    (sys.argv[4], sys.argv[5]),
    (sys.argv[6], sys.argv[7]),
    (sys.argv[8], sys.argv[9]),
]
workload_pool = sys.argv[10]
identity_provider = sys.argv[11]
wi_set = sys.argv[12] == "1"
secrets_set = sys.argv[13] == "1"
eviction_secret = os.environ["EVICTION_WEBHOOK_PATH_SECRET"] if secrets_set else None
mutating_secret = os.environ["MUTATING_WEBHOOK_PATH_SECRET"] if secrets_set else None
criu_secret = os.environ["CRIU_WEBHOOK_PATH_SECRET"] if secrets_set else None
inputs = sys.argv[14:]

criu_comment_old = (
    "# Replace <YOUR_CRIU_ENGINE_IMAGE>, <YOUR_CRIU_AGENT_IMAGE>,\n"
    "# <YOUR_CRIU_HOLDER_IMAGE>, <YOUR_WORKLOAD_POOL> and <YOUR_IDENTITY_PROVIDER>\n"
    "# before applying (see engines/criu/README.md)."
)
criu_comment_new = (
    "# Release images are pinned below. See engines/criu/README.md before applying."
    if wi_set
    else "# Replace <YOUR_WORKLOAD_POOL> and <YOUR_IDENTITY_PROVIDER> before applying\n"
         "# (see engines/criu/README.md)."
)

parts = []
for path in inputs:
    with open(path, "r", encoding="utf-8") as f:
        text = f.read()
    text = text.replace(criu_comment_old, criu_comment_new)
    for placeholder, target_ref in replacements:
        text = text.replace(placeholder, target_ref)
    if wi_set:
        text = text.replace("<YOUR_WORKLOAD_POOL>", workload_pool)
        text = text.replace("<YOUR_IDENTITY_PROVIDER>", identity_provider)
    if secrets_set:
        text = text.replace("<YOUR_EVICTION_WEBHOOK_PATH_SECRET>", eviction_secret)
        text = text.replace("<YOUR_MUTATING_WEBHOOK_PATH_SECRET>", mutating_secret)
        text = text.replace("<YOUR_WEBHOOK_PATH_SECRET>", criu_secret)

    stripped = text.strip("\n")
    if stripped.startswith("---\n"):
        stripped = stripped[4:].lstrip("\n")
    if stripped:
        parts.append(stripped)

with open(out_file, "w", encoding="utf-8") as out:
    out.write("\n---\n".join(parts) + "\n")
PY
}

validate_yaml_file() {
  local file="$1"
  if python3 -c "import yaml" >/dev/null 2>&1; then
    python3 - "${file}" <<'PY'
import sys
import yaml

path = sys.argv[1]
count = 0
with open(path, "r", encoding="utf-8") as f:
    for idx, doc in enumerate(yaml.safe_load_all(f), start=1):
        if doc is None:
            continue
        if not isinstance(doc, dict):
            sys.exit(f"ERROR: {path} document #{idx} is not a YAML mapping")
        if "apiVersion" not in doc or "kind" not in doc:
            sys.exit(f"ERROR: {path} document #{idx} missing apiVersion or kind")
        count += 1
if count == 0:
    sys.exit(f"ERROR: {path} contains no YAML documents")
PY
  elif command -v kubectl >/dev/null 2>&1; then
    local vdir
    vdir="$(mktemp -d "${TMP_DIR}/yaml-check.XXXXXX")"
    cp "${file}" "${vdir}/manifest.yaml"
    cat > "${vdir}/kustomization.yaml" <<'EOF'
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - manifest.yaml
EOF
    if ! kubectl kustomize "${vdir}" >/dev/null; then
      echo "ERROR: YAML validation failed via kubectl kustomize for ${file}" >&2
      return 1
    fi
  elif command -v kustomize >/dev/null 2>&1; then
    local vdir
    vdir="$(mktemp -d "${TMP_DIR}/yaml-check.XXXXXX")"
    cp "${file}" "${vdir}/manifest.yaml"
    cat > "${vdir}/kustomization.yaml" <<'EOF'
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - manifest.yaml
EOF
    if ! kustomize build "${vdir}" >/dev/null; then
      echo "ERROR: YAML validation failed via kustomize for ${file}" >&2
      return 1
    fi
  else
    echo "ERROR: no YAML validator available (requires python3 PyYAML, kubectl, or kustomize)" >&2
    return 1
  fi
}

assert_rendered_manifest() {
  local file="$1"
  local allow_wi_placeholders="$2"
  local allow_secret_placeholder="$3"
  shift 3
  local expected_refs=("$@")

  local disallowed_placeholders
  disallowed_placeholders="$(python3 - "${file}" "${allow_wi_placeholders}" "${allow_secret_placeholder}" <<'PY'
import re
import sys

path, allow_wi, allow_secret = sys.argv[1], sys.argv[2] == "1", sys.argv[3] == "1"
allowed = {"<YOUR_WORKLOAD_POOL>", "<YOUR_IDENTITY_PROVIDER>"} if allow_wi else set()
if allow_secret:
    allowed.update({"<YOUR_EVICTION_WEBHOOK_PATH_SECRET>", "<YOUR_MUTATING_WEBHOOK_PATH_SECRET>", "<YOUR_WEBHOOK_PATH_SECRET>"})

bad = []
with open(path, "r", encoding="utf-8") as f:
    for lineno, line in enumerate(f, start=1):
        matches = list(re.finditer(r"<YOUR_[^>\s]*>", line))
        if line.count("<YOUR_") != len(matches):
            bad.append(f"{lineno}:unclosed: {line.rstrip()}")
        for m in matches:
            tok = m.group(0)
            if tok not in allowed:
                bad.append(f"{lineno}:{tok}: {line.rstrip()}")

if bad:
    print("\n".join(bad))
    sys.exit(1)
PY
  )" || {
    echo "${disallowed_placeholders}" >&2
    echo "ERROR: rendered manifest '${file}' still contains disallowed <YOUR_ placeholder(s)" >&2
    return 1
  }

  if grep -En '(^|[[:space:]=-])[^[:space:]]+:latest([[:space:]]|$|@)' "${file}" >&2; then
    echo "ERROR: rendered manifest '${file}' contains unpinned :latest image tag(s)" >&2
    return 1
  fi

  local ref
  for ref in "${expected_refs[@]}"; do
    if ! grep -Fq -- "${ref}" "${file}"; then
      echo "ERROR: rendered manifest '${file}' is missing expected image reference '${ref}'" >&2
      return 1
    fi
  done

  validate_yaml_file "${file}"
}

mapfile -t CTRL_CRD_FILES < <(LC_ALL=C find "${CTRL_CRD_DIR}" -maxdepth 1 -type f -name '*.yaml' | LC_ALL=C sort)
if [[ ${#CTRL_CRD_FILES[@]} -eq 0 ]]; then
  echo "ERROR: no controller CRD YAML files found in ${CTRL_CRD_DIR}" >&2
  exit 1
fi

STAGE_DIR="${TMP_DIR}/stage"
mkdir -p "${STAGE_DIR}"

render_yaml_bundle "${STAGE_DIR}/controller-install.yaml" \
  "${CTRL_CRD_FILES[@]}" \
  "${CTRL_DEPLOY_FILE}"

render_yaml_bundle "${STAGE_DIR}/criu-engine-install.yaml" \
  "${CRIU_CRDS_FILE}" \
  "${CRIU_DEPLOY_FILE}"

render_yaml_bundle "${STAGE_DIR}/install.yaml" \
  "${CTRL_CRD_FILES[@]}" \
  "${CTRL_DEPLOY_FILE}" \
  "${CRIU_CRDS_FILE}" \
  "${CRIU_DEPLOY_FILE}"

ALLOW_WI_IN_RENDERED=0
if [[ "${WORKLOAD_POOL_SET}" -eq 0 ]]; then
  ALLOW_WI_IN_RENDERED=1
fi
ALLOW_SECRET_IN_RENDERED=0
if [[ "${WEBHOOK_PATH_SECRETS_SET}" -eq 0 ]]; then
  ALLOW_SECRET_IN_RENDERED=1
fi

# Strict post-render assertions before publishing to --output-dir.
assert_rendered_manifest "${STAGE_DIR}/controller-install.yaml" 0 "${ALLOW_SECRET_IN_RENDERED}" \
  "image: ${CTRL_REF}"

assert_rendered_manifest "${STAGE_DIR}/criu-engine-install.yaml" "${ALLOW_WI_IN_RENDERED}" "${ALLOW_SECRET_IN_RENDERED}" \
  "image: ${ENGINE_REF}" \
  "image: ${AGENT_REF}" \
  "--holder-image=${HOLDER_REF}"

assert_rendered_manifest "${STAGE_DIR}/install.yaml" "${ALLOW_WI_IN_RENDERED}" "${ALLOW_SECRET_IN_RENDERED}" \
  "image: ${CTRL_REF}" \
  "image: ${ENGINE_REF}" \
  "image: ${AGENT_REF}" \
  "--holder-image=${HOLDER_REF}"

mkdir -p "${OUTPUT_DIR}"
RENDERED_FILES=(
  "controller-install.yaml"
  "criu-engine-install.yaml"
  "install.yaml"
)

for name in "${RENDERED_FILES[@]}"; do
  cp "${STAGE_DIR}/${name}" "${OUTPUT_DIR}/${name}"
  if command -v sha256sum >/dev/null 2>&1; then
    (cd "${OUTPUT_DIR}" && sha256sum "${name}" > "${name}.sha256")
  elif command -v shasum >/dev/null 2>&1; then
    (cd "${OUTPUT_DIR}" && shasum -a 256 "${name}" > "${name}.sha256")
  else
    echo "ERROR: neither sha256sum nor shasum is available to generate checksums" >&2
    exit 1
  fi
done

echo "==> Rendered pinned manifests for ${TARGET_VERSION} in ${OUTPUT_DIR}:"
for name in "${RENDERED_FILES[@]}"; do
  echo "    ${OUTPUT_DIR}/${name}"
  echo "    ${OUTPUT_DIR}/${name}.sha256"
done
