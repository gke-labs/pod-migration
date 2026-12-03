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

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

# Load canonical registry coordinates and image names.
# shellcheck source=tools/release/images.env
source "${SCRIPT_DIR}/images.env"

CANONICAL_SOURCE_REGISTRY="ghcr.io/gke-labs"
TARGET_VERSION=""
TARGET_REGISTRY="${IMAGE_REGISTRY}"
DIGESTS_FILE=""
OUTPUT_DIR="${REPO_ROOT}/dist"
SOURCE_ROOT="${REPO_ROOT}"
WORKLOAD_POOL="<YOUR_WORKLOAD_POOL>"
IDENTITY_PROVIDER="<YOUR_IDENTITY_PROVIDER>"

usage() {
  local code="${1:-0}"
  cat <<EOF
Usage: $(basename "$0") --version <tag> [OPTIONS]

Deterministically renders version- and digest-pinned install manifests for
pod-migration (controller + CRIU snapshot engine) with SHA-256 checksums.

Options:
  --version TAG                 Required SemVer release tag (e.g. v0.1.0-alpha)
  --registry REGISTRY           Target container registry prefix (default: ${IMAGE_REGISTRY})
  --digests-file FILE           Optional file mapping all 4 release images to @sha256:... digests
  --output-dir DIR              Output directory for rendered manifests (default: ./dist)
  --workload-pool POOL          Optional GKE Workload Identity pool for CRIU agent (default: <YOUR_WORKLOAD_POOL>)
  --identity-provider PROVIDER  Optional GKE identity provider for CRIU agent (default: <YOUR_IDENTITY_PROVIDER>)
  --source-root DIR             Repository root containing source manifests (default: repo root)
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
      shift 2
      ;;
    --identity-provider)
      [[ $# -ge 2 ]] || { echo "ERROR: --identity-provider requires an argument" >&2; exit 1; }
      IDENTITY_PROVIDER="$2"
      shift 2
      ;;
    --source-root)
      [[ $# -ge 2 ]] || { echo "ERROR: --source-root requires an argument" >&2; exit 1; }
      SOURCE_ROOT="$2"
      shift 2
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
    "${CANONICAL_SOURCE_REGISTRY}" \
    "${CONTROLLER_IMAGE_NAME}" "<YOUR_CONTROLLER_IMAGE>" "${CTRL_REF}" \
    "${CRIU_ENGINE_IMAGE_NAME}" "<YOUR_CRIU_ENGINE_IMAGE>" "${ENGINE_REF}" \
    "${CRIU_AGENT_IMAGE_NAME}" "<YOUR_CRIU_AGENT_IMAGE>" "${AGENT_REF}" \
    "${CRIU_HOLDER_IMAGE_NAME}" "<YOUR_CRIU_HOLDER_IMAGE>" "${HOLDER_REF}" \
    "${WORKLOAD_POOL}" "${IDENTITY_PROVIDER}" \
    "$@" <<'PY'
import re
import sys

out_file = sys.argv[1]
src_reg = re.escape(sys.argv[2])
replacements = [
    (sys.argv[3], sys.argv[4], sys.argv[5]),
    (sys.argv[6], sys.argv[7], sys.argv[8]),
    (sys.argv[9], sys.argv[10], sys.argv[11]),
    (sys.argv[12], sys.argv[13], sys.argv[14]),
]
workload_pool = sys.argv[15]
identity_provider = sys.argv[16]
inputs = sys.argv[17:]

parts = []
for path in inputs:
    with open(path, "r", encoding="utf-8") as f:
        text = f.read()
    # Replace <YOUR_*_IMAGE> placeholders and any canonical registry image refs
    # with the target version/digest-pinned references.
    for img_name, placeholder, target_ref in replacements:
        text = text.replace(placeholder, target_ref)
        pattern = re.compile(
            src_reg + r"/" + re.escape(img_name) + r"(?::[^\s@]+)?(?:@sha256:[0-9a-f]{64})?"
        )
        text = pattern.sub(lambda _m, r=target_ref: r, text)
    # Substitute cluster-specific Workload Identity placeholders only when overridden.
    if workload_pool != "<YOUR_WORKLOAD_POOL>":
        text = text.replace("<YOUR_WORKLOAD_POOL>", workload_pool)
    if identity_provider != "<YOUR_IDENTITY_PROVIDER>":
        text = text.replace("<YOUR_IDENTITY_PROVIDER>", identity_provider)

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
  shift
  local expected_refs=("$@")

  local disallowed_placeholders
  disallowed_placeholders="$(python3 - "${file}" "${WORKLOAD_POOL}" "${IDENTITY_PROVIDER}" <<'PY'
import re
import sys

path, wp, ip = sys.argv[1], sys.argv[2], sys.argv[3]
allowed = set()
if wp == "<YOUR_WORKLOAD_POOL>":
    allowed.add("<YOUR_WORKLOAD_POOL>")
if ip == "<YOUR_IDENTITY_PROVIDER>":
    allowed.add("<YOUR_IDENTITY_PROVIDER>")

bad = []
with open(path, "r", encoding="utf-8") as f:
    for lineno, line in enumerate(f, start=1):
        for m in re.finditer(r"<YOUR_[^>\s]*>", line):
            tok = m.group(0)
            if tok not in allowed:
                bad.append(f"{lineno}:{tok}: {line.rstrip()}")
        # Also catch any unclosed <YOUR_ token.
        if "<YOUR_" in line and not re.search(r"<YOUR_[^>\s]*>", line):
            bad.append(f"{lineno}: {line.rstrip()}")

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

# Strict post-render assertions before publishing to --output-dir.
assert_rendered_manifest "${STAGE_DIR}/controller-install.yaml" \
  "image: ${CTRL_REF}"

assert_rendered_manifest "${STAGE_DIR}/criu-engine-install.yaml" \
  "image: ${ENGINE_REF}" \
  "image: ${AGENT_REF}" \
  "--holder-image=${HOLDER_REF}"

assert_rendered_manifest "${STAGE_DIR}/install.yaml" \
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
