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
#   tools/release/render_manifests.sh --version <tag> --images-manifest <images.json> \
#     --output <path/to/install.yaml> [--pin-digests true|false]
#   tools/release/render_manifests.sh --version <tag> [--registry <registry>] \
#     [--digests-file <file>] [--output-dir <dir>]

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

# Load shared release library when available; fall back to images.env directly.
if [[ -f "${SCRIPT_DIR}/lib.sh" ]]; then
  # shellcheck source=tools/release/lib.sh disable=SC1091 # Shared release library is sourced at runtime when present
  source "${SCRIPT_DIR}/lib.sh"
else
  # shellcheck source=tools/release/images.env disable=SC1091 # Sibling images.env is sourced at runtime; pass -x to follow
  source "${SCRIPT_DIR}/images.env"
fi

CANONICAL_SOURCE_REGISTRY="ghcr.io/gke-labs"
TARGET_VERSION=""
TARGET_REGISTRY="${CANONICAL_SOURCE_REGISTRY}"
REGISTRY_SET=0
DIGESTS_FILE=""
IMAGES_MANIFEST=""
PIN_DIGESTS="true"
OUTPUT_DIR="${REPO_ROOT}/dist"
OUTPUT_DIR_SET=0
OUTPUT_FILE=""
SOURCE_ROOT="${REPO_ROOT}"
WORKLOAD_POOL="<YOUR_WORKLOAD_POOL>"
IDENTITY_PROVIDER="<YOUR_IDENTITY_PROVIDER>"
WORKLOAD_POOL_SET=0
IDENTITY_PROVIDER_SET=0

usage() {
  local code="${1:-0}"
  cat <<EOF
Usage: $(basename "$0") --version <tag> [OPTIONS]

Deterministically renders version- and digest-pinned install manifests for
pod-migration (controller + CRIU snapshot engine) with SHA-256 checksums.

Options:
  --version TAG                 Required SemVer release tag (e.g. v0.1.0-alpha)
  --images-manifest FILE        JSON manifest (images.json) mapping all 4 release images to refs/digests
  --output FILE                 Output path for rendered combined install.yaml (e.g. dist/release/v0.1.0/install.yaml)
  --pin-digests true|false      Pin image refs to @sha256:... digests when available (default: true)
  --registry REGISTRY           Target container registry prefix (default: ${CANONICAL_SOURCE_REGISTRY})
  --digests-file FILE           Optional text file mapping all 4 release images to @sha256:... digests
  --output-dir DIR              Output directory for split + combined manifests and checksums (default: ./dist when --output is unset)
  --workload-pool POOL          Optional GKE Workload Identity pool for CRIU agent (requires --identity-provider)
  --identity-provider PROVIDER  Optional GKE identity provider for CRIU agent (requires --workload-pool)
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
    --images-manifest)
      [[ $# -ge 2 ]] || { echo "ERROR: --images-manifest requires an argument" >&2; exit 1; }
      IMAGES_MANIFEST="$2"
      shift 2
      ;;
    --output)
      [[ $# -ge 2 ]] || { echo "ERROR: --output requires an argument" >&2; exit 1; }
      OUTPUT_FILE="$2"
      shift 2
      ;;
    --pin-digests)
      [[ $# -ge 2 ]] || { echo "ERROR: --pin-digests requires an argument" >&2; exit 1; }
      PIN_DIGESTS="$2"
      shift 2
      ;;
    --registry)
      [[ $# -ge 2 ]] || { echo "ERROR: --registry requires an argument" >&2; exit 1; }
      TARGET_REGISTRY="$2"
      REGISTRY_SET=1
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
      OUTPUT_DIR_SET=1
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

if declare -F validate_release_version >/dev/null 2>&1; then
  validate_release_version "${TARGET_VERSION}" || exit 1
elif [[ ! "${TARGET_VERSION}" =~ ${IMAGE_TAG_REGEX} ]]; then
  echo "ERROR: --version '${TARGET_VERSION}' does not match required SemVer format (${IMAGE_TAG_REGEX})" >&2
  exit 1
fi

if [[ "${PIN_DIGESTS}" != "true" && "${PIN_DIGESTS}" != "false" ]]; then
  echo "ERROR: --pin-digests must be 'true' or 'false' (got '${PIN_DIGESTS}')" >&2
  exit 1
fi

if [[ -n "${IMAGES_MANIFEST}" && -n "${DIGESTS_FILE}" ]]; then
  echo "ERROR: --images-manifest and --digests-file cannot be used together" >&2
  exit 1
fi

if [[ -n "${IMAGES_MANIFEST}" && ! -f "${IMAGES_MANIFEST}" ]]; then
  echo "ERROR: --images-manifest not found: ${IMAGES_MANIFEST}" >&2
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

if [[ -n "${IMAGES_MANIFEST}" ]]; then
  mapfile -t RESOLVED_REFS < <(python3 - \
    "${IMAGES_MANIFEST}" \
    "${TARGET_VERSION}" \
    "${TARGET_REGISTRY}" \
    "${REGISTRY_SET}" \
    "${PIN_DIGESTS}" \
    "${CONTROLLER_IMAGE_NAME}" \
    "${CRIU_ENGINE_IMAGE_NAME}" \
    "${CRIU_AGENT_IMAGE_NAME}" \
    "${CRIU_HOLDER_IMAGE_NAME}" <<'PY'
import json
import re
import sys

manifest_path = sys.argv[1]
target_version = sys.argv[2]
target_registry = sys.argv[3].rstrip("/")
registry_override = sys.argv[4] == "1"
pin_digests = sys.argv[5] == "true"
expected_components = sys.argv[6:10]

DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
REPO_RE = re.compile(r"^[A-Za-z0-9._-]+(:[0-9]+)?(/[A-Za-z0-9._-]+)+$")
LATEST_RE = re.compile(r"(^|[\s/'\"=:-]):latest($|[\s'\"@])|:latest($|[\s'\"@])")

try:
    with open(manifest_path, "r", encoding="utf-8") as f:
        data = json.load(f)
except Exception as exc:
    sys.exit(f"ERROR: failed to parse --images-manifest '{manifest_path}': {exc}")

top_registry = ""
if isinstance(data, dict):
    raw_reg = data.get("registry")
    if isinstance(raw_reg, str) and raw_reg.strip():
        top_registry = raw_reg.strip().rstrip("/")
        raw_repo = data.get("image_repo") or data.get("repo")
        if isinstance(raw_repo, str) and raw_repo.strip():
            top_registry = f"{top_registry}/{raw_repo.strip().strip('/')}"

def check_forbidden_tokens(val, field_name):
    if not isinstance(val, str):
        return
    if "<YOUR_" in val:
        sys.exit(f"ERROR: images manifest field '{field_name}' contains forbidden placeholder: {val}")
    if val == "latest" or LATEST_RE.search(val):
        sys.exit(f"ERROR: images manifest field '{field_name}' contains forbidden :latest reference: {val}")

def parse_ref_parts(ref_str):
    ref_str = ref_str.strip()
    digest = ""
    base = ref_str
    if "@" in base:
        base, digest = base.split("@", 1)
    # Strip :tag only if ':' appears after the last '/'
    last_slash = base.rfind("/")
    last_colon = base.rfind(":")
    tag = ""
    if last_colon > last_slash:
        tag = base[last_colon + 1:]
        base = base[:last_colon]
    return base, tag, digest

entries = {}

def record_entry(comp_hint, entry):
    if isinstance(entry, str):
        check_forbidden_tokens(entry, f"images[{comp_hint}]")
        repo, tag, digest = parse_ref_parts(entry)
        comp = comp_hint or (repo.rsplit("/", 1)[-1] if repo else "")
        if not comp:
            sys.exit(f"ERROR: unable to determine component name for image entry: {entry}")
        entries[comp] = {"repository": repo, "tag": tag, "digest": digest}
        return

    if not isinstance(entry, dict):
        sys.exit(f"ERROR: invalid image entry in '{manifest_path}': expected object or string")

    for k in ("component", "name", "repository", "repo", "registry", "tag", "digest", "ref", "image", "digest_ref", "pinned_ref"):
        if k in entry:
            check_forbidden_tokens(entry[k], k)

    raw_ref = entry.get("pinned_ref") or entry.get("digest_ref") or entry.get("ref") or entry.get("image") or ""
    ref_repo, ref_tag, ref_digest = parse_ref_parts(raw_ref) if isinstance(raw_ref, str) and raw_ref.strip() else ("", "", "")

    repo = ""
    if isinstance(entry.get("repository"), str) and entry["repository"].strip():
        repo = entry["repository"].strip().rstrip("/")
    elif ref_repo:
        repo = ref_repo.rstrip("/")

    comp = ""
    for k in ("component", "name"):
        if isinstance(entry.get(k), str) and entry[k].strip():
            comp = entry[k].strip()
            break
    if not comp and comp_hint:
        comp = comp_hint
    if not comp and repo:
        comp = repo.rsplit("/", 1)[-1]
    if not comp:
        sys.exit(f"ERROR: image entry in '{manifest_path}' is missing component/name")

    if not repo:
        entry_reg = entry.get("registry")
        if isinstance(entry_reg, str) and entry_reg.strip():
            repo = f"{entry_reg.strip().rstrip('/')}/{comp}"
        elif top_registry:
            repo = f"{top_registry}/{comp}"

    digest = ""
    if isinstance(entry.get("digest"), str) and entry["digest"].strip():
        digest = entry["digest"].strip()
    elif ref_digest:
        digest = ref_digest
    digest = digest.lstrip("@")

    tag = ""
    if isinstance(entry.get("tag"), str) and entry["tag"].strip():
        tag = entry["tag"].strip()
    elif ref_tag:
        tag = ref_tag

    if tag == "latest":
        sys.exit(f"ERROR: images manifest entry for '{comp}' uses forbidden tag 'latest'")

    entries[comp] = {"repository": repo, "tag": tag, "digest": digest}

if isinstance(data, list):
    for item in data:
        record_entry("", item)
elif isinstance(data, dict):
    if "images" in data:
        imgs = data["images"]
        if isinstance(imgs, list):
            for item in imgs:
                record_entry("", item)
        elif isinstance(imgs, dict):
            for k, v in imgs.items():
                record_entry(k, v)
        else:
            sys.exit(f"ERROR: 'images' field in '{manifest_path}' must be a list or object")
    else:
        for k, v in data.items():
            if k in expected_components:
                record_entry(k, v)
else:
    sys.exit(f"ERROR: '{manifest_path}' must contain a JSON object or array")

missing = [c for c in expected_components if c not in entries]
if missing:
    sys.exit(f"ERROR: images manifest '{manifest_path}' is missing required component(s): {', '.join(missing)}")

for comp in expected_components:
    info = entries[comp]
    if registry_override:
        repo = f"{target_registry}/{comp}"
    elif info["repository"]:
        repo = info["repository"].rstrip("/")
    else:
        repo = f"{target_registry}/{comp}"

    host = repo.split("/", 1)[0]
    if not REPO_RE.match(repo) or ("." not in host and ":" not in host):
        sys.exit(f"ERROR: invalid image repository '{repo}' for component '{comp}'")
    if not repo.endswith(f"/{comp}"):
        sys.exit(f"ERROR: image repository '{repo}' does not end with expected component '{comp}'")

    if pin_digests:
        digest = info["digest"]
        if not digest:
            sys.exit(f"ERROR: images manifest '{manifest_path}' is missing required digest for '{comp}' (use --pin-digests false to omit digests)")
        if not DIGEST_RE.match(digest):
            sys.exit(f"ERROR: invalid sha256 digest for '{comp}': '{digest}'")
        print(f"{repo}:{target_version}@{digest}")
    else:
        print(f"{repo}:{target_version}")
PY
  )

  if [[ ${#RESOLVED_REFS[@]} -ne 4 ]]; then
    echo "ERROR: failed to resolve all 4 release image references from '${IMAGES_MANIFEST}'" >&2
    exit 1
  fi
  CTRL_REF="${RESOLVED_REFS[0]}"
  ENGINE_REF="${RESOLVED_REFS[1]}"
  AGENT_REF="${RESOLVED_REFS[2]}"
  HOLDER_REF="${RESOLVED_REFS[3]}"
elif [[ -n "${DIGESTS_FILE}" ]]; then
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

  if [[ "${PIN_DIGESTS}" == "true" ]]; then
    CTRL_REF="${TARGET_REGISTRY}/${CONTROLLER_IMAGE_NAME}:${TARGET_VERSION}${IMAGE_DIGESTS[${CONTROLLER_IMAGE_NAME}]}"
    ENGINE_REF="${TARGET_REGISTRY}/${CRIU_ENGINE_IMAGE_NAME}:${TARGET_VERSION}${IMAGE_DIGESTS[${CRIU_ENGINE_IMAGE_NAME}]}"
    AGENT_REF="${TARGET_REGISTRY}/${CRIU_AGENT_IMAGE_NAME}:${TARGET_VERSION}${IMAGE_DIGESTS[${CRIU_AGENT_IMAGE_NAME}]}"
    HOLDER_REF="${TARGET_REGISTRY}/${CRIU_HOLDER_IMAGE_NAME}:${TARGET_VERSION}${IMAGE_DIGESTS[${CRIU_HOLDER_IMAGE_NAME}]}"
  else
    CTRL_REF="${TARGET_REGISTRY}/${CONTROLLER_IMAGE_NAME}:${TARGET_VERSION}"
    ENGINE_REF="${TARGET_REGISTRY}/${CRIU_ENGINE_IMAGE_NAME}:${TARGET_VERSION}"
    AGENT_REF="${TARGET_REGISTRY}/${CRIU_AGENT_IMAGE_NAME}:${TARGET_VERSION}"
    HOLDER_REF="${TARGET_REGISTRY}/${CRIU_HOLDER_IMAGE_NAME}:${TARGET_VERSION}"
  fi
else
  CTRL_REF="${TARGET_REGISTRY}/${CONTROLLER_IMAGE_NAME}:${TARGET_VERSION}"
  ENGINE_REF="${TARGET_REGISTRY}/${CRIU_ENGINE_IMAGE_NAME}:${TARGET_VERSION}"
  AGENT_REF="${TARGET_REGISTRY}/${CRIU_AGENT_IMAGE_NAME}:${TARGET_VERSION}"
  HOLDER_REF="${TARGET_REGISTRY}/${CRIU_HOLDER_IMAGE_NAME}:${TARGET_VERSION}"
fi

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
    "$@" <<'PY'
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
inputs = sys.argv[13:]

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
  shift 2
  local expected_refs=("$@")

  local disallowed_placeholders
  disallowed_placeholders="$(python3 - "${file}" "${allow_wi_placeholders}" <<'PY'
import re
import sys

path, allow_wi = sys.argv[1], sys.argv[2] == "1"
allowed = {"<YOUR_WORKLOAD_POOL>", "<YOUR_IDENTITY_PROVIDER>"} if allow_wi else set()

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

  if grep -En "(^|[[:space:]'\"=-])[^[:space:]'\"]+:latest([[:space:]'\"]|$|@)" "${file}" >&2; then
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

# Strict post-render assertions before publishing to --output-dir.
assert_rendered_manifest "${STAGE_DIR}/controller-install.yaml" 0 \
  "image: ${CTRL_REF}"

assert_rendered_manifest "${STAGE_DIR}/criu-engine-install.yaml" "${ALLOW_WI_IN_RENDERED}" \
  "image: ${ENGINE_REF}" \
  "image: ${AGENT_REF}" \
  "--holder-image=${HOLDER_REF}"

assert_rendered_manifest "${STAGE_DIR}/install.yaml" "${ALLOW_WI_IN_RENDERED}" \
  "image: ${CTRL_REF}" \
  "image: ${ENGINE_REF}" \
  "image: ${AGENT_REF}" \
  "--holder-image=${HOLDER_REF}"

if [[ -n "${OUTPUT_FILE}" ]]; then
  mkdir -p "$(dirname "${OUTPUT_FILE}")"
  cp "${STAGE_DIR}/install.yaml" "${OUTPUT_FILE}"
  echo "==> Rendered pinned manifest for ${TARGET_VERSION}:"
  echo "    ${OUTPUT_FILE}"
fi

if [[ "${OUTPUT_DIR_SET}" -eq 1 || -z "${OUTPUT_FILE}" ]]; then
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
fi
