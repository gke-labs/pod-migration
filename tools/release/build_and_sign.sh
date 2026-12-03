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
# Multi-arch build, immutable digest capture, and keyless Cosign signing helper
# for all four pod-migration release container images:
#   - pod-migration-controller
#   - pod-migration-criu-engine
#   - pod-migration-criu-agent
#   - pod-migration-criu-holder
#
# Usage:
#   tools/release/build_and_sign.sh \
#     --version <vX.Y.Z[-pre]> \
#     --mode <build-local|push-and-sign> \
#     --output <path/to/images.json> \
#     [--platforms linux/amd64,linux/arm64] \
#     [--local-dir <dir>] [--load] [--bundle-dir <dir>] \
#     [--revision <sha>] [--created <rfc3339>] [--dry-run]

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=tools/release/lib.sh disable=SC1091 # Sibling lib.sh is resolved via SCRIPT_DIR at runtime
source "${SCRIPT_DIR}/lib.sh"

DOCKER_BIN="${DOCKER_BIN:-docker}"
COSIGN_BIN="${COSIGN_BIN:-cosign}"

VERSION=""
MODE=""
OUTPUT_PATH=""
PLATFORMS="linux/amd64,linux/arm64"
LOCAL_DIR=""
LOAD_LOCAL=0
BUNDLE_DIR=""
REVISION=""
CREATED=""
DRY_RUN=0

DIGEST_REGEX='^sha256:[0-9a-f]{64}$'
TMP_WORK_DIR=""

cleanup() {
  if [[ -n "${TMP_WORK_DIR}" && -d "${TMP_WORK_DIR}" ]]; then
    rm -rf "${TMP_WORK_DIR}"
  fi
}
trap cleanup EXIT

usage() {
  local code="${1:-0}"
  cat <<EOF
Usage: $(basename "$0") --version <vX.Y.Z[-pre]> --mode <build-local|push-and-sign> --output <path/to/images.json> [OPTIONS]

Build all four pod-migration release images with standard OCI labels, capture
immutable digests into images.json, and (in push-and-sign mode) push multi-arch
manifests and sign every digest with keyless Cosign.

Options:
  --version <vX.Y.Z[-pre]>         Required SemVer release tag (e.g. v0.1.0-alpha)
  --mode <build-local|push-and-sign>
                                   Required operation mode:
                                     build-local   Build local OCI archives (or --load) for notice verification
                                     push-and-sign Push multi-arch manifests, capture digests, and Cosign sign by digest
  --output <path/to/images.json>   Required path to write images.json manifest
  --platforms <list>               Target platforms (default: linux/amd64,linux/arm64)
  --local-dir <dir>                Directory for exported OCI archives in build-local mode
                                   (default: <dirname(--output)>/oci-archives)
  --load                           In build-local mode, load into local Docker daemon instead of
                                   exporting OCI archives (requires a single platform)
  --bundle-dir <dir>               In push-and-sign mode, write per-image Sigstore bundles to <dir>
  --revision <git-sha>             Override org.opencontainers.image.revision (default: git HEAD)
  --created <rfc3339>              Override org.opencontainers.image.created (default: git commit time or UTC now)
  --dry-run                        Validate inputs and print exact commands without executing tools
  -h, --help                       Show this help message

Environment:
  DOCKER_BIN                       Override docker binary (default: docker)
  COSIGN_BIN                       Override cosign binary (default: cosign)
  REGISTRY / IMAGE_REPO            Override canonical registry coordinates via tools/release/images.env
EOF
  exit "${code}"
}

require_value() {
  local flag="$1"
  local remaining="$2"
  local value="${3:-}"
  if [[ "${remaining}" -lt 2 || -z "${value}" || "${value}" == -* ]]; then
    die "option ${flag} requires a non-empty value"
  fi
}

format_cmd() {
  local out="" arg
  for arg in "$@"; do
    out+="$(printf '%q' "${arg}") "
  done
  printf '%s' "${out% }"
}

parse_args() {
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --version)
        require_value "$1" "$#" "${2:-}"
        VERSION="$2"
        shift 2
        ;;
      --mode)
        require_value "$1" "$#" "${2:-}"
        MODE="$2"
        shift 2
        ;;
      --output)
        require_value "$1" "$#" "${2:-}"
        OUTPUT_PATH="$2"
        shift 2
        ;;
      --platforms)
        require_value "$1" "$#" "${2:-}"
        PLATFORMS="$2"
        shift 2
        ;;
      --local-dir)
        require_value "$1" "$#" "${2:-}"
        LOCAL_DIR="$2"
        shift 2
        ;;
      --load)
        LOAD_LOCAL=1
        shift
        ;;
      --bundle-dir)
        require_value "$1" "$#" "${2:-}"
        BUNDLE_DIR="$2"
        if [[ "${BUNDLE_DIR}" != "/" ]]; then
          BUNDLE_DIR="${BUNDLE_DIR%/}"
        fi
        shift 2
        ;;
      --revision)
        require_value "$1" "$#" "${2:-}"
        REVISION="$2"
        shift 2
        ;;
      --created)
        require_value "$1" "$#" "${2:-}"
        CREATED="$2"
        shift 2
        ;;
      --dry-run)
        DRY_RUN=1
        shift
        ;;
      -h|--help)
        usage 0
        ;;
      *)
        die "unknown argument: $1"
        ;;
    esac
  done
}

validate_inputs() {
  if [[ -z "${VERSION}" ]]; then
    die "--version is required"
  fi
  validate_release_version "${VERSION}" || exit 1

  if [[ -z "${MODE}" ]]; then
    die "--mode is required (expected: build-local or push-and-sign)"
  fi
  case "${MODE}" in
    build-local|push-and-sign) ;;
    *)
      die "invalid --mode '${MODE}' (expected: build-local or push-and-sign)"
      ;;
  esac

  if [[ -z "${OUTPUT_PATH}" ]]; then
    die "--output is required"
  fi

  if [[ -z "${PLATFORMS}" || "${PLATFORMS}" =~ [[:space:]] ]]; then
    die "invalid --platforms '${PLATFORMS}'"
  fi

  if [[ "${LOAD_LOCAL}" -eq 1 ]]; then
    if [[ "${MODE}" != "build-local" ]]; then
      die "--load is only supported in build-local mode"
    fi
    if [[ "${PLATFORMS}" == *,* ]]; then
      die "--load requires a single platform (got '${PLATFORMS}'); omit --load to export multi-arch OCI archives"
    fi
  fi

  if [[ -n "${BUNDLE_DIR}" && "${MODE}" != "push-and-sign" ]]; then
    die "--bundle-dir is only supported in push-and-sign mode"
  fi

  if [[ "${MODE}" == "build-local" && "${LOAD_LOCAL}" -eq 0 && -z "${LOCAL_DIR}" ]]; then
    local out_dir
    out_dir="$(dirname "${OUTPUT_PATH}")"
    LOCAL_DIR="${out_dir}/oci-archives"
  fi

  if [[ -z "${REVISION}" ]]; then
    REVISION="$(git -C "${RELEASE_REPO_ROOT}" rev-parse HEAD 2>/dev/null || echo "unknown")"
  fi

  if [[ -z "${CREATED}" ]]; then
    CREATED="$(git -C "${RELEASE_REPO_ROOT}" log -1 --format=%cI 2>/dev/null || date -u +'%Y-%m-%dT%H:%M:%SZ')"
  fi

  if [[ "${DRY_RUN}" -eq 0 ]]; then
    require_cmd "${DOCKER_BIN}"
    require_cmd python3
    if [[ "${MODE}" == "push-and-sign" ]]; then
      require_cmd "${COSIGN_BIN}"
    fi
  fi
}

extract_digest_from_metadata() {
  local meta_file="$1"
  if [[ ! -f "${meta_file}" ]]; then
    return 0
  fi
  python3 - "${meta_file}" <<'PY'
import json
import sys

with open(sys.argv[1], "r", encoding="utf-8") as fh:
    data = json.load(fh)

digest = data.get("containerimage.digest", "")
if isinstance(digest, str):
    print(digest.strip())
PY
}

controller_build_ldflags() {
  local version_pkg="github.com/gke-labs/pod-migration/controller/internal/version"
  printf -- "-w -X '%s.Version=%s' -X '%s.GitCommit=%s' -X '%s.BuildDate=%s'" \
    "${version_pkg}" "${VERSION}" \
    "${version_pkg}" "${REVISION}" \
    "${version_pkg}" "${CREATED}"
}

write_images_json() {
  local records_file="$1"
  local output_file="$2"
  local out_dir tmp_out

  out_dir="$(dirname "${output_file}")"
  mkdir -p "${out_dir}"
  tmp_out="$(mktemp "${out_dir}/.images.json.XXXXXX")"

  python3 - "${records_file}" "${tmp_out}" "${VERSION}" "${MODE}" "${PLATFORMS}" "${REVISION}" "${CREATED}" "${OCI_IMAGE_SOURCE}" <<'PY'
import json
import sys

records_path, out_path, version, mode, platforms, revision, created, source = sys.argv[1:9]

images = {}
with open(records_path, "r", encoding="utf-8") as fh:
    for raw_line in fh:
        line = raw_line.strip()
        if not line:
            continue
        rec = json.loads(line)
        comp = rec.pop("component")
        images[comp] = rec

payload = {
    "version": version,
    "mode": mode,
    "platforms": platforms,
    "revision": revision,
    "created": created,
    "source": source,
    "images": images,
}

with open(out_path, "w", encoding="utf-8") as fh:
    json.dump(payload, fh, indent=2)
    fh.write("\n")
PY

  mv "${tmp_out}" "${output_file}"
}

append_record() {
  local records_file="$1"
  local component="$2"
  local image_repo="$3"
  local tag="$4"
  local digest="$5"
  local ref_with_digest="$6"
  local signed="$7"
  local oci_archive="$8"

  python3 - "${records_file}" "${component}" "${image_repo}" "${tag}" "${digest}" "${ref_with_digest}" "${signed}" "${oci_archive}" <<'PY'
import json
import sys

records_path, component, image_repo, tag, digest, ref_with_digest, signed_str, oci_archive = sys.argv[1:9]
rec = {
    "component": component,
    "image": image_repo,
    "tag": tag,
    "digest": digest,
    "ref_with_digest": ref_with_digest,
    "signed": signed_str == "true",
}
if oci_archive:
    rec["oci_archive"] = oci_archive

with open(records_path, "a", encoding="utf-8") as fh:
    fh.write(json.dumps(rec) + "\n")
PY
}

main() {
  parse_args "$@"
  validate_inputs

  if [[ "${#RELEASE_IMAGES[@]}" -ne 4 ]]; then
    die "expected 4 release images in images.env, found ${#RELEASE_IMAGES[@]}"
  fi

  TMP_WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/build-and-sign.XXXXXX")"
  local records_file="${TMP_WORK_DIR}/records.jsonl"
  : > "${records_file}"

  if [[ "${DRY_RUN}" -eq 0 ]]; then
    if [[ "${MODE}" == "build-local" && "${LOAD_LOCAL}" -eq 0 ]]; then
      mkdir -p "${LOCAL_DIR}"
    fi
    if [[ "${MODE}" == "push-and-sign" && -n "${BUNDLE_DIR}" ]]; then
      mkdir -p "${BUNDLE_DIR}"
    fi
  fi

  local entry component context_rel dockerfile_rel context_abs dockerfile_abs
  local full_ref image_repo meta_file oci_archive digest ref_with_digest bundle_path
  local -a build_cmd sign_cmd

  for entry in "${RELEASE_IMAGES[@]}"; do
    IFS=':' read -r component context_rel dockerfile_rel <<< "${entry}"

    if ! is_release_component "${component}"; then
      die "unexpected component '${component}' in RELEASE_IMAGES"
    fi

    context_abs="${RELEASE_REPO_ROOT}/${context_rel}"
    dockerfile_abs="${RELEASE_REPO_ROOT}/${dockerfile_rel}"
    if [[ ! -d "${context_abs}" ]]; then
      die "build context directory not found for ${component}: ${context_abs}"
    fi
    if [[ ! -f "${dockerfile_abs}" ]]; then
      die "Dockerfile not found for ${component}: ${dockerfile_abs}"
    fi

    full_ref="$(image_ref "${component}" "${VERSION}")"
    image_repo="${full_ref%:*}"
    meta_file="${TMP_WORK_DIR}/${component}.metadata.json"
    oci_archive=""

    build_cmd=(
      "${DOCKER_BIN}" buildx build
      --platform "${PLATFORMS}"
      --file "${dockerfile_abs}"
      --tag "${full_ref}"
      --label "org.opencontainers.image.version=${VERSION}"
      --label "org.opencontainers.image.revision=${REVISION}"
      --label "org.opencontainers.image.source=${OCI_IMAGE_SOURCE}"
      --label "org.opencontainers.image.created=${CREATED}"
      --metadata-file "${meta_file}"
    )

    if [[ "${component}" == "${CONTROLLER_IMAGE_NAME}" ]]; then
      build_cmd+=(--build-arg "LDFLAGS=$(controller_build_ldflags)")
    fi

    if [[ "${MODE}" == "push-and-sign" ]]; then
      build_cmd+=(--push)
    elif [[ "${LOAD_LOCAL}" -eq 1 ]]; then
      build_cmd+=(--load)
    else
      oci_archive="${LOCAL_DIR%/}/${component}.oci.tar"
      build_cmd+=(--output "type=oci,dest=${oci_archive}")
    fi

    build_cmd+=("${context_abs}")

    if [[ "${DRY_RUN}" -eq 1 ]]; then
      echo "[DRY-RUN] $(format_cmd "${build_cmd[@]}")"
      if [[ "${MODE}" == "push-and-sign" ]]; then
        sign_cmd=("${COSIGN_BIN}" sign --yes)
        if [[ -n "${BUNDLE_DIR}" ]]; then
          sign_cmd+=(--bundle "${BUNDLE_DIR}/${component}.sigstore.json")
        fi
        sign_cmd+=("${image_repo}@sha256:DRY_RUN_DIGEST")
        echo "[DRY-RUN] $(format_cmd "${sign_cmd[@]}")"
      fi
      continue
    fi

    log_info "Building ${component} (${full_ref}) for ${PLATFORMS} [mode=${MODE}]"
    "${build_cmd[@]}"

    digest="$(extract_digest_from_metadata "${meta_file}")"
    ref_with_digest=""

    if [[ "${MODE}" == "push-and-sign" ]]; then
      if [[ ! "${digest}" =~ ${DIGEST_REGEX} ]]; then
        die "failed to capture valid sha256 digest for ${component} from ${meta_file} (got '${digest}')"
      fi
      ref_with_digest="${image_repo}@${digest}"

      sign_cmd=("${COSIGN_BIN}" sign --yes)
      bundle_path=""
      if [[ -n "${BUNDLE_DIR}" ]]; then
        bundle_path="${BUNDLE_DIR}/${component}.sigstore.json"
        sign_cmd+=(--bundle "${bundle_path}")
      fi
      sign_cmd+=("${ref_with_digest}")

      log_info "Signing ${ref_with_digest} with keyless Cosign"
      "${sign_cmd[@]}"

      append_record "${records_file}" "${component}" "${image_repo}" "${VERSION}" "${digest}" "${ref_with_digest}" "true" ""
    else
      if [[ "${digest}" =~ ${DIGEST_REGEX} ]]; then
        ref_with_digest="${image_repo}@${digest}"
      else
        digest=""
      fi
      append_record "${records_file}" "${component}" "${image_repo}" "${VERSION}" "${digest}" "${ref_with_digest}" "false" "${oci_archive}"
    fi
  done

  if [[ "${DRY_RUN}" -eq 1 ]]; then
    echo "[DRY-RUN] Would write ${OUTPUT_PATH} for version ${VERSION} (mode=${MODE})"
    return 0
  fi

  write_images_json "${records_file}" "${OUTPUT_PATH}"
  log_info "Wrote image manifest to ${OUTPUT_PATH}"
}

main "$@"
