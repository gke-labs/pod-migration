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
# Keyless Cosign (GitHub OIDC) image signing and verification helper for
# pod-migration release container images.
#
# Usage:
#   tools/release/sign_images.sh --mode sign --digests-file <file> [--bundle-dir <dir>] [--dry-run]
#   tools/release/sign_images.sh --mode verify --digests-file <file> \
#     --cert-identity-regexp <regex> --cert-oidc-issuer <issuer> [--bundle-dir <dir>] [--dry-run]

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=tools/release/images.env disable=SC1091 # Sibling images.env is sourced at runtime; pass -x to follow
source "${SCRIPT_DIR}/images.env"

MODE=""
DIGESTS_FILE=""
CERT_IDENTITY_REGEXP=""
CERT_OIDC_ISSUER=""
BUNDLE_DIR=""
DRY_RUN=0

CANONICAL_IMAGES=(
  "${CONTROLLER_IMAGE_NAME}"
  "${CRIU_ENGINE_IMAGE_NAME}"
  "${CRIU_AGENT_IMAGE_NAME}"
  "${CRIU_HOLDER_IMAGE_NAME}"
)

# Strict immutable digest reference: <registry>/<path>/<image>@sha256:<64-hex>
# Allows an optional numeric port on the registry host, but rejects mutable tags.
DIGEST_REF_REGEX='^[^[:space:]/:@]+(:[0-9]+)?(/[^[:space:]:@]+)+@sha256:[0-9a-fA-F]{64}$'

usage() {
  local code="${1:-0}"
  cat <<EOF
Usage: $(basename "$0") --mode <sign|verify> --digests-file <file> [OPTIONS]

Sign or verify all 4 canonical pod-migration release container images strictly
by immutable digest using keyless Cosign (GitHub OIDC).

Options:
  --mode <sign|verify>             Operation mode (required)
  --digests-file <file>            File containing immutable image digest refs (required)
  --cert-identity-regexp <regex>   Expected OIDC certificate identity regexp (required in verify mode)
  --cert-oidc-issuer <issuer>      Expected OIDC certificate issuer URL (required in verify mode)
  --bundle-dir <dir>               Optional directory to write/read per-image Sigstore bundle files
  --dry-run                        Validate inputs and print exact cosign commands without executing
  -h, --help                       Show this help message
EOF
  exit "${code}"
}

die() {
  echo "ERROR: $*" >&2
  exit 1
}

require_value() {
  local flag="$1"
  local remaining="$2"
  if [[ "${remaining}" -lt 2 ]]; then
    die "option ${flag} requires a value"
  fi
}

parse_args() {
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --mode)
        require_value "$1" "$#"
        MODE="$2"
        shift 2
        ;;
      --digests-file)
        require_value "$1" "$#"
        DIGESTS_FILE="$2"
        shift 2
        ;;
      --cert-identity-regexp)
        require_value "$1" "$#"
        CERT_IDENTITY_REGEXP="$2"
        shift 2
        ;;
      --cert-oidc-issuer)
        require_value "$1" "$#"
        CERT_OIDC_ISSUER="$2"
        shift 2
        ;;
      --bundle-dir)
        require_value "$1" "$#"
        BUNDLE_DIR="$2"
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
        die "unknown option: $1"
        ;;
    esac
  done

  if [[ -z "${MODE}" ]]; then
    die "--mode is required (expected 'sign' or 'verify')"
  fi

  case "${MODE}" in
    sign|verify) ;;
    *)
      die "unsupported --mode '${MODE}' (expected 'sign' or 'verify')"
      ;;
  esac

  if [[ -z "${DIGESTS_FILE}" ]]; then
    die "--digests-file is required"
  fi

  if [[ ! -f "${DIGESTS_FILE}" || ! -r "${DIGESTS_FILE}" ]]; then
    die "digests file not found or not readable: ${DIGESTS_FILE}"
  fi

  if [[ "${MODE}" == "verify" ]]; then
    if [[ -z "${CERT_IDENTITY_REGEXP}" ]]; then
      die "--cert-identity-regexp is required in verify mode"
    fi
    if [[ -z "${CERT_OIDC_ISSUER}" ]]; then
      die "--cert-oidc-issuer is required in verify mode"
    fi
  fi
}

VALIDATED_REFS=()
VALIDATED_NAMES=()

load_and_validate_digests() {
  local raw_line line repo_path image_name
  local -A seen_images=()

  while IFS= read -r raw_line || [[ -n "${raw_line}" ]]; do
    # Strip trailing CR and leading/trailing whitespace.
    line="${raw_line%$'\r'}"
    line="${line#"${line%%[![:space:]]*}"}"
    line="${line%"${line##*[![:space:]]}"}"

    # Skip blank lines and comments.
    if [[ -z "${line}" || "${line}" == \#* ]]; then
      continue
    fi

    if [[ ! "${line}" =~ ${DIGEST_REF_REGEX} ]]; then
      die "invalid image reference '${line}': immutable '<registry>/<image>@sha256:<64-hex>' digest reference required"
    fi

    repo_path="${line%%@sha256:*}"
    image_name="${repo_path##*/}"

    if [[ -n "${seen_images[${image_name}]:-}" ]]; then
      die "duplicate image entry for '${image_name}' in ${DIGESTS_FILE}"
    fi
    seen_images["${image_name}"]="${line}"
    VALIDATED_REFS+=("${line}")
    VALIDATED_NAMES+=("${image_name}")
  done < "${DIGESTS_FILE}"

  if [[ ${#VALIDATED_REFS[@]} -eq 0 ]]; then
    die "digests file is empty: ${DIGESTS_FILE}"
  fi

  local missing=()
  local canonical
  for canonical in "${CANONICAL_IMAGES[@]}"; do
    if [[ -z "${seen_images[${canonical}]:-}" ]]; then
      missing+=("${canonical}")
    fi
  done

  if [[ ${#missing[@]} -gt 0 ]]; then
    die "digests file is missing canonical release image(s): ${missing[*]}"
  fi
}

require_cosign() {
  if ! command -v cosign >/dev/null 2>&1; then
    die "cosign binary not found in PATH"
  fi
}

run_sign() {
  if [[ "${DRY_RUN}" -eq 0 ]]; then
    require_cosign
    if [[ -n "${BUNDLE_DIR}" ]]; then
      mkdir -p "${BUNDLE_DIR}"
    fi
  fi

  local i ref image_name bundle_path
  local -a cmd
  for i in "${!VALIDATED_REFS[@]}"; do
    ref="${VALIDATED_REFS[${i}]}"
    image_name="${VALIDATED_NAMES[${i}]}"
    cmd=(cosign sign --yes)
    bundle_path=""
    if [[ -n "${BUNDLE_DIR}" ]]; then
      bundle_path="${BUNDLE_DIR}/${image_name}.sigstore.json"
      cmd+=(--bundle "${bundle_path}")
    fi
    cmd+=("${ref}")

    if [[ "${DRY_RUN}" -eq 1 ]]; then
      echo "[DRY-RUN] ${cmd[*]}"
    else
      echo "[SIGN] Signing ${ref}"
      "${cmd[@]}"
      if [[ -n "${bundle_path}" ]]; then
        echo "[SIGNED] ${ref} (bundle: ${bundle_path})"
      else
        echo "[SIGNED] ${ref}"
      fi
    fi
  done

  if [[ "${DRY_RUN}" -eq 1 ]]; then
    echo "[DRY-RUN] Validated ${#VALIDATED_REFS[@]} release image digests."
  else
    echo "[OK] Signed ${#VALIDATED_REFS[@]} release image digests."
  fi
}

run_verify() {
  if [[ "${DRY_RUN}" -eq 0 ]]; then
    require_cosign
  fi

  local i ref image_name bundle_path
  local -a cmd
  for i in "${!VALIDATED_REFS[@]}"; do
    ref="${VALIDATED_REFS[${i}]}"
    image_name="${VALIDATED_NAMES[${i}]}"
    cmd=(
      cosign verify
      --certificate-identity-regexp "${CERT_IDENTITY_REGEXP}"
      --certificate-oidc-issuer "${CERT_OIDC_ISSUER}"
    )
    if [[ -n "${BUNDLE_DIR}" ]]; then
      bundle_path="${BUNDLE_DIR}/${image_name}.sigstore.json"
      cmd+=(--bundle "${bundle_path}")
    fi
    cmd+=("${ref}")

    if [[ "${DRY_RUN}" -eq 1 ]]; then
      echo "[DRY-RUN] ${cmd[*]}"
    else
      echo "[VERIFY] Verifying ${ref}"
      "${cmd[@]}"
      echo "[VERIFIED] ${ref}"
    fi
  done

  if [[ "${DRY_RUN}" -eq 1 ]]; then
    echo "[DRY-RUN] Validated ${#VALIDATED_REFS[@]} release image digests for verification."
  else
    echo "[OK] Verified ${#VALIDATED_REFS[@]} release image digests."
  fi
}

main() {
  parse_args "$@"
  load_and_validate_digests

  case "${MODE}" in
    sign)
      run_sign
      ;;
    verify)
      run_verify
      ;;
  esac
}

main "$@"
