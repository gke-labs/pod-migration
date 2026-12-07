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
#   tools/release/sign_images.sh --mode verify --digests-file <file> --version <tag> [--dry-run]
#   tools/release/sign_images.sh --mode verify --digests-file <file> \
#     --cert-identity-regexp <regex> [--cert-oidc-issuer <issuer>] [--allow-unsafe-verify] [--dry-run]

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=tools/release/images.env disable=SC1091 # Sibling images.env is sourced at runtime; pass -x to follow
source "${SCRIPT_DIR}/images.env"

DEFAULT_CERT_OIDC_ISSUER="https://token.actions.githubusercontent.com"

MODE=""
DIGESTS_FILE=""
VERIFY_VERSION=""
CERT_IDENTITY_REGEXP=""
CERT_OIDC_ISSUER=""
BUNDLE_DIR=""
ALLOW_UNSAFE_VERIFY=0
DRY_RUN=0

CANONICAL_IMAGES=(
  "${CONTROLLER_IMAGE_NAME}"
  "${CRIU_ENGINE_IMAGE_NAME}"
  "${CRIU_AGENT_IMAGE_NAME}"
  "${CRIU_HOLDER_IMAGE_NAME}"
)

EXPECTED_REGISTRY="${REGISTRY%/}"

# Strict OCI immutable digest reference (lowercase sha256 hex only):
# <registry>[:<port>]/<path>/<image>@sha256:<64-lowercase-hex>
DIGEST_REF_REGEX='^[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?(:[0-9]+)?(/[a-z0-9]+((\.|_|__|-+)[a-z0-9]+)*)+@sha256:[0-9a-f]{64}$'

usage() {
  local code="${1:-0}"
  cat <<EOF
Usage: $(basename "$0") --mode <sign|verify> --digests-file <file> [OPTIONS]

Sign or verify all 4 canonical pod-migration release container images strictly
by immutable digest using keyless Cosign (GitHub OIDC).

Options:
  --mode <sign|verify>             Operation mode (required)
  --digests-file <file>            File containing immutable image digest refs (required)
  --version <tag>                  Release SemVer tag (verify mode; derives the pinned release.yaml identity regexp)
  --cert-identity-regexp <regex>   Expected OIDC certificate identity regexp (verify mode; required unless --version is set)
  --cert-oidc-issuer <issuer>      Expected OIDC certificate issuer URL (verify mode; default: ${DEFAULT_CERT_OIDC_ISSUER})
  --allow-unsafe-verify            Explicitly allow non-default OIDC issuers, unanchored regexps, or wildcard patterns in verify mode
  --bundle-dir <dir>               Optional directory to write per-image Sigstore bundle files (sign mode only; requires Cosign >= v3.0.3)
  --dry-run                        Validate inputs and print exact cosign commands without executing
  -h, --help                       Show this help message
EOF
  exit "${code}"
}

escape_regex() {
  # shellcheck disable=SC2016 # $ is a literal regex character inside single quotes
  printf '%s' "$1" | sed -e 's/[.[\*^$()+?{|}\\]/\\&/g'
}

die() {
  echo "ERROR: $*" >&2
  exit 1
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
      --mode)
        require_value "$1" "$#" "${2:-}"
        MODE="$2"
        shift 2
        ;;
      --digests-file)
        require_value "$1" "$#" "${2:-}"
        DIGESTS_FILE="$2"
        shift 2
        ;;
      --version)
        require_value "$1" "$#" "${2:-}"
        VERIFY_VERSION="$2"
        shift 2
        ;;
      --cert-identity-regexp)
        require_value "$1" "$#" "${2:-}"
        CERT_IDENTITY_REGEXP="$2"
        shift 2
        ;;
      --cert-oidc-issuer)
        require_value "$1" "$#" "${2:-}"
        CERT_OIDC_ISSUER="$2"
        shift 2
        ;;
      --allow-unsafe-verify)
        ALLOW_UNSAFE_VERIFY=1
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

  if [[ "${MODE}" == "sign" ]]; then
    if [[ -n "${VERIFY_VERSION}" ]]; then
      die "--version is only supported in verify mode"
    fi
    if [[ -n "${CERT_IDENTITY_REGEXP}" ]]; then
      die "--cert-identity-regexp is only supported in verify mode"
    fi
    if [[ -n "${CERT_OIDC_ISSUER}" ]]; then
      die "--cert-oidc-issuer is only supported in verify mode"
    fi
    if [[ "${ALLOW_UNSAFE_VERIFY}" -eq 1 ]]; then
      die "--allow-unsafe-verify is only supported in verify mode"
    fi
  fi

  if [[ "${MODE}" == "verify" ]]; then
    if [[ -n "${BUNDLE_DIR}" ]]; then
      die "--bundle-dir is only supported in sign mode (cosign verify does not accept --bundle)"
    fi
    if [[ -n "${VERIFY_VERSION}" && -n "${CERT_IDENTITY_REGEXP}" ]]; then
      die "--version and --cert-identity-regexp cannot be used together; pass one or the other"
    fi

    local escaped_source expected_prefix escaped_version
    escaped_source="$(escape_regex "${OCI_IMAGE_SOURCE%/}")"
    expected_prefix="^${escaped_source}/\\.github/workflows/release\\.yaml@refs/tags/v"

    if [[ -n "${VERIFY_VERSION}" ]]; then
      if [[ ! "${VERIFY_VERSION}" =~ ${IMAGE_TAG_REGEX} ]]; then
        die "invalid --version '${VERIFY_VERSION}': must match ${IMAGE_TAG_REGEX}"
      fi
      escaped_version="$(escape_regex "${VERIFY_VERSION}")"
      CERT_IDENTITY_REGEXP="^${escaped_source}/\\.github/workflows/release\\.yaml@refs/tags/${escaped_version}\$"
    fi

    if [[ -z "${CERT_IDENTITY_REGEXP}" ]]; then
      die "either --version or --cert-identity-regexp is required in verify mode"
    fi

    if [[ -z "${CERT_OIDC_ISSUER}" ]]; then
      CERT_OIDC_ISSUER="${DEFAULT_CERT_OIDC_ISSUER}"
    fi

    if [[ "${ALLOW_UNSAFE_VERIFY}" -ne 1 ]]; then
      if [[ "${CERT_OIDC_ISSUER}" != "${DEFAULT_CERT_OIDC_ISSUER}" ]]; then
        die "unsafe --cert-oidc-issuer '${CERT_OIDC_ISSUER}': expected '${DEFAULT_CERT_OIDC_ISSUER}' (pass --allow-unsafe-verify to override)"
      fi
      if [[ "${CERT_IDENTITY_REGEXP}" != \^* || "${CERT_IDENTITY_REGEXP}" != *\$ ]]; then
        die "unsafe --cert-identity-regexp '${CERT_IDENTITY_REGEXP}': must be anchored with '^' and '\$' (pass --allow-unsafe-verify to override)"
      fi
      if [[ "${CERT_IDENTITY_REGEXP}" == *".*"* || "${CERT_IDENTITY_REGEXP}" == *".+"* || "${CERT_IDENTITY_REGEXP}" == *"|"* ]]; then
        die "unsafe --cert-identity-regexp '${CERT_IDENTITY_REGEXP}': wildcards '.*'/'.+' and '|' alternation are refused (pass --allow-unsafe-verify to override)"
      fi
      if [[ "${CERT_IDENTITY_REGEXP}" != "${expected_prefix}"* ]]; then
        die "unsafe --cert-identity-regexp '${CERT_IDENTITY_REGEXP}': must target '${expected_prefix}...' (pass --allow-unsafe-verify to override)"
      fi
    fi
  fi
}

VALIDATED_REFS=()
VALIDATED_NAMES=()

is_canonical_image() {
  local candidate="$1"
  local canonical
  for canonical in "${CANONICAL_IMAGES[@]}"; do
    if [[ "${candidate}" == "${canonical}" ]]; then
      return 0
    fi
  done
  return 1
}

has_seen_image() {
  local target="$1"
  local existing
  for existing in "${VALIDATED_NAMES[@]+"${VALIDATED_NAMES[@]}"}"; do
    if [[ "${existing}" == "${target}" ]]; then
      return 0
    fi
  done
  return 1
}

load_and_validate_digests() {
  local raw_line line repo_path repo_prefix image_name

  if [[ -z "${EXPECTED_REGISTRY}" || "${EXPECTED_REGISTRY}" =~ [[:space:]] ]]; then
    die "invalid REGISTRY value from images.env: '${REGISTRY}'"
  fi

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
      die "invalid image reference '${line}': immutable '<registry>/<image>@sha256:<64-lowercase-hex>' digest reference required"
    fi

    repo_path="${line%%@sha256:*}"
    image_name="${repo_path##*/}"
    repo_prefix="${repo_path%/*}"

    if ! is_canonical_image "${image_name}"; then
      die "unexpected image '${line}': '${image_name}' is not one of the 4 canonical release images"
    fi

    if [[ "${repo_prefix}" != "${EXPECTED_REGISTRY}" ]]; then
      die "unexpected registry in '${line}': expected '${EXPECTED_REGISTRY}/${image_name}@sha256:...'"
    fi

    if has_seen_image "${image_name}"; then
      die "duplicate image entry for '${image_name}' in ${DIGESTS_FILE}"
    fi

    VALIDATED_REFS+=("${line}")
    VALIDATED_NAMES+=("${image_name}")
  done < "${DIGESTS_FILE}"

  if [[ ${#VALIDATED_REFS[@]} -eq 0 ]]; then
    die "digests file is empty: ${DIGESTS_FILE}"
  fi

  local missing=()
  local canonical
  for canonical in "${CANONICAL_IMAGES[@]}"; do
    if ! has_seen_image "${canonical}"; then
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

require_cosign_bundle_support() {
  if ! cosign sign --help 2>&1 | grep -Eq '(^|[[:space:]])--bundle([=[:space:],]|$)'; then
    die "installed cosign does not support 'cosign sign --bundle' (requires Cosign >= v3.0.3)"
  fi
}

run_sign() {
  if [[ "${DRY_RUN}" -eq 0 ]]; then
    require_cosign
    if [[ -n "${BUNDLE_DIR}" ]]; then
      require_cosign_bundle_support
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
    cmd+=(-- "${ref}")

    if [[ "${DRY_RUN}" -eq 1 ]]; then
      echo "[DRY-RUN] $(format_cmd "${cmd[@]}")"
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

  local i ref
  local -a cmd
  for i in "${!VALIDATED_REFS[@]}"; do
    ref="${VALIDATED_REFS[${i}]}"
    cmd=(
      cosign verify
      --certificate-identity-regexp "${CERT_IDENTITY_REGEXP}"
      --certificate-oidc-issuer "${CERT_OIDC_ISSUER}"
      -- "${ref}"
    )

    if [[ "${DRY_RUN}" -eq 1 ]]; then
      echo "[DRY-RUN] $(format_cmd "${cmd[@]}")"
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
