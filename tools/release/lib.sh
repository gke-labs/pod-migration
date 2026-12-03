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
# Shared shell library for pod-migration release scripts.
# Source this file from release scripts (compatible with `set -euo pipefail`):
#
#   source tools/release/lib.sh
#
# By default, sourcing this file loads tools/release/images.env without mutating
# it. Set RELEASE_IMAGES_ENV to load an alternate env file, or set
# RELEASE_LIB_SKIP_AUTO_LOAD=1 to defer loading until calling load_images_env.

RELEASE_LIB_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RELEASE_REPO_ROOT="$(cd "${RELEASE_LIB_DIR}/../.." && pwd)"
export RELEASE_REPO_ROOT
RELEASE_IMAGES_ENV_DEFAULT="${RELEASE_LIB_DIR}/images.env"

# Canonical SemVer 2.0.0 tag pattern with leading 'v', optional pre-release,
# and optional build metadata (e.g. v0.1.0, v0.1.0-alpha, v0.1.0-rc.1+build.42).
RELEASE_SEMVER_REGEX='^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-((0|[1-9][0-9]*)|([0-9]*[A-Za-z-][0-9A-Za-z-]*))(\.((0|[1-9][0-9]*)|([0-9]*[A-Za-z-][0-9A-Za-z-]*)))*)?(\+[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$'

# Canonical release artifact filenames within dist/release/<version>/.
RELEASE_ARTIFACT_INSTALL_YAML="install.yaml"
RELEASE_ARTIFACT_IMAGES_JSON="images.json"
RELEASE_ARTIFACT_SHA256SUMS="SHA256SUMS"

# Canonical list of all four release container image components.
RELEASE_IMAGE_COMPONENTS=(
  "pod-migration-controller"
  "pod-migration-criu-engine"
  "pod-migration-criu-agent"
  "pod-migration-criu-holder"
)

# Structured logging helpers (always write to stderr so stdout stays clean for
# value-returning functions such as image_ref and release_dist_dir).
log_info() {
  printf '[INFO] %s %s\n' "$(date -u +'%Y-%m-%dT%H:%M:%SZ')" "$*" >&2
}

log_error() {
  printf '[ERROR] %s %s\n' "$(date -u +'%Y-%m-%dT%H:%M:%SZ')" "$*" >&2
}

die() {
  log_error "$*"
  exit 1
}

# Verify that a required CLI tool is available on PATH.
require_cmd() {
  local cmd="${1:-}"
  if [[ -z "${cmd}" ]]; then
    die "require_cmd: command name is required"
  fi
  if ! command -v "${cmd}" >/dev/null 2>&1; then
    die "required command not found in PATH: ${cmd}"
  fi
}

# Load tools/release/images.env (or a specified path) without mutating it, and
# validate that all required release coordinates and image names are defined.
load_images_env() {
  local env_file="${1:-${RELEASE_IMAGES_ENV:-${RELEASE_IMAGES_ENV_DEFAULT}}}"
  if [[ -z "${env_file}" || ! -f "${env_file}" || ! -r "${env_file}" ]]; then
    log_error "images.env file not found or unreadable: ${env_file}"
    return 1
  fi

  # shellcheck source=tools/release/images.env disable=SC1090,SC1091 # Path may be overridden via argument or RELEASE_IMAGES_ENV
  source "${env_file}"

  local required_vars=(
    "REGISTRY"
    "OCI_IMAGE_SOURCE"
    "CONTROLLER_IMAGE_NAME"
    "CRIU_ENGINE_IMAGE_NAME"
    "CRIU_AGENT_IMAGE_NAME"
    "CRIU_HOLDER_IMAGE_NAME"
  )
  local missing=()
  local var_name
  for var_name in "${required_vars[@]}"; do
    if [[ -z "${!var_name:-}" ]]; then
      missing+=("${var_name}")
    fi
  done

  if [[ ${#missing[@]} -gt 0 ]]; then
    log_error "missing required variable(s) in ${env_file}: ${missing[*]}"
    return 1
  fi

  if [[ "${REGISTRY}" =~ [[:space:]] ]]; then
    log_error "invalid REGISTRY value in ${env_file}: '${REGISTRY}'"
    return 1
  fi

  RELEASE_IMAGE_COMPONENTS=(
    "${CONTROLLER_IMAGE_NAME}"
    "${CRIU_ENGINE_IMAGE_NAME}"
    "${CRIU_AGENT_IMAGE_NAME}"
    "${CRIU_HOLDER_IMAGE_NAME}"
  )
  return 0
}

# Print the 4 canonical release image components, one per line.
release_image_components() {
  local component
  for component in "${RELEASE_IMAGE_COMPONENTS[@]}"; do
    printf '%s\n' "${component}"
  done
}

# Return 0 if the given name is one of the 4 canonical release image components.
is_release_component() {
  local target="${1:-}"
  if [[ -z "${target}" ]]; then
    return 1
  fi
  local component
  for component in "${RELEASE_IMAGE_COMPONENTS[@]}"; do
    if [[ "${component}" == "${target}" ]]; then
      return 0
    fi
  done
  return 1
}

# Validate a SemVer release version tag (vX.Y.Z, optional -prerelease, optional +build).
validate_release_version() {
  if [[ $# -ne 1 || -z "${1:-}" ]]; then
    log_error "release version is required (expected vX.Y.Z[-prerelease][+build])"
    return 1
  fi
  local version="$1"
  if [[ ! "${version}" =~ ${RELEASE_SEMVER_REGEX} ]]; then
    log_error "invalid release version '${version}': expected SemVer tag vX.Y.Z[-prerelease][+build]"
    return 1
  fi
  return 0
}

# Return the canonical OCI image reference for a release component and tag:
#   <REGISTRY>/<component>:<tag>               (when REGISTRY already includes repo prefix, e.g. ghcr.io/gke-labs)
#   <REGISTRY>/<IMAGE_REPO>/<component>:<tag>  (when IMAGE_REPO is also set)
image_ref() {
  if [[ $# -ne 2 || -z "${1:-}" || -z "${2:-}" ]]; then
    log_error "usage: image_ref <component> <tag>"
    return 1
  fi
  local component="$1"
  local tag="$2"

  if ! is_release_component "${component}"; then
    log_error "unknown release image component '${component}': expected one of (${RELEASE_IMAGE_COMPONENTS[*]})"
    return 1
  fi

  if [[ "${tag}" =~ [[:space:]:@] ]]; then
    log_error "invalid image tag '${tag}': must not contain whitespace, ':', or '@'"
    return 1
  fi

  local reg_prefix="${REGISTRY:-}"
  reg_prefix="${reg_prefix%/}"
  if [[ -z "${reg_prefix}" || "${reg_prefix}" =~ [[:space:]] ]]; then
    log_error "REGISTRY is not configured; call load_images_env first"
    return 1
  fi

  local repo="${IMAGE_REPO:-}"
  repo="${repo#/}"
  repo="${repo%/}"
  if [[ -n "${repo}" ]]; then
    if [[ "${repo}" =~ [[:space:]] ]]; then
      log_error "invalid IMAGE_REPO value: '${IMAGE_REPO}'"
      return 1
    fi
    printf '%s/%s/%s:%s\n' "${reg_prefix}" "${repo}" "${component}" "${tag}"
  else
    printf '%s/%s:%s\n' "${reg_prefix}" "${component}" "${tag}"
  fi
}

# Return the standardized release output directory: dist/release/<version>
# Optionally pass a root directory as $2 to prefix the path.
release_dist_dir() {
  if [[ $# -lt 1 || $# -gt 2 ]]; then
    log_error "usage: release_dist_dir <version> [root_dir]"
    return 1
  fi
  local version="$1"
  local root_dir="${2:-}"

  validate_release_version "${version}" || return 1

  if [[ -n "${root_dir}" ]]; then
    printf '%s/dist/release/%s\n' "${root_dir%/}" "${version}"
  else
    printf 'dist/release/%s\n' "${version}"
  fi
}

# Return the canonical GPL/LGPL source archive filename for a release version.
release_gpl_sources_filename() {
  local version="${1:-}"
  validate_release_version "${version}" || return 1
  printf 'pod-migration-gpl-sources-%s.tar.gz\n' "${version}"
}

# Print all canonical release artifact filenames for a release version, one per line.
release_artifact_filenames() {
  local version="${1:-}"
  validate_release_version "${version}" || return 1
  printf '%s\n' \
    "${RELEASE_ARTIFACT_INSTALL_YAML}" \
    "${RELEASE_ARTIFACT_IMAGES_JSON}" \
    "$(release_gpl_sources_filename "${version}")" \
    "${RELEASE_ARTIFACT_SHA256SUMS}"
}

# Resolve the full standardized path for a canonical release artifact:
#   release_artifact_path <version> <artifact> [root_dir]
# Accepted artifact names/aliases:
#   install.yaml | install
#   images.json  | images
#   pod-migration-gpl-sources-<version>.tar.gz | gpl-sources
#   SHA256SUMS   | checksums
release_artifact_path() {
  if [[ $# -lt 2 || $# -gt 3 ]]; then
    log_error "usage: release_artifact_path <version> <artifact> [root_dir]"
    return 1
  fi
  local version="$1"
  local artifact="$2"
  local root_dir="${3:-}"

  local dist_dir
  dist_dir="$(release_dist_dir "${version}" "${root_dir}")" || return 1

  local gpl_filename
  gpl_filename="$(release_gpl_sources_filename "${version}")" || return 1

  local filename=""
  case "${artifact}" in
    "${RELEASE_ARTIFACT_INSTALL_YAML}" | install)
      filename="${RELEASE_ARTIFACT_INSTALL_YAML}"
      ;;
    "${RELEASE_ARTIFACT_IMAGES_JSON}" | images)
      filename="${RELEASE_ARTIFACT_IMAGES_JSON}"
      ;;
    "${gpl_filename}" | gpl-sources)
      filename="${gpl_filename}"
      ;;
    "${RELEASE_ARTIFACT_SHA256SUMS}" | checksums)
      filename="${RELEASE_ARTIFACT_SHA256SUMS}"
      ;;
    *)
      log_error "unknown release artifact '${artifact}' for version ${version}"
      return 1
      ;;
  esac

  printf '%s/%s\n' "${dist_dir}" "${filename}"
}

if [[ "${RELEASE_LIB_SKIP_AUTO_LOAD:-0}" != "1" ]]; then
  load_images_env "${RELEASE_IMAGES_ENV:-${RELEASE_IMAGES_ENV_DEFAULT}}"
fi
