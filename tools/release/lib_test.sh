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
# Offline unit tests for tools/release/lib.sh.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LIB_PATH="${SCRIPT_DIR}/lib.sh"
IMAGES_ENV_PATH="${SCRIPT_DIR}/images.env"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

PASS_COUNT=0
FAIL_COUNT=0

pass() {
  PASS_COUNT=$((PASS_COUNT + 1))
  printf 'PASS: %s\n' "$1"
}

fail() {
  FAIL_COUNT=$((FAIL_COUNT + 1))
  printf 'FAIL: %s\n' "$1" >&2
}

assert_eq() {
  local name="$1"
  local expected="$2"
  local actual="$3"
  if [[ "${expected}" == "${actual}" ]]; then
    pass "${name}"
  else
    fail "${name} (expected '${expected}', got '${actual}')"
  fi
}

# Clear any inherited registry env vars so tests run deterministically.
unset REGISTRY IMAGE_REGISTRY IMAGE_REPO IMAGE_TAG VERSION OCI_IMAGE_SOURCE \
  CONTROLLER_IMAGE_NAME CRIU_ENGINE_IMAGE_NAME CRIU_AGENT_IMAGE_NAME CRIU_HOLDER_IMAGE_NAME

# 1. Sourcing lib.sh under `set -euo pipefail` loads images.env without mutating it.
before_sha="$(sha256sum "${IMAGES_ENV_PATH}" | awk '{print $1}')"
# shellcheck source=tools/release/lib.sh disable=SC1090,SC1091 # Resolved relative to test script directory
source "${LIB_PATH}"
after_sha="$(sha256sum "${IMAGES_ENV_PATH}" | awk '{print $1}')"
assert_eq "images.env is not mutated when sourced" "${before_sha}" "${after_sha}"
assert_eq "default REGISTRY loaded from images.env" "ghcr.io/gke-labs" "${REGISTRY}"
assert_eq "default OCI_IMAGE_SOURCE loaded from images.env" "https://github.com/gke-labs/pod-migration" "${OCI_IMAGE_SOURCE}"

# 2. Canonical component enumeration (all 4 components in order).
assert_eq "RELEASE_IMAGE_COMPONENTS count is 4" "4" "${#RELEASE_IMAGE_COMPONENTS[@]}"
actual_components="$(release_image_components | tr '\n' ' ')"
assert_eq "release_image_components lists all 4 canonical components" \
  "pod-migration-controller pod-migration-criu-engine pod-migration-criu-agent pod-migration-criu-holder " \
  "${actual_components}"

for comp in \
  pod-migration-controller \
  pod-migration-criu-engine \
  pod-migration-criu-agent \
  pod-migration-criu-holder; do
  if is_release_component "${comp}"; then
    pass "is_release_component accepts ${comp}"
  else
    fail "is_release_component rejected canonical component ${comp}"
  fi
done

if is_release_component "pod-migration-unknown"; then
  fail "is_release_component accepted unknown component"
else
  pass "is_release_component rejects unknown component"
fi

# 3. SemVer validation: valid versions.
valid_versions=(
  "v0.1.0"
  "v0.1.0-alpha"
  "v0.1.0-alpha.1"
  "v0.1.0-rc.0"
  "v1.2.3-beta.1+build.123"
  "v1.2.3+20261203.001"
  "v10.20.30-0a.alpha-1+exp.sha.5114f85"
)
for ver in "${valid_versions[@]}"; do
  if validate_release_version "${ver}" 2>/dev/null; then
    pass "validate_release_version accepts ${ver}"
  else
    fail "validate_release_version rejected valid SemVer ${ver}"
  fi
done

# 4. SemVer validation: invalid versions.
invalid_versions=(
  ""
  "0.1.0"
  "v0.1"
  "v0.1.0.0"
  "v01.0.0"
  "v0.01.0"
  "v0.1.00"
  "v0.1.0-"
  "v0.1.0+"
  "v0.1.0-01"
  "v0.1.0-alpha..1"
  "v0.1.0+build..1"
  "v0.1.0 alpha"
  "../v0.1.0"
  "latest"
)
for ver in "${invalid_versions[@]}"; do
  if validate_release_version "${ver}" 2>/dev/null; then
    fail "validate_release_version accepted invalid version '${ver}'"
  else
    pass "validate_release_version rejects '${ver}'"
  fi
done

# 5. image_ref formatting for all 4 components with default images.env.
assert_eq "image_ref controller" \
  "ghcr.io/gke-labs/pod-migration-controller:v0.1.0-alpha" \
  "$(image_ref pod-migration-controller v0.1.0-alpha)"
assert_eq "image_ref criu-engine" \
  "ghcr.io/gke-labs/pod-migration-criu-engine:v0.1.0-alpha" \
  "$(image_ref pod-migration-criu-engine v0.1.0-alpha)"
assert_eq "image_ref criu-agent" \
  "ghcr.io/gke-labs/pod-migration-criu-agent:v0.1.0-alpha" \
  "$(image_ref pod-migration-criu-agent v0.1.0-alpha)"
assert_eq "image_ref criu-holder" \
  "ghcr.io/gke-labs/pod-migration-criu-holder:v0.1.0-alpha" \
  "$(image_ref pod-migration-criu-holder v0.1.0-alpha)"

# 5b. image_ref with explicit REGISTRY + IMAGE_REPO (and trailing/leading slash normalization).
assert_eq "image_ref with REGISTRY and IMAGE_REPO" \
  "us-docker.pkg.dev/staging-proj/pod-migration-controller:v0.2.0" \
  "$(REGISTRY="us-docker.pkg.dev/" IMAGE_REPO="/staging-proj/" image_ref pod-migration-controller v0.2.0)"

# 5c. image_ref rejects invalid component or invalid tag.
if image_ref "unknown-component" "v0.1.0" >/dev/null 2>&1; then
  fail "image_ref accepted unknown component"
else
  pass "image_ref rejects unknown component"
fi

if image_ref "pod-migration-controller" "v0.1.0:extra" >/dev/null 2>&1; then
  fail "image_ref accepted tag containing ':'"
else
  pass "image_ref rejects tag containing ':'"
fi

if image_ref "pod-migration-controller" "" >/dev/null 2>&1; then
  fail "image_ref accepted empty tag"
else
  pass "image_ref rejects empty tag"
fi

# 6. Missing-env and missing-variable failure handling.
# shellcheck disable=SC2016 # Positional parameters are expanded by the child bash -c process
if env RELEASE_IMAGES_ENV="${TMP_DIR}/does-not-exist.env" \
  bash -euo pipefail -c 'source "$1"' _ "${LIB_PATH}" >/dev/null 2>&1; then
  fail "load_images_env succeeded on missing file"
else
  pass "load_images_env fails on missing file"
fi

INCOMPLETE_ENV="${TMP_DIR}/incomplete.env"
cat > "${INCOMPLETE_ENV}" <<'EOF'
REGISTRY="ghcr.io/gke-labs"
OCI_IMAGE_SOURCE="https://github.com/gke-labs/pod-migration"
CONTROLLER_IMAGE_NAME="pod-migration-controller"
# Missing CRIU_ENGINE_IMAGE_NAME, CRIU_AGENT_IMAGE_NAME, CRIU_HOLDER_IMAGE_NAME
EOF

err_out=""
# shellcheck disable=SC2016 # Positional parameters are expanded by the child bash -c process
if err_out="$(
  env -u REGISTRY -u IMAGE_REGISTRY -u OCI_IMAGE_SOURCE -u CONTROLLER_IMAGE_NAME \
    -u CRIU_ENGINE_IMAGE_NAME -u CRIU_AGENT_IMAGE_NAME -u CRIU_HOLDER_IMAGE_NAME \
    RELEASE_LIB_SKIP_AUTO_LOAD=1 \
    bash -euo pipefail -c 'source "$1"; load_images_env "$2"' _ "${LIB_PATH}" "${INCOMPLETE_ENV}" 2>&1
)"; then
  fail "load_images_env succeeded with missing variables"
else
  if [[ "${err_out}" == *"CRIU_ENGINE_IMAGE_NAME"* && "${err_out}" == *"CRIU_AGENT_IMAGE_NAME"* && "${err_out}" == *"CRIU_HOLDER_IMAGE_NAME"* ]]; then
    pass "load_images_env reports all missing required variables"
  else
    fail "load_images_env error output did not name missing variables: ${err_out}"
  fi
fi

# 7. Canonical dist directory and artifact path resolution.
assert_eq "release_dist_dir default" \
  "dist/release/v0.1.0-alpha" \
  "$(release_dist_dir v0.1.0-alpha)"

assert_eq "release_dist_dir with root prefix" \
  "/tmp/out/dist/release/v0.1.0-alpha" \
  "$(release_dist_dir v0.1.0-alpha /tmp/out/)"

if release_dist_dir "not-a-semver" >/dev/null 2>&1; then
  fail "release_dist_dir accepted invalid version"
else
  pass "release_dist_dir rejects invalid version"
fi

expected_artifacts="$(printf '%s\n' \
  "install.yaml" \
  "images.json" \
  "pod-migration-gpl-sources-v0.1.0-alpha.tar.gz" \
  "SHA256SUMS")"
assert_eq "release_artifact_filenames lists canonical artifacts" \
  "${expected_artifacts}" \
  "$(release_artifact_filenames v0.1.0-alpha)"

assert_eq "release_artifact_path install.yaml" \
  "dist/release/v0.1.0-alpha/install.yaml" \
  "$(release_artifact_path v0.1.0-alpha install.yaml)"
assert_eq "release_artifact_path images.json" \
  "dist/release/v0.1.0-alpha/images.json" \
  "$(release_artifact_path v0.1.0-alpha images.json)"
assert_eq "release_artifact_path gpl-sources alias" \
  "dist/release/v0.1.0-alpha/pod-migration-gpl-sources-v0.1.0-alpha.tar.gz" \
  "$(release_artifact_path v0.1.0-alpha gpl-sources)"
assert_eq "release_artifact_path gpl-sources full filename" \
  "dist/release/v0.1.0-alpha/pod-migration-gpl-sources-v0.1.0-alpha.tar.gz" \
  "$(release_artifact_path v0.1.0-alpha pod-migration-gpl-sources-v0.1.0-alpha.tar.gz)"
assert_eq "release_artifact_path SHA256SUMS with root prefix" \
  "/workspace/dist/release/v0.1.0-alpha/SHA256SUMS" \
  "$(release_artifact_path v0.1.0-alpha SHA256SUMS /workspace)"

if release_artifact_path v0.1.0-alpha "bogus.txt" >/dev/null 2>&1; then
  fail "release_artifact_path accepted unknown artifact"
else
  pass "release_artifact_path rejects unknown artifact"
fi

# 8. Structured logging and require_cmd helpers.
info_out="$(log_info "hello release" 2>&1)"
if [[ "${info_out}" == "[INFO] "*"hello release" ]]; then
  pass "log_info writes structured [INFO] message to stderr"
else
  fail "log_info output unexpected: ${info_out}"
fi

error_out="$(log_error "something failed" 2>&1)"
if [[ "${error_out}" == "[ERROR] "*"something failed" ]]; then
  pass "log_error writes structured [ERROR] message to stderr"
else
  fail "log_error output unexpected: ${error_out}"
fi

die_out=""
if die_out="$( ( die "fatal problem" ) 2>&1 )"; then
  fail "die exited 0"
else
  if [[ "${die_out}" == "[ERROR] "*"fatal problem" ]]; then
    pass "die logs structured [ERROR] and exits non-zero"
  else
    fail "die output unexpected: ${die_out}"
  fi
fi

if require_cmd bash; then
  pass "require_cmd succeeds for bash"
else
  fail "require_cmd failed for bash"
fi

if ( require_cmd "nonexistent_tool_for_pod_migration_test_999" ) >/dev/null 2>&1; then
  fail "require_cmd succeeded for nonexistent tool"
else
  pass "require_cmd fails for nonexistent tool"
fi

printf '\nSummary: %d passed, %d failed\n' "${PASS_COUNT}" "${FAIL_COUNT}"
if [[ "${FAIL_COUNT}" -ne 0 ]]; then
  exit 1
fi
