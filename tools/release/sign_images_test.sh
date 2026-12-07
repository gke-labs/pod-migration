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
# Offline unit tests for tools/release/sign_images.sh using a strict stubbed cosign binary.

set -euo pipefail

# Isolate from caller environment overrides so tests are hermetic.
unset REGISTRY IMAGE_REGISTRY OCI_IMAGE_SOURCE CONTROLLER_IMAGE_NAME CRIU_ENGINE_IMAGE_NAME CRIU_AGENT_IMAGE_NAME CRIU_HOLDER_IMAGE_NAME

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TARGET_SCRIPT="${SCRIPT_DIR}/sign_images.sh"

echo "Running sign_images unit tests..."

TMP_TEST_DIR="$(mktemp -d "${TMPDIR:-/tmp}/sign-images-test.XXXXXX")"
trap 'rm -rf "${TMP_TEST_DIR}"' EXIT

MOCK_BIN_DIR="${TMP_TEST_DIR}/mock-bin"
mkdir -p "${MOCK_BIN_DIR}"
COSIGN_LOG="${TMP_TEST_DIR}/cosign.log"

cat <<'EOF' > "${MOCK_BIN_DIR}/cosign"
#!/usr/bin/env bash
set -euo pipefail

subcmd="${1:-}"
shift || true

if [[ "${subcmd}" == "sign" && "${1:-}" == "--help" ]]; then
  echo "Usage: cosign sign [flags] <image>"
  echo "  --yes              Skip confirmation prompts"
  if [[ "${COSIGN_OLD_VERSION:-0}" != "1" ]]; then
    echo "  --bundle string    Write Sigstore bundle to file"
  fi
  exit 0
fi

echo "cosign ${subcmd} $*" >> "${COSIGN_LOG}"

if [[ "${COSIGN_FAIL_ON:-}" != "" && "$*" == *"${COSIGN_FAIL_ON}"* ]]; then
  echo "stub cosign failure for ${COSIGN_FAIL_ON}" >&2
  exit 1
fi

case "${subcmd}" in
  sign)
    bundle_path=""
    while [[ $# -gt 0 ]]; do
      case "$1" in
        --yes)
          shift
          ;;
        --bundle)
          if [[ "${COSIGN_OLD_VERSION:-0}" == "1" ]]; then
            echo "Error: unknown flag: --bundle" >&2
            exit 1
          fi
          bundle_path="${2:-}"
          shift 2
          ;;
        --)
          shift
          break
          ;;
        -*)
          echo "Error: unknown flag: $1" >&2
          exit 1
          ;;
        *)
          break
          ;;
      esac
    done
    if [[ $# -ne 1 ]]; then
      echo "Error: requires exactly 1 image argument, got $#" >&2
      exit 1
    fi
    if [[ -n "${bundle_path}" ]]; then
      echo '{"mediaType":"application/vnd.dev.sigstore.bundle+json;version=0.1"}' > "${bundle_path}"
    fi
    ;;
  verify)
    while [[ $# -gt 0 ]]; do
      case "$1" in
        --certificate-identity-regexp|--certificate-oidc-issuer)
          shift 2
          ;;
        --)
          shift
          break
          ;;
        -*)
          echo "Error: unknown flag: $1" >&2
          exit 1
          ;;
        *)
          break
          ;;
      esac
    done
    if [[ $# -ne 1 ]]; then
      echo "Error: requires exactly 1 image argument, got $#" >&2
      exit 1
    fi
    ;;
  *)
    echo "Error: unknown subcommand: ${subcmd}" >&2
    exit 1
    ;;
esac

echo '{"status":"ok"}'
EOF
chmod +x "${MOCK_BIN_DIR}/cosign"

DIGEST_CTRL="sha256:1111111111111111111111111111111111111111111111111111111111111111"
DIGEST_ENG="sha256:2222222222222222222222222222222222222222222222222222222222222222"
DIGEST_AGT="sha256:3333333333333333333333333333333333333333333333333333333333333333"
DIGEST_HLD="sha256:4444444444444444444444444444444444444444444444444444444444444444"
DIGEST_EXTRA="sha256:5555555555555555555555555555555555555555555555555555555555555555"

VALID_DIGESTS="${TMP_TEST_DIR}/digests.txt"
cat <<EOF > "${VALID_DIGESTS}"
# Published release image digests
ghcr.io/gke-labs/pod-migration-controller@${DIGEST_CTRL}
ghcr.io/gke-labs/pod-migration-criu-engine@${DIGEST_ENG}

ghcr.io/gke-labs/pod-migration-criu-agent@${DIGEST_AGT}
ghcr.io/gke-labs/pod-migration-criu-holder@${DIGEST_HLD}
EOF

CERT_ID_REGEX='^https://github\.com/gke-labs/pod-migration/\.github/workflows/release\.yaml@refs/tags/v0\.1\.0-alpha$'
CERT_ISSUER='https://token.actions.githubusercontent.com'

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

assert_fails_with() {
  local expected_substr="$1"
  local desc="$2"
  shift 2
  local output=""
  if output="$("$@" 2>&1)"; then
    fail "${desc}: expected non-zero exit, succeeded with: ${output}"
  fi
  if [[ "${output}" != *"${expected_substr}"* ]]; then
    fail "${desc}: expected stderr containing '${expected_substr}', got: ${output}"
  fi
}

# 1. --help exits 0
"${TARGET_SCRIPT}" --help >/dev/null

# 2. Sign mode signs all 4 immutable digests with cosign sign --yes and trims trailing slash on --bundle-dir
: > "${COSIGN_LOG}"
BUNDLE_DIR="${TMP_TEST_DIR}/bundles"
SIGN_OUT="$(PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${VALID_DIGESTS}" --bundle-dir "${BUNDLE_DIR}/")"

[[ "${SIGN_OUT}" == *"[OK] Signed 4 release image digests."* ]] || fail "unexpected sign output: ${SIGN_OUT}"
[[ "$(wc -l < "${COSIGN_LOG}")" -eq 4 ]] || fail "expected 4 cosign sign invocations, got: $(cat "${COSIGN_LOG}")"

for img in \
  "pod-migration-controller@${DIGEST_CTRL}" \
  "pod-migration-criu-engine@${DIGEST_ENG}" \
  "pod-migration-criu-agent@${DIGEST_AGT}" \
  "pod-migration-criu-holder@${DIGEST_HLD}"; do
  img_name="${img%%@*}"
  expected="cosign sign --yes --bundle ${BUNDLE_DIR}/${img_name}.sigstore.json -- ghcr.io/gke-labs/${img}"
  if ! grep -Fxq "${expected}" "${COSIGN_LOG}"; then
    fail "expected '${expected}' in cosign log, got: $(cat "${COSIGN_LOG}")"
  fi
  if [[ ! -f "${BUNDLE_DIR}/${img_name}.sigstore.json" ]]; then
    fail "expected bundle file at ${BUNDLE_DIR}/${img_name}.sigstore.json"
  fi
done

# 3. Sign dry-run mode validates inputs and prints exact signing commands without invoking cosign
: > "${COSIGN_LOG}"
DRY_OUT="$(PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${VALID_DIGESTS}" --dry-run)"

if [[ -s "${COSIGN_LOG}" ]]; then
  fail "expected no cosign invocations in sign dry-run mode, got: $(cat "${COSIGN_LOG}")"
fi
for img in \
  "pod-migration-controller@${DIGEST_CTRL}" \
  "pod-migration-criu-engine@${DIGEST_ENG}" \
  "pod-migration-criu-agent@${DIGEST_AGT}" \
  "pod-migration-criu-holder@${DIGEST_HLD}"; do
  expected="[DRY-RUN] cosign sign --yes -- ghcr.io/gke-labs/${img}"
  if [[ "${DRY_OUT}" != *"${expected}"* ]]; then
    fail "expected '${expected}' in sign dry-run output, got: ${DRY_OUT}"
  fi
done

# 4. Verify mode calls cosign verify with identity regexp and OIDC issuer for all 4 digests
: > "${COSIGN_LOG}"
VERIFY_OUT="$(PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode verify \
  --digests-file "${VALID_DIGESTS}" \
  --cert-identity-regexp "${CERT_ID_REGEX}" \
  --cert-oidc-issuer "${CERT_ISSUER}")"

[[ "${VERIFY_OUT}" == *"[OK] Verified 4 release image digests."* ]] || fail "unexpected verify output: ${VERIFY_OUT}"
[[ "$(wc -l < "${COSIGN_LOG}")" -eq 4 ]] || fail "expected 4 cosign verify invocations, got: $(cat "${COSIGN_LOG}")"

for img in \
  "pod-migration-controller@${DIGEST_CTRL}" \
  "pod-migration-criu-engine@${DIGEST_ENG}" \
  "pod-migration-criu-agent@${DIGEST_AGT}" \
  "pod-migration-criu-holder@${DIGEST_HLD}"; do
  expected="cosign verify --certificate-identity-regexp ${CERT_ID_REGEX} --certificate-oidc-issuer ${CERT_ISSUER} -- ghcr.io/gke-labs/${img}"
  if ! grep -Fxq "${expected}" "${COSIGN_LOG}"; then
    fail "expected '${expected}' in cosign log, got: $(cat "${COSIGN_LOG}")"
  fi
done

# 4b. Verify dry-run prints paste-safe commands without invoking cosign
: > "${COSIGN_LOG}"
VERIFY_DRY_OUT="$(PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode verify \
  --digests-file "${VALID_DIGESTS}" \
  --cert-identity-regexp "${CERT_ID_REGEX}" \
  --cert-oidc-issuer "${CERT_ISSUER}" \
  --dry-run)"
if [[ -s "${COSIGN_LOG}" ]]; then
  fail "expected no cosign invocations in verify dry-run mode, got: $(cat "${COSIGN_LOG}")"
fi
[[ "${VERIFY_DRY_OUT}" == *"[DRY-RUN] Validated 4 release image digests for verification."* ]] || fail "unexpected verify dry-run output: ${VERIFY_DRY_OUT}"

# 4c. Custom REGISTRY override works when all 4 digests match that staging registry
STAGING_DIGESTS="${TMP_TEST_DIR}/staging.txt"
cat <<EOF > "${STAGING_DIGESTS}"
us-docker.pkg.dev/staging-proj/repo/pod-migration-controller@${DIGEST_CTRL}
us-docker.pkg.dev/staging-proj/repo/pod-migration-criu-engine@${DIGEST_ENG}
us-docker.pkg.dev/staging-proj/repo/pod-migration-criu-agent@${DIGEST_AGT}
us-docker.pkg.dev/staging-proj/repo/pod-migration-criu-holder@${DIGEST_HLD}
EOF
STAGING_OUT="$(REGISTRY="us-docker.pkg.dev/staging-proj/repo" PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${STAGING_DIGESTS}" --dry-run)"
[[ "${STAGING_OUT}" == *"us-docker.pkg.dev/staging-proj/repo/pod-migration-controller@${DIGEST_CTRL}"* ]] || fail "expected staging registry dry-run to pass, got: ${STAGING_OUT}"

# 4d. Verify mode with --version derives pinned identity regexp and defaults OIDC issuer to GitHub Actions
: > "${COSIGN_LOG}"
VERIFY_VER_OUT="$(PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode verify \
  --digests-file "${VALID_DIGESTS}" \
  --version v0.1.0-alpha)"
[[ "${VERIFY_VER_OUT}" == *"[OK] Verified 4 release image digests."* ]] || fail "unexpected --version verify output: ${VERIFY_VER_OUT}"
[[ "$(wc -l < "${COSIGN_LOG}")" -eq 4 ]] || fail "expected 4 cosign verify invocations for --version"
for img in \
  "pod-migration-controller@${DIGEST_CTRL}" \
  "pod-migration-criu-engine@${DIGEST_ENG}" \
  "pod-migration-criu-agent@${DIGEST_AGT}" \
  "pod-migration-criu-holder@${DIGEST_HLD}"; do
  expected="cosign verify --certificate-identity-regexp ${CERT_ID_REGEX} --certificate-oidc-issuer ${CERT_ISSUER} -- ghcr.io/gke-labs/${img}"
  if ! grep -Fxq "${expected}" "${COSIGN_LOG}"; then
    fail "expected '${expected}' in --version cosign log, got: $(cat "${COSIGN_LOG}")"
  fi
done

# 4e. Verify mode defaults --cert-oidc-issuer when only --cert-identity-regexp is supplied
: > "${COSIGN_LOG}"
VERIFY_DEF_ISSUER_OUT="$(PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode verify \
  --digests-file "${VALID_DIGESTS}" \
  --cert-identity-regexp "${CERT_ID_REGEX}")"
[[ "${VERIFY_DEF_ISSUER_OUT}" == *"[OK] Verified 4 release image digests."* ]] || fail "unexpected default-issuer verify output: ${VERIFY_DEF_ISSUER_OUT}"
grep -Fq -- "--certificate-oidc-issuer ${CERT_ISSUER}" "${COSIGN_LOG}" || fail "expected default GitHub OIDC issuer in cosign log"

# 4f. --allow-unsafe-verify explicitly permits custom issuer / regexp for deliberate testing
: > "${COSIGN_LOG}"
VERIFY_UNSAFE_OUT="$(PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode verify \
  --digests-file "${VALID_DIGESTS}" \
  --cert-identity-regexp '.*' \
  --cert-oidc-issuer 'https://custom-oidc.example' \
  --allow-unsafe-verify)"
[[ "${VERIFY_UNSAFE_OUT}" == *"[OK] Verified 4 release image digests."* ]] || fail "expected --allow-unsafe-verify override to succeed, got: ${VERIFY_UNSAFE_OUT}"

# 5. Reject mutable tag-only reference (asserts invalid image reference error, not missing canonical)
TAG_ONLY_DIGESTS="${TMP_TEST_DIR}/tag_only.txt"
cat <<EOF > "${TAG_ONLY_DIGESTS}"
ghcr.io/gke-labs/pod-migration-controller:v0.1.0-alpha
ghcr.io/gke-labs/pod-migration-criu-engine@${DIGEST_ENG}
ghcr.io/gke-labs/pod-migration-criu-agent@${DIGEST_AGT}
ghcr.io/gke-labs/pod-migration-criu-holder@${DIGEST_HLD}
EOF
assert_fails_with "invalid image reference" "tag-only reference" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${TAG_ONLY_DIGESTS}" --dry-run

# 5b. Reject tagged 5th entry beside 4 valid canonical entries (pins DIGEST_REF_REGEX independently)
TAGGED_FIFTH="${TMP_TEST_DIR}/tagged_fifth.txt"
cat <<EOF > "${TAGGED_FIFTH}"
ghcr.io/gke-labs/pod-migration-controller@${DIGEST_CTRL}
ghcr.io/gke-labs/pod-migration-criu-engine@${DIGEST_ENG}
ghcr.io/gke-labs/pod-migration-criu-agent@${DIGEST_AGT}
ghcr.io/gke-labs/pod-migration-criu-holder@${DIGEST_HLD}
ghcr.io/gke-labs/pod-migration-controller:v0.1.0-alpha
EOF
assert_fails_with "invalid image reference" "tagged 5th entry beside 4 valid entries" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${TAGGED_FIFTH}" --dry-run

# 6. Reject tag+digest reference (must be pure immutable digest ref)
TAG_AND_DIGEST="${TMP_TEST_DIR}/tag_and_digest.txt"
cat <<EOF > "${TAG_AND_DIGEST}"
ghcr.io/gke-labs/pod-migration-controller:v0.1.0-alpha@${DIGEST_CTRL}
ghcr.io/gke-labs/pod-migration-criu-engine@${DIGEST_ENG}
ghcr.io/gke-labs/pod-migration-criu-agent@${DIGEST_AGT}
ghcr.io/gke-labs/pod-migration-criu-holder@${DIGEST_HLD}
EOF
assert_fails_with "invalid image reference" "tag+digest reference" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${TAG_AND_DIGEST}" --dry-run

# 6b. Reject extra 5th unrelated valid-digest image
EXTRA_IMAGE="${TMP_TEST_DIR}/extra_image.txt"
cat <<EOF > "${EXTRA_IMAGE}"
ghcr.io/gke-labs/pod-migration-controller@${DIGEST_CTRL}
ghcr.io/gke-labs/pod-migration-criu-engine@${DIGEST_ENG}
ghcr.io/gke-labs/pod-migration-criu-agent@${DIGEST_AGT}
ghcr.io/gke-labs/pod-migration-criu-holder@${DIGEST_HLD}
docker.io/someoneelse/unrelated@${DIGEST_EXTRA}
EOF
assert_fails_with "not one of the 4 canonical release images" "extra 5th unrelated image" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${EXTRA_IMAGE}" --dry-run

# 6c. Reject foreign registry even with all 4 canonical image names
FOREIGN_REG="${TMP_TEST_DIR}/foreign_registry.txt"
cat <<EOF > "${FOREIGN_REG}"
docker.io/attacker/pod-migration-controller@${DIGEST_CTRL}
docker.io/attacker/pod-migration-criu-engine@${DIGEST_ENG}
docker.io/attacker/pod-migration-criu-agent@${DIGEST_AGT}
docker.io/attacker/pod-migration-criu-holder@${DIGEST_HLD}
EOF
assert_fails_with "unexpected registry" "foreign registry" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${FOREIGN_REG}" --dry-run

# 6d. Reject malformed digest refs (uppercase hex, short digest, trailing slash, double slash, leading dash)
for bad_ref in \
  "ghcr.io/gke-labs/pod-migration-controller@sha256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA" \
  "ghcr.io/gke-labs/pod-migration-controller@sha256:111111111111111111111111111111111111111111111111111111111111111" \
  "ghcr.io/gke-labs/pod-migration-controller/@${DIGEST_CTRL}" \
  "ghcr.io/gke-labs//pod-migration-controller@${DIGEST_CTRL}" \
  "-ghcr.io/gke-labs/pod-migration-controller@${DIGEST_CTRL}"; do
  BAD_REF_FILE="${TMP_TEST_DIR}/bad_ref.txt"
  cat <<EOF > "${BAD_REF_FILE}"
${bad_ref}
ghcr.io/gke-labs/pod-migration-criu-engine@${DIGEST_ENG}
ghcr.io/gke-labs/pod-migration-criu-agent@${DIGEST_AGT}
ghcr.io/gke-labs/pod-migration-criu-holder@${DIGEST_HLD}
EOF
  assert_fails_with "invalid image reference" "malformed ref '${bad_ref}'" \
    env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
    "${TARGET_SCRIPT}" --mode sign --digests-file "${BAD_REF_FILE}" --dry-run
done

# 7. Reject empty digest file (including comments/whitespace only)
EMPTY_DIGESTS="${TMP_TEST_DIR}/empty.txt"
cat <<'EOF' > "${EMPTY_DIGESTS}"
# only comments and whitespace

EOF
assert_fails_with "digests file is empty" "empty digests file" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${EMPTY_DIGESTS}" --dry-run

# 8. Reject missing canonical release image digests
MISSING_IMAGE_DIGESTS="${TMP_TEST_DIR}/missing_image.txt"
cat <<EOF > "${MISSING_IMAGE_DIGESTS}"
ghcr.io/gke-labs/pod-migration-controller@${DIGEST_CTRL}
ghcr.io/gke-labs/pod-migration-criu-engine@${DIGEST_ENG}
ghcr.io/gke-labs/pod-migration-criu-agent@${DIGEST_AGT}
EOF
assert_fails_with "pod-migration-criu-holder" "missing canonical image" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${MISSING_IMAGE_DIGESTS}" --dry-run

# 9. Reject duplicate canonical image entries
DUP_DIGESTS="${TMP_TEST_DIR}/dup_image.txt"
cat <<EOF > "${DUP_DIGESTS}"
ghcr.io/gke-labs/pod-migration-controller@${DIGEST_CTRL}
ghcr.io/gke-labs/pod-migration-controller@${DIGEST_CTRL}
ghcr.io/gke-labs/pod-migration-criu-engine@${DIGEST_ENG}
ghcr.io/gke-labs/pod-migration-criu-agent@${DIGEST_AGT}
ghcr.io/gke-labs/pod-migration-criu-holder@${DIGEST_HLD}
EOF
assert_fails_with "duplicate image entry" "duplicate image entry" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${DUP_DIGESTS}" --dry-run

# 10. Reject verify mode without identity/--version, with unsafe patterns/issuers, or with --bundle-dir
: > "${COSIGN_LOG}"
assert_fails_with "either --version or --cert-identity-regexp is required" "verify without identity or --version" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode verify --digests-file "${VALID_DIGESTS}" --cert-oidc-issuer "${CERT_ISSUER}"

assert_fails_with "cannot be used together" "verify with both --version and --cert-identity-regexp" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode verify --digests-file "${VALID_DIGESTS}" --version v0.1.0-alpha --cert-identity-regexp "${CERT_ID_REGEX}"

assert_fails_with "invalid --version" "verify with non-SemVer --version" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode verify --digests-file "${VALID_DIGESTS}" --version not-a-version

assert_fails_with "unsafe --cert-oidc-issuer" "verify with non-GitHub OIDC issuer" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode verify --digests-file "${VALID_DIGESTS}" \
  --cert-identity-regexp "${CERT_ID_REGEX}" --cert-oidc-issuer "https://evil.example"

assert_fails_with "must be anchored" "verify with unanchored identity regexp" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode verify --digests-file "${VALID_DIGESTS}" \
  --cert-identity-regexp 'https://github\.com/gke-labs/pod-migration/\.github/workflows/release\.yaml@refs/tags/v0\.1\.0-alpha'

assert_fails_with "wildcards '.*'/'.+' and '|' alternation are refused" "verify with wildcard '.*'" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode verify --digests-file "${VALID_DIGESTS}" \
  --cert-identity-regexp '^https://github\.com/gke-labs/pod-migration/\.github/workflows/release\.yaml@refs/tags/v.*$'

assert_fails_with "wildcards '.*'/'.+' and '|' alternation are refused" "verify with bare '^.*$'" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode verify --digests-file "${VALID_DIGESTS}" \
  --cert-identity-regexp '^.*$'

assert_fails_with "wildcards '.*'/'.+' and '|' alternation are refused" "verify with '|' alternation bypass" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode verify --digests-file "${VALID_DIGESTS}" \
  --cert-identity-regexp '^https://github\.com/gke-labs/pod-migration/\.github/workflows/release\.yaml@refs/tags/v0\.1\.0-alpha|https://evil\.example$'

assert_fails_with "must target" "verify with foreign repo identity" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode verify --digests-file "${VALID_DIGESTS}" \
  --cert-identity-regexp '^https://github\.com/evil/pod-migration/\.github/workflows/release\.yaml@refs/tags/v0\.1\.0-alpha$'

if [[ -s "${COSIGN_LOG}" ]]; then
  fail "expected zero cosign invocations when verify safety checks fail, got: $(cat "${COSIGN_LOG}")"
fi

assert_fails_with "--bundle-dir is only supported in sign mode" "verify with --bundle-dir" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode verify --digests-file "${VALID_DIGESTS}" \
  --cert-identity-regexp "${CERT_ID_REGEX}" --cert-oidc-issuer "${CERT_ISSUER}" \
  --bundle-dir "${BUNDLE_DIR}"

# 10b. Reject old cosign (< v3.0.3) lacking --bundle before signing the first image
: > "${COSIGN_LOG}"
assert_fails_with "does not support 'cosign sign --bundle'" "old cosign without --bundle" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" COSIGN_OLD_VERSION=1 \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${VALID_DIGESTS}" --bundle-dir "${TMP_TEST_DIR}/old-bundles"
if [[ -s "${COSIGN_LOG}" ]]; then
  fail "expected zero cosign sign invocations when --bundle check fails, got: $(cat "${COSIGN_LOG}")"
fi

# 10c. Reject empty or flag-shaped option values (must not swallow --dry-run) and mode-mismatched / unknown flags
: > "${COSIGN_LOG}"
assert_fails_with "requires a non-empty value" "flag-shaped value swallowing --dry-run" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${VALID_DIGESTS}" --cert-oidc-issuer --dry-run
if [[ -s "${COSIGN_LOG}" ]]; then
  fail "expected zero cosign invocations when --dry-run would be swallowed, got: $(cat "${COSIGN_LOG}")"
fi

assert_fails_with "requires a non-empty value" "empty --bundle-dir" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${VALID_DIGESTS}" --bundle-dir "" --dry-run

assert_fails_with "--cert-oidc-issuer is only supported in verify mode" "oidc issuer in sign mode" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${VALID_DIGESTS}" --cert-oidc-issuer "${CERT_ISSUER}" --dry-run

assert_fails_with "--cert-identity-regexp is only supported in verify mode" "identity regexp in sign mode" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${VALID_DIGESTS}" --cert-identity-regexp "${CERT_ID_REGEX}" --dry-run

assert_fails_with "--version is only supported in verify mode" "--version in sign mode" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${VALID_DIGESTS}" --version v0.1.0-alpha --dry-run

assert_fails_with "--allow-unsafe-verify is only supported in verify mode" "--allow-unsafe-verify in sign mode" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${VALID_DIGESTS}" --allow-unsafe-verify --dry-run

assert_fails_with "unsupported --mode" "bad --mode" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode bogus --digests-file "${VALID_DIGESTS}"

assert_fails_with "unknown option" "unknown option" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${VALID_DIGESTS}" --bogus

# 11. Propagate cosign failure in sign and verify modes
: > "${COSIGN_LOG}"
assert_fails_with "stub cosign failure for pod-migration-criu-agent" "cosign sign failure propagation" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" COSIGN_FAIL_ON="pod-migration-criu-agent" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${VALID_DIGESTS}"

: > "${COSIGN_LOG}"
assert_fails_with "stub cosign failure for pod-migration-criu-holder" "cosign verify failure propagation" \
  env PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" COSIGN_FAIL_ON="pod-migration-criu-holder" \
  "${TARGET_SCRIPT}" --mode verify \
  --digests-file "${VALID_DIGESTS}" \
  --cert-identity-regexp "${CERT_ID_REGEX}" \
  --cert-oidc-issuer "${CERT_ISSUER}"

echo "PASS: all sign_images unit tests passed."
