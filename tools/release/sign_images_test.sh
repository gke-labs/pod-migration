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
# Offline unit tests for tools/release/sign_images.sh using a stubbed cosign binary.

set -euo pipefail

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
echo "cosign $*" >> "${COSIGN_LOG}"
if [[ "${COSIGN_FAIL_ON:-}" != "" && "$*" == *"${COSIGN_FAIL_ON}"* ]]; then
  echo "stub cosign failure for ${COSIGN_FAIL_ON}" >&2
  exit 1
fi
# If --bundle <path> is passed during sign, create a stub bundle file.
if [[ "${1:-}" == "sign" ]]; then
  prev=""
  for arg in "$@"; do
    if [[ "${prev}" == "--bundle" ]]; then
      echo '{"mediaType":"application/vnd.dev.sigstore.bundle+json;version=0.1"}' > "${arg}"
    fi
    prev="${arg}"
  done
fi
echo '{"status":"ok"}'
EOF
chmod +x "${MOCK_BIN_DIR}/cosign"

DIGEST_CTRL="sha256:1111111111111111111111111111111111111111111111111111111111111111"
DIGEST_ENG="sha256:2222222222222222222222222222222222222222222222222222222222222222"
DIGEST_AGT="sha256:3333333333333333333333333333333333333333333333333333333333333333"
DIGEST_HLD="sha256:4444444444444444444444444444444444444444444444444444444444444444"

VALID_DIGESTS="${TMP_TEST_DIR}/digests.txt"
cat <<EOF > "${VALID_DIGESTS}"
# Published release image digests
ghcr.io/gke-labs/pod-migration-controller@${DIGEST_CTRL}
ghcr.io/gke-labs/pod-migration-criu-engine@${DIGEST_ENG}

ghcr.io/gke-labs/pod-migration-criu-agent@${DIGEST_AGT}
ghcr.io/gke-labs/pod-migration-criu-holder@${DIGEST_HLD}
EOF

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

# 1. --help exits 0
"${TARGET_SCRIPT}" --help >/dev/null

# 2. Sign mode signs all 4 immutable digests with cosign sign --yes
: > "${COSIGN_LOG}"
BUNDLE_DIR="${TMP_TEST_DIR}/bundles"
SIGN_OUT="$(PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${VALID_DIGESTS}" --bundle-dir "${BUNDLE_DIR}")"

[[ "${SIGN_OUT}" == *"[OK] Signed 4 release image digests."* ]] || fail "unexpected sign output: ${SIGN_OUT}"
[[ "$(wc -l < "${COSIGN_LOG}")" -eq 4 ]] || fail "expected 4 cosign sign invocations, got: $(cat "${COSIGN_LOG}")"

for img in \
  "pod-migration-controller@${DIGEST_CTRL}" \
  "pod-migration-criu-engine@${DIGEST_ENG}" \
  "pod-migration-criu-agent@${DIGEST_AGT}" \
  "pod-migration-criu-holder@${DIGEST_HLD}"; do
  img_name="${img%%@*}"
  expected="cosign sign --yes --bundle ${BUNDLE_DIR}/${img_name}.sigstore.json ghcr.io/gke-labs/${img}"
  if ! grep -Fxq "${expected}" "${COSIGN_LOG}"; then
    fail "expected '${expected}' in cosign log, got: $(cat "${COSIGN_LOG}")"
  fi
  if [[ ! -f "${BUNDLE_DIR}/${img_name}.sigstore.json" ]]; then
    fail "expected bundle file at ${BUNDLE_DIR}/${img_name}.sigstore.json"
  fi
done

# 3. Dry-run mode validates inputs and prints exact signing commands without invoking cosign
: > "${COSIGN_LOG}"
DRY_OUT="$(PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${VALID_DIGESTS}" --dry-run)"

if [[ -s "${COSIGN_LOG}" ]]; then
  fail "expected no cosign invocations in dry-run mode, got: $(cat "${COSIGN_LOG}")"
fi
for img in \
  "pod-migration-controller@${DIGEST_CTRL}" \
  "pod-migration-criu-engine@${DIGEST_ENG}" \
  "pod-migration-criu-agent@${DIGEST_AGT}" \
  "pod-migration-criu-holder@${DIGEST_HLD}"; do
  expected="[DRY-RUN] cosign sign --yes ghcr.io/gke-labs/${img}"
  if [[ "${DRY_OUT}" != *"${expected}"* ]]; then
    fail "expected '${expected}' in dry-run output, got: ${DRY_OUT}"
  fi
done

# 4. Verify mode calls cosign verify with identity regexp and OIDC issuer for all 4 digests
: > "${COSIGN_LOG}"
CERT_ID_REGEX='^https://github\.com/gke-labs/pod-migration/\.github/workflows/release\.yaml@refs/tags/v.*$'
CERT_ISSUER='https://token.actions.githubusercontent.com'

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
  expected="cosign verify --certificate-identity-regexp ${CERT_ID_REGEX} --certificate-oidc-issuer ${CERT_ISSUER} ghcr.io/gke-labs/${img}"
  if ! grep -Fxq "${expected}" "${COSIGN_LOG}"; then
    fail "expected '${expected}' in cosign log, got: $(cat "${COSIGN_LOG}")"
  fi
done

# 5. Reject mutable tag-only references
TAG_ONLY_DIGESTS="${TMP_TEST_DIR}/tag_only.txt"
cat <<EOF > "${TAG_ONLY_DIGESTS}"
ghcr.io/gke-labs/pod-migration-controller:v0.1.0-alpha
ghcr.io/gke-labs/pod-migration-criu-engine@${DIGEST_ENG}
ghcr.io/gke-labs/pod-migration-criu-agent@${DIGEST_AGT}
ghcr.io/gke-labs/pod-migration-criu-holder@${DIGEST_HLD}
EOF

if PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${TAG_ONLY_DIGESTS}" --dry-run >/dev/null 2>&1; then
  fail "expected mutable tag-only reference to be rejected"
fi

# 6. Reject tag+digest reference (must be pure immutable digest ref)
TAG_AND_DIGEST="${TMP_TEST_DIR}/tag_and_digest.txt"
cat <<EOF > "${TAG_AND_DIGEST}"
ghcr.io/gke-labs/pod-migration-controller:v0.1.0-alpha@${DIGEST_CTRL}
ghcr.io/gke-labs/pod-migration-criu-engine@${DIGEST_ENG}
ghcr.io/gke-labs/pod-migration-criu-agent@${DIGEST_AGT}
ghcr.io/gke-labs/pod-migration-criu-holder@${DIGEST_HLD}
EOF

if PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${TAG_AND_DIGEST}" --dry-run >/dev/null 2>&1; then
  fail "expected tag+digest reference to be rejected"
fi

# 7. Reject empty digest file (including comments/whitespace only)
EMPTY_DIGESTS="${TMP_TEST_DIR}/empty.txt"
cat <<'EOF' > "${EMPTY_DIGESTS}"
# only comments and whitespace

EOF

if PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${EMPTY_DIGESTS}" --dry-run >/dev/null 2>&1; then
  fail "expected empty digests file to be rejected"
fi

# 8. Reject missing canonical release image digests
MISSING_IMAGE_DIGESTS="${TMP_TEST_DIR}/missing_image.txt"
cat <<EOF > "${MISSING_IMAGE_DIGESTS}"
ghcr.io/gke-labs/pod-migration-controller@${DIGEST_CTRL}
ghcr.io/gke-labs/pod-migration-criu-engine@${DIGEST_ENG}
ghcr.io/gke-labs/pod-migration-criu-agent@${DIGEST_AGT}
EOF

MISSING_ERR=""
if MISSING_ERR="$(PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${MISSING_IMAGE_DIGESTS}" --dry-run 2>&1)"; then
  fail "expected missing canonical release image to be rejected"
fi
if [[ "${MISSING_ERR}" != *"pod-migration-criu-holder"* ]]; then
  fail "expected error to mention missing pod-migration-criu-holder, got: ${MISSING_ERR}"
fi

# 9. Reject duplicate canonical image entries
DUP_DIGESTS="${TMP_TEST_DIR}/dup_image.txt"
cat <<EOF > "${DUP_DIGESTS}"
ghcr.io/gke-labs/pod-migration-controller@${DIGEST_CTRL}
ghcr.io/gke-labs/pod-migration-controller@${DIGEST_CTRL}
ghcr.io/gke-labs/pod-migration-criu-engine@${DIGEST_ENG}
ghcr.io/gke-labs/pod-migration-criu-agent@${DIGEST_AGT}
ghcr.io/gke-labs/pod-migration-criu-holder@${DIGEST_HLD}
EOF

if PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${DUP_DIGESTS}" --dry-run >/dev/null 2>&1; then
  fail "expected duplicate image entry to be rejected"
fi

# 10. Reject verify mode without required OIDC flags
if PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode verify --digests-file "${VALID_DIGESTS}" --cert-oidc-issuer "${CERT_ISSUER}" >/dev/null 2>&1; then
  fail "expected verify mode without --cert-identity-regexp to fail"
fi
if PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" \
  "${TARGET_SCRIPT}" --mode verify --digests-file "${VALID_DIGESTS}" --cert-identity-regexp "${CERT_ID_REGEX}" >/dev/null 2>&1; then
  fail "expected verify mode without --cert-oidc-issuer to fail"
fi

# 11. Propagate cosign failure in sign and verify modes
: > "${COSIGN_LOG}"
if PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" COSIGN_FAIL_ON="pod-migration-criu-agent" \
  "${TARGET_SCRIPT}" --mode sign --digests-file "${VALID_DIGESTS}" >/dev/null 2>&1; then
  fail "expected cosign sign failure to propagate"
fi

: > "${COSIGN_LOG}"
if PATH="${MOCK_BIN_DIR}:${PATH}" COSIGN_LOG="${COSIGN_LOG}" COSIGN_FAIL_ON="pod-migration-criu-holder" \
  "${TARGET_SCRIPT}" --mode verify \
  --digests-file "${VALID_DIGESTS}" \
  --cert-identity-regexp "${CERT_ID_REGEX}" \
  --cert-oidc-issuer "${CERT_ISSUER}" >/dev/null 2>&1; then
  fail "expected cosign verify failure to propagate"
fi

echo "PASS: all sign_images unit tests passed."
