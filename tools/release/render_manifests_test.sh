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
# Unit tests for tools/release/render_manifests.sh.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
TARGET_SCRIPT="${SCRIPT_DIR}/render_manifests.sh"

echo "Running render_manifests unit tests..."

TMP_TEST_DIR="$(mktemp -d "${TMPDIR:-/tmp}/render-manifests-test.XXXXXX")"
trap 'rm -rf "${TMP_TEST_DIR}"' EXIT

verify_checksum() {
  local dir="$1"
  local name="$2"
  if command -v sha256sum >/dev/null 2>&1; then
    (cd "${dir}" && sha256sum -c "${name}.sha256" >/dev/null)
  else
    (cd "${dir}" && shasum -a 256 -c "${name}.sha256" >/dev/null)
  fi
}

# 1. --help exits 0
"${TARGET_SCRIPT}" --help >/dev/null

# 2. Tag-only rendering with default registry (ignoring exported REGISTRY/IMAGE_REGISTRY) and determinism check
TAG_OUT_1="${TMP_TEST_DIR}/tag-out-1"
TAG_OUT_2="${TMP_TEST_DIR}/tag-out-2"
env -u EVICTION_WEBHOOK_PATH_SECRET -u MUTATING_WEBHOOK_PATH_SECRET REGISTRY="gke-labs" IMAGE_REGISTRY="gke-labs" "${TARGET_SCRIPT}" --version v0.2.0-alpha.1 --output-dir "${TAG_OUT_1}" >/dev/null
env -u REGISTRY -u IMAGE_REGISTRY -u EVICTION_WEBHOOK_PATH_SECRET -u MUTATING_WEBHOOK_PATH_SECRET "${TARGET_SCRIPT}" --version v0.2.0-alpha.1 --output-dir "${TAG_OUT_2}" >/dev/null

for f in install.yaml controller-install.yaml criu-engine-install.yaml; do
  [[ -f "${TAG_OUT_1}/${f}" ]] || { echo "FAIL: missing ${f}" >&2; exit 1; }
  [[ -f "${TAG_OUT_1}/${f}.sha256" ]] || { echo "FAIL: missing ${f}.sha256" >&2; exit 1; }
  verify_checksum "${TAG_OUT_1}" "${f}"
  if ! cmp -s "${TAG_OUT_1}/${f}" "${TAG_OUT_2}/${f}"; then
    echo "FAIL: non-deterministic output for ${f}" >&2
    exit 1
  fi
  if grep -qE '<YOUR_[^[:space:]>]*_IMAGE>' "${TAG_OUT_1}/${f}"; then
    echo "FAIL: unexpected <YOUR_*_IMAGE> placeholder in ${f}" >&2
    exit 1
  fi
  if grep -q ':latest' "${TAG_OUT_1}/${f}"; then
    echo "FAIL: unexpected :latest tag in ${f}" >&2
    exit 1
  fi
done

if ! grep -Fq '<YOUR_WORKLOAD_POOL>' "${TAG_OUT_1}/criu-engine-install.yaml" || \
   ! grep -Fq '<YOUR_IDENTITY_PROVIDER>' "${TAG_OUT_1}/criu-engine-install.yaml"; then
  echo "FAIL: expected <YOUR_WORKLOAD_POOL> and <YOUR_IDENTITY_PROVIDER> to remain by default" >&2
  exit 1
fi

# Without the webhook path secrets, the controller and CRIU manifests keep their
# placeholders: eviction and mutating in controller-install.yaml, CRIU in
# criu-engine-install.yaml, and all three in install.yaml.
for f in controller-install.yaml install.yaml; do
  for placeholder_count in "<YOUR_EVICTION_WEBHOOK_PATH_SECRET>:2" "<YOUR_MUTATING_WEBHOOK_PATH_SECRET>:5"; do
    placeholder="${placeholder_count%:*}"
    count="$(grep -o -F "${placeholder}" "${TAG_OUT_1}/${f}" | wc -l | tr -d ' ')"
    if [[ "${count}" != "${placeholder_count##*:}" ]]; then
      echo "FAIL: expected ${placeholder_count##*:} ${placeholder} placeholders in ${f} by default, found ${count}" >&2
      exit 1
    fi
  done
done
for f in criu-engine-install.yaml install.yaml; do
  count="$(grep -o -F '<YOUR_WEBHOOK_PATH_SECRET>' "${TAG_OUT_1}/${f}" | wc -l | tr -d ' ')"
  if [[ "${count}" != "2" ]]; then
    echo "FAIL: expected 2 <YOUR_WEBHOOK_PATH_SECRET> placeholders in ${f} by default, found ${count}" >&2
    exit 1
  fi
done

# Webhook path secrets that are merely set in the environment don't reach the
# manifests: only --webhook-path-secrets-from-env renders them.
AMBIENT_OUT="${TMP_TEST_DIR}/ambient-out"
EVICTION_WEBHOOK_PATH_SECRET="9f2c4e6a8b0d1f3e5a7c9b1d3f5e7a9c0b2d4f6e8a1c3e5b7d9f0a2c4e6b8d1f" \
  MUTATING_WEBHOOK_PATH_SECRET="3a5c7e9b1d3f5a7c9e0b2d4f6a8c1e3b5d7f9a0c2e4b6d8f1a3c5e7b9d0f2a4c" \
  "${TARGET_SCRIPT}" --version v0.2.0-alpha.1 --output-dir "${AMBIENT_OUT}" >/dev/null 2>&1
if ! cmp -s "${TAG_OUT_1}/controller-install.yaml" "${AMBIENT_OUT}/controller-install.yaml"; then
  echo "FAIL: webhook path secrets in the environment changed controller-install.yaml without --webhook-path-secrets-from-env" >&2
  exit 1
fi

for expected in \
  "image: ghcr.io/gke-labs/pod-migration-controller:v0.2.0-alpha.1" \
  "image: ghcr.io/gke-labs/pod-migration-criu-engine:v0.2.0-alpha.1" \
  "image: ghcr.io/gke-labs/pod-migration-criu-agent:v0.2.0-alpha.1" \
  "--holder-image=ghcr.io/gke-labs/pod-migration-criu-holder:v0.2.0-alpha.1"; do
  if ! grep -Fq -- "${expected}" "${TAG_OUT_1}/install.yaml"; then
    echo "FAIL: install.yaml missing expected ref: ${expected}" >&2
    exit 1
  fi
done

# 3. Digest-pinned rendering with custom registry
DIGESTS_FILE="${TMP_TEST_DIR}/digests.txt"
D_CTRL="sha256:1111111111111111111111111111111111111111111111111111111111111111"
D_ENG="sha256:2222222222222222222222222222222222222222222222222222222222222222"
D_AGT="sha256:3333333333333333333333333333333333333333333333333333333333333333"
D_HLD="sha256:4444444444444444444444444444444444444444444444444444444444444444"

cat > "${DIGESTS_FILE}" <<EOF
# Release image digests
pod-migration-controller=@${D_CTRL}
pod-migration-criu-engine ${D_ENG}
ghcr.io/gke-labs/pod-migration-criu-agent:v1.2.3@${D_AGT}
pod-migration-criu-holder=${D_HLD}
EOF

DIGEST_OUT="${TMP_TEST_DIR}/digest-out"
DIGEST_LOG="${TMP_TEST_DIR}/digest-run.log"
TEST_EVICTION_SECRET="9f2c4e6a8b0d1f3e5a7c9b1d3f5e7a9c0b2d4f6e8a1c3e5b7d9f0a2c4e6b8d1f"
TEST_MUTATING_SECRET="3a5c7e9b1d3f5a7c9e0b2d4f6a8c1e3b5d7f9a0c2e4b6d8f1a3c5e7b9d0f2a4c"
TEST_CRIU_SECRET="1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2c"
EVICTION_WEBHOOK_PATH_SECRET="${TEST_EVICTION_SECRET}" \
MUTATING_WEBHOOK_PATH_SECRET="${TEST_MUTATING_SECRET}" \
CRIU_WEBHOOK_PATH_SECRET="${TEST_CRIU_SECRET}" "${TARGET_SCRIPT}" \
  --version v1.2.3 \
  --webhook-path-secrets-from-env \
  --registry us-docker.pkg.dev/example-proj/pod-migration \
  --digests-file "${DIGESTS_FILE}" \
  --workload-pool example-proj.svc.id.goog \
  --identity-provider https://container.googleapis.com/v1/projects/example-proj/locations/us-central1/clusters/demo \
  --output-dir "${DIGEST_OUT}" >"${DIGEST_LOG}" 2>&1

for f in install.yaml controller-install.yaml criu-engine-install.yaml; do
  verify_checksum "${DIGEST_OUT}" "${f}"
  if grep -q '<YOUR_' "${DIGEST_OUT}/${f}"; then
    echo "FAIL: unexpected <YOUR_ placeholder in ${f} when workload identity flags and webhook path secrets are set" >&2
    exit 1
  fi
done

# Each webhook path secret lands in the Secret and in its webhooks' paths, and
# the script never prints either.
for expected in \
  "eviction: \"${TEST_EVICTION_SECRET}\"" \
  "mutating: \"${TEST_MUTATING_SECRET}\"" \
  "path: /validate-v1-pod-eviction/${TEST_EVICTION_SECRET}" \
  "path: /mutate-v1-pod-scheduling-gate/${TEST_MUTATING_SECRET}" \
  "path: /mutate-v1-pod-status/${TEST_MUTATING_SECRET}" \
  "path: /mutate-v1-pod-fence/${TEST_MUTATING_SECRET}"; do
  for f in controller-install.yaml install.yaml; do
    if ! grep -Fq -- "${expected}" "${DIGEST_OUT}/${f}"; then
      echo "FAIL: ${f} missing a rendered webhook path secret in: ${expected%%/*}" >&2
      exit 1
    fi
  done
done
for expected in \
  "secret: \"${TEST_CRIU_SECRET}\"" \
  "path: /psengine-restore-inject/${TEST_CRIU_SECRET}"; do
  for f in criu-engine-install.yaml install.yaml; do
    if ! grep -Fq -- "${expected}" "${DIGEST_OUT}/${f}"; then
      echo "FAIL: ${f} missing the rendered CRIU webhook path secret in: ${expected%%/*}" >&2
      exit 1
    fi
  done
done
for secret in "${TEST_EVICTION_SECRET}" "${TEST_MUTATING_SECRET}"; do
  if grep -Fq "${secret}" "${DIGEST_LOG}"; then
    echo "FAIL: render_manifests.sh printed a webhook path secret" >&2
    exit 1
  fi
done

for expected in \
  "image: us-docker.pkg.dev/example-proj/pod-migration/pod-migration-controller:v1.2.3@${D_CTRL}" \
  "image: us-docker.pkg.dev/example-proj/pod-migration/pod-migration-criu-engine:v1.2.3@${D_ENG}" \
  "image: us-docker.pkg.dev/example-proj/pod-migration/pod-migration-criu-agent:v1.2.3@${D_AGT}" \
  "--holder-image=us-docker.pkg.dev/example-proj/pod-migration/pod-migration-criu-holder:v1.2.3@${D_HLD}"; do
  if ! grep -Fq -- "${expected}" "${DIGEST_OUT}/install.yaml"; then
    echo "FAIL: digest-pinned install.yaml missing expected ref: ${expected}" >&2
    exit 1
  fi
done

# 4. Failure when any <YOUR_*_IMAGE> placeholder remains in source manifests
BAD_SRC="${TMP_TEST_DIR}/bad-source"
mkdir -p "${BAD_SRC}/controller/config/crd/bases" "${BAD_SRC}/engines/criu/deploy"
cp "${REPO_ROOT}/controller/config/crd/bases/"*.yaml "${BAD_SRC}/controller/config/crd/bases/"
cp "${REPO_ROOT}/controller/deploy.yaml" "${BAD_SRC}/controller/deploy.yaml"
cp "${REPO_ROOT}/engines/criu/deploy/crds.yaml" "${BAD_SRC}/engines/criu/deploy/crds.yaml"
cp "${REPO_ROOT}/engines/criu/deploy/deploy.yaml" "${BAD_SRC}/engines/criu/deploy/deploy.yaml"

sed -i 's|<YOUR_CONTROLLER_IMAGE>|<YOUR_UNRECOGNIZED_IMAGE>|' \
  "${BAD_SRC}/controller/deploy.yaml"

BAD_OUT="${TMP_TEST_DIR}/bad-out"
if "${TARGET_SCRIPT}" --version v0.1.0-alpha --source-root "${BAD_SRC}" --output-dir "${BAD_OUT}" >/dev/null 2>&1; then
  echo "FAIL: expected render_manifests.sh to fail when <YOUR_UNRECOGNIZED_IMAGE> remains" >&2
  exit 1
fi
if [[ -f "${BAD_OUT}/install.yaml" ]]; then
  echo "FAIL: expected no install.yaml written on failed post-render assertion" >&2
  exit 1
fi

# 5. Failure on unpinned :latest version tag (SemVer check) and post-render :latest guard
if "${TARGET_SCRIPT}" --version latest --output-dir "${TMP_TEST_DIR}/latest-out" >/dev/null 2>&1; then
  echo "FAIL: expected render_manifests.sh to reject --version latest" >&2
  exit 1
fi

LATEST_SRC="${TMP_TEST_DIR}/latest-source"
mkdir -p "${LATEST_SRC}/controller/config/crd/bases" "${LATEST_SRC}/engines/criu/deploy"
cp "${REPO_ROOT}/controller/config/crd/bases/"*.yaml "${LATEST_SRC}/controller/config/crd/bases/"
cp "${REPO_ROOT}/controller/deploy.yaml" "${LATEST_SRC}/controller/deploy.yaml"
cp "${REPO_ROOT}/engines/criu/deploy/crds.yaml" "${LATEST_SRC}/engines/criu/deploy/crds.yaml"
cp "${REPO_ROOT}/engines/criu/deploy/deploy.yaml" "${LATEST_SRC}/engines/criu/deploy/deploy.yaml"
sed -i 's|imagePullPolicy: Always|imagePullPolicy: Always\n          env:\n            - name: SIDECAR_IMAGE\n              value: ghcr.io/gke-labs/helper:latest|' \
  "${LATEST_SRC}/controller/deploy.yaml"

if "${TARGET_SCRIPT}" --version v0.1.0-alpha --source-root "${LATEST_SRC}" --output-dir "${TMP_TEST_DIR}/latest-post-out" >/dev/null 2>&1; then
  echo "FAIL: expected post-render :latest guard to reject :latest image in rendered manifest" >&2
  exit 1
fi

# 6. Failure on unclosed <YOUR_ token next to allowed placeholder, and WI placeholder in controller
UNCLOSED_SRC="${TMP_TEST_DIR}/unclosed-source"
mkdir -p "${UNCLOSED_SRC}/controller/config/crd/bases" "${UNCLOSED_SRC}/engines/criu/deploy"
cp "${REPO_ROOT}/controller/config/crd/bases/"*.yaml "${UNCLOSED_SRC}/controller/config/crd/bases/"
cp "${REPO_ROOT}/controller/deploy.yaml" "${UNCLOSED_SRC}/controller/deploy.yaml"
cp "${REPO_ROOT}/engines/criu/deploy/crds.yaml" "${UNCLOSED_SRC}/engines/criu/deploy/crds.yaml"
cp "${REPO_ROOT}/engines/criu/deploy/deploy.yaml" "${UNCLOSED_SRC}/engines/criu/deploy/deploy.yaml"
sed -i 's|value: <YOUR_WORKLOAD_POOL>|value: <YOUR_WORKLOAD_POOL>-<YOUR_UNCLOSED|' \
  "${UNCLOSED_SRC}/engines/criu/deploy/deploy.yaml"

if "${TARGET_SCRIPT}" --version v0.1.0-alpha --source-root "${UNCLOSED_SRC}" --output-dir "${TMP_TEST_DIR}/unclosed-out" >/dev/null 2>&1; then
  echo "FAIL: expected render_manifests.sh to fail on unclosed <YOUR_ token next to allowed placeholder" >&2
  exit 1
fi

# 7. Failure on invalid --registry and mismatched/empty --workload-pool / --identity-provider
if "${TARGET_SCRIPT}" --version v0.1.0-alpha --registry gke-labs --output-dir "${TMP_TEST_DIR}/bad-reg-out" >/dev/null 2>&1; then
  echo "FAIL: expected render_manifests.sh to reject --registry gke-labs without registry host" >&2
  exit 1
fi
if "${TARGET_SCRIPT}" --version v0.1.0-alpha --workload-pool example.svc.id.goog --output-dir "${TMP_TEST_DIR}/half-wi-out" >/dev/null 2>&1; then
  echo "FAIL: expected render_manifests.sh to require --identity-provider with --workload-pool" >&2
  exit 1
fi
if "${TARGET_SCRIPT}" --version v0.1.0-alpha --workload-pool "" --identity-provider "https://example.com" --output-dir "${TMP_TEST_DIR}/empty-wi-out" >/dev/null 2>&1; then
  echo "FAIL: expected render_manifests.sh to reject empty --workload-pool" >&2
  exit 1
fi

# 8. Failure on webhook path secrets the controller can't use, without printing them
GOOD_SECRET="3a5c7e9b1d3f5a7c9e0b2d4f6a8c1e3b5d7f9a0c2e4b6d8f1a3c5e7b9d0f2a4c"
BAD_SECRET_LOG="${TMP_TEST_DIR}/bad-secret.log"
for bad_secret in \
  "" \
  "0123456789abcdef0123456789abcde" \
  "$(printf 'a%.0s' {1..129})" \
  "9f2c4e6a8b0d1f3e5a7c9b1d3f5e7a9c/b2d4f6e8a1c3e5b7d9f0a2c4e6b8d1f" \
  "9f2c4e6a8b0d1f3e5a7c9b1d3f5e7a9c%2Fb2d4f6e8a1c3e5b7d9f0a2c4e6b8d1f" \
  "9F2C4E6A8B0D1F3E5A7C9B1D3F5E7A9C0B2D4F6E8A1C3E5B7D9F0A2C4E6B8D1F" \
  "9f2c4e6a8b0d1f3e5a7c9b1d3f5e7a9c_b2d4f6e8a1c3e5b7d9f0a2c4e6b8d1f" \
  "-f2c4e6a8b0d1f3e5a7c9b1d3f5e7a9c0b2d4f6e8a1c3e5b7d9f0a2c4e6b8d1f" \
  "<YOUR_EVICTION_WEBHOOK_PATH_SECRET>"; do
  for bad_var in EVICTION_WEBHOOK_PATH_SECRET MUTATING_WEBHOOK_PATH_SECRET CRIU_WEBHOOK_PATH_SECRET; do
    if env EVICTION_WEBHOOK_PATH_SECRET="${GOOD_SECRET}" MUTATING_WEBHOOK_PATH_SECRET="${GOOD_SECRET}0" CRIU_WEBHOOK_PATH_SECRET="${GOOD_SECRET}1" "${bad_var}=${bad_secret}" \
      "${TARGET_SCRIPT}" --version v0.1.0-alpha --webhook-path-secrets-from-env \
      --output-dir "${TMP_TEST_DIR}/bad-secret-out" >"${BAD_SECRET_LOG}" 2>&1; then
      echo "FAIL: expected render_manifests.sh to reject an invalid ${bad_var} (${#bad_secret} characters)" >&2
      exit 1
    fi
    if [[ ${#bad_secret} -ge 16 ]] && grep -Fq -- "${bad_secret}" "${BAD_SECRET_LOG}"; then
      echo "FAIL: render_manifests.sh printed the rejected ${bad_var}" >&2
      exit 1
    fi
  done
done
if EVICTION_WEBHOOK_PATH_SECRET="${GOOD_SECRET}" MUTATING_WEBHOOK_PATH_SECRET="${GOOD_SECRET}" CRIU_WEBHOOK_PATH_SECRET="${GOOD_SECRET}1" \
  "${TARGET_SCRIPT}" --version v0.1.0-alpha --webhook-path-secrets-from-env \
  --output-dir "${TMP_TEST_DIR}/bad-secret-out" >"${BAD_SECRET_LOG}" 2>&1; then
  echo "FAIL: expected render_manifests.sh to reject the same value for eviction and mutating secrets" >&2
  exit 1
fi
if EVICTION_WEBHOOK_PATH_SECRET="${GOOD_SECRET}" MUTATING_WEBHOOK_PATH_SECRET="${GOOD_SECRET}0" CRIU_WEBHOOK_PATH_SECRET="${GOOD_SECRET}" \
  "${TARGET_SCRIPT}" --version v0.1.0-alpha --webhook-path-secrets-from-env \
  --output-dir "${TMP_TEST_DIR}/bad-secret-out" >"${BAD_SECRET_LOG}" 2>&1; then
  echo "FAIL: expected render_manifests.sh to reject the same value for eviction and CRIU secrets" >&2
  exit 1
fi
if EVICTION_WEBHOOK_PATH_SECRET="${GOOD_SECRET}" MUTATING_WEBHOOK_PATH_SECRET="${GOOD_SECRET}0" CRIU_WEBHOOK_PATH_SECRET="${GOOD_SECRET}0" \
  "${TARGET_SCRIPT}" --version v0.1.0-alpha --webhook-path-secrets-from-env \
  --output-dir "${TMP_TEST_DIR}/bad-secret-out" >"${BAD_SECRET_LOG}" 2>&1; then
  echo "FAIL: expected render_manifests.sh to reject the same value for mutating and CRIU secrets" >&2
  exit 1
fi
if grep -Fq -- "${GOOD_SECRET}" "${BAD_SECRET_LOG}"; then
  echo "FAIL: render_manifests.sh printed a webhook path secret" >&2
  exit 1
fi
if [[ -e "${TMP_TEST_DIR}/bad-secret-out/controller-install.yaml" ]]; then
  echo "FAIL: expected no manifests written for invalid webhook path secrets" >&2
  exit 1
fi
for missing in EVICTION_WEBHOOK_PATH_SECRET MUTATING_WEBHOOK_PATH_SECRET CRIU_WEBHOOK_PATH_SECRET; do
  if env EVICTION_WEBHOOK_PATH_SECRET="${GOOD_SECRET}" MUTATING_WEBHOOK_PATH_SECRET="${GOOD_SECRET}0" CRIU_WEBHOOK_PATH_SECRET="${GOOD_SECRET}1" -u "${missing}" \
    "${TARGET_SCRIPT}" --version v0.1.0-alpha --webhook-path-secrets-from-env \
    --output-dir "${TMP_TEST_DIR}/no-secret-out" >/dev/null 2>&1; then
    echo "FAIL: expected --webhook-path-secrets-from-env to fail without ${missing}" >&2
    exit 1
  fi
done

# 9. Failure when digests file is missing one of the 4 images
INCOMPLETE_DIGESTS="${TMP_TEST_DIR}/incomplete-digests.txt"
cat > "${INCOMPLETE_DIGESTS}" <<EOF
pod-migration-controller=${D_CTRL}
pod-migration-criu-engine=${D_ENG}
pod-migration-criu-agent=${D_AGT}
EOF
if "${TARGET_SCRIPT}" --version v1.2.3 --digests-file "${INCOMPLETE_DIGESTS}" --output-dir "${TMP_TEST_DIR}/incomplete-out" >/dev/null 2>&1; then
  echo "FAIL: expected render_manifests.sh to fail when a digest is missing" >&2
  exit 1
fi

echo "PASS: all render_manifests tests passed."
