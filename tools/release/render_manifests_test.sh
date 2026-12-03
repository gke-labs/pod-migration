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
REGISTRY="gke-labs" IMAGE_REGISTRY="gke-labs" "${TARGET_SCRIPT}" --version v0.2.0-alpha.1 --output-dir "${TAG_OUT_1}" >/dev/null
env -u REGISTRY -u IMAGE_REGISTRY "${TARGET_SCRIPT}" --version v0.2.0-alpha.1 --output-dir "${TAG_OUT_2}" >/dev/null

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
"${TARGET_SCRIPT}" \
  --version v1.2.3 \
  --registry us-docker.pkg.dev/example-proj/pod-migration \
  --digests-file "${DIGESTS_FILE}" \
  --workload-pool example-proj.svc.id.goog \
  --identity-provider https://container.googleapis.com/v1/projects/example-proj/locations/us-central1/clusters/demo \
  --output-dir "${DIGEST_OUT}" >/dev/null

for f in install.yaml controller-install.yaml criu-engine-install.yaml; do
  verify_checksum "${DIGEST_OUT}" "${f}"
  if grep -q '<YOUR_' "${DIGEST_OUT}/${f}"; then
    echo "FAIL: unexpected <YOUR_ placeholder in ${f} when workload identity flags are set" >&2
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

# 8. Failure when digests file is missing one of the 4 images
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

# 9. Rendering with --images-manifest (images.json array schema) and --output (default --pin-digests true)
GIT_STATUS_BEFORE=""
if command -v git >/dev/null 2>&1 && git -C "${REPO_ROOT}" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  GIT_STATUS_BEFORE="$(git -C "${REPO_ROOT}" status --porcelain)"
fi

IMAGES_JSON_ARRAY="${TMP_TEST_DIR}/images-array.json"
cat > "${IMAGES_JSON_ARRAY}" <<EOF
{
  "version": "v0.3.0-rc.1",
  "registry": "ghcr.io/gke-labs",
  "images": [
    {
      "component": "pod-migration-controller",
      "repository": "ghcr.io/gke-labs/pod-migration-controller",
      "tag": "v0.3.0-rc.1",
      "digest": "${D_CTRL}",
      "ref": "ghcr.io/gke-labs/pod-migration-controller:v0.3.0-rc.1@${D_CTRL}"
    },
    {
      "component": "pod-migration-criu-engine",
      "repository": "ghcr.io/gke-labs/pod-migration-criu-engine",
      "tag": "v0.3.0-rc.1",
      "digest": "${D_ENG}",
      "ref": "ghcr.io/gke-labs/pod-migration-criu-engine:v0.3.0-rc.1@${D_ENG}"
    },
    {
      "component": "pod-migration-criu-agent",
      "repository": "ghcr.io/gke-labs/pod-migration-criu-agent",
      "tag": "v0.3.0-rc.1",
      "digest": "${D_AGT}",
      "ref": "ghcr.io/gke-labs/pod-migration-criu-agent:v0.3.0-rc.1@${D_AGT}"
    },
    {
      "component": "pod-migration-criu-holder",
      "repository": "ghcr.io/gke-labs/pod-migration-criu-holder",
      "tag": "v0.3.0-rc.1",
      "digest": "${D_HLD}",
      "ref": "ghcr.io/gke-labs/pod-migration-criu-holder:v0.3.0-rc.1@${D_HLD}"
    }
  ]
}
EOF

OUT_FILE_1="${TMP_TEST_DIR}/out-json-1/install.yaml"
OUT_FILE_2="${TMP_TEST_DIR}/out-json-2/install.yaml"
"${TARGET_SCRIPT}" \
  --version v0.3.0-rc.1 \
  --images-manifest "${IMAGES_JSON_ARRAY}" \
  --output "${OUT_FILE_1}" >/dev/null
"${TARGET_SCRIPT}" \
  --version v0.3.0-rc.1 \
  --images-manifest "${IMAGES_JSON_ARRAY}" \
  --output "${OUT_FILE_2}" \
  --pin-digests true >/dev/null

[[ -f "${OUT_FILE_1}" ]] || { echo "FAIL: missing ${OUT_FILE_1}" >&2; exit 1; }
if ! cmp -s "${OUT_FILE_1}" "${OUT_FILE_2}"; then
  echo "FAIL: non-deterministic output for --images-manifest --output" >&2
  exit 1
fi
for expected in \
  "image: ghcr.io/gke-labs/pod-migration-controller:v0.3.0-rc.1@${D_CTRL}" \
  "image: ghcr.io/gke-labs/pod-migration-criu-engine:v0.3.0-rc.1@${D_ENG}" \
  "image: ghcr.io/gke-labs/pod-migration-criu-agent:v0.3.0-rc.1@${D_AGT}" \
  "--holder-image=ghcr.io/gke-labs/pod-migration-criu-holder:v0.3.0-rc.1@${D_HLD}"; do
  if ! grep -Fq -- "${expected}" "${OUT_FILE_1}"; then
    echo "FAIL: images.json rendered install.yaml missing expected ref: ${expected}" >&2
    exit 1
  fi
done
if grep -qE '<YOUR_[^[:space:]>]*_IMAGE>' "${OUT_FILE_1}" || grep -q ':latest' "${OUT_FILE_1}"; then
  echo "FAIL: images.json rendered install.yaml contains placeholder or :latest" >&2
  exit 1
fi

# 10. Rendering with --images-manifest (map schema) and --pin-digests false
IMAGES_JSON_MAP="${TMP_TEST_DIR}/images-map.json"
cat > "${IMAGES_JSON_MAP}" <<EOF
{
  "version": "v0.3.0-rc.1",
  "images": {
    "pod-migration-controller": "ghcr.io/gke-labs/pod-migration-controller:v0.3.0-rc.1@${D_CTRL}",
    "pod-migration-criu-engine": "ghcr.io/gke-labs/pod-migration-criu-engine:v0.3.0-rc.1@${D_ENG}",
    "pod-migration-criu-agent": "ghcr.io/gke-labs/pod-migration-criu-agent:v0.3.0-rc.1@${D_AGT}",
    "pod-migration-criu-holder": "ghcr.io/gke-labs/pod-migration-criu-holder:v0.3.0-rc.1@${D_HLD}"
  }
}
EOF

OUT_FILE_NOPIN="${TMP_TEST_DIR}/out-nopin/install.yaml"
"${TARGET_SCRIPT}" \
  --version v0.3.0-rc.1 \
  --images-manifest "${IMAGES_JSON_MAP}" \
  --output "${OUT_FILE_NOPIN}" \
  --pin-digests false >/dev/null

if grep -q '@sha256:' "${OUT_FILE_NOPIN}"; then
  echo "FAIL: expected --pin-digests false to omit @sha256: digests" >&2
  exit 1
fi
for expected in \
  "image: ghcr.io/gke-labs/pod-migration-controller:v0.3.0-rc.1" \
  "image: ghcr.io/gke-labs/pod-migration-criu-engine:v0.3.0-rc.1" \
  "image: ghcr.io/gke-labs/pod-migration-criu-agent:v0.3.0-rc.1" \
  "--holder-image=ghcr.io/gke-labs/pod-migration-criu-holder:v0.3.0-rc.1"; do
  if ! grep -Fq -- "${expected}" "${OUT_FILE_NOPIN}"; then
    echo "FAIL: --pin-digests false install.yaml missing expected ref: ${expected}" >&2
    exit 1
  fi
done

# 11. Failure cases for --images-manifest and --pin-digests
if "${TARGET_SCRIPT}" --version v0.3.0-rc.1 --images-manifest "${IMAGES_JSON_ARRAY}" --output "${TMP_TEST_DIR}/bad-pin.yaml" --pin-digests maybe >/dev/null 2>&1; then
  echo "FAIL: expected render_manifests.sh to reject invalid --pin-digests value" >&2
  exit 1
fi
if "${TARGET_SCRIPT}" --version v0.3.0-rc.1 --images-manifest "${IMAGES_JSON_ARRAY}" --digests-file "${DIGESTS_FILE}" --output "${TMP_TEST_DIR}/both.yaml" >/dev/null 2>&1; then
  echo "FAIL: expected render_manifests.sh to reject both --images-manifest and --digests-file" >&2
  exit 1
fi

MISSING_COMP_JSON="${TMP_TEST_DIR}/images-missing-comp.json"
cat > "${MISSING_COMP_JSON}" <<EOF
{
  "images": {
    "pod-migration-controller": "ghcr.io/gke-labs/pod-migration-controller:v0.3.0-rc.1@${D_CTRL}",
    "pod-migration-criu-engine": "ghcr.io/gke-labs/pod-migration-criu-engine:v0.3.0-rc.1@${D_ENG}",
    "pod-migration-criu-agent": "ghcr.io/gke-labs/pod-migration-criu-agent:v0.3.0-rc.1@${D_AGT}"
  }
}
EOF
if "${TARGET_SCRIPT}" --version v0.3.0-rc.1 --images-manifest "${MISSING_COMP_JSON}" --output "${TMP_TEST_DIR}/missing-comp.yaml" >/dev/null 2>&1; then
  echo "FAIL: expected render_manifests.sh to fail when images.json misses a component" >&2
  exit 1
fi

PLACEHOLDER_JSON="${TMP_TEST_DIR}/images-placeholder.json"
cat > "${PLACEHOLDER_JSON}" <<EOF
{
  "images": {
    "pod-migration-controller": "<YOUR_CONTROLLER_IMAGE>",
    "pod-migration-criu-engine": "ghcr.io/gke-labs/pod-migration-criu-engine:v0.3.0-rc.1@${D_ENG}",
    "pod-migration-criu-agent": "ghcr.io/gke-labs/pod-migration-criu-agent:v0.3.0-rc.1@${D_AGT}",
    "pod-migration-criu-holder": "ghcr.io/gke-labs/pod-migration-criu-holder:v0.3.0-rc.1@${D_HLD}"
  }
}
EOF
if "${TARGET_SCRIPT}" --version v0.3.0-rc.1 --images-manifest "${PLACEHOLDER_JSON}" --output "${TMP_TEST_DIR}/placeholder-json.yaml" >/dev/null 2>&1; then
  echo "FAIL: expected render_manifests.sh to reject <YOUR_CONTROLLER_IMAGE> in images.json" >&2
  exit 1
fi

LATEST_JSON="${TMP_TEST_DIR}/images-latest.json"
cat > "${LATEST_JSON}" <<EOF
{
  "images": {
    "pod-migration-controller": "ghcr.io/gke-labs/pod-migration-controller:latest@${D_CTRL}",
    "pod-migration-criu-engine": "ghcr.io/gke-labs/pod-migration-criu-engine:v0.3.0-rc.1@${D_ENG}",
    "pod-migration-criu-agent": "ghcr.io/gke-labs/pod-migration-criu-agent:v0.3.0-rc.1@${D_AGT}",
    "pod-migration-criu-holder": "ghcr.io/gke-labs/pod-migration-criu-holder:v0.3.0-rc.1@${D_HLD}"
  }
}
EOF
if "${TARGET_SCRIPT}" --version v0.3.0-rc.1 --images-manifest "${LATEST_JSON}" --output "${TMP_TEST_DIR}/latest-json.yaml" >/dev/null 2>&1; then
  echo "FAIL: expected render_manifests.sh to reject :latest in images.json" >&2
  exit 1
fi

# 12. Post-render guard fails when fixture introduces controller:latest
CTRL_LATEST_SRC="${TMP_TEST_DIR}/ctrl-latest-source"
mkdir -p "${CTRL_LATEST_SRC}/controller/config/crd/bases" "${CTRL_LATEST_SRC}/engines/criu/deploy"
cp "${REPO_ROOT}/controller/config/crd/bases/"*.yaml "${CTRL_LATEST_SRC}/controller/config/crd/bases/"
cp "${REPO_ROOT}/controller/deploy.yaml" "${CTRL_LATEST_SRC}/controller/deploy.yaml"
cp "${REPO_ROOT}/engines/criu/deploy/crds.yaml" "${CTRL_LATEST_SRC}/engines/criu/deploy/crds.yaml"
cp "${REPO_ROOT}/engines/criu/deploy/deploy.yaml" "${CTRL_LATEST_SRC}/engines/criu/deploy/deploy.yaml"
sed -i 's|<YOUR_CONTROLLER_IMAGE>|controller:latest|' "${CTRL_LATEST_SRC}/controller/deploy.yaml"

if "${TARGET_SCRIPT}" --version v0.3.0-rc.1 --images-manifest "${IMAGES_JSON_ARRAY}" --source-root "${CTRL_LATEST_SRC}" --output "${TMP_TEST_DIR}/ctrl-latest.yaml" >/dev/null 2>&1; then
  echo "FAIL: expected post-render guard to fail when fixture introduces controller:latest" >&2
  exit 1
fi
if [[ -f "${TMP_TEST_DIR}/ctrl-latest.yaml" ]]; then
  echo "FAIL: expected no output file written on failed post-render guard" >&2
  exit 1
fi

# 13. Verify working tree remains clean after script execution
if command -v git >/dev/null 2>&1 && git -C "${REPO_ROOT}" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  GIT_STATUS_AFTER="$(git -C "${REPO_ROOT}" status --porcelain)"
  if [[ "${GIT_STATUS_BEFORE}" != "${GIT_STATUS_AFTER}" ]]; then
    echo "FAIL: working tree changed after render_manifests.sh execution" >&2
    exit 1
  fi
fi

echo "PASS: all render_manifests tests passed."
