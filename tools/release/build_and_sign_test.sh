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
# Offline unit tests for tools/release/build_and_sign.sh using stubbed
# DOCKER_BIN and COSIGN_BIN executables.

set -euo pipefail

# Isolate from caller environment overrides so tests are hermetic.
unset REGISTRY IMAGE_REGISTRY IMAGE_REPO IMAGE_TAG VERSION OCI_IMAGE_SOURCE \
  CONTROLLER_IMAGE_NAME CRIU_ENGINE_IMAGE_NAME CRIU_AGENT_IMAGE_NAME CRIU_HOLDER_IMAGE_NAME \
  DOCKER_BIN COSIGN_BIN

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TARGET_SCRIPT="${SCRIPT_DIR}/build_and_sign.sh"

PASS_COUNT=0
FAIL_COUNT=0

TMP_TEST_DIR="$(mktemp -d "${TMPDIR:-/tmp}/build-and-sign-test.XXXXXX")"
trap 'rm -rf "${TMP_TEST_DIR}"' EXIT

pass() {
  PASS_COUNT=$((PASS_COUNT + 1))
  echo "  PASS: $1"
}

fail() {
  FAIL_COUNT=$((FAIL_COUNT + 1))
  echo "  FAIL: $1" >&2
}

assert_eq() {
  local desc="$1" expected="$2" actual="$3"
  if [[ "${expected}" == "${actual}" ]]; then
    pass "${desc}"
  else
    fail "${desc} (expected='${expected}', actual='${actual}')"
  fi
}

assert_contains() {
  local desc="$1" haystack="$2" needle="$3"
  if [[ "${haystack}" == *"${needle}"* ]]; then
    pass "${desc}"
  else
    fail "${desc} (missing '${needle}')"
  fi
}

assert_fails() {
  local desc="$1"
  shift
  local rc=0
  "$@" >/dev/null 2>&1 || rc=$?
  if [[ "${rc}" -ne 0 ]]; then
    pass "${desc} (exit=${rc})"
  else
    fail "${desc} (expected non-zero exit, got 0)"
  fi
}

# Create stubbed docker and cosign binaries.
MOCK_BIN_DIR="${TMP_TEST_DIR}/mock-bin"
mkdir -p "${MOCK_BIN_DIR}"
MOCK_DOCKER="${MOCK_BIN_DIR}/mock-docker"
MOCK_COSIGN="${MOCK_BIN_DIR}/mock-cosign"

cat <<'EOF' > "${MOCK_DOCKER}"
#!/usr/bin/env bash
set -euo pipefail

echo "docker $*" >> "${MOCK_DOCKER_LOG}"

if [[ "${1:-}" != "buildx" || "${2:-}" != "build" ]]; then
  echo "stub docker: expected 'buildx build', got '$*'" >&2
  exit 1
fi
shift 2

tag=""
meta_file=""
output_arg=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --tag|-t)
      tag="$2"
      shift 2
      ;;
    --metadata-file)
      meta_file="$2"
      shift 2
      ;;
    --output|-o)
      output_arg="$2"
      shift 2
      ;;
    --platform|--file|-f|--label|--build-arg)
      shift 2
      ;;
    --push|--load)
      shift
      ;;
    *)
      shift
      ;;
  esac
done

if [[ -n "${MOCK_DOCKER_FAIL_ON:-}" && "${tag}" == *"${MOCK_DOCKER_FAIL_ON}"* ]]; then
  echo "stub docker build failure on ${tag}" >&2
  exit 1
fi

# Generate a deterministic 64-hex sha256 digest per image tag.
digest_hex="$(python3 -c 'import hashlib, sys; print(hashlib.sha256(sys.argv[1].encode()).hexdigest())' "${tag}")"

if [[ -n "${output_arg}" && "${output_arg}" == type=oci,dest=* ]]; then
  dest_path="${output_arg#type=oci,dest=}"
  mkdir -p "$(dirname "${dest_path}")"
  printf 'mock-oci-archive:%s\n' "${tag}" > "${dest_path}"
fi

if [[ -n "${meta_file}" && "${MOCK_DOCKER_OMIT_DIGEST:-0}" != "1" ]]; then
  printf '{"containerimage.digest":"sha256:%s"}\n' "${digest_hex}" > "${meta_file}"
fi
EOF
chmod +x "${MOCK_DOCKER}"

cat <<'EOF' > "${MOCK_COSIGN}"
#!/usr/bin/env bash
set -euo pipefail

echo "cosign $*" >> "${MOCK_COSIGN_LOG}"

if [[ "${1:-}" != "sign" ]]; then
  echo "stub cosign: expected 'sign', got '$*'" >&2
  exit 1
fi
shift

bundle_path=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --yes)
      shift
      ;;
    --bundle)
      bundle_path="$2"
      shift 2
      ;;
    -*)
      echo "stub cosign: unexpected flag $1" >&2
      exit 1
      ;;
    *)
      break
      ;;
  esac
done

ref="${1:-}"
if [[ -z "${ref}" ]]; then
  echo "stub cosign: missing image ref" >&2
  exit 1
fi

if [[ -n "${MOCK_COSIGN_FAIL_ON:-}" && "${ref}" == *"${MOCK_COSIGN_FAIL_ON}"* ]]; then
  echo "stub cosign sign failure on ${ref}" >&2
  exit 1
fi

if [[ -n "${bundle_path}" ]]; then
  printf '{"mediaType":"application/vnd.dev.sigstore.bundle+json;version=0.1","ref":"%s"}\n' "${ref}" > "${bundle_path}"
fi
EOF
chmod +x "${MOCK_COSIGN}"

echo "Running build_and_sign.sh unit tests..."

# ---------------------------------------------------------------------------
# 1. push-and-sign mode: builds all 4 images with OCI labels, records digests
#    in images.json, and signs every image strictly by @sha256:... digest.
# ---------------------------------------------------------------------------
echo "Test 1: push-and-sign happy path"
T1_DIR="${TMP_TEST_DIR}/t1"
mkdir -p "${T1_DIR}"
T1_DOCKER_LOG="${T1_DIR}/docker.log"
T1_COSIGN_LOG="${T1_DIR}/cosign.log"
T1_IMAGES_JSON="${T1_DIR}/dist/images.json"
T1_BUNDLES="${T1_DIR}/bundles"
: > "${T1_DOCKER_LOG}"
: > "${T1_COSIGN_LOG}"

DOCKER_BIN="${MOCK_DOCKER}" \
COSIGN_BIN="${MOCK_COSIGN}" \
MOCK_DOCKER_LOG="${T1_DOCKER_LOG}" \
MOCK_COSIGN_LOG="${T1_COSIGN_LOG}" \
bash "${TARGET_SCRIPT}" \
  --version v0.1.0-alpha \
  --mode push-and-sign \
  --output "${T1_IMAGES_JSON}" \
  --platforms linux/amd64,linux/arm64 \
  --revision deadbeef1234567890 \
  --created 2026-12-03T00:00:00Z \
  --bundle-dir "${T1_BUNDLES}"

docker_lines="$(wc -l < "${T1_DOCKER_LOG}" | tr -d ' ')"
cosign_lines="$(wc -l < "${T1_COSIGN_LOG}" | tr -d ' ')"
assert_eq "docker buildx invoked 4 times" "4" "${docker_lines}"
assert_eq "cosign sign invoked 4 times" "4" "${cosign_lines}"

docker_log_content="$(cat "${T1_DOCKER_LOG}")"
for comp in pod-migration-controller pod-migration-criu-engine pod-migration-criu-agent pod-migration-criu-holder; do
  assert_contains "docker built ${comp} with expected registry ref" "${docker_log_content}" "--tag ghcr.io/gke-labs/${comp}:v0.1.0-alpha"
done
assert_contains "OCI version label present" "${docker_log_content}" "--label org.opencontainers.image.version=v0.1.0-alpha"
assert_contains "OCI revision label present" "${docker_log_content}" "--label org.opencontainers.image.revision=deadbeef1234567890"
assert_contains "OCI source label present" "${docker_log_content}" "--label org.opencontainers.image.source=https://github.com/gke-labs/pod-migration"
assert_contains "OCI created label present" "${docker_log_content}" "--label org.opencontainers.image.created=2026-12-03T00:00:00Z"
assert_contains "platforms flag passed" "${docker_log_content}" "--platform linux/amd64,linux/arm64"
assert_contains "push flag passed" "${docker_log_content}" "--push"
assert_contains "controller LDFLAGS build-arg passed" "${docker_log_content}" "--build-arg LDFLAGS="

# Verify images.json schema, all 4 components, valid sha256 digests, and digest-pinned refs.
python3 - "${T1_IMAGES_JSON}" "${T1_COSIGN_LOG}" "${T1_BUNDLES}" <<'PY'
import json
import os
import re
import sys

images_json_path, cosign_log_path, bundles_dir = sys.argv[1:4]
with open(images_json_path, "r", encoding="utf-8") as fh:
    data = json.load(fh)

assert data["version"] == "v0.1.0-alpha", f"unexpected version: {data['version']}"
assert data["mode"] == "push-and-sign", f"unexpected mode: {data['mode']}"
assert data["platforms"] == "linux/amd64,linux/arm64"
assert data["revision"] == "deadbeef1234567890"
assert data["created"] == "2026-12-03T00:00:00Z"
assert data["source"] == "https://github.com/gke-labs/pod-migration"

expected_components = [
    "pod-migration-controller",
    "pod-migration-criu-engine",
    "pod-migration-criu-agent",
    "pod-migration-criu-holder",
]
images = data["images"]
assert sorted(images.keys()) == sorted(expected_components), f"unexpected keys: {list(images.keys())}"

digest_re = re.compile(r"^sha256:[0-9a-f]{64}$")
signed_refs = []
for comp in expected_components:
    entry = images[comp]
    expected_image = f"ghcr.io/gke-labs/{comp}"
    assert entry["image"] == expected_image, f"{comp}: unexpected image {entry['image']}"
    assert entry["tag"] == "v0.1.0-alpha", f"{comp}: unexpected tag {entry['tag']}"
    assert digest_re.match(entry["digest"]), f"{comp}: invalid digest {entry['digest']}"
    expected_ref = f"{expected_image}@{entry['digest']}"
    assert entry["ref_with_digest"] == expected_ref, f"{comp}: unexpected ref_with_digest {entry['ref_with_digest']}"
    assert entry["signed"] is True, f"{comp}: expected signed=true"
    bundle_file = os.path.join(bundles_dir, f"{comp}.sigstore.json")
    assert os.path.isfile(bundle_file), f"{comp}: missing bundle file {bundle_file}"
    signed_refs.append(expected_ref)

with open(cosign_log_path, "r", encoding="utf-8") as fh:
    cosign_lines = [line.strip() for line in fh if line.strip()]

assert len(cosign_lines) == 4, f"expected 4 cosign invocations, got {len(cosign_lines)}"
for line, expected_ref in zip(cosign_lines, signed_refs):
    assert line.startswith("cosign sign --yes "), f"unexpected cosign args: {line}"
    assert line.endswith(f" {expected_ref}"), f"expected cosign to sign {expected_ref}, got: {line}"
    assert ":v0.1.0-alpha" not in line, f"cosign must never sign mutable tag: {line}"
PY
pass "images.json schema, digests, bundles, and digest-only cosign invocations verified"

# ---------------------------------------------------------------------------
# 2. build-local mode: exports OCI archives, never pushes, never calls cosign.
# ---------------------------------------------------------------------------
echo "Test 2: build-local mode (OCI archives)"
T2_DIR="${TMP_TEST_DIR}/t2"
mkdir -p "${T2_DIR}"
T2_DOCKER_LOG="${T2_DIR}/docker.log"
T2_COSIGN_LOG="${T2_DIR}/cosign.log"
T2_IMAGES_JSON="${T2_DIR}/images.json"
: > "${T2_DOCKER_LOG}"
: > "${T2_COSIGN_LOG}"

DOCKER_BIN="${MOCK_DOCKER}" \
COSIGN_BIN="${MOCK_COSIGN}" \
MOCK_DOCKER_LOG="${T2_DOCKER_LOG}" \
MOCK_COSIGN_LOG="${T2_COSIGN_LOG}" \
bash "${TARGET_SCRIPT}" \
  --version v0.2.0 \
  --mode build-local \
  --output "${T2_IMAGES_JSON}" \
  --platforms linux/amd64,linux/arm64

assert_eq "build-local invokes docker 4 times" "4" "$(wc -l < "${T2_DOCKER_LOG}" | tr -d ' ')"
assert_eq "build-local never invokes cosign" "0" "$(wc -l < "${T2_COSIGN_LOG}" | tr -d ' ')"
t2_docker_log="$(cat "${T2_DOCKER_LOG}")"
assert_contains "build-local exports OCI archives" "${t2_docker_log}" "--output type=oci,dest=${T2_DIR}/oci-archives/pod-migration-controller.oci.tar"
if [[ "${t2_docker_log}" == *"--push"* ]]; then
  fail "build-local must not pass --push"
else
  pass "build-local does not pass --push"
fi

for comp in pod-migration-controller pod-migration-criu-engine pod-migration-criu-agent pod-migration-criu-holder; do
  if [[ -f "${T2_DIR}/oci-archives/${comp}.oci.tar" ]]; then
    pass "OCI archive created for ${comp}"
  else
    fail "OCI archive missing for ${comp}"
  fi
done

# ---------------------------------------------------------------------------
# 3. build-local --load mode (single platform)
# ---------------------------------------------------------------------------
echo "Test 3: build-local --load mode"
T3_DIR="${TMP_TEST_DIR}/t3"
mkdir -p "${T3_DIR}"
T3_DOCKER_LOG="${T3_DIR}/docker.log"
: > "${T3_DOCKER_LOG}"

DOCKER_BIN="${MOCK_DOCKER}" \
MOCK_DOCKER_LOG="${T3_DOCKER_LOG}" \
bash "${TARGET_SCRIPT}" \
  --version v0.2.0 \
  --mode build-local \
  --load \
  --platforms linux/amd64 \
  --output "${T3_DIR}/images.json"

assert_contains "build-local --load passes --load" "$(cat "${T3_DOCKER_LOG}")" "--load"

# ---------------------------------------------------------------------------
# 4. --dry-run mode: does not execute docker or cosign even if binaries missing
# ---------------------------------------------------------------------------
echo "Test 4: --dry-run mode"
dry_out="$(
  DOCKER_BIN="/nonexistent/docker" \
  COSIGN_BIN="/nonexistent/cosign" \
  bash "${TARGET_SCRIPT}" \
    --version v1.0.0-rc.1 \
    --mode push-and-sign \
    --output "${TMP_TEST_DIR}/dry/images.json" \
    --dry-run
)"
assert_contains "dry-run prints docker buildx build" "${dry_out}" "[DRY-RUN] /nonexistent/docker buildx build"
assert_contains "dry-run prints cosign sign by digest" "${dry_out}" "[DRY-RUN] /nonexistent/cosign sign --yes ghcr.io/gke-labs/pod-migration-controller@sha256:DRY_RUN_DIGEST"
if [[ ! -f "${TMP_TEST_DIR}/dry/images.json" ]]; then
  pass "dry-run does not write images.json"
else
  fail "dry-run unexpectedly wrote images.json"
fi

# ---------------------------------------------------------------------------
# 5. Error handling: missing version, invalid version, invalid mode,
#    failed build step, missing digest, failed sign step.
# ---------------------------------------------------------------------------
echo "Test 5: error handling"
assert_fails "fails on missing --version" \
  env DOCKER_BIN="${MOCK_DOCKER}" COSIGN_BIN="${MOCK_COSIGN}" \
  bash "${TARGET_SCRIPT}" --mode push-and-sign --output "${TMP_TEST_DIR}/err1.json"

assert_fails "fails on invalid SemVer --version" \
  env DOCKER_BIN="${MOCK_DOCKER}" COSIGN_BIN="${MOCK_COSIGN}" \
  bash "${TARGET_SCRIPT}" --version latest --mode push-and-sign --output "${TMP_TEST_DIR}/err2.json"

assert_fails "fails on invalid --mode" \
  env DOCKER_BIN="${MOCK_DOCKER}" COSIGN_BIN="${MOCK_COSIGN}" \
  bash "${TARGET_SCRIPT}" --version v0.1.0 --mode invalid --output "${TMP_TEST_DIR}/err3.json"

assert_fails "fails on --load with multi-arch platforms" \
  env DOCKER_BIN="${MOCK_DOCKER}" \
  bash "${TARGET_SCRIPT}" --version v0.1.0 --mode build-local --load --platforms linux/amd64,linux/arm64 --output "${TMP_TEST_DIR}/err4.json"

T5_BUILD_FAIL_LOG="${TMP_TEST_DIR}/t5-build-fail-docker.log"
T5_BUILD_FAIL_COSIGN="${TMP_TEST_DIR}/t5-build-fail-cosign.log"
: > "${T5_BUILD_FAIL_LOG}"
: > "${T5_BUILD_FAIL_COSIGN}"
assert_fails "fails non-zero when docker build fails" \
  env DOCKER_BIN="${MOCK_DOCKER}" COSIGN_BIN="${MOCK_COSIGN}" \
  MOCK_DOCKER_LOG="${T5_BUILD_FAIL_LOG}" MOCK_COSIGN_LOG="${T5_BUILD_FAIL_COSIGN}" \
  MOCK_DOCKER_FAIL_ON="pod-migration-criu-agent" \
  bash "${TARGET_SCRIPT}" --version v0.1.0 --mode push-and-sign --output "${TMP_TEST_DIR}/err-build.json"
if [[ ! -f "${TMP_TEST_DIR}/err-build.json" ]]; then
  pass "partial images.json not written on build failure"
else
  fail "partial images.json was written on build failure"
fi

T5_NODIGEST_LOG="${TMP_TEST_DIR}/t5-nodigest-docker.log"
T5_NODIGEST_COSIGN="${TMP_TEST_DIR}/t5-nodigest-cosign.log"
: > "${T5_NODIGEST_LOG}"
: > "${T5_NODIGEST_COSIGN}"
assert_fails "fails non-zero when digest metadata is missing in push-and-sign" \
  env DOCKER_BIN="${MOCK_DOCKER}" COSIGN_BIN="${MOCK_COSIGN}" \
  MOCK_DOCKER_LOG="${T5_NODIGEST_LOG}" MOCK_COSIGN_LOG="${T5_NODIGEST_COSIGN}" \
  MOCK_DOCKER_OMIT_DIGEST=1 \
  bash "${TARGET_SCRIPT}" --version v0.1.0 --mode push-and-sign --output "${TMP_TEST_DIR}/err-nodigest.json"
assert_eq "cosign never called when digest missing" "0" "$(wc -l < "${T5_NODIGEST_COSIGN}" | tr -d ' ')"

T5_SIGN_FAIL_LOG="${TMP_TEST_DIR}/t5-sign-fail-docker.log"
T5_SIGN_FAIL_COSIGN="${TMP_TEST_DIR}/t5-sign-fail-cosign.log"
: > "${T5_SIGN_FAIL_LOG}"
: > "${T5_SIGN_FAIL_COSIGN}"
assert_fails "fails non-zero when cosign sign fails" \
  env DOCKER_BIN="${MOCK_DOCKER}" COSIGN_BIN="${MOCK_COSIGN}" \
  MOCK_DOCKER_LOG="${T5_SIGN_FAIL_LOG}" MOCK_COSIGN_LOG="${T5_SIGN_FAIL_COSIGN}" \
  MOCK_COSIGN_FAIL_ON="pod-migration-criu-holder" \
  bash "${TARGET_SCRIPT}" --version v0.1.0 --mode push-and-sign --output "${TMP_TEST_DIR}/err-sign.json"
if [[ ! -f "${TMP_TEST_DIR}/err-sign.json" ]]; then
  pass "partial images.json not written on sign failure"
else
  fail "partial images.json was written on sign failure"
fi

echo "Summary: ${PASS_COUNT} passed, ${FAIL_COUNT} failed"
if [[ "${FAIL_COUNT}" -ne 0 ]]; then
  exit 1
fi
