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
# Offline unit tests for tools/release/verify_notices.sh using synthetic
# container image tarballs, OCI archives, and mock docker/crane binaries.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TARGET_SCRIPT="${SCRIPT_DIR}/verify_notices.sh"

echo "Running verify_notices.sh unit tests..."

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/verify-notices-test.XXXXXX")"
trap 'rm -rf "${TMP_DIR}"' EXIT

FIXTURES="${TMP_DIR}/fixtures"
mkdir -p "${FIXTURES}"

# Helper: build a flat rootfs tar archive from a directory.
make_rootfs_tar() {
  local src_dir="$1"
  local out_tar="$2"
  tar -C "${src_dir}" -cf "${out_tar}" .
}

# Helper: build a minimal valid OCI image tarball with two layers (base + overlay)
# to verify OCI layout parsing and whiteout handling.
make_oci_tar() {
  local layer1_dir="$1"
  local layer2_dir="$2"
  local out_tar="$3"
  python3 - "${layer1_dir}" "${layer2_dir}" "${out_tar}" <<'PY'
import hashlib, io, json, os, sys, tarfile

layer1_dir, layer2_dir, out_tar = sys.argv[1], sys.argv[2], sys.argv[3]

def tar_dir_bytes(d):
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        for root, dirs, files in os.walk(d):
            rel_root = os.path.relpath(root, d)
            if rel_root != ".":
                tf.add(root, arcname=rel_root, recursive=False)
            for fn in sorted(files):
                full = os.path.join(root, fn)
                rel = os.path.relpath(full, d)
                tf.add(full, arcname=rel, recursive=False)
    return buf.getvalue()

l1 = tar_dir_bytes(layer1_dir)
l2 = tar_dir_bytes(layer2_dir)

def sha256_hex(b):
    return hashlib.sha256(b).hexdigest()

d1, d2 = sha256_hex(l1), sha256_hex(l2)
manifest = {
    "schemaVersion": 2,
    "mediaType": "application/vnd.oci.image.manifest.v1+json",
    "config": {
        "mediaType": "application/vnd.oci.image.config.v1+json",
        "digest": "sha256:" + sha256_hex(b"{}"),
        "size": 2,
    },
    "layers": [
        {"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip", "digest": f"sha256:{d1}", "size": len(l1)},
        {"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip", "digest": f"sha256:{d2}", "size": len(l2)},
    ],
}
mf_bytes = json.dumps(manifest).encode("utf-8")
dmf = sha256_hex(mf_bytes)

index = {
    "schemaVersion": 2,
    "manifests": [
        {"mediaType": manifest["mediaType"], "digest": f"sha256:{dmf}", "size": len(mf_bytes)}
    ],
}
idx_bytes = json.dumps(index).encode("utf-8")
layout_bytes = json.dumps({"imageLayoutVersion": "1.0.0"}).encode("utf-8")

def add_bytes(tf, name, data):
    info = tarfile.TarInfo(name=name)
    info.size = len(data)
    tf.addfile(info, io.BytesIO(data))

with tarfile.open(out_tar, "w") as tf:
    add_bytes(tf, "oci-layout", layout_bytes)
    add_bytes(tf, "index.json", idx_bytes)
    add_bytes(tf, f"blobs/sha256/{dmf}", mf_bytes)
    add_bytes(tf, f"blobs/sha256/{d1}", l1)
    add_bytes(tf, f"blobs/sha256/{d2}", l2)
PY
}

assert_pass() {
  local desc="$1"
  shift
  local out
  if ! out="$("$@" 2>&1)"; then
    echo "FAIL (${desc}): expected exit 0, got non-zero. Output:" >&2
    echo "${out}" >&2
    exit 1
  fi
}

assert_fail_with() {
  local desc="$1"
  local expected_stderr="$2"
  shift 2
  local err_file="${TMP_DIR}/assert_err.txt"
  local out_file="${TMP_DIR}/assert_out.txt"
  if "$@" >"${out_file}" 2>"${err_file}"; then
    echo "FAIL (${desc}): expected non-zero exit, got 0. Stdout:" >&2
    cat "${out_file}" >&2
    exit 1
  fi
  if ! grep -Fq "${expected_stderr}" "${err_file}"; then
    echo "FAIL (${desc}): expected stderr to contain '${expected_stderr}', got:" >&2
    cat "${err_file}" >&2
    exit 1
  fi
}

# --- Build fixtures for all 4 valid release images ---

# 1. Valid controller image
CTRL_DIR="${FIXTURES}/pod-migration-controller"
mkdir -p "${CTRL_DIR}/THIRD_PARTY_NOTICES/go-stdlib" \
         "${CTRL_DIR}/THIRD_PARTY_NOTICES/k8s.io/api"
echo "BSD-3-Clause Go stdlib" > "${CTRL_DIR}/THIRD_PARTY_NOTICES/go-stdlib/LICENSE"
echo "k8s.io/api v0.32.0" > "${CTRL_DIR}/THIRD_PARTY_NOTICES/go-modules.txt"
echo "Apache License 2.0" > "${CTRL_DIR}/THIRD_PARTY_NOTICES/k8s.io/api/LICENSE"
CTRL_TAR="${FIXTURES}/pod-migration-controller.tar"
make_rootfs_tar "${CTRL_DIR}" "${CTRL_TAR}"

# 2. Valid criu-engine image
ENG_DIR="${FIXTURES}/pod-migration-criu-engine"
mkdir -p "${ENG_DIR}/THIRD_PARTY_NOTICES/go-stdlib" \
         "${ENG_DIR}/THIRD_PARTY_NOTICES/sigs.k8s.io/yaml"
echo "BSD-3-Clause Go stdlib" > "${ENG_DIR}/THIRD_PARTY_NOTICES/go-stdlib/LICENSE"
echo "sigs.k8s.io/yaml v1.4.0" > "${ENG_DIR}/THIRD_PARTY_NOTICES/go-modules.txt"
echo "MIT License" > "${ENG_DIR}/THIRD_PARTY_NOTICES/sigs.k8s.io/yaml/LICENSE"
ENG_TAR="${FIXTURES}/pod-migration-criu-engine.tar"
make_rootfs_tar "${ENG_DIR}" "${ENG_TAR}"

# 3. Valid criu-holder image (stdlib-only, empty go-modules.txt is expected)
HOLD_DIR="${FIXTURES}/pod-migration-criu-holder"
mkdir -p "${HOLD_DIR}/THIRD_PARTY_NOTICES/go-stdlib"
echo "BSD-3-Clause Go stdlib" > "${HOLD_DIR}/THIRD_PARTY_NOTICES/go-stdlib/LICENSE"
: > "${HOLD_DIR}/THIRD_PARTY_NOTICES/go-modules.txt"
HOLD_TAR="${FIXTURES}/pod-migration-criu-holder.tar"
make_rootfs_tar "${HOLD_DIR}" "${HOLD_TAR}"

# 4. Valid criu-agent image (Go notices + CRIU bundle notices + runtime packages)
AGT_DIR="${FIXTURES}/pod-migration-criu-agent"
mkdir -p "${AGT_DIR}/THIRD_PARTY_NOTICES/go-stdlib" \
         "${AGT_DIR}/THIRD_PARTY_NOTICES/github.com/containerd/containerd/v2" \
         "${AGT_DIR}/opt/criu-bundle/licenses" \
         "${AGT_DIR}/licenses"
echo "BSD-3-Clause Go stdlib" > "${AGT_DIR}/THIRD_PARTY_NOTICES/go-stdlib/LICENSE"
echo "github.com/containerd/containerd/v2 v2.0.0" > "${AGT_DIR}/THIRD_PARTY_NOTICES/go-modules.txt"
echo "Apache License 2.0" > "${AGT_DIR}/THIRD_PARTY_NOTICES/github.com/containerd/containerd/v2/LICENSE"
echo "CRIU GPL-2.0 copyright" > "${AGT_DIR}/opt/criu-bundle/licenses/criu.copyright"
echo "criu 4.2.1-1" > "${AGT_DIR}/opt/criu-bundle/licenses/package-versions.txt"
echo "util-linux 2.39.3-9ubuntu6" > "${AGT_DIR}/licenses/runtime-package-versions.txt"
AGT_TAR="${FIXTURES}/pod-migration-criu-agent.tar"
make_rootfs_tar "${AGT_DIR}" "${AGT_TAR}"

# --- Test 1: --help exits 0 ---
assert_pass "help flag" "${TARGET_SCRIPT}" --help

# --- Test 2: All 4 valid images pass via tarball inspection ---
assert_pass "all 4 valid tarballs" "${TARGET_SCRIPT}" \
  "${CTRL_TAR}" "${ENG_TAR}" "${HOLD_TAR}" "${AGT_TAR}"

# --- Test 3: JSON output format on valid images ---
JSON_OUT="$("${TARGET_SCRIPT}" --format json "${CTRL_TAR}" "${HOLD_TAR}")"
python3 - "${JSON_OUT}" <<'PY'
import json, sys
data = json.loads(sys.argv[1])
assert data["passed"] == 2 and data["failed"] == 0 and data["total"] == 2, data
assert data["results"][0]["role"] == "controller", data
assert data["results"][1]["role"] == "criu-holder", data
PY

# --- Test 4: OCI multi-layer archive pass & whiteout failure ---
OCI_L1="${FIXTURES}/oci_l1"
OCI_L2="${FIXTURES}/oci_l2"
mkdir -p "${OCI_L1}/THIRD_PARTY_NOTICES/go-stdlib"
echo "BSD-3-Clause" > "${OCI_L1}/THIRD_PARTY_NOTICES/go-stdlib/LICENSE"
mkdir -p "${OCI_L2}/THIRD_PARTY_NOTICES"
: > "${OCI_L2}/THIRD_PARTY_NOTICES/go-modules.txt"
OCI_PASS_TAR="${FIXTURES}/pod-migration-criu-holder-oci.tar"
make_oci_tar "${OCI_L1}" "${OCI_L2}" "${OCI_PASS_TAR}"
assert_pass "valid OCI archive" "${TARGET_SCRIPT}" "oci-archive:${OCI_PASS_TAR}"

# OCI whiteout removes go-stdlib/LICENSE in layer 2 -> must fail
OCI_L2_WH="${FIXTURES}/oci_l2_wh"
mkdir -p "${OCI_L2_WH}/THIRD_PARTY_NOTICES/go-stdlib"
: > "${OCI_L2_WH}/THIRD_PARTY_NOTICES/go-stdlib/.wh.LICENSE"
: > "${OCI_L2_WH}/THIRD_PARTY_NOTICES/go-modules.txt"
OCI_FAIL_TAR="${FIXTURES}/pod-migration-criu-holder-oci-wh.tar"
make_oci_tar "${OCI_L1}" "${OCI_L2_WH}" "${OCI_FAIL_TAR}"
assert_fail_with "OCI whiteout removes LICENSE" "missing /THIRD_PARTY_NOTICES/go-stdlib/LICENSE" \
  "${TARGET_SCRIPT}" "oci-archive:${OCI_FAIL_TAR}"

# --- Test 5: Failure - missing /THIRD_PARTY_NOTICES/ directory ---
MISSING_DIR="${FIXTURES}/missing_notices"
mkdir -p "${MISSING_DIR}/usr/bin"
echo "binary" > "${MISSING_DIR}/usr/bin/app"
MISSING_TAR="${FIXTURES}/pod-migration-controller-missing.tar"
make_rootfs_tar "${MISSING_DIR}" "${MISSING_TAR}"
assert_fail_with "missing /THIRD_PARTY_NOTICES/" "missing /THIRD_PARTY_NOTICES/ directory" \
  "${TARGET_SCRIPT}" "${MISSING_TAR}"

# --- Test 6: Failure - empty /THIRD_PARTY_NOTICES/ directory ---
EMPTY_DIR="${FIXTURES}/empty_notices"
mkdir -p "${EMPTY_DIR}/THIRD_PARTY_NOTICES"
EMPTY_TAR="${FIXTURES}/pod-migration-controller-empty.tar"
make_rootfs_tar "${EMPTY_DIR}" "${EMPTY_TAR}"
assert_fail_with "empty /THIRD_PARTY_NOTICES/" "/THIRD_PARTY_NOTICES/ directory is empty" \
  "${TARGET_SCRIPT}" "${EMPTY_TAR}"

# --- Test 7: Failure - zero-byte notice/license file ---
ZERO_DIR="${FIXTURES}/zero_notice"
mkdir -p "${ZERO_DIR}/THIRD_PARTY_NOTICES/go-stdlib" \
         "${ZERO_DIR}/THIRD_PARTY_NOTICES/k8s.io/api"
echo "BSD-3-Clause" > "${ZERO_DIR}/THIRD_PARTY_NOTICES/go-stdlib/LICENSE"
echo "k8s.io/api v0.32.0" > "${ZERO_DIR}/THIRD_PARTY_NOTICES/go-modules.txt"
: > "${ZERO_DIR}/THIRD_PARTY_NOTICES/k8s.io/api/LICENSE"
ZERO_TAR="${FIXTURES}/pod-migration-controller-zero.tar"
make_rootfs_tar "${ZERO_DIR}" "${ZERO_TAR}"
assert_fail_with "zero-byte LICENSE file" "zero-byte notice/license file: /THIRD_PARTY_NOTICES/k8s.io/api/LICENSE" \
  "${TARGET_SCRIPT}" "${ZERO_TAR}"

# --- Test 8: Failure - go-modules.txt lists module without matching LICENSE ---
MISSING_MOD_DIR="${FIXTURES}/missing_mod_lic"
mkdir -p "${MISSING_MOD_DIR}/THIRD_PARTY_NOTICES/go-stdlib"
echo "BSD-3-Clause" > "${MISSING_MOD_DIR}/THIRD_PARTY_NOTICES/go-stdlib/LICENSE"
echo "example.com/unlicensed v1.2.3" > "${MISSING_MOD_DIR}/THIRD_PARTY_NOTICES/go-modules.txt"
MISSING_MOD_TAR="${FIXTURES}/pod-migration-criu-engine-missing-mod.tar"
make_rootfs_tar "${MISSING_MOD_DIR}" "${MISSING_MOD_TAR}"
assert_fail_with "missing Go module LICENSE" "missing non-empty license file for Go module example.com/unlicensed@v1.2.3" \
  "${TARGET_SCRIPT}" "${MISSING_MOD_TAR}"

# --- Test 9: Failure - criu-agent missing CRIU copyright & runtime package list ---
BAD_AGT_DIR="${FIXTURES}/bad_criu_agent"
mkdir -p "${BAD_AGT_DIR}/THIRD_PARTY_NOTICES/go-stdlib" \
         "${BAD_AGT_DIR}/THIRD_PARTY_NOTICES/github.com/containerd/containerd/v2"
echo "BSD-3-Clause" > "${BAD_AGT_DIR}/THIRD_PARTY_NOTICES/go-stdlib/LICENSE"
echo "github.com/containerd/containerd/v2 v2.0.0" > "${BAD_AGT_DIR}/THIRD_PARTY_NOTICES/go-modules.txt"
echo "Apache 2.0" > "${BAD_AGT_DIR}/THIRD_PARTY_NOTICES/github.com/containerd/containerd/v2/LICENSE"
BAD_AGT_TAR="${FIXTURES}/pod-migration-criu-agent-bad.tar"
make_rootfs_tar "${BAD_AGT_DIR}" "${BAD_AGT_TAR}"
assert_fail_with "criu-agent missing CRIU bundle notices" "missing /opt/criu-bundle/licenses/ directory" \
  "${TARGET_SCRIPT}" "${BAD_AGT_TAR}"
assert_fail_with "criu-agent missing runtime packages" "missing /licenses/runtime-package-versions.txt" \
  "${TARGET_SCRIPT}" "${BAD_AGT_TAR}"

# --- Test 10: Mock docker backend + images.env + --tag (verifies no docker run!) ---
MOCK_BIN="${TMP_DIR}/mock-bin"
mkdir -p "${MOCK_BIN}"
DOCKER_LOG="${TMP_DIR}/docker.log"
: > "${DOCKER_LOG}"

cat > "${MOCK_BIN}/docker" <<EOF
#!/usr/bin/env bash
echo "docker \$*" >> "${DOCKER_LOG}"
case "\$1" in
  create)
    img="\$2"
    echo "cid:\${img}"
    exit 0
    ;;
  export)
    cid="\$2"
    case "\${cid}" in
      *pod-migration-controller:v9.9.9-test) cat "${CTRL_TAR}" ;;
      *pod-migration-criu-engine:v9.9.9-test) cat "${ENG_TAR}" ;;
      *pod-migration-criu-agent:v9.9.9-test) cat "${AGT_TAR}" ;;
      *pod-migration-criu-holder:v9.9.9-test) cat "${HOLD_TAR}" ;;
      *) echo "unknown image \${cid}" >&2; exit 1 ;;
    esac
    exit 0
    ;;
  rm)
    exit 0
    ;;
  run)
    echo "ERROR: verify_notices.sh must never invoke 'docker run'" >&2
    exit 99
    ;;
  *)
    exit 1
    ;;
esac
EOF
chmod +x "${MOCK_BIN}/docker"

assert_pass "images.env + --tag via mock docker" \
  env PATH="${MOCK_BIN}:${PATH}" "${TARGET_SCRIPT}" --runtime docker --tag v9.9.9-test

if grep -q "^docker run" "${DOCKER_LOG}"; then
  echo "FAIL: docker run was invoked" >&2
  exit 1
fi
for img_name in pod-migration-controller pod-migration-criu-engine pod-migration-criu-agent pod-migration-criu-holder; do
  if ! grep -q "docker create ghcr.io/gke-labs/${img_name}:v9.9.9-test" "${DOCKER_LOG}"; then
    echo "FAIL: expected docker create for ${img_name}:v9.9.9-test" >&2
    cat "${DOCKER_LOG}" >&2
    exit 1
  fi
done

# --- Test 11: Mock crane backend ---
cat > "${MOCK_BIN}/crane" <<EOF
#!/usr/bin/env bash
if [[ "\$1" == "export" && "\$3" == "-" ]]; then
  case "\$2" in
    *pod-migration-controller*) cat "${CTRL_TAR}"; exit 0 ;;
    *) echo "manifest unknown" >&2; exit 1 ;;
  esac
fi
exit 1
EOF
chmod +x "${MOCK_BIN}/crane"

assert_pass "mock crane export pass" \
  env PATH="${MOCK_BIN}:${PATH}" "${TARGET_SCRIPT}" --runtime crane ghcr.io/gke-labs/pod-migration-controller:v1.0.0

assert_fail_with "mock crane missing image" "failed to inspect via crane" \
  env PATH="${MOCK_BIN}:${PATH}" "${TARGET_SCRIPT}" --runtime crane ghcr.io/gke-labs/nonexistent:v1.0.0

# --- Test 12: Multi-image run reports ALL failing images rather than stopping at first ---
MULTI_ERR="${TMP_DIR}/multi_err.txt"
if "${TARGET_SCRIPT}" "${CTRL_TAR}" "${MISSING_TAR}" "${EMPTY_TAR}" "${ZERO_TAR}" >/dev/null 2>"${MULTI_ERR}"; then
  echo "FAIL: expected multi-image run with 3 bad images to fail" >&2
  exit 1
fi
for expected in "${MISSING_TAR}" "${EMPTY_TAR}" "${ZERO_TAR}"; do
  if ! grep -Fq "${expected}" "${MULTI_ERR}"; then
    echo "FAIL: expected multi-image stderr to report ${expected}" >&2
    cat "${MULTI_ERR}" >&2
    exit 1
  fi
done

echo "PASS: all verify_notices.sh unit tests passed."
