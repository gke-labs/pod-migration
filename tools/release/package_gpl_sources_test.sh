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
# Offline unit tests for tools/release/package_gpl_sources.sh.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TARGET_SCRIPT="${SCRIPT_DIR}/package_gpl_sources.sh"

echo "Running package_gpl_sources unit tests..."

TMP_TEST_DIR="$(mktemp -d "${TMPDIR:-/tmp}/pkg-gpl-test.XXXXXX")"
trap 'rm -rf "${TMP_TEST_DIR}"' EXIT

# 1. Test --help exits 0
"${TARGET_SCRIPT}" --help >/dev/null

# 2. Test --dry-run with default images.env and package-versions.lock
DRY_OUT_1="${TMP_TEST_DIR}/dry1"
OUT="$("${TARGET_SCRIPT}" --dry-run --version v1.2.3 --output-dir "${DRY_OUT_1}")"
if [[ "${OUT}" != *"v1.2.3"* ]]; then
  echo "FAIL: expected v1.2.3 in output, got: ${OUT}" >&2
  exit 1
fi

MANIFEST="${DRY_OUT_1}/pod-migration-gpl-sources-v1.2.3.manifest.txt"
if [[ ! -f "${MANIFEST}" ]]; then
  echo "FAIL: expected manifest file at ${MANIFEST}" >&2
  exit 1
fi
for expected in \
  "WRITTEN OFFER FOR SOURCE CODE" \
  "snapshot.debian.org" \
  "pod-migration-controller:v1.2.3" \
  "pod-migration-criu-engine:v1.2.3" \
  "pod-migration-criu-agent:v1.2.3" \
  "pod-migration-criu-holder:v1.2.3" \
  "criu 4.2.1-1"; do
  if ! grep -q "${expected}" "${MANIFEST}"; then
    echo "FAIL: expected '${expected}' in manifest ${MANIFEST}" >&2
    exit 1
  fi
done

# 3. Test custom --images-file (including one without RELEASE_IMAGES under set -u),
#    --package-versions, and --runtime-package-versions
NO_ARRAY_IMAGES="${TMP_TEST_DIR}/no_array_images.env"
cat <<'EOF' > "${NO_ARRAY_IMAGES}"
REGISTRY="ghcr.io/noarray"
EOF

DRY_OUT_NO_ARRAY="${TMP_TEST_DIR}/dry_no_array"
"${TARGET_SCRIPT}" --dry-run \
  --version v1.0.0 \
  --output-dir "${DRY_OUT_NO_ARRAY}" \
  --images-file "${NO_ARRAY_IMAGES}" >/dev/null
if ! grep -q "ghcr.io/noarray/pod-migration-criu-agent:v1.0.0" "${DRY_OUT_NO_ARRAY}/pod-migration-gpl-sources-v1.0.0.manifest.txt"; then
  echo "FAIL: expected fallback image list when RELEASE_IMAGES is unset" >&2
  exit 1
fi

CUSTOM_IMAGES="${TMP_TEST_DIR}/custom_images.env"
cat <<'EOF' > "${CUSTOM_IMAGES}"
REGISTRY="ghcr.io/example"
OCI_IMAGE_SOURCE="https://github.com/example/pod-migration"
RELEASE_IMAGES=(
  "pod-migration-controller:controller:controller/Dockerfile"
  "pod-migration-criu-engine:engines/criu:engines/criu/build/engine/Dockerfile"
  "pod-migration-criu-agent:engines/criu:engines/criu/build/agent/Dockerfile"
  "pod-migration-criu-holder:engines/criu:engines/criu/build/holder/Dockerfile"
)
EOF

DEB_VERSIONS="${TMP_TEST_DIR}/debian_pkgs.txt"
UBUNTU_VERSIONS="${TMP_TEST_DIR}/ubuntu_pkgs.txt"
cat <<'EOF' > "${DEB_VERSIONS}"
criu 4.2.1-1
gmp 2:6.3.0+dfsg-5
libnl3 3.12.0-2
gtk+3.0 3.24.43-1
EOF
cat <<'EOF' > "${UBUNTU_VERSIONS}"
util-linux 2.39.3-9ubuntu6.2
coreutils 9.4-3ubuntu6
iptables 1.8.10-3ubuntu2
EOF

DRY_OUT_2="${TMP_TEST_DIR}/dry2"
"${TARGET_SCRIPT}" --dry-run \
  --version v2.0.0 \
  --output-dir "${DRY_OUT_2}" \
  --images-file "${CUSTOM_IMAGES}" \
  --package-versions "${DEB_VERSIONS}" \
  --runtime-package-versions "${UBUNTU_VERSIONS}" >/dev/null

MANIFEST2="${DRY_OUT_2}/pod-migration-gpl-sources-v2.0.0.manifest.txt"
if [[ ! -f "${MANIFEST2}" ]]; then
  echo "FAIL: expected manifest file at ${MANIFEST2}" >&2
  exit 1
fi
for expected in \
  "ghcr.io/example/pod-migration-criu-agent:v2.0.0" \
  "criu 4.2.1-1" \
  "gmp 2:6.3.0+dfsg-5" \
  "util-linux 2.39.3-9ubuntu6.2"; do
  if ! grep -q "${expected}" "${MANIFEST2}"; then
    echo "FAIL: expected '${expected}' in manifest ${MANIFEST2}" >&2
    exit 1
  fi
done

# 4. Test CLI error handling
if "${TARGET_SCRIPT}" --package-versions "/nonexistent/path/pkg.txt" >/dev/null 2>&1; then
  echo "FAIL: expected failure on nonexistent package versions file" >&2
  exit 1
fi
if "${TARGET_SCRIPT}" --images-file "/nonexistent/images.env" >/dev/null 2>&1; then
  echo "FAIL: expected failure on nonexistent images file" >&2
  exit 1
fi
if "${TARGET_SCRIPT}" --invalid-flag >/dev/null 2>&1; then
  echo "FAIL: expected failure on unknown flag" >&2
  exit 1
fi
if "${TARGET_SCRIPT}" --version >/dev/null 2>&1; then
  echo "FAIL: expected failure on missing --version value" >&2
  exit 1
fi

# 5. Full offline end-to-end packaging & deterministic tarball test (across different umasks)
MOCK_DOCKER_BIN="${TMP_TEST_DIR}/mock-docker-bin"
MOCK_DOCKER_LOG="${TMP_TEST_DIR}/mock_docker.log"
mkdir -p "${MOCK_DOCKER_BIN}"

cat <<EOF > "${MOCK_DOCKER_BIN}/docker"
#!/usr/bin/env bash
set -euo pipefail
if [[ "\${1:-}" == "info" ]]; then
  exit 0
fi
if [[ "\${1:-}" != "run" ]]; then
  exit 0
fi

echo "docker \$*" >> "${MOCK_DOCKER_LOG}"

OUT_HOST_DIR=""
while [[ \$# -gt 0 ]]; do
  case "\$1" in
    -v)
      spec="\$2"
      if [[ "\${spec}" == *":/out" ]]; then
        OUT_HOST_DIR="\${spec%:/out}"
      fi
      shift 2
      ;;
    *)
      shift
      ;;
  esac
done

if [[ -z "\${OUT_HOST_DIR}" || ! -f "\${OUT_HOST_DIR}/packages.txt" ]]; then
  echo "mock docker: missing /out mount or packages.txt" >&2
  exit 1
fi

while read -r pkg ver _ || [[ -n "\${pkg}" ]]; do
  [[ -z "\${pkg}" || "\${pkg}" =~ ^# ]] && continue
  ver_no_epoch="\${ver#*:}"
  if [[ -n "\${MOCK_SKIP_PKG:-}" && "\${pkg}" == "\${MOCK_SKIP_PKG}" ]]; then
    continue
  fi
  if [[ -n "\${MOCK_WRONG_VER_PKG:-}" && "\${pkg}" == "\${MOCK_WRONG_VER_PKG}" ]]; then
    ver_no_epoch="\${ver_no_epoch}0"
  fi
  printf 'Format: 3.0 (quilt)\nSource: %s\nVersion: %s\n' "\${pkg}" "\${ver}" > "\${OUT_HOST_DIR}/\${pkg}_\${ver_no_epoch}.dsc"
  if [[ -n "\${MOCK_DSC_ONLY_PKG:-}" && "\${pkg}" == "\${MOCK_DSC_ONLY_PKG}" ]]; then
    continue
  fi
  printf 'fixture source for %s %s\n' "\${pkg}" "\${ver}" > "\${OUT_HOST_DIR}/\${pkg}_\${ver_no_epoch}.orig.tar.gz"
done < "\${OUT_HOST_DIR}/packages.txt"
EOF
chmod +x "${MOCK_DOCKER_BIN}/docker"

DIST_1="${TMP_TEST_DIR}/dist1"
DIST_2="${TMP_TEST_DIR}/dist2"

(
  umask 022
  SOURCE_DATE_EPOCH=1700000000 PATH="${MOCK_DOCKER_BIN}:${PATH}" "${TARGET_SCRIPT}" \
    --version v0.1.0-alpha \
    --output-dir "${DIST_1}" \
    --images-file "${CUSTOM_IMAGES}" \
    --package-versions "${DEB_VERSIONS}" \
    --runtime-package-versions "${UBUNTU_VERSIONS}" >/dev/null
)

sleep 1

(
  umask 077
  SOURCE_DATE_EPOCH=1700000000 PATH="${MOCK_DOCKER_BIN}:${PATH}" "${TARGET_SCRIPT}" \
    --version v0.1.0-alpha \
    --output-dir "${DIST_2}" \
    --images-file "${CUSTOM_IMAGES}" \
    --package-versions "${DEB_VERSIONS}" \
    --runtime-package-versions "${UBUNTU_VERSIONS}" >/dev/null
)

# Verify Debian container invocation uses pinned digest image and snapshot.debian.org
if ! grep -q "debian:forky@sha256:" "${MOCK_DOCKER_LOG}"; then
  echo "FAIL: expected pinned debian:forky@sha256:... image in docker invocation" >&2
  exit 1
fi
if ! grep -q "http://snapshot.debian.org/archive/debian/" "${MOCK_DOCKER_LOG}"; then
  echo "FAIL: expected snapshot.debian.org APT URI in Debian docker invocation" >&2
  exit 1
fi

TAR_1="${DIST_1}/pod-migration-gpl-sources-v0.1.0-alpha.tar.gz"
TAR_2="${DIST_2}/pod-migration-gpl-sources-v0.1.0-alpha.tar.gz"
MAN_1="${DIST_1}/pod-migration-gpl-sources-v0.1.0-alpha.manifest.txt"
SHA_1="${DIST_1}/pod-migration-gpl-sources-v0.1.0-alpha.sha256"
SHA_2="${DIST_2}/pod-migration-gpl-sources-v0.1.0-alpha.sha256"

for f in "${TAR_1}" "${MAN_1}" "${SHA_1}"; do
  if [[ ! -s "${f}" ]]; then
    echo "FAIL: expected non-empty output artifact ${f}" >&2
    exit 1
  fi
done

if ! cmp -s "${TAR_1}" "${TAR_2}"; then
  echo "FAIL: tarball generation is not deterministic across umasks/runs" >&2
  exit 1
fi
if ! cmp -s "${SHA_1}" "${SHA_2}"; then
  echo "FAIL: sha256 file differs across deterministic runs" >&2
  exit 1
fi
if ! (cd "${DIST_1}" && sha256sum -c "pod-migration-gpl-sources-v0.1.0-alpha.sha256" >/dev/null); then
  echo "FAIL: sha256sum -c verification failed" >&2
  exit 1
fi

# Verify normalized ownership (0/0) and permissions in tar listing
TAR_VERBOSE="$(tar --numeric-owner -tvzf "${TAR_1}")"
if ! grep -q '^-rw-r--r-- 0/0 ' <<< "${TAR_VERBOSE}"; then
  echo "FAIL: expected normalized 0/0 ownership and rw-r--r-- mode in tar archive" >&2
  exit 1
fi

ARCHIVE_LISTING="$(tar -tzf "${TAR_1}")"
for expected_entry in \
  "sources/GPL_SOURCE_MANIFEST.txt" \
  "sources/debian/criu_4.2.1-1.dsc" \
  "sources/debian/gmp_6.3.0+dfsg-5.dsc" \
  "sources/debian/gtk+3.0_3.24.43-1.dsc" \
  "sources/ubuntu/util-linux_2.39.3-9ubuntu6.2.dsc"; do
  if ! grep -qx "${expected_entry}" <<< "${ARCHIVE_LISTING}"; then
    echo "FAIL: archive missing expected entry ${expected_entry}" >&2
    exit 1
  fi
done

# 6. Test failure when a source package is missing
DIST_MISSING="${TMP_TEST_DIR}/dist_missing"
if MOCK_SKIP_PKG="gmp" SOURCE_DATE_EPOCH=1700000000 PATH="${MOCK_DOCKER_BIN}:${PATH}" \
  "${TARGET_SCRIPT}" \
  --version v0.1.0-alpha \
  --output-dir "${DIST_MISSING}" \
  --package-versions "${DEB_VERSIONS}" \
  --runtime-package-versions "${UBUNTU_VERSIONS}" >/dev/null 2>&1; then
  echo "FAIL: expected failure when source files for gmp are missing" >&2
  exit 1
fi

# 7. Test failure on version-prefix collision (e.g. criu_4.2.1-10.dsc vs criu 4.2.1-1)
DIST_PREFIX="${TMP_TEST_DIR}/dist_prefix"
if MOCK_WRONG_VER_PKG="criu" SOURCE_DATE_EPOCH=1700000000 PATH="${MOCK_DOCKER_BIN}:${PATH}" \
  "${TARGET_SCRIPT}" \
  --version v0.1.0-alpha \
  --output-dir "${DIST_PREFIX}" \
  --package-versions "${DEB_VERSIONS}" \
  --runtime-package-versions "${UBUNTU_VERSIONS}" >/dev/null 2>&1; then
  echo "FAIL: expected failure on version-prefix collision for criu" >&2
  exit 1
fi

# 8. Test failure on .dsc-only download without source archive tarball
DIST_DSC_ONLY="${TMP_TEST_DIR}/dist_dsc_only"
if MOCK_DSC_ONLY_PKG="criu" SOURCE_DATE_EPOCH=1700000000 PATH="${MOCK_DOCKER_BIN}:${PATH}" \
  "${TARGET_SCRIPT}" \
  --version v0.1.0-alpha \
  --output-dir "${DIST_DSC_ONLY}" \
  --package-versions "${DEB_VERSIONS}" \
  --runtime-package-versions "${UBUNTU_VERSIONS}" >/dev/null 2>&1; then
  echo "FAIL: expected failure when only .dsc is present without source tarball" >&2
  exit 1
fi

# 9. Test --internal-fetch-distro executes exact pkg=ver apt-get calls
MOCK_BIN_DIR="${TMP_TEST_DIR}/mock-bin"
mkdir -p "${MOCK_BIN_DIR}"
MOCK_LOG="${TMP_TEST_DIR}/mock_apt.log"

cat <<EOF > "${MOCK_BIN_DIR}/apt-get"
#!/usr/bin/env bash
echo "apt-get \$*" >> "${MOCK_LOG}"
target="\${3}"
pkg="\${target%%=*}"
ver="\${target#*=}"
ver_no_epoch="\${ver#*:}"
echo "Format: 3.0 (quilt)" > "\${pkg}_\${ver_no_epoch}.dsc"
echo "source" > "\${pkg}_\${ver_no_epoch}.orig.tar.gz"
exit 0
EOF
chmod +x "${MOCK_BIN_DIR}/apt-get"

TWO_PKG_MANIFEST="${TMP_TEST_DIR}/two_pkgs.txt"
cat <<'EOF' > "${TWO_PKG_MANIFEST}"
criu 4.2.1-1
libnl3 3.12.0-2
EOF

MOCK_OUT_DIR="${TMP_TEST_DIR}/mock_out"
mkdir -p "${MOCK_OUT_DIR}"

PATH="${MOCK_BIN_DIR}:${PATH}" "${TARGET_SCRIPT}" \
  --internal-fetch-distro debian \
  --manifest "${TWO_PKG_MANIFEST}" \
  --out-dir "${MOCK_OUT_DIR}" >/dev/null

if ! grep -q "apt-get source -d criu=4.2.1-1" "${MOCK_LOG}"; then
  echo "FAIL: expected 'apt-get source -d criu=4.2.1-1' in log: $(cat "${MOCK_LOG}")" >&2
  exit 1
fi
if ! grep -q "apt-get source -d libnl3=3.12.0-2" "${MOCK_LOG}"; then
  echo "FAIL: expected 'apt-get source -d libnl3=3.12.0-2' in log: $(cat "${MOCK_LOG}")" >&2
  exit 1
fi

# Start a local mock snapshot server that fails metadata once with 503 and truncates the
# tarball twice (causing SHA-1 mismatches) before serving the full payload on attempt 3.
SERVER_PORT_FILE="${TMP_TEST_DIR}/mock_server.port"
SERVER_HITS_FILE="${TMP_TEST_DIR}/mock_server.hits"
: > "${SERVER_HITS_FILE}"
python3 - "${SERVER_PORT_FILE}" "${SERVER_HITS_FILE}" <<'PYEOF' &
import hashlib, http.server, json, sys

port_file = sys.argv[1]
dsc_bytes = b"Format: 3.0 (quilt)\nSource: gnutls28\nVersion: 3.8.13-1\n"
tar_bytes = b"full-gnutls28-source-archive-payload" * 100
dsc_sha1 = hashlib.sha1(dsc_bytes).hexdigest()
tar_sha1 = hashlib.sha1(tar_bytes).hexdigest()

counts = {"meta": 0, "tar": 0, "always_bad": 0}
bad_sha1 = "a" * 40

class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def do_GET(self):
        with open(sys.argv[2], "a") as hits:
            hits.write(self.path + "\n")
        if self.path == "/mr/package/gnutls28/3.8.13-1/srcfiles?fileinfo=1":
            counts["meta"] += 1
            if counts["meta"] == 1:
                self.send_response(503)
                self.end_headers()
                self.wfile.write(b"Service Unavailable")
                return
            payload = json.dumps({
                "fileinfo": {
                    dsc_sha1: [{"name": "gnutls28_3.8.13-1.dsc", "size": len(dsc_bytes)}],
                    tar_sha1: [{"name": "gnutls28_3.8.13.orig.tar.xz", "size": len(tar_bytes)}],
                }
            }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return

        if self.path == "/mr/package/corrupt-pkg/1.0-1/srcfiles?fileinfo=1":
            payload = json.dumps({
                "fileinfo": {
                    bad_sha1: [{"name": "corrupt-pkg_1.0-1.dsc", "size": 100}],
                }
            }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return

        if self.path == f"/file/{dsc_sha1}":
            self.send_response(200)
            self.send_header("Content-Length", str(len(dsc_bytes)))
            self.end_headers()
            self.wfile.write(dsc_bytes)
            return

        if self.path == f"/file/{tar_sha1}":
            counts["tar"] += 1
            body = tar_bytes[:20] if counts["tar"] < 3 else tar_bytes
            self.send_response(200)
            self.end_headers()
            self.wfile.write(body)
            return

        if self.path == f"/file/{bad_sha1}":
            counts["always_bad"] += 1
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"truncated-or-corrupt")
            return

        self.send_response(404)
        self.end_headers()

server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
with open(port_file, "w") as f:
    f.write(str(server.server_address[1]))
server.serve_forever()
PYEOF
MOCK_SERVER_PID=$!
trap 'kill "${MOCK_SERVER_PID}" 2>/dev/null || true; rm -rf "${TMP_TEST_DIR}"' EXIT

for _ in $(seq 1 50); do
  [[ -s "${SERVER_PORT_FILE}" ]] && break
  sleep 0.05
done
if [[ ! -s "${SERVER_PORT_FILE}" ]]; then
  echo "FAIL: mock snapshot server did not start" >&2
  exit 1
fi
MOCK_PORT="$(cat "${SERVER_PORT_FILE}")"

# 10. Test snapshot fallback is invoked when apt-get source fails, and fails cleanly when package is missing
MOCK_FAIL_BIN="${TMP_TEST_DIR}/mock-fail-bin"
mkdir -p "${MOCK_FAIL_BIN}"
MOCK_FAIL_LOG="${TMP_TEST_DIR}/mock_fail_apt.log"

cat <<EOF > "${MOCK_FAIL_BIN}/apt-get"
#!/usr/bin/env bash
echo "apt-get \$*" >> "${MOCK_FAIL_LOG}"
exit 1
EOF
chmod +x "${MOCK_FAIL_BIN}/apt-get"

MOCK_FAIL_MANIFEST="${TMP_TEST_DIR}/missing_pkg.txt"
cat <<'EOF' > "${MOCK_FAIL_MANIFEST}"
nonexistent-pkg 999.0.0
EOF

if PATH="${MOCK_FAIL_BIN}:${PATH}" \
  DEBIAN_SNAPSHOT_BASE_URL="http://127.0.0.1:${MOCK_PORT}" \
  SNAPSHOT_RETRY_DELAY=0 \
  "${TARGET_SCRIPT}" \
  --internal-fetch-distro debian \
  --manifest "${MOCK_FAIL_MANIFEST}" \
  --out-dir "${MOCK_OUT_DIR}" >/dev/null 2>&1; then
  echo "FAIL: expected fetch to fail when both apt-get and snapshot fail" >&2
  exit 1
fi

if ! grep -q "apt-get source -d nonexistent-pkg=999.0.0" "${MOCK_FAIL_LOG}"; then
  echo "FAIL: expected apt-get call before fallback" >&2
  exit 1
fi
if [[ "$(grep -c '^/mr/package/nonexistent-pkg/' "${SERVER_HITS_FILE}")" -ne 1 ]]; then
  echo "FAIL: expected exactly one metadata request for a 404 (non-retryable), got: $(cat "${SERVER_HITS_FILE}")" >&2
  exit 1
fi
: > "${SERVER_HITS_FILE}"

# 11. Test Debian snapshot fallback retries transient HTTP 503 and truncated/SHA-1-mismatched downloads
RETRY_OUT_DIR="${TMP_TEST_DIR}/retry_out"
mkdir -p "${RETRY_OUT_DIR}"
RETRY_MANIFEST="${TMP_TEST_DIR}/retry_pkg.txt"
cat <<'EOF' > "${RETRY_MANIFEST}"
gnutls28 3.8.13-1
EOF


# Pre-seed an already-valid .dsc (must be reused without a re-download) and a corrupt same-named
# tarball, as an interrupted `apt-get source -d` can leave behind (must be replaced).
printf 'Format: 3.0 (quilt)\nSource: gnutls28\nVersion: 3.8.13-1\n' > "${RETRY_OUT_DIR}/gnutls28_3.8.13-1.dsc"
echo "partial" > "${RETRY_OUT_DIR}/gnutls28_3.8.13.orig.tar.xz"
PATH="${MOCK_FAIL_BIN}:${PATH}" \
  DEBIAN_SNAPSHOT_BASE_URL="http://127.0.0.1:${MOCK_PORT}" \
  SNAPSHOT_MAX_RETRIES=4 \
  SNAPSHOT_RETRY_DELAY=0 \
  "${TARGET_SCRIPT}" \
  --internal-fetch-distro debian \
  --manifest "${RETRY_MANIFEST}" \
  --out-dir "${RETRY_OUT_DIR}" >/dev/null

if [[ ! -s "${RETRY_OUT_DIR}/gnutls28_3.8.13-1.dsc" || ! -s "${RETRY_OUT_DIR}/gnutls28_3.8.13.orig.tar.xz" ]]; then
  echo "FAIL: expected gnutls28 files to be downloaded after snapshot retries" >&2
  exit 1
fi
DSC_SHA1="$(sha1sum "${RETRY_OUT_DIR}/gnutls28_3.8.13-1.dsc" | cut -d' ' -f1)"
if grep -Fqx "/file/${DSC_SHA1}" "${SERVER_HITS_FILE}"; then
  echo "FAIL: pre-seeded, already-valid .dsc was downloaded again instead of being reused" >&2
  exit 1
fi
if [[ "$(wc -c < "${RETRY_OUT_DIR}/gnutls28_3.8.13.orig.tar.xz")" -ne 3600 ]]; then
  echo "FAIL: corrupt pre-seeded tarball was not replaced by the full verified download" >&2
  exit 1
fi
if [[ "$(grep -c '^/file/' "${SERVER_HITS_FILE}")" -ne 3 ]]; then
  echo "FAIL: expected exactly 3 tarball attempts (2 truncated + 1 full), got: $(cat "${SERVER_HITS_FILE}")" >&2
  exit 1
fi
if find "${RETRY_OUT_DIR}" -name '*.tmp' | grep -q .; then
  echo "FAIL: unexpected leftover .tmp files in ${RETRY_OUT_DIR}" >&2
  exit 1
fi

# 12. Test persistent SHA-1 mismatch still fails cleanly without leaving corrupt files
CORRUPT_OUT_DIR="${TMP_TEST_DIR}/corrupt_out"
mkdir -p "${CORRUPT_OUT_DIR}"
CORRUPT_MANIFEST="${TMP_TEST_DIR}/corrupt_pkg.txt"
cat <<'EOF' > "${CORRUPT_MANIFEST}"
corrupt-pkg 1.0-1
EOF

if PATH="${MOCK_FAIL_BIN}:${PATH}" \
  DEBIAN_SNAPSHOT_BASE_URL="http://127.0.0.1:${MOCK_PORT}" \
  SNAPSHOT_MAX_RETRIES=2 \
  SNAPSHOT_RETRY_DELAY=0 \
  "${TARGET_SCRIPT}" \
  --internal-fetch-distro debian \
  --manifest "${CORRUPT_MANIFEST}" \
  --out-dir "${CORRUPT_OUT_DIR}" >/dev/null 2>&1; then
  echo "FAIL: expected persistent SHA-1 mismatch to fail" >&2
  exit 1
fi
if [[ -e "${CORRUPT_OUT_DIR}/corrupt-pkg_1.0-1.dsc" || -e "${CORRUPT_OUT_DIR}/corrupt-pkg_1.0-1.dsc.tmp" ]]; then
  echo "FAIL: corrupt or temporary file left behind after failed snapshot download" >&2
  exit 1
fi

echo "PASS: all package_gpl_sources tests passed."
