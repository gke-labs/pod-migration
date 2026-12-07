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
# Packages verifiable, version-matched GPL/LGPL corresponding-source archives
# for third-party components shipped in pod-migration release container images
# (CRIU and bundled libraries from Debian forky in build/agent/Dockerfile, plus
# Ubuntu 24.04 runtime utilities).
#
# Produces in --output-dir:
#   pod-migration-gpl-sources-<version>.tar.gz
#   pod-migration-gpl-sources-<version>.manifest.txt
#   pod-migration-gpl-sources-<version>.sha256
#
# Usage:
#   tools/release/package_gpl_sources.sh --version <tag> --output-dir <dir>
#                                        [--images-file <file>]
#                                        [--package-versions <file>]
#                                        [--runtime-package-versions <file>]
#                                        [--dry-run]

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
OUTPUT_DIR="${REPO_ROOT}/dist"
VERSION=""
IMAGES_FILE=""
IMAGES_FILE_EXPLICIT=0
DRY_RUN=0
PACKAGE_VERSIONS_FILE=""
RUNTIME_VERSIONS_FILE=""

INTERNAL_FETCH_DISTRO=""
INTERNAL_MANIFEST=""
INTERNAL_OUT_DIR=""

usage() {
  local code="${1:-0}"
  cat <<EOF
Usage: $(basename "$0") [OPTIONS]

Packages verifiable, version-matched GPL/LGPL corresponding-source archives for
pod-migration release container images.

Options:
  --version TAG                   Release version tag (e.g. v0.1.0-alpha)
  --output-dir DIR                Output directory for release artifacts (default: ./dist)
  --images-file FILE              Path to release images env file (default: tools/release/images.env)
  --package-versions FILE         Path to CRIU bundle packages manifest (package-versions.txt)
  --runtime-package-versions FILE Path to runtime packages manifest (runtime-package-versions.txt)
  --dry-run                       Validate configuration and write manifest without fetching or archiving
  -h, --help                      Show this help message
EOF
  exit "${code}"
}

strip_epoch() {
  local ver="$1"
  echo "${ver#*:}"
}

verify_fetched_package() {
  local pkg="$1"
  local ver="$2"
  local out_dir="$3"

  if [[ -n "${ver}" ]]; then
    local ver_no_epoch
    ver_no_epoch="$(strip_epoch "${ver}")"
    local dsc_file="${out_dir}/${pkg}_${ver_no_epoch}.dsc"
    if [[ ! -s "${dsc_file}" ]]; then
      echo "ERROR: missing or empty exact .dsc file for ${pkg}=${ver} (expected ${dsc_file})" >&2
      return 1
    fi
  else
    local dsc_matches=()
    while IFS= read -r -d '' f; do
      [[ -s "$f" ]] && dsc_matches+=("$f")
    done < <(find "${out_dir}" -maxdepth 1 -type f -name "${pkg}_*.dsc" -print0 2>/dev/null || true)
    if [[ ${#dsc_matches[@]} -eq 0 ]]; then
      echo "ERROR: missing or empty .dsc file for ${pkg} in ${out_dir}" >&2
      return 1
    fi
  fi

  local archive_matches=()
  while IFS= read -r -d '' f; do
    [[ -s "$f" ]] && archive_matches+=("$f")
  done < <(find "${out_dir}" -maxdepth 1 -type f \( -name "${pkg}_*.tar.*" -o -name "${pkg}_*.diff.*" \) -print0 2>/dev/null || true)

  if [[ ${#archive_matches[@]} -eq 0 ]]; then
    echo "ERROR: missing or empty source archive tarball for ${pkg}${ver:+=${ver}} in ${out_dir}" >&2
    return 1
  fi
  return 0
}

fetch_debian_snapshot() {
  local pkg="$1"
  local ver="$2"
  local out_dir="$3"
  echo "Attempting Debian snapshot download for ${pkg} ${ver}..."

  python3 -c '
import sys, json, urllib.request, urllib.parse, urllib.error, http.client, hashlib, os, re, time

pkg = sys.argv[1]
ver = sys.argv[2]
out_dir = os.path.realpath(sys.argv[3])
base_url = os.environ.get("DEBIAN_SNAPSHOT_BASE_URL", "https://snapshot.debian.org").rstrip("/")
max_retries = max(1, int(os.environ.get("SNAPSHOT_MAX_RETRIES", "5")))
retry_delay = max(0.0, float(os.environ.get("SNAPSHOT_RETRY_DELAY", "2")))

def sleep_backoff(attempt):
    if retry_delay > 0:
        time.sleep(min(retry_delay * (2 ** (attempt - 1)), 30.0))

def is_retryable_http_error(err):
    return err.code in (408, 429) or err.code >= 500

def file_sha1(path):
    h = hashlib.sha1()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest().lower()

versions_to_try = [ver]
if ":" in ver:
    versions_to_try.append(ver.split(":", 1)[1])

fileinfo = {}
for v in versions_to_try:
    q_pkg = urllib.parse.quote(pkg, safe="")
    q_ver = urllib.parse.quote(v, safe="")
    url = f"{base_url}/mr/package/{q_pkg}/{q_ver}/srcfiles?fileinfo=1"
    for attempt in range(1, max_retries + 1):
        req = urllib.request.Request(url, headers={"User-Agent": "pod-migration-gpl-source-packager"})
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                data = json.load(resp)
                fi = data.get("fileinfo", {})
                if fi:
                    fileinfo = fi
                break
        except urllib.error.HTTPError as e:
            if not is_retryable_http_error(e) or attempt == max_retries:
                break
            print(f"WARNING: snapshot metadata HTTP {e.code} for {pkg} {v} (attempt {attempt}/{max_retries}); retrying...", file=sys.stderr)
            sleep_backoff(attempt)
        except (urllib.error.URLError, http.client.HTTPException, TimeoutError, OSError, json.JSONDecodeError) as e:
            if attempt == max_retries:
                break
            print(f"WARNING: snapshot metadata request failed for {pkg} {v} (attempt {attempt}/{max_retries}): {e}; retrying...", file=sys.stderr)
            sleep_backoff(attempt)
    if fileinfo:
        break

if not fileinfo:
    print(f"ERROR: no files found on snapshot.debian.org for {pkg} {ver}", file=sys.stderr)
    sys.exit(1)

downloaded = 0
for h, entries in fileinfo.items():
    if not entries:
        continue
    if not re.fullmatch(r"[0-9a-fA-F]{40}", h):
        print(f"ERROR: invalid snapshot file hash {h!r} for {pkg} {ver}", file=sys.stderr)
        sys.exit(1)
    name = entries[0].get("name", "")
    if not name or name in (".", "..") or "/" in name or "\\" in name or "\x00" in name or os.path.basename(name) != name:
        print(f"ERROR: unsafe filename {name!r} from snapshot.debian.org for {pkg} {ver}", file=sys.stderr)
        sys.exit(1)
    dest = os.path.realpath(os.path.join(out_dir, name))
    if os.path.dirname(dest) != out_dir:
        print(f"ERROR: destination path escapes output directory: {name!r}", file=sys.stderr)
        sys.exit(1)
    if os.path.isfile(dest) and file_sha1(dest) == h.lower():
        print(f"Reusing already-verified {name} (SHA-1 {h})")
        downloaded += 1
        continue
    file_url = f"{base_url}/file/{h}"
    tmp_dest = dest + ".tmp"
    expected_size = entries[0].get("size")
    ok = False
    last_err = ""
    for attempt in range(1, max_retries + 1):
        print(f"Downloading {name} from {file_url} (attempt {attempt}/{max_retries})...")
        req_file = urllib.request.Request(
            file_url,
            headers={
                "User-Agent": "pod-migration-gpl-source-packager",
                "Connection": "close",
            },
        )
        hasher = hashlib.sha1()
        bytes_read = 0
        try:
            with urllib.request.urlopen(req_file, timeout=60) as f_in, open(tmp_dest, "wb") as f_out:
                while True:
                    chunk = f_in.read(65536)
                    if not chunk:
                        break
                    hasher.update(chunk)
                    f_out.write(chunk)
                    bytes_read += len(chunk)
        except urllib.error.HTTPError as e:
            if os.path.exists(tmp_dest):
                os.remove(tmp_dest)
            last_err = f"HTTP {e.code}: {e.reason}"
            if not is_retryable_http_error(e) or attempt == max_retries:
                break
            print(f"WARNING: download failed for {name} (attempt {attempt}/{max_retries}): {last_err}; retrying...", file=sys.stderr)
            sleep_backoff(attempt)
            continue
        except (urllib.error.URLError, http.client.HTTPException, TimeoutError, OSError) as e:
            if os.path.exists(tmp_dest):
                os.remove(tmp_dest)
            last_err = str(e)
            if attempt == max_retries:
                break
            print(f"WARNING: download failed for {name} (attempt {attempt}/{max_retries}): {last_err}; retrying...", file=sys.stderr)
            sleep_backoff(attempt)
            continue

        got_hash = hasher.hexdigest().lower()
        if got_hash == h.lower():
            os.replace(tmp_dest, dest)
            ok = True
            break

        if os.path.exists(tmp_dest):
            os.remove(tmp_dest)
        size_note = f", read {bytes_read}/{expected_size} bytes" if expected_size is not None else f", read {bytes_read} bytes"
        last_err = f"SHA-1 mismatch: expected {h}, got {got_hash}{size_note}"
        if attempt < max_retries:
            print(f"WARNING: {name} download incomplete or corrupted (attempt {attempt}/{max_retries}): {last_err}; retrying...", file=sys.stderr)
            sleep_backoff(attempt)

    if not ok:
        if os.path.exists(tmp_dest):
            os.remove(tmp_dest)
        print(f"ERROR: failed to download {name} after {max_retries} attempts: {last_err}", file=sys.stderr)
        sys.exit(1)
    downloaded += 1

if downloaded == 0:
    sys.exit(1)
print(f"Successfully downloaded {downloaded} files for {pkg} {ver} from snapshot.debian.org")
' "${pkg}" "${ver}" "${out_dir}"
}

fetch_ubuntu_snapshot() {
  local pkg="$1"
  local ver="$2"
  local out_dir="$3"
  echo "Attempting Ubuntu snapshot/Launchpad download for ${pkg} ${ver}..."

  python3 -c '
import sys, json, urllib.request, urllib.parse, urllib.error, http.client, os, time

pkg = sys.argv[1]
ver = sys.argv[2]
out_dir = os.path.realpath(sys.argv[3])
max_retries = max(1, int(os.environ.get("SNAPSHOT_MAX_RETRIES", "5")))
retry_delay = max(0.0, float(os.environ.get("SNAPSHOT_RETRY_DELAY", "2")))

def sleep_backoff(attempt):
    if retry_delay > 0:
        time.sleep(min(retry_delay * (2 ** (attempt - 1)), 30.0))

def is_retryable_http_error(err):
    return err.code in (408, 429) or err.code >= 500

def fetch_json_with_retries(url, label):
    for attempt in range(1, max_retries + 1):
        req = urllib.request.Request(url, headers={"User-Agent": "pod-migration-gpl-source-packager"})
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return json.load(resp)
        except urllib.error.HTTPError as e:
            if not is_retryable_http_error(e) or attempt == max_retries:
                print(f"Launchpad API request failed for {label}: HTTP {e.code} {e.reason}", file=sys.stderr)
                return None
            print(f"WARNING: Launchpad API HTTP {e.code} for {label} (attempt {attempt}/{max_retries}); retrying...", file=sys.stderr)
            sleep_backoff(attempt)
        except (urllib.error.URLError, http.client.HTTPException, TimeoutError, OSError, json.JSONDecodeError) as e:
            if attempt == max_retries:
                print(f"Launchpad API request failed for {label}: {e}", file=sys.stderr)
                return None
            print(f"WARNING: Launchpad API request failed for {label} (attempt {attempt}/{max_retries}): {e}; retrying...", file=sys.stderr)
            sleep_backoff(attempt)
    return None

def is_trusted_launchpad_host(host):
    host = (host or "").lower()
    return (
        host == "launchpad.net"
        or host.endswith(".launchpad.net")
        or host.endswith(".launchpadcontent.net")
        or host == "ubuntu.com"
        or host.endswith(".ubuntu.com")
    )

query = urllib.parse.urlencode({
    "ws.op": "getPublishedSources",
    "source_name": pkg,
    "version": ver,
})
url = f"https://api.launchpad.net/1.0/ubuntu/+archive/primary?{query}"

data = fetch_json_with_retries(url, f"{pkg} {ver}")
entries = data.get("entries", []) if isinstance(data, dict) else []

file_urls = []
for entry in entries:
    pub_url = entry.get("self_link")
    if not pub_url:
        continue
    parsed_pub = urllib.parse.urlparse(pub_url)
    if parsed_pub.scheme != "https" or parsed_pub.netloc.lower() != "api.launchpad.net":
        continue
    urls = fetch_json_with_retries(f"{pub_url}?ws.op=sourceFileUrls", f"{pkg} {ver} sourceFileUrls")
    if urls:
        file_urls = urls
        break

if not file_urls:
    print(f"ERROR: no source files found on Launchpad for {pkg} {ver}", file=sys.stderr)
    sys.exit(1)

downloaded = 0
for u in file_urls:
    parsed_u = urllib.parse.urlparse(u)
    if parsed_u.scheme != "https" or not is_trusted_launchpad_host(parsed_u.hostname):
        print(f"ERROR: refusing untrusted source URL {u!r} for {pkg} {ver}", file=sys.stderr)
        sys.exit(1)
    name = urllib.parse.unquote(parsed_u.path.rstrip("/").split("/")[-1])
    if not name or name in (".", "..") or "/" in name or "\\" in name or "\x00" in name or os.path.basename(name) != name:
        print(f"ERROR: unsafe filename {name!r} from Launchpad URL {u!r}", file=sys.stderr)
        sys.exit(1)
    dest = os.path.realpath(os.path.join(out_dir, name))
    if os.path.dirname(dest) != out_dir:
        print(f"ERROR: destination path escapes output directory: {name!r}", file=sys.stderr)
        sys.exit(1)
    tmp_dest = dest + ".tmp"
    ok = False
    last_err = ""
    for attempt in range(1, max_retries + 1):
        print(f"Downloading {name} from {u} (attempt {attempt}/{max_retries})...")
        req_dl = urllib.request.Request(
            u,
            headers={
                "User-Agent": "pod-migration-gpl-source-packager",
                "Connection": "close",
            },
        )
        bytes_read = 0
        expected_len = None
        try:
            with urllib.request.urlopen(req_dl, timeout=60) as f_in, open(tmp_dest, "wb") as f_out:
                cl_hdr = f_in.headers.get("Content-Length")
                if cl_hdr and cl_hdr.isdigit():
                    expected_len = int(cl_hdr)
                while True:
                    chunk = f_in.read(65536)
                    if not chunk:
                        break
                    f_out.write(chunk)
                    bytes_read += len(chunk)
        except urllib.error.HTTPError as e:
            if os.path.exists(tmp_dest):
                os.remove(tmp_dest)
            last_err = f"HTTP {e.code}: {e.reason}"
            if not is_retryable_http_error(e) or attempt == max_retries:
                break
            print(f"WARNING: download failed for {name} (attempt {attempt}/{max_retries}): {last_err}; retrying...", file=sys.stderr)
            sleep_backoff(attempt)
            continue
        except (urllib.error.URLError, http.client.HTTPException, TimeoutError, OSError) as e:
            if os.path.exists(tmp_dest):
                os.remove(tmp_dest)
            last_err = str(e)
            if attempt == max_retries:
                break
            print(f"WARNING: download failed for {name} (attempt {attempt}/{max_retries}): {last_err}; retrying...", file=sys.stderr)
            sleep_backoff(attempt)
            continue

        if expected_len is not None and bytes_read != expected_len:
            if os.path.exists(tmp_dest):
                os.remove(tmp_dest)
            last_err = f"truncated download: read {bytes_read}/{expected_len} bytes"
            if attempt < max_retries:
                print(f"WARNING: {name} {last_err} (attempt {attempt}/{max_retries}); retrying...", file=sys.stderr)
                sleep_backoff(attempt)
            continue

        os.replace(tmp_dest, dest)
        ok = True
        break

    if not ok:
        if os.path.exists(tmp_dest):
            os.remove(tmp_dest)
        print(f"ERROR: failed to download {name} after {max_retries} attempts: {last_err}", file=sys.stderr)
        sys.exit(1)
    downloaded += 1

if downloaded == 0:
    sys.exit(1)
print(f"Successfully downloaded {downloaded} files for {pkg} {ver} from Launchpad")
' "${pkg}" "${ver}" "${out_dir}"
}

fetch_manifest_sources() {
  local distro="$1"
  local manifest="$2"
  local out_dir="$3"
  local missing=()

  mkdir -p "${out_dir}"
  cd "${out_dir}"

  while read -r pkg ver _ || [[ -n "${pkg}" ]]; do
    [[ -z "${pkg}" || "${pkg}" =~ ^# ]] && continue
    local target="${pkg}"
    if [[ -n "${ver}" ]]; then
      target="${pkg}=${ver}"
    fi

    echo "Fetching ${distro} source for ${target}..."
    if apt-get source -d "${target}"; then
      echo "Successfully fetched ${target} via apt-get"
    else
      echo "WARNING: apt-get source -d ${target} failed; trying snapshot fallback..."
      local fetched=0
      if [[ -n "${ver}" ]]; then
        if [[ "${distro}" == "debian" ]]; then
          if fetch_debian_snapshot "${pkg}" "${ver}" "${out_dir}"; then
            fetched=1
          fi
        elif [[ "${distro}" == "ubuntu" ]]; then
          if fetch_ubuntu_snapshot "${pkg}" "${ver}" "${out_dir}"; then
            fetched=1
          fi
        fi
      fi
      if [[ "${fetched}" -eq 0 ]]; then
        echo "ERROR: failed to obtain corresponding source for ${target}" >&2
        missing+=("${target}")
        continue
      fi
    fi

    if ! verify_fetched_package "${pkg}" "${ver}" "${out_dir}"; then
      missing+=("${target}")
    fi
  done < "${manifest}"

  if [[ ${#missing[@]} -gt 0 ]]; then
    echo "ERROR: Failed to obtain corresponding source for ${#missing[@]} package(s):" >&2
    for m in "${missing[@]}"; do
      echo "  - ${m}" >&2
    done
    return 1
  fi
  return 0
}

require_arg() {
  if [[ $# -lt 2 || -z "$2" ]]; then
    echo "ERROR: option $1 requires a value" >&2
    usage 1
  fi
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --output-dir)
      require_arg "$1" "${2:-}"
      OUTPUT_DIR="$2"
      shift 2
      ;;
    --version)
      require_arg "$1" "${2:-}"
      VERSION="$2"
      shift 2
      ;;
    --images-file)
      require_arg "$1" "${2:-}"
      IMAGES_FILE="$2"
      IMAGES_FILE_EXPLICIT=1
      shift 2
      ;;
    --package-versions)
      require_arg "$1" "${2:-}"
      PACKAGE_VERSIONS_FILE="$2"
      shift 2
      ;;
    --runtime-package-versions)
      require_arg "$1" "${2:-}"
      RUNTIME_VERSIONS_FILE="$2"
      shift 2
      ;;
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    --internal-fetch-distro)
      require_arg "$1" "${2:-}"
      INTERNAL_FETCH_DISTRO="$2"
      shift 2
      ;;
    --manifest)
      require_arg "$1" "${2:-}"
      INTERNAL_MANIFEST="$2"
      shift 2
      ;;
    --out-dir)
      require_arg "$1" "${2:-}"
      INTERNAL_OUT_DIR="$2"
      shift 2
      ;;
    -h|--help)
      usage 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      usage 1
      ;;
  esac
done

if [[ -n "${INTERNAL_FETCH_DISTRO}" ]]; then
  if [[ -z "${INTERNAL_MANIFEST}" || -z "${INTERNAL_OUT_DIR}" ]]; then
    echo "ERROR: --manifest and --out-dir required with --internal-fetch-distro" >&2
    exit 1
  fi
  fetch_manifest_sources "${INTERNAL_FETCH_DISTRO}" "${INTERNAL_MANIFEST}" "${INTERNAL_OUT_DIR}"
  exit $?
fi

if [[ -z "${IMAGES_FILE}" ]]; then
  if [[ -f "${SCRIPT_DIR}/images.env" ]]; then
    IMAGES_FILE="${SCRIPT_DIR}/images.env"
  fi
elif [[ ! -f "${IMAGES_FILE}" ]]; then
  echo "ERROR: images file not found: ${IMAGES_FILE}" >&2
  exit 1
fi

RELEASE_IMAGES=()
if [[ -n "${IMAGES_FILE}" ]]; then
  if [[ -n "${VERSION}" ]]; then
    export IMAGE_TAG="${VERSION}"
  fi
  # shellcheck source=/dev/null
  source "${IMAGES_FILE}"
fi

if [[ -z "${VERSION}" ]]; then
  if [[ -n "${IMAGE_TAG:-}" ]]; then
    VERSION="${IMAGE_TAG}"
  elif git -C "${REPO_ROOT}" describe --tags --match 'v*' --exact-match >/dev/null 2>&1; then
    VERSION="$(git -C "${REPO_ROOT}" describe --tags --match 'v*')"
  else
    VERSION="v0.1.0-alpha"
  fi
fi

# Extract pinned Debian forky base image and snapshot timestamp from agent Dockerfile.
AGENT_DOCKERFILE="${REPO_ROOT}/engines/criu/build/agent/Dockerfile"
if [[ ! -f "${AGENT_DOCKERFILE}" ]]; then
  echo "ERROR: agent Dockerfile not found: ${AGENT_DOCKERFILE}" >&2
  exit 1
fi
DEBIAN_SNAPSHOT="$(grep -m1 '^ARG DEBIAN_SNAPSHOT=' "${AGENT_DOCKERFILE}" | cut -d= -f2 | tr -d '[:space:]' || true)"
if [[ -z "${DEBIAN_SNAPSHOT}" || ! "${DEBIAN_SNAPSHOT}" =~ ^[0-9]{8}T[0-9]{6}Z$ ]]; then
  echo "ERROR: failed to parse valid ARG DEBIAN_SNAPSHOT= timestamp from ${AGENT_DOCKERFILE} (got '${DEBIAN_SNAPSHOT}')" >&2
  exit 1
fi
DEBIAN_FORKY_IMAGE="$(awk '/^FROM debian:forky@sha256:/ {print $2; exit}' "${AGENT_DOCKERFILE}")"
if [[ -z "${DEBIAN_FORKY_IMAGE}" ]]; then
  echo "ERROR: failed to parse pinned FROM debian:forky@sha256:... image from ${AGENT_DOCKERFILE}" >&2
  exit 1
fi

# Load Debian CRIU bundle GPL/LGPL packages from --package-versions or package-versions.lock.
DEBIAN_PACKAGES=()
DEFAULT_LOCK_FILE="${REPO_ROOT}/engines/criu/build/agent/package-versions.lock"
if [[ -n "${PACKAGE_VERSIONS_FILE}" ]]; then
  if [[ ! -f "${PACKAGE_VERSIONS_FILE}" ]]; then
    echo "ERROR: package versions file not found: ${PACKAGE_VERSIONS_FILE}" >&2
    exit 1
  fi
  while IFS= read -r line || [[ -n "$line" ]]; do
    [[ -z "$line" || "$line" =~ ^# ]] && continue
    DEBIAN_PACKAGES+=("$line")
  done < "${PACKAGE_VERSIONS_FILE}"
elif [[ -f "${DEFAULT_LOCK_FILE}" ]]; then
  while IFS= read -r line || [[ -n "$line" ]]; do
    [[ -z "$line" || "$line" =~ ^# ]] && continue
    DEBIAN_PACKAGES+=("$line")
  done < "${DEFAULT_LOCK_FILE}"
else
  echo "ERROR: no package-versions file provided and default lock not found: ${DEFAULT_LOCK_FILE}" >&2
  exit 1
fi

if [[ ${#DEBIAN_PACKAGES[@]} -eq 0 ]]; then
  echo "ERROR: Debian package inventory is empty" >&2
  exit 1
fi

# Load Ubuntu 24.04 runtime base GPL/LGPL packages from --runtime-package-versions or default list.
UBUNTU_PACKAGES=()
if [[ -n "${RUNTIME_VERSIONS_FILE}" ]]; then
  if [[ ! -f "${RUNTIME_VERSIONS_FILE}" ]]; then
    echo "ERROR: runtime package versions file not found: ${RUNTIME_VERSIONS_FILE}" >&2
    exit 1
  fi
  while IFS= read -r line || [[ -n "$line" ]]; do
    [[ -z "$line" || "$line" =~ ^# ]] && continue
    UBUNTU_PACKAGES+=("$line")
  done < "${RUNTIME_VERSIONS_FILE}"
else
  UBUNTU_PACKAGES=(
    "glibc"
    "util-linux"
    "iptables"
    "bash"
    "coreutils"
    "ca-certificates"
  )
fi

if [[ ${#UBUNTU_PACKAGES[@]} -eq 0 ]]; then
  echo "ERROR: Ubuntu runtime package inventory is empty" >&2
  exit 1
fi

ARCHIVE_NAME="pod-migration-gpl-sources-${VERSION}.tar.gz"
MANIFEST_NAME="pod-migration-gpl-sources-${VERSION}.manifest.txt"
CHECKSUM_NAME="pod-migration-gpl-sources-${VERSION}.sha256"

TARGET_ARCHIVE="${OUTPUT_DIR}/${ARCHIVE_NAME}"
TARGET_MANIFEST="${OUTPUT_DIR}/${MANIFEST_NAME}"
TARGET_CHECKSUM="${OUTPUT_DIR}/${CHECKSUM_NAME}"

echo "==> Packaging GPL/LGPL sources for pod-migration release: ${VERSION}"
echo "    Output directory: ${OUTPUT_DIR}"
if [[ -n "${IMAGES_FILE}" ]]; then
  echo "    Images file:      ${IMAGES_FILE}"
elif [[ "${IMAGES_FILE_EXPLICIT}" -eq 1 ]]; then
  echo "ERROR: images file missing" >&2
  exit 1
fi
echo "    Debian image:     ${DEBIAN_FORKY_IMAGE}"
echo "    Debian snapshot:  ${DEBIAN_SNAPSHOT}"
echo "    Debian bundle packages (${#DEBIAN_PACKAGES[@]}):  ${DEBIAN_PACKAGES[*]}"
echo "    Ubuntu runtime packages (${#UBUNTU_PACKAGES[@]}): ${UBUNTU_PACKAGES[*]}"

generate_manifest() {
  local out_file="$1"
  local release_image_lines=""
  if declare -p RELEASE_IMAGES >/dev/null 2>&1 && [[ ${#RELEASE_IMAGES[@]} -gt 0 ]]; then
    local entry img_name
    for entry in "${RELEASE_IMAGES[@]}"; do
      img_name="${entry%%:*}"
      release_image_lines+=" - ${REGISTRY:-ghcr.io/gke-labs}/${img_name}:${VERSION}"$'\n'
    done
  else
    release_image_lines+=" - ${REGISTRY:-ghcr.io/gke-labs}/pod-migration-controller:${VERSION}"$'\n'
    release_image_lines+=" - ${REGISTRY:-ghcr.io/gke-labs}/pod-migration-criu-engine:${VERSION}"$'\n'
    release_image_lines+=" - ${REGISTRY:-ghcr.io/gke-labs}/pod-migration-criu-agent:${VERSION}"$'\n'
    release_image_lines+=" - ${REGISTRY:-ghcr.io/gke-labs}/pod-migration-criu-holder:${VERSION}"$'\n'
  fi

  cat <<NOTICES > "${out_file}"
GPL / LGPL SOURCE CODE DISTRIBUTION MANIFEST
Project: pod-migration (${VERSION})
Source Repository: ${OCI_IMAGE_SOURCE:-https://github.com/gke-labs/pod-migration}

This archive contains corresponding source code and distribution patches for all
software licensed under the GNU General Public License (GPL) and GNU Lesser
General Public License (LGPL) that is redistributed in pod-migration container images.

RELEASE IMAGES COVERED:
${release_image_lines%$'\n'}

Note: pod-migration-controller, pod-migration-criu-engine, and pod-migration-criu-holder
are static Go binaries on distroless/scratch with no OS GPL/LGPL packages; any Go module
notices are embedded in /THIRD_PARTY_NOTICES inside each image.

1. BUNDLED CRIU STAGE (Debian forky, snapshot ${DEBIAN_SNAPSHOT}):
$(printf ' - %s\n' "${DEBIAN_PACKAGES[@]}")

Primary source archives: http://snapshot.debian.org/archive/debian/${DEBIAN_SNAPSHOT}/pool/
Superseded package snapshot archive: https://snapshot.debian.org/

2. RUNTIME BASE STAGE (Ubuntu 24.04, pod-migration-criu-agent):
$(printf ' - %s\n' "${UBUNTU_PACKAGES[@]}")

Primary source archives: http://archive.ubuntu.com/ubuntu/pool/

3. WRITTEN OFFER FOR SOURCE CODE:
In accordance with Section 3(b) of the GNU General Public License Version 2.0
and Section 4 of the GNU Lesser General Public License Version 2.1, the pod-migration
project hereby offers to provide a complete machine-readable copy of the
corresponding source code for all GPL/LGPL software distributed in pod-migration
container images, for a period of at least three years from distribution.

To request source code, open an issue at:
  https://github.com/gke-labs/pod-migration/issues
or contact the maintainers.
NOTICES
}

mkdir -p "${OUTPUT_DIR}"

if [[ "${DRY_RUN}" -eq 1 ]]; then
  generate_manifest "${TARGET_MANIFEST}"
  echo "==> [DRY-RUN] Verified package inventory and generated manifest at ${TARGET_MANIFEST}"
  exit 0
fi

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/gpl-source-build.XXXXXX")"
trap 'rm -rf "${TMP_DIR}"' EXIT

# Detect docker or podman
DOCKER_BIN=""
if command -v docker >/dev/null 2>&1; then
  DOCKER_BIN="docker"
elif command -v podman >/dev/null 2>&1; then
  DOCKER_BIN="podman"
else
  echo "ERROR: docker or podman is required to package Debian/Ubuntu source packages." >&2
  exit 1
fi

echo "==> Fetching source packages using container images..."
mkdir -p "${TMP_DIR}/sources/debian" "${TMP_DIR}/sources/ubuntu"

# Use sudo if necessary for docker access
SUDO_PREFIX=()
if [[ "${DOCKER_BIN}" == "docker" ]] && ! docker info >/dev/null 2>&1; then
  if sudo -n docker info >/dev/null 2>&1; then
    SUDO_PREFIX=("sudo")
  fi
fi

# Fetch Debian sources from pinned snapshot.debian.org (with snapshot API fallback)
printf '%s\n' "${DEBIAN_PACKAGES[@]}" > "${TMP_DIR}/sources/debian/packages.txt"

# shellcheck disable=SC2016 # snapshot is expanded inside the container shell
"${SUDO_PREFIX[@]+"${SUDO_PREFIX[@]}"}" "${DOCKER_BIN}" run --rm \
  -v "${TMP_DIR}/sources/debian:/out" \
  -v "${SCRIPT_DIR}:/scripts:ro" \
  "${DEBIAN_FORKY_IMAGE}" bash -c '
    set -eux
    snapshot="$1"
    printf "%s\n" \
      "Types: deb deb-src" \
      "URIs: http://snapshot.debian.org/archive/debian/${snapshot}" \
      "Suites: forky forky-updates" \
      "Components: main" \
      "Signed-By: /usr/share/keyrings/debian-archive-keyring.pgp" \
      "Check-Valid-Until: no" \
      "" \
      "Types: deb deb-src" \
      "URIs: http://snapshot.debian.org/archive/debian-security/${snapshot}" \
      "Suites: forky-security" \
      "Components: main" \
      "Signed-By: /usr/share/keyrings/debian-archive-keyring.pgp" \
      "Check-Valid-Until: no" \
      >/etc/apt/sources.list.d/debian.sources
    printf "%s\n" \
      "Acquire::Retries \"5\";" \
      "Acquire::http::Timeout \"30\";" \
      "Acquire::https::Timeout \"30\";" \
      >/etc/apt/apt.conf.d/80retries
    apt-get update --error-on=any
    apt-get install -y --no-install-recommends dpkg-dev curl ca-certificates python3
    /scripts/package_gpl_sources.sh --internal-fetch-distro debian --manifest /out/packages.txt --out-dir /out
  ' _ "${DEBIAN_SNAPSHOT}"
rm -f "${TMP_DIR}/sources/debian/packages.txt"

# Fetch Ubuntu runtime sources
printf '%s\n' "${UBUNTU_PACKAGES[@]}" > "${TMP_DIR}/sources/ubuntu/packages.txt"

"${SUDO_PREFIX[@]+"${SUDO_PREFIX[@]}"}" "${DOCKER_BIN}" run --rm \
  -v "${TMP_DIR}/sources/ubuntu:/out" \
  -v "${SCRIPT_DIR}:/scripts:ro" \
  ubuntu:24.04 bash -c "
    set -eux
    printf '%s\n' \
      'Acquire::Retries \"5\";' \
      'Acquire::http::Timeout \"30\";' \
      'Acquire::https::Timeout \"30\";' \
      >/etc/apt/apt.conf.d/80retries
    sed -i 's/^Types: deb$/Types: deb deb-src/' /etc/apt/sources.list.d/ubuntu.sources 2>/dev/null || \
      sed -i 's/^deb /deb-src /' /etc/apt/sources.list 2>/dev/null || true
    apt-get update
    apt-get install -y --no-install-recommends dpkg-dev curl ca-certificates python3
    /scripts/package_gpl_sources.sh --internal-fetch-distro ubuntu --manifest /out/packages.txt --out-dir /out
  "
rm -f "${TMP_DIR}/sources/ubuntu/packages.txt"

# Verify every requested package has matching fetched source files before archiving.
for line in "${DEBIAN_PACKAGES[@]}"; do
  read -r pkg ver _ <<< "${line}"
  verify_fetched_package "${pkg}" "${ver:-}" "${TMP_DIR}/sources/debian"
done
for line in "${UBUNTU_PACKAGES[@]}"; do
  read -r pkg ver _ <<< "${line}"
  verify_fetched_package "${pkg}" "${ver:-}" "${TMP_DIR}/sources/ubuntu"
done

generate_manifest "${TARGET_MANIFEST}"
cp "${TARGET_MANIFEST}" "${TMP_DIR}/sources/GPL_SOURCE_MANIFEST.txt"

# Normalize mtime for reproducible tarballs.
if [[ -z "${SOURCE_DATE_EPOCH:-}" ]]; then
  SOURCE_DATE_EPOCH="$(git -C "${REPO_ROOT}" log -1 --format=%ct 2>/dev/null || echo 0)"
fi

echo "==> Creating reproducible compressed archive: ${TARGET_ARCHIVE}"
LC_ALL=C tar \
  --format=gnu \
  --sort=name \
  --mtime="@${SOURCE_DATE_EPOCH}" \
  --owner=0 \
  --group=0 \
  --numeric-owner \
  --mode='u=rwX,go=rX' \
  -cf - -C "${TMP_DIR}" sources/ | GZIP="" gzip -n > "${TARGET_ARCHIVE}"

echo "==> Generating SHA-256 checksum..."
if command -v sha256sum >/dev/null 2>&1; then
  (cd "${OUTPUT_DIR}" && sha256sum "${ARCHIVE_NAME}" "${MANIFEST_NAME}" > "${CHECKSUM_NAME}")
elif command -v shasum >/dev/null 2>&1; then
  (cd "${OUTPUT_DIR}" && shasum -a 256 "${ARCHIVE_NAME}" "${MANIFEST_NAME}" > "${CHECKSUM_NAME}")
else
  echo "ERROR: sha256sum or shasum is required to generate checksums." >&2
  exit 1
fi

echo "==> Validating archive readability, component coverage, and checksums..."
if [[ ! -s "${TARGET_ARCHIVE}" ]]; then
  echo "ERROR: generated archive is missing or empty: ${TARGET_ARCHIVE}" >&2
  exit 1
fi
if [[ ! -s "${TARGET_MANIFEST}" ]]; then
  echo "ERROR: generated manifest is missing or empty: ${TARGET_MANIFEST}" >&2
  exit 1
fi

ARCHIVE_LISTING="$(tar -tzf "${TARGET_ARCHIVE}")"
if [[ -z "${ARCHIVE_LISTING}" ]]; then
  echo "ERROR: archive listing is empty: ${TARGET_ARCHIVE}" >&2
  exit 1
fi
if ! grep -Fqx 'sources/GPL_SOURCE_MANIFEST.txt' <<< "${ARCHIVE_LISTING}"; then
  echo "ERROR: archive missing sources/GPL_SOURCE_MANIFEST.txt" >&2
  exit 1
fi
if ! grep -q '^sources/debian/' <<< "${ARCHIVE_LISTING}" || ! grep -q '^sources/ubuntu/' <<< "${ARCHIVE_LISTING}"; then
  echo "ERROR: archive missing expected debian or ubuntu source directories" >&2
  exit 1
fi

escape_ere() {
  # shellcheck disable=SC2016 # $ is a literal regex metacharacter inside single quotes
  printf '%s' "$1" | sed -e 's/[.[\*^$()+?{|}\\]/\\&/g'
}

validate_archive_distro_entries() {
  local distro="$1"
  shift
  local line pkg pkg_re ver ver_no_epoch
  for line in "$@"; do
    read -r pkg ver _ <<< "${line}"
    pkg_re="$(escape_ere "${pkg}")"
    if [[ -n "${ver:-}" ]]; then
      ver_no_epoch="$(strip_epoch "${ver}")"
      if ! grep -Fqx "sources/${distro}/${pkg}_${ver_no_epoch}.dsc" <<< "${ARCHIVE_LISTING}"; then
        echo "ERROR: archive missing exact .dsc entry sources/${distro}/${pkg}_${ver_no_epoch}.dsc" >&2
        return 1
      fi
    else
      if ! grep -Eq "^sources/${distro}/${pkg_re}_[^/]*\.dsc$" <<< "${ARCHIVE_LISTING}"; then
        echo "ERROR: archive missing .dsc entry for ${distro} package ${pkg}" >&2
        return 1
      fi
    fi
    if ! grep -Eq "^sources/${distro}/${pkg_re}_.*\.(tar\.|diff\.)" <<< "${ARCHIVE_LISTING}"; then
      echo "ERROR: archive missing source tarball entry for ${distro} package ${pkg}${ver:+ (${ver})}" >&2
      return 1
    fi
  done
}

validate_archive_distro_entries debian "${DEBIAN_PACKAGES[@]}"
validate_archive_distro_entries ubuntu "${UBUNTU_PACKAGES[@]}"

if command -v sha256sum >/dev/null 2>&1; then
  (cd "${OUTPUT_DIR}" && sha256sum -c "${CHECKSUM_NAME}")
elif command -v shasum >/dev/null 2>&1; then
  (cd "${OUTPUT_DIR}" && shasum -a 256 -c "${CHECKSUM_NAME}")
fi

echo "==> Successfully packaged and verified GPL/LGPL sources:"
echo "    Archive:  ${TARGET_ARCHIVE} ($(du -h "${TARGET_ARCHIVE}" | cut -f1))"
echo "    Manifest: ${TARGET_MANIFEST}"
echo "    Checksum: ${TARGET_CHECKSUM}"
