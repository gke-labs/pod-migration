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
# Release gate that inspects built container images and verifies
# /THIRD_PARTY_NOTICES/ (and CRIU/OS package notices for criu-agent)
# without executing untrusted image entrypoints.
#
# Usage:
#   tools/release/verify_notices.sh [OPTIONS] [IMAGE ...]

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEFAULT_IMAGES_ENV="${SCRIPT_DIR}/images.env"

IMAGES_ENV="${DEFAULT_IMAGES_ENV}"
TAG_OVERRIDE=""
REGISTRY_OVERRIDE=""
RUNTIME="auto"
FORMAT="text"
IMAGES=()

usage() {
  local code="${1:-0}"
  cat <<EOF
Usage: $(basename "$0") [OPTIONS] [IMAGE ...]

Verifies /THIRD_PARTY_NOTICES/ compliance (and CRIU/OS package notices for
criu-agent) inside built container images without executing image entrypoints.

If no IMAGE arguments are given, verifies all four release images defined in
tools/release/images.env (controller, criu-engine, criu-agent, criu-holder).

Supported IMAGE forms:
  - Container image reference (inspected via docker create+export or crane export)
  - Local rootfs or OCI/docker-save tarball path (or tar:<path>, oci-archive:<path>)

Options:
  --tag TAG            Override IMAGE_TAG when loading images from images.env
  --registry REG       Override REGISTRY when loading images from images.env
  --images-env FILE    Path to images.env (default: ${DEFAULT_IMAGES_ENV})
  --runtime MODE       Inspection backend: auto, docker, crane, tar (default: auto)
  --format FMT         Output format: text, json (default: text)
  -h, --help           Show this help message
EOF
  exit "${code}"
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --tag)
      [[ $# -ge 2 ]] || { echo "ERROR: --tag requires a value" >&2; usage 2; }
      TAG_OVERRIDE="$2"
      shift 2
      ;;
    --registry)
      [[ $# -ge 2 ]] || { echo "ERROR: --registry requires a value" >&2; usage 2; }
      REGISTRY_OVERRIDE="$2"
      shift 2
      ;;
    --images-env)
      [[ $# -ge 2 ]] || { echo "ERROR: --images-env requires a value" >&2; usage 2; }
      IMAGES_ENV="$2"
      shift 2
      ;;
    --runtime)
      [[ $# -ge 2 ]] || { echo "ERROR: --runtime requires a value" >&2; usage 2; }
      RUNTIME="$2"
      shift 2
      ;;
    --format)
      [[ $# -ge 2 ]] || { echo "ERROR: --format requires a value" >&2; usage 2; }
      FORMAT="$2"
      shift 2
      ;;
    -h|--help)
      usage 0
      ;;
    --)
      shift
      while [[ $# -gt 0 ]]; do
        IMAGES+=("$1")
        shift
      done
      ;;
    -*)
      echo "ERROR: unknown option: $1" >&2
      usage 2
      ;;
    *)
      IMAGES+=("$1")
      shift
      ;;
  esac
done

case "${RUNTIME}" in
  auto|docker|crane|tar) ;;
  *)
    echo "ERROR: unsupported --runtime '${RUNTIME}' (expected: auto, docker, crane, tar)" >&2
    exit 2
    ;;
esac

case "${FORMAT}" in
  text|json) ;;
  *)
    echo "ERROR: unsupported --format '${FORMAT}' (expected: text, json)" >&2
    exit 2
    ;;
esac

if ! command -v python3 >/dev/null 2>&1; then
  echo "ERROR: python3 is required to inspect image archives" >&2
  exit 1
fi

if [[ ${#IMAGES[@]} -eq 0 ]]; then
  if [[ ! -f "${IMAGES_ENV}" ]]; then
    echo "ERROR: images.env not found at ${IMAGES_ENV}" >&2
    exit 1
  fi
  if [[ -n "${REGISTRY_OVERRIDE}" ]]; then
    export REGISTRY="${REGISTRY_OVERRIDE}"
    export IMAGE_REGISTRY="${REGISTRY_OVERRIDE}"
  fi
  if [[ -n "${TAG_OVERRIDE}" ]]; then
    export IMAGE_TAG="${TAG_OVERRIDE}"
  fi
  CONTROLLER_IMAGE=""
  CRIU_ENGINE_IMAGE=""
  CRIU_AGENT_IMAGE=""
  CRIU_HOLDER_IMAGE=""
  # IMAGES_ENV is runtime-configurable via --images-env.
  # shellcheck disable=SC1090
  source "${IMAGES_ENV}"
  for ref in "${CONTROLLER_IMAGE}" "${CRIU_ENGINE_IMAGE}" "${CRIU_AGENT_IMAGE}" "${CRIU_HOLDER_IMAGE}"; do
    if [[ -z "${ref}" ]]; then
      echo "ERROR: ${IMAGES_ENV} did not define all four release image variables" >&2
      exit 1
    fi
  done
  IMAGES=(
    "${CONTROLLER_IMAGE}"
    "${CRIU_ENGINE_IMAGE}"
    "${CRIU_AGENT_IMAGE}"
    "${CRIU_HOLDER_IMAGE}"
  )
fi

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/verify-notices.XXXXXX")"
ACTIVE_DOCKER_CID=""
trap 'if [[ -n "${ACTIVE_DOCKER_CID}" ]]; then docker rm -f "${ACTIVE_DOCKER_CID}" >/dev/null 2>&1 || true; fi; rm -rf "${TMP_DIR}"' EXIT

detect_backend_for_image() {
  local image="$1"
  if [[ "${image}" == tar:* || "${image}" == oci-archive:* ]]; then
    echo "tar"
    return 0
  fi
  if [[ "${RUNTIME}" == "tar" ]]; then
    echo "tar"
    return 0
  fi
  if [[ "${RUNTIME}" == "auto" && -f "${image}" ]]; then
    echo "tar"
    return 0
  fi
  if [[ "${RUNTIME}" == "docker" ]]; then
    if ! command -v docker >/dev/null 2>&1; then
      echo "ERROR: --runtime docker requested but 'docker' is not installed" >&2
      return 1
    fi
    echo "docker"
    return 0
  fi
  if [[ "${RUNTIME}" == "crane" ]]; then
    if ! command -v crane >/dev/null 2>&1; then
      echo "ERROR: --runtime crane requested but 'crane' is not installed" >&2
      return 1
    fi
    echo "crane"
    return 0
  fi
  if command -v docker >/dev/null 2>&1; then
    echo "docker"
    return 0
  fi
  if command -v crane >/dev/null 2>&1; then
    echo "crane"
    return 0
  fi
  echo "ERROR: neither 'docker' nor 'crane' is available to inspect '${image}'" >&2
  return 1
}

export_image_to_tar() {
  local image="$1"
  local backend="$2"
  local out_tar="$3"
  local err_file="$4"

  case "${backend}" in
    tar)
      local tar_path="${image}"
      tar_path="${tar_path#tar:}"
      tar_path="${tar_path#oci-archive:}"
      if [[ ! -f "${tar_path}" ]]; then
        echo "tarball not found: ${tar_path}" > "${err_file}"
        return 1
      fi
      printf '%s\n' "${tar_path}"
      return 0
      ;;
    docker)
      local cid=""
      if ! cid="$(docker create "${image}" 2>"${err_file}")"; then
        return 1
      fi
      cid="${cid//$'\r'/}"
      cid="${cid%%$'\n'*}"
      if [[ -z "${cid}" ]]; then
        echo "docker create returned an empty container ID for ${image}" > "${err_file}"
        return 1
      fi
      ACTIVE_DOCKER_CID="${cid}"
      local rc=0
      if ! docker export "${cid}" > "${out_tar}" 2>"${err_file}"; then
        rc=1
      fi
      docker rm -f "${cid}" >/dev/null 2>&1 || true
      ACTIVE_DOCKER_CID=""
      if [[ ${rc} -ne 0 ]]; then
        return 1
      fi
      printf '%s\n' "${out_tar}"
      return 0
      ;;
    crane)
      if ! crane export "${image}" - > "${out_tar}" 2>"${err_file}"; then
        return 1
      fi
      printf '%s\n' "${out_tar}"
      return 0
      ;;
    *)
      echo "unsupported backend: ${backend}" > "${err_file}"
      return 1
      ;;
  esac
}

inspect_tar_archive() {
  local image="$1"
  local tar_path="$2"
  python3 - "${image}" "${tar_path}" <<'PY'
import io
import json
import os
import posixpath
import re
import sys
import tarfile

image_ref = sys.argv[1]
tar_path = sys.argv[2]

LICENSE_NAME_RE = re.compile(
    r"^(licen[sc]e|copying|unlicen[sc]e)", re.IGNORECASE
)
NOTICE_NAME_RE = re.compile(
    r"^(licen[sc]e|copying|unlicen[sc]e|notice|copyright)|\.copyright$",
    re.IGNORECASE,
)


def norm_path(name: str) -> str:
    cleaned = name.replace("\\", "/")
    while cleaned.startswith("./"):
        cleaned = cleaned[2:]
    cleaned = cleaned.lstrip("/")
    if not cleaned or cleaned == ".":
        return ""
    normed = posixpath.normpath(cleaned)
    if normed in ("", ".") or normed.startswith(".."):
        return ""
    return normed


def detect_role(ref: str) -> str:
    lower = ref.lower()
    if "criu-agent" in lower:
        return "criu-agent"
    if "criu-holder" in lower:
        return "criu-holder"
    if "criu-engine" in lower:
        return "criu-engine"
    if "controller" in lower:
        return "controller"
    return "generic"


def is_interesting_path(p: str) -> bool:
    return (
        p == "THIRD_PARTY_NOTICES"
        or p.startswith("THIRD_PARTY_NOTICES/")
        or p == "opt/criu-bundle"
        or p.startswith("opt/criu-bundle/licenses")
        or p == "licenses"
        or p.startswith("licenses/")
    )


def apply_layer_tar(tf: tarfile.TarFile, files: dict, dirs: set, symlinks: dict):
    """Apply a single rootfs or OCI layer tar into the virtual filesystem state."""
    members = tf.getmembers()
    # First pass: handle OCI opaque whiteouts (.wh..wh..opq) and explicit whiteouts (.wh.<name>)
    for m in members:
        p = norm_path(m.name)
        if not p:
            continue
        base = posixpath.basename(p)
        parent = posixpath.dirname(p)
        if base == ".wh..wh..opq":
            prefix = f"{parent}/" if parent else ""
            for k in [k for k in list(files) if k.startswith(prefix)]:
                del files[k]
            for k in [k for k in list(symlinks) if k.startswith(prefix)]:
                del symlinks[k]
            for d in [d for d in list(dirs) if d.startswith(prefix)]:
                dirs.discard(d)
        elif base.startswith(".wh."):
            target_name = base[4:]
            target = f"{parent}/{target_name}" if parent else target_name
            files.pop(target, None)
            symlinks.pop(target, None)
            dirs.discard(target)
            tprefix = f"{target}/"
            for k in [k for k in list(files) if k.startswith(tprefix)]:
                del files[k]
            for k in [k for k in list(symlinks) if k.startswith(tprefix)]:
                del symlinks[k]
            for d in [d for d in list(dirs) if d.startswith(tprefix)]:
                dirs.discard(d)

    # Second pass: apply directories, files, hardlinks, and symlinks
    for m in members:
        p = norm_path(m.name)
        if not p:
            continue
        base = posixpath.basename(p)
        if base.startswith(".wh."):
            continue

        # Record ancestor directories
        anc = posixpath.dirname(p)
        while anc:
            dirs.add(anc)
            anc = posixpath.dirname(anc)

        if m.isdir():
            dirs.add(p)
            files.pop(p, None)
            symlinks.pop(p, None)
        elif m.issym():
            symlinks[p] = m.linkname
            files.pop(p, None)
        elif m.islnk():
            target = norm_path(m.linkname)
            if target in files:
                files[p] = files[target]
                symlinks.pop(p, None)
            elif is_interesting_path(p):
                files[p] = {"size": m.size, "content": None}
                symlinks.pop(p, None)
        elif m.isfile():
            content = None
            if p in (
                "THIRD_PARTY_NOTICES/go-modules.txt",
                "opt/criu-bundle/licenses/package-versions.txt",
                "licenses/runtime-package-versions.txt",
            ):
                fobj = tf.extractfile(m)
                if fobj is not None:
                    content = fobj.read()
            files[p] = {"size": m.size, "content": content}
            symlinks.pop(p, None)


def load_image_fs(path: str):
    files = {}
    dirs = set()
    symlinks = {}

    with tarfile.open(path, mode="r:*") as outer:
        names = {norm_path(n) for n in outer.getnames()}

        # Case 1: OCI image layout tarball (oci-layout + index.json)
        if "oci-layout" in names and "index.json" in names:
            idx_member = outer.getmember(
                next(n for n in outer.getnames() if norm_path(n) == "index.json")
            )
            index = json.load(outer.extractfile(idx_member))
            manifests = index.get("manifests", [])
            if not manifests:
                raise ValueError("OCI archive index.json has no manifests")

            def read_blob(digest: str) -> bytes:
                if ":" not in digest:
                    raise ValueError(f"invalid OCI digest: {digest}")
                alg, hexval = digest.split(":", 1)
                blob_rel = f"blobs/{alg}/{hexval}"
                for m in outer.getmembers():
                    if norm_path(m.name) == blob_rel:
                        return outer.extractfile(m).read()
                raise ValueError(f"missing OCI blob: {blob_rel}")

            desc = manifests[0]
            manifest_bytes = read_blob(desc["digest"])
            manifest = json.loads(manifest_bytes.decode("utf-8"))
            # Handle nested image index
            if "manifests" in manifest and "layers" not in manifest:
                nested = manifest["manifests"][0]
                manifest = json.loads(read_blob(nested["digest"]).decode("utf-8"))
            for layer in manifest.get("layers", []):
                layer_bytes = read_blob(layer["digest"])
                with tarfile.open(fileobj=io.BytesIO(layer_bytes), mode="r:*") as ltf:
                    apply_layer_tar(ltf, files, dirs, symlinks)
            return files, dirs, symlinks

        # Case 2: docker save tarball (manifest.json with Layers list)
        if "manifest.json" in names:
            mf_name = next(
                n for n in outer.getnames() if norm_path(n) == "manifest.json"
            )
            mf_data = json.load(outer.extractfile(outer.getmember(mf_name)))
            if isinstance(mf_data, list) and mf_data and "Layers" in mf_data[0]:
                member_by_norm = {norm_path(m.name): m for m in outer.getmembers()}
                for layer_name in mf_data[0]["Layers"]:
                    ln = norm_path(layer_name)
                    if ln not in member_by_norm:
                        raise ValueError(f"missing layer in docker-save archive: {layer_name}")
                    layer_bytes = outer.extractfile(member_by_norm[ln]).read()
                    with tarfile.open(fileobj=io.BytesIO(layer_bytes), mode="r:*") as ltf:
                        apply_layer_tar(ltf, files, dirs, symlinks)
                return files, dirs, symlinks

        # Case 3: flat rootfs tarball (docker export / crane export)
        apply_layer_tar(outer, files, dirs, symlinks)
        return files, dirs, symlinks


def resolve_file(path: str, files: dict, symlinks: dict, depth: int = 0):
    if depth > 16:
        return None
    if path in files:
        return files[path]
    if path in symlinks:
        target = symlinks[path]
        if target.startswith("/"):
            next_path = norm_path(target)
        else:
            next_path = norm_path(posixpath.join(posixpath.dirname(path), target))
        if not next_path:
            return None
        return resolve_file(next_path, files, symlinks, depth + 1)
    return None


errors = []
notice_files_count = 0
go_modules_count = 0
role = detect_role(image_ref)

try:
    files, dirs, symlinks = load_image_fs(tar_path)
except Exception as exc:
    result = {
        "image": image_ref,
        "role": role,
        "status": "FAIL",
        "notice_files": 0,
        "go_modules": 0,
        "errors": [f"failed to read image archive: {exc}"],
    }
    print(json.dumps(result))
    sys.exit(0)

# Promote role to criu-agent if /opt/criu-bundle is present even under a custom image tag
if role == "generic" and (
    "opt/criu-bundle" in dirs
    or any(p.startswith("opt/criu-bundle/") for p in files)
    or any(p.startswith("opt/criu-bundle/") for p in dirs)
):
    role = "criu-agent"

# 1. /THIRD_PARTY_NOTICES/ directory exists
tpn_prefix = "THIRD_PARTY_NOTICES/"
tpn_entries = [p for p in files if p.startswith(tpn_prefix)] + [
    p for p in symlinks if p.startswith(tpn_prefix)
]
tpn_exists = ("THIRD_PARTY_NOTICES" in dirs) or bool(tpn_entries)

if not tpn_exists:
    errors.append("missing /THIRD_PARTY_NOTICES/ directory")
else:
    if not tpn_entries:
        errors.append("/THIRD_PARTY_NOTICES/ directory is empty")
    else:
        # 2. Validate notice/license files under /THIRD_PARTY_NOTICES/ (excluding reciprocal-source/)
        recip_prefix = "THIRD_PARTY_NOTICES/reciprocal-source/"
        for p in sorted(set(tpn_entries)):
            if p.startswith(recip_prefix):
                continue
            base = posixpath.basename(p)
            if p in symlinks:
                resolved = resolve_file(p, files, symlinks)
                if resolved is None:
                    errors.append(f"dangling symlink under notices: /{p}")
                    continue
                size = resolved["size"]
            else:
                size = files[p]["size"]

            if NOTICE_NAME_RE.search(base):
                if size <= 0:
                    errors.append(f"zero-byte notice/license file: /{p}")
                else:
                    notice_files_count += 1

        if notice_files_count == 0:
            errors.append(
                "no valid non-zero-byte license or notice files found in /THIRD_PARTY_NOTICES/"
            )

        # 3. Go stdlib LICENSE
        stdlib_lic = resolve_file("THIRD_PARTY_NOTICES/go-stdlib/LICENSE", files, symlinks)
        if stdlib_lic is None:
            errors.append("missing /THIRD_PARTY_NOTICES/go-stdlib/LICENSE")
        elif stdlib_lic["size"] <= 0:
            errors.append("zero-byte /THIRD_PARTY_NOTICES/go-stdlib/LICENSE")

        # 4. go-modules.txt manifest and per-module license verification
        go_mods_entry = resolve_file("THIRD_PARTY_NOTICES/go-modules.txt", files, symlinks)
        if go_mods_entry is None:
            errors.append("missing /THIRD_PARTY_NOTICES/go-modules.txt")
        else:
            raw = go_mods_entry.get("content") or b""
            lines = [
                ln.strip()
                for ln in raw.decode("utf-8", errors="replace").splitlines()
                if ln.strip() and not ln.strip().startswith("#")
            ]
            go_modules_count = len(lines)
            if role in ("controller", "criu-engine", "criu-agent") and go_modules_count == 0:
                errors.append(
                    f"empty /THIRD_PARTY_NOTICES/go-modules.txt for {role} image (expected Go module dependencies)"
                )
            for ln in lines:
                parts = ln.split()
                if len(parts) < 2:
                    errors.append(f"malformed /THIRD_PARTY_NOTICES/go-modules.txt entry: '{ln}'")
                    continue
                mod_path, mod_ver = parts[0], parts[1]
                mod_prefix = f"THIRD_PARTY_NOTICES/{mod_path}/"
                found_valid_lic = False
                for p in tpn_entries:
                    if not p.startswith(mod_prefix):
                        continue
                    rel = p[len(mod_prefix):]
                    if "/" in rel:
                        continue
                    if LICENSE_NAME_RE.search(rel):
                        resolved = resolve_file(p, files, symlinks)
                        if resolved is not None and resolved["size"] > 0:
                            found_valid_lic = True
                            break
                if not found_valid_lic:
                    errors.append(
                        f"missing non-empty license file for Go module {mod_path}@{mod_ver} under /THIRD_PARTY_NOTICES/{mod_path}/"
                    )

# 5. CRIU & OS package notices for criu-agent
if role == "criu-agent":
    criu_lic_prefix = "opt/criu-bundle/licenses/"
    criu_lic_entries = [p for p in files if p.startswith(criu_lic_prefix)] + [
        p for p in symlinks if p.startswith(criu_lic_prefix)
    ]
    if "opt/criu-bundle/licenses" not in dirs and not criu_lic_entries:
        errors.append("missing /opt/criu-bundle/licenses/ directory")
    else:
        criu_copy = resolve_file("opt/criu-bundle/licenses/criu.copyright", files, symlinks)
        if criu_copy is None:
            errors.append("missing /opt/criu-bundle/licenses/criu.copyright")
        elif criu_copy["size"] <= 0:
            errors.append("zero-byte /opt/criu-bundle/licenses/criu.copyright")

        for p in sorted(set(criu_lic_entries)):
            if p.endswith(".copyright"):
                resolved = resolve_file(p, files, symlinks)
                if resolved is None:
                    errors.append(f"dangling symlink: /{p}")
                elif resolved["size"] <= 0:
                    if p != "opt/criu-bundle/licenses/criu.copyright":
                        errors.append(f"zero-byte copyright file: /{p}")

        pkg_ver = resolve_file("opt/criu-bundle/licenses/package-versions.txt", files, symlinks)
        if pkg_ver is None:
            errors.append("missing /opt/criu-bundle/licenses/package-versions.txt")
        elif pkg_ver["size"] <= 0:
            errors.append("zero-byte /opt/criu-bundle/licenses/package-versions.txt")
        else:
            raw_pkg = (pkg_ver.get("content") or b"").decode("utf-8", errors="replace")
            pkg_lines = [
                ln.strip()
                for ln in raw_pkg.splitlines()
                if ln.strip() and not ln.strip().startswith("#")
            ]
            if not any(ln.split()[0] == "criu" for ln in pkg_lines):
                errors.append(
                    "/opt/criu-bundle/licenses/package-versions.txt does not list 'criu' source package"
                )

    rt_ver = resolve_file("licenses/runtime-package-versions.txt", files, symlinks)
    if rt_ver is None:
        errors.append("missing /licenses/runtime-package-versions.txt")
    elif rt_ver["size"] <= 0:
        errors.append("zero-byte /licenses/runtime-package-versions.txt")

result = {
    "image": image_ref,
    "role": role,
    "status": "PASS" if not errors else "FAIL",
    "notice_files": notice_files_count,
    "go_modules": go_modules_count,
    "errors": errors,
}
print(json.dumps(result))
PY
}

RESULTS_JSONL="${TMP_DIR}/results.jsonl"
: > "${RESULTS_JSONL}"

PASS_COUNT=0
FAIL_COUNT=0
TOTAL_COUNT=${#IMAGES[@]}

idx=0
for image in "${IMAGES[@]}"; do
  idx=$((idx + 1))
  err_file="${TMP_DIR}/err_${idx}.txt"
  out_tar="${TMP_DIR}/export_${idx}.tar"
  : > "${err_file}"

  backend=""
  if ! backend="$(detect_backend_for_image "${image}" 2>"${err_file}")"; then
    err_msg="$(tr '\n' ' ' < "${err_file}" | sed 's/[[:space:]]*$//')"
    res_json="$(python3 -c 'import json,sys; print(json.dumps({"image":sys.argv[1],"role":"unknown","status":"FAIL","notice_files":0,"go_modules":0,"errors":[sys.argv[2]]}))' "${image}" "${err_msg}")"
  else
    tar_to_inspect=""
    if ! tar_to_inspect="$(export_image_to_tar "${image}" "${backend}" "${out_tar}" "${err_file}")"; then
      err_msg="$(tr '\n' ' ' < "${err_file}" | sed 's/[[:space:]]*$//')"
      [[ -n "${err_msg}" ]] || err_msg="failed to export image via ${backend}"
      res_json="$(python3 -c 'import json,sys; print(json.dumps({"image":sys.argv[1],"role":"unknown","status":"FAIL","notice_files":0,"go_modules":0,"errors":[sys.argv[2]]}))' "${image}" "failed to inspect via ${backend}: ${err_msg}")"
    else
      res_json="$(inspect_tar_archive "${image}" "${tar_to_inspect}")"
    fi
  fi

  rm -f "${out_tar}"
  printf '%s\n' "${res_json}" >> "${RESULTS_JSONL}"

  status="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["status"])' "${res_json}")"
  if [[ "${status}" == "PASS" ]]; then
    PASS_COUNT=$((PASS_COUNT + 1))
  else
    FAIL_COUNT=$((FAIL_COUNT + 1))
  fi
done

if [[ "${FORMAT}" == "json" ]]; then
  python3 - "${RESULTS_JSONL}" "${PASS_COUNT}" "${FAIL_COUNT}" "${TOTAL_COUNT}" <<'PY'
import json, sys
results = []
with open(sys.argv[1], "r", encoding="utf-8") as f:
    for line in f:
        line = line.strip()
        if line:
            results.append(json.loads(line))
out = {
    "passed": int(sys.argv[2]),
    "failed": int(sys.argv[3]),
    "total": int(sys.argv[4]),
    "results": results,
}
print(json.dumps(out, indent=2))
PY
else
  python3 - "${RESULTS_JSONL}" "${PASS_COUNT}" "${FAIL_COUNT}" "${TOTAL_COUNT}" <<'PY'
import json, sys
results = []
with open(sys.argv[1], "r", encoding="utf-8") as f:
    for line in f:
        line = line.strip()
        if line:
            results.append(json.loads(line))

for r in results:
    if r["status"] == "PASS":
        print(
            f"[PASS] {r['image']} (role={r['role']}, notice_files={r['notice_files']}, go_modules={r['go_modules']})"
        )
    else:
        line = f"[FAIL] {r['image']} (role={r['role']})"
        print(line)
        print(line, file=sys.stderr)
        for err in r["errors"]:
            detail = f"  - {err}"
            print(detail)
            print(detail, file=sys.stderr)

summary = f"Summary: {sys.argv[2]}/{sys.argv[4]} images passed, {sys.argv[3]}/{sys.argv[4]} failed."
print(summary)
if int(sys.argv[3]) > 0:
    print(f"ERROR: /THIRD_PARTY_NOTICES/ compliance check failed ({sys.argv[3]}/{sys.argv[4]} images failed).", file=sys.stderr)
PY
fi

if [[ ${FAIL_COUNT} -gt 0 ]]; then
  exit 1
fi
exit 0
