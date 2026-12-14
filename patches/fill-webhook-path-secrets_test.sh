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
# Unit tests for patches/fill-webhook-path-secrets.sh, against a fake kubectl.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
TARGET="${SCRIPT_DIR}/fill-webhook-path-secrets.sh"
MANIFEST="${REPO_ROOT}/controller/deploy.yaml"
CRIU_MANIFEST="${REPO_ROOT}/engines/criu/deploy/deploy.yaml"

TMP="$(mktemp -d)"
trap 'rm -rf "${TMP}"' EXIT

# Three secrets as `openssl rand -hex 32` prints them.
E1="9f2c4e6a8b0d1f3e5a7c9b1d3f5e7a9c0b2d4f6e8a1c3e5b7d9f0a2c4e6b8d1f"
M1="3a5c7e9b1d3f5a7c9e0b2d4f6a8c1e3b5d7f9a0c2e4b6d8f1a3c5e7b9d0f2a4c"
C1="1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2c"

# The fake kubectl answers only the exact calls the script should make, for a
# cluster whose pod-migration-webhook-path Secret is FAKE_STATE:
#   both           the Secret holds FAKE_EVICTION and FAKE_MUTATING
#   all            the Secret holds FAKE_EVICTION, FAKE_MUTATING, and FAKE_CRIU
#   eviction-only  the Secret has no mutating key
#   both-invalid   the Secret holds placeholders for both keys
#   criu-invalid   the Secret holds placeholders for all keys (or FAKE_CRIU_STATE)
#   none           no Secret and no webhook configuration (a new cluster)
#   none-plain     no Secret, webhook configuration on plain paths (an
#                  install from before the webhook path secrets)
#   none-secret    no Secret, but the webhook configuration already uses a
#                  secret path (the Secret was deleted, or lives elsewhere)
#   error          kubectl can't reach the cluster
# With FAKE_CONTEXT set, every call must start with --context FAKE_CONTEXT.
# Each call's arguments are appended to FAKE_ARGS_LOG.
mkdir -p "${TMP}/bin"
cat >"${TMP}/bin/kubectl" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"${FAKE_ARGS_LOG}"
seen_context=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --request-timeout=5s)
      shift
      ;;
    --context)
      if [[ -z "${FAKE_CONTEXT:-}" || "${2:-}" != "${FAKE_CONTEXT}" ]]; then
        echo "fake kubectl: expected --context ${FAKE_CONTEXT:-<none>}: $*" >&2
        exit 2
      fi
      seen_context=1
      shift 2
      ;;
    *)
      break
      ;;
  esac
done
if [[ -n "${FAKE_CONTEXT:-}" && "${seen_context}" -ne 1 ]]; then
  echo "fake kubectl: expected --context ${FAKE_CONTEXT}: $*" >&2
  exit 2
fi
if [[ "${FAKE_STATE}" == "error" ]]; then
  echo "The connection to the server was refused" >&2
  exit 1
fi
case "$*" in
  "-n pod-migration-system get secret pod-migration-webhook-path --ignore-not-found -o name")
    case "${FAKE_STATE}" in none*) ;; *) echo "secret/pod-migration-webhook-path" ;; esac
    exit 0
    ;;
  "-n pod-migration-system get secret pod-migration-webhook-path -o jsonpath={.data.eviction}")
    if [[ "${FAKE_STATE}" == "both-invalid" ]]; then
      printf '%s' "<YOUR_EVICTION_WEBHOOK_PATH_SECRET>" | base64 | tr -d '\n'
    else
      printf '%s' "${FAKE_EVICTION}" | base64 | tr -d '\n'
    fi
    exit 0
    ;;
  "-n pod-migration-system get secret pod-migration-webhook-path -o jsonpath={.data.mutating}")
    if [[ "${FAKE_STATE}" == "both" || "${FAKE_STATE}" == "all" ]]; then printf '%s' "${FAKE_MUTATING}" | base64 | tr -d '\n'; fi
    if [[ "${FAKE_STATE}" == "both-invalid" ]]; then printf '%s' "<YOUR_MUTATING_WEBHOOK_PATH_SECRET>" | base64 | tr -d '\n'; fi
    exit 0
    ;;
  "get validatingwebhookconfiguration validating-webhook-configuration --ignore-not-found -o jsonpath={.webhooks[*].clientConfig.service.path}")
    case "${FAKE_STATE}" in
      none-plain) echo "/validate-v1-pod-eviction" ;;
      none-secret) echo "/validate-v1-pod-eviction/${FAKE_EVICTION}" ;;
    esac
    exit 0
    ;;
  "-n pod-migration-criu-system get secret pod-migrate-psengine-webhook-path --ignore-not-found -o name")
    case "${FAKE_CRIU_STATE:-${FAKE_STATE}}" in none*) ;; *) echo "secret/pod-migrate-psengine-webhook-path" ;; esac
    exit 0
    ;;
  "-n pod-migration-criu-system get secret pod-migrate-psengine-webhook-path -o jsonpath={.data.secret}")
    case "${FAKE_CRIU_STATE:-${FAKE_STATE}}" in
      criu-invalid) printf 'too-short' | base64 | tr -d '\n' ;;
      *) printf '%s' "${FAKE_CRIU:-${C1}}" | base64 | tr -d '\n' ;;
    esac
    exit 0
    ;;
  "get mutatingwebhookconfiguration pod-migrate-psengine-restore-inject --ignore-not-found -o jsonpath={.webhooks[*].clientConfig.service.path}")
    case "${FAKE_CRIU_STATE:-${FAKE_STATE}}" in
      none-plain) echo "/psengine-restore-inject" ;;
      none-secret) echo "/psengine-restore-inject/${FAKE_CRIU:-${C1}}" ;;
    esac
    exit 0
    ;;
esac
echo "fake kubectl: unexpected call: $*" >&2
exit 2
EOF
chmod +x "${TMP}/bin/kubectl"

# awk and sed run through wrappers that also log their arguments to
# FAKE_ARGS_LOG, to check that the secrets reach them through environment only.
REAL_AWK="$(command -v awk)"
export REAL_AWK
cat >"${TMP}/bin/awk" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"${FAKE_ARGS_LOG}"
exec "${REAL_AWK}" "$@"
EOF
chmod +x "${TMP}/bin/awk"

REAL_SED="$(command -v sed)"
export REAL_SED
cat >"${TMP}/bin/sed" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"${FAKE_ARGS_LOG}"
exec "${REAL_SED}" "$@"
EOF
chmod +x "${TMP}/bin/sed"

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

run_manifest() {
  local manifest="$1" state="$2"
  shift 2
  : >"${TMP}/kubectl-args"
  local code=0
  PATH="${TMP}/bin:${PATH}" FAKE_STATE="${state}" FAKE_EVICTION="${E1}" FAKE_MUTATING="${M1}" FAKE_CRIU="${C1}" \
    FAKE_ARGS_LOG="${TMP}/kubectl-args" "${TARGET}" "$@" <"${manifest}" >"${TMP}/out" 2>"${TMP}/err" || code=$?
  return "${code}"
}

run() {
  run_manifest "${MANIFEST}" "$@"
}

secret_in_output() {
  sed -n -E "s/^  $1: \"([^\"]*)\"$/\1/p" "${TMP}/out"
}

check_filled() {
  local name="$1" eviction="$2" mutating="$3"
  [[ "$(secret_in_output eviction)" == "${eviction}" ]] || fail "${name}: Secret's eviction key isn't the expected secret"
  [[ "$(secret_in_output mutating)" == "${mutating}" ]] || fail "${name}: Secret's mutating key isn't the expected secret"
  grep -Fqx "        path: /validate-v1-pod-eviction/${eviction}" "${TMP}/out" || fail "${name}: eviction webhook path doesn't end with the eviction secret"
  [[ "$(grep -cF "/${mutating}" "${TMP}/out")" == "4" ]] || fail "${name}: expected the 4 mutating webhook paths to end with the mutating secret"
  sed -e "s|${eviction}|<YOUR_EVICTION_WEBHOOK_PATH_SECRET>|g" -e "s|${mutating}|<YOUR_MUTATING_WEBHOOK_PATH_SECRET>|g" \
    "${TMP}/out" | cmp -s - "${MANIFEST}" || fail "${name}: output differs from the manifest beyond the two placeholders"
  for secret in "${eviction}" "${mutating}"; do
    if grep -Fq -- "${secret}" "${TMP}/err" "${TMP}/kubectl-args"; then
      fail "${name}: a secret reached stderr or a command line"
    fi
  done
}

check_criu_filled() {
  local name="$1" criu_secret="$2"
  [[ "$(secret_in_output secret)" == "${criu_secret}" ]] || fail "${name}: Secret's secret key isn't the expected CRIU secret"
  grep -Fqx "        path: /psengine-restore-inject/${criu_secret}" "${TMP}/out" || fail "${name}: CRIU webhook path doesn't end with the secret"
  sed -e "s|${criu_secret}|<YOUR_WEBHOOK_PATH_SECRET>|g" "${TMP}/out" | cmp -s - "${CRIU_MANIFEST}" || fail "${name}: output differs from CRIU manifest beyond placeholder"
  if grep -Fq -- "${criu_secret}" "${TMP}/err" "${TMP}/kubectl-args"; then
    fail "${name}: CRIU secret reached stderr or a command line"
  fi
}

check_refused() {
  local name="$1" want="$2"
  [[ ! -s "${TMP}/out" ]] || fail "${name}: wrote to stdout although it failed"
  grep -Fq -- "${want}" "${TMP}/err" || fail "${name}: stderr lacks '${want}': $(cat "${TMP}/err")"
  for secret in "${E1}" "${M1}" "${C1}"; do
    if grep -Fq -- "${secret}" "${TMP}/err"; then
      fail "${name}: printed a secret"
    fi
  done
}

hex64() {
  [[ "$1" =~ ^[0-9a-f]{64}$ ]]
}

unset EVICTION_WEBHOOK_PATH_SECRET MUTATING_WEBHOOK_PATH_SECRET CRIU_WEBHOOK_PATH_SECRET

# 1. A cluster without the Secret gets two new, different secrets.
run none || fail "fresh cluster: exit $?: $(cat "${TMP}/err")"
NEW_E="$(secret_in_output eviction)"
NEW_M="$(secret_in_output mutating)"
hex64 "${NEW_E}" && hex64 "${NEW_M}" || fail "fresh cluster: secrets aren't openssl rand -hex 32 values"
[[ "${NEW_E}" != "${NEW_M}" ]] || fail "fresh cluster: both secrets are the same"
check_filled "fresh cluster" "${NEW_E}" "${NEW_M}"
grep -Fq "eviction new, mutating new" "${TMP}/err" || fail "fresh cluster: stderr doesn't say both are new"

# 2. A cluster with the Secret keeps both secrets.
run both || fail "existing secrets: exit $?: $(cat "${TMP}/err")"
check_filled "existing secrets" "${E1}" "${M1}"
grep -Fq "eviction kept the cluster's, mutating kept the cluster's" "${TMP}/err" || fail "existing secrets: stderr doesn't say both were kept"
if grep -Fq "restart" "${TMP}/err"; then fail "existing secrets: asks for a restart although nothing changed"; fi

# 2b. --context reaches every kubectl call.
export FAKE_CONTEXT="other-cluster"
run both --context other-cluster || fail "--context: exit $?: $(cat "${TMP}/err")"
check_filled "--context" "${E1}" "${M1}"
unset FAKE_CONTEXT

# 2c. A cluster without the Secret but with webhook configurations on plain
# paths, from a release before the webhook path secrets, gets new secrets.
run none-plain || fail "plain paths: exit $?: $(cat "${TMP}/err")"
check_filled "plain paths" "$(secret_in_output eviction)" "$(secret_in_output mutating)"
grep -Fq "restart it after applying" "${TMP}/err" || fail "plain paths: stderr doesn't mention restarting the controller"

# 3. --rotate replaces only the secret it names.
run both --rotate mutating || fail "rotate mutating: exit $?"
NEW_M="$(secret_in_output mutating)"
hex64 "${NEW_M}" && [[ "${NEW_M}" != "${M1}" && "${NEW_M}" != "${E1}" ]] || fail "rotate mutating: no new mutating secret"
check_filled "rotate mutating" "${E1}" "${NEW_M}"
run both --rotate eviction || fail "rotate eviction: exit $?"
NEW_E="$(secret_in_output eviction)"
hex64 "${NEW_E}" && [[ "${NEW_E}" != "${E1}" && "${NEW_E}" != "${M1}" ]] || fail "rotate eviction: no new eviction secret"
check_filled "rotate eviction" "${NEW_E}" "${M1}"

# 4. --rotate both gives both secrets new values even if kubectl fails,
# and detects whether the cluster has the Secret.
run error --rotate both || fail "rotate both unreachable: exit $?: $(cat "${TMP}/err")"
check_filled "rotate both unreachable" "$(secret_in_output eviction)" "$(secret_in_output mutating)"
grep -Fq "restart it after applying" "${TMP}/err" || fail "rotate both unreachable: stderr doesn't mention restarting"

run both --rotate both || fail "rotate both with Secret: exit $?: $(cat "${TMP}/err")"
check_filled "rotate both with Secret" "$(secret_in_output eviction)" "$(secret_in_output mutating)"
grep -Fq "reload the Secret dynamically" "${TMP}/err" || fail "rotate both with Secret: stderr doesn't mention dynamic reload"
grep -Fq -- "--request-timeout=5s" "${TMP}/kubectl-args" || fail "kubectl calls did not include --request-timeout=5s"

run none --rotate both || fail "rotate both without Secret: exit $?: $(cat "${TMP}/err")"
check_filled "rotate both without Secret" "$(secret_in_output eviction)" "$(secret_in_output mutating)"
grep -Fq "restart it after applying" "${TMP}/err" || fail "rotate both without Secret: stderr doesn't mention restarting"

# 5. The environment sets a secret that the cluster doesn't hold yet, or that
# --rotate names (a rollback), and may repeat the cluster's.
export EVICTION_WEBHOOK_PATH_SECRET="${M1}" MUTATING_WEBHOOK_PATH_SECRET="${E1}"
run none || fail "environment, fresh cluster: exit $?"
check_filled "environment, fresh cluster" "${M1}" "${E1}"
export EVICTION_WEBHOOK_PATH_SECRET="${E1}" MUTATING_WEBHOOK_PATH_SECRET="${M1}"
run both || fail "environment matching the cluster: exit $?"
check_filled "environment matching the cluster" "${E1}" "${M1}"
ROLLBACK_E="0b2d4f6e8a1c3e5b7d9f0a2c4e6b8d1f9f2c4e6a8b0d1f3e5a7c9b1d3f5e7a9c"
export EVICTION_WEBHOOK_PATH_SECRET="${ROLLBACK_E}"
unset MUTATING_WEBHOOK_PATH_SECRET
run both --rotate eviction || fail "rollback of the eviction secret: exit $?"
check_filled "rollback of the eviction secret" "${ROLLBACK_E}" "${M1}"
unset EVICTION_WEBHOOK_PATH_SECRET

# 6. Refusals, with nothing on stdout and no secret printed.
export MUTATING_WEBHOOK_PATH_SECRET="${ROLLBACK_E}"
if run both; then fail "environment differing from the cluster: succeeded"; fi
check_refused "environment differing from the cluster" "MUTATING_WEBHOOK_PATH_SECRET differs from the cluster's mutating webhook path secret"
unset MUTATING_WEBHOOK_PATH_SECRET

if run eviction-only; then fail "Secret without a mutating key: succeeded"; fi
check_refused "Secret without a mutating key" "has no valid mutating key: pass --rotate mutating"
run eviction-only --rotate mutating || fail "Secret without a mutating key, --rotate mutating: exit $?"
check_filled "Secret without a mutating key, --rotate mutating" "${E1}" "$(secret_in_output mutating)"

if run both-invalid; then fail "Secret with both keys invalid: succeeded"; fi
check_refused "Secret with both keys invalid" "has no valid eviction or mutating key: pass --rotate both"
if run both-invalid --rotate eviction; then fail "Secret with both keys invalid, --rotate eviction: succeeded"; fi
check_refused "Secret with both keys invalid, --rotate eviction" "has no valid mutating or eviction key: pass --rotate both"
run both-invalid --rotate both || fail "Secret with both keys invalid, --rotate both: exit $?"
check_filled "Secret with both keys invalid, --rotate both" "$(secret_in_output eviction)" "$(secret_in_output mutating)"

if run error; then fail "unreachable cluster: succeeded"; fi
check_refused "unreachable cluster" "couldn't read the pod-migration-webhook-path Secret"

# Without the Secret, a webhook configuration that already uses a secret path
# means a controller may still serve secrets the script can't read: only
# --rotate both may replace them.
if run none-secret; then fail "no Secret but secret paths: succeeded"; fi
check_refused "no Secret but secret paths" "already calls the controller on a secret path"
if run none-secret --rotate eviction; then fail "no Secret but secret paths, --rotate eviction: succeeded"; fi
check_refused "no Secret but secret paths, --rotate eviction" "already calls the controller on a secret path"
run none-secret --rotate both || fail "no Secret but secret paths, --rotate both: exit $?"
check_filled "no Secret but secret paths, --rotate both" "$(secret_in_output eviction)" "$(secret_in_output mutating)"

export EVICTION_WEBHOOK_PATH_SECRET="${E1}" MUTATING_WEBHOOK_PATH_SECRET="${E1}"
if run none; then fail "same secret twice: succeeded"; fi
check_refused "same secret twice" "are the same; they must differ"

for bad in \
  "" \
  "0123456789abcdef0123456789abcde" \
  "$(printf 'a%.0s' {1..129})" \
  "9F2C4E6A8B0D1F3E5A7C9B1D3F5E7A9C0B2D4F6E8A1C3E5B7D9F0A2C4E6B8D1F" \
  "9f2c4e6a8b0d1f3e5a7c9b1d3f5e7a9c_b2d4f6e8a1c3e5b7d9f0a2c4e6b8d1f" \
  "9f2c4e6a8b0d1f3e5a7c9b1d3f5e7a9c/b2d4f6e8a1c3e5b7d9f0a2c4e6b8d1f" \
  "-f2c4e6a8b0d1f3e5a7c9b1d3f5e7a9c0b2d4f6e8a1c3e5b7d9f0a2c4e6b8d1f" \
  "<YOUR_EVICTION_WEBHOOK_PATH_SECRET>"; do
  export EVICTION_WEBHOOK_PATH_SECRET="${bad}" MUTATING_WEBHOOK_PATH_SECRET="${M1}"
  if run none; then fail "invalid EVICTION_WEBHOOK_PATH_SECRET (${#bad} characters): succeeded"; fi
  check_refused "invalid EVICTION_WEBHOOK_PATH_SECRET" "EVICTION_WEBHOOK_PATH_SECRET must be 32 to 128 lowercase letters"
  if [[ ${#bad} -ge 16 ]] && grep -Fq -- "${bad}" "${TMP}/err"; then
    fail "invalid EVICTION_WEBHOOK_PATH_SECRET: printed it"
  fi
done
unset EVICTION_WEBHOOK_PATH_SECRET MUTATING_WEBHOOK_PATH_SECRET

# 7. CRIU manifest alone
run_manifest "${CRIU_MANIFEST}" both || fail "CRIU manifest alone, existing secret: exit $?"
check_criu_filled "CRIU manifest alone, existing secret" "${C1}"
grep -Fq "CRIU kept the cluster's" "${TMP}/err" || fail "CRIU manifest: stderr doesn't say kept"

run_manifest "${CRIU_MANIFEST}" none || fail "CRIU manifest alone, fresh cluster: exit $?"
NEW_C="$(secret_in_output secret)"
hex64 "${NEW_C}" || fail "CRIU fresh cluster: secret not hex 32"
check_criu_filled "CRIU fresh cluster" "${NEW_C}"
grep -Fq "CRIU new" "${TMP}/err" || fail "CRIU fresh cluster: stderr doesn't say new"

run_manifest "${CRIU_MANIFEST}" both --rotate criu || fail "CRIU manifest, rotate criu: exit $?"
NEW_C2="$(secret_in_output secret)"
hex64 "${NEW_C2}" && [[ "${NEW_C2}" != "${C1}" ]] || fail "CRIU rotate criu: didn't get new secret"
check_criu_filled "CRIU rotate criu" "${NEW_C2}"
grep -Fq "CRIU new" "${TMP}/err" || fail "CRIU rotate criu: stderr doesn't say new"

# Refusal when CRIU secret equals eviction or mutating secret
export CRIU_WEBHOOK_PATH_SECRET="${E1}"
if run_manifest "${CRIU_MANIFEST}" both --rotate criu; then fail "CRIU secret equals eviction: succeeded"; fi
check_refused "CRIU secret equals eviction" "equal to the controller's eviction webhook path secret"
export CRIU_WEBHOOK_PATH_SECRET="${M1}"
if run_manifest "${CRIU_MANIFEST}" both --rotate criu; then fail "CRIU secret equals mutating: succeeded"; fi
check_refused "CRIU secret equals mutating" "equal to the controller's mutating webhook path secret"
unset CRIU_WEBHOOK_PATH_SECRET

# 8. Combined manifest with both controller and CRIU placeholders
COMBINED_MANIFEST="${TMP}/combined.yaml"
cat "${MANIFEST}" "${CRIU_MANIFEST}" >"${COMBINED_MANIFEST}"
run_manifest "${COMBINED_MANIFEST}" both || fail "combined manifest: exit $?"
[[ "$(secret_in_output eviction)" == "${E1}" ]] || fail "combined: eviction secret wrong"
[[ "$(secret_in_output mutating)" == "${M1}" ]] || fail "combined: mutating secret wrong"
[[ "$(secret_in_output secret)" == "${C1}" ]] || fail "combined: CRIU secret wrong"
grep -Fq "eviction kept the cluster's, mutating kept the cluster's; CRIU kept the cluster's." "${TMP}/err" || fail "combined: stderr summary mismatch"

# Rotate all on combined manifest
run_manifest "${COMBINED_MANIFEST}" both --rotate all || fail "combined rotate all: exit $?"
ROT_E="$(secret_in_output eviction)"
ROT_M="$(secret_in_output mutating)"
ROT_C="$(secret_in_output secret)"
hex64 "${ROT_E}" && hex64 "${ROT_M}" && hex64 "${ROT_C}" || fail "combined rotate all: not hex64"
[[ "${ROT_E}" != "${ROT_M}" && "${ROT_E}" != "${ROT_C}" && "${ROT_M}" != "${ROT_C}" ]] || fail "combined rotate all: secrets not distinct"
grep -Fq "eviction new, mutating new; CRIU new." "${TMP}/err" || fail "combined rotate all: stderr mismatch"

# 9. Refusals on manifest without placeholders
: >"${TMP}/kubectl-args"
if PATH="${TMP}/bin:${PATH}" FAKE_STATE=none FAKE_EVICTION="${E1}" FAKE_MUTATING="${M1}" FAKE_ARGS_LOG="${TMP}/kubectl-args" \
  "${TARGET}" <"${REPO_ROOT}/engines/criu/deploy/crds.yaml" >"${TMP}/out" 2>"${TMP}/err"; then
  fail "manifest without placeholders: succeeded"
fi
check_refused "manifest without placeholders" "has no webhook path placeholders"

if run none --rotate invalid; then fail "unknown --rotate value: succeeded"; fi
check_refused "unknown --rotate value" "--rotate takes eviction, mutating, criu, both or all"
if run none --rotate ""; then fail "empty --rotate value: succeeded"; fi
check_refused "empty --rotate value" "--rotate needs eviction, mutating, criu, both or all"

# 10. No secret variable is passed as a command argument in the target script.
if grep -nE '\<(sed|awk|kubectl|cat|grep|printf|echo)[[:space:]]+.*\$[{]?(EVICTION_SECRET|MUTATING_SECRET|CRIU_SECRET|RESOLVED)(}|[^a-zA-Z0-9_]|$)' "${TARGET}"; then
  fail "secret variable passed directly as command argument in ${TARGET}"
fi

echo "PASS: fill-webhook-path-secrets.sh"
