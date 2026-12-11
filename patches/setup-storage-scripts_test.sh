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
# Unit tests for patches/setup-storage.sh and patches/setup-criu-storage.sh,
# against a fake gcloud and a fake kubectl that keep the bucket and the
# clusters in files. Nothing here reaches a cloud or a cluster.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
GKE="${SCRIPT_DIR}/setup-storage.sh"
CRIU="${SCRIPT_DIR}/setup-criu-storage.sh"

TMP="$(mktemp -d)"
trap 'rm -rf "${TMP}"' EXIT
S="${TMP}/state"
mkdir -p "${TMP}/bin"

PROJECT=acme-prod
NUMBER=111111111111
OTHER_NUMBER=999999999999
GKE_BUCKET="${PROJECT}-podsnapshots"
CRIU_BUCKET="${PROJECT}-criu-snapshots"
POOL="iam.googleapis.com/projects/${NUMBER}/locations/global/workloadIdentityPools/${PROJECT}.svc.id.goog"
UID_PREFIX="principal://${POOL}/kubernetes.serviceaccount.uid/"
NS_DEFAULT="principalSet://${POOL}/namespace/default"
ROBOT="serviceAccount:service-${NUMBER}@container-engine-robot.iam.gserviceaccount.com"
CRIU_NS=pod-migration-criu-system

export FAKE_STATE="${S}" FAKE_PROJECT="${PROJECT}" FAKE_PROJECT_NUMBER="${NUMBER}" FAKE_REGION=us-central1
export FAKE_CURRENT_CONTEXT=ctx-a

# The fake gcloud knows one project and one bucket name, FAKE_BUCKET. The
# bucket exists if $FAKE_STATE/bucket does, which holds the number of the
# project it belongs to; $FAKE_STATE/policy holds its IAM policy as the
# scripts read it ("role,member" lines). Like the real gcloud, it prints the
# project number only for --raw --format=value(projectNumber), prints a line
# holding only a comma for an empty policy, gives a new bucket the six
# convenience bindings of its project, and fails to remove a binding that
# isn't there. Flag files in $FAKE_STATE make it fail in other ways. Every
# call goes to $FAKE_STATE/calls, and any call it doesn't model also to
# $FAKE_STATE/unexpected.
cat >"${TMP}/bin/gcloud" <<'EOF'
#!/usr/bin/env bash
set -u
S="${FAKE_STATE}"
ARGS="$*"
printf 'gcloud %s\n' "${ARGS}" >>"${S}/calls"
unexpected() {
  printf 'gcloud %s\n' "${ARGS}" >>"${S}/unexpected"
  echo "fake gcloud: unexpected call: ${ARGS}" >&2
  exit 2
}
B="gs://${FAKE_BUCKET}"
case "${ARGS}" in
  "config get-value project")
    echo "${FAKE_PROJECT}"
    exit 0
    ;;
  "projects describe ${FAKE_PROJECT} --format=value(projectNumber)")
    echo "${FAKE_PROJECT_NUMBER}"
    exit 0
    ;;
  "storage managed-folders create ${B}/"*" --project=${FAKE_PROJECT}")
    [ -f "${S}/bucket" ] || { echo "ERROR: (gcloud.storage.managed-folders.create) ${B} not found: 404." >&2; exit 1; }
    echo "${3#"${B}"/}" >>"${S}/folders"
    exit 0
    ;;
esac
[ "${1:-} ${2:-}" = "storage buckets" ] && [ "${4:-}" = "${B}" ] || unexpected
verb="$3"
shift 4
member="" role="" raw="" format=""
for arg in "$@"; do
  case "${verb} ${arg}" in
    "describe --project=${FAKE_PROJECT}") ;;
    "describe --raw")
      if [ -f "${S}/raw-unsupported" ]; then
        echo "ERROR: (gcloud.storage.buckets.describe) unrecognized arguments: --raw" >&2
        exit 2
      fi
      raw=1
      ;;
    "describe --format="*) format="${arg#--format=}" ;;
    "create --project=${FAKE_PROJECT}" | "create --location=${FAKE_REGION}" | "create --uniform-bucket-level-access" | \
      "create --enable-hierarchical-namespace" | "update --clear-soft-delete") ;;
    "get-iam-policy --flatten=bindings[].members" | "get-iam-policy --format=csv[no-heading](bindings.role,bindings.members)") ;;
    "add-iam-policy-binding --member="* | "remove-iam-policy-binding --member="*) member="${arg#--member=}" ;;
    "add-iam-policy-binding --role="* | "remove-iam-policy-binding --role="*) role="${arg#--role=}" ;;
    "add-iam-policy-binding --condition=None" | "add-iam-policy-binding --quiet" | \
      "remove-iam-policy-binding --quiet" | "remove-iam-policy-binding --all") ;;
    *) unexpected ;;
  esac
done
if [ "${verb}" = describe ] && [ -f "${S}/describe-denied" ]; then
  echo "ERROR: (gcloud.storage.buckets.describe) HTTPError 403: caller does not have storage.buckets.get access to the Google Cloud Storage bucket." >&2
  exit 1
fi
if [ "${verb}" = create ]; then
  if [ -f "${S}/bucket" ] || [ -f "${S}/create-conflict" ]; then
    echo "ERROR: (gcloud.storage.buckets.create) HTTPError 409: The requested bucket name is not available." >&2
    exit 1
  fi
  echo "${FAKE_PROJECT_NUMBER}" >"${S}/bucket"
  echo True >"${S}/ubla"
  for line in legacyBucketOwner,projectEditor legacyBucketOwner,projectOwner legacyBucketReader,projectViewer \
    legacyObjectOwner,projectEditor legacyObjectOwner,projectOwner legacyObjectReader,projectViewer; do
    echo "roles/storage.${line}:${FAKE_PROJECT}" >>"${S}/policy"
  done
  echo "Creating ${B}..."
  exit 0
fi
if [ ! -f "${S}/bucket" ]; then
  echo "ERROR: (gcloud.storage.buckets.${verb}) ${B} not found: 404." >&2
  exit 1
fi
case "${verb}" in
  describe)
    if [ -n "${raw}" ] && [ "${format}" = "value(projectNumber)" ]; then
      if [ -f "${S}/raw-empty" ]; then echo; else cat "${S}/bucket"; fi
    elif [ -z "${raw}" ] && [ "${format}" = "value(uniform_bucket_level_access)" ]; then
      cat "${S}/ubla"
    elif [ -z "${format}" ]; then
      echo "name: ${FAKE_BUCKET}"
    else
      echo
    fi
    ;;
  update) ;;
  get-iam-policy)
    if [ -s "${S}/policy" ]; then cat "${S}/policy"; else echo ","; fi
    ;;
  add-iam-policy-binding)
    [ -n "${member}" ] && [ -n "${role}" ] || unexpected
    grep -qxF -- "${role},${member}" "${S}/policy" || echo "${role},${member}" >>"${S}/policy"
    ;;
  remove-iam-policy-binding)
    [ -n "${member}" ] && [ -n "${role}" ] || unexpected
    if [ -f "${S}/remove-fails" ]; then
      echo "ERROR: (gcloud.storage.buckets.remove-iam-policy-binding) HTTPError 403: caller does not have storage.buckets.setIamPolicy access." >&2
      exit 1
    fi
    if ! grep -qxF -- "${role},${member}" "${S}/policy"; then
      echo "ERROR: Policy binding with the specified principal, role, and condition not found!" >&2
      exit 1
    fi
    grep -vxF -- "${role},${member}" "${S}/policy" >"${S}/policy.new" || true
    mv "${S}/policy.new" "${S}/policy"
    ;;
  *) unexpected ;;
esac
exit 0
EOF

# The fake kubectl keeps each context in a directory $FAKE_STATE/k8s/<context>:
# "issuer" holds the cluster's service account issuer (no file: reading it is
# forbidden), and sa/<namespace>/<name> holds the UID of a service account.
# A call without --context goes to FAKE_CURRENT_CONTEXT.
cat >"${TMP}/bin/kubectl" <<'EOF'
#!/usr/bin/env bash
set -u
S="${FAKE_STATE}"
ARGS="$*"
printf 'kubectl %s\n' "${ARGS}" >>"${S}/calls"
unexpected() {
  printf 'kubectl %s\n' "${ARGS}" >>"${S}/unexpected"
  echo "fake kubectl: unexpected call: ${ARGS}" >&2
  exit 2
}
ctx="${FAKE_CURRENT_CONTEXT}"
while [ $# -gt 0 ]; do
  case "$1" in
    --context=*) ctx="${1#--context=}" ;;
    --request-timeout=30s) ;;
    *) break ;;
  esac
  shift
done
if [ "$*" = "config current-context" ]; then
  echo "${FAKE_CURRENT_CONTEXT}"
  exit 0
fi
C="${S}/k8s/${ctx}"
if [ ! -d "${C}" ]; then
  echo "error: context \"${ctx}\" does not exist" >&2
  exit 1
fi
case "$*" in
  "get --raw /.well-known/openid-configuration")
    if [ -f "${C}/issuer" ]; then
      printf '{"issuer":"%s","jwks_uri":"https://example.invalid/openid/v1/jwks"}\n' "$(cat "${C}/issuer")"
      exit 0
    fi
    echo 'Error from server (Forbidden): forbidden: User "operator" cannot get path "/.well-known/openid-configuration"' >&2
    exit 1
    ;;
  "create serviceaccount pm-test-ksa --namespace default --dry-run=client -o yaml")
    printf 'apiVersion: v1\nkind: ServiceAccount\nmetadata:\n  name: pm-test-ksa\n  namespace: default\n'
    exit 0
    ;;
  "apply -f -")
    yaml=$(cat)
    name=$(printf '%s\n' "${yaml}" | sed -n 's/^  name: //p')
    ns=$(printf '%s\n' "${yaml}" | sed -n 's/^  namespace: //p')
    [ -n "${name}" ] && [ -n "${ns}" ] || unexpected
    if [ -f "${C}/sa/${ns}/${name}" ]; then
      echo "serviceaccount/${name} unchanged"
    else
      mkdir -p "${C}/sa/${ns}"
      echo "uid-${ctx}-${name}-new" >"${C}/sa/${ns}/${name}"
      echo "serviceaccount/${name} created"
    fi
    exit 0
    ;;
  "label namespace "*" pod-migration.gke.io/managed=true --overwrite")
    [ "$#" -eq 5 ] || unexpected
    echo "$3" >>"${C}/labeled"
    echo "namespace/$3 labeled"
    exit 0
    ;;
esac
if [ "$#" -eq 7 ] && [ "$1" = -n ] && [ "$3 $4" = "get serviceaccount" ] && [ "$6 $7" = "-o jsonpath={.metadata.uid}" ]; then
  if [ -f "${C}/sa/$2/$5" ]; then
    printf '%s' "$(cat "${C}/sa/$2/$5")"
    exit 0
  fi
  echo "Error from server (NotFound): serviceaccounts \"$5\" not found" >&2
  exit 1
fi
unexpected
EOF
chmod +x "${TMP}/bin/gcloud" "${TMP}/bin/kubectl"

# --- Helpers. Each case runs in a subshell, so fail stops only that case. ---

fail() {
  echo "FAIL: ${CASE}: $*" >&2
  exit 1
}

# start begins a case: no bucket, and three clusters. ctx-a and ctx-b are
# clusters of PROJECT, ctx-other a cluster of another project.
start() {
  CASE="$1"
  rm -rf "${S}"
  mkdir -p "${S}"
  : >"${S}/calls"
  : >"${S}/unexpected"
  : >"${S}/policy"
  cluster ctx-a "projects/${PROJECT}/locations/us-central1/clusters/cluster-a"
  cluster ctx-b "projects/${PROJECT}/locations/us-central1/clusters/cluster-b"
  cluster ctx-other "projects/other-proj/locations/us-east1/clusters/cluster-x"
}

# cluster CONTEXT ISSUER_PATH: a GKE cluster with the default service account
# of the default namespace, and the CRIU engine's two service accounts.
cluster() {
  local c="${S}/k8s/$1"
  mkdir -p "${c}/sa/default" "${c}/sa/${CRIU_NS}"
  echo "https://container.googleapis.com/v1/$2" >"${c}/issuer"
  echo "uid-$1-default" >"${c}/sa/default/default"
  echo "uid-$1-agent" >"${c}/sa/${CRIU_NS}/pod-migrate-agent"
  echo "uid-$1-controller" >"${c}/sa/${CRIU_NS}/pod-migrate-psengine-controller"
}

# bucket PROJECT_NUMBER: the bucket exists, in that project, and grants
# nobody until the case writes ${S}/policy.
bucket() {
  echo "$1" >"${S}/bucket"
  echo True >"${S}/ubla"
}

# convenience PROJECT_ID prints the six bindings a new bucket of that project
# has.
convenience() {
  printf '%s\n' \
    "roles/storage.legacyBucketOwner,projectEditor:$1" \
    "roles/storage.legacyBucketOwner,projectOwner:$1" \
    "roles/storage.legacyBucketReader,projectViewer:$1" \
    "roles/storage.legacyObjectOwner,projectEditor:$1" \
    "roles/storage.legacyObjectOwner,projectOwner:$1" \
    "roles/storage.legacyObjectReader,projectViewer:$1"
}

# run SCRIPT ARGS... runs a setup script against the fakes. Set FAKE_BUCKET
# and the script's environment first.
run() {
  cp "${S}/policy" "${S}/policy.before"
  cp "${S}/bucket" "${S}/bucket.before" 2>/dev/null || : >"${S}/bucket.before"
  : >"${S}/calls"
  RC=0
  PATH="${TMP}/bin:${PATH}" "$@" </dev/null >"${S}/out" 2>"${S}/err" || RC=$?
  if [ -s "${S}/unexpected" ]; then
    fail "calls the fakes don't model: $(cat "${S}/unexpected")"
  fi
}

expect_rc() {
  [ "${RC}" -eq "$1" ] || fail "exit code ${RC}, want $1; stderr: $(cat "${S}/err")"
}

expect_err() {
  grep -qF -- "$1" "${S}/err" || fail "stderr lacks '$1'; stderr: $(cat "${S}/err")"
}

expect_no_err() {
  if grep -qF -- "$1" "${S}/err"; then fail "stderr has '$1'"; fi
}

# mutating_calls prints the calls that would change a bucket or a cluster.
mutating_calls() {
  grep -E '^gcloud storage (buckets (create|update|add-iam-policy-binding|remove-iam-policy-binding)|managed-folders create) ' "${S}/calls" || true
  grep -E '^kubectl (.* )?(apply|label|annotate|patch|delete|create) ' "${S}/calls" | grep -vF -- '--dry-run=client' || true
}

expect_nothing_changed() {
  local changes
  changes=$(mutating_calls)
  [ -z "${changes}" ] || fail "made changes: ${changes}"
  cmp -s "${S}/policy.before" "${S}/policy" || fail "the bucket's IAM policy changed"
  cmp -s "${S}/bucket.before" <(cat "${S}/bucket" 2>/dev/null) || fail "the bucket was created or changed"
}

expect_no_grants() {
  if grep -E '^gcloud storage buckets (add|remove)-iam-policy-binding ' "${S}/calls"; then
    fail "changed IAM grants"
  fi
}

# expect_policy checks that the bucket's IAM policy is ${S}/want, in any
# order.
expect_policy() {
  [ "$(sort "${S}/policy")" = "$(sort "${S}/want")" ] || fail "IAM policy is:
$(sort "${S}/policy")
want:
$(sort "${S}/want")"
}

FAILED=0
PASSED=0
check() {
  if ("$@"); then
    PASSED=$((PASSED + 1))
  else
    FAILED=$((FAILED + 1))
  fi
}

# --- setup-storage.sh: an existing bucket must belong to the project. ---

gke_grants() {
  printf '%s\n' \
    "roles/storage.objectUser,${ROBOT}" \
    "roles/storage.bucketViewer,${ROBOT}" \
    "roles/storage.objectUser,${NS_DEFAULT}" \
    "roles/storage.bucketViewer,${NS_DEFAULT}"
}

gke_own_bucket() {
  start "setup-storage.sh, existing bucket of the project"
  export FAKE_BUCKET="${GKE_BUCKET}"
  bucket "${NUMBER}"
  convenience "${PROJECT}" >"${S}/policy"
  run "${GKE}" "${PROJECT}"
  expect_rc 0
  { convenience "${PROJECT}"; gke_grants; } >"${S}/want"
  expect_policy
}

gke_new_bucket() {
  start "setup-storage.sh, new bucket"
  export FAKE_BUCKET="${GKE_BUCKET}"
  run "${GKE}" "${PROJECT}"
  expect_rc 0
  grep -qxF "gcloud storage buckets create gs://${GKE_BUCKET} --project=${PROJECT} --location=us-central1 --uniform-bucket-level-access --enable-hierarchical-namespace" "${S}/calls" ||
    fail "didn't create the bucket in ${PROJECT}"
  { convenience "${PROJECT}"; gke_grants; } >"${S}/want"
  expect_policy
}

gke_foreign_bucket() {
  local mode="$1"
  start "setup-storage.sh ${mode}, existing bucket of another project"
  export FAKE_BUCKET="${GKE_BUCKET}"
  bucket "${OTHER_NUMBER}"
  { convenience other-proj; echo "roles/storage.admin,group:operators@example.com"; } >"${S}/policy"
  run "${GKE}" "${PROJECT}" "${GKE_BUCKET}" us-central1 "${mode}" default
  expect_rc 1
  expect_err "gs://${GKE_BUCKET} already exists, but in another project (project number ${OTHER_NUMBER}), not in"
  expect_err "${PROJECT} (project number ${NUMBER}); nothing was changed."
  expect_err "<BUCKET_NAME> us-central1 ${mode} default"
  expect_nothing_changed
}

gke_unreadable_owner() {
  local how="$1"
  start "setup-storage.sh, existing bucket whose project can't be read (${how})"
  export FAKE_BUCKET="${GKE_BUCKET}"
  bucket "${NUMBER}"
  convenience "${PROJECT}" >"${S}/policy"
  touch "${S}/${how}"
  run "${GKE}" "${PROJECT}"
  expect_rc 1
  expect_err "couldn't read which project gs://${GKE_BUCKET} belongs to; nothing was changed."
  expect_err "It should print ${NUMBER}, the project number of ${PROJECT}."
  expect_nothing_changed
}

gke_name_taken() {
  start "setup-storage.sh, name taken by a bucket the operator can't see"
  export FAKE_BUCKET="${GKE_BUCKET}"
  touch "${S}/describe-denied" "${S}/create-conflict"
  run "${GKE}" "${PROJECT}"
  expect_rc 1
  expect_err "HTTPError 409"
  expect_no_grants
}

check gke_own_bucket
check gke_new_bucket
check gke_foreign_bucket single-tenant
check gke_foreign_bucket multi-tenant
check gke_unreadable_owner raw-empty
check gke_unreadable_owner raw-unsupported
check gke_name_taken

# --- setup-criu-storage.sh: the same, and only PROJECT_ID's convenience
# bindings count as its own. ---

criu_grants() {
  local who role
  for who in agent controller; do
    for role in objectUser bucketViewer; do
      echo "roles/storage.${role},${UID_PREFIX}uid-ctx-a-${who}"
    done
  done
}

criu_own_bucket() {
  start "setup-criu-storage.sh, existing bucket of the project"
  export FAKE_BUCKET="${CRIU_BUCKET}"
  bucket "${NUMBER}"
  convenience "${PROJECT}" >"${S}/policy"
  CRIU_KUBE_CONTEXT=ctx-a run "${CRIU}" "${PROJECT}"
  expect_rc 0
  criu_grants >"${S}/want"
  expect_policy
}

criu_new_bucket() {
  start "setup-criu-storage.sh, new bucket"
  export FAKE_BUCKET="${CRIU_BUCKET}"
  CRIU_KUBE_CONTEXT=ctx-a run "${CRIU}" "${PROJECT}"
  expect_rc 0
  grep -qxF "gcloud storage buckets create gs://${CRIU_BUCKET} --project=${PROJECT} --location=us-central1 --uniform-bucket-level-access --enable-hierarchical-namespace" "${S}/calls" ||
    fail "didn't create the bucket in ${PROJECT}"
  criu_grants >"${S}/want"
  expect_policy
}

# Ways the operator may reach a bucket of another project: through bindings on
# it that name PROJECT_ID, or through a role on the other project, which the
# bucket's own policy doesn't show.
owners_and_viewers() {
  printf '%s\n' \
    "roles/storage.legacyBucketOwner,projectOwner:$1" \
    "roles/storage.legacyObjectOwner,projectOwner:$1" \
    "roles/storage.legacyBucketReader,projectViewer:$1" \
    "roles/storage.legacyObjectReader,projectViewer:$1"
}

agent_by_name() {
  echo "roles/storage.objectUser,principal://${POOL}/subject/ns/${CRIU_NS}/sa/pod-migrate-agent"
}

# criu_foreign_bucket COMMAND ARG...: a bucket of another project, whose
# policy COMMAND prints.
criu_foreign_bucket() {
  start "setup-criu-storage.sh, existing bucket of another project ($*)"
  export FAKE_BUCKET="${CRIU_BUCKET}"
  bucket "${OTHER_NUMBER}"
  "$@" >"${S}/policy"
  CRIU_KUBE_CONTEXT=ctx-a run "${CRIU}" "${PROJECT}"
  expect_rc 1
  expect_err "gs://${CRIU_BUCKET} already exists, but in another project (project number ${OTHER_NUMBER}), not in"
  expect_err "CRIU_KUBE_CONTEXT=ctx-a "
  expect_nothing_changed
}

criu_foreign_no_ubla() {
  start "setup-criu-storage.sh, existing bucket of another project without uniform bucket-level access"
  export FAKE_BUCKET="${CRIU_BUCKET}"
  bucket "${OTHER_NUMBER}"
  convenience other-proj >"${S}/policy"
  echo False >"${S}/ubla"
  CRIU_KUBE_CONTEXT=ctx-a run "${CRIU}" "${PROJECT}"
  expect_rc 1
  expect_err "already exists, but in another project (project number ${OTHER_NUMBER})"
  expect_no_err "uniform-bucket-level-access"
  expect_nothing_changed
}

criu_unreadable_owner() {
  start "setup-criu-storage.sh, existing bucket whose project can't be read"
  export FAKE_BUCKET="${CRIU_BUCKET}"
  bucket "${NUMBER}"
  convenience "${PROJECT}" >"${S}/policy"
  touch "${S}/raw-empty"
  CRIU_KUBE_CONTEXT=ctx-a run "${CRIU}" "${PROJECT}"
  expect_rc 1
  expect_err "couldn't read which project gs://${CRIU_BUCKET} belongs to; nothing was changed."
  expect_nothing_changed
}

criu_other_projects_viewers() {
  start "setup-criu-storage.sh, own bucket that grants another project's Viewers"
  export FAKE_BUCKET="${CRIU_BUCKET}"
  bucket "${NUMBER}"
  { convenience "${PROJECT}"; echo "roles/storage.legacyBucketReader,projectViewer:other-proj"; } >"${S}/policy"
  CRIU_KUBE_CONTEXT=ctx-a run "${CRIU}" "${PROJECT}"
  expect_rc 1
  expect_err "  projectViewer:other-proj on roles/storage.legacyBucketReader"
  expect_nothing_changed
}

criu_name_taken() {
  start "setup-criu-storage.sh, name taken by a bucket the operator can't see"
  export FAKE_BUCKET="${CRIU_BUCKET}"
  touch "${S}/describe-denied" "${S}/create-conflict"
  CRIU_KUBE_CONTEXT=ctx-a run "${CRIU}" "${PROJECT}"
  expect_rc 1
  expect_err "HTTPError 409"
  expect_no_grants
}

check criu_own_bucket
check criu_new_bucket
check criu_foreign_bucket owners_and_viewers "${PROJECT}"
check criu_foreign_bucket convenience other-proj
check criu_foreign_bucket convenience "${PROJECT}"
check criu_foreign_bucket agent_by_name
check criu_foreign_no_ubla
check criu_unreadable_owner
check criu_other_projects_viewers
check criu_name_taken

if [ "${FAILED}" -ne 0 ]; then
  echo "FAIL: ${FAILED} of $((PASSED + FAILED)) cases failed" >&2
  exit 1
fi
echo "PASS: setup-storage.sh and setup-criu-storage.sh (${PASSED} cases)"
