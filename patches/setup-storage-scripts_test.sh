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

GKENODE="serviceAccount:service-${NUMBER}@gcp-sa-gkenode.iam.gserviceaccount.com"
CRIU_NS=pod-migration-criu-system

export FAKE_STATE="${S}" FAKE_PROJECT="${PROJECT}" FAKE_PROJECT_NUMBER="${NUMBER}" FAKE_REGION=us-central1
export FAKE_CURRENT_CONTEXT=ctx-a
unset GKE_KUBE_CONTEXT GKE_SERVICE_ACCOUNTS CRIU_KUBE_CONTEXT CRIU_NAMESPACE CRIU_AGENT_SA CRIU_CONTROLLER_SA

# The fake gcloud knows one project and one bucket name, FAKE_BUCKET. The
# bucket exists if $FAKE_STATE/bucket does, which holds the number of the
# project it belongs to; $FAKE_STATE/policy holds its IAM policy as the
# scripts read it ("role,member" lines). Like the real gcloud, it prints the
# project number only for --raw --format=value(projectNumber), prints a line
# holding only a comma for an empty policy, gives a new bucket the six
# convenience bindings of its project, and fails to remove a binding that
# isn't there. Flag files in $FAKE_STATE make it fail in other ways ("conditional"
# stands for a policy that holds a conditional binding). Every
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
    if [ -f "${S}/project-number-empty" ]; then echo
    elif [ -f "${S}/project-number-bad" ]; then echo "acme-prod"
    else echo "${FAKE_PROJECT_NUMBER}"; fi
    exit 0
    ;;
  "storage managed-folders create ${B}/"*" --project=${FAKE_PROJECT}")
    [ -f "${S}/bucket" ] || { echo "ERROR: (gcloud.storage.managed-folders.create) ${B} not found: 404." >&2; exit 1; }
    echo "${4#"${B}"/}" >>"${S}/folders"
    exit 0
    ;;
esac
[ "${1:-} ${2:-}" = "storage buckets" ] && [ "${4:-}" = "${B}" ] || unexpected
verb="$3"
shift 4
member="" role="" raw="" format="" condition=""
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
    "add-iam-policy-binding --condition=None") condition=None ;;
    "add-iam-policy-binding --quiet" | \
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
    if [ -f "${S}/iam-denied" ]; then
      echo "ERROR: (gcloud.storage.buckets.get-iam-policy) HTTPError 403: caller does not have storage.buckets.getIamPolicy access." >&2
      exit 1
    fi
    if [ -s "${S}/policy" ]; then cat "${S}/policy"; else echo ","; fi
    ;;
  add-iam-policy-binding)
    [ -n "${member}" ] && [ -n "${role}" ] || unexpected
    if [ -f "${S}/conditional" ] && [ -z "${condition}" ]; then
      echo "ERROR: (gcloud.storage.buckets.add-iam-policy-binding) Adding a binding without specifying a condition to a policy containing conditions is prohibited in non-interactive mode. Run the command again with \`--condition=None\`" >&2
      exit 1
    fi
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
# forbidden), and sa/<namespace>/<name> holds the UID of a service account. A
# file "down" makes every call fail as an unreachable cluster does, a file
# "list-denied" makes listing service accounts fail, "podmigrations" holds the
# namespace and storage location of each of the cluster's PodMigrations, and
# "no-crd" makes listing them fail. Only
# "config current-context" may leave out --context.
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
ctx=""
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
[ -n "${ctx}" ] || unexpected
C="${S}/k8s/${ctx}"
if [ ! -d "${C}" ]; then
  echo "error: context \"${ctx}\" does not exist" >&2
  exit 1
fi
if [ -f "${C}/down" ]; then
  echo "The connection to the server was refused - did you specify the right host or port?" >&2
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
if [ "$*" = "get namespace default -o name" ]; then
  echo namespace/default
  exit 0
fi
if [ "$*" = "-n default get podmigrations.podmigration.gke.io -o custom-columns=LOCATION:.spec.storage.location --no-headers" ]; then
  if [ -f "${C}/no-crd" ]; then
    echo "error: the server doesn't have a resource type \"podmigrations\"" >&2
    exit 1
  fi
  if [ -f "${C}/podmigrations" ]; then awk '$1 == "default" { print $2 }' "${C}/podmigrations"; fi
  exit 0
fi
if [ "$*" = "-n default get serviceaccounts -o name" ]; then
  if [ -f "${C}/list-denied" ]; then
    echo 'Error from server (Forbidden): serviceaccounts is forbidden: User "operator" cannot list resource "serviceaccounts"' >&2
    exit 1
  fi
  for f in "${C}/sa/default/"*; do
    [ -f "${f}" ] && echo "serviceaccount/${f##*/}"
  done
  exit 0
fi
if [ "$1" = -n ] && [ "$3 $4" = "get serviceaccount" ] && [ "${*: -2}" = "-o jsonpath={.metadata.uid}" ]; then
  case "$#:${6:-}" in
    7:-o) ignore="" ;;
    8:--ignore-not-found) ignore=1 ;;
    *) unexpected ;;
  esac
  if [ -f "${C}/sa/$2/$5" ]; then
    printf '%s' "$(cat "${C}/sa/$2/$5")"
  elif [ -z "${ignore}" ]; then
    echo "Error from server (NotFound): serviceaccounts \"$5\" not found" >&2
    exit 1
  fi
  exit 0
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

expect_no_call() {
  if grep -F -- "$1" "${S}/calls"; then fail "called $1"; fi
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
# check FUNCTION ARG... runs a case in a subshell. Bash ignores set -e there,
# since the subshell is the condition of an if: every assertion calls fail.
check() {
  if ("$@"); then
    PASSED=$((PASSED + 1))
  else
    FAILED=$((FAILED + 1))
  fi
}

# --- setup-storage.sh: an existing bucket must belong to the project. ---

# gke_grants CONTEXT [SERVICE_ACCOUNT...] prints what a single-tenant bucket
# grants once set up for those service accounts of the default namespace in
# CONTEXT (by default default and pm-test-ksa): them by UID, and the GKE
# service agent.
gke_grants() {
  local ctx="$1" sa role
  shift
  [ "$#" -gt 0 ] || set -- default pm-test-ksa
  echo "roles/storage.objectUser,${ROBOT}"
  echo "roles/storage.bucketViewer,${ROBOT}"
  for sa in "$@"; do
    for role in objectUser bucketViewer; do
      echo "roles/storage.${role},${UID_PREFIX}$(cat "${S}/k8s/${ctx}/sa/default/${sa}")"
    done
  done
}

# namespace_grants prints what earlier versions of the script granted in
# single-tenant mode.
namespace_grants() {
  echo "roles/storage.objectUser,${NS_DEFAULT}"
  echo "roles/storage.bucketViewer,${NS_DEFAULT}"
}

gke_own_bucket() {
  start "setup-storage.sh, existing bucket of the project"
  export FAKE_BUCKET="${GKE_BUCKET}"
  bucket "${NUMBER}"
  convenience "${PROJECT}" >"${S}/policy"
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}"
  expect_rc 0
  { convenience "${PROJECT}"; gke_grants ctx-a; } >"${S}/want"
  expect_policy
}

gke_new_bucket() {
  start "setup-storage.sh, new bucket"
  export FAKE_BUCKET="${GKE_BUCKET}"
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}"
  expect_rc 0
  grep -qxF "gcloud storage buckets create gs://${GKE_BUCKET} --project=${PROJECT} --location=us-central1 --uniform-bucket-level-access --enable-hierarchical-namespace" "${S}/calls" ||
    fail "didn't create the bucket in ${PROJECT}"
  # Only the given cluster's service accounts, by UID: nothing by namespace.
  { convenience "${PROJECT}"; gke_grants ctx-a; } >"${S}/want"
  expect_policy
  if grep '^kubectl ' "${S}/calls" | grep -vF -- "--context=ctx-a "; then
    fail "ran kubectl without --context=ctx-a"
  fi
  if grep "add-iam-policy-binding" "${S}/calls" | grep -vF -- ' --condition=None '; then
    fail "granted without --condition=None"
  fi
  [ "$(cat "${S}/k8s/ctx-a/labeled")" = default ] || fail "didn't label the default namespace"
}

gke_foreign_bucket() {
  local mode="$1"
  start "setup-storage.sh ${mode}, existing bucket of another project"
  export FAKE_BUCKET="${GKE_BUCKET}"
  bucket "${OTHER_NUMBER}"
  { convenience other-proj; echo "roles/storage.admin,group:operators@example.com"; } >"${S}/policy"
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}" "${GKE_BUCKET}" us-central1 "${mode}" default
  expect_rc 1
  expect_err "gs://${GKE_BUCKET} already exists, but in another project (project number ${OTHER_NUMBER}), not in"
  expect_err "${PROJECT} (project number ${NUMBER}); nothing was changed."
  expect_err "GKE_KUBE_CONTEXT=ctx-a "
  if [ "${mode}" = single-tenant ]; then expect_err "GKE_SERVICE_ACCOUNTS=default,pm-test-ksa "; fi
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
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}"
  expect_rc 1
  expect_err "couldn't read which project gs://${GKE_BUCKET} belongs to; nothing was changed."
  expect_err "It should print ${NUMBER}, the project number of ${PROJECT}."
  expect_nothing_changed
}

gke_name_taken() {
  start "setup-storage.sh, name taken by a bucket the operator can't see"
  export FAKE_BUCKET="${GKE_BUCKET}"
  touch "${S}/describe-denied" "${S}/create-conflict"
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}"
  expect_rc 1
  expect_err "HTTPError 409"
  expect_err "pass another bucket name as the second argument"
  expect_no_grants
}

check gke_own_bucket
check gke_new_bucket
check gke_foreign_bucket single-tenant
check gke_foreign_bucket multi-tenant
check gke_unreadable_owner raw-empty
check gke_unreadable_owner raw-unsupported
check gke_name_taken

# --- setup-storage.sh: the bucket grants one cluster's service accounts. ---

# old_bucket: a bucket that an earlier version of the script set up in
# single-tenant mode, which a PodMigration of cluster-a uses.
old_bucket() {
  export FAKE_BUCKET="${GKE_BUCKET}"
  echo "default gs://${GKE_BUCKET}/default/snapshots" >"${S}/k8s/ctx-a/podmigrations"
  bucket "${NUMBER}"
  { convenience "${PROJECT}"; echo "roles/storage.objectUser,${ROBOT}"; echo "roles/storage.bucketViewer,${ROBOT}"; namespace_grants; } >"${S}/policy"
}

gke_no_context() {
  local mode="$1"
  start "setup-storage.sh ${mode}, no GKE_KUBE_CONTEXT"
  old_bucket
  run "${GKE}" "${PROJECT}" "${GKE_BUCKET}" us-central1 "${mode}"
  expect_rc 1
  expect_err "GKE_KUBE_CONTEXT is required"
  expect_err "(the current context is ctx-a)"
  expect_nothing_changed
}

gke_other_projects_cluster() {
  start "setup-storage.sh, cluster of another project"
  old_bucket
  GKE_KUBE_CONTEXT=ctx-other run "${GKE}" "${PROJECT}"
  expect_rc 1
  expect_err "context ctx-other is the cluster projects/other-proj/locations/us-east1/clusters/cluster-x, in project other-proj, not ${PROJECT}"
  expect_nothing_changed
}

gke_cluster_unreachable() {
  local mode="$1" want="$2"
  start "setup-storage.sh ${mode}, cluster unreachable"
  old_bucket
  touch "${S}/k8s/ctx-a/down"
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}" "${GKE_BUCKET}" us-central1 "${mode}"
  expect_rc 1
  expect_err "${want}"
  expect_nothing_changed
}

gke_list_denied() {
  start "setup-storage.sh, service accounts of the default namespace that can't be listed"
  old_bucket
  touch "${S}/k8s/ctx-a/list-denied"
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}"
  expect_rc 1
  expect_err "couldn't list the service accounts of the default namespace in context ctx-a; nothing was changed."
  expect_nothing_changed
}

gke_upgrade() {
  start "setup-storage.sh, bucket set up by an earlier version"
  old_bucket
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}"
  expect_rc 0
  { convenience "${PROJECT}"; gke_grants ctx-a; } >"${S}/want"
  expect_policy
  grep -qF "Removing these grants to the whole default namespace" "${S}/out" || fail "didn't say it removes the grants to the namespace"
  # Grants by UID first, then the removals, each with --all.
  local last_add first_remove
  last_add=$(grep -n 'add-iam-policy-binding' "${S}/calls" | tail -n 1 | cut -d: -f1)
  first_remove=$(grep -n 'remove-iam-policy-binding' "${S}/calls" | head -n 1 | cut -d: -f1)
  [ -n "${first_remove}" ] && [ "${last_add}" -lt "${first_remove}" ] || fail "didn't grant by UID before removing the grants to the namespace"
  if grep 'remove-iam-policy-binding' "${S}/calls" | grep -vF -- ' --all'; then fail "removed a grant without --all"; fi

  CASE="setup-storage.sh, second run on the same bucket"
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}"
  expect_rc 0
  expect_no_call remove-iam-policy-binding
  expect_policy
}

# gke_upgrade_refused NAME WANT...: on old_bucket, the run changes nothing and
# gives each reason in WANT, and the commands that remove the namespace grant.
gke_upgrade_refused() {
  local want
  expect_rc 1
  expect_err "Granting this cluster's service accounts by UID removes that grant, so nothing was changed:"
  for want in "$@"; do expect_err "  - ${want}"; done
  expect_err "gcloud storage buckets remove-iam-policy-binding gs://${GKE_BUCKET} --member='${NS_DEFAULT}' --role=roles/storage.objectUser --all"
  expect_nothing_changed
}

gke_unverified_cluster() {
  start "setup-storage.sh, bucket set up by an earlier version, cluster that can't be verified"
  old_bucket
  rm "${S}/k8s/ctx-a/issuer"
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}"
  expect_err "WARNING: couldn't tell which GKE cluster context ctx-a is"
  gke_upgrade_refused "This run couldn't verify that context ctx-a is the cluster that uses the bucket."
}

gke_upgrade_other_service_accounts() {
  start "setup-storage.sh, bucket set up by an earlier version, and pods that run as another service account"
  old_bucket
  echo uid-ctx-a-app >"${S}/k8s/ctx-a/sa/default/app"
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}"
  gke_upgrade_refused "Pods that run as these other service accounts of the default namespace would lose access: app."
}

gke_new_cluster_on_old_bucket() {
  start "setup-storage.sh, new cluster of the project, and a bucket of the same name that another cluster uses"
  old_bucket
  GKE_KUBE_CONTEXT=ctx-b run "${GKE}" "${PROJECT}"
  gke_upgrade_refused "No PodMigration of the default namespace in cluster projects/${PROJECT}/locations/us-central1/clusters/cluster-b stores its snapshots in gs://${GKE_BUCKET}"
}

gke_upgrade_every_reason() {
  start "setup-storage.sh, bucket set up by an earlier version, every reason to keep the namespace grant"
  old_bucket
  rm "${S}/k8s/ctx-a/issuer" "${S}/k8s/ctx-a/podmigrations"
  touch "${S}/k8s/ctx-a/no-crd"
  echo uid-ctx-a-app >"${S}/k8s/ctx-a/sa/default/app"
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}"
  gke_upgrade_refused "This run couldn't verify that context ctx-a" \
    "Pods that run as these other service accounts of the default namespace would lose access: app." \
    "This run couldn't list the PodMigrations of the default namespace in cluster (unknown)"
}

# gke_upgrade_podmigration LOCATION...: on old_bucket, with these PodMigrations
# of cluster-a ("NAMESPACE LOCATION"), a run that has to find one of them in
# the default namespace on the bucket.
gke_upgrade_podmigration() {
  local want="$1"
  shift
  start "setup-storage.sh, bucket set up by an earlier version, and PodMigrations: $*"
  old_bucket
  printf '%s\n' "$@" >"${S}/k8s/ctx-a/podmigrations"
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}"
  if [ "${want}" = refused ]; then
    gke_upgrade_refused "No PodMigration of the default namespace in cluster projects/${PROJECT}/locations/us-central1/clusters/cluster-a stores its snapshots in gs://${GKE_BUCKET}"
  else
    expect_rc 0
    grep -qF "Removing these grants to the whole default namespace" "${S}/out" || fail "didn't replace the namespace grant"
  fi
}

gke_duplicate_namespace_grants() {
  start "setup-storage.sh, bucket set up by an earlier version, that lists each grant to the namespace twice"
  old_bucket
  namespace_grants >>"${S}/policy"
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}"
  expect_rc 0
  [ "$(grep -c 'remove-iam-policy-binding' "${S}/calls")" = 2 ] || fail "removed the grants to the namespace other than once per role"
  { convenience "${PROJECT}"; gke_grants ctx-a; } >"${S}/want"
  expect_policy
}

gke_project_number_substring() {
  start "setup-storage.sh, existing bucket of a project whose number is part of this project's"
  export FAKE_BUCKET="${GKE_BUCKET}"
  bucket 1111
  convenience other-proj >"${S}/policy"
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}"
  expect_rc 1
  expect_err "already exists, but in another project (project number 1111)"
  expect_nothing_changed
}

gke_conditional_policy() {
  local mode="$1"
  start "setup-storage.sh ${mode}, bucket whose policy holds a conditional binding"
  old_bucket
  touch "${S}/conditional"
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}" "${GKE_BUCKET}" us-central1 "${mode}"
  expect_rc 0
}

gke_service_accounts() {
  start "setup-storage.sh, GKE_SERVICE_ACCOUNTS, and service accounts it leaves out"
  export FAKE_BUCKET="${GKE_BUCKET}"
  echo uid-ctx-a-app >"${S}/k8s/ctx-a/sa/default/app"
  echo uid-ctx-a-ci >"${S}/k8s/ctx-a/sa/default/ci-bot"
  GKE_SERVICE_ACCOUNTS="app, pm-test-ksa" GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}"
  expect_rc 0
  { convenience "${PROJECT}"; gke_grants ctx-a app pm-test-ksa; } >"${S}/want"
  expect_policy
  grep -qF "them: ci-bot default. To grant one, add it to GKE_SERVICE_ACCOUNTS" "${S}/out" ||
    fail "didn't list the service accounts it leaves out: $(cat "${S}/out")"
}

gke_missing_service_account() {
  local list="$1" want="$2"
  start "setup-storage.sh, GKE_SERVICE_ACCOUNTS=${list}"
  old_bucket
  GKE_SERVICE_ACCOUNTS="${list}" GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}"
  expect_rc 1
  expect_err "${want}"
  expect_nothing_changed
}

# gke_unmanaged_grant MODE GRANT: the bucket also grants GRANT, which this run
# doesn't manage.
gke_unmanaged_grant() {
  local mode="$1" grant="$2"
  start "setup-storage.sh ${mode}, bucket that also grants ${grant#*,}"
  old_bucket
  echo "${grant}" >>"${S}/policy"
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}" "${GKE_BUCKET}" us-central1 "${mode}"
  expect_rc 1
  expect_err "  ${grant#*,} on ${grant%%,*}"
  expect_err "gcloud storage buckets remove-iam-policy-binding gs://${GKE_BUCKET} --member='${grant#*,}' --role=${grant%%,*} --all"
  expect_nothing_changed
}

gke_other_clusters_uid() {
  start "setup-storage.sh, bucket that grants another cluster's service account"
  old_bucket
  echo "roles/storage.objectUser,${UID_PREFIX}uid-ctx-b-default" >>"${S}/policy"
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}"
  expect_rc 1
  expect_err "This run read the service accounts of cluster projects/${PROJECT}/locations/us-central1/clusters/cluster-a (context ctx-a)."
  expect_nothing_changed
}

gke_new_cluster_uid_on_bucket() {
  start "setup-storage.sh, no pm-test-ksa yet, and the bucket grants a UID"
  old_bucket
  echo "roles/storage.objectUser,${UID_PREFIX}uid-old-pm-test-ksa" >>"${S}/policy"
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}"
  expect_rc 1
  expect_err "  ${UID_PREFIX}uid-old-pm-test-ksa on roles/storage.objectUser"
  expect_nothing_changed
  [ ! -f "${S}/k8s/ctx-a/sa/default/pm-test-ksa" ] || fail "created pm-test-ksa"
}

gke_same_project_cluster() {
  start "setup-storage.sh, another cluster of the project"
  export FAKE_BUCKET="${GKE_BUCKET}"
  GKE_KUBE_CONTEXT=ctx-b run "${GKE}" "${PROJECT}"
  expect_rc 0
  grep -qxF "Using cluster: projects/${PROJECT}/locations/us-central1/clusters/cluster-b" "${S}/out" || fail "didn't print the cluster"
  { convenience "${PROJECT}"; gke_grants ctx-b; } >"${S}/want"
  expect_policy
}

gke_removal_fails() {
  start "setup-storage.sh, removing the grants to the namespace fails"
  old_bucket
  touch "${S}/remove-fails"
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}"
  [ "${RC}" -ne 0 ] || fail "exit code 0"
  expect_err "Error: couldn't remove ${NS_DEFAULT} from roles/storage."
}

gke_multi_tenant_upgrade() {
  local issuer="$1"
  start "setup-storage.sh multi-tenant, bucket set up in single-tenant mode by an earlier version (issuer ${issuer})"
  old_bucket
  if [ "${issuer}" = unreadable ]; then rm "${S}/k8s/ctx-a/issuer"; fi
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}" "${GKE_BUCKET}" us-central1 multi-tenant "tenant-a,tenant-b"
  expect_rc 0
  { convenience "${PROJECT}"; echo "roles/storage.objectUser,${ROBOT}"; echo "roles/storage.bucketViewer,${ROBOT}"; echo "roles/storage.admin,${GKENODE}"; } >"${S}/want"
  expect_policy
  [ "$(cat "${S}/folders")" = "$(printf 'tenant-a\ntenant-b')" ] || fail "managed folders: $(cat "${S}/folders")"
  [ "$(cat "${S}/k8s/ctx-a/labeled")" = "$(printf 'tenant-a\ntenant-b')" ] || fail "labeled: $(cat "${S}/k8s/ctx-a/labeled")"

  CASE="setup-storage.sh multi-tenant, second run on the same bucket"
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}" "${GKE_BUCKET}" us-central1 multi-tenant "tenant-a,tenant-b"
  expect_rc 0
  expect_no_call remove-iam-policy-binding
  expect_policy
}

gke_bad_mode() {
  start "setup-storage.sh, MODE that is neither single-tenant nor multi-tenant"
  old_bucket
  GKE_KUBE_CONTEXT=ctx-a run "${GKE}" "${PROJECT}" "${GKE_BUCKET}" us-central1 multitenant
  expect_rc 1
  expect_err "MODE, the fourth argument, must be single-tenant or multi-tenant, not multitenant"
  expect_nothing_changed
}

# unreadable SCRIPT FLAG WANT: the fake gcloud fails one read; the script
# exits 1 and changes nothing.
unreadable() {
  local script="$1" flag="$2" want="$3"
  start "${script##*/}, ${flag}"
  if [ "${script}" = "${GKE}" ]; then old_bucket; else
    export FAKE_BUCKET="${CRIU_BUCKET}"
    bucket "${NUMBER}"
    convenience "${PROJECT}" >"${S}/policy"
  fi
  touch "${S}/${flag}"
  GKE_KUBE_CONTEXT=ctx-a CRIU_KUBE_CONTEXT=ctx-a run "${script}" "${PROJECT}"
  expect_rc 1
  expect_err "${want}"
  expect_nothing_changed
}

check gke_no_context single-tenant
check gke_no_context multi-tenant
check gke_other_projects_cluster
check gke_cluster_unreachable single-tenant "couldn't read the service account default/default in context ctx-a; nothing was changed."
check gke_cluster_unreachable multi-tenant "couldn't reach the cluster of context ctx-a; nothing was changed."
check gke_list_denied
check gke_upgrade
check gke_unverified_cluster
check gke_upgrade_other_service_accounts
check gke_new_cluster_on_old_bucket
check gke_upgrade_every_reason
check gke_upgrade_podmigration refused "default gs://${GKE_BUCKET}-b/default/snapshots"
check gke_upgrade_podmigration refused "team-a gs://${GKE_BUCKET}/team-a/snapshots"
check gke_upgrade_podmigration replaced "default gs://${GKE_BUCKET}"
check gke_duplicate_namespace_grants
check gke_project_number_substring
check gke_conditional_policy single-tenant
check gke_conditional_policy multi-tenant
check gke_service_accounts
check gke_missing_service_account "default,app" "there is no service account default/app in context ctx-a; nothing was changed."
check gke_missing_service_account " , " "GKE_SERVICE_ACCOUNTS ( , ) names no service account; nothing was changed."
check gke_unmanaged_grant single-tenant "roles/storage.objectUser,principal://${POOL}/subject/ns/default/sa/default"
check gke_unmanaged_grant single-tenant "roles/storage.objectUser,serviceAccount:${PROJECT}.svc.id.goog[default/default]"
check gke_unmanaged_grant single-tenant "roles/storage.admin,${GKENODE}"
check gke_unmanaged_grant single-tenant "roles/storage.legacyBucketOwner,${NS_DEFAULT}"
check gke_unmanaged_grant multi-tenant "roles/storage.objectAdmin,${NS_DEFAULT}"
check gke_unmanaged_grant multi-tenant "roles/storage.objectUser,principal://${POOL}/subject/ns/tenant-a/sa/app"
check gke_unmanaged_grant multi-tenant "roles/storage.objectUser,${UID_PREFIX}uid-ctx-a-default"
check gke_unmanaged_grant multi-tenant "roles/storage.objectViewer,principalSet://${POOL}/kubernetes.cluster/https://container.googleapis.com/v1/projects/${PROJECT}/locations/us-central1/clusters/cluster-b"
check gke_other_clusters_uid
check gke_new_cluster_uid_on_bucket
check gke_same_project_cluster
check gke_removal_fails
check gke_multi_tenant_upgrade readable
check gke_multi_tenant_upgrade unreadable
check gke_bad_mode
check unreadable "${GKE}" iam-denied "couldn't read the IAM policy of gs://${GKE_BUCKET}; nothing was changed."
check unreadable "${GKE}" project-number-empty "couldn't read the project number of ${PROJECT}; nothing was changed."
check unreadable "${CRIU}" iam-denied "couldn't read the IAM policy of gs://${CRIU_BUCKET}; nothing was changed"
check unreadable "${CRIU}" project-number-empty "couldn't read the project number of ${PROJECT}; nothing was changed."
check unreadable "${GKE}" project-number-bad "couldn't read the project number of ${PROJECT}; nothing was changed."
check unreadable "${CRIU}" project-number-bad "couldn't read the project number of ${PROJECT}; nothing was changed."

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
  local other="${1:-other-proj}"
  start "setup-criu-storage.sh, own bucket that grants the Viewers of project ${other}"
  export FAKE_BUCKET="${CRIU_BUCKET}"
  bucket "${NUMBER}"
  { convenience "${PROJECT}"; echo "roles/storage.legacyBucketReader,projectViewer:${other}"; } >"${S}/policy"
  CRIU_KUBE_CONTEXT=ctx-a run "${CRIU}" "${PROJECT}"
  expect_rc 1
  expect_err "  projectViewer:${other} on roles/storage.legacyBucketReader"
  expect_nothing_changed
}

criu_name_taken() {
  start "setup-criu-storage.sh, name taken by a bucket the operator can't see"
  export FAKE_BUCKET="${CRIU_BUCKET}"
  touch "${S}/describe-denied" "${S}/create-conflict"
  CRIU_KUBE_CONTEXT=ctx-a run "${CRIU}" "${PROJECT}"
  expect_rc 1
  expect_err "HTTPError 409"
  expect_err "pass another bucket name as the second argument"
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
check criu_other_projects_viewers "${PROJECT}-2"
check criu_name_taken

if [ "${FAILED}" -ne 0 ]; then
  echo "FAIL: ${FAILED} of $((PASSED + FAILED)) cases failed" >&2
  exit 1
fi
echo "PASS: setup-storage.sh and setup-criu-storage.sh (${PASSED} cases)"
