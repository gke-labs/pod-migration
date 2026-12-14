#!/bin/bash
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

# Sets up the bucket that GKE Pod Snapshots stores checkpoints in.
#
# Usage: GKE_KUBE_CONTEXT=<CONTEXT> patches/setup-storage.sh [PROJECT_ID] [BUCKET_NAME] [REGION] [MODE] [TENANT_NAMESPACES]
#   GKE_KUBE_CONTEXT (required) is the kubectl context of the cluster whose
#   workloads use the bucket, a GKE cluster in PROJECT_ID with Workload Identity.
#   GKE_SERVICE_ACCOUNTS (default: default,pm-test-ksa) lists the service
#   accounts of the default namespace that a single-tenant bucket grants.
#
# Single-tenant mode grants them by UID: every cluster of a project shares one
# Workload Identity pool, so a grant to a namespace, or to a service account by
# name, would reach the same namespace in each cluster, while a UID belongs to
# one service account in one cluster. Run the script again when another
# service account needs the bucket. When one is deleted and created again, or
# left out of GKE_SERVICE_ACCOUNTS, the bucket still grants its old UID: the
# script stops on that grant and prints the command that removes it.
#
# Before it changes anything, the script checks that an existing bucket
# belongs to PROJECT_ID and grants no Workload Identity principal that the
# script doesn't manage (such as another cluster's UIDs, any UID in
# multi-tenant mode, a grant by name or, in single-tenant mode, the GKE node
# service agent), that the cluster can be reached and is in PROJECT_ID, and in
# single-tenant mode that the listed service accounts exist; if not, it says
# why and exits 1. If it can't read the cluster's service account issuer, it
# warns and goes on.
#
# Earlier versions granted the whole default namespace instead, which this
# script removes after granting. Single-tenant mode replaces that grant only
# if the cluster is verified, no other service account of its default
# namespace would lose access, and a PodMigration of its default namespace
# stores its snapshots in the bucket, which a new cluster that picked the same
# bucket name doesn't have yet. Otherwise it changes nothing, says why, and
# exits 1.

set -e
set -o pipefail

# Accept Project ID, Bucket Name, Region, Mode, and Tenant Namespaces as optional arguments
PROJECT_ID=${1:-$(gcloud config get-value project 2>/dev/null)}
BUCKET_NAME=${2:-"${PROJECT_ID}-podsnapshots"}
REGION=${3:-"us-central1"}
MODE=${4:-"single-tenant"} # "single-tenant" (default, podKSA on dedicated bucket) or "multi-tenant" (federatedP4SA + managed folders)
TENANT_NAMESPACES=${5:-"default"} # Comma-separated list of tenant namespaces for multi-tenant managed folders
GKE_KUBE_CONTEXT=${GKE_KUBE_CONTEXT:-}
GKE_SERVICE_ACCOUNTS=${GKE_SERVICE_ACCOUNTS:-"default,pm-test-ksa"}

if [ -z "$PROJECT_ID" ]; then
  echo "Error: Project ID is required. Please set it via argument or configure gcloud: gcloud config set project <PROJECT_ID>" >&2
  exit 1
fi
case "${MODE}" in
  single-tenant | multi-tenant) ;;
  *)
    echo "Error: MODE, the fourth argument, must be single-tenant or multi-tenant, not ${MODE}; nothing was changed." >&2
    exit 1
    ;;
esac
if [ -z "${GKE_KUBE_CONTEXT}" ]; then
  current=$(kubectl config current-context 2>/dev/null || true)
  echo "Error: GKE_KUBE_CONTEXT is required: set it to the kubectl context of the GKE cluster that uses the bucket${current:+ (the current context is ${current})}; nothing was changed." >&2
  exit 1
fi

echo "Using Project ID: ${PROJECT_ID}"
echo "Using Bucket Name: ${BUCKET_NAME}"
echo "Using Region: ${REGION}"
echo "Using Storage Mode: ${MODE}"
echo "Using kubectl context: ${GKE_KUBE_CONTEXT}"

# k runs kubectl on the cluster of GKE_KUBE_CONTEXT.
k() {
  kubectl --context="${GKE_KUBE_CONTEXT}" --request-timeout=30s "$@"
}

# The cluster of GKE_KUBE_CONTEXT. On GKE, the cluster's service account issuer
# names it: https://container.googleapis.com/v1/projects/<PROJECT_ID>/locations/<LOCATION>/clusters/<CLUSTER>.
# If the script can't read it, it still grants, but single-tenant mode doesn't
# replace the grant to the whole default namespace (step 1).
cluster="(unknown)"
CLUSTER_VERIFIED=""
issuer=""
issuer_missing="unreadable"
if oidc=$(k get --raw /.well-known/openid-configuration 2>&1); then
  issuer=$(printf '%s\n' "${oidc}" |
    sed -n 's/.*"issuer"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1) || issuer=""
  issuer_missing="none in the discovery document"
  oidc=""
fi
case "${issuer}" in
  https://container.googleapis.com/v1/projects/*/locations/*/clusters/*)
    cluster=${issuer#https://container.googleapis.com/v1/}
    cluster_project=${cluster#projects/}
    cluster_project=${cluster_project%%/*}
    if [ "${cluster_project}" != "${PROJECT_ID}" ]; then
      echo "Error: context ${GKE_KUBE_CONTEXT} is the cluster ${cluster}, in project ${cluster_project}, not ${PROJECT_ID}; nothing was changed." >&2
      echo "The bucket grants Workload Identity principals of the project that hosts the cluster." >&2
      exit 1
    fi
    CLUSTER_VERIFIED=1
    ;;
  *)
    echo "WARNING: couldn't tell which GKE cluster context ${GKE_KUBE_CONTEXT} is (service account issuer: ${issuer:-${issuer_missing}});" >&2
    echo "make sure it's the cluster that uses the bucket, in ${PROJECT_ID}." >&2
    if [ -n "${oidc}" ]; then
      echo "  kubectl get --raw /.well-known/openid-configuration said:" >&2
      printf '%s\n' "${oidc}" | sed 's/^/    /' >&2
    fi
    ;;
esac
echo "Using cluster: ${cluster}"

# Get project number
PROJECT_NUMBER=$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')
case "${PROJECT_NUMBER}" in
  "" | *[!0-9]*)
    echo "Error: couldn't read the project number of ${PROJECT_ID}; nothing was changed." >&2
    exit 1
    ;;
esac
WI_POOL="iam.googleapis.com/projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/${PROJECT_ID}.svc.id.goog"
UID_PRINCIPAL="principal://${WI_POOL}/kubernetes.serviceaccount.uid/"
# What earlier versions of this script granted in single-tenant mode: every
# service account of the default namespace, in every cluster of the project.
NAMESPACE_DEFAULT="principalSet://${WI_POOL}/namespace/default"
GKE_ROBOT_SA="serviceAccount:service-${PROJECT_NUMBER}@container-engine-robot.iam.gserviceaccount.com"
GKE_NODE_SA="serviceAccount:service-${PROJECT_NUMBER}@gcp-sa-gkenode.iam.gserviceaccount.com"

# In single-tenant mode, the UIDs of the service accounts in
# GKE_SERVICE_ACCOUNTS. pm-test-ksa, which the manifests of this repository
# run as, is created below if it doesn't exist, once the checks have passed.
SA_NAMES=()
SA_UIDS=()
CREATE_TEST_KSA=""
not_granted=""
if [ "$MODE" != "multi-tenant" ]; then
  IFS=',' read -ra requested <<<"${GKE_SERVICE_ACCOUNTS}"
  for sa in "${requested[@]}"; do
    sa=${sa// /}
    [ -n "${sa}" ] || continue
    if ! uid=$(k -n default get serviceaccount "${sa}" --ignore-not-found -o jsonpath='{.metadata.uid}'); then
      echo "Error: couldn't read the service account default/${sa} in context ${GKE_KUBE_CONTEXT}; nothing was changed." >&2
      exit 1
    fi
    if [ -n "${uid}" ]; then
      SA_NAMES+=("${sa}")
      SA_UIDS+=("${uid}")
    elif [ "${sa}" = pm-test-ksa ]; then
      CREATE_TEST_KSA=1
    else
      echo "Error: there is no service account default/${sa} in context ${GKE_KUBE_CONTEXT}; nothing was changed." >&2
      echo "Create it first, or leave it out of GKE_SERVICE_ACCOUNTS (${GKE_SERVICE_ACCOUNTS}): the bucket grants each one by UID." >&2
      exit 1
    fi
  done
  if [ "${#SA_UIDS[@]}" -eq 0 ] && [ -z "${CREATE_TEST_KSA}" ]; then
    echo "Error: GKE_SERVICE_ACCOUNTS (${GKE_SERVICE_ACCOUNTS}) names no service account; nothing was changed." >&2
    exit 1
  fi
  # The other service accounts of the default namespace: pods that run as one
  # of them can't use the bucket.
  if ! all_sas=$(k -n default get serviceaccounts -o name); then
    echo "Error: couldn't list the service accounts of the default namespace in context ${GKE_KUBE_CONTEXT}; nothing was changed." >&2
    exit 1
  fi
  not_granted=$(printf '%s\n' "${all_sas}" | sed 's|^serviceaccount/||' |
    awk -v names=" ${SA_NAMES[*]} " 'NF && !index(names, " " $0 " ")' | paste -sd ' ' -)
  echo "The bucket grants these service accounts of the default namespace in cluster ${cluster}, by UID:"
  for i in "${!SA_NAMES[@]}"; do
    echo "  ${SA_NAMES[$i]}: UID ${SA_UIDS[$i]}"
  done
  if [ -n "${CREATE_TEST_KSA}" ]; then
    echo "  pm-test-ksa: created below"
  fi
  if [ -n "${not_granted}" ]; then
    echo "These other service accounts of the default namespace aren't in GKE_SERVICE_ACCOUNTS, so the bucket doesn't grant"
    echo "them: ${not_granted}. To grant one, add it to GKE_SERVICE_ACCOUNTS and run this script again."
  fi
elif ! k get namespace default -o name >/dev/null; then
  # Multi-tenant mode reads nothing else from the cluster before it changes the
  # bucket.
  echo "Error: couldn't reach the cluster of context ${GKE_KUBE_CONTEXT}; nothing was changed." >&2
  exit 1
fi

# bindings prints every role and member the bucket grants, as "role,member"
# lines.
bindings() {
  gcloud storage buckets get-iam-policy "gs://${BUCKET_NAME}" \
    --flatten="bindings[].members" \
    --format="csv[no-heading](bindings.role,bindings.members)"
}

# unmanaged reads "role,member" lines and prints the grants to Workload
# Identity principals of the project that this run doesn't manage: by name
# (subject/..., or the older serviceAccount:<PROJECT_ID>.svc.id.goog[...]),
# to other namespaces or a whole cluster, to the default namespace on roles
# that earlier versions didn't grant, to a UID that isn't in SA_UIDS (which is
# empty in multi-tenant mode, so there every UID counts) and, in single-tenant
# mode, to the GKE node service agent, which multi-tenant mode grants.
unmanaged() {
  awk -F, -v mode="${MODE}" -v uids=" ${SA_UIDS[*]} " -v uid_principal="${UID_PRINCIPAL}" \
    -v namespace_default="${NAMESPACE_DEFAULT}" -v node_sa="${GKE_NODE_SA}" \
    -v principal="principal://${WI_POOL}/" -v principal_set="principalSet://${WI_POOL}/" \
    -v by_name="serviceAccount:${PROJECT_ID}.svc.id.goog[" '{
      other = 0
      if ($2 == namespace_default) other = $1 != "roles/storage.objectUser" && $1 != "roles/storage.bucketViewer"
      else if (index($2, uid_principal) == 1) other = !index(uids, " " substr($2, length(uid_principal) + 1) " ")
      else if (index($2, principal) == 1 || index($2, principal_set) == 1 || index($2, by_name) == 1) other = 1
      else if ($2 == node_sa) other = mode != "multi-tenant"
      if (other && !seen[$0]++) print
    }'
}

# 1. Create the GCS bucket if it does not exist. Bucket names are global, and
# describe finds a bucket of any project (--project doesn't filter), so an
# existing bucket is used only if it belongs to PROJECT_ID.
namespace_grants=""
if gcloud storage buckets describe "gs://${BUCKET_NAME}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  bucket_project=$(gcloud storage buckets describe "gs://${BUCKET_NAME}" --raw --format='value(projectNumber)') || bucket_project=""
  if [ -z "${bucket_project}" ]; then
    echo "Error: couldn't read which project gs://${BUCKET_NAME} belongs to; nothing was changed. Check it with:" >&2
    echo "  gcloud storage buckets describe gs://${BUCKET_NAME} --raw --format='value(projectNumber)'" >&2
    echo "It should print ${PROJECT_NUMBER}, the project number of ${PROJECT_ID}. The --raw flag needs gcloud 439.0.0 or later." >&2
    exit 1
  fi
  if [ "${bucket_project}" != "${PROJECT_NUMBER}" ]; then
    echo "Error: gs://${BUCKET_NAME} already exists, but in another project (project number ${bucket_project}), not in" >&2
    echo "${PROJECT_ID} (project number ${PROJECT_NUMBER}); nothing was changed. Bucket names are shared by all Cloud Storage" >&2
    echo "users, and this script only sets up a bucket that belongs to ${PROJECT_ID}. Pass another bucket name as the second argument:" >&2
    rerun="GKE_KUBE_CONTEXT=${GKE_KUBE_CONTEXT}"
    if [ "$MODE" != "multi-tenant" ]; then rerun="${rerun} GKE_SERVICE_ACCOUNTS=${GKE_SERVICE_ACCOUNTS// /}"; fi
    echo "  ${rerun} $0 ${PROJECT_ID} <BUCKET_NAME> ${REGION} ${MODE} ${TENANT_NAMESPACES// /}" >&2
    echo "If checkpoints were already stored in gs://${BUCKET_NAME}, the owners of that project can read them: point your" >&2
    echo "PodMigrations at the new bucket." >&2
    exit 1
  fi
  echo "Bucket gs://${BUCKET_NAME} already exists; checking its grants..."
  if ! policy=$(bindings); then
    echo "Error: couldn't read the IAM policy of gs://${BUCKET_NAME}; nothing was changed." >&2
    exit 1
  fi
  others=$(printf '%s\n' "${policy}" | unmanaged)
  if [ -n "${others}" ]; then
    echo "Error: gs://${BUCKET_NAME} also grants these Workload Identity principals, which this run doesn't manage; nothing was changed:" >&2
    printf '%s\n' "${others}" | while IFS=, read -r role member; do
      note=""
      case "${MODE}:${member}" in
        "single-tenant:${UID_PRINCIPAL}"*)
          note=" (a service account UID that isn't one of GKE_SERVICE_ACCOUNTS in this cluster now: one of them deleted and created again, or another cluster's)"
          ;;
        "multi-tenant:${UID_PRINCIPAL}"*)
          note=" (a service account UID: multi-tenant mode grants workloads nothing bucket-wide, and single-tenant mode or another engine's bucket may grant it)"
          ;;
        *":principal://${WI_POOL}/subject/"* | *":serviceAccount:${PROJECT_ID}.svc.id.goog["*)
          note=" (by namespace and name, which matches that service account in every cluster of the project)"
          ;;
        *":${GKE_NODE_SA}")
          note=" (the GKE node service agent, which multi-tenant mode grants)"
          ;;
      esac
      echo "  ${member} on ${role}${note}" >&2
    done
    case "${MODE}:${others}" in
      "single-tenant:"*",${UID_PRINCIPAL}"*)
        echo "This run read the service accounts of cluster ${cluster} (context ${GKE_KUBE_CONTEXT}). If the bucket belongs to" >&2
        echo "another cluster, rerun with that cluster's context instead, and keep the grants to its UIDs." >&2
        ;;
    esac
    echo "Use another bucket for this cluster (pass its name as the second argument), or, once nothing needs them, remove them with:" >&2
    printf '%s\n' "${others}" | while IFS=, read -r role member; do
      echo "  gcloud storage buckets remove-iam-policy-binding gs://${BUCKET_NAME} --member='${member}' --role=${role} --all" >&2
    done
    exit 1
  fi
  # The grants to the whole default namespace that earlier versions of this
  # script made, which step 3 removes. Single-tenant mode replaces them with
  # grants by UID, which cuts off every other pod they let in, so it does that
  # only if this cluster is verified, no other service account of its default
  # namespace would lose access, and a PodMigration of its default namespace
  # uses the bucket: a new cluster that picked the same bucket name has none.
  namespace_grants=$(printf '%s\n' "${policy}" | awk -F, -v ns="${NAMESPACE_DEFAULT}" '$2 == ns && !seen[$0]++')
  if [ "$MODE" = single-tenant ] && [ -n "${namespace_grants}" ]; then
    reasons=()
    if [ -z "${CLUSTER_VERIFIED}" ]; then
      reasons+=("This run couldn't verify that context ${GKE_KUBE_CONTEXT} is the cluster that uses the bucket.")
    fi
    if [ -n "${not_granted}" ]; then
      reasons+=("Pods that run as these other service accounts of the default namespace would lose access: ${not_granted}. Add the ones that need the bucket to GKE_SERVICE_ACCOUNTS.")
    fi
    if ! locations=$(k -n default get podmigrations.podmigration.gke.io -o custom-columns=LOCATION:.spec.storage.location --no-headers); then
      reasons+=("This run couldn't list the PodMigrations of the default namespace in cluster ${cluster} to check that one of them uses the bucket.")
    elif ! printf '%s\n' "${locations}" | awk -v b="gs://${BUCKET_NAME}" '$0 == b || index($0, b "/") == 1 { found = 1 } END { exit !found }'; then
      reasons+=("No PodMigration of the default namespace in cluster ${cluster} stores its snapshots in gs://${BUCKET_NAME}, so the bucket may be another cluster's: if it is, pass another bucket name for this cluster.")
    fi
    if [ "${#reasons[@]}" -gt 0 ]; then
      echo "Error: gs://${BUCKET_NAME} grants the whole default namespace, which matches its service accounts in every cluster of" >&2
      echo "${PROJECT_ID}. Granting this cluster's service accounts by UID removes that grant, so nothing was changed:" >&2
      printf '  - %s\n' "${reasons[@]}" >&2
      echo "Then run this script again. Or, if no other pod needs that grant, remove it first with the commands below, while no" >&2
      echo "migration is in flight: until the rerun grants this cluster's service accounts by UID, they lose access too." >&2
      printf '%s\n' "${namespace_grants}" | while IFS=, read -r role member; do
        echo "  gcloud storage buckets remove-iam-policy-binding gs://${BUCKET_NAME} --member='${member}' --role=${role} --all" >&2
      done
      exit 1
    fi
  fi
else
  echo "Creating bucket gs://${BUCKET_NAME} with hierarchical namespace..."
  if ! gcloud storage buckets create "gs://${BUCKET_NAME}" \
      --project="${PROJECT_ID}" \
      --location="${REGION}" \
      --uniform-bucket-level-access \
      --enable-hierarchical-namespace; then
    echo "Error: couldn't create gs://${BUCKET_NAME}; nothing was changed. Bucket names are shared by all Cloud Storage" >&2
    echo "users: if another project has this one (HTTPError 409), pass another bucket name as the second argument." >&2
    exit 1
  fi
  
  echo "Disabling soft-delete policy on gs://${BUCKET_NAME}..."
  gcloud storage buckets update "gs://${BUCKET_NAME}" \
    --clear-soft-delete
fi

# Create the default workload KSA referenced by manifests
echo "Creating Kubernetes Service Account pm-test-ksa..."
k create serviceaccount pm-test-ksa --namespace default --dry-run=client -o yaml | k apply -f -
if [ -n "${CREATE_TEST_KSA}" ]; then
  if ! uid=$(k -n default get serviceaccount pm-test-ksa -o jsonpath='{.metadata.uid}') || [ -z "${uid}" ]; then
    echo "Error: couldn't read the UID of default/pm-test-ksa, which this run created; run this script again to finish." >&2
    exit 1
  fi
  SA_NAMES+=(pm-test-ksa)
  SA_UIDS+=("${uid}")
  echo "  pm-test-ksa: UID ${uid}"
fi

# 2. Bind IAM roles based on storage isolation mode (#278)
echo "Binding IAM roles for GKE robot service account..."
for role in "roles/storage.objectUser" "roles/storage.bucketViewer"; do
  gcloud storage buckets add-iam-policy-binding "gs://${BUCKET_NAME}" \
    --member="${GKE_ROBOT_SA}" \
    --role="${role}" \
    --condition=None \
    --quiet
done

if [ "$MODE" = "multi-tenant" ]; then
  echo "Configuring multi-tenant storage isolation (federatedP4SA + managed folders)..."
  # In multi-tenant mode, grant storage.admin to the GKE node service account.
  # Per official GKE Pod Snapshots documentation ("Prepare for Pod snapshots"), federatedP4SA
  # requires roles/storage.admin for the GKE node service agent (gcp-sa-gkenode) on the bucket
  # to manage bucket metadata and mint path-restricted session tokens for workloads.
  # Workload KSAs receive NO bucket-wide IAM grants.
  echo "Granting roles/storage.admin to GKE node service account (${GKE_NODE_SA})..."
  gcloud storage buckets add-iam-policy-binding "gs://${BUCKET_NAME}" \
    --member="${GKE_NODE_SA}" \
    --role="roles/storage.admin" \
    --condition=None \
    --quiet

  # Create managed folders for each tenant namespace
  IFS=',' read -ra NAMESPACES <<< "${TENANT_NAMESPACES}"
  for ns in "${NAMESPACES[@]}"; do
    ns_clean=$(echo "$ns" | tr -d ' ')
    if [ -n "$ns_clean" ]; then
      echo "Creating managed folder for namespace '${ns_clean}': gs://${BUCKET_NAME}/${ns_clean}..."
      gcloud storage managed-folders create "gs://${BUCKET_NAME}/${ns_clean}" --project="${PROJECT_ID}" 2>/dev/null || true
      k label namespace "${ns_clean}" pod-migration.gke.io/managed="true" --overwrite || echo "Warning: could not label namespace ${ns_clean}" >&2
    fi
  done

  TOKEN_SOURCE="federatedP4SA"
else
  echo "Configuring single-tenant dedicated bucket storage (podKSA)..."
  # In single-tenant mode, access is bound directly to the workloads' own
  # service accounts, by UID. This mode must only be used when the bucket is
  # dedicated to a single tenant namespace.
  for i in "${!SA_UIDS[@]}"; do
    echo "Granting storage permissions to default/${SA_NAMES[$i]} (UID ${SA_UIDS[$i]})..."
    for role in "roles/storage.objectUser" "roles/storage.bucketViewer"; do
      gcloud storage buckets add-iam-policy-binding "gs://${BUCKET_NAME}" \
        --member="${UID_PRINCIPAL}${SA_UIDS[$i]}" \
        --role="${role}" \
        --condition=None \
        --quiet >/dev/null
    done
  done
  k label namespace default pod-migration.gke.io/managed="true" --overwrite || echo "Warning: could not label default namespace" >&2
  TOKEN_SOURCE="podKSA"
fi

# 3. Remove the grants to the whole default namespace that earlier versions of
# this script made (step 1), now that the grants above are in place.
if [ -n "${namespace_grants}" ]; then
  echo "Removing these grants to the whole default namespace, which match its service accounts in every cluster of ${PROJECT_ID}:"
  printf '%s\n' "${namespace_grants}" | while IFS=, read -r role member; do
    echo "  ${member} on ${role}"
    if ! gcloud storage buckets remove-iam-policy-binding "gs://${BUCKET_NAME}" \
        --member="${member}" \
        --role="${role}" \
        --all \
        --quiet >/dev/null; then
      echo "Error: couldn't remove ${member} from ${role}; rerun this script as a project Owner or Storage Admin to finish." >&2
      exit 1
    fi
  done || exit 1
  if [ "$MODE" = single-tenant ]; then
    echo "Pods of other clusters lose access to gs://${BUCKET_NAME}. In this cluster, only pods that run as one of"
    echo "${SA_NAMES[*]} (GKE_SERVICE_ACCOUNTS) keep it."
  fi
fi

echo "Storage setup complete (${MODE} mode, tokenSource: ${TOKEN_SOURCE})!"
echo "WARNING: the project is still the boundary of gs://${BUCKET_NAME}: the GKE service agents, which every cluster of" >&2
echo "${PROJECT_ID} shares, the project's Owners, Editors and Viewers (through the bucket's legacy convenience bindings), and" >&2
echo "storage roles granted on the project reach it too. See docs/storage-multitenancy.md." >&2
echo "IAM can take a few minutes to apply these changes: wait for that before you start migrations."
if [ "$MODE" = "multi-tenant" ]; then
  echo "Next steps for multi-tenancy:"
  echo "1. Deploy the controller as in README.md, Step 3."
  echo "2. Configure PodMigration in each tenant namespace with:"
  echo "     spec.storage.tokenSource: 'federatedP4SA'"
  echo "     spec.storage.location: 'gs://${BUCKET_NAME}/<namespace>/snapshots'"
else
  echo "Next steps for single-tenant mode:"
  echo "1. Deploy the controller as in README.md, Step 3."
  echo "2. Apply controller/podmigration-config.yaml configured with gs://${BUCKET_NAME}/default/snapshots."
fi
