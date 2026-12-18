#!/bin/bash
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

# Sets up a checkpoint bucket that only the CRIU engine (engines/criu) uses
# (contract clause C10 R5, #244). A CRIU archive is a full memory dump of the
# migrated container, so the bucket grants object access to the engine's two
# Kubernetes service accounts and to nobody else.
#
# It grants them by UID. GKE Workload Identity gives every cluster of a project
# one workload identity pool, and a principal that names a service account by
# namespace and name matches the same-named service account in each of those
# clusters, so a grant by name would reach any cluster of the project. A UID
# belongs to one service account in one cluster. So apply
# engines/criu/deploy/deploy.yaml first, which creates the two service
# accounts, and run this script again whenever they are created again: their
# UIDs change when the engine is reinstalled or its namespace is recreated, and
# the engine can't use the bucket until then.
#
#   1. Reads the UIDs of the engine's two service accounts in the cluster of
#      CRIU_KUBE_CONTEXT, and prints them with the cluster they belong to.
#   2. Creates the bucket if it doesn't exist: uniform bucket-level access,
#      hierarchical namespace, no soft delete. An existing bucket is checked
#      before anything changes: if it belongs to another project (bucket
#      names are global), if it doesn't use uniform bucket-level access
#      (object ACLs could still grant access), or if it grants anyone but the
#      engine's two service accounts (by UID, or by namespace and name as
#      earlier versions of this script granted them) and the legacy
#      convenience bindings of PROJECT_ID (for example a namespace's
#      principalSet, the GKE service agent, the nodes' service account, a
#      service account UID that is no longer the engine's, or another
#      project's Owners, Editors or Viewers), the script says why, prints what
#      would fix it, and exits 1 without changing anything. It never strips a
#      shared bucket.
#   3. Grants roles/storage.objectUser and roles/storage.bucketViewer to the
#      Workload Identity principals of the two service accounts, by UID.
#   4. Removes the grants by namespace and name that earlier versions of this
#      script made, after printing them. Any other cluster of the project that
#      used the bucket through them loses access to it.
#   5. Removes the bucket's legacy project convenience bindings (projectOwner,
#      projectEditor and projectViewer of PROJECT_ID on the
#      roles/storage.legacy* roles), after printing them. The projectEditor
#      binding on legacyBucketOwner, which is how a project Editor may change
#      the bucket's IAM policy, goes last, so the policy isn't left half done.
#   6. Checks that the bucket grants the two service accounts and nobody else.
#   7. Warns that roles granted on the project, and GKE access to the
#      engine's namespace, still reach the archives.
#
# This bucket isn't for GKE Pod Snapshots (patches/setup-storage.sh), which
# needs its workloads' own service accounts on its bucket. Point only the
# PodMigrations of namespaces that only CRIU serves at it: a namespace that
# both engines serve has one storage location for both. Give each cluster a
# bucket of its own: the bucket grants one cluster's service accounts.
#
# Usage: CRIU_KUBE_CONTEXT=<CONTEXT> patches/setup-criu-storage.sh [PROJECT_ID] [BUCKET_NAME] [REGION]
#   CRIU_KUBE_CONTEXT is required: the kubectl context of the cluster that runs
#   the engine, a GKE cluster in PROJECT_ID with Workload Identity.
#   CRIU_NAMESPACE, CRIU_AGENT_SA and CRIU_CONTROLLER_SA name the engine's
#   namespace and service accounts, for an install that changed them.
#
# Run it as a project Owner or Storage Admin who can also read the engine's
# service accounts in that cluster. It also reads the cluster's service
# account issuer (/.well-known/openid-configuration) to check that the cluster
# is in PROJECT_ID; if it can't, it warns and goes on.

set -e
set -o pipefail

PROJECT_ID=${1:-$(gcloud config get-value project 2>/dev/null)}
BUCKET_NAME=${2:-"${PROJECT_ID}-criu-snapshots"}
REGION=${3:-"us-central1"}
CRIU_NAMESPACE=${CRIU_NAMESPACE:-pod-migration-criu-system}
CRIU_AGENT_SA=${CRIU_AGENT_SA:-pod-migrate-agent}
CRIU_CONTROLLER_SA=${CRIU_CONTROLLER_SA:-pod-migrate-psengine-controller}
CRIU_KUBE_CONTEXT=${CRIU_KUBE_CONTEXT:-}

if [ -z "${PROJECT_ID}" ]; then
  echo "Error: Project ID is required. Please set it via argument or configure gcloud: gcloud config set project <PROJECT_ID>" >&2
  exit 1
fi
if [ -z "${CRIU_KUBE_CONTEXT}" ]; then
  current=$(kubectl config current-context 2>/dev/null || true)
  echo "Error: CRIU_KUBE_CONTEXT is required: set it to the kubectl context of the cluster that runs the CRIU engine${current:+ (the current context is ${current})}." >&2
  echo "The bucket is granted to the engine's service accounts in that cluster, by UID, and to no other cluster's." >&2
  exit 1
fi

echo "Using Project ID: ${PROJECT_ID}"
echo "Using Bucket Name: ${BUCKET_NAME}"
echo "Using Region: ${REGION}"
echo "Using kubectl context: ${CRIU_KUBE_CONTEXT}"

# 1. The engine's service accounts in the cluster of CRIU_KUBE_CONTEXT. On GKE,
# the cluster's service account issuer names it:
# https://container.googleapis.com/v1/projects/<PROJECT_ID>/locations/<LOCATION>/clusters/<CLUSTER>.
issuer=""
issuer_missing="unreadable"
if oidc=$(kubectl --context="${CRIU_KUBE_CONTEXT}" --request-timeout=30s get --raw /.well-known/openid-configuration 2>&1); then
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
      echo "Error: context ${CRIU_KUBE_CONTEXT} is the cluster ${cluster}, in project ${cluster_project}, not ${PROJECT_ID}; nothing was changed." >&2
      echo "The bucket grants Workload Identity principals of the project that hosts the cluster." >&2
      exit 1
    fi
    ;;
  *)
    cluster="(unknown)"
    echo "WARNING: couldn't tell which GKE cluster context ${CRIU_KUBE_CONTEXT} is (service account issuer: ${issuer:-${issuer_missing}}); make sure it's the cluster that runs the CRIU engine, in ${PROJECT_ID}." >&2
    if [ -n "${oidc}" ]; then
      echo "  kubectl get --raw /.well-known/openid-configuration said:" >&2
      printf '%s\n' "${oidc}" | sed 's/^/    /' >&2
    fi
    ;;
esac

# ksa_uid prints the UID of the engine's service account $1.
ksa_uid() {
  kubectl --context="${CRIU_KUBE_CONTEXT}" --request-timeout=30s -n "${CRIU_NAMESPACE}" get serviceaccount "$1" -o jsonpath='{.metadata.uid}'
}
if ! AGENT_UID=$(ksa_uid "${CRIU_AGENT_SA}") || [ -z "${AGENT_UID}" ] ||
  ! CONTROLLER_UID=$(ksa_uid "${CRIU_CONTROLLER_SA}") || [ -z "${CONTROLLER_UID}" ]; then
  echo "Error: couldn't read the service accounts ${CRIU_NAMESPACE}/${CRIU_AGENT_SA} and ${CRIU_NAMESPACE}/${CRIU_CONTROLLER_SA} in context ${CRIU_KUBE_CONTEXT}; nothing was changed." >&2
  echo "Apply engines/criu/deploy/deploy.yaml first: it creates them, and the bucket is granted to their UIDs. For an install" >&2
  echo "with another namespace or other service account names, set CRIU_NAMESPACE, CRIU_AGENT_SA and CRIU_CONTROLLER_SA." >&2
  exit 1
fi
echo "The CRIU engine's service accounts in cluster ${cluster}:"
echo "  ${CRIU_NAMESPACE}/${CRIU_AGENT_SA}: UID ${AGENT_UID}"
echo "  ${CRIU_NAMESPACE}/${CRIU_CONTROLLER_SA}: UID ${CONTROLLER_UID}"

PROJECT_NUMBER=$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)')
case "${PROJECT_NUMBER}" in
  "" | *[!0-9]*)
    echo "Error: couldn't read the project number of ${PROJECT_ID}; nothing was changed." >&2
    exit 1
    ;;
esac
WI_POOL="principal://iam.googleapis.com/projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/${PROJECT_ID}.svc.id.goog"
UID_PRINCIPAL="${WI_POOL}/kubernetes.serviceaccount.uid/"
AGENT="${UID_PRINCIPAL}${AGENT_UID}"
CONTROLLER="${UID_PRINCIPAL}${CONTROLLER_UID}"
# What earlier versions of this script granted: the two service accounts by
# namespace and name, which the same-named service accounts of every cluster
# in the project match too. Step 4 removes them.
NAMED_AGENT="${WI_POOL}/subject/ns/${CRIU_NAMESPACE}/sa/${CRIU_AGENT_SA}"
NAMED_CONTROLLER="${WI_POOL}/subject/ns/${CRIU_NAMESPACE}/sa/${CRIU_CONTROLLER_SA}"
COMPUTE_SA="serviceAccount:${PROJECT_NUMBER}-compute@developer.gserviceaccount.com"
LEGACY_ROLE='^roles/storage[.]legacy(Bucket|Object)(Owner|Reader)$'
# The legacy convenience bindings of a bucket in PROJECT_ID name PROJECT_ID.
# Members are compared whole: one that names another project is somebody else.
LEGACY_MEMBERS=" projectOwner:${PROJECT_ID} projectEditor:${PROJECT_ID} projectViewer:${PROJECT_ID} "

# bindings prints every role and member the bucket grants, as "role,member"
# lines.
bindings() {
  gcloud storage buckets get-iam-policy "gs://${BUCKET_NAME}" \
    --flatten="bindings[].members" \
    --format="csv[no-heading](bindings.role,bindings.members)"
}

# require_criu_only exits 1, listing them, if the bucket grants anyone but
# the engine's two service accounts (by UID, or by name as earlier versions
# of this script granted them) and PROJECT_ID's legacy convenience bindings.
# $1 says what has been changed so far.
require_criu_only() {
  local others
  if ! others=$(bindings | awk -F, -v agent="${AGENT}" -v controller="${CONTROLLER}" \
      -v named_agent="${NAMED_AGENT}" -v named_controller="${NAMED_CONTROLLER}" \
      -v lrole="${LEGACY_ROLE}" -v lmembers="${LEGACY_MEMBERS}" \
      '$2 != agent && $2 != controller && $2 != named_agent && $2 != named_controller && !($1 ~ lrole && index(lmembers, " " $2 " "))'); then
    echo "Error: couldn't read the IAM policy of gs://${BUCKET_NAME}; $1" >&2
    exit 1
  fi
  if [ -n "${others}" ]; then
    echo "Error: gs://${BUCKET_NAME} also grants these principals, so it isn't a bucket for the CRIU engine alone; $1:" >&2
    echo "${others}" | while IFS=, read -r role member; do
      note=""
      case "${member}" in
        "${COMPUTE_SA}")
          note=" (the nodes' default Compute Engine service account)"
          ;;
        "${UID_PRINCIPAL}"*)
          note=" (a service account UID that isn't one of the engine's now: one of them deleted and created again, or another cluster's)"
          ;;
      esac
      echo "  ${member} on ${role}${note}" >&2
    done
    case "${others}" in
      *",${UID_PRINCIPAL}"*)
        echo "This run read the engine's service accounts in cluster ${cluster} (context ${CRIU_KUBE_CONTEXT}). If the bucket" >&2
        echo "belongs to the CRIU engine of another cluster, rerun with that cluster's context instead, and keep the grants to its UIDs." >&2
        ;;
    esac
    echo "Use another bucket for this cluster (pass its name as the second argument), or, once nothing needs them, remove them with:" >&2
    echo "${others}" | while IFS=, read -r role member; do
      echo "  gcloud storage buckets remove-iam-policy-binding gs://${BUCKET_NAME} --member=${member} --role=${role} --all" >&2
    done
    exit 1
  fi
}

# 2. The bucket. Bucket names are global, and describe finds a bucket of any
# project (--project doesn't filter), so an existing bucket is used only if it
# belongs to PROJECT_ID. That is checked first: the checks after it print
# commands that change the bucket.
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
    echo "  CRIU_KUBE_CONTEXT=${CRIU_KUBE_CONTEXT} $0 ${PROJECT_ID} <BUCKET_NAME> ${REGION}" >&2
    echo "If archives were already stored in gs://${BUCKET_NAME}, the owners of that project can read them: point your" >&2
    echo "PodMigrations at the new bucket." >&2
    exit 1
  fi
  echo "Bucket gs://${BUCKET_NAME} already exists; checking that only the CRIU engine uses it..."
  # Without uniform bucket-level access, object ACLs (usually the default ACL,
  # which gives project Viewers READER on every new object) can still grant
  # access that the IAM policy below doesn't show.
  if ! ubla=$(gcloud storage buckets describe "gs://${BUCKET_NAME}" --project="${PROJECT_ID}" \
      --format='value(uniform_bucket_level_access)'); then
    echo "Error: couldn't read the settings of gs://${BUCKET_NAME}; nothing was changed." >&2
    exit 1
  fi
  if [ "${ubla}" != "True" ]; then
    echo "Error: gs://${BUCKET_NAME} doesn't use uniform bucket-level access, so object ACLs can still let others read" >&2
    echo "the archives; nothing was changed. Use another bucket (pass its name as the second argument), or turn it on with:" >&2
    echo "  gcloud storage buckets update gs://${BUCKET_NAME} --uniform-bucket-level-access" >&2
    exit 1
  fi
  require_criu_only "nothing was changed"
else
  echo "Creating bucket gs://${BUCKET_NAME}..."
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
  require_criu_only "the bucket was created, and nothing else was changed"
fi

# 3. The engine's two service accounts, by UID.
for member in "${AGENT}" "${CONTROLLER}"; do
  for role in roles/storage.objectUser roles/storage.bucketViewer; do
    echo "Granting ${role} to ${member}..."
    gcloud storage buckets add-iam-policy-binding "gs://${BUCKET_NAME}" \
      --member="${member}" \
      --role="${role}" \
      --condition=None \
      --quiet >/dev/null
  done
done

# 4. The grants by name that earlier versions of this script made. They go
# before the legacy bindings, while a project Editor may still change the
# policy.
if ! named=$(bindings | awk -F, -v named_agent="${NAMED_AGENT}" -v named_controller="${NAMED_CONTROLLER}" \
    '($2 == named_agent || $2 == named_controller) && !seen[$0]++'); then
  echo "Error: couldn't read the IAM policy of gs://${BUCKET_NAME}; the service accounts are granted by UID, but grants by name may still be in place." >&2
  exit 1
fi
if [ -n "${named}" ]; then
  echo "Removing these grants by namespace and name, which same-named service accounts in other clusters of the project match too:"
  echo "${named}" | while IFS=, read -r role member; do
    echo "  ${member} on ${role}"
  done
  echo "Any other cluster of the project that used gs://${BUCKET_NAME} through them loses access to it: give it a bucket of its own."
  echo "${named}" | while IFS=, read -r role member; do
    if ! gcloud storage buckets remove-iam-policy-binding "gs://${BUCKET_NAME}" \
        --member="${member}" \
        --role="${role}" \
        --all \
        --quiet >/dev/null; then
      echo "Error: couldn't remove ${member} from ${role}; rerun this script as a project Owner or Storage Admin to finish." >&2
      exit 1
    fi
  done
fi

# 5. The legacy project convenience bindings, in an order that leaves the
# projectEditor binding on legacyBucketOwner, through which a project Editor
# may change the policy, for last.
if ! legacy=$(bindings | awk -F, -v lrole="${LEGACY_ROLE}" -v lmembers="${LEGACY_MEMBERS}" '
    $1 ~ lrole && index(lmembers, " " $2 " ") && !seen[$0]++ {
      rank = 0
      if ($1 == "roles/storage.legacyObjectReader") rank = 1
      else if ($1 == "roles/storage.legacyObjectOwner") rank = 2
      else if ($1 == "roles/storage.legacyBucketReader") rank = 3
      else if ($2 ~ /^projectEditor:/) rank = 5
      else rank = 4
      print rank "," $0
    }' | sort -t, -k1,1n | cut -d, -f2-); then
  echo "Error: couldn't read the IAM policy of gs://${BUCKET_NAME}; the two service accounts are granted, but its legacy project bindings are still in place." >&2
  exit 1
fi
if [ -n "${legacy}" ]; then
  echo "Removing these legacy project convenience bindings, which let the project's Owners, Editors and Viewers read or write the archives:"
  echo "${legacy}" | while IFS=, read -r role member; do
    echo "  ${member} on ${role}"
  done
  echo "${legacy}" | while IFS=, read -r role member; do
    if ! gcloud storage buckets remove-iam-policy-binding "gs://${BUCKET_NAME}" \
        --member="${member}" \
        --role="${role}" \
        --all \
        --quiet >/dev/null; then
      echo "Error: couldn't remove ${member} from ${role}; rerun this script as a project Owner or Storage Admin to finish." >&2
      exit 1
    fi
  done
fi

# 6. Only the engine's two service accounts now.
if ! remaining=$(bindings | awk -F, -v agent="${AGENT}" -v controller="${CONTROLLER}" '$2 != agent && $2 != controller'); then
  echo "Error: couldn't read the IAM policy of gs://${BUCKET_NAME} to check it. Once the legacy bindings are gone, project" >&2
  echo "Editors can't read the bucket's policy, so the bucket is most likely correct; a project Owner or Storage Admin can" >&2
  echo "confirm with: gcloud storage buckets get-iam-policy gs://${BUCKET_NAME}" >&2
  exit 1
fi
if [ -n "${remaining}" ]; then
  echo "Error: gs://${BUCKET_NAME} still grants principals other than the CRIU engine's:" >&2
  echo "${remaining}" | sed 's/^\([^,]*\),\(.*\)$/  \2 on \1/' >&2
  exit 1
fi

# 7. What the bucket's own policy can't keep out.
echo "WARNING: the bucket now grants only the CRIU engine's two service accounts, by UID, but these still reach the archives:" >&2
echo "  - roles granted on the project ${PROJECT_ID}, or above it, that carry storage.objects permissions (Storage Admin," >&2
echo "    the other roles/storage.* roles, custom roles), whatever the bucket's own policy says;" >&2
echo "  - project Owners, who can grant themselves such a role;" >&2
echo "  - anyone who can create pods in ${CRIU_NAMESPACE} through Kubernetes RBAC or GKE IAM (project Owners and" >&2
echo "    Editors can), since a pod can run as either service account and get its token. That includes the nodes'" >&2
echo "    service account if it has such a role: the default Compute Engine service account often has Editor." >&2
echo "  List the project-level grants with:" >&2
echo "  gcloud projects get-iam-policy ${PROJECT_ID} --flatten='bindings[].members' --format='table(bindings.role,bindings.members)' --filter='bindings.role~^roles/(owner|editor|storage[.]|container[.])'" >&2

echo "CRIU storage setup complete. Point the PodMigration of each namespace that only CRIU serves at it, for example"
echo "spec.storage.location: gs://${BUCKET_NAME}/<namespace>/snapshots (see engines/criu/README.md, Storage credentials)."
echo "Run this script again whenever ${CRIU_NAMESPACE}/${CRIU_AGENT_SA} or ${CRIU_NAMESPACE}/${CRIU_CONTROLLER_SA} is deleted and"
echo "created again, as when the engine is reinstalled: the bucket grants their current UIDs."
echo "IAM can take a few minutes to apply the grants. Check the CRIU policies with:"
echo "  kubectl --context=${CRIU_KUBE_CONTEXT} get podsnapshotpolicies.criu.podmigration.gke.io -A"
echo "If one still shows Ready=False with reason StorageUnwritable after that, restart the engine controller:"
echo "  kubectl --context=${CRIU_KUBE_CONTEXT} -n ${CRIU_NAMESPACE} rollout restart deploy/pod-migrate-psengine"
