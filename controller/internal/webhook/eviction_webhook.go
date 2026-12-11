// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package webhook

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
	"github.com/gke-labs/pod-migration/controller/internal/eligibility"
	"github.com/gke-labs/pod-migration/controller/internal/engine"
	"github.com/gke-labs/pod-migration/controller/internal/metrics"
	"github.com/gke-labs/pod-migration/controller/internal/util"
)

// defaultHandlerBudget bounds Handle when the request carries no "timeout"
// parameter. It fits inside the webhook's timeoutSeconds whether that is 5s or
// 10s.
const defaultHandlerBudget = 4 * time.Second

// admissionTimeoutKey is the context key for the API server's per-call webhook
// timeout.
type admissionTimeoutKey struct{}

// contextWithAdmissionTimeout is the webhook's WithContextFunc. The API server
// appends the time it will wait for this webhook call as the "timeout" query
// parameter (e.g. "?timeout=10s", rounded up to whole seconds); record it so
// Handle can answer before the API server gives up.
func contextWithAdmissionTimeout(ctx context.Context, r *http.Request) context.Context {
	if r == nil || r.URL == nil {
		return ctx
	}
	d, err := time.ParseDuration(r.URL.Query().Get("timeout"))
	if err != nil || d <= 0 {
		return ctx
	}
	return context.WithValue(ctx, admissionTimeoutKey{}, d)
}

// handlerBudget returns how long Handle may spend on API calls: 80% of the API
// server's webhook timeout, keeping the rest as headroom to send the answer.
func handlerBudget(ctx context.Context) time.Duration {
	if d, ok := ctx.Value(admissionTimeoutKey{}).(time.Duration); ok {
		return d - d/5
	}
	return defaultHandlerBudget
}

// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch
// +kubebuilder:rbac:groups=podsnapshot.gke.io,resources=podsnapshotpolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=podsnapshot.gke.io,resources=podsnapshotstorageconfigs,verbs=get;list;watch
// +kubebuilder:rbac:groups=criu.podmigration.gke.io,resources=podsnapshotpolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=criu.podmigration.gke.io,resources=podsnapshotstorageconfigs,verbs=get;list;watch
// EvictionGate handles eviction requests and creates PodMigrationJobs.
type EvictionGate struct {
	Client                  client.Client
	APIReader               client.Reader
	Recorder                record.EventRecorder
	DefaultMigrationTimeout time.Duration
	// Eligibility selects the runtime classes whose pods are migrated. Nil
	// means gVisor only (eligibility.DefaultMigratableRuntimeClasses).
	Eligibility *eligibility.RuntimeClassPolicy
	// Engines provides the snapshot engine for each pod: the one its
	// runtime class routes to, whether that engine can migrate the pod, and
	// its policy for the pod. Optional: nil selects GKE Pod Snapshots, built
	// from Client, for every pod Eligibility allows.
	Engines *engine.Registry
	// VPAUpdaterCallers specifies usernames / service accounts of Vertical Pod
	// Autoscaler updater callers whose eviction requests are allowed directly
	// without creating a PodMigrationJob (#332).
	VPAUpdaterCallers []string
	decoder           admission.Decoder
}

// isVPAUpdaterCaller checks whether the eviction requester is a recognized VPA updater caller.
func (a *EvictionGate) isVPAUpdaterCaller(username string) bool {
	if username == "" || len(a.VPAUpdaterCallers) == 0 {
		return false
	}
	for _, caller := range a.VPAUpdaterCallers {
		if strings.TrimSpace(caller) == username {
			return true
		}
	}
	return false
}

// engineFor returns the snapshot engine for pod, given pm, the active
// PodMigration of its namespace (nil if there's none), and false if no
// engine serves the pod.
func (a *EvictionGate) engineFor(pod *corev1.Pod, pm *pmv1alpha1.PodMigration) (engine.Engine, bool) {
	if a.Engines != nil {
		return a.Engines.ForPod(pod, pm)
	}
	return engine.NewGKEPodSnapshots(a.Client, nil), true
}

// Handle intercepts eviction requests.
func (a *EvictionGate) Handle(ctx context.Context, req admission.Request) admission.Response {
	logger := log.FromContext(ctx).WithValues("pod", req.Name, "namespace", req.Namespace)
	logger.Info("Intercepted eviction request", "subresource", req.SubResource)

	if req.SubResource != "eviction" {
		return admission.Allowed("not an eviction request")
	}

	// Check for dry-run requests
	if req.DryRun != nil && *req.DryRun {
		logger.Info("Dry-run eviction request, bypassing migration side-effects")
		return admission.Allowed("dry-run allowed")
	}

	// Answer before the API server gives up on this call: with failurePolicy
	// Ignore, a timed-out call admits the eviction and an opted-in pod is evicted
	// cold. Our API calls can be slow when API Priority and Fairness queues them
	// behind the very evictions being gated. Once the budget runs out, the
	// migration-path calls below fail and answer 429, so the evictor retries.
	ctx, cancel := context.WithTimeout(ctx, handlerBudget(ctx))
	defer cancel()

	// Fetch the Pod
	pod := &corev1.Pod{}
	// We must query the API server for the Pod because the eviction admission request object
	// only contains the Eviction subresource payload, which does not carry the parent Pod's labels.
	err := a.Client.Get(ctx, types.NamespacedName{Namespace: req.Namespace, Name: req.Name}, pod)
	if err != nil {
		if apierrors.IsNotFound(err) {
			logger.Info("Pod already deleted, allowing eviction")
			return admission.Allowed("pod already deleted")
		}
		// Fail-open on transient errors fetching the pod to avoid blocking non-migrating workloads
		logger.Error(err, "Transient error fetching pod, failing open to protect cluster")
		return admission.Allowed("failing open due to transient error")
	}

	// Check if feature is enabled for this pod
	if !util.IsPodMigrationEnabled(pod) {
		logger.Info("Feature not enabled for pod, allowing eviction")
		metrics.RecordMigrationSkipped("not_opted_in", "none")
		return admission.Allowed("feature not enabled")
	}

	// Only migrate pods whose runtime class the installed snapshot engine supports.
	if !a.Eligibility.Allows(pod.Spec.RuntimeClassName) {
		runtimeClass := eligibility.RuntimeClassLabel(pod.Spec.RuntimeClassName)
		logger.Info("Pod runtime class is not migratable, allowing eviction immediately",
			"runtimeClass", runtimeClass, "migratableRuntimeClasses", a.Eligibility.String())
		metrics.RecordMigrationSkipped("unsupported_runtime", "none")
		return admission.Allowed(fmt.Sprintf("Pod runtime class %s is not migratable (allowed: %s), skipping migration",
			runtimeClass, a.Eligibility.String()))
	}

	engineNameForPod := func() string {
		pm, err := util.ActivePodMigration(ctx, a.Client, pod.Namespace)
		if err == nil && pm != nil {
			if eng, ok := a.engineFor(pod, pm); ok && eng != nil {
				return eng.Name()
			}
		}
		return "none"
	}

	// Check if this pod already had a migration that timed out waiting for PDB
	if util.HasPDBEvictionTimedOut(pod) {
		logger.Info("Prior migration for pod timed out on PDB budget, skipping re-snapshot and allowing eviction", "pod", req.Name)
		metrics.RecordMigrationSkipped("pdb_timed_out", engineNameForPod())
		return admission.Allowed("skipping migration: prior migration timed out on PDB budget")
	}

	// Define migration job name with origin Pod UID to ensure unique, collision-free identity
	jobName := util.FormatPMJName(pod.Name, string(pod.UID))

	// Check if PodMigrationJob already exists
	job := &pmv1alpha1.PodMigrationJob{}
	err = a.Client.Get(ctx, types.NamespacedName{Namespace: req.Namespace, Name: jobName}, job)
	if err != nil && apierrors.IsNotFound(err) && a.APIReader != nil {
		// Cache miss: query the live API server to prevent duplicate PMJ creation across HA replicas
		err = a.APIReader.Get(ctx, types.NamespacedName{Namespace: req.Namespace, Name: jobName}, job)
	}
	var expiredJob *pmv1alpha1.PodMigrationJob
	if err == nil {
		logger.Info("Migration job already exists for current pod instance", "job", jobName, "phase", job.Status.Phase)
		switch {
		case job.Status.Phase == pmv1alpha1.PodMigrationJobPhaseEvicting ||
			job.Status.Phase == pmv1alpha1.PodMigrationJobPhaseSucceeded:
			logger.Info("Migration checkpoint complete, allowing eviction", "job", jobName, "phase", job.Status.Phase)
			return admission.Allowed("migration checkpoint complete")
		case util.FailedOnDisruptionBudget(job):
			// The job waited in Pending for the PodDisruptionBudget until its
			// deadline and checkpointed nothing (#42). The evictor is still asking,
			// so replace the expired job instead of falling back to a cold eviction.
			// It's deleted right before the new job is created, once the checks
			// below have decided to start one.
			expiredJob = job
		case job.Status.Phase == pmv1alpha1.PodMigrationJobPhaseFailed ||
			job.Status.Phase == pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore:
			logger.Info("Migration job concluded without restore, allowing eviction (fail-open)", "job", jobName, "phase", job.Status.Phase)
			return admission.Allowed("migration concluded without restore, falling back to cold eviction")
		case util.WaitingForDisruptionBudget(job):
			return denied429("migration job waiting for the PodDisruptionBudget to allow a disruption; nothing has been checkpointed")
		default:
			return denied429(fmt.Sprintf("migration job in progress: status %s", job.Status.Phase))
		}
	}

	if err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "Failed to get PodMigrationJob")
		return denied429("transient error reading migration job status, retrying")
	}

	// A replacement that its own migration is still restoring isn't migrated
	// again until that migration concludes (#162). A second checkpoint would
	// stop and restart it mid-restore, and the first job would then read the
	// restart's cold-start event as its own and report a warm restore as a
	// cold start. The wait is bounded: the first job concludes when the pod is
	// Ready, on a restore crash, or at its 5-minute restore ceiling.
	//
	// Exception: when a same-name replacement (e.g. a StatefulSet ordinal like
	// pm-redis-0) replaces its evicted origin pod inside kubectl drain's 5s 429
	// retry sleep, the origin node's drain retries POST /pods/<name>/eviction by
	// name without a UID precondition and hits the new replacement pod. Answering
	// 429 to that stale origin-node drain keeps kubectl drain looping until
	// Restoring finishes and then spawns a second migration on the healthy
	// destination node (infinite ping-pong). Answering 404 NotFound when the
	// origin node is still cordoned and the replacement pod is not on a cordoned
	// node lets kubectl drain see that the origin pod is gone without deleting
	// the replacement pod.
	restoringJob, staleOriginDrain, err := a.checkAssignedMigrationJob(ctx, pod)
	if err != nil {
		logger.Error(err, "Failed to read the migration job that restored this pod")
		return denied429("transient error reading the migration job that restored this pod, retrying")
	}
	if staleOriginDrain {
		logger.Info("Rejecting stale origin-node drain eviction targeting same-name replacement pod with 404 NotFound",
			"pod", pod.Name, "replacementUID", pod.UID, "job", restoringJob)
		return denied404(fmt.Sprintf("origin pod %s was already evicted by migration job %s and replaced by pod UID %s",
			pod.Name, restoringJob, pod.UID))
	}
	if restoringJob != "" {
		logger.Info("Pod is still being restored by its own migration job; not migrating it again yet", "job", restoringJob)
		return denied429(fmt.Sprintf("pod is still being restored by migration job %s; retrying after that job concludes", restoringJob))
	}

	// Do not start a new migration job for a pod whose declared readiness gates
	// are not satisfied (e.g. an external controller is checkpointing/pausing it
	// or the pod has not finished warming up). Checked after the existing-PMJ
	// lookup so an already-running migration is never interrupted.
	if !util.AreReadinessGatesSatisfied(pod) {
		logger.Info("Pod readiness gates are not satisfied, skipping migration and allowing eviction", "pod", req.Name)
		metrics.RecordMigrationSkipped("readiness_gates_unsatisfied", engineNameForPod())
		return admission.Allowed("skipping migration: pod readiness gates not satisfied")
	}

	// Pick the snapshot engine for the pod: the one its runtime class routes
	// to, through the namespace's PodMigration or the controller's routes.
	// This comes after the job checks above, which answer for a job in
	// flight whatever the routes say now.
	pm, err := util.ActivePodMigration(ctx, a.Client, pod.Namespace)
	if err != nil {
		logger.Error(err, "Failed to look up the namespace's PodMigration")
		return denied429("transient error reading the namespace's PodMigration, retrying")
	}
	eng, ok := a.engineFor(pod, pm)
	if !ok {
		runtimeClass := eligibility.RuntimeClassLabel(pod.Spec.RuntimeClassName)
		logger.Info("No snapshot engine serves the pod's runtime class, allowing eviction immediately", "runtimeClass", runtimeClass)
		metrics.RecordMigrationSkipped("unsupported_runtime", "none")
		return admission.Allowed(fmt.Sprintf("No snapshot engine serves runtime class %s, skipping migration", runtimeClass))
	}

	// Allow evictions from VPA updater callers to proceed cold without creating a
	// PodMigrationJob (#332), UNLESS the pod is on GKE Pod Snapshots and has an
	// infeasible in-place upsize that can be relocated warm to a larger node (#349).
	// Placed after the existing-job and restoring-job checks so a VPA eviction cannot
	// cut into an active migration or gate a replacement mid-flight.
	isVPAResizeMigration := false
	if a.isVPAUpdaterCaller(req.UserInfo.Username) {
		_, isGKE := eng.(*engine.GKEPodSnapshots)
		if isGKE && hasInfeasibleUpsize(pod) {
			logger.Info("Eviction requested by VPA updater with infeasible upsize on GKE Pod Snapshots; allowing live migration to larger node",
				"caller", req.UserInfo.Username, "pod", req.Name)
			isVPAResizeMigration = true
		} else {
			logger.Info("Eviction requested by VPA updater caller, allowing eviction cold without live migration",
				"caller", req.UserInfo.Username, "pod", req.Name)
			metrics.RecordMigrationSkipped("vpa_resize_eviction", engineNameForPod())
			if a.Recorder != nil {
				a.Recorder.Eventf(pod, corev1.EventTypeWarning, "MigrationSkippedVPAResize",
					"Eviction requested by VPA updater caller %s; allowing cold eviction with new resource sizes", req.UserInfo.Username)
			}
			return admission.Allowed("skipping migration: eviction requested by VPA updater")
		}
	}
	var sourceNode *corev1.Node
	if _, isGKE := eng.(*engine.GKEPodSnapshots); !isGKE && pod.Spec.NodeName != "" {
		n := &corev1.Node{}
		if err := a.Client.Get(ctx, types.NamespacedName{Name: pod.Spec.NodeName}, n); err == nil {
			sourceNode = n
		} else if !apierrors.IsNotFound(err) {
			logger.Error(err, "Failed to read the pod's source node", "node", pod.Spec.NodeName)
			return denied429("transient error reading the pod's source node, retrying")
		}
	}
	if verdict := eng.Eligible(pod, sourceNode); !verdict.OK {
		logger.Info("Snapshot engine can't migrate the pod, allowing eviction immediately",
			"engine", eng.Name(), "runtimeClass", eligibility.RuntimeClassLabel(pod.Spec.RuntimeClassName), "reason", verdict.Reason)
		if a.Recorder != nil {
			a.Recorder.Eventf(pod, corev1.EventTypeWarning, "MigrationSkippedIneligible",
				"Snapshot engine %s can't migrate the pod: %s; allowing cold eviction", eng.Name(), verdict.Reason)
		}
		metrics.RecordMigrationSkipped(engine.ClassifyEligibilityVerdict(verdict), eng.Name())
		return admission.Allowed(verdict.Reason)
	}
	if ok, reason := engine.AllowsFencing(pod, eng); !ok {
		logger.Info("Snapshot engine does not fence the source pod and pod has not opted in, allowing eviction immediately",
			"engine", eng.Name(), "reason", reason)
		if a.Recorder != nil {
			a.Recorder.Eventf(pod, corev1.EventTypeWarning, "MigrationSkippedUnfencedEngine", "%s; allowing cold eviction", reason)
		}
		metrics.RecordMigrationSkipped("unfenced_engine", eng.Name())
		return admission.Allowed(fmt.Sprintf("skipping migration: %s", reason))
	}

	// Resolve parent owner details
	parentName, parentKind, parentUID, err := util.ResolveParentWorkload(ctx, a.apiReader(), pod)
	if err != nil && !apierrors.IsNotFound(err) {
		if apierrors.IsForbidden(err) || meta.IsNoMatchError(err) || runtime.IsNotRegisteredError(err) {
			ctrlRef := metav1.GetControllerOf(pod)
			ownerKind, ownerName := "unknown", "unknown"
			if ctrlRef != nil {
				ownerKind, ownerName = ctrlRef.Kind, ctrlRef.Name
			}
			logger.Info("Pod owner cannot be read due to RBAC or missing CRD, skipping migration and allowing eviction",
				"pod", pod.Name, "ownerKind", ownerKind, "ownerName", ownerName, "error", err)
			if a.Recorder != nil {
				a.Recorder.Eventf(pod, corev1.EventTypeWarning, "MigrationSkippedOwnerUnreadable",
					"Pod is owned by %s/%s but owner cannot be read (%v); allowing cold eviction", ownerKind, ownerName, err)
			}
			metrics.RecordMigrationSkipped("owner_unreadable", eng.Name())
			return admission.Allowed(fmt.Sprintf("skipping migration: pod owner %s/%s cannot be read", ownerKind, ownerName))
		}
		logger.Error(err, "Failed to resolve parent workload")
		return denied429("transient error resolving parent workload, retrying")
	}

	// For operator-owned pods, verify replica identity key and refuse when ambiguous.
	if !util.IsBuiltInWorkloadKind(parentKind) {
		replicaKey, hasKey := util.ResolveOperatorReplicaKey(pod, parentKind)
		if !hasKey || replicaKey == "" {
			logger.Info("Operator-owned pod has no resolvable replica identity key, skipping migration and allowing eviction",
				"pod", pod.Name, "parentKind", parentKind, "parentName", parentName)
			if a.Recorder != nil {
				a.Recorder.Eventf(pod, corev1.EventTypeWarning, "MigrationSkippedNoReplicaKey",
					"Pod is owned by operator %s/%s but has no resolvable replica identity key; allowing cold eviction", parentKind, parentName)
			}
			metrics.RecordMigrationSkipped("no_replica_key", eng.Name())
			return admission.Allowed("skipping migration: operator-owned pod has no resolvable replica identity key")
		}

		ambiguousSibling, siblingName, err := util.HasAmbiguousOperatorSibling(ctx, a.Client, pod.Namespace, parentName, parentKind, parentUID, replicaKey, string(pod.UID), pod.Name)
		if err != nil {
			logger.Error(err, "Failed to check sibling pods for replica key ambiguity")
			return denied429("transient error checking replica key ambiguity, retrying")
		}
		if ambiguousSibling {
			logger.Info("Operator-owned pod replica identity is ambiguous (shared with sibling pod), skipping migration and allowing eviction",
				"pod", pod.Name, "replicaKey", replicaKey, "siblingPod", siblingName)
			if a.Recorder != nil {
				a.Recorder.Eventf(pod, corev1.EventTypeWarning, "MigrationSkippedAmbiguousReplicaKey",
					"Operator-owned pod replica identity %q is shared with sibling pod %s; refusing migration and allowing cold eviction", replicaKey, siblingName)
			}
			metrics.RecordMigrationSkipped("ambiguous_replica_key", eng.Name())
			return admission.Allowed(fmt.Sprintf("skipping migration: operator-owned pod replica identity %q is ambiguous (shared with sibling pod %s)", replicaKey, siblingName))
		}

		ambiguousPMJ, existingPMJName, err := util.HasActivePMJWithReplicaKey(ctx, a.Client, pod.Namespace, parentName, parentKind, replicaKey, jobName)
		if err != nil {
			logger.Error(err, "Failed to check existing PMJs for replica key ambiguity")
			return denied429("transient error checking PMJ replica key ambiguity, retrying")
		}
		if ambiguousPMJ {
			logger.Info("Operator-owned pod replica identity is ambiguous (in-flight PMJ already exists), skipping migration and allowing eviction",
				"pod", pod.Name, "replicaKey", replicaKey, "existingPMJ", existingPMJName)
			if a.Recorder != nil {
				a.Recorder.Eventf(pod, corev1.EventTypeWarning, "MigrationSkippedAmbiguousReplicaKey",
					"Operator-owned pod replica identity %q is already in-flight under migration job %s; refusing migration and allowing cold eviction", replicaKey, existingPMJName)
			}
			metrics.RecordMigrationSkipped("ambiguous_replica_key", eng.Name())
			return admission.Allowed(fmt.Sprintf("skipping migration: operator-owned pod replica identity %q already in flight on job %s", replicaKey, existingPMJName))
		}
	}

	// 1. Find the engine's policy for the pod. For GKE Pod Snapshots, that's
	// the newest Ready, manual PodSnapshotPolicy that selects the pod, if its
	// postCheckpoint is stop.
	policy, err := eng.ResolvePolicy(ctx, pod)
	if err != nil {
		logger.Error(err, "Failed to resolve matching PodSnapshotPolicy")
		return denied429("transient error resolving snapshot policy, retrying")
	}

	if policy == nil {
		logger.Info("No matching ready manual+stop policy found, skipping migration and allowing eviction", "pod", req.Name)
		if a.Recorder != nil {
			a.Recorder.Event(pod, corev1.EventTypeWarning, "MigrationSkippedNoPolicy",
				"Pod is opted into live migration, but no matching Ready manual+stop PodSnapshotPolicy was found; allowing cold eviction")
		}
		metrics.RecordMigrationSkipped("no_ready_policy", eng.Name())
		return admission.Allowed("skipping migration: no valid manual+stop policy found")
	}

	// A pod without a resolved parent workload (a bare pod, or an orphaned pod
	// whose controller is gone, UID-mismatched, invalid, or no longer selects
	// it) has nothing to recreate it, so starting a migration evicts it for
	// good. Do that only when its node is cordoned or being drained, so the pod
	// is leaving the node anyway. On any other node, let the eviction go ahead
	// without a migration.
	if parentKind == "" {
		draining, err := a.nodeIsDraining(ctx, pod.Spec.NodeName)
		if err != nil {
			logger.Error(err, "Failed to read the pod's node", "node", pod.Spec.NodeName)
			return denied429("transient error reading the pod's node, retrying")
		}
		if !draining {
			logger.Info("Pod has no controller and its node is not cordoned or draining, allowing eviction without a migration", "node", pod.Spec.NodeName)
			metrics.RecordMigrationSkipped("bare_pod_not_draining", eng.Name())
			return admission.Allowed("skipping migration: pod has no controller and its node is not cordoned or draining")
		}
	}

	if expiredJob != nil {
		uid := expiredJob.UID
		if delErr := a.Client.Delete(ctx, expiredJob, client.Preconditions{UID: &uid}); delErr != nil && !apierrors.IsNotFound(delErr) {
			logger.Error(delErr, "Failed to delete a job that timed out waiting for the disruption budget", "job", jobName)
			return denied429("replacing a migration job that timed out waiting for the PodDisruptionBudget, retrying")
		}
		logger.Info("Replacing a job that timed out waiting for the disruption budget", "job", jobName)
	}

	// Create new PodMigrationJob
	logger.Info("Creating PodMigrationJob", "job", jobName)
	jobLabels, jobAnnotations := util.BuildPMJLabelsAndAnnotationsForPolicy(
		pod, parentName, parentKind, parentUID, policy.Name, a.DefaultMigrationTimeout, util.TriggerSourceEviction,
	)
	if jobAnnotations == nil {
		jobAnnotations = make(map[string]string)
	}
	// The engine picked for the pod serves the job to the end (#80).
	jobAnnotations[engine.AnnotationEngine] = eng.Name()

	newJob := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:        jobName,
			Namespace:   req.Namespace,
			Labels:      jobLabels,
			Annotations: jobAnnotations,
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef: corev1.LocalObjectReference{
				Name: req.Name,
			},
			// Set TargetPodUID
			TargetPodUID: string(pod.UID),
		},
	}

	err = a.Client.Create(ctx, newJob)
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			logger.Info("Migration job already exists (create race), retrying")
			return denied429("migration job already exists, retrying")
		}
		logger.Error(err, "Failed to create PodMigrationJob due to transient error")
		return denied429("failed to create migration job, retrying")
	}

	if isVPAResizeMigration {
		metrics.RecordVPAResizeTriggered()
		if a.Recorder != nil {
			a.Recorder.Eventf(pod, corev1.EventTypeNormal, "MigrationInitiatedVPAResize",
				"Eviction requested by VPA updater caller %s with infeasible in-place upsize; initiating warm live migration to a larger node", req.UserInfo.Username)
		}
	}

	if expiredJob != nil && a.Recorder != nil {
		a.Recorder.Event(pod, corev1.EventTypeNormal, "MigrationRestartedAfterBudgetWait",
			"The previous migration job timed out waiting for the PodDisruptionBudget without a checkpoint; started a new one")
	}
	return denied429("migration job spawned")
}

// taintToBeDeletedByClusterAutoscaler is the taint the cluster autoscaler puts
// on a node it is about to remove. It then evicts the node's pods without
// cordoning the node.
const taintToBeDeletedByClusterAutoscaler = "ToBeDeletedByClusterAutoscaler"

// nodeIsDraining reports whether the node named nodeName is cordoned or the
// cluster autoscaler is draining it. A pod on no node, or on a node that is
// gone, isn't on a draining node.
func (a *EvictionGate) nodeIsDraining(ctx context.Context, nodeName string) (bool, error) {
	if nodeName == "" {
		return false, nil
	}
	key := types.NamespacedName{Name: nodeName}
	cached := &corev1.Node{}
	err := a.Client.Get(ctx, key, cached)
	if err != nil && !apierrors.IsNotFound(err) {
		return false, err
	}
	if err == nil && isDraining(cached) {
		return true, nil
	}
	// A drain cordons the node just before it asks for the evictions, so the
	// cache may not have the cordon yet. Ask the API server before the pod is
	// evicted without a migration.
	if a.APIReader == nil {
		return false, nil
	}
	live := &corev1.Node{}
	if err := a.APIReader.Get(ctx, key, live); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	return isDraining(live), nil
}

// isDraining reports whether node is cordoned or tainted for removal by the
// cluster autoscaler.
func isDraining(node *corev1.Node) bool {
	if node.Spec.Unschedulable {
		return true
	}
	for _, taint := range node.Spec.Taints {
		if taint.Key == taintToBeDeletedByClusterAutoscaler {
			return true
		}
	}
	return false
}

const staleOriginDrainPostCompletionWindow = 15 * time.Second

// checkAssignedMigrationJob inspects the PodMigrationJob named in pod's
// assigned-pmj annotation (set by the replacement webhook).
//
// It returns:
//   - restoringJob: the job's name when that job is still restoring pod (#162)
//   - staleOriginDrain: true when pod is a same-name replacement (e.g. a
//     StatefulSet pod) whose origin node is still cordoned while pod itself is
//     either unscheduled or running on an uncordoned node, indicating a stale
//     by-name retry from kubectl drain on the origin node.
func (a *EvictionGate) checkAssignedMigrationJob(ctx context.Context, pod *corev1.Pod) (string, bool, error) {
	name := pod.Annotations[util.AnnotationAssignedPMJ]
	if name == "" {
		return "", false, nil
	}
	key := types.NamespacedName{Namespace: pod.Namespace, Name: name}
	job := &pmv1alpha1.PodMigrationJob{}
	err := a.Client.Get(ctx, key, job)
	if apierrors.IsNotFound(err) && a.APIReader != nil {
		err = a.APIReader.Get(ctx, key, job)
	}
	if apierrors.IsNotFound(err) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	if job.Status.RestoredPodUID != "" && job.Status.RestoredPodUID != string(pod.UID) {
		return "", false, nil
	}

	inFlight := false
	switch job.Status.Phase {
	case pmv1alpha1.PodMigrationJobPhaseSnapshotting, pmv1alpha1.PodMigrationJobPhaseEvicting, pmv1alpha1.PodMigrationJobPhaseRestoring:
		inFlight = true
	}

	recentCompletion := job.Status.Phase == pmv1alpha1.PodMigrationJobPhaseSucceeded &&
		job.Status.CompletionTime != nil &&
		time.Since(job.Status.CompletionTime.Time) <= staleOriginDrainPostCompletionWindow

	if (inFlight || recentCompletion) && a.isStaleOriginDrainRetry(ctx, pod, job) {
		return job.Name, true, nil
	}
	if inFlight {
		return job.Name, false, nil
	}
	return "", false, nil
}

// isStaleOriginDrainRetry reports whether an eviction targeting pod is a stale
// by-name retry from draining job's origin node after the origin pod was
// already evicted and replaced under the same name.
func (a *EvictionGate) isStaleOriginDrainRetry(ctx context.Context, pod *corev1.Pod, job *pmv1alpha1.PodMigrationJob) bool {
	if job.Spec.PodRef.Name != pod.Name || job.Spec.TargetPodUID == string(pod.UID) {
		return false
	}
	originNodeName := job.Status.OriginNodeName
	if originNodeName == "" || pod.Spec.NodeName == originNodeName {
		return false
	}
	// If the replacement pod is already scheduled onto a destination node that
	// is itself cordoned (e.g. the next node in a rolling upgrade), this is a
	// genuine drain of the destination node rather than a stale origin retry.
	if pod.Spec.NodeName != "" {
		targetNode := &corev1.Node{}
		if err := a.Client.Get(ctx, types.NamespacedName{Name: pod.Spec.NodeName}, targetNode); err != nil {
			return false
		}
		if targetNode.Spec.Unschedulable {
			return false
		}
	}
	originNode := &corev1.Node{}
	if err := a.Client.Get(ctx, types.NamespacedName{Name: originNodeName}, originNode); err != nil {
		return false
	}
	return originNode.Spec.Unschedulable
}

func denied404(msg string) admission.Response {
	return admission.Response{
		AdmissionResponse: admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Status:  metav1.StatusFailure,
				Reason:  metav1.StatusReasonNotFound,
				Code:    http.StatusNotFound,
				Message: msg,
			},
		},
	}
}

func denied429(msg string) admission.Response {
	return admission.Response{
		AdmissionResponse: admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Code:    http.StatusTooManyRequests,
				Message: msg,
			},
		},
	}
}

func (a *EvictionGate) apiReader() client.Reader {
	if a.APIReader != nil {
		return a.APIReader
	}
	return a.Client
}

// InjectDecoder injects the decoder.
func (a *EvictionGate) InjectDecoder(d admission.Decoder) error {
	a.decoder = d
	return nil
}

// hasInfeasibleUpsize reports whether pod has an Infeasible in-place resize
// where the requested spec is strictly larger than current status allocations (#349).
// Deferred resizes are excluded so the pod does not sit fenced waiting on a resize
// that may never land on the capacity-constrained node.
func hasInfeasibleUpsize(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}

	// 1. Invariant: no container or init container may specify resizePolicy: RestartContainer for CPU/Memory.
	for _, c := range pod.Spec.Containers {
		for _, pol := range c.ResizePolicy {
			if pol.RestartPolicy == corev1.RestartContainer {
				return false
			}
		}
	}
	for _, c := range pod.Spec.InitContainers {
		for _, pol := range c.ResizePolicy {
			if pol.RestartPolicy == corev1.RestartContainer {
				return false
			}
		}
	}

	// 2. Check for Infeasible status/condition only (#349).
	isInfeasible := false
	if pod.Status.Resize == corev1.PodResizeStatusInfeasible {
		isInfeasible = true
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodResizePending && cond.Status == corev1.ConditionTrue {
			if cond.Reason == "Infeasible" {
				isInfeasible = true
			}
		}
	}
	if !isInfeasible {
		return false
	}

	// 3. Verify that spec is an upsize compared to status allocations (no downscales).
	statusByName := make(map[string]corev1.ContainerStatus, len(pod.Status.ContainerStatuses)+len(pod.Status.InitContainerStatuses))
	for _, cs := range pod.Status.ContainerStatuses {
		statusByName[cs.Name] = cs
	}
	for _, cs := range pod.Status.InitContainerStatuses {
		statusByName[cs.Name] = cs
	}

	hasGrowth := false

	checkSpecVsStatus := func(c corev1.Container) bool {
		cs, ok := statusByName[c.Name]
		if !ok || cs.Resources == nil {
			return true
		}
		for _, res := range []corev1.ResourceName{corev1.ResourceMemory, corev1.ResourceCPU} {
			curLim, hasCurLim := cs.Resources.Limits[res]
			specLim, hasSpecLim := c.Resources.Limits[res]
			curHasLim := hasCurLim && !curLim.IsZero()
			specHasLim := hasSpecLim && !specLim.IsZero()

			if curHasLim {
				if !specHasLim || specLim.Cmp(curLim) < 0 {
					return false // limit removed or shrank
				}
				if specLim.Cmp(curLim) > 0 {
					hasGrowth = true
				}
			} else {
				// Current status had no limit (unlimited). Introducing a limit fails closed (#349).
				if specHasLim {
					return false
				}
			}

			curReq, hasCurReq := cs.Resources.Requests[res]
			specReq, hasSpecReq := c.Resources.Requests[res]
			curHasReq := hasCurReq && !curReq.IsZero()
			specHasReq := hasSpecReq && !specReq.IsZero()

			if curHasReq {
				if specHasLim && specLim.Cmp(curReq) < 0 {
					return false
				}
				if !specHasReq || specReq.Cmp(curReq) < 0 {
					return false // request shrank
				}
				if specReq.Cmp(curReq) > 0 {
					hasGrowth = true
				}
			} else {
				if specHasReq {
					hasGrowth = true
				}
			}
		}
		return true
	}

	for _, c := range pod.Spec.Containers {
		if !checkSpecVsStatus(c) {
			return false
		}
	}
	for _, c := range pod.Spec.InitContainers {
		if !checkSpecVsStatus(c) {
			return false
		}
	}

	return hasGrowth
}

// EvictionPath is the path of the eviction webhook on the webhook server.
const EvictionPath = "/validate-v1-pod-eviction"

// SetupEvictionWebhookWithManager registers the webhook on the manager.
// runtimeClasses selects which pods are migrated; nil means gVisor only.
// engines provides the snapshot engine for each pod; nil means GKE Pod
// Snapshots for every pod runtimeClasses allows.
func SetupEvictionWebhookWithManager(mgr ctrl.Manager, apiReader client.Reader, defaultTimeout time.Duration, runtimeClasses *eligibility.RuntimeClassPolicy, engines *engine.Registry, vpaUpdaterCallers ...[]string) error {
	var callers []string
	if len(vpaUpdaterCallers) > 0 {
		callers = vpaUpdaterCallers[0]
	}
	dec := admission.NewDecoder(mgr.GetScheme())
	mgr.GetWebhookServer().Register(
		EvictionPath,
		newEvictionWebhook(&EvictionGate{
			Client:                  mgr.GetClient(),
			APIReader:               apiReader,
			Recorder:                mgr.GetEventRecorderFor("pod-migration-controller"),
			DefaultMigrationTimeout: defaultTimeout,
			Eligibility:             runtimeClasses,
			Engines:                 engines,
			VPAUpdaterCallers:       callers,
			decoder:                 dec,
		}),
	)
	return nil
}

// newEvictionWebhook wraps the EvictionGate in the admission.Webhook served at
// /validate-v1-pod-eviction.
func newEvictionWebhook(gate *EvictionGate) *admission.Webhook {
	return &admission.Webhook{
		Handler:         gate,
		WithContextFunc: contextWithAdmissionTimeout,
	}
}
