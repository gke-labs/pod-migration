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

package controller

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
	"github.com/gke-labs/pod-migration/controller/internal/engine"
	"github.com/gke-labs/pod-migration/controller/internal/invariants"
	"github.com/gke-labs/pod-migration/controller/internal/metrics"
	"github.com/gke-labs/pod-migration/controller/internal/restore"
	"github.com/gke-labs/pod-migration/controller/internal/snapshot"
	"github.com/gke-labs/pod-migration/controller/internal/util"
)

// fallbackEventCheckInterval throttles the restore-verdict probe for
// not-yet-Ready replacement pods (GKE Pod Snapshots answers it with an
// uncached Events API list): often enough to surface a crashlooping
// cold-start fallback promptly, coarse enough that a large drain does not
// spend the QPS budget on event LISTs.
const fallbackEventCheckInterval = 30 * time.Second

// Condition types and reasons for the restore-crash cold-start fallback.
const (
	// ConditionRestoreCrashed distinguishes a PMJ that we failed *and acted on*
	// (the replacement pod was deleted so its controller recreates it cold)
	// from every other route to Phase=Failed.  It is deliberately not
	// SucceededWithoutRestore: that phase means "the same pod came up without
	// the snapshot", which we can assert for a native GKE fallback but not
	// here — we destroy the pod and never observe its successor.
	ConditionRestoreCrashed = "RestoreCrashed"
	// ReasonRestoreCrashFallback marks the condition set when a recognised
	// restore-failure signature triggered the destructive fallback.
	ReasonRestoreCrashFallback = "RestoreCrashFallback"

	// ConditionUnrecognizedRestoreCrash records a StartError/128 crash whose
	// message matched no known signature.  It doubles as the once-only guard
	// for the corresponding Warning event: the event is emitted only on the
	// reconcile that actually transitions the condition.
	ConditionUnrecognizedRestoreCrash = "UnrecognizedRestoreCrash"
	// ReasonUnrecognizedRestoreCrash is the reason paired with
	// ConditionUnrecognizedRestoreCrash.
	ReasonUnrecognizedRestoreCrash = "UnrecognizedRestoreCrash"
)

// postCheckpointEvictionGracePeriodSeconds is the grace period the controller
// requests when it evicts the origin pod after its snapshot is durable, or
// shortens the termination of an origin pod that an external evictor already
// started deleting. By then the authoritative workload state lives in the
// snapshot and the checkpointed sandbox has stopped. What the kubelet restarted
// in the origin pod (restartPolicy: Always) isn't inert: it runs the workload
// from scratch, without that state. The fence keeps it out of its Services'
// endpoints (#131), but not its outbound work or its writes to volumes, so the
// sooner it's gone the better. Its full terminationGracePeriodSeconds would
// also delay Restoring, which waits for the origin pod to be gone. 1s keeps the
// deletion graceful; 0 would force-delete the API object before kubelet
// confirms the sandbox is gone.
const postCheckpointEvictionGracePeriodSeconds int64 = 1

// newPostCheckpointEviction builds the PDB-safe eviction for a checkpointed origin pod.
func newPostCheckpointEviction(pod *corev1.Pod) *policyv1.Eviction {
	gracePeriod := postCheckpointEvictionGracePeriodSeconds
	return &policyv1.Eviction{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pod.Name,
			Namespace: pod.Namespace,
		},
		DeleteOptions: &metav1.DeleteOptions{
			GracePeriodSeconds: &gracePeriod,
		},
	}
}

// removeCheckpointedSource asks the API server to remove the checkpointed
// origin pod with postCheckpointEvictionGracePeriodSeconds. A Spot
// preemption job deletes it directly (#305): preemption is an involuntary
// disruption, as for the skipped budget check in Pending, and an admission
// webhook or policy on pods/eviction, such as a disruption window, would deny
// the eviction even after node shutdown terminated the pod, leaving the job to
// wait out its short deadline and cold-start. The UID precondition keeps the
// delete from removing a pod that reused the name since pod was read, such as
// a StatefulSet replacement; the API server answers that with a Conflict.
// Every other job uses the eviction subresource, which honors budgets and
// admission on evictions.
func (r *PodMigrationJobReconciler) removeCheckpointedSource(ctx context.Context, job *pmv1alpha1.PodMigrationJob, pod *corev1.Pod) error {
	if isSpotPreemptionJob(job) {
		uid := pod.UID
		return r.Delete(ctx, pod,
			client.GracePeriodSeconds(postCheckpointEvictionGracePeriodSeconds),
			client.Preconditions{UID: &uid})
	}
	return r.SubResource("eviction").Create(ctx, pod, newPostCheckpointEviction(pod))
}

// PodMigrationJobReconciler reconciles a PodMigrationJob object.
type PodMigrationJobReconciler struct {
	client.Client
	APIReader        client.Reader
	Scheme           *runtime.Scheme
	SnapshotProvider snapshot.Provider
	// Recorder emits Warning events for restore crashes we recognise as
	// start failures but cannot attribute to a known signature.  Optional:
	// nil disables event emission (used by unit tests that don't assert on
	// events).
	Recorder record.EventRecorder

	// InvariantEngine evaluates stateless correctness invariants (I1-I12) at the
	// end of each reconcile step from the informer cache (see invariantReader).
	// Optional: nil skips evaluation.
	InvariantEngine *invariants.Engine

	// RestoreEngines classifies restore failures.  Optional: nil selects the
	// default engine set.  Overridden in tests.
	RestoreEngines []restore.Engine

	// Engines provides the snapshot engine that serves each job: its
	// snapshot provider and its restore-failure classifiers. Optional: nil
	// selects GKE Pod Snapshots, built from Client and Scheme. The
	// SnapshotProvider and RestoreEngines overrides take priority.
	Engines *engine.Registry

	// BudgetChecker checks the source's disruption budget before the
	// checkpoint (#42). Optional: nil skips the check (unit tests whose fake
	// client would treat the dry-run eviction as a real one).
	BudgetChecker DisruptionBudgetChecker

	// DefaultMigrationTimeout specifies the baseline timeout for active migrations.
	// Defaults to util.DefaultMigrationTimeout (10 minutes) if unset or <= 0.
	DefaultMigrationTimeout time.Duration

	// FencePreCheckpointCap bounds how long a fenced source waits for its
	// checkpoint trigger while creating it fails with retryable errors (#131).
	// Defaults to DefaultFencePreCheckpointCap if unset or <= 0.
	FencePreCheckpointCap time.Duration

	// FenceLateStopWatch is how long the controller watches a source that a
	// failed migration returned to service, to fence and evict it again if it
	// stops anyway (#131). Defaults to DefaultFenceLateStopWatch if unset or
	// <= 0.
	FenceLateStopWatch time.Duration

	// SnapshotRetention is how long a job that concluded Succeeded or Failed
	// keeps its PodSnapshot before the controller deletes it, which tells the
	// engine to delete the archive (C9, #107). Zero deletes it right away.
	// At most MaxSnapshotRetention.
	SnapshotRetention time.Duration

	// FenceDeleteUnwedgeTimeout is how long the controller waits for a deleting
	// job to settle its source fence before stripping the finalizer to unwedge
	// deletion (#167). Defaults to DefaultFenceDeleteUnwedgeTimeout if unset or <= 0.
	FenceDeleteUnwedgeTimeout time.Duration

	// RestoreStabilizationWindow is how long a replacement must stay Ready
	// without a container restart before a restore that the engine only
	// inferred is accepted (C6, #79). Zero accepts it as soon as the
	// replacement is Ready. A restore the engine confirms doesn't wait.
	RestoreStabilizationWindow time.Duration

	// RestorePlacementDeadline is how long a replacement that the pod gate
	// released with the restore's node constraints may stay unschedulable
	// (C8, #14). Then, if its ReplicaSet or StatefulSet would recreate it
	// and a node without the constraints could take it, the job concludes
	// SucceededWithoutRestore with reason PlacementTimeout, and the pod is
	// deleted for that owner to recreate. At the restore ceiling, it's
	// deleted even without such a node.
	// Defaults to DefaultRestorePlacementDeadline if unset or <= 0.
	RestorePlacementDeadline time.Duration

	// fallbackEventChecks records the last fallback-event probe per PMJ
	// (namespace/name -> time.Time).  In-memory only; a restart just means
	// one extra probe per in-flight migration.
	fallbackEventChecks sync.Map

	// invariantReader serves the PodSnapshotManualTrigger and PodSnapshot
	// reads of invariant evaluation from the informer cache (#199), for the
	// kinds in invariantCachedGVKs. SetupWithManager sets both: the manager's
	// cache, and the kinds it watches, whose informers are already running.
	// The manager's client reads unstructured objects from the API server, so
	// without this every evaluation would make live reads. nil (unit tests
	// that build the reconciler directly) reads through Client.
	invariantReader     client.Reader
	invariantCachedGVKs map[schema.GroupVersionKind]bool

	// statsStripedMu serializes statistics updates across namespaces using a fixed-size
	// striped mutex pool to prevent concurrent workers from colliding on singleton
	// PodMigration status without leaking memory on ephemeral namespaces.
	statsStripedMu [64]sync.Mutex
}

func (r *PodMigrationJobReconciler) getNamespaceStatsLock(ns string) *sync.Mutex {
	h := fnv.New32a()
	_, _ = h.Write([]byte(ns))
	idx := h.Sum32() % 64
	return &r.statsStripedMu[idx]
}

func (r *PodMigrationJobReconciler) getMigrationTimeout(job *pmv1alpha1.PodMigrationJob) time.Duration {
	base := r.DefaultMigrationTimeout
	if base <= 0 {
		base = util.DefaultMigrationTimeout
	}
	var annotated string
	if job.Annotations != nil {
		annotated = job.Annotations[util.AnnotationMigrationTimeout]
	}
	return util.CalculateMigrationTimeout(annotated, 0, base)
}

// migrationDeadlineAnchor returns the time the job's migration deadline, and
// its MaxMigrationTimeout hard cap, run from: the job's creation while it is
// Pending, and the start of Snapshotting once it has left Pending. A job can
// wait in Pending for the disruption budget for most of its timeout (#42), and
// that wait mustn't use up the time of the migration that follows.
func migrationDeadlineAnchor(job *pmv1alpha1.PodMigrationJob) time.Time {
	if job.Status.SnapshottingStartTime != nil && !job.Status.SnapshottingStartTime.IsZero() {
		return job.Status.SnapshottingStartTime.Time
	}
	return job.CreationTimestamp.Time
}

// calculateDeadline computes the timestamp at which the reconciler will time out
// the job's current phase:
// - Pending: CreationTimestamp + effective timeout (capped by MaxMigrationTimeout)
// - Snapshotting: SnapshottingStartTime + MaxMigrationTimeout (the upper bound while progressing)
// - Evicting: EvictingStartTime + effective timeout (capped by MaxMigrationTimeout from SnapshottingStartTime)
// - Restoring: RestoringStartTime + restoreCeiling()
// - Terminal (Succeeded/Failed): preserves the historical deadline, or nil if none was recorded
func (r *PodMigrationJobReconciler) calculateDeadline(job *pmv1alpha1.PodMigrationJob) *metav1.Time {
	if job == nil {
		return nil
	}
	if invariants.IsTerminalPhase(job.Status.Phase) {
		return job.Status.Deadline
	}
	timeout := r.getMigrationTimeout(job)
	anchor := migrationDeadlineAnchor(job)
	hardCap := anchor.Add(util.MaxMigrationTimeout)

	var phaseDeadline time.Time
	switch job.Status.Phase {
	case pmv1alpha1.PodMigrationJobPhaseRestoring:
		rst := anchor
		if job.Status.RestoringStartTime != nil && !job.Status.RestoringStartTime.IsZero() {
			rst = job.Status.RestoringStartTime.Time
		}
		phaseDeadline = rst.Add(r.restoreCeiling())
	case pmv1alpha1.PodMigrationJobPhaseEvicting:
		evictingStart := anchor
		if job.Status.EvictingStartTime != nil && !job.Status.EvictingStartTime.IsZero() {
			evictingStart = job.Status.EvictingStartTime.Time
		} else if job.Annotations != nil {
			if s := job.Annotations[util.AnnotationEvictingSince]; s != "" {
				if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
					evictingStart = t
				} else if t, err := time.Parse(time.RFC3339, s); err == nil {
					evictingStart = t
				}
			}
		}
		phaseDeadline = evictingStart.Add(timeout)
		if phaseDeadline.After(hardCap) {
			phaseDeadline = hardCap
		}
	case pmv1alpha1.PodMigrationJobPhaseSnapshotting:
		// While Snapshotting, a progressing snapshot is allowed to run up to the
		// MaxMigrationTimeout hard cap from SnapshottingStartTime (I4 tolerance).
		// Publishing SST + MaxMigrationTimeout gives external coordinators the true
		// upper bound so leases are not prematurely revoked.
		phaseDeadline = hardCap
	default: // Pending or uninitialized
		phaseDeadline = anchor.Add(timeout)
		if phaseDeadline.After(hardCap) {
			phaseDeadline = hardCap
		}
	}

	t := metav1.NewTime(phaseDeadline)
	return &t
}

func (r *PodMigrationJobReconciler) isSnapshotProgressing(ctx context.Context, job *pmv1alpha1.PodMigrationJob, timeout time.Duration) bool {
	_, progressing := r.checkSnapshotProgressing(ctx, job, timeout)
	return progressing
}

func (r *PodMigrationJobReconciler) checkSnapshotProgressing(ctx context.Context, job *pmv1alpha1.PodMigrationJob, timeout time.Duration) (*snapshot.Status, bool) {
	if job.Status.Phase != pmv1alpha1.PodMigrationJobPhaseSnapshotting || job.Status.SnapshotRef == "" {
		return nil, false
	}
	if time.Since(migrationDeadlineAnchor(job)) > util.MaxMigrationTimeout {
		return nil, false
	}
	podName := job.Spec.PodRef.Name
	snapStatus, err := r.getSnapshotProvider(job).CheckStatus(ctx, job, podName)
	if err != nil || snapStatus == nil {
		return nil, false
	}
	if snapStatus.Phase == snapshot.PhaseReady {
		return snapStatus, true
	}
	if snapStatus.Phase == snapshot.PhaseFailed || snapStatus.Phase == snapshot.PhaseRefused {
		return snapStatus, false
	}
	if !snapStatus.LastProgressTime.IsZero() && time.Since(snapStatus.LastProgressTime) < timeout {
		return snapStatus, true
	}
	return snapStatus, false
}

// triggerUnanswered reports whether a Snapshotting job's trigger exists but
// hasn't named its snapshot yet, and returns the trigger's name. Only the
// timeout message uses it, so a read error counts as answered.
func (r *PodMigrationJobReconciler) triggerUnanswered(ctx context.Context, job *pmv1alpha1.PodMigrationJob) (bool, string) {
	if job.Status.Phase != pmv1alpha1.PodMigrationJobPhaseSnapshotting || job.Status.SnapshotRef != "" {
		return false, ""
	}
	st, err := r.getSnapshotProvider(job).CheckStatus(ctx, job, job.Spec.PodRef.Name)
	if err != nil || st == nil || !st.TriggerUnanswered {
		return false, ""
	}
	return true, util.FormatPSMTName(job.Spec.PodRef.Name, job.Spec.TargetPodUID)
}

// isEvictionWithinBudget checks whether the origin pod eviction phase has
// exceeded its migration budget.
// Note: When EvictingStartTime and AnnotationEvictingSince are both missing,
// calculateDeadline falls back to the job's CreationTimestamp as the anchor,
// so this returns true while within budget from CreationTimestamp. On main,
// missing both returned false; with the single caller behind the Evicting gate,
// returning true before EvictingStartTime is initialized is safe and harmless.
func (r *PodMigrationJobReconciler) isEvictionWithinBudget(job *pmv1alpha1.PodMigrationJob) bool {
	if job.Status.Phase != pmv1alpha1.PodMigrationJobPhaseEvicting {
		return false
	}
	deadline := r.calculateDeadline(job)
	if deadline == nil {
		return false
	}
	return time.Now().Before(deadline.Time)
}

// isOriginPodTerminatedDueToNodeShutdown checks whether the origin pod was terminated due to node shutdown.
// It checks pod status indicators (reason, shutdown messages, DisruptionTarget condition), and if absent,
// falls back to checking the origin node condition for graceful node shutdown, or whether the origin node
// has vanished (NotFound) after node termination on Spot/preemptible instances.
func (r *PodMigrationJobReconciler) isOriginPodTerminatedDueToNodeShutdown(ctx context.Context, pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if util.IsPodTerminatedDueToNodeShutdown(pod) {
		return true
	}
	if (pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded) && pod.Spec.NodeName != "" {
		node := &corev1.Node{}
		err := r.Get(ctx, types.NamespacedName{Name: pod.Spec.NodeName}, node)
		if err == nil {
			return util.IsNodeShuttingDown(node)
		}
		if apierrors.IsNotFound(err) {
			// On Spot/preemptible nodes, the Node object can be deleted within seconds
			// of preemption. If the origin pod is terminal and its scheduled node is already gone,
			// that is evidence of node shutdown.
			return true
		}
	}
	return false
}

func (r *PodMigrationJobReconciler) restoreEngines(job *pmv1alpha1.PodMigrationJob) []restore.Engine {
	if r.RestoreEngines != nil {
		return r.RestoreEngines
	}
	return r.jobEngine(job).RestoreFailures()
}

// jobEngine returns the snapshot engine that serves job. Without a registry,
// that's GKE Pod Snapshots. ForJob fails when the registry has no default
// engine, which main.go rules out at startup, or when job names an engine
// that isn't registered, which Reconcile fails the job for before it uses
// the engine; the GKE Pod Snapshots fallback keeps the behavior from before
// the registry.
func (r *PodMigrationJobReconciler) jobEngine(job *pmv1alpha1.PodMigrationJob) engine.Engine {
	if r.Engines != nil {
		eng, err := r.Engines.ForJob(job)
		if err == nil {
			return eng
		}
		log.Log.Error(err, "No snapshot engine for the job; using GKE Pod Snapshots", "job", client.ObjectKeyFromObject(job))
	}
	return engine.NewGKEPodSnapshots(r.Client, r.Scheme, engine.WithAPIReader(r.liveReader()))
}

// failEngineNotRegistered fails job, which names a snapshot engine that
// isn't registered (cause). Without its engine, nothing can checkpoint the
// job, read its checkpoint or clean up after it, so there's no cleanup.
func (r *PodMigrationJobReconciler) failEngineNotRegistered(ctx context.Context, job, origJob *pmv1alpha1.PodMigrationJob, cause error) (ctrl.Result, error) {
	prevPhase := origJob.Status.Phase
	message := fmt.Sprintf("Snapshot engine %q is not registered in this controller (registered: %s); failing the migration",
		strings.TrimSpace(job.Annotations[engine.AnnotationEngine]), strings.Join(r.Engines.Names(), ","))
	log.FromContext(ctx).Info("Job names an unregistered snapshot engine, transitioning to Failed",
		"job", job.Name, "phase", prevPhase, "error", cause.Error())

	job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseFailed
	now := metav1.Now()
	job.Status.CompletionTime = &now
	meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             metav1.ConditionFalse,
		Reason:             ReasonEngineNotRegistered,
		Message:            message,
		ObservedGeneration: job.Generation,
	})
	if err := r.patchStatus(ctx, job, origJob); err != nil {
		return r.handleStatusError(ctx, err, "Failed to update job status to Failed for an unregistered engine")
	}
	metrics.MarkPMJInactive(types.NamespacedName{Namespace: job.Namespace, Name: job.Name}.String())
	metrics.RecordOutcome("engine_not_registered")
	r.recordPreviousPhaseDuration(job, prevPhase)
	// The message quotes the job's annotation: not a format string.
	r.recordPodEvent(ctx, job, corev1.EventTypeWarning, "MigrationFailed", "%s", message)
	return ctrl.Result{}, nil
}

// liveReader returns a reader that bypasses the informer cache.
//
// Falls back to the cached client only when APIReader is unset, which in a
// manager-built reconciler never happens — cmd/main.go always wires
// mgr.GetAPIReader().  The fallback exists for unit tests that construct the
// reconciler directly with a single fake client standing in for both.
func (r *PodMigrationJobReconciler) liveReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// eventf emits an event if a Recorder is wired, and is a no-op otherwise.
func (r *PodMigrationJobReconciler) eventf(obj runtime.Object, eventType, reason, messageFmt string, args ...any) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Eventf(obj, eventType, reason, messageFmt, args...)
}

func (r *PodMigrationJobReconciler) recordPodEvent(ctx context.Context, job *pmv1alpha1.PodMigrationJob, eventType, reason, messageFmt string, args ...any) {
	if r.Recorder == nil || job == nil {
		return
	}
	podName := job.Spec.PodRef.Name
	if podName == "" {
		return
	}
	pod := &corev1.Pod{}
	err := r.Get(ctx, types.NamespacedName{Namespace: job.Namespace, Name: podName}, pod)
	if err == nil {
		r.Recorder.Eventf(pod, eventType, reason, messageFmt, args...)
		return
	}
	fallbackPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: job.Namespace,
			Name:      podName,
			UID:       types.UID(job.Spec.TargetPodUID),
		},
	}
	r.Recorder.Eventf(fallbackPod, eventType, reason, messageFmt, args...)
}

func (r *PodMigrationJobReconciler) recordPreviousPhaseDuration(job *pmv1alpha1.PodMigrationJob, prevPhase pmv1alpha1.PodMigrationJobPhase) {
	switch prevPhase {
	case pmv1alpha1.PodMigrationJobPhasePending:
		metrics.RecordPhaseDuration("pending", time.Since(job.CreationTimestamp.Time).Seconds())
	case pmv1alpha1.PodMigrationJobPhaseSnapshotting:
		if job.Status.SnapshottingStartTime != nil {
			metrics.RecordPhaseDuration("snapshotting", time.Since(job.Status.SnapshottingStartTime.Time).Seconds())
		}
	case pmv1alpha1.PodMigrationJobPhaseEvicting:
		if job.Status.EvictingStartTime != nil {
			metrics.RecordPhaseDuration("evicting", time.Since(job.Status.EvictingStartTime.Time).Seconds())
		} else if job.Annotations != nil {
			if s := job.Annotations[util.AnnotationEvictingSince]; s != "" {
				if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
					metrics.RecordPhaseDuration("evicting", time.Since(t).Seconds())
				} else if t, err := time.Parse(time.RFC3339, s); err == nil {
					metrics.RecordPhaseDuration("evicting", time.Since(t).Seconds())
				}
			}
		}
	case pmv1alpha1.PodMigrationJobPhaseRestoring:
		if job.Status.RestoringStartTime != nil {
			metrics.RecordPhaseDuration("restoring", time.Since(job.Status.RestoringStartTime.Time).Seconds())
		}
	}
}

// ensureCrashedReplacementPodDeleted performs the destructive half of the
// restore-crash fallback, idempotently.
//
// It is deliberately separate from the status write so it can be re-driven:
// the fallback persists Phase=Failed BEFORE deleting (so the verdict survives
// a crash), which means a Delete that fails — a throttled DELETE during a
// large evacuation is the realistic case — cannot be retried by the Restoring
// case, because the phase is no longer Restoring.  The Failed-phase completion
// path in Reconcile calls this until it succeeds.
//
// prefetched may carry a pod the caller has already read STRAIGHT FROM THE API
// SERVER, in which case no read is issued here.  Pass nil to have the helper
// fetch its own.  It never reads the informer cache: this function deletes, and
// a cache lagging behind a pod that has already been replaced would make it
// delete the successor.  (The UID precondition on the Delete would in fact
// catch that, but relying on a server-side guard to compensate for knowingly
// stale input is not a margin worth spending.)
//
// Returns nil when there is nothing left to do: no recorded pod, the pod is
// gone, the pod is already terminating, or the name now belongs to a successor
// with a different UID (which must never be deleted — it is the cold-start
// replacement the fallback exists to create).
func (r *PodMigrationJobReconciler) ensureCrashedReplacementPodDeleted(ctx context.Context, job *pmv1alpha1.PodMigrationJob, prefetched *corev1.Pod) error {
	if job.Status.RestoredPodName == "" {
		return nil
	}

	pod := prefetched
	if pod == nil {
		pod = &corev1.Pod{}
		if err := r.liveReader().Get(ctx, types.NamespacedName{Namespace: job.Namespace, Name: job.Status.RestoredPodName}, pod); err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return fmt.Errorf("failed to get crashed replacement pod %s: %w", job.Status.RestoredPodName, err)
		}
	}

	if job.Status.RestoredPodUID != "" && string(pod.UID) != job.Status.RestoredPodUID {
		// The successor already took the name; the crashed instance is gone.
		return nil
	}
	if pod.DeletionTimestamp != nil {
		return nil
	}

	// The UID precondition closes the same race at the API server: between the
	// read above and this call the pod could be replaced by a same-named
	// successor, and deleting that would be a second, self-inflicted outage.
	if err := r.Delete(ctx, pod, client.Preconditions{UID: &pod.UID}); err != nil {
		if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
			// Both mean the instance we targeted is already gone.
			return nil
		}
		return fmt.Errorf("failed to delete crashed replacement pod %s: %w", pod.Name, err)
	}
	return nil
}

// classifyRecordedPodLive reads the PMJ's recorded replacement pod STRAIGHT
// FROM THE API SERVER and classifies it, bypassing the informer cache.
//
// Every destructive decision in the restore-crash fallback goes through here.
// The per-reconcile classification runs off the cache — that is what makes a 2s
// requeue affordable — but a cache that is even one watch event behind can show
// a StartError on a pod that has since recovered, and the remedy for a fatal
// verdict is deletion.  So the cached verdict selects the candidate and this
// live read decides.
//
// Returns FailureNone (with a nil pod) when there is nothing to judge: no
// recorded pod, the pod is gone, or the name now belongs to a different
// instance.  A UID mismatch specifically must NOT be reported as a failure —
// that pod is the successor, not the casualty.
func (r *PodMigrationJobReconciler) classifyRecordedPodLive(ctx context.Context, job *pmv1alpha1.PodMigrationJob) (*corev1.Pod, restore.Failure, error) {
	none := restore.Failure{Class: restore.FailureNone}
	if job.Status.RestoredPodName == "" {
		return nil, none, nil
	}

	pod := &corev1.Pod{}
	if err := r.liveReader().Get(ctx, types.NamespacedName{Namespace: job.Namespace, Name: job.Status.RestoredPodName}, pod); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, none, nil
		}
		return nil, none, fmt.Errorf("failed to live-read replacement pod %s: %w", job.Status.RestoredPodName, err)
	}
	if job.Status.RestoredPodUID != "" && string(pod.UID) != job.Status.RestoredPodUID {
		return nil, none, nil
	}
	return pod, restore.Classify(pod, r.restoreEngines(job)...), nil
}

// concludeRestoreCrash performs the entire fatal-path transition: metric,
// status (Failed + RestoreCrashed, persisted BEFORE the deletion), Warning
// event, and the deletion itself.
//
// pod must be the instance the verdict was reached on, read live — it is handed
// straight to the deleter.
//
// Two callers reach this: the Restoring-phase detector, and the 5-minute
// ceiling when a crash only becomes observable after it. They must agree on
// every step, which is why this is a function and not two copies.
func (r *PodMigrationJobReconciler) concludeRestoreCrash(
	ctx context.Context,
	req ctrl.Request,
	job *pmv1alpha1.PodMigrationJob,
	origJob *pmv1alpha1.PodMigrationJob,
	pod *corev1.Pod,
	verdict restore.Failure,
) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	// The snapshot cannot be restored on this pod and retrying is futile — the
	// kubelet will not even restart the container.  Fail the PMJ, then delete
	// the pod so its workload controller recreates it cold (the PMJ is already
	// Consumed, so the successor cannot re-adopt this snapshot).  Fires on the
	// first matched signature: a debounce would only extend the outage.
	metrics.RestoreCrashFallbackTotal.Inc()
	message := fmt.Sprintf("Replacement pod %s failed to restore from snapshot (engine %q, container %q, signature %q): %s",
		pod.Name, verdict.Engine, verdict.Container, verdict.Signature, verdict.Message)
	logger.Info("Restore crash detected; failing migration and deleting replacement pod for cold start",
		"pod", pod.Name, "engine", verdict.Engine, "signature", verdict.Signature)

	job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseFailed
	now := metav1.Now()
	job.Status.CompletionTime = &now
	meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
		Type:               ConditionRestoreCrashed,
		Status:             metav1.ConditionTrue,
		Reason:             ReasonRestoreCrashFallback,
		Message:            message,
		ObservedGeneration: job.Generation,
	})
	meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
		Type:               "Restored",
		Status:             metav1.ConditionFalse,
		Reason:             ReasonRestoreCrashFallback,
		Message:            message,
		ObservedGeneration: job.Generation,
	})
	meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             metav1.ConditionFalse,
		Reason:             ReasonRestoreCrashFallback,
		Message:            message,
		ObservedGeneration: job.Generation,
	})
	// The crash has now been attributed to a signature, so any standing
	// "unrecognised" report is superseded.
	r.clearUnrecognizedRestoreCrash(job)

	// The status write MUST land before the Delete.  If we deleted first and
	// then crashed, the PMJ would stay in its pre-fallback phase with its
	// recorded pod gone and no record of why.
	if err := r.patchStatus(ctx, job, origJob); err != nil {
		return r.handleStatusError(ctx, err, "Failed to update job status on restore crash")
	}

	metrics.MarkPMJInactive(req.NamespacedName.String())
	metrics.RecordOutcome("fallback")
	r.recordPreviousPhaseDuration(job, pmv1alpha1.PodMigrationJobPhaseRestoring)
	r.recordPodEvent(ctx, job, corev1.EventTypeWarning, "MigrationFailed", "Restore failed: %s", verdict.Signature)

	r.eventf(job, corev1.EventTypeWarning, ReasonRestoreCrashFallback, "%s", message)

	// Deletion goes through the shared helper so this first attempt and the
	// Failed-phase retry cannot drift apart.  A returned error requeues;
	// because the phase is now Failed, that requeue lands on the completion
	// path, not back here.
	if err := r.ensureCrashedReplacementPodDeleted(ctx, job, pod); err != nil {
		logger.Error(err, "Failed to delete crashed replacement pod", "pod", pod.Name)
		return ctrl.Result{}, err
	}
	r.fallbackEventChecks.Delete(req.NamespacedName.String())
	return ctrl.Result{}, nil
}

// clearUnrecognizedRestoreCrash retracts the UnrecognizedRestoreCrash condition
// once the PMJ reaches a conclusion, because the pod it described can recover:
// an unrecognised start failure is deliberately not acted on, so the container
// may well start on a later attempt and the pod go Ready.  Leaving the
// condition True would then permanently mislabel a successful migration.
//
// Mirrors clearEvictionBlockageConditions: only a condition currently reporting
// True is touched, so jobs that never saw one keep a status free of vacuous
// False entries.  Returns true if the caller must persist the status.
func (r *PodMigrationJobReconciler) clearUnrecognizedRestoreCrash(job *pmv1alpha1.PodMigrationJob) bool {
	existing := meta.FindStatusCondition(job.Status.Conditions, ConditionUnrecognizedRestoreCrash)
	if existing == nil || existing.Status != metav1.ConditionTrue {
		return false
	}
	return meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
		Type:               ConditionUnrecognizedRestoreCrash,
		Status:             metav1.ConditionFalse,
		Reason:             "RestoreCrashResolved",
		Message:            "The unrecognised container start failure did not persist; the migration reached a conclusion",
		ObservedGeneration: job.Generation,
	})
}

// shouldProbeFallbackEvents reports whether the throttle window for this PMJ
// has elapsed, and if so, marks it probed now.
func (r *PodMigrationJobReconciler) shouldProbeFallbackEvents(key string) bool {
	now := time.Now()
	if v, ok := r.fallbackEventChecks.Load(key); ok {
		if last, ok := v.(time.Time); ok && now.Sub(last) < fallbackEventCheckInterval {
			return false
		}
	}
	r.fallbackEventChecks.Store(key, now)
	return true
}

// jobAPIGroup returns the snapshot CRD API group of the engine that serves job.
func (r *PodMigrationJobReconciler) jobAPIGroup(job *pmv1alpha1.PodMigrationJob) string {
	if r.Engines != nil {
		if eng, err := r.Engines.ForJob(job); err == nil && eng != nil {
			if g := strings.TrimSpace(eng.APIGroup()); g != "" {
				return g
			}
		}
	}
	if gp, ok := r.SnapshotProvider.(*snapshot.GKEProvider); ok && gp != nil {
		return gp.APIGroup()
	}
	return snapshot.DefaultAPIGroup
}

// apiGroups returns the deduplicated snapshot CRD API groups across all
// registered engines (or the configured SnapshotProvider when Engines is nil).
func (r *PodMigrationJobReconciler) apiGroups() []string {
	if r.Engines != nil {
		if groups := r.Engines.APIGroups(); len(groups) > 0 {
			return groups
		}
	}
	if gp, ok := r.SnapshotProvider.(*snapshot.GKEProvider); ok && gp != nil {
		return []string{gp.APIGroup()}
	}
	return []string{snapshot.DefaultAPIGroup}
}

// getSnapshotProvider returns the snapshot provider of the engine that serves
// job, unwrapped, so callers can type-assert optional provider capabilities.
func (r *PodMigrationJobReconciler) getSnapshotProvider(job *pmv1alpha1.PodMigrationJob) snapshot.Provider {
	if r.SnapshotProvider != nil {
		return r.SnapshotProvider
	}
	return r.jobEngine(job).Snapshots()
}

// +kubebuilder:rbac:groups=apps,resources=deployments;statefulsets,verbs=get
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get
// +kubebuilder:rbac:groups=ray.io,resources=rayclusters,verbs=get
// +kubebuilder:rbac:groups=kubeflow.org,resources=pytorchjobs;notebooks,verbs=get
// +kubebuilder:rbac:groups=podmigration.gke.io,resources=podmigrationjobs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=podmigration.gke.io,resources=podmigrationjobs/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=podmigration.gke.io,resources=podmigrationjobs/finalizers,verbs=update
// +kubebuilder:rbac:groups=podmigration.gke.io,resources=podmigrations,verbs=get;list;watch
// +kubebuilder:rbac:groups=podmigration.gke.io,resources=podmigrations/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=podsnapshot.gke.io,resources=podsnapshotmanualtriggers,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=podsnapshot.gke.io,resources=podsnapshots,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups=podsnapshot.gke.io,resources=podsnapshots/status,verbs=get
// +kubebuilder:rbac:groups=criu.podmigration.gke.io,resources=podsnapshotmanualtriggers,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=criu.podmigration.gke.io,resources=podsnapshots,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups=criu.podmigration.gke.io,resources=podsnapshots/status,verbs=get
// +kubebuilder:rbac:groups=storage.k8s.io,resources=volumeattachments,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;update;patch;delete
// The source fence (#131) holds the source's Ready condition at False.
// +kubebuilder:rbac:groups="",resources=pods/status,verbs=get;patch
// +kubebuilder:rbac:groups="",resources=pods/eviction,verbs=create
// The budget check counts in-flight migrations per PodDisruptionBudget (#42).
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=get;list;watch
// The recorder publishes restore-crash Warning events, which needs write access.
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch

// evaluateInvariants evaluates the PodMigrationJob and local informer-cached namespace state
// against the invariant engine when enabled. It runs only when the reconcile step completed without error.
// In strict mode, any violation patches a non-terminal PMJ to PhaseFailed, cleans up triggers, and suppresses requeue.
func (r *PodMigrationJobReconciler) evaluateInvariants(ctx context.Context, job *pmv1alpha1.PodMigrationJob, res *ctrl.Result, reconcileErr *error) {
	r.evaluateInvariantsWithSnapshot(ctx, job, nil, res, reconcileErr)
}

// ReadForInvariants reads a PodSnapshotManualTrigger or PodSnapshot (obj
// carries its GVK) for invariant evaluation from the informer cache, so these
// reads never reach the API server (#199). The only live read left is the I5
// confirmation in confirmOrphanedTrigger.
//
// It reads only kinds that SetupWithManager watches, whose informers are
// running and synced. A kind it doesn't watch had no CRD at startup. A cache
// read of that kind would start a new informer in the middle of a reconcile,
// and if the controller can't list and watch it (for example a custom
// --criu-api-group that the shipped RBAC doesn't cover), that informer never
// syncs and Get blocks for as long as the reconcile runs. So for such a kind
// it reads nothing and returns NoKindMatchError, the error a live read returns
// when the CRD is missing.
//
// PodGateReconciler also calls it, for the PodSnapshot of its pod's job (I4,
// #231). A call made before this reconciler's watches have synced, such as
// the pod gate's right after a restart, waits for that informer to sync.
func (r *PodMigrationJobReconciler) ReadForInvariants(ctx context.Context, key types.NamespacedName, obj *unstructured.Unstructured) error {
	if r.invariantReader == nil {
		return r.Get(ctx, key, obj)
	}
	gvk := obj.GroupVersionKind()
	if !r.invariantCachedGVKs[gvk] {
		return &meta.NoKindMatchError{GroupKind: gvk.GroupKind(), SearchedVersions: []string{gvk.Version}}
	}
	return r.invariantReader.Get(ctx, key, obj)
}

// confirmOrphanedTrigger reports whether a concluded job's trigger, which
// the cache still shows undeleted, really is (I5). The paths that fail a job
// delete its trigger in the same reconcile, just before this evaluation, so
// the cache may not have seen the delete yet. One live read tells a leaked
// trigger from a stale cache entry. It runs only when the cache shows a
// concluded job with an undeleted trigger. If the live read fails for another
// reason, the cache's answer stands.
func (r *PodMigrationJobReconciler) confirmOrphanedTrigger(ctx context.Context, key types.NamespacedName, gvk schema.GroupVersionKind) bool {
	if r.invariantReader == nil {
		// The trigger was just read through Client, without a cache.
		return true
	}
	live := &unstructured.Unstructured{}
	live.SetGroupVersionKind(gvk)
	if err := r.liveReader().Get(ctx, key, live); err != nil {
		return !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err)
	}
	return live.GetDeletionTimestamp() == nil
}

// snapshotProgressNeeded reports whether I4 needs job's snapshot progress at
// now: job is Snapshotting with a snapshot, past its timeout and inside the
// hard cap plus I4's 30-second slack. Before the timeout I4 doesn't look at
// progress, and past the cap progress no longer counts, so a read then would
// be wasted.
func snapshotProgressNeeded(job *pmv1alpha1.PodMigrationJob, now time.Time) bool {
	if job.Status.Phase != pmv1alpha1.PodMigrationJobPhaseSnapshotting || job.Status.SnapshotRef == "" {
		return false
	}
	anchor := migrationDeadlineAnchor(job)
	return !anchor.IsZero() && now.Sub(anchor) > invariants.EffectiveMigrationTimeout(job) && now.Sub(anchor) <= util.MaxMigrationTimeout+30*time.Second
}

func snapshotProgressFromStatus(st *snapshot.Status) invariants.SnapshotProgress {
	return invariants.SnapshotProgress{
		Ready:            st.Phase == snapshot.PhaseReady,
		Failed:           st.Phase == snapshot.PhaseFailed || st.Phase == snapshot.PhaseRefused,
		LastProgressTime: st.LastProgressTime,
	}
}

func (r *PodMigrationJobReconciler) evaluateInvariantsWithSnapshot(ctx context.Context, job *pmv1alpha1.PodMigrationJob, lastSnapStatus *snapshot.Status, res *ctrl.Result, reconcileErr *error) {
	if !r.InvariantEngine.Enabled() || job == nil || !job.DeletionTimestamp.IsZero() {
		return
	}
	if reconcileErr != nil && *reconcileErr != nil {
		return
	}

	now := time.Now()
	var namespacePMJs []pmv1alpha1.PodMigrationJob
	pmjListFailed := false
	pmjList := &pmv1alpha1.PodMigrationJobList{}
	if err := r.List(ctx, pmjList, client.InNamespace(job.Namespace)); err == nil {
		namespacePMJs = pmjList.Items
	} else {
		pmjListFailed = true
	}

	var namespacePods []corev1.Pod
	var primaryPod *corev1.Pod
	podListFailed := false
	podList := &corev1.PodList{}
	if err := r.List(ctx, podList, client.InNamespace(job.Namespace)); err == nil {
		namespacePods = podList.Items
		targetName := job.Status.RestoredPodName
		if targetName == "" {
			targetName = job.Spec.PodRef.Name
		}
		for i := range namespacePods {
			if namespacePods[i].Name == targetName {
				primaryPod = &namespacePods[i]
				break
			}
		}
	} else {
		podListFailed = true
	}

	primaryGroup := r.jobAPIGroup(job)
	hasOrphanedTrigger := false
	snapName := job.Status.SnapshotRef
	if job.Spec.PodRef.Name != "" {
		triggerName := util.FormatPSMTName(job.Spec.PodRef.Name, job.Spec.TargetPodUID)
		triggerKey := types.NamespacedName{Namespace: job.Namespace, Name: triggerName}
		trigger := &unstructured.Unstructured{}
		trigger.SetGroupVersionKind(snapshot.ManualTriggerGVK(primaryGroup))
		if err := r.ReadForInvariants(ctx, triggerKey, trigger); err == nil {
			if (job.Status.Phase == pmv1alpha1.PodMigrationJobPhaseSucceeded ||
				job.Status.Phase == pmv1alpha1.PodMigrationJobPhaseFailed) && trigger.GetDeletionTimestamp() == nil {
				hasOrphanedTrigger = r.confirmOrphanedTrigger(ctx, triggerKey, trigger.GroupVersionKind())
			}
			if snapName == "" {
				if createdName, found, _ := unstructured.NestedString(trigger.Object, "status", "snapshotCreated", "name"); found {
					snapName = createdName
				}
			}
		}
	}

	var primarySnapshotConditions []metav1.Condition
	var primarySnapObj *unstructured.Unstructured
	if snapName != "" {
		snapObj := &unstructured.Unstructured{}
		snapObj.SetGroupVersionKind(snapshot.PodSnapshotGVK(primaryGroup))
		if err := r.ReadForInvariants(ctx, types.NamespacedName{Namespace: job.Namespace, Name: snapName}, snapObj); err == nil {
			primarySnapObj = snapObj
			primarySnapshotConditions = extractUnstructuredConditions(snapObj)
		}
	}

	var snapshotProgress map[string]invariants.SnapshotProgress
	recordSnapshotProgress := func(jobKey string, st *snapshot.Status) {
		if st == nil {
			return
		}
		if snapshotProgress == nil {
			snapshotProgress = make(map[string]invariants.SnapshotProgress)
		}
		snapshotProgress[jobKey] = snapshotProgressFromStatus(st)
	}
	primaryKey := job.Namespace + "/" + job.Name
	if job.Status.Phase == pmv1alpha1.PodMigrationJobPhaseSnapshotting {
		if lastSnapStatus != nil {
			recordSnapshotProgress(primaryKey, lastSnapStatus)
		} else if primarySnapObj != nil {
			recordSnapshotProgress(primaryKey, snapshot.CheckPodSnapshotStatus(primarySnapObj, now))
		}
	}
	for i := range namespacePMJs {
		other := &namespacePMJs[i]
		otherKey := other.Namespace + "/" + other.Name
		if otherKey == primaryKey {
			continue
		}
		if !snapshotProgressNeeded(other, now) {
			continue
		}
		otherSnapObj := &unstructured.Unstructured{}
		otherSnapObj.SetGroupVersionKind(snapshot.PodSnapshotGVK(r.jobAPIGroup(other)))
		if err := r.ReadForInvariants(ctx, types.NamespacedName{Namespace: other.Namespace, Name: other.Status.SnapshotRef}, otherSnapObj); err == nil {
			recordSnapshotProgress(otherKey, snapshot.CheckPodSnapshotStatus(otherSnapObj, now))
		} else if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			var fallbackProvider snapshot.Provider
			if r.SnapshotProvider != nil {
				fallbackProvider = r.SnapshotProvider
			} else if r.Engines != nil {
				if eng, engErr := r.Engines.ForJob(other); engErr == nil && eng != nil {
					if p := eng.Snapshots(); p != nil {
						if _, isGKE := p.(*snapshot.GKEProvider); !isGKE {
							fallbackProvider = p
						}
					}
				}
			}
			if fallbackProvider != nil {
				if st, checkErr := fallbackProvider.CheckStatus(ctx, other, other.Spec.PodRef.Name); checkErr == nil && st != nil {
					recordSnapshotProgress(otherKey, st)
				}
			}
		}
	}

	restoreCrashMatched := false
	if primaryPod != nil && job.Status.RestoredPodName != "" && primaryPod.Name == job.Status.RestoredPodName {
		if job.Status.RestoredPodUID == "" || string(primaryPod.UID) == job.Status.RestoredPodUID {
			if verdict := restore.Classify(primaryPod, r.restoreEngines(job)...); verdict.Class == restore.FailureFatal {
				restoreCrashMatched = true
			}
		}
	}

	var restoreOrders invariants.RestoreOrderFunc
	if r.Engines != nil {
		restoreOrders = r.Engines.InspectRestoreOrder
	}
	violations, shouldFailStrict := r.InvariantEngine.Evaluate(ctx, &invariants.ReconcileSnapshot{
		Now:                          now,
		Reconciler:                   "PodMigrationJobReconciler",
		PrimaryPMJ:                   job,
		PrimaryPod:                   primaryPod,
		NamespacePMJs:                namespacePMJs,
		NamespacePods:                namespacePods,
		PodListFailed:                podListFailed,
		PMJListFailed:                pmjListFailed,
		HasOrphanedTrigger:           hasOrphanedTrigger,
		RestoreCrashSignatureMatched: restoreCrashMatched,
		PrimarySnapshotConditions:    primarySnapshotConditions,
		SnapshotProgress:             snapshotProgress,
		RestoreOrders:                restoreOrders,
	})
	if shouldFailStrict && len(violations) > 0 && !invariants.IsTerminalPhase(job.Status.Phase) {
		orig := job.DeepCopy()
		prevPhase := job.Status.Phase
		v := violations[0]
		job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseFailed
		now := metav1.Now()
		job.Status.CompletionTime = &now
		meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
			Type:               "Ready",
			Status:             metav1.ConditionFalse,
			Reason:             invariants.EventReasonInvariantViolation,
			Message:            fmt.Sprintf("[%s:%s] %s", v.InvariantID, v.InvariantName, v.Message),
			ObservedGeneration: job.Generation,
		})
		// Persist status BEFORE Cleanup so a status patch failure never leaves the PMJ
		// in an active phase with its trigger already deleted.
		if patchErr := r.patchStatus(ctx, job, orig); patchErr != nil {
			if reconcileErr != nil {
				*reconcileErr = patchErr
			}
			return
		}
		_ = r.getSnapshotProvider(job).Cleanup(ctx, job, job.Spec.PodRef.Name)
		metrics.MarkPMJInactive(job.Namespace + "/" + job.Name)
		metrics.RecordOutcome("failed")
		r.recordPreviousPhaseDuration(job, prevPhase)
		if res != nil {
			*res = ctrl.Result{}
		}
	}
}

func extractUnstructuredConditions(obj *unstructured.Unstructured) []metav1.Condition {
	if obj == nil {
		return nil
	}
	rawSlice, found, err := unstructured.NestedSlice(obj.Object, "status", "conditions")
	if err != nil || !found || len(rawSlice) == 0 {
		return nil
	}
	var out []metav1.Condition
	for _, item := range rawSlice {
		m, ok := item.(map[string]interface{})
		if !ok {
			continue
		}
		cType, _ := m["type"].(string)
		cStatus, _ := m["status"].(string)
		cReason, _ := m["reason"].(string)
		cMsg, _ := m["message"].(string)
		cLTT, _ := m["lastTransitionTime"].(string)
		if cType == "" {
			continue
		}
		cond := metav1.Condition{
			Type:    cType,
			Status:  metav1.ConditionStatus(cStatus),
			Reason:  cReason,
			Message: cMsg,
		}
		if cLTT != "" {
			if t, err := time.Parse(time.RFC3339Nano, cLTT); err == nil {
				cond.LastTransitionTime = metav1.NewTime(t)
			} else if t, err := time.Parse(time.RFC3339, cLTT); err == nil {
				cond.LastTransitionTime = metav1.NewTime(t)
			}
		}
		out = append(out, cond)
	}
	return out
}

// Reconcile drives the state machine of the PodMigrationJob.
func (r *PodMigrationJobReconciler) Reconcile(ctx context.Context, req ctrl.Request) (res ctrl.Result, reconcileErr error) {
	logger := log.FromContext(ctx).WithValues("job", req.NamespacedName)
	logger.Info("Reconciling PodMigrationJob")

	// 1. Fetch PodMigrationJob
	job := &pmv1alpha1.PodMigrationJob{}
	err := r.Get(ctx, req.NamespacedName, job)
	if err != nil {
		if apierrors.IsNotFound(err) {
			r.fallbackEventChecks.Delete(req.NamespacedName.String())
			r.InvariantEngine.ForgetObject("PodMigrationJobReconciler", "pmj", req.Namespace, req.Name)
			return ctrl.Result{}, nil
		}
		logger.Error(err, "Failed to get PodMigrationJob")
		return ctrl.Result{}, err
	}

	var lastSnapStatus *snapshot.Status
	defer func() {
		r.evaluateInvariantsWithSnapshot(ctx, job, lastSnapStatus, &res, &reconcileErr)
	}()

	podName := job.Spec.PodRef.Name
	origJob := job.DeepCopy()

	// Handle deletion if object is being deleted (#167).
	if !job.DeletionTimestamp.IsZero() {
		if controllerutil.ContainsFinalizer(job, SourceFenceFinalizer) {
			return r.finalizeSourceFence(ctx, job, origJob)
		}
		return ctrl.Result{}, nil
	}

	// Set initial phase if empty
	if job.Status.Phase == "" {
		job.Status.Phase = pmv1alpha1.PodMigrationJobPhasePending
		job.Status.Deadline = r.calculateDeadline(job)
		err = r.patchStatus(ctx, job, origJob)
		if err != nil {
			return r.handleStatusError(ctx, err, "Failed to initialize job phase")
		}
		metrics.MarkPMJActive(req.NamespacedName.String())
		return ctrl.Result{Requeue: true}, nil
	}

	// The job names the snapshot engine that serves it (#80). If no
	// registered engine has that name, nothing can drive the job: fail it.
	// For a new job, that's before anything is checkpointed.
	if r.Engines != nil && !invariants.IsTerminalPhase(job.Status.Phase) {
		if _, err := r.Engines.ForJob(job); errors.Is(err, engine.ErrEngineNotRegistered) {
			return r.failEngineNotRegistered(ctx, job, origJob, err)
		}
	}

	// Enforce configurable timeout for active migrations (Pending, Snapshotting, and Evicting).
	// Pending's deadline runs from creation, and the migration's from the start of Snapshotting.
	if job.Status.Phase == pmv1alpha1.PodMigrationJobPhasePending ||
		job.Status.Phase == pmv1alpha1.PodMigrationJobPhaseSnapshotting ||
		job.Status.Phase == pmv1alpha1.PodMigrationJobPhaseEvicting {
		migrationTimeout := r.getMigrationTimeout(job)
		if time.Since(migrationDeadlineAnchor(job)) > migrationTimeout {
			snapStatus, progressing := r.checkSnapshotProgressing(ctx, job, migrationTimeout)
			if snapStatus != nil {
				lastSnapStatus = snapStatus
			}
			if snapStatus != nil && snapStatus.Reason == snapshot.ReasonSnapshotDeleting {
				// As in Snapshotting below: the fence must be kept if the
				// checkpoint completed, recorded before the snapshot is gone.
				return r.failSnapshotDeleting(ctx, req, job, origJob, snapStatus)
			}
			// Likewise for a snapshot that was seen and is gone (#269).
			// Past the hard cap checkSnapshotProgressing doesn't read the
			// snapshot, so read it here: the plain timeout would decide
			// the fence without the completed checkpoint it can no longer
			// see. A failed read doesn't hold up the timeout.
			goneStatus := snapStatus
			if goneStatus == nil && job.Status.Phase == pmv1alpha1.PodMigrationJobPhaseSnapshotting && snapshotObserved(job) {
				goneStatus, _ = r.getSnapshotProvider(job).CheckStatus(ctx, job, podName)
			}
			if gone, err := r.snapshotGone(ctx, job, goneStatus); err != nil {
				logger.Error(err, "Couldn't confirm whether the job's snapshot is gone; timing out as usual", "snapshot", job.Status.SnapshotRef)
			} else if gone {
				return r.failSnapshotGone(ctx, req, job, origJob)
			}
			if progressing {
				logger.Info("Migration exceeded baseline timeout but snapshot is actively progressing; extending deadline",
					"job", job.Name, "snapshot", job.Status.SnapshotRef, "timeout", migrationTimeout)
			} else if r.isEvictionWithinBudget(job) {
				logger.Info("Migration exceeded baseline timeout but Evicting phase is within budget; extending deadline",
					"job", job.Name, "timeout", migrationTimeout)
			} else {
				// If the job was observed to be blocked by PDB, eviction misconfiguration, or volume detachment during Evicting phase,
				// conclude as SucceededWithoutRestore so the durable snapshot remains for operator recovery.
				if job.Status.Phase == pmv1alpha1.PodMigrationJobPhaseEvicting {
					pdbBlockedCond := meta.FindStatusCondition(job.Status.Conditions, "BlockedByPDB")
					isPDBBlocked := pdbBlockedCond != nil && pdbBlockedCond.Status == metav1.ConditionTrue

					misconfigCond := meta.FindStatusCondition(job.Status.Conditions, "EvictionMisconfigured")
					isMisconfigured := misconfigCond != nil && misconfigCond.Status == metav1.ConditionTrue

					readyCond := meta.FindStatusCondition(job.Status.Conditions, "Ready")
					isWaitingDetach := readyCond != nil && readyCond.Reason == ReasonWaitingForVolumeDetach

					if isPDBBlocked || isMisconfigured || isWaitingDetach {
						reason := "PDBEvictionTimeout"
						message := "Origin pod eviction timed out while waiting for PDB budget"
						if isMisconfigured {
							reason = "EvictionMisconfiguredTimeout"
							message = "Origin pod eviction timed out due to eviction configuration error (500 InternalServerError / multiple PDBs)"
						} else if isWaitingDetach {
							reason = ReasonVolumeDetachTimeout
							message = fmt.Sprintf("Origin pod volume detachment timed out while waiting for VolumeAttachments to detach: %v", job.Status.PVsToDetach)
						}
						logger.Info("Evicting PMJ timed out due to eviction or volume detachment blockage; concluding as SucceededWithoutRestore", "job", job.Name, "reason", reason)

						// Annotate the origin pod to detect repeat eviction attempts and prevent re-snapshot churn
						if isPDBBlocked || isMisconfigured {
							pod := &corev1.Pod{}
							if err := r.Get(ctx, types.NamespacedName{Namespace: job.Namespace, Name: podName}, pod); err == nil {
								if job.Spec.TargetPodUID == "" || string(pod.UID) == job.Spec.TargetPodUID {
									if pod.Annotations == nil {
										pod.Annotations = make(map[string]string)
									}
									pod.Annotations[util.AnnotationPDBEvictionTimeout] = "true"
									if err := r.Update(ctx, pod); err != nil {
										logger.Error(err, "Failed to annotate origin pod with pdb-eviction-timeout", "pod", podName)
										return ctrl.Result{}, err
									}
								}
							}
						}

						if err := r.markSucceededWithoutRestore(ctx, job, origJob, reason, message); err != nil {
							return r.handleStatusError(ctx, err, "Failed to update job status on eviction timeout")
						}
						return ctrl.Result{}, nil
					}
				}

				prevPhase := origJob.Status.Phase
				reason := "Timeout"
				outcome := "timeout"
				message := fmt.Sprintf("Migration job timed out (exceeded %v limit)", migrationTimeout)
				if refusedByDisruptionBudget(job) {
					// Nothing was checkpointed. The eviction webhook replaces this job
					// with a fresh one on the next eviction (#42).
					reason = util.ReasonDisruptionBudgetTimeout
					outcome = "budget_timeout"
					message = fmt.Sprintf("Migration job timed out (exceeded %v limit) waiting for the PodDisruptionBudget; nothing was checkpointed, and the next eviction starts a new job", migrationTimeout)
				}
				if unanswered, trigger := r.triggerUnanswered(ctx, job); unanswered {
					message = fmt.Sprintf("Migration job timed out (exceeded %v limit) while its snapshot trigger %s was still unanswered: the engine never named a snapshot for it. The trigger's events may say why (for example WorkOrderInUse or WaitingForWorkOrderDeletion from the CRIU engine): kubectl get events -n %s --field-selector involvedObject.name=%s",
						migrationTimeout, trigger, job.Namespace, trigger)
				}
				logger.Info("Migration job timed out, transitioning to Failed", "job", job.Name, "timeout", migrationTimeout, "reason", reason)
				job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseFailed
				now := metav1.Now()
				job.Status.CompletionTime = &now

				meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
					Type:               "Ready",
					Status:             metav1.ConditionFalse,
					Reason:             reason,
					Message:            message,
					ObservedGeneration: job.Generation,
				})

				// Clean up snapshot trigger if it exists (best effort)
				_ = r.getSnapshotProvider(job).Cleanup(ctx, job, podName)

				if err := r.patchStatus(ctx, job, origJob); err != nil {
					return r.handleStatusError(ctx, err, "Failed to update job status to Failed on timeout")
				}
				metrics.MarkPMJInactive(req.NamespacedName.String())
				metrics.RecordOutcome(outcome)
				r.recordPreviousPhaseDuration(job, prevPhase)
				r.recordPodEvent(ctx, job, corev1.EventTypeWarning, "MigrationFailed", message)
				return ctrl.Result{}, nil
			}
		}
	}

	// A restore-crash fallback writes Phase=Failed before it deletes the
	// crashed pod, so a Delete that failed (throttling is the realistic cause
	// at evacuation scale) can never be retried by the Restoring case below —
	// the phase no longer matches.  Re-drive it here, ahead of GC: leaving the
	// pod running is precisely the permanent wedge this feature exists to
	// break, and the GC block below would otherwise sit on a 30-minute requeue
	// and then delete the PMJ, destroying the only record of which pod is
	// stuck.
	if job.Status.Phase == pmv1alpha1.PodMigrationJobPhaseFailed &&
		meta.IsStatusConditionTrue(job.Status.Conditions, ConditionRestoreCrashed) {
		// nil: no pod in hand here, so the helper does its own live read.
		if err := r.ensureCrashedReplacementPodDeleted(ctx, job, nil); err != nil {
			logger.Error(err, "Failed to complete restore-crash pod deletion; will retry", "pod", job.Status.RestoredPodName)
			return ctrl.Result{}, err
		}
	}

	// A replacement released with the restore's node constraints can still
	// be waiting after its job concluded (C8, #14). A placement timeout
	// writes its conclusion before it deletes the replacement, too, so retry
	// a delete that failed, and look again at a pod that was left alone for
	// now, for example because the scheduler nominated a node for it. A job
	// that concluded RestoreTimeout recreates its replacement once the
	// scheduler reports it unschedulable. Both look again soon until then.
	// This is best effort: an error is retried on the next look, and must
	// not hold the rest of this path, such as the source fence and garbage
	// collection. A pod left stuck with the constraints might never be
	// scheduled, but a delete that keeps failing, for example because an
	// admission policy forbids it, mustn't keep the job forever either.
	var placementRecheck time.Duration
	if placementTimedOut(job) {
		placementRecheck, err = r.ensurePlacementTimedOutPodDeleted(ctx, job, nil)
		if err != nil {
			logger.Error(err, "Failed to complete the placement-timeout pod deletion; will retry", "pod", job.Status.RestoredPodName)
		}
	} else {
		placementRecheck, err = r.recreateUnplacedAfterRestoreTimeout(ctx, job)
		if err != nil {
			logger.Error(err, "Failed to check the replacement released with the restore's node constraints; will retry", "pod", job.Status.RestoredPodName)
		}
	}

	// A job that fenced its source and then concluded without a restore still
	// owns the fence: it returns the source to service, or keeps it fenced and
	// evicts it (#131). That has to finish before the job is deleted.
	if res, handled, err := r.resolveSourceFence(ctx, job, origJob); handled || err != nil {
		return res, err
	}
	if invariants.IsTerminalPhase(job.Status.Phase) {
		if err := r.removeSourceFenceFinalizer(ctx, job, origJob); err != nil {
			return ctrl.Result{}, err
		}
	}

	// Garbage collect completed PMJs after 30 minutes to allow ample time for large queue drainage.
	// Note: Once Issue #19 (field indexers & transactional status.claimedBy) lands, gate lookups
	// will be O(1) and this TTL can be safely reduced to a shorter interval (e.g. 5-10 minutes).
	if job.Status.Phase == pmv1alpha1.PodMigrationJobPhaseSucceeded ||
		job.Status.Phase == pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore ||
		job.Status.Phase == pmv1alpha1.PodMigrationJobPhaseFailed {

		var coldStartRecheck time.Duration
		if job.Status.Phase == pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore {
			var err error
			coldStartRecheck, err = r.backfillColdStartDowntime(ctx, job)
			if err != nil {
				logger.Error(err, "Failed to backfill cold-start downtime; will retry", "pod", job.Status.RestoredPodName)
			}
		}

		// Delete the job's PodSnapshot once it's done with it (C9, #107).
		// Best effort, like the placement checks above: an error is retried
		// on the next look and doesn't hold garbage collection.
		snapshotRecheck, err := r.releaseSnapshot(ctx, job)
		if err != nil {
			logger.Error(err, "Failed to release the job's PodSnapshot; will retry", "snapshot", job.Status.SnapshotRef)
		}
		// releaseSnapshot only looks again for a job with a CompletionTime,
		// so the requeue below covers it.
		if snapshotRecheck > 0 && (placementRecheck <= 0 || snapshotRecheck < placementRecheck) {
			placementRecheck = snapshotRecheck
		}
		if coldStartRecheck > 0 && (placementRecheck <= 0 || coldStartRecheck < placementRecheck) {
			placementRecheck = coldStartRecheck
		}

		if job.Status.CompletionTime != nil {
			ttl := time.Minute * 30 // Extended 30m window prevents premature deletion during large drains
			if time.Since(job.Status.CompletionTime.Time) > ttl {
				// A pod still gated on this PMJ has not yet been through gate
				// release: deleting the PMJ now would strand it (its eventual
				// release becomes a cold start with no snapshot ref).  Defer
				// until the PodGate worker has processed the claimant.
				gated, err := r.hasGatedClaimant(ctx, job)
				if err != nil {
					return ctrl.Result{}, err
				}
				if gated {
					logger.Info("GC TTL expired but a gated pod still claims this PMJ; deferring deletion", "job", job.Name)
					return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
				}
				logger.Info("Garbage collecting completed PodMigrationJob", "job", job.Name)
				err = r.Delete(ctx, job)
				if err != nil && !apierrors.IsNotFound(err) {
					return ctrl.Result{}, err
				}
				return ctrl.Result{}, nil
			}
		}

		// Proactively clean up unassigned SucceededWithoutRestore PMJs if the parent workload has scaled down.
		if job.Status.Phase == pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore && !job.Status.Consumed {
			cleanedUp, err := r.cleanupScaleDownZombie(ctx, job)
			if err != nil {
				return ctrl.Result{}, err
			}
			if cleanedUp {
				return ctrl.Result{}, nil
			}

			// Only requeue at 1m for supported workloads (Deployment, ReplicaSet, StatefulSet) where scale-down cleanup can apply.
			kind := job.Labels[util.LabelParentKind]
			if kind == "Deployment" || kind == "ReplicaSet" || kind == "StatefulSet" {
				if job.Status.CompletionTime != nil {
					ttl := time.Minute * 30
					requeueIn := ttl - time.Since(job.Status.CompletionTime.Time)
					if requeueIn <= 1*time.Minute {
						return ctrl.Result{RequeueAfter: requeueIn}, nil
					}
				}
				return ctrl.Result{RequeueAfter: 1 * time.Minute}, nil
			}
		}

		if job.Status.CompletionTime != nil {
			ttl := time.Minute * 30
			requeueIn := ttl - time.Since(job.Status.CompletionTime.Time)
			if placementRecheck > 0 && placementRecheck < requeueIn {
				requeueIn = placementRecheck
			}
			return ctrl.Result{RequeueAfter: requeueIn}, nil
		}
		return ctrl.Result{}, nil
	}

	switch job.Status.Phase {
	case pmv1alpha1.PodMigrationJobPhasePending:
		var annotationUpdated bool
		// Capture PV Names, origin node name (and its machine type and version), and migration timeout before starting checkpoint (pod is guaranteed to exist).
		// A job waiting for the disruption budget checks the source again on every pass,
		// since the source can be deleted, replaced, or finish during the wait (#42).
		if len(job.Status.PVsToDetach) == 0 || job.Status.OriginNodeName == "" || (job.Annotations == nil || job.Annotations[util.AnnotationMigrationTimeout] == "") ||
			waitingForDisruptionBudget(job) {
			originPod := &corev1.Pod{}
			err = r.Get(ctx, types.NamespacedName{Namespace: req.Namespace, Name: podName}, originPod)
			if err != nil {
				if apierrors.IsNotFound(err) {
					logger.Info("Origin pod no longer exists in Pending state, failing migration job")
					job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseFailed
					now := metav1.Now()
					job.Status.CompletionTime = &now

					meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
						Type:               "Ready",
						Status:             metav1.ConditionFalse,
						Reason:             "PodNotFound",
						Message:            "Origin pod no longer exists in Pending state",
						ObservedGeneration: job.Generation,
					})

					if err := r.patchStatus(ctx, job, origJob); err != nil {
						return r.handleStatusError(ctx, err, "Failed to update job status to Failed on missing origin pod")
					}
					metrics.MarkPMJInactive(req.NamespacedName.String())
					metrics.RecordPhaseDuration("pending", time.Since(job.CreationTimestamp.Time).Seconds())
					metrics.RecordOutcome("failed")
					r.recordPodEvent(ctx, job, corev1.EventTypeWarning, "MigrationFailed", "Origin pod no longer exists in Pending state")
					return ctrl.Result{}, nil
				}
				logger.Error(err, "Failed to get origin pod for PV analysis in Pending state")
				return ctrl.Result{}, err
			}

			// If the pod was replaced with a new instance (UID changed), fail the migration job.
			if string(originPod.UID) != job.Spec.TargetPodUID {
				logger.Info("Origin pod UID mismatch in Pending state, failing migration job", "expectedUID", job.Spec.TargetPodUID, "actualUID", originPod.UID)
				job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseFailed
				now := metav1.Now()
				job.Status.CompletionTime = &now

				meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
					Type:               "Ready",
					Status:             metav1.ConditionFalse,
					Reason:             "PodNotFound",
					Message:            "Origin pod UID mismatch in Pending state",
					ObservedGeneration: job.Generation,
				})

				if err := r.patchStatus(ctx, job, origJob); err != nil {
					return r.handleStatusError(ctx, err, "Failed to update job status to Failed on origin pod UID mismatch")
				}
				metrics.MarkPMJInactive(req.NamespacedName.String())
				metrics.RecordPhaseDuration("pending", time.Since(job.CreationTimestamp.Time).Seconds())
				metrics.RecordOutcome("failed")
				r.recordPodEvent(ctx, job, corev1.EventTypeWarning, "MigrationFailed", "Origin pod UID mismatch in Pending state")
				return ctrl.Result{}, nil
			}

			// If origin pod entered terminal phase (Failed or Succeeded), fail fast immediately.
			// It has no running process left to checkpoint.
			if originPod.Status.Phase == corev1.PodFailed || originPod.Status.Phase == corev1.PodSucceeded {
				isShutdown := r.isOriginPodTerminatedDueToNodeShutdown(ctx, originPod)
				reason := "OriginPodTerminated"
				msg := fmt.Sprintf("Origin pod entered terminal phase %s before snapshotting could start", originPod.Status.Phase)
				eventMsg := fmt.Sprintf("Origin pod entered terminal phase %s", originPod.Status.Phase)
				logMsg := "Origin pod entered terminal phase in Pending state, failing migration job"
				if isShutdown {
					reason = "NodeShutdown"
					msg = "Origin pod was terminated due to node shutdown before snapshotting could start"
					eventMsg = "Origin pod terminated due to node shutdown"
					logMsg = "Origin pod terminated due to node shutdown in Pending state, failing migration job"
				}

				logger.Info(logMsg, "phase", originPod.Status.Phase, "reason", reason)
				job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseFailed
				now := metav1.Now()
				job.Status.CompletionTime = &now

				meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
					Type:               "Ready",
					Status:             metav1.ConditionFalse,
					Reason:             reason,
					Message:            msg,
					ObservedGeneration: job.Generation,
				})

				if err := r.patchStatus(ctx, job, origJob); err != nil {
					return r.handleStatusError(ctx, err, "Failed to update job status to Failed on origin pod termination")
				}
				metrics.MarkPMJInactive(req.NamespacedName.String())
				metrics.RecordPhaseDuration("pending", time.Since(job.CreationTimestamp.Time).Seconds())
				metrics.RecordOutcome("failed")
				r.recordPodEvent(ctx, job, corev1.EventTypeWarning, "MigrationFailed", eventMsg)
				return ctrl.Result{}, nil
			}

			if job.Status.OriginNodeName == "" && originPod.Spec.NodeName != "" {
				job.Status.OriginNodeName = originPod.Spec.NodeName
			}
			// The source node can be gone by the time the replacement is
			// released, so record its machine type and version now (#14).
			// Best effort; like OriginNodeName, they go out with the status
			// write that ends this pass.
			r.recordSourceNode(ctx, job, originPod.Spec.NodeName)

			if job.Annotations == nil {
				job.Annotations = make(map[string]string)
			}
			if job.Annotations[util.AnnotationMigrationTimeout] == "" {
				var rawTimeout string
				if originPod.Annotations != nil {
					rawTimeout = originPod.Annotations[util.AnnotationMigrationTimeout]
				}
				memBytes := util.CalculatePodMemoryRequest(originPod)
				calculated := util.CalculateMigrationTimeout(rawTimeout, memBytes, r.DefaultMigrationTimeout)
				// Record the timeout even when it is --migration-timeout, so
				// the job says what deadline it's held to (#330). Jobs the
				// controller creates carry it already; this covers a job
				// created by hand or by an earlier version.
				if v, ok := util.TimeoutAnnotationValue(calculated); ok {
					job.Annotations[util.AnnotationMigrationTimeout] = v
					annotationUpdated = true
					job.Status.Deadline = r.calculateDeadline(job)
				}
			}

			if len(job.Status.PVsToDetach) == 0 {
				var pvs []string
				for _, vol := range originPod.Spec.Volumes {
					if vol.PersistentVolumeClaim != nil {
						pvc := &corev1.PersistentVolumeClaim{}
						err := r.Get(ctx, types.NamespacedName{Namespace: req.Namespace, Name: vol.PersistentVolumeClaim.ClaimName}, pvc)
						if err != nil {
							if apierrors.IsNotFound(err) {
								logger.Info("PVC not found, skipping volume", "pvc", vol.PersistentVolumeClaim.ClaimName)
								continue
							}
							logger.Error(err, "Failed to get PVC for volume analysis", "pvc", vol.PersistentVolumeClaim.ClaimName)
							return ctrl.Result{}, err // Return error to trigger manager retry
						}
						if pvc.Spec.VolumeName != "" && isRWOAccessMode(pvc.Spec.AccessModes) {
							pvs = append(pvs, pvc.Spec.VolumeName)
						}
					}
				}
				job.Status.PVsToDetach = pvs
			}
		}

		if annotationUpdated {
			savedStatus := job.Status.DeepCopy()
			jobToUpdate := job.DeepCopy()
			if err := r.Update(ctx, jobToUpdate); err != nil {
				return r.handleStatusError(ctx, err, "Failed to update timeout annotation on PMJ in Pending phase")
			}
			job.ObjectMeta = *jobToUpdate.ObjectMeta.DeepCopy()
			job.Status = *savedStatus
			origJob.ObjectMeta = *jobToUpdate.ObjectMeta.DeepCopy()
		}

		// Check the disruption budget before the checkpoint (#42).
		if r.BudgetChecker != nil && !skipsDisruptionBudgetCheck(job) {
			res, proceed, err := r.checkDisruptionBudget(ctx, job, origJob, podName)
			if err != nil {
				return r.handleStatusError(ctx, err, "Failed to record the disruption budget check")
			}
			if !proceed {
				return res, nil
			}
		}

		job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseSnapshotting
		now := metav1.Now()
		job.Status.SnapshottingStartTime = &now
		job.Status.Deadline = r.calculateDeadline(job)
		meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
			Type:               "Ready",
			Status:             metav1.ConditionFalse,
			Reason:             "Snapshotting",
			Message:            "Taking pod snapshot",
			ObservedGeneration: job.Generation,
		})
		err = r.patchStatus(ctx, job, origJob)
		if err != nil {
			return r.handleStatusError(ctx, err, "Failed to update job status to Snapshotting")
		}
		metrics.RecordPhaseDuration("pending", time.Since(job.CreationTimestamp.Time).Seconds())
		metrics.MarkPMJActive(req.NamespacedName.String())
		r.recordPodEvent(ctx, job, corev1.EventTypeNormal, "MigrationStarted", "Pod migration started by PodMigrationJob %s", job.Name)
		return ctrl.Result{Requeue: true}, nil

	case pmv1alpha1.PodMigrationJobPhaseSnapshotting:
		// Fence the source before its checkpoint is triggered (#131).
		if err := r.fenceSource(ctx, job, origJob); err != nil {
			if reason, message, failed := r.fenceFailure(job, err); failed {
				return r.failSnapshotting(ctx, req, job, origJob, reason, message)
			}
			return r.handleStatusError(ctx, err, "Failed to fence the source before its checkpoint")
		}
		// A source deleted outright, for example force-deleted by a drain
		// past its timeout, or replaced under its name, has nothing left to
		// checkpoint (#295). Fail now, as for a source that finished, rather
		// than wait out the migration timeout with the replacement gated.
		if res, failed, err := r.failIfSourceGoneMidCheckpoint(ctx, req, job, origJob); failed || err != nil {
			return res, err
		}
		// Note: a same-IP engine (such as CRIU) must wait for EndpointSlice
		// serving: false before checkpointing (#146 C4), so in-flight traffic drains.
		res, err := r.getSnapshotProvider(job).EnsureTrigger(ctx, job, podName)
		if err != nil {
			if reason, message, failed := r.triggerFailure(job, err); failed {
				return r.failSnapshotting(ctx, req, job, origJob, reason, message)
			}
			return ctrl.Result{}, err
		}
		if res.Requeue || res.RequeueAfter != 0 {
			return res, nil
		}

		// Monitor snapshot readiness via the pluggable SnapshotProvider
		snapStatus, err := r.getSnapshotProvider(job).CheckStatus(ctx, job, podName)
		if err != nil {
			logger.Error(err, "Failed to check snapshot status")
			return ctrl.Result{}, err
		}
		lastSnapStatus = snapStatus

		switch snapStatus.Phase {
		case snapshot.PhaseFailed, snapshot.PhaseRefused:
			// If the snapshot provider does not supply a specific failure reason, fall back
			// to SnapshotRefused (for providers/engines returning PhaseRefused with an empty reason)
			// or SnapshotFailed. Note that GKEProvider sets SnapshotTriggerFailed or SnapshotFailed directly.
			reason := snapStatus.Reason
			if reason == "" {
				if snapStatus.Phase == snapshot.PhaseRefused {
					reason = "SnapshotRefused"
				} else {
					reason = "SnapshotFailed"
				}
			}
			logger.Info("Snapshot provider reported terminal failure, transitioning to Failed", "phase", snapStatus.Phase, "reason", reason, "message", snapStatus.Message)
			_ = r.getSnapshotProvider(job).Cleanup(ctx, job, podName)
			job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseFailed
			now := metav1.Now()
			job.Status.CompletionTime = &now
			meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
				Type:               "Ready",
				Status:             metav1.ConditionFalse,
				Reason:             reason,
				Message:            snapStatus.Message,
				ObservedGeneration: job.Generation,
			})
			err = r.patchStatus(ctx, job, origJob)
			if err != nil {
				return r.handleStatusError(ctx, err, "Failed to update job status to Failed on snapshot failure")
			}
			metrics.MarkPMJInactive(req.NamespacedName.String())
			metrics.RecordOutcome("failed")
			r.recordPreviousPhaseDuration(job, pmv1alpha1.PodMigrationJobPhaseSnapshotting)
			r.recordPodEvent(ctx, job, corev1.EventTypeWarning, "MigrationFailed", "Snapshot failed: %s - %s", reason, snapStatus.Message)
			return ctrl.Result{}, nil

		case snapshot.PhaseReady:
			logger.Info("GKE PodSnapshot is Ready, transitioning to Evicting phase", "snapshot", snapStatus.SnapshotRef)
			now := metav1.Now()
			job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseEvicting
			job.Status.EvictingStartTime = &now
			job.Status.SnapshotRef = snapStatus.SnapshotRef
			job.Status.Deadline = r.calculateDeadline(job)
			meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
				Type:               "Ready",
				Status:             metav1.ConditionFalse,
				Reason:             "Evicting",
				Message:            "Snapshot durable; waiting for origin pod eviction and volume detachment",
				ObservedGeneration: job.Generation,
			})
			err = r.patchStatus(ctx, job, origJob)
			if err != nil {
				return r.handleStatusError(ctx, err, "Failed to update job status to Evicting")
			}
			metrics.MarkPMJActive(req.NamespacedName.String())
			r.recordPreviousPhaseDuration(job, pmv1alpha1.PodMigrationJobPhaseSnapshotting)
			r.recordPodEvent(ctx, job, corev1.EventTypeNormal, "CheckpointReady", "Snapshot %s is ready for migration", snapStatus.SnapshotRef)
			return ctrl.Result{Requeue: true}, nil

		case snapshot.PhaseInProgress:
			// A snapshot being deleted never becomes restorable (#265).
			if snapStatus.Reason == snapshot.ReasonSnapshotDeleting {
				return r.failSnapshotDeleting(ctx, req, job, origJob, snapStatus)
			}
			// Nor does one that was seen and is gone (#269). One never seen
			// may not be created yet, and the job waits for it.
			if gone, err := r.snapshotGone(ctx, job, snapStatus); err != nil {
				return ctrl.Result{}, err
			} else if gone {
				return r.failSnapshotGone(ctx, req, job, origJob)
			}
			// If origin pod entered terminal phase (Failed or Succeeded) while snapshotting, fail fast.
			// It has no running process left to checkpoint.
			originPod := &corev1.Pod{}
			if err := r.Get(ctx, types.NamespacedName{Namespace: req.Namespace, Name: podName}, originPod); err == nil {
				if originPod.Status.Phase == corev1.PodFailed || originPod.Status.Phase == corev1.PodSucceeded {
					isShutdown := r.isOriginPodTerminatedDueToNodeShutdown(ctx, originPod)
					reason := "OriginPodTerminated"
					msg := fmt.Sprintf("Origin pod entered terminal phase %s during snapshotting", originPod.Status.Phase)
					eventMsg := fmt.Sprintf("Origin pod entered terminal phase %s during snapshotting", originPod.Status.Phase)
					logMsg := "Origin pod entered terminal phase during snapshotting, failing migration job"
					if isShutdown {
						reason = "NodeShutdown"
						msg = "Origin pod was terminated due to node shutdown during snapshotting"
						eventMsg = "Origin pod terminated due to node shutdown during snapshotting"
						logMsg = "Origin pod terminated due to node shutdown during snapshotting, failing migration job"
					}

					logger.Info(logMsg, "phase", originPod.Status.Phase, "reason", reason)
					_ = r.getSnapshotProvider(job).Cleanup(ctx, job, podName)
					job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseFailed
					now := metav1.Now()
					job.Status.CompletionTime = &now
					meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
						Type:               "Ready",
						Status:             metav1.ConditionFalse,
						Reason:             reason,
						Message:            msg,
						ObservedGeneration: job.Generation,
					})
					err = r.patchStatus(ctx, job, origJob)
					if err != nil {
						return r.handleStatusError(ctx, err, "Failed to update job status to Failed on origin pod termination during snapshotting")
					}
					metrics.MarkPMJInactive(req.NamespacedName.String())
					metrics.RecordOutcome("failed")
					r.recordPreviousPhaseDuration(job, pmv1alpha1.PodMigrationJobPhaseSnapshotting)
					r.recordPodEvent(ctx, job, corev1.EventTypeWarning, "MigrationFailed", eventMsg)
					return ctrl.Result{}, nil
				}
			}

			cond := metav1.Condition{
				Type:               "Ready",
				Status:             metav1.ConditionFalse,
				Reason:             snapStatus.Reason,
				Message:            snapStatus.Message,
				ObservedGeneration: job.Generation,
			}
			condChanged := meta.SetStatusCondition(&job.Status.Conditions, cond)
			refChanged := false
			if snapStatus.SnapshotRef != "" && job.Status.SnapshotRef != snapStatus.SnapshotRef {
				job.Status.SnapshotRef = snapStatus.SnapshotRef
				refChanged = true
			}
			// Record that the snapshot exists, as evidence for #269 that a
			// later miss means it's gone.
			observedChanged := recordSnapshotObserved(job, snapStatus, refChanged)
			if condChanged || refChanged || observedChanged {
				if err := r.patchStatus(ctx, job, origJob); err != nil {
					return r.handleStatusError(ctx, err, "Failed to update snapshot status in progress")
				}
			}
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}

	case pmv1alpha1.PodMigrationJobPhaseEvicting:
		// Ensure EvictingStartTime is initialized
		if job.Status.EvictingStartTime == nil {
			startTime := metav1.Now()
			if job.Annotations != nil {
				if s := job.Annotations[util.AnnotationEvictingSince]; s != "" {
					if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
						startTime = metav1.NewTime(t)
					} else if t, err := time.Parse(time.RFC3339, s); err == nil {
						startTime = metav1.NewTime(t)
					}
				}
			}
			job.Status.EvictingStartTime = &startTime
			job.Status.Deadline = r.calculateDeadline(job)
			if err := r.patchStatus(ctx, job, origJob); err != nil {
				return r.handleStatusError(ctx, err, "Failed to initialize EvictingStartTime")
			}
		}

		// Proactively clean up the manual trigger once the PMJ is durably Evicting.
		// This frees the target pod lock in the snapshot agent for sequential 2-hop migrations,
		// and runs idempotently without risk of trigger re-creation on Status().Update retry.
		_ = r.getSnapshotProvider(job).Cleanup(ctx, job, podName)

		// 4.2. Wait for external drain to evict origin Pod, or invoke PDB-safe eviction fallback
		pod := &corev1.Pod{}
		err = r.Get(ctx, types.NamespacedName{Namespace: req.Namespace, Name: podName}, pod)
		podExists := true
		if err != nil {
			if apierrors.IsNotFound(err) {
				podExists = false
			} else {
				logger.Error(err, "Failed to get origin pod")
				return ctrl.Result{}, err
			}
		}

		if podExists && string(pod.UID) == job.Spec.TargetPodUID {
			if job.Status.OriginNodeName == "" && pod.Spec.NodeName != "" {
				job.Status.OriginNodeName = pod.Spec.NodeName
				if err := r.patchStatus(ctx, job, origJob); err != nil {
					return r.handleStatusError(ctx, err, "Failed to persist OriginNodeName in Evicting phase")
				}
			}

			// If the origin pod is already terminating through its grace period, wait for deletion
			if pod.DeletionTimestamp != nil {
				// An external evictor (kubectl drain, node upgrade) may have won the race to evict the
				// checkpointed pod with the pod's full grace period. Shorten it through the eviction
				// subresource (a Spot preemption job: a direct delete, #305): the API server skips PDB
				// checks for terminating pods, and a delete can only shorten, never extend, a pending
				// grace period. Best effort: on failure the pod still terminates on its original grace
				// period.
				if pod.DeletionGracePeriodSeconds != nil && *pod.DeletionGracePeriodSeconds > postCheckpointEvictionGracePeriodSeconds {
					logger.Info("Shortening termination grace period of checkpointed origin pod", "pod", podName,
						"fromSeconds", *pod.DeletionGracePeriodSeconds, "toSeconds", postCheckpointEvictionGracePeriodSeconds)
					if err := r.removeCheckpointedSource(ctx, job, pod); err != nil && !apierrors.IsNotFound(err) {
						logger.Error(err, "Failed to shorten origin pod termination grace period", "pod", podName)
					}
				}
				logger.Info("Origin pod is already terminating; waiting for deletion", "pod", podName)
				if job.Annotations == nil {
					job.Annotations = make(map[string]string)
				}
				if job.Annotations[util.AnnotationEvictingSince] == "" {
					// Status must be flushed above this line before calling r.Update on the main resource.
					job.Annotations[util.AnnotationEvictingSince] = time.Now().Format(time.RFC3339Nano)
					_ = r.Update(ctx, job)
				}
				return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
			}

			// Pod still exists and is the target pod.
			// Stamp evicting-since on first pass to anchor phase duration metrics and eviction budget tracking,
			// then immediately invoke the PDB-safe eviction subresource.
			evictingSinceStr := job.Annotations[util.AnnotationEvictingSince]
			if evictingSinceStr == "" {
				if job.Annotations == nil {
					job.Annotations = make(map[string]string)
				}
				job.Annotations[util.AnnotationEvictingSince] = time.Now().Format(time.RFC3339Nano)
				logger.Info("Recording evicting start time and marking origin pod for eviction", "pod", podName)
				r.recordPodEvent(ctx, job, corev1.EventTypeNormal, "EvictedForMigration", "Origin pod marked for eviction following successful checkpoint")
				if err := r.Update(ctx, job); err != nil {
					return ctrl.Result{}, err
				}
				return ctrl.Result{Requeue: true}, nil
			}

			// A Spot preemption job deletes the source directly (#305), so
			// neither a budget nor an admission policy on evictions can hold
			// it. A Conflict is the UID precondition failing: the name now
			// belongs to another pod, so the source is gone, and the next
			// pass sees the new UID and moves on.
			if isSpotPreemptionJob(job) {
				logger.Info("Deleting checkpointed origin pod of a Spot preemption job", "pod", podName,
					"gracePeriodSeconds", postCheckpointEvictionGracePeriodSeconds)
				err = r.removeCheckpointedSource(ctx, job, pod)
				if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
					logger.Error(err, "Failed to delete origin pod of a Spot preemption job")
					return ctrl.Result{}, err
				}
				return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
			}

			logger.Info("Requesting PDB-safe origin pod eviction", "pod", podName,
				"gracePeriodSeconds", postCheckpointEvictionGracePeriodSeconds)
			err = r.removeCheckpointedSource(ctx, job, pod)
			switch {
			case err == nil || apierrors.IsNotFound(err):
				logger.Info("Successfully initiated PDB-safe pod eviction", "pod", podName)
				condPDB := metav1.Condition{
					Type:               "BlockedByPDB",
					Status:             metav1.ConditionFalse,
					Reason:             "EvictionInitiated",
					Message:            "Origin pod eviction accepted by eviction subresource",
					ObservedGeneration: job.Generation,
				}
				condMisconfig := metav1.Condition{
					Type:               "EvictionMisconfigured",
					Status:             metav1.ConditionFalse,
					Reason:             "EvictionInitiated",
					Message:            "Origin pod eviction accepted by eviction subresource",
					ObservedGeneration: job.Generation,
				}
				updatedPDB := meta.SetStatusCondition(&job.Status.Conditions, condPDB)
				updatedMisconfig := meta.SetStatusCondition(&job.Status.Conditions, condMisconfig)
				if updatedPDB || updatedMisconfig {
					if updateErr := r.patchStatus(ctx, job, origJob); updateErr != nil {
						return r.handleStatusError(ctx, updateErr, "Failed to update status on clearing eviction blockage conditions")
					}
				}
				return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
			case apierrors.IsTooManyRequests(err) || apierrors.IsConflict(err):
				logger.Info("Pod eviction delayed by PodDisruptionBudget (429/409); waiting for budget", "pod", podName)
				cond := metav1.Condition{
					Type:               "BlockedByPDB",
					Status:             metav1.ConditionTrue,
					Reason:             "PDBBudgetExhausted",
					Message:            "Origin pod eviction delayed by PodDisruptionBudget; waiting for budget",
					ObservedGeneration: job.Generation,
				}
				if meta.SetStatusCondition(&job.Status.Conditions, cond) {
					if updateErr := r.patchStatus(ctx, job, origJob); updateErr != nil {
						return r.handleStatusError(ctx, updateErr, "Failed to update status on BlockedByPDB condition")
					}
				}
				return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
			// The API server's multi-PDB rejection is a 500 with no Reason, so
			// IsInternalError matches it only via its unknown-reason + HTTP 500
			// fallback. A strict match on StatusReasonInternalError would send it to
			// the default branch. Pinned by
			// TestPodMigrationJobReconciler_Evicting_ReasonlessMultiPDB500_SetsEvictionMisconfigured (#43).
			case apierrors.IsInternalError(err):
				logger.Error(err, "Pod eviction failed with 500 InternalServerError (check if pod is covered by multiple conflicting PDBs)", "pod", podName)
				cond := metav1.Condition{
					Type:               "EvictionMisconfigured",
					Status:             metav1.ConditionTrue,
					Reason:             "MultiplePDBsOrInternalError",
					Message:            "Origin pod eviction failed with 500 InternalServerError; check if pod is covered by multiple conflicting PDBs",
					ObservedGeneration: job.Generation,
				}
				if meta.SetStatusCondition(&job.Status.Conditions, cond) {
					if updateErr := r.patchStatus(ctx, job, origJob); updateErr != nil {
						return r.handleStatusError(ctx, updateErr, "Failed to update status on EvictionMisconfigured condition")
					}
				}
				return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
			default:
				logger.Error(err, "Failed to evict origin pod via eviction subresource")
				return ctrl.Result{}, err
			}
		}

		// The origin pod is gone (or was replaced by a pod with a different UID), so any
		// eviction blockage recorded earlier no longer holds. The pod is frequently removed
		// by an external drain's own eviction call rather than by our fallback, in which
		// case the clearing path above never runs and a stale BlockedByPDB /
		// EvictionMisconfigured condition would be reported on a job that went on to
		// succeed. Retract those conditions before advancing.
		if r.clearEvictionBlockageConditions(job) {
			if err := r.patchStatus(ctx, job, origJob); err != nil {
				return r.handleStatusError(ctx, err, "Failed to update status on retracting eviction blockage conditions")
			}
		}

		// Once the origin Pod is gone after eviction, clean up trigger
		if err := r.getSnapshotProvider(job).Cleanup(ctx, job, podName); err != nil {
			return ctrl.Result{}, err
		}

		// 4.3. Wait for volume detachment from GCE node using VolumeAttachment API
		if len(job.Status.PVsToDetach) > 0 {
			detached, err := areOriginVolumesDetached(ctx, r.Client, job.Status.OriginNodeName, job.Status.PVsToDetach)
			if err != nil {
				logger.Error(err, "Failed to check VolumeAttachments for PV detachment", "pvs", job.Status.PVsToDetach)
				return ctrl.Result{}, err
			}

			if !detached {
				cond := metav1.Condition{
					Type:               "Ready",
					Status:             metav1.ConditionFalse,
					Reason:             ReasonWaitingForVolumeDetach,
					Message:            fmt.Sprintf("Waiting for PVs to detach: %v", job.Status.PVsToDetach),
					ObservedGeneration: job.Generation,
				}
				if meta.SetStatusCondition(&job.Status.Conditions, cond) {
					if updateErr := r.patchStatus(ctx, job, origJob); updateErr != nil {
						return r.handleStatusError(ctx, updateErr, "Failed to update status on volume detach wait")
					}
				}
				// Requeue in 3 seconds to check again
				return ctrl.Result{RequeueAfter: 3 * time.Second}, nil
			}
			logger.Info("All volumes detached successfully")
		}

		// 4.4. Once all PVs are detached, transition the PMJ phase to Restoring.
		job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseRestoring
		restoringNow := metav1.Now()
		job.Status.RestoringStartTime = &restoringNow
		job.Status.Deadline = r.calculateDeadline(job)
		meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
			Type:               "Ready",
			Status:             metav1.ConditionFalse,
			Reason:             "RestoringState",
			Message:            "Snapshot durable and PVs detached; waiting for replacement pod restore",
			ObservedGeneration: job.Generation,
		})
		err = r.patchStatus(ctx, job, origJob)
		if err != nil {
			return r.handleStatusError(ctx, err, "Failed to update job status to Restoring")
		}
		metrics.MarkPMJActive(req.NamespacedName.String())
		r.recordPreviousPhaseDuration(job, pmv1alpha1.PodMigrationJobPhaseEvicting)
		if fenced := meta.FindStatusCondition(job.Status.Conditions, ConditionSourceFenced); fenced != nil && fenced.Status == metav1.ConditionTrue {
			metrics.RecordSourceFencedDuration("migrated", time.Since(fenced.LastTransitionTime.Time).Seconds())
		}
		logger.Info("PodMigrationJob transitioned to Restoring phase", "pod", podName)
		if err := r.removeSourceFenceFinalizer(ctx, job, origJob); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil

	case pmv1alpha1.PodMigrationJobPhaseRestoring:
		// 1. Ensure RestoringStartTime is initialized, and keep status.deadline aligned
		// with RestoringStartTime + restoreCeiling() when the pod gate resets RestoringStartTime on consumption.
		if job.Status.RestoringStartTime == nil {
			now := metav1.Now()
			job.Status.RestoringStartTime = &now
			job.Status.Deadline = r.calculateDeadline(job)
			if err := r.patchStatus(ctx, job, origJob); err != nil {
				return r.handleStatusError(ctx, err, "Failed to initialize RestoringStartTime")
			}
			origJob = job.DeepCopy()
		} else if expectedDeadline := r.calculateDeadline(job); expectedDeadline != nil && job.Status.Deadline != nil && !job.Status.Deadline.Equal(expectedDeadline) {
			job.Status.Deadline = expectedDeadline
			if err := r.patchStatus(ctx, job, origJob, client.MergeFromWithOptimisticLock{}); err != nil {
				return r.handleStatusError(ctx, err, "Failed to update deadline in Restoring phase")
			}
			origJob = job.DeepCopy()
		}

		// An earlier version of the pod gate found no node that could
		// restore the checkpoint (C8, #14) and holds the replacement:
		// conclude without a restore, as recorded, and the gate then releases
		// it cold. This comes before the restore ceiling, which waits for a
		// gated replacement. The patch checks the resourceVersion, so a stale
		// view can't conclude a job whose replacement the gate has since
		// released with a restore order.
		if cond, held := noCompatibleNode(job); held {
			logger.Info("No node can restore the checkpoint; concluding without a restore", "job", job.Name)
			orig := job.DeepCopy()
			if err := r.markSucceededWithoutRestore(ctx, job, orig, ReasonNoCompatibleNode, cond.Message, client.MergeFromWithOptimisticLock{}); err != nil {
				// Nothing was written, so the invariant checks after this
				// reconcile must see the job as it is, not concluded.
				*job = *orig
				return r.handleStatusError(ctx, err, "Failed to update job status to SucceededWithoutRestore on NoCompatibleNode")
			}
			metrics.RecordRestoreVerdict(r.jobEngine(job).Name(), "no_compatible_node")
			r.eventf(job, corev1.EventTypeWarning, ReasonNoCompatibleNode, "%s", cond.Message)
			return ctrl.Result{}, nil
		}

		// The pod gate found the job's snapshot being deleted (#265) or gone
		// (#269) and holds the replacement rather than order a restore from
		// it. Conclude without a restore, with the gate's reason, and the
		// gate then releases it cold. This only applies while no replacement
		// was actually released, and it comes before the restore ceiling,
		// which waits for a gated replacement forever. The patch checks the
		// resourceVersion, so a stale view can't conclude a job that changed
		// since.
		if cond, held := snapshotUnrestorableHold(job); held {
			released, err := r.replacementReleased(ctx, job)
			if err != nil {
				logger.Error(err, "Couldn't tell whether the replacement was released; not concluding for the unrestorable snapshot yet", "job", job.Name)
			} else if !released {
				logger.Info("The job's snapshot can't be restored; concluding without a restore", "job", job.Name, "snapshot", job.Status.SnapshotRef, "reason", cond.Reason)
				reason, message := cond.Reason, cond.Message
				orig := job.DeepCopy()
				if err := r.markSucceededWithoutRestore(ctx, job, orig, reason, message, client.MergeFromWithOptimisticLock{}); err != nil {
					*job = *orig
					return r.handleStatusError(ctx, err, "Failed to update job status to SucceededWithoutRestore for an unrestorable snapshot")
				}
				metrics.RecordRestoreVerdict(r.jobEngine(job).Name(), unrestorableVerdict(reason))
				r.eventf(job, corev1.EventTypeWarning, reason, "%s", message)
				return ctrl.Result{}, nil
			}
		}

		// The pod gate released the replacement with the restore's node
		// constraints, and it's still unscheduled past the placement
		// deadline (C8, #14): if a node without them could take it, or once
		// the restore ceiling has passed, conclude without a restore, and
		// delete it for its ReplicaSet or StatefulSet to recreate. This comes
		// before the restore ceiling, so that the job concludes
		// PlacementTimeout, not RestoreTimeout.
		if res, handled, err := r.placementBackstop(ctx, job); handled || err != nil {
			return res, err
		}

		// 2. Safety ceiling measured from RestoringStartTime: 5 minutes, plus
		// the stabilization window. Having no verdict by then isn't a
		// success (C6).
		restoreCeiling := r.restoreCeiling()
		if time.Since(job.Status.RestoringStartTime.Time) > restoreCeiling {
			// A crash first OBSERVED after the ceiling is still a crash.  The
			// ceiling sits above the pod fetch, so without this check a
			// Consumed PMJ walks straight into SucceededWithoutRestore having
			// never looked at its pod: success is recorded, nothing is
			// deleted, and the pod stays wedged forever.  A controller
			// restart, a leader handoff, or an evacuation backlog is all it
			// takes to push first observation past five minutes — and an
			// evacuation backlog is the very scenario this feature was filed
			// for.
			//
			// Deliberately no Ready gate here, unlike step 5: this is reached
			// only after five minutes with the migration unconcluded, and the
			// verdict is taken from a live read rather than the cache, so a
			// pod that has since recovered classifies FailureNone and falls
			// through to the normal conclusion below.
			if job.Status.Consumed {
				crashedPod, verdict, err := r.classifyRecordedPodLive(ctx, job)
				if err != nil {
					return ctrl.Result{}, err
				}
				if verdict.Class == restore.FailureFatal {
					logger.Info("Restore crash observed after the 5m ceiling; running the cold-start fallback instead of concluding SucceededWithoutRestore",
						"job", job.Name, "pod", crashedPod.Name)
					return r.concludeRestoreCrash(ctx, req, job, origJob, crashedPod, verdict)
				}
				if crashedPod != nil {
					now := time.Now()
					if readySince, ok := effectiveReadySince(crashedPod, job, now); ok {
						restarts, _ := containerRestarts(crashedPod)
						if restarts == 0 && (r.RestoreStabilizationWindow <= 0 || now.Sub(readySince) >= r.RestoreStabilizationWindow) {
							eng := r.jobEngine(job)
							restoreV, err := r.restoreVerdict(ctx, job, crashedPod, eng)
							if err != nil {
								logger.Error(err, "Failed to get the engine's restore verdict for the replacement pod", "engine", eng.Name())
								return ctrl.Result{}, err
							}
							if restoreV.Outcome == engine.Restored {
								logger.Info("Replacement pod is healthy and Ready past the stabilization window at restore ceiling; concluding restored",
									"job", job.Name, "pod", crashedPod.Name, "readySince", readySince)
								r.fallbackEventChecks.Delete(req.NamespacedName.String())
								return r.concludeRestored(ctx, req, job, origJob, crashedPod, eng.Name(), restoreV)
							}
						}
					}
				}
			}

			// The ceiling exists to catch replacement pods that started but never
			// consumed the snapshot.  A pod still held by its scheduling gate has
			// not started at all — it is waiting on the single PodGate worker,
			// whose queue can exceed 5 minutes during large drains.  Flipping to
			// SucceededWithoutRestore here would silently discard a durable
			// snapshot, so defer while a gated claimant exists.
			if !job.Status.Consumed {
				gated, err := r.hasGatedClaimant(ctx, job)
				if err != nil {
					return ctrl.Result{}, err
				}
				if gated {
					logger.Info("Restore timeout reached but replacement pod is still gated awaiting release; deferring",
						"job", job.Name)
					// The deferral is unbounded by design (a gated pod cannot have
					// started), so it must be visible: operators can alert on this
					// condition if a wedged PodGate worker holds PMJs here.
					// The patch checks the resourceVersion: a merge patch replaces
					// the conditions list as a whole, and a stale view must not
					// drop a condition written since, such as the pod gate's
					// RestorePlacement record (#14).
					before := job.DeepCopy()
					if meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
						Type:               "Ready",
						Status:             metav1.ConditionFalse,
						Reason:             "WaitingOnGateRelease",
						Message:            "Restore ceiling reached but replacement pod is still gated awaiting the PodGate worker",
						ObservedGeneration: job.Generation,
					}) {
						if updateErr := r.patchStatus(ctx, job, before, client.MergeFromWithOptimisticLock{}); updateErr != nil {
							*job = *before
							return r.handleStatusError(ctx, updateErr, "Failed to update status on WaitingOnGateRelease condition")
						}
					}
					return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
				}
			}
			logger.Info("Restore ceiling reached, marking SucceededWithoutRestore", "job", job.Name, "pod", podName, "ceiling", restoreCeiling)
			message := "Restore timed out after 5 minutes"
			if restoreCeiling != restoreTimeout {
				message = fmt.Sprintf("Restore timed out after %s", restoreCeiling)
			}
			// As above, a stale view must not conclude the job, or drop a
			// condition written since: the pod gate may have released the
			// replacement with the restore's node constraints. The placement
			// backstop above handles that pod, and after this conclusion
			// recreateUnplacedAfterRestoreTimeout finds it by that record.
			before := job.DeepCopy()
			if err := r.markSucceededWithoutRestore(ctx, job, before, reasonRestoreTimeout, message, client.MergeFromWithOptimisticLock{}); err != nil {
				*job = *before
				return r.handleStatusError(ctx, err, "Failed to update job status to SucceededWithoutRestore on restore timeout")
			}
			metrics.RecordRestoreVerdict(r.jobEngine(job).Name(), "timeout")
			return ctrl.Result{}, nil
		}

		// 2. Wait until replacement pod has claimed the PMJ at the gate
		if !job.Status.Consumed || job.Status.RestoredPodUID == "" || job.Status.RestoredPodName == "" {
			logger.Info("PMJ is Restoring but not yet consumed by a replacement pod; waiting...", "job", job.Name)
			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}

		// 3. Fetch replacement pod by Name
		replacementPod := &corev1.Pod{}
		err = r.Get(ctx, types.NamespacedName{Namespace: req.Namespace, Name: job.Status.RestoredPodName}, replacementPod)
		if err != nil {
			if apierrors.IsNotFound(err) {
				logger.Info("Replacement pod not found yet; waiting...", "pod", job.Status.RestoredPodName)
				return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
			}
			logger.Error(err, "Failed to get replacement pod in Restoring phase")
			return ctrl.Result{}, err
		}

		// 4. Strict UID Assertion: Ensure we are evaluating the exact pod instance that adopted the snapshot
		if string(replacementPod.UID) != job.Status.RestoredPodUID {
			logger.Info("Pod with name exists but UID mismatch (replacement pod was recreated)",
				"expectedUID", job.Status.RestoredPodUID, "actualUID", replacementPod.UID)

			const (
				mismatchGracePeriod = 30 * time.Second
				clockSkewTolerance  = 10 * time.Second
			)
			mismatchSinceStr := job.Annotations[util.AnnotationMismatchSince]
			if mismatchSinceStr == "" {
				if job.Annotations == nil {
					job.Annotations = make(map[string]string)
				}
				job.Annotations[util.AnnotationMismatchSince] = time.Now().Format(time.RFC3339)
				if err := r.Update(ctx, job); err != nil {
					return ctrl.Result{}, err
				}
				return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
			}

			mismatchSince, err := time.Parse(time.RFC3339, mismatchSinceStr)
			if err != nil || time.Since(mismatchSince) > (mismatchGracePeriod+clockSkewTolerance) {
				logger.Info("Replacement pod UID mismatch persisted > 30s (+ skew tolerance); fast-failing to SucceededWithoutRestore", "job", job.Name)
				job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore
				now := metav1.Now()
				job.Status.CompletionTime = &now
				meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
					Type:               "Restored",
					Status:             metav1.ConditionFalse,
					Reason:             "ReplacementPodMismatch",
					Message:            "Replacement pod was deleted and recreated (UID mismatch persisted > 30s)",
					ObservedGeneration: job.Generation,
				})
				meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
					Type:               "Ready",
					Status:             metav1.ConditionTrue,
					Reason:             "ReplacementPodMismatch",
					Message:            "Workload recreated with new instance; migration tracking concluded",
					ObservedGeneration: job.Generation,
				})
				if err := r.patchStatus(ctx, job, origJob); err != nil {
					return r.handleStatusError(ctx, err, "Failed to update status on replacement pod mismatch")
				}
				metrics.MarkPMJInactive(req.NamespacedName.String())
				metrics.RecordOutcome("failed")
				r.recordPreviousPhaseDuration(job, pmv1alpha1.PodMigrationJobPhaseRestoring)
				r.recordPodEvent(ctx, job, corev1.EventTypeWarning, "MigrationFailed", "Workload was recreated with replacement pod UID %s before restore completed", replacementPod.UID)
				return ctrl.Result{}, nil
			}

			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}

		// 4a. Self-healing mismatch-since cleanup: if a previous UID mismatch set
		// AnnotationMismatchSince, clear it now that the replacement pod matches the recorded consumer UID.
		if job.Annotations != nil && job.Annotations[util.AnnotationMismatchSince] != "" {
			delete(job.Annotations, util.AnnotationMismatchSince)
			if err := r.Update(ctx, job); err != nil {
				logger.Error(err, "Failed to clear mismatch-since annotation on PMJ")
				return ctrl.Result{}, err
			}
			// Refresh origJob so subsequent status patches in this reconcile loop (e.g. terminal transitions forcing optimistic locking) carry the fresh resourceVersion.
			origJob = job.DeepCopy()
		}

		// 4b. Self-healing GateReleased: if the consumer pod has been un-gated
		// (scheduling gate removed) but GateReleased was not recorded on PMJ status
		// (e.g. due to a transient Conflict during PodGate reconciliation), stamp GateReleased=true.
		if !job.Status.GateReleased && !podHasMigrationGate(replacementPod) {
			logger.Info("Self-healing GateReleased on PMJ status for un-gated replacement pod",
				"job", job.Name, "pod", replacementPod.Name)
			job.Status.GateReleased = true
			if err := r.patchStatus(ctx, job, origJob); err != nil {
				return r.handleStatusError(ctx, err, "Failed to self-heal GateReleased on PMJ status")
			}
			origJob = job.DeepCopy()
		}

		// 5. Restore-crash detection, for a pod that is NOT yet Ready.
		//
		// The Ready gate is load-bearing twice over.  A Ready pod is running,
		// so by definition its containers started and no verdict here could be
		// about the restore; letting it through means a stale start failure
		// anywhere in its history can either delete it (Fatal) or pin it in the
		// 2s Unrecognized requeue loop forever (Unrecognized), since nothing
		// below step 7 ever runs for it.  A Ready pod instead falls through to
		// step 7, which is the path that can actually conclude it.
		//
		// This MUST also stay below the strict UID assertion above: the matched
		// branch DELETES this pod, so it must be impossible to reach with any
		// pod other than the exact instance this PMJ restored.  The self-healing
		// steps 4a/4b in between are safe to interleave — they only touch PMJ
		// status and annotations, never pod identity — but nothing that
		// reassigns replacementPod may be added between the assertion and here.
		if !isPodReady(replacementPod) {
			switch verdict := restore.Classify(replacementPod, r.restoreEngines(job)...); verdict.Class {
			case restore.FailureFatal:
				// The cached verdict only nominates a candidate.  Confirm it
				// against the API server before acting: the informer cache can
				// trail a pod that has already recovered, and the remedy here
				// is destroying it.
				livePod, liveVerdict, err := r.classifyRecordedPodLive(ctx, job)
				if err != nil {
					return ctrl.Result{}, err
				}
				if liveVerdict.Class != restore.FailureFatal {
					logger.Info("Cached restore-crash verdict not confirmed by a live read; taking no action",
						"pod", job.Status.RestoredPodName, "cachedSignature", verdict.Signature)
					return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
				}
				return r.concludeRestoreCrash(ctx, req, job, origJob, livePod, liveVerdict)

			case restore.FailureUnrecognized:
				// A start failure we cannot attribute to a restore.  Taking a
				// destructive action on a signal we do not understand is strictly
				// worse than waiting, so we only report it.  This path is bounded:
				// the 5-minute restore ceiling above concludes the PMJ, so an
				// unrecognised crash cannot leak a PMJ stuck in Restoring forever.
				message := fmt.Sprintf("Replacement pod %s hit a container start failure with no recognised restore-failure signature (container %q): %s",
					replacementPod.Name, verdict.Container, verdict.Message)
				// The condition transition is the once-only guard: without it every
				// 2s requeue would emit another identical event.
				if meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
					Type:               ConditionUnrecognizedRestoreCrash,
					Status:             metav1.ConditionTrue,
					Reason:             ReasonUnrecognizedRestoreCrash,
					Message:            message,
					ObservedGeneration: job.Generation,
				}) {
					if err := r.patchStatus(ctx, job, origJob); err != nil {
						return r.handleStatusError(ctx, err, "Failed to record unrecognised restore crash")
					}
					logger.Info("Unrecognised StartError on restoring pod; taking no action",
						"pod", replacementPod.Name, "message", verdict.Message)
					r.eventf(job, corev1.EventTypeWarning, ReasonUnrecognizedRestoreCrash, "%s", message)
					metrics.RestoreCrashUnmatchedTotal.Inc()
				}
				return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
			}

			// 6. Not Ready and not crashed: ask the engine for its restore
			// verdict on a throttle. GKE Pod Snapshots reads the uncached
			// Events API, so per-2s-tick probing saturates the QPS budget at
			// 50 workers, but no probing at all leaves a crashlooping
			// fallback pod undetected until the ceiling. Only a cold start or
			// a failure concludes here: a restore needs a Ready pod.
			if r.shouldProbeFallbackEvents(req.NamespacedName.String()) {
				eng := r.jobEngine(job)
				verdict, err := r.restoreVerdict(ctx, job, replacementPod, eng)
				if err != nil {
					logger.Error(err, "Failed to get the engine's restore verdict for the replacement pod", "engine", eng.Name())
					return ctrl.Result{}, err
				}
				if verdict.Outcome == engine.ColdStart || verdict.Outcome == engine.RestoreFailed {
					r.fallbackEventChecks.Delete(req.NamespacedName.String())
					return ctrl.Result{}, r.concludeWithoutRestore(ctx, job, origJob, replacementPod, eng.Name(), verdict)
				}
			}
			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}

		// 7. Pod is Ready: the engine's verdict decides (C6).
		eng := r.jobEngine(job)
		verdict, err := r.restoreVerdict(ctx, job, replacementPod, eng)
		if err != nil {
			logger.Error(err, "Failed to get the engine's restore verdict for the replacement pod", "engine", eng.Name())
			return ctrl.Result{}, err
		}
		// 7a. A cold start or a failure the engine reports concludes first.
		if verdict.Outcome == engine.ColdStart || verdict.Outcome == engine.RestoreFailed {
			r.fallbackEventChecks.Delete(req.NamespacedName.String())
			return ctrl.Result{}, r.concludeWithoutRestore(ctx, job, origJob, replacementPod, eng.Name(), verdict)
		}
		// 7b. A container that restarted runs without its restored state,
		// whatever the engine says about the restore itself.
		if restarts, container := containerRestarts(replacementPod); restarts > 0 {
			r.fallbackEventChecks.Delete(req.NamespacedName.String())
			return ctrl.Result{}, r.concludeRestoreLost(ctx, job, origJob, replacementPod, eng.Name(), restarts, container)
		}
		// 7c. The engine is still restoring.
		if verdict.Outcome != engine.Restored {
			logger.Info("Replacement pod is Ready, but the engine hasn't reported a restore verdict yet; waiting",
				"pod", replacementPod.Name, "engine", eng.Name(), "outcome", verdict.Outcome)
			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}
		// 7d. A restore the engine only inferred is accepted once the
		// replacement has stayed up through the stabilization window. One it
		// confirmed doesn't wait.
		if !verdict.Confirmed {
			if remaining := r.stabilizationRemaining(job, replacementPod); remaining > 0 {
				logger.Info("Restore inferred; waiting for the replacement pod to stay up through the stabilization window",
					"pod", replacementPod.Name, "engine", eng.Name(), "remaining", remaining)
				return ctrl.Result{RequeueAfter: remaining + 500*time.Millisecond}, nil
			}
		}

		// 8. The restore concluded: RestoreVerified if the engine confirmed
		// it, RestoreInferred otherwise.
		r.fallbackEventChecks.Delete(req.NamespacedName.String())
		return r.concludeRestored(ctx, req, job, origJob, replacementPod, eng.Name(), verdict)
	}

	return ctrl.Result{}, nil
}

// markSucceededWithoutRestore concludes the PMJ with the given reason on both
// the Restored (False) and Ready (True) conditions, updates Prometheus metrics
// (marking PMJ inactive, recording outcome, and recording previous phase duration).
// opts apply to the status patch.
func (r *PodMigrationJobReconciler) markSucceededWithoutRestore(ctx context.Context, job *pmv1alpha1.PodMigrationJob, orig *pmv1alpha1.PodMigrationJob, reason, message string, opts ...client.MergeFromOption) error {
	prevPhase := job.Status.Phase
	job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore
	now := metav1.Now()
	job.Status.CompletionTime = &now
	meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
		Type:               "Restored",
		Status:             metav1.ConditionFalse,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: job.Generation,
	})
	meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             metav1.ConditionTrue,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: job.Generation,
	})
	// The job is concluding, so a standing "unrecognised start failure" report
	// no longer describes anything actionable.
	r.clearUnrecognizedRestoreCrash(job)
	if err := r.patchStatus(ctx, job, orig, opts...); err != nil {
		return err
	}
	metrics.MarkPMJInactive(types.NamespacedName{Namespace: job.Namespace, Name: job.Name}.String())
	outcome := metrics.OutcomeFor(pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore, reason)
	metrics.RecordOutcome(outcome)
	r.recordPreviousPhaseDuration(job, prevPhase)
	return nil
}

// backfillColdStartDowntime checks if a SucceededWithoutRestore job that concluded
// with ReasonFallbackToColdStart or ReasonRestoreIncompatibleNode (a cold start
// too) still needs its ReplacementReadyTime and ApplicationPauseDuration
// populated. If the replacement pod (RestoredPodName) is now Ready, it patches status and records
// the ColdStart downtime histogram sample. If not ready yet and within restoreTimeout since
// completion, it returns a 5s requeue duration.
func (r *PodMigrationJobReconciler) backfillColdStartDowntime(
	ctx context.Context,
	job *pmv1alpha1.PodMigrationJob,
) (time.Duration, error) {
	if job.Status.Phase != pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore {
		return 0, nil
	}
	if job.Status.ReplacementReadyTime != nil {
		return 0, nil
	}
	cond := meta.FindStatusCondition(job.Status.Conditions, "Restored")
	if cond == nil || (cond.Reason != ReasonFallbackToColdStart && cond.Reason != ReasonRestoreIncompatibleNode) {
		return 0, nil
	}
	if job.Status.CompletionTime == nil || time.Since(job.Status.CompletionTime.Time) > restoreTimeout {
		return 0, nil
	}
	if job.Status.RestoredPodName == "" {
		return 0, nil
	}

	pod := &corev1.Pod{}
	err := r.Get(ctx, types.NamespacedName{Namespace: job.Namespace, Name: job.Status.RestoredPodName}, pod)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return 0, nil
		}
		return 5 * time.Second, err
	}
	if job.Status.RestoredPodUID != "" && string(pod.UID) != job.Status.RestoredPodUID {
		return 0, nil
	}

	readyTime, ok := r.replacementPodReadyTime(pod)
	if !ok {
		// Bounded recheck: 5s while within restoreTimeout
		return 5 * time.Second, nil
	}

	orig := job.DeepCopy()
	if job.Status.TrafficStoppedTime == nil {
		job.Status.TrafficStoppedTime = r.trafficStoppedTime(job)
	}
	job.Status.ReplacementReadyTime = readyTime
	pauseDuration := readyTime.Time.Sub(job.Status.TrafficStoppedTime.Time)
	if pauseDuration < 0 {
		pauseDuration = 0
	}
	job.Status.ApplicationPauseDuration = &metav1.Duration{Duration: pauseDuration}

	if err := r.patchStatus(ctx, job, orig, client.MergeFromWithOptimisticLock{}); err != nil {
		*job = *orig
		if apierrors.IsConflict(err) {
			return time.Second, nil
		}
		return 5 * time.Second, err
	}
	metrics.RecordApplicationDowntime(r.jobEngine(job).Name(), metrics.OutcomeColdStart, pauseDuration.Seconds())
	return 0, nil
}

// clearEvictionBlockageConditions retracts the BlockedByPDB and EvictionMisconfigured
// conditions once the origin pod is no longer present, since a blockage that was
// observed while the pod existed cannot still apply to a pod that is gone.
//
// Only conditions currently reporting True are touched, so a job that was never
// blocked keeps a status free of vacuous False conditions and no needless status
// write is issued.  Returns true if any condition was changed, in which case the
// caller is responsible for persisting the status.
func (r *PodMigrationJobReconciler) clearEvictionBlockageConditions(job *pmv1alpha1.PodMigrationJob) bool {
	changed := false
	for _, condType := range []string{"BlockedByPDB", "EvictionMisconfigured"} {
		existing := meta.FindStatusCondition(job.Status.Conditions, condType)
		if existing == nil || existing.Status != metav1.ConditionTrue {
			continue
		}
		if meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
			Type:               condType,
			Status:             metav1.ConditionFalse,
			Reason:             "OriginPodRemoved",
			Message:            "Origin pod is no longer present; the eviction blockage no longer applies",
			ObservedGeneration: job.Generation,
		}) {
			changed = true
		}
	}
	return changed
}

// hasGatedClaimant reports whether any pod annotated as assigned to this PMJ
// is still held by the migration scheduling gate.  Such a pod has not been
// processed by the (single-worker) PodGate reconciler yet, so both the
// restore-timeout ceiling and GC must wait for it.  Uses the assigned-pmj
// cache index; this is a cache read, not an API call.
func (r *PodMigrationJobReconciler) hasGatedClaimant(ctx context.Context, job *pmv1alpha1.PodMigrationJob) (bool, error) {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods,
		client.InNamespace(job.Namespace),
		client.MatchingFields{PodAssignedPMJIndex: job.Name}); err != nil {
		return false, fmt.Errorf("failed to list pods assigned to PMJ %s: %w", job.Name, err)
	}
	for i := range pods.Items {
		if podHasMigrationGate(&pods.Items[i]) {
			return true, nil
		}
	}
	return false, nil
}

// hasAssignedClaimant reports whether any pod is annotated as assigned to this PMJ.
func (r *PodMigrationJobReconciler) hasAssignedClaimant(ctx context.Context, job *pmv1alpha1.PodMigrationJob) (bool, error) {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods,
		client.InNamespace(job.Namespace),
		client.MatchingFields{PodAssignedPMJIndex: job.Name}); err != nil {
		return false, fmt.Errorf("failed to list pods assigned to PMJ %s: %w", job.Name, err)
	}
	return len(pods.Items) > 0, nil
}

func getOrdinalFromPodName(podName, stsName string) (int32, bool) {
	if !strings.HasPrefix(podName, stsName+"-") {
		lastDash := strings.LastIndex(podName, "-")
		if lastDash == -1 || lastDash == len(podName)-1 {
			return -1, false
		}
		ord, err := strconv.Atoi(podName[lastDash+1:])
		if err != nil || ord < 0 {
			return -1, false
		}
		return int32(ord), true
	}
	ordStr := strings.TrimPrefix(podName, stsName+"-")
	ord, err := strconv.Atoi(ordStr)
	if err != nil || ord < 0 {
		return -1, false
	}
	return int32(ord), true
}

// countActiveWorkloadPods counts non-terminating, non-failed/succeeded pods for a workload,
// explicitly excluding the origin pod that was evicted/migrated by this PMJ.
func (r *PodMigrationJobReconciler) countActiveWorkloadPods(pods []corev1.Pod, job *pmv1alpha1.PodMigrationJob) int32 {
	active := int32(0)
	for i := range pods {
		p := &pods[i]
		if p.DeletionTimestamp != nil ||
			p.Status.Phase == corev1.PodFailed ||
			p.Status.Phase == corev1.PodSucceeded {
			continue
		}
		// Exclude the origin pod of this PMJ if still lingering in cache.
		// For StatefulSets, replacement pods have the exact same name as the origin pod,
		// so only fall back to name matching when TargetPodUID is empty.
		if job.Spec.TargetPodUID != "" && string(p.UID) == job.Spec.TargetPodUID {
			continue
		} else if job.Spec.TargetPodUID == "" && job.Spec.PodRef.Name != "" && p.Name == job.Spec.PodRef.Name {
			continue
		}
		active++
	}
	return active
}

// cleanupScaleDownZombie proactively deletes unassigned completed PMJs in SucceededWithoutRestore
// whose parent workload has scaled down and already has all target replicas satisfied by active pods.
func (r *PodMigrationJobReconciler) cleanupScaleDownZombie(ctx context.Context, job *pmv1alpha1.PodMigrationJob) (bool, error) {
	if job.Status.Consumed {
		return false, nil
	}

	parentName := job.Labels[util.LabelParentName]
	parentKind := job.Labels[util.LabelParentKind]
	if parentName == "" || parentKind == "" {
		return false, nil
	}

	gated, err := r.hasGatedClaimant(ctx, job)
	if err != nil {
		return false, err
	}
	if gated {
		return false, nil
	}

	assigned, err := r.hasAssignedClaimant(ctx, job)
	if err != nil {
		return false, err
	}
	if assigned {
		return false, nil
	}

	var targetReplicas int32
	var selector *metav1.LabelSelector

	switch parentKind {
	case "Deployment":
		podTemplateHash := job.Labels[util.LabelPodTemplateHash]
		if podTemplateHash != "" {
			rs := &appsv1.ReplicaSet{}
			rsName := fmt.Sprintf("%s-%s", parentName, podTemplateHash)
			err := r.liveReader().Get(ctx, types.NamespacedName{Namespace: job.Namespace, Name: rsName}, rs)
			if err != nil && apierrors.IsNotFound(err) {
				rsList := &appsv1.ReplicaSetList{}
				if listErr := r.liveReader().List(ctx, rsList,
					client.InNamespace(job.Namespace),
					client.MatchingLabels{appsv1.DefaultDeploymentUniqueLabelKey: podTemplateHash}); listErr != nil {
					return false, listErr
				} else {
					found := false
					for i := range rsList.Items {
						for _, ref := range rsList.Items[i].OwnerReferences {
							if ref.Kind == "Deployment" && ref.Name == parentName {
								rs = &rsList.Items[i]
								found = true
								err = nil
								break
							}
						}
						if found {
							break
						}
					}
					if !found {
						// ReplicaSet not found; return false to avoid premature deletion and defer to 30m TTL.
						return false, nil
					}
				}
			}
			if err != nil {
				if apierrors.IsNotFound(err) {
					return false, nil
				}
				return false, err
			}
			targetReplicas = 1
			if rs.Spec.Replicas != nil {
				targetReplicas = *rs.Spec.Replicas
			}
			selector = rs.Spec.Selector
		} else {
			deploy := &appsv1.Deployment{}
			if err := r.liveReader().Get(ctx, types.NamespacedName{Namespace: job.Namespace, Name: parentName}, deploy); err != nil {
				if apierrors.IsNotFound(err) {
					return false, nil
				}
				return false, err
			}
			targetReplicas = 1
			if deploy.Spec.Replicas != nil {
				targetReplicas = *deploy.Spec.Replicas
			}
			selector = deploy.Spec.Selector
		}

	case "ReplicaSet":
		rs := &appsv1.ReplicaSet{}
		if err := r.liveReader().Get(ctx, types.NamespacedName{Namespace: job.Namespace, Name: parentName}, rs); err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		targetReplicas = 1
		if rs.Spec.Replicas != nil {
			targetReplicas = *rs.Spec.Replicas
		}
		selector = rs.Spec.Selector

	case "StatefulSet":
		sts := &appsv1.StatefulSet{}
		if err := r.liveReader().Get(ctx, types.NamespacedName{Namespace: job.Namespace, Name: parentName}, sts); err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		targetReplicas = 1
		if sts.Spec.Replicas != nil {
			targetReplicas = *sts.Spec.Replicas
		}
		selector = sts.Spec.Selector

	default:
		return false, nil
	}

	var activeCount int32
	var hasRunningReplacementPod bool
	if selector != nil {
		sel, err := metav1.LabelSelectorAsSelector(selector)
		if err != nil {
			return false, err
		}

		podList := &corev1.PodList{}
		if err := r.List(ctx, podList, client.InNamespace(job.Namespace), client.MatchingLabelsSelector{Selector: sel}); err != nil {
			return false, err
		}

		// Fail-open guard: If the origin pod is still running and non-terminating (e.g. SWR entered due to
		// PDBEvictionTimeout or EvictionMisconfiguredTimeout), preserve the PMJ as a fail-open guard for eviction webhook.
		if job.Spec.TargetPodUID != "" {
			for _, p := range podList.Items {
				if string(p.UID) == job.Spec.TargetPodUID && p.DeletionTimestamp == nil {
					return false, nil
				}
			}
		}

		for _, p := range podList.Items {
			if p.DeletionTimestamp == nil &&
				p.Status.Phase != corev1.PodFailed &&
				p.Status.Phase != corev1.PodSucceeded &&
				p.Name == job.Spec.PodRef.Name &&
				(job.Spec.TargetPodUID == "" || string(p.UID) != job.Spec.TargetPodUID) {
				hasRunningReplacementPod = true
				break
			}
		}

		activeCount = r.countActiveWorkloadPods(podList.Items, job)
	}

	// For StatefulSets, pods are ordered by ordinal (0 .. targetReplicas-1).
	// A pod with ordinal < targetReplicas has NOT been scaled down. If no replacement pod is running yet,
	// do not clean up the PMJ.
	if parentKind == "StatefulSet" {
		if ord, ok := getOrdinalFromPodName(job.Spec.PodRef.Name, parentName); ok {
			if ord < targetReplicas && !hasRunningReplacementPod {
				return false, nil
			}
		}
	}

	// If active pods satisfy or exceed target replicas, the workload has scaled down and no replacement pod will be created.
	if activeCount >= targetReplicas {
		logger := log.FromContext(ctx)
		logger.Info("Proactively deleting unassigned completed PodMigrationJob after parent workload scale-down",
			"job", job.Name,
			"parentKind", parentKind,
			"parentName", parentName,
			"activePods", activeCount,
			"targetReplicas", targetReplicas)

		if err := r.Delete(ctx, job); err != nil && !apierrors.IsNotFound(err) {
			return false, err
		}

		r.eventf(job, corev1.EventTypeNormal, "ScaleDownZombieCleaned",
			"Proactively deleted unassigned completed PMJ for scaled-down %s %s (active pods: %d, target replicas: %d)",
			parentKind, parentName, activeCount, targetReplicas)

		return true, nil
	}

	return false, nil
}

func isPodReady(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// SetupWithManager sets up the controller with the Manager.
func (r *PodMigrationJobReconciler) SetupWithManager(mgr ctrl.Manager, options controller.Options) error {
	logger := mgr.GetLogger().WithName("podmigrationjob-setup")
	bldr := ctrl.NewControllerManagedBy(mgr).
		For(&pmv1alpha1.PodMigrationJob{}).
		WithOptions(options)

	restMapper := mgr.GetRESTMapper()

	// Invariant evaluation reads triggers and PodSnapshots of the kinds
	// watched below from the manager's cache (#199).
	r.invariantReader = mgr.GetCache()
	r.invariantCachedGVKs = map[schema.GroupVersionKind]bool{}

	for _, group := range r.apiGroups() {
		psmtGVK := snapshot.ManualTriggerGVK(group)
		watchPSMT, err := shouldWatchCRD(restMapper, psmtGVK)
		if err != nil {
			return err
		}
		if !watchPSMT {
			logger.Info("PodSnapshotManualTrigger CRD not registered; skipping watch and falling back to polling", "apiGroup", group)
		} else {
			psmt := &unstructured.Unstructured{}
			psmt.SetGroupVersionKind(psmtGVK)
			bldr = bldr.Watches(psmt, handler.EnqueueRequestForOwner(mgr.GetScheme(), restMapper, &pmv1alpha1.PodMigrationJob{}))
			r.invariantCachedGVKs[psmtGVK] = true
		}

		snapGVK := snapshot.PodSnapshotGVK(group)
		watchSnap, err := shouldWatchCRD(restMapper, snapGVK)
		if err != nil {
			return err
		}
		if !watchSnap {
			logger.Info("PodSnapshot CRD not registered; skipping watch and falling back to polling", "apiGroup", group)
		} else {
			snap := &unstructured.Unstructured{}
			snap.SetGroupVersionKind(snapGVK)
			bldr = bldr.Watches(snap, handler.EnqueueRequestsFromMapFunc(r.mapSnapshotToPMJ))
			r.invariantCachedGVKs[snapGVK] = true
		}
	}

	// Wake the jobs waiting for the disruption budget when a PodDisruptionBudget
	// may have freed some, so they don't wait out their backed-off recheck (#42).
	if r.BudgetChecker != nil {
		bldr = bldr.Watches(&policyv1.PodDisruptionBudget{},
			handler.EnqueueRequestsFromMapFunc(r.budgetWaitersForPDB),
			builder.WithPredicates(pdbMayHaveFreedBudget))
	}

	return bldr.Complete(r)
}

// shouldWatchCRD checks whether a CRD kind is registered in the RESTMapper.
// If registered, it returns (true, nil).
// If missing (meta.IsNoMatchError), it returns (false, nil) to allow safe fallback to polling.
// Any other error (e.g. transient apiserver discovery failure) is returned so setup fails and restarts.
func shouldWatchCRD(restMapper meta.RESTMapper, gvk schema.GroupVersionKind) (bool, error) {
	if _, err := restMapper.RESTMapping(gvk.GroupKind(), gvk.Version); err != nil {
		if meta.IsNoMatchError(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// mapSnapshotToPMJ maps changes on PodSnapshot CRDs to their corresponding PodMigrationJobs via the snapshotRef index.
func (r *PodMigrationJobReconciler) mapSnapshotToPMJ(ctx context.Context, obj client.Object) []ctrl.Request {
	snapName := obj.GetName()
	namespace := obj.GetNamespace()
	if snapName == "" || namespace == "" {
		return nil
	}
	snapGroup := obj.GetObjectKind().GroupVersionKind().Group
	pmjList := &pmv1alpha1.PodMigrationJobList{}
	if err := r.List(ctx, pmjList, client.InNamespace(namespace), client.MatchingFields{PMJSnapshotRefIndex: snapName}); err != nil {
		return nil
	}
	var reqs []ctrl.Request
	for i := range pmjList.Items {
		job := &pmjList.Items[i]
		if snapGroup != "" && r.jobAPIGroup(job) != snapGroup {
			continue
		}
		reqs = append(reqs, ctrl.Request{
			NamespacedName: types.NamespacedName{
				Namespace: job.Namespace,
				Name:      job.Name,
			},
		})
	}
	return reqs
}

// patchStatus updates the PodMigrationJob status using a MergeFrom patch,
// falling back to Update if orig is nil.
func (r *PodMigrationJobReconciler) patchStatus(ctx context.Context, job *pmv1alpha1.PodMigrationJob, orig *pmv1alpha1.PodMigrationJob, opts ...client.MergeFromOption) error {
	isEnteringTerminal := invariants.IsTerminalPhase(job.Status.Phase) && (orig == nil || !invariants.IsTerminalPhase(orig.Status.Phase))
	var err error
	if orig != nil {
		if isEnteringTerminal {
			hasOptLock := false
			for _, opt := range opts {
				if _, ok := opt.(client.MergeFromWithOptimisticLock); ok {
					hasOptLock = true
					break
				}
			}
			if !hasOptLock {
				opts = append(opts, client.MergeFromWithOptimisticLock{})
			}
		}
		patch := client.MergeFromWithOptions(orig, opts...)
		err = r.Status().Patch(ctx, job, patch)
	} else {
		err = r.Status().Update(ctx, job)
	}
	if err != nil {
		return err
	}
	if isEnteringTerminal {
		// Observability is best-effort (at-most-once) and must not block the job's terminal transition.
		if statsErr := r.recordTerminalStatistics(ctx, job); statsErr != nil {
			log.FromContext(ctx).Error(statsErr, "Failed to record terminal statistics on PodMigration (best effort)", "job", job.Name, "namespace", job.Namespace)
		}
	}
	return nil
}

// handleStatusError logs an error or gracefully requeues on optimistic lock conflicts.
// Note: client.MergeFrom patches do not assert resourceVersion unless optimistic locking is configured;
// this handler primarily guards fallback Update paths and custom interceptors.
func (r *PodMigrationJobReconciler) handleStatusError(ctx context.Context, err error, msg string) (ctrl.Result, error) {
	if apierrors.IsConflict(err) {
		log.FromContext(ctx).Info("Optimistic lock conflict updating status; requeuing silently", "error", err.Error())
		return ctrl.Result{Requeue: true}, nil
	}
	log.FromContext(ctx).Error(err, msg)
	return ctrl.Result{}, err
}

// recordTerminalStatistics updates the active PodMigration's status.statistics
// with the terminal outcome of this job, guarded by per-namespace synchronization,
// live API reader to avoid stale-cache conflicts, and optimistic locking merge patch
// (MergeFromWithOptimisticLock) with conflict retry.
func (r *PodMigrationJobReconciler) recordTerminalStatistics(
	ctx context.Context,
	job *pmv1alpha1.PodMigrationJob,
) error {
	if !invariants.IsTerminalPhase(job.Status.Phase) {
		return nil
	}

	logger := log.FromContext(ctx).WithValues("job", job.Name, "namespace", job.Namespace)

	activePM, err := util.ActivePodMigration(ctx, r.Client, job.Namespace)
	if err != nil {
		return fmt.Errorf("failed to get active PodMigration: %w", err)
	}
	if activePM == nil {
		logger.Info("No active PodMigration in namespace; skipping statistics recording")
		return nil
	}

	outcome := determineOutcome(job)
	isFallback := (outcome == "fallback")
	source := r.determineWorkloadSource(ctx, job, activePM)
	trigger := determineTrigger(job)
	completionTime := job.Status.CompletionTime
	if completionTime == nil {
		now := metav1.Now()
		completionTime = &now
	}

	// Synchronize updates per namespace to prevent concurrent workers from colliding
	// on the singleton PodMigration status subresource.
	mu := r.getNamespaceStatsLock(job.Namespace)
	mu.Lock()
	defer mu.Unlock()

	pmKey := client.ObjectKeyFromObject(activePM)
	reader := r.liveReader()

	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latestPM := &pmv1alpha1.PodMigration{}
		if getErr := reader.Get(ctx, pmKey, latestPM); getErr != nil {
			return getErr
		}

		origPM := latestPM.DeepCopy()
		if latestPM.Status.Statistics == nil {
			latestPM.Status.Statistics = &pmv1alpha1.PodMigrationStatistics{}
		}
		stats := latestPM.Status.Statistics

		stats.MigrationsTotal++
		switch job.Status.Phase {
		case pmv1alpha1.PodMigrationJobPhaseSucceeded:
			stats.MigrationsSucceeded++
		case pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore:
			stats.MigrationsSucceededWithoutRestore++
		case pmv1alpha1.PodMigrationJobPhaseFailed:
			stats.MigrationsFailed++
		}

		if isFallback {
			stats.MigrationsFallback++
		}

		if stats.LastMigrationTime == nil || completionTime.After(stats.LastMigrationTime.Time) {
			stats.LastMigrationTime = completionTime
		}

		updateSourceStatistics(stats, source, job.Status.Phase)
		updateTriggerStatistics(stats, trigger, job.Status.Phase)

		patch := client.MergeFromWithOptions(origPM, client.MergeFromWithOptimisticLock{})
		return r.Status().Patch(ctx, latestPM, patch)
	})
	if err != nil {
		return fmt.Errorf("failed to patch PodMigration statistics: %w", err)
	}

	return nil
}

func determineOutcome(job *pmv1alpha1.PodMigrationJob) string {
	reason := ""
	if cond := meta.FindStatusCondition(job.Status.Conditions, "Restored"); cond != nil && cond.Reason != "" {
		reason = cond.Reason
	}
	if reason == "" {
		if cond := meta.FindStatusCondition(job.Status.Conditions, "Ready"); cond != nil && cond.Reason != "" {
			reason = cond.Reason
		}
	}
	if readyCond := meta.FindStatusCondition(job.Status.Conditions, "Ready"); readyCond != nil {
		if readyCond.Reason == ReasonRestoreCrashFallback ||
			readyCond.Reason == "Deleted" ||
			readyCond.Reason == ReasonEngineNotRegistered ||
			strings.Contains(strings.ToLower(readyCond.Reason), "fallback") {
			reason = readyCond.Reason
		}
	}
	return metrics.OutcomeFor(job.Status.Phase, reason)
}

func (r *PodMigrationJobReconciler) determineWorkloadSource(
	ctx context.Context,
	job *pmv1alpha1.PodMigrationJob,
	pm *pmv1alpha1.PodMigration,
) string {
	// 1. Explicit generic workload source label/annotation on job or PM
	if job.Labels != nil && job.Labels[util.LabelWorkloadSource] != "" {
		return job.Labels[util.LabelWorkloadSource]
	}
	if job.Annotations != nil && job.Annotations[util.AnnotationWorkloadSource] != "" {
		return job.Annotations[util.AnnotationWorkloadSource]
	}
	if pm != nil && pm.Labels != nil && pm.Labels[util.LabelWorkloadSource] != "" {
		return pm.Labels[util.LabelWorkloadSource]
	}

	// 2. Add-on managed-by or workspace-specific label compatibility
	if pm != nil && pm.Labels != nil && pm.Labels[util.LabelAppManagedBy] == util.ValueGKEWorkspaceSnapshotAddon {
		return util.WorkloadSourceKubeflowWorkspaces
	}
	if job.Labels != nil && job.Labels[util.LabelKubeflowWorkspaceName] != "" {
		return util.WorkloadSourceKubeflowWorkspaces
	}
	if job.Annotations != nil && job.Annotations[util.AnnotationKubeflowWorkspaceName] != "" {
		return util.WorkloadSourceKubeflowWorkspaces
	}
	if job.Spec.PodRef.Name != "" {
		pod := &corev1.Pod{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: job.Namespace, Name: job.Spec.PodRef.Name}, pod); err == nil {
			if pod.Labels != nil && pod.Labels[util.LabelWorkloadSource] != "" {
				return pod.Labels[util.LabelWorkloadSource]
			}
			if (pod.Labels != nil && pod.Labels[util.LabelKubeflowWorkspaceName] != "") ||
				(pod.Annotations != nil && pod.Annotations[util.AnnotationKubeflowWorkspaceName] != "") {
				return util.WorkloadSourceKubeflowWorkspaces
			}
		}
	}
	if job.Status.RestoredPodName != "" {
		restoredPod := &corev1.Pod{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: job.Namespace, Name: job.Status.RestoredPodName}, restoredPod); err == nil {
			if restoredPod.Labels != nil && restoredPod.Labels[util.LabelWorkloadSource] != "" {
				return restoredPod.Labels[util.LabelWorkloadSource]
			}
			if (restoredPod.Labels != nil && restoredPod.Labels[util.LabelKubeflowWorkspaceName] != "") ||
				(restoredPod.Annotations != nil && restoredPod.Annotations[util.AnnotationKubeflowWorkspaceName] != "") {
				return util.WorkloadSourceKubeflowWorkspaces
			}
		}
	}
	return util.WorkloadSourceDirect
}

func determineTrigger(job *pmv1alpha1.PodMigrationJob) string {
	var triggerSource string
	if job.Labels != nil {
		triggerSource = job.Labels[util.LabelTriggerSource]
	}
	if triggerSource == "" && job.Annotations != nil {
		triggerSource = job.Annotations[util.AnnotationTriggerSource]
	}

	switch triggerSource {
	case util.TriggerSourceSpotPreemption, util.MigrationTriggerSpotPreemption:
		return util.MigrationTriggerSpotPreemption
	case util.TriggerSourceEviction, util.MigrationTriggerEviction:
		return util.MigrationTriggerEviction
	default:
		return util.MigrationTriggerManual
	}
}

const (
	maxSourceEntries = 16
	maxSourceLength  = 63
)

func sanitizeWorkloadSource(source string) string {
	source = strings.TrimSpace(source)
	if source == "" {
		return util.WorkloadSourceDirect
	}
	if len(source) > maxSourceLength {
		return util.WorkloadSourceOther
	}
	for _, ch := range source {
		if !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' || ch == '.') {
			return util.WorkloadSourceOther
		}
	}
	return source
}

func updateSourceStatistics(stats *pmv1alpha1.PodMigrationStatistics, rawSource string, phase pmv1alpha1.PodMigrationJobPhase) {
	source := sanitizeWorkloadSource(rawSource)
	for i := range stats.BySource {
		if stats.BySource[i].Source == source {
			stats.BySource[i].Total++
			if phase == pmv1alpha1.PodMigrationJobPhaseSucceeded {
				stats.BySource[i].Succeeded++
			}
			return
		}
	}
	// If distinct sources reach or exceed the cap and this source is not already present,
	// fold it into util.WorkloadSourceOther to keep BySource strictly bounded.
	if len(stats.BySource) >= maxSourceEntries {
		source = util.WorkloadSourceOther
		for i := range stats.BySource {
			if stats.BySource[i].Source == source {
				stats.BySource[i].Total++
				if phase == pmv1alpha1.PodMigrationJobPhaseSucceeded {
					stats.BySource[i].Succeeded++
				}
				return
			}
		}
	}
	succeeded := int64(0)
	if phase == pmv1alpha1.PodMigrationJobPhaseSucceeded {
		succeeded = 1
	}
	stats.BySource = append(stats.BySource, pmv1alpha1.MigrationSourceStatistics{
		Source:    source,
		Total:     1,
		Succeeded: succeeded,
	})
	sort.Slice(stats.BySource, func(i, j int) bool {
		return stats.BySource[i].Source < stats.BySource[j].Source
	})
}

func updateTriggerStatistics(stats *pmv1alpha1.PodMigrationStatistics, trigger string, phase pmv1alpha1.PodMigrationJobPhase) {
	for i := range stats.ByTrigger {
		if stats.ByTrigger[i].Trigger == trigger {
			stats.ByTrigger[i].Total++
			if phase == pmv1alpha1.PodMigrationJobPhaseSucceeded {
				stats.ByTrigger[i].Succeeded++
			}
			return
		}
	}
	succeeded := int64(0)
	if phase == pmv1alpha1.PodMigrationJobPhaseSucceeded {
		succeeded = 1
	}
	stats.ByTrigger = append(stats.ByTrigger, pmv1alpha1.MigrationTriggerStatistics{
		Trigger:   trigger,
		Total:     1,
		Succeeded: succeeded,
	})
	sort.Slice(stats.ByTrigger, func(i, j int) bool {
		return stats.ByTrigger[i].Trigger < stats.ByTrigger[j].Trigger
	})
}
