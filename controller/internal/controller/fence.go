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
	"encoding/json"
	"fmt"
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
	"github.com/gke-labs/pod-migration/controller/internal/invariants"
	"github.com/gke-labs/pod-migration/controller/internal/metrics"
	"github.com/gke-labs/pod-migration/controller/internal/snapshot"
	"github.com/gke-labs/pod-migration/controller/internal/util"
)

// The source fence (#131). After GKE Pod Snapshots checkpoints the source, it
// stops it, and the kubelet restarts it in a new sandbox. That instance starts
// cold, so if its Services still sent it traffic, it would serve without the
// checkpointed state, and the writes it acknowledged would be lost. So before
// the checkpoint is triggered, the controller fences the source: it labels it
// pod-migration.gke.io/fenced and holds its Ready condition at False through
// pods/status. The fence webhook keeps Ready at False against the kubelet's
// status writes until the pod is deleted, so the source leaves its Services'
// endpoints and doesn't come back.
//
// A successful migration deletes the source, and the label goes with it. When
// a migration fails, the source goes back into service only if the engine
// never stopped it and can't stop it later: its containers still match the
// ones recorded when it was fenced, and the engine's checkpoint has settled
// without completing. Otherwise the controller keeps it fenced and evicts it,
// so that its workload controller replaces it. After an unfence, the
// controller watches the source for a while, and fences and evicts it again if
// it stops after all.
const (
	// ConditionSourceFenced records the source's fence on the job.
	ConditionSourceFenced = util.ConditionSourceFenced
	// SourceFenceFinalizer prevents deletion of a job while its source is fenced (#167).
	SourceFenceFinalizer = util.SourceFenceFinalizer

	// ReasonTriggerCreateFailed fails a job whose checkpoint trigger the API
	// server rejected (forbidden, invalid, or denied by admission). Retrying
	// won't create it, and nothing was checkpointed.
	ReasonTriggerCreateFailed = "TriggerCreateFailed"
	// ReasonFenceCapExceeded fails a job whose source stayed fenced for the
	// pre-checkpoint cap while its trigger couldn't be created.
	ReasonFenceCapExceeded = "FenceCapExceeded"

	// DefaultFencePreCheckpointCap bounds how long a fenced source waits for
	// its checkpoint trigger while creating it fails with retryable errors.
	DefaultFencePreCheckpointCap = 30 * time.Second
	// DefaultFenceLateStopWatch is how long the controller watches a source it
	// returned to service after a failed migration.
	DefaultFenceLateStopWatch = 5 * time.Minute
	// DefaultFenceDeleteUnwedgeTimeout bounds how long a deleting job waits for
	// its source fence to settle before removing its finalizer to unwedge
	// deletion (#167).
	DefaultFenceDeleteUnwedgeTimeout = 2 * time.Minute

	// fenceSettleTimeout bounds how long, after a failure, the controller
	// waits for the engine's checkpoint to finish or go away. If it doesn't,
	// the source stays fenced.
	fenceSettleTimeout  = 30 * time.Second
	fenceSettleInterval = 2 * time.Second
	// lateStopPollInterval is how often an unfenced source is checked during
	// the late-stop watch.
	lateStopPollInterval = 5 * time.Second
	// keptSourceEvictionRetryInterval is how often the eviction of a source
	// that stays fenced is retried while the budget refuses it.
	keptSourceEvictionRetryInterval = 10 * time.Second
)

func (r *PodMigrationJobReconciler) fencePreCheckpointCap() time.Duration {
	if r.FencePreCheckpointCap > 0 {
		return r.FencePreCheckpointCap
	}
	return DefaultFencePreCheckpointCap
}

func (r *PodMigrationJobReconciler) fenceLateStopWatch() time.Duration {
	if r.FenceLateStopWatch > 0 {
		return r.FenceLateStopWatch
	}
	return DefaultFenceLateStopWatch
}

func (r *PodMigrationJobReconciler) fenceDeleteUnwedgeTimeout() time.Duration {
	if r.FenceDeleteUnwedgeTimeout > 0 {
		return r.FenceDeleteUnwedgeTimeout
	}
	return DefaultFenceDeleteUnwedgeTimeout
}

// fenceBaseline records the source's containers when it was fenced, before its
// checkpoint was triggered.
type fenceBaseline struct {
	Containers map[string]fencedContainer `json:"containers"`
}

type fencedContainer struct {
	ID       string `json:"id"`
	Restarts int32  `json:"restarts"`
}

func baselineOf(pod *corev1.Pod) fenceBaseline {
	b := fenceBaseline{Containers: map[string]fencedContainer{}}
	for _, cs := range pod.Status.ContainerStatuses {
		b.Containers[cs.Name] = fencedContainer{ID: cs.ContainerID, Restarts: cs.RestartCount}
	}
	return b
}

// jobFenceBaseline returns the baseline recorded on job, and whether one was
// recorded at all. The fence records it last, right before the trigger can be
// created, so a job without one never triggered a checkpoint (unless it was
// already in Snapshotting across a controller upgrade). A baseline that
// doesn't parse has no containers, so no source matches it.
func jobFenceBaseline(job *pmv1alpha1.PodMigrationJob) (fenceBaseline, bool) {
	raw := job.Annotations[util.AnnotationFenceBaseline]
	if raw == "" {
		return fenceBaseline{}, false
	}
	var b fenceBaseline
	if err := json.Unmarshal([]byte(raw), &b); err != nil {
		return fenceBaseline{}, true
	}
	return b, true
}

// unchanged reports whether pod still runs the containers in the baseline:
// the same container IDs and restart counts, each running, in a running pod
// that isn't terminating. Otherwise it describes the first difference.
func (b fenceBaseline) unchanged(pod *corev1.Pod) (bool, string) {
	switch {
	case pod.DeletionTimestamp != nil:
		return false, "the source is terminating"
	case pod.Status.Phase != corev1.PodRunning:
		return false, fmt.Sprintf("the source's phase is %q", pod.Status.Phase)
	case len(b.Containers) == 0:
		return false, "no containers were recorded when the source was fenced"
	}
	statuses := make(map[string]corev1.ContainerStatus, len(pod.Status.ContainerStatuses))
	for _, cs := range pod.Status.ContainerStatuses {
		statuses[cs.Name] = cs
	}
	names := make([]string, 0, len(b.Containers))
	for name := range b.Containers {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		want := b.Containers[name]
		got, ok := statuses[name]
		switch {
		case !ok:
			return false, fmt.Sprintf("container %s has no status", name)
		case want.ID == "" || got.ContainerID != want.ID:
			return false, fmt.Sprintf("container %s changed from %q to %q", name, want.ID, got.ContainerID)
		case got.RestartCount != want.Restarts:
			return false, fmt.Sprintf("container %s restarted (%d restarts, %d when fenced)", name, got.RestartCount, want.Restarts)
		case got.State.Running == nil:
			return false, fmt.Sprintf("container %s isn't running", name)
		}
	}
	return true, ""
}

// readyHeldByFence reports whether pod's Ready condition already says what the
// fence holds it at.
func readyHeldByFence(pod *corev1.Pod) bool {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady {
			return cond.Status == corev1.ConditionFalse && cond.Reason == util.ReasonPodMigrationFenced
		}
	}
	return false
}

// sourcePod reads the job's source pod through reader. It returns nil when the
// pod is gone or another pod took its name.
func (r *PodMigrationJobReconciler) sourcePod(ctx context.Context, job *pmv1alpha1.PodMigrationJob, reader client.Reader) (*corev1.Pod, error) {
	pod := &corev1.Pod{}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: job.Namespace, Name: job.Spec.PodRef.Name}, pod); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading source pod %s: %w", job.Spec.PodRef.Name, err)
	}
	if job.Spec.TargetPodUID != "" && string(pod.UID) != job.Spec.TargetPodUID {
		return nil, nil
	}
	return pod, nil
}

// patchSourceMetadata merge-patches the source's metadata. The patch carries
// the pod's UID, so a pod that replaced it under the same name is never
// patched.
func (r *PodMigrationJobReconciler) patchSourceMetadata(ctx context.Context, pod *corev1.Pod, fields map[string]interface{}) error {
	metadata := map[string]interface{}{}
	for k, v := range fields {
		metadata[k] = v
	}
	if pod.UID != "" {
		metadata["uid"] = pod.UID
	}
	data, err := json.Marshal(map[string]interface{}{"metadata": metadata})
	if err != nil {
		return err
	}
	target := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace}}
	return r.Patch(ctx, target, client.RawPatch(types.MergePatchType, data))
}

// applyFence labels the source fenced and holds its Ready condition at False.
// The label goes first: from then on the fence webhook holds Ready at False
// against every status write, the kubelet's included (#161). The kubelet only
// writes when the pod's status changes, so the controller sets Ready to False
// itself. Both writes carry the pod's UID and are skipped when already done.
func (r *PodMigrationJobReconciler) applyFence(ctx context.Context, pod *corev1.Pod) error {
	if pod.Labels[util.LabelFenced] != "true" {
		if err := r.patchSourceMetadata(ctx, pod, map[string]interface{}{
			"labels": map[string]interface{}{util.LabelFenced: "true"},
		}); err != nil {
			return fmt.Errorf("labeling source pod %s %s: %w", pod.Name, util.LabelFenced, err)
		}
	}
	if readyHeldByFence(pod) {
		return nil
	}
	metadata := map[string]interface{}{}
	if pod.UID != "" {
		metadata["uid"] = pod.UID
	}
	data, err := json.Marshal(map[string]interface{}{
		"metadata": metadata,
		"status": map[string]interface{}{
			"conditions": []map[string]interface{}{{
				"type":               string(corev1.PodReady),
				"status":             string(corev1.ConditionFalse),
				"reason":             util.ReasonPodMigrationFenced,
				"message":            util.FenceReadyMessage,
				"lastTransitionTime": metav1.Now(),
			}},
		},
	})
	if err != nil {
		return err
	}
	target := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace}}
	if err := r.Status().Patch(ctx, target, client.RawPatch(types.StrategicMergePatchType, data)); err != nil {
		return fmt.Errorf("holding source pod %s NotReady: %w", pod.Name, err)
	}
	return nil
}

// fenceSource fences the source before its checkpoint is triggered. It records
// SourceFenced=True on the job first, then labels the source and holds it
// NotReady, and records the source's containers on the job last. The caller
// creates the trigger only after fenceSource returns nil. Each step is skipped
// when it's done already, so a fence interrupted by a failed write resumes on
// the next pass. A source that's gone, replaced or finished has nothing to
// fence.
func (r *PodMigrationJobReconciler) fenceSource(ctx context.Context, job, origJob *pmv1alpha1.PodMigrationJob) error {
	if _, done := jobFenceBaseline(job); done {
		return r.addSourceFenceFinalizer(ctx, job, origJob)
	}
	pod, err := r.sourcePod(ctx, job, r.liveReader())
	if err != nil || pod == nil || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return err
	}

	if err := r.addSourceFenceFinalizer(ctx, job, origJob); err != nil {
		return err
	}

	if !meta.IsStatusConditionTrue(job.Status.Conditions, ConditionSourceFenced) {
		now := metav1.Now()
		meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
			Type:               ConditionSourceFenced,
			Status:             metav1.ConditionTrue,
			Reason:             util.ReasonFenced,
			Message:            "The source is fenced before its checkpoint: it's labeled " + util.LabelFenced + " and held NotReady, so its Services don't send it traffic",
			ObservedGeneration: job.Generation,
		})
		if job.Status.TrafficStoppedTime == nil {
			job.Status.TrafficStoppedTime = &now
		}
		if err := r.patchStatus(ctx, job, origJob); err != nil {
			return err
		}
		*origJob = *job.DeepCopy()
	}

	if err := r.applyFence(ctx, pod); err != nil {
		return err
	}

	// Re-read source pod once the fence label lands (#332).
	// Once fenced, admission policy rejects any incoming in-place resize.
	// Re-reading from liveReader captures any resize admitted in the gap
	// before the fence label landed.
	pod, err = r.sourcePod(ctx, job, r.liveReader())
	if err != nil || pod == nil || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return err
	}

	// If a resize was accepted before fence time but is still pending or in progress
	// (kubelet has not yet finished actuating cgroups), wait for it to settle (#332).
	if isPodResizePendingOrInProgress(pod) {
		return fmt.Errorf("waiting for pending or in-progress resize on source pod %s to be enacted by kubelet", pod.Name)
	}

	// Record origin container resources at fence time (#332).
	// In-place resizes are permitted while waiting in Pending; only once fenced
	// are in-place resizes rejected by admission policy. Recording at fence time
	// captures enacted allocations from status.containerStatuses[].resources at checkpoint time.
	r.recordSourcePodResources(job, pod)
	if len(job.Status.OriginContainerResources) > 0 && len(origJob.Status.OriginContainerResources) == 0 {
		if err := r.patchStatus(ctx, job, origJob); err != nil {
			return err
		}
		*origJob = *job.DeepCopy()
	}

	data, err := json.Marshal(baselineOf(pod))
	if err != nil {
		return err
	}
	before := job.DeepCopy()
	if job.Annotations == nil {
		job.Annotations = map[string]string{}
	}
	job.Annotations[util.AnnotationFenceBaseline] = string(data)
	if err := r.Patch(ctx, job, client.MergeFrom(before)); err != nil {
		return fmt.Errorf("recording the fence baseline: %w", err)
	}
	*origJob = *job.DeepCopy()

	log.FromContext(ctx).Info("Fenced the source before its checkpoint", "pod", pod.Name)
	r.recordPodEvent(ctx, job, corev1.EventTypeNormal, "SourceFenced",
		"Fenced the source before its checkpoint: it's out of its Services' endpoints until it's deleted")
	metrics.RecordSourceFence("fenced")
	return nil
}

// preCheckpointFenceDuration reports how long the source has been fenced (or in
// the pre-checkpoint phase) before its checkpoint was triggered.
func (r *PodMigrationJobReconciler) preCheckpointFenceDuration(job *pmv1alpha1.PodMigrationJob) time.Duration {
	if cond := meta.FindStatusCondition(job.Status.Conditions, ConditionSourceFenced); cond != nil && cond.Status == metav1.ConditionTrue {
		return time.Since(cond.LastTransitionTime.Time)
	}
	if job.Status.SnapshottingStartTime != nil {
		return time.Since(job.Status.SnapshottingStartTime.Time)
	}
	return time.Since(job.CreationTimestamp.Time)
}

func (r *PodMigrationJobReconciler) fencePreCheckpointCapExceeded(job *pmv1alpha1.PodMigrationJob) (time.Duration, bool) {
	if job.Status.SnapshotRef != "" {
		return 0, false
	}
	limit := r.fencePreCheckpointCap()
	if r.preCheckpointFenceDuration(job) < limit {
		return 0, false
	}
	return limit, true
}

// fenceFailure decides whether a failure to fence the source fails the job.
// A failing fence write is retried, but a fenced source (or a job trying to
// fence it) isn't kept out of service for longer than the pre-checkpoint cap.
func (r *PodMigrationJobReconciler) fenceFailure(job *pmv1alpha1.PodMigrationJob, err error) (reason, message string, failed bool) {
	limit, exceeded := r.fencePreCheckpointCapExceeded(job)
	if !exceeded {
		return "", "", false
	}
	return ReasonFenceCapExceeded, fmt.Sprintf("The source stayed fenced for %v while fencing couldn't complete: %v", limit, err), true
}

// triggerFailure decides whether a failure to create the checkpoint trigger
// fails the job. The API server's rejection (forbidden, invalid, or denied by
// admission) won't change on a retry, and nothing was checkpointed. Other
// errors are retried, but a fenced source isn't kept out of service for longer
// than the pre-checkpoint cap waiting for its trigger.
func (r *PodMigrationJobReconciler) triggerFailure(job *pmv1alpha1.PodMigrationJob, err error) (reason, message string, failed bool) {
	if apierrors.IsForbidden(err) || apierrors.IsInvalid(err) || apierrors.IsBadRequest(err) {
		return ReasonTriggerCreateFailed, fmt.Sprintf("The checkpoint trigger was rejected, so nothing was checkpointed: %v", err), true
	}
	cond := meta.FindStatusCondition(job.Status.Conditions, ConditionSourceFenced)
	if cond == nil || cond.Status != metav1.ConditionTrue {
		return "", "", false
	}
	limit, exceeded := r.fencePreCheckpointCapExceeded(job)
	if !exceeded {
		return "", "", false
	}
	return ReasonFenceCapExceeded, fmt.Sprintf("The source stayed fenced for %v while its checkpoint trigger couldn't be created: %v", limit, err), true
}

// failSnapshotting fails a Snapshotting job: it deletes the trigger and
// records Failed. resolveSourceFence then settles the source's fence.
func (r *PodMigrationJobReconciler) failSnapshotting(ctx context.Context, req ctrl.Request, job, origJob *pmv1alpha1.PodMigrationJob, reason, message string) (ctrl.Result, error) {
	log.FromContext(ctx).Info("Failing migration job before its checkpoint completed", "reason", reason, "message", message)
	_ = r.getSnapshotProvider(job).Cleanup(ctx, job, job.Spec.PodRef.Name)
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
	if err := r.patchStatus(ctx, job, origJob); err != nil {
		return r.handleStatusError(ctx, err, "Failed to update job status to Failed")
	}
	metrics.MarkPMJInactive(req.NamespacedName.String())
	metrics.RecordOutcome("failed")
	r.recordPreviousPhaseDuration(job, pmv1alpha1.PodMigrationJobPhaseSnapshotting)
	r.recordPodEvent(ctx, job, corev1.EventTypeWarning, "MigrationFailed", "%s", message)
	return ctrl.Result{Requeue: true}, nil
}

// failIfSourceGoneMidCheckpoint fails a Snapshotting job whose source is gone
// (deleted, or replaced under its name) before its checkpoint completed, with
// reason PodNotFound (#295). failSnapshotting deletes the trigger, so the
// engine starts nothing for a pod that isn't there, and with no source left
// there's no fence to settle, so the job drops its finalizer on the next
// pass. A snapshot that's already Ready, or whose checkpoint completed and
// may still go Ready, still goes on to Evicting, which finds the source gone
// and restores; a failed, refused, deleting or gone snapshot is left to the
// usual handling. The cache is read first, and a
// miss is confirmed against the API server.
func (r *PodMigrationJobReconciler) failIfSourceGoneMidCheckpoint(ctx context.Context, req ctrl.Request, job, origJob *pmv1alpha1.PodMigrationJob) (ctrl.Result, bool, error) {
	if pod, err := r.sourcePod(ctx, job, r.Client); err != nil || pod != nil {
		return ctrl.Result{}, false, err
	}
	if pod, err := r.sourcePod(ctx, job, r.liveReader()); err != nil || pod != nil {
		return ctrl.Result{}, false, err
	}
	provider := r.getSnapshotProvider(job)
	st, err := provider.CheckStatus(ctx, job, job.Spec.PodRef.Name)
	if err != nil {
		return ctrl.Result{}, false, err
	}
	if st.Phase != snapshot.PhaseInProgress || st.Reason == snapshot.ReasonSnapshotDeleting {
		return ctrl.Result{}, false, nil
	}
	if gone, err := r.snapshotGone(ctx, job, st); err != nil || gone {
		return ctrl.Result{}, false, err
	}
	// A checkpoint that completed may still upload and go Ready, and then
	// restores the replacement, so the job waits for it as before, under the
	// migration timeout. Only a checkpoint that hasn't completed fails now.
	// Without the engine's checkpoint state, a snapshot that exists counts as
	// one that may complete.
	if reporter, ok := provider.(snapshot.CheckpointReporter); ok {
		state, err := reporter.CheckpointState(ctx, job, job.Spec.PodRef.Name)
		if err != nil || state.Completed {
			return ctrl.Result{}, false, err
		}
	} else if st.SnapshotRef != "" {
		return ctrl.Result{}, false, nil
	}
	res, err := r.failSnapshotting(ctx, req, job, origJob, "PodNotFound",
		"The source pod was deleted or replaced before its checkpoint completed, so there's nothing left to migrate")
	return res, true, err
}

// resolveSourceFence settles the fence of a job that fenced its source and
// then concluded without a restore. It returns handled=true while there's work
// left, so the caller requeues instead of garbage-collecting the job.
func (r *PodMigrationJobReconciler) resolveSourceFence(ctx context.Context, job, origJob *pmv1alpha1.PodMigrationJob) (ctrl.Result, bool, error) {
	if job.Status.Phase != pmv1alpha1.PodMigrationJobPhaseFailed &&
		job.Status.Phase != pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore {
		return ctrl.Result{}, false, nil
	}
	cond := meta.FindStatusCondition(job.Status.Conditions, ConditionSourceFenced)
	if cond == nil {
		return ctrl.Result{}, false, nil
	}
	pod, err := r.sourcePod(ctx, job, r.Client)
	if err != nil {
		return ctrl.Result{}, true, err
	}
	if pod == nil || pod.DeletionTimestamp != nil {
		// The source is gone or going, and its label goes with it.
		return ctrl.Result{}, false, nil
	}
	switch {
	case cond.Status == metav1.ConditionTrue && cond.Reason == util.ReasonFenced:
		return r.decideSourceFence(ctx, job, origJob, cond)
	case cond.Status == metav1.ConditionTrue && cond.Reason == util.ReasonFenceKept:
		return r.evictKeptSource(ctx, job, pod)
	case cond.Status == metav1.ConditionFalse && cond.Reason == util.ReasonUnfenced:
		return r.watchUnfencedSource(ctx, job, origJob, cond, pod)
	}
	return ctrl.Result{}, false, nil
}

// decideSourceFence returns the source of a failed migration to service, or
// keeps it fenced.
func (r *PodMigrationJobReconciler) decideSourceFence(ctx context.Context, job, origJob *pmv1alpha1.PodMigrationJob, cond *metav1.Condition) (ctrl.Result, bool, error) {
	baseline, triggered := jobFenceBaseline(job)
	if !triggered {
		// When the baseline wasn't recorded, the migration failed before its
		// trigger could be created, unless the job was already in Snapshotting
		// across a controller upgrade. If the engine can report its checkpoint
		// state, consult it before unfencing.
		if _, ok := r.getSnapshotProvider(job).(snapshot.CheckpointReporter); !ok {
			pod, err := r.sourcePod(ctx, job, r.liveReader())
			if err != nil || pod == nil {
				return ctrl.Result{}, err != nil, err
			}
			return r.unfenceSource(ctx, job, origJob, pod, cond, "The migration failed before its checkpoint was triggered", false)
		}
	}

	completed, settled, why, err := r.checkpointOutcome(ctx, job)
	if err != nil {
		if r.withinFenceSettleTimeout(job, cond) {
			log.FromContext(ctx).Info("Couldn't read the checkpoint's state; retrying", "error", err.Error())
			return ctrl.Result{RequeueAfter: fenceSettleInterval}, true, nil
		}
		why = fmt.Sprintf("the engine's checkpoint state couldn't be read: %v", err)
		completed = true
	}
	if !completed && !settled {
		if r.withinFenceSettleTimeout(job, cond) {
			return ctrl.Result{RequeueAfter: fenceSettleInterval}, true, nil
		}
		why = fmt.Sprintf("the checkpoint didn't finish within %v of the failure", fenceSettleTimeout)
		if !job.DeletionTimestamp.IsZero() {
			why = fmt.Sprintf("the checkpoint didn't finish within %v of deletion", fenceSettleTimeout)
		}
		completed = true
	}

	pod, err := r.sourcePod(ctx, job, r.liveReader())
	if err != nil || pod == nil || pod.DeletionTimestamp != nil {
		return ctrl.Result{}, err != nil, err
	}
	if completed {
		return r.keepSourceFenced(ctx, job, origJob, pod, why)
	}
	if !triggered {
		why := "The migration failed before its checkpoint was triggered"
		if !job.DeletionTimestamp.IsZero() {
			why = "The migration was deleted before its checkpoint was triggered"
		}
		return r.unfenceSource(ctx, job, origJob, pod, cond, why, false)
	}
	if ok, diff := baseline.unchanged(pod); !ok {
		return r.keepSourceFenced(ctx, job, origJob, pod, diff)
	}
	return r.unfenceSource(ctx, job, origJob, pod, cond, "The source never stopped, and its checkpoint never completed", job.DeletionTimestamp.IsZero())
}

// checkpointOutcome reports whether the job's checkpoint of the source
// completed and whether it has settled, with why the source must stay fenced
// when it completed.
func (r *PodMigrationJobReconciler) checkpointOutcome(ctx context.Context, job *pmv1alpha1.PodMigrationJob) (completed, settled bool, why string, err error) {
	if job.Status.EvictingStartTime != nil || job.Annotations[util.AnnotationEvictingSince] != "" {
		return true, true, "the snapshot was durable, so the engine stopped the source", nil
	}
	provider := r.getSnapshotProvider(job)
	reporter, ok := provider.(snapshot.CheckpointReporter)
	if !ok {
		return true, true, "the snapshot engine doesn't report whether its checkpoint completed", nil
	}
	state, err := reporter.CheckpointState(ctx, job, job.Spec.PodRef.Name)
	if err != nil {
		return false, false, "", err
	}
	if !state.Settled && !state.Completed {
		// A trigger that's still there can start a checkpoint; delete it again.
		_ = provider.Cleanup(ctx, job, job.Spec.PodRef.Name)
	}
	return state.Completed, state.Settled, "the checkpoint completed, so the engine may stop the source", nil
}

// withinFenceSettleTimeout reports whether the job concluded less than
// fenceSettleTimeout ago.
func (r *PodMigrationJobReconciler) withinFenceSettleTimeout(job *pmv1alpha1.PodMigrationJob, cond *metav1.Condition) bool {
	concluded := cond.LastTransitionTime.Time
	if job.Status.CompletionTime != nil {
		concluded = job.Status.CompletionTime.Time
	}
	return time.Since(concluded) < fenceSettleTimeout
}

// keepSourceFenced records that the source stays fenced, and evicts it.
func (r *PodMigrationJobReconciler) keepSourceFenced(ctx context.Context, job, origJob *pmv1alpha1.PodMigrationJob, pod *corev1.Pod, why string) (ctrl.Result, bool, error) {
	message := fmt.Sprintf("The source stays fenced: %s. ", why)
	if metav1.GetControllerOf(pod) == nil {
		message += "Nothing replaces a pod without a controller, so it isn't evicted; delete it to release it"
	} else {
		message += "It's evicted so that its workload controller replaces it"
	}
	meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
		Type:               ConditionSourceFenced,
		Status:             metav1.ConditionTrue,
		Reason:             util.ReasonFenceKept,
		Message:            message,
		ObservedGeneration: job.Generation,
	})
	if err := r.patchStatus(ctx, job, origJob); err != nil {
		return ctrl.Result{}, true, err
	}
	*origJob = *job.DeepCopy()
	log.FromContext(ctx).Info("Keeping the source of a failed migration fenced", "pod", pod.Name, "why", why)
	r.recordPodEvent(ctx, job, corev1.EventTypeWarning, "SourceKeptFenced", "%s", message)
	metrics.RecordSourceFence("kept")
	return r.evictKeptSource(ctx, job, pod)
}

// unfenceSource returns the source to service. It records SourceFenced=False
// before it removes the label, so a job never claims a fence that's gone. The
// kubelet's next status write, within about 10 s, sets Ready again. With watch,
// the late-stop watch follows.
func (r *PodMigrationJobReconciler) unfenceSource(ctx context.Context, job, origJob *pmv1alpha1.PodMigrationJob, pod *corev1.Pod, cond *metav1.Condition, why string, watch bool) (ctrl.Result, bool, error) {
	fencedFor := time.Since(cond.LastTransitionTime.Time)
	meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
		Type:               ConditionSourceFenced,
		Status:             metav1.ConditionFalse,
		Reason:             util.ReasonUnfenced,
		Message:            why + ", so the source is back in service",
		ObservedGeneration: job.Generation,
	})
	if err := r.patchStatus(ctx, job, origJob); err != nil {
		return ctrl.Result{}, true, err
	}
	*origJob = *job.DeepCopy()
	if err := r.removeFenceLabel(ctx, pod); err != nil {
		return ctrl.Result{}, true, err
	}
	log.FromContext(ctx).Info("Returned the source of a failed migration to service", "pod", pod.Name, "why", why)
	r.recordPodEvent(ctx, job, corev1.EventTypeNormal, "SourceUnfenced", "%s, so the source is back in service", why)
	metrics.RecordSourceFence("unfenced")
	metrics.RecordSourceFencedDuration("unfenced", fencedFor.Seconds())
	if watch {
		return ctrl.Result{RequeueAfter: lateStopPollInterval}, true, nil
	}
	return ctrl.Result{}, false, nil
}

func (r *PodMigrationJobReconciler) removeFenceLabel(ctx context.Context, pod *corev1.Pod) error {
	if _, ok := pod.Labels[util.LabelFenced]; !ok {
		return nil
	}
	if err := r.patchSourceMetadata(ctx, pod, map[string]interface{}{
		"labels": map[string]interface{}{util.LabelFenced: nil},
	}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("removing %s from source pod %s: %w", util.LabelFenced, pod.Name, err)
	}
	return nil
}

// watchUnfencedSource is the late-stop watch: for a while after an unfence,
// it checks that the source still runs the containers it was fenced with. If
// they changed, the engine stopped the source after all, and the restarted
// instance has none of its state, so the source is fenced again and evicted.
func (r *PodMigrationJobReconciler) watchUnfencedSource(ctx context.Context, job, origJob *pmv1alpha1.PodMigrationJob, cond *metav1.Condition, pod *corev1.Pod) (ctrl.Result, bool, error) {
	if err := r.removeFenceLabel(ctx, pod); err != nil {
		return ctrl.Result{}, true, err
	}
	baseline, triggered := jobFenceBaseline(job)
	remaining := time.Until(cond.LastTransitionTime.Add(r.fenceLateStopWatch()))
	if !triggered || remaining <= 0 || !job.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, false, nil
	}
	next := ctrl.Result{RequeueAfter: min(lateStopPollInterval, remaining)}
	if ok, _ := baseline.unchanged(pod); ok {
		return next, true, nil
	}
	// The cache may lag; decide on what the API server says.
	live, err := r.sourcePod(ctx, job, r.liveReader())
	if err != nil {
		return ctrl.Result{}, true, err
	}
	if live == nil || live.DeletionTimestamp != nil {
		return ctrl.Result{}, false, nil
	}
	ok, diff := baseline.unchanged(live)
	if ok {
		return next, true, nil
	}
	message := fmt.Sprintf("The source stopped after it was returned to service (%s), so it's fenced again. ", diff)
	if metav1.GetControllerOf(live) == nil {
		message += "Nothing replaces a pod without a controller, so it isn't evicted; delete it to release it"
	} else {
		message += "It's evicted so that its workload controller replaces it"
	}
	meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
		Type:               ConditionSourceFenced,
		Status:             metav1.ConditionTrue,
		Reason:             util.ReasonFenceKept,
		Message:            message,
		ObservedGeneration: job.Generation,
	})
	if err := r.patchStatus(ctx, job, origJob); err != nil {
		return ctrl.Result{}, true, err
	}
	*origJob = *job.DeepCopy()
	log.FromContext(ctx).Info("The source stopped after it was unfenced; fencing it again", "pod", live.Name, "change", diff)
	r.recordPodEvent(ctx, job, corev1.EventTypeWarning, "SourceRefencedLateStop", "%s", message)
	metrics.RecordSourceFence("refenced")
	return r.evictKeptSource(ctx, job, live)
}

// evictKeptSource evicts a source that stays fenced after a failed migration,
// so that its workload controller replaces it. It makes sure the fence is in
// place first. The eviction honours PodDisruptionBudgets and the pod's own
// grace period; a fenced source is unhealthy, so under the default
// unhealthyPodEvictionPolicy the budget allows it while its healthy pods are
// enough. A pod without a controller stays fenced: nothing would replace it.
func (r *PodMigrationJobReconciler) evictKeptSource(ctx context.Context, job *pmv1alpha1.PodMigrationJob, pod *corev1.Pod) (ctrl.Result, bool, error) {
	if err := r.applyFence(ctx, pod); err != nil {
		return ctrl.Result{}, true, err
	}
	if metav1.GetControllerOf(pod) == nil {
		return ctrl.Result{}, false, nil
	}
	eviction := &policyv1.Eviction{
		ObjectMeta:    metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace},
		DeleteOptions: &metav1.DeleteOptions{},
	}
	if pod.UID != "" {
		uid := pod.UID
		eviction.DeleteOptions.Preconditions = &metav1.Preconditions{UID: &uid}
	}
	logger := log.FromContext(ctx)
	err := r.SubResource("eviction").Create(ctx, pod, eviction)
	switch {
	case err == nil || apierrors.IsNotFound(err):
		logger.Info("Evicted the fenced source of a failed migration", "pod", pod.Name)
		return ctrl.Result{RequeueAfter: fenceSettleInterval}, true, nil
	// IsInternalError covers the multi-PDB rejection, a 500 with no Reason,
	// only via its unknown-reason + HTTP 500 fallback. Pinned by
	// TestResolveSourceFence_ReasonlessMultiPDB500Retries (#43).
	case apierrors.IsTooManyRequests(err) || apierrors.IsConflict(err) || apierrors.IsInternalError(err):
		logger.Info("The fenced source's eviction was refused for now; retrying", "pod", pod.Name, "error", err.Error())
		return ctrl.Result{RequeueAfter: keptSourceEvictionRetryInterval}, true, nil
	default:
		return ctrl.Result{}, true, fmt.Errorf("evicting fenced source pod %s: %w", pod.Name, err)
	}
}

// addSourceFenceFinalizer records SourceFenceFinalizer on job before its source
// is fenced (#167).
func (r *PodMigrationJobReconciler) addSourceFenceFinalizer(ctx context.Context, job, origJob *pmv1alpha1.PodMigrationJob) error {
	if controllerutil.ContainsFinalizer(job, SourceFenceFinalizer) || !job.DeletionTimestamp.IsZero() {
		return nil
	}
	before := job.DeepCopy()
	controllerutil.AddFinalizer(job, SourceFenceFinalizer)
	if err := r.Patch(ctx, job, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
		return fmt.Errorf("adding %s finalizer: %w", SourceFenceFinalizer, err)
	}
	*origJob = *job.DeepCopy()
	return nil
}

// removeSourceFenceFinalizer removes SourceFenceFinalizer from job when the
// fence has settled or the source is no longer fenced by this job (#167).
func (r *PodMigrationJobReconciler) removeSourceFenceFinalizer(ctx context.Context, job, origJob *pmv1alpha1.PodMigrationJob) error {
	if !controllerutil.ContainsFinalizer(job, SourceFenceFinalizer) {
		return nil
	}
	before := job.DeepCopy()
	controllerutil.RemoveFinalizer(job, SourceFenceFinalizer)
	if err := r.Patch(ctx, job, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("removing %s finalizer: %w", SourceFenceFinalizer, err)
	}
	*origJob = *job.DeepCopy()
	return nil
}

// finalizeSourceFence settles the source pod's fence before a deleting
// PodMigrationJob is removed (#167). It marks an active job Failed (reason
// Deleted) so the eviction webhook allows eviction, then reuses
// resolveSourceFence. Once settled (or if settling remains blocked past the
// unwedge timeout), the finalizer is removed.
func (r *PodMigrationJobReconciler) finalizeSourceFence(ctx context.Context, job, origJob *pmv1alpha1.PodMigrationJob) (ctrl.Result, error) {
	// Clean up any snapshot trigger so no checkpoint can start or proceed while deleting.
	_ = r.getSnapshotProvider(job).Cleanup(ctx, job, job.Spec.PodRef.Name)

	// Transition active jobs to Failed (reason Deleted) so the eviction webhook
	// allows eviction instead of rejecting with 429 (#167), and resolveSourceFence
	// applies the standard failure settlement rules.
	if !invariants.IsTerminalPhase(job.Status.Phase) {
		prevPhase := job.Status.Phase
		job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseFailed
		now := metav1.Now()
		if job.Status.CompletionTime == nil {
			job.Status.CompletionTime = &now
		}
		meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
			Type:               "Ready",
			Status:             metav1.ConditionFalse,
			Reason:             "Deleted",
			Message:            "PodMigrationJob was deleted before migration completed",
			ObservedGeneration: job.Generation,
		})
		if err := r.patchStatus(ctx, job, origJob); err != nil {
			return ctrl.Result{}, err
		}
		*origJob = *job.DeepCopy()
		metrics.MarkPMJInactive(job.Namespace + "/" + job.Name)
		metrics.RecordOutcome("deleted")
		r.recordPreviousPhaseDuration(job, prevPhase)
		r.recordPodEvent(ctx, job, corev1.EventTypeWarning, "MigrationFailed", "PodMigrationJob was deleted before migration completed")
	}

	res, handled, err := r.resolveSourceFence(ctx, job, origJob)
	if !handled && err == nil {
		return ctrl.Result{}, r.removeSourceFenceFinalizer(ctx, job, origJob)
	}
	if err == nil {
		if live, lerr := r.sourcePod(ctx, job, r.liveReader()); lerr == nil && (live == nil || live.DeletionTimestamp != nil) {
			return ctrl.Result{}, r.removeSourceFenceFinalizer(ctx, job, origJob)
		}
	}
	unwedgeAnchor := job.DeletionTimestamp.Time
	if job.Status.CompletionTime != nil && job.Status.CompletionTime.Time.After(unwedgeAnchor) {
		unwedgeAnchor = job.Status.CompletionTime.Time
	}
	if time.Since(unwedgeAnchor) >= r.fenceDeleteUnwedgeTimeout() {
		log.FromContext(ctx).Info("Timed out settling source fence after job deletion; removing finalizer to unwedge deletion", "job", job.Name, "error", err)
		r.recordPodEvent(ctx, job, corev1.EventTypeWarning, "SourceFenceDeleteTimedOut",
			"Timed out settling source fence after job deletion; removing finalizer with source still fenced")
		return ctrl.Result{}, r.removeSourceFenceFinalizer(ctx, job, origJob)
	}
	return res, err
}

// isPodResizePendingOrInProgress reports whether originPod has an accepted in-place
// resize that has not yet been enacted by the kubelet (#332).
func isPodResizePendingOrInProgress(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if pod.Status.Resize == corev1.PodResizeStatusInProgress || pod.Status.Resize == corev1.PodResizeStatusDeferred {
		return true
	}
	var hasInfeasibleResize bool
	if pod.Status.Resize == corev1.PodResizeStatusInfeasible {
		hasInfeasibleResize = true
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodResizeInProgress && cond.Status == corev1.ConditionTrue {
			return true
		}
		if cond.Type == corev1.PodResizePending && cond.Status == corev1.ConditionTrue {
			if cond.Reason == "Infeasible" {
				hasInfeasibleResize = true
			} else {
				return true
			}
		}
	}

	statusByName := make(map[string]corev1.ContainerStatus, len(pod.Status.ContainerStatuses))
	for _, cs := range pod.Status.ContainerStatuses {
		statusByName[cs.Name] = cs
	}

	for _, c := range pod.Spec.Containers {
		cs, ok := statusByName[c.Name]
		if !ok || cs.Resources == nil {
			continue
		}
		// If allocated resources differ from acknowledged cgroup resources.
		// Compare only keys present in cs.Resources.Requests (#332): status resources
		// carry only cgroup-managed resources (cpu/memory/ephemeral-storage). Non-resizable
		// extended resources (such as nvidia.com/gpu) appear in AllocatedResources but are
		// omitted from status resources.
		if len(cs.AllocatedResources) > 0 {
			for k, v := range cs.AllocatedResources {
				cur, exists := cs.Resources.Requests[k]
				if !exists {
					continue
				}
				if v.Cmp(cur) != 0 {
					return true
				}
			}
		}
		// If spec resources differ from container status resources (spec ahead or behind status).
		// For an Infeasible resize, status is the real running size and the requested upsize
		// cannot fit on this node, so skip the spec/status comparison to avoid timing out at fence cap (#332).
		if !hasInfeasibleResize {
			for k, specReq := range c.Resources.Requests {
				if statusReq, exists := cs.Resources.Requests[k]; exists && specReq.Cmp(statusReq) != 0 {
					return true
				}
			}
			for k, specLim := range c.Resources.Limits {
				if statusLim, exists := cs.Resources.Limits[k]; exists && specLim.Cmp(statusLim) != 0 {
					return true
				}
			}
		}
	}
	return false
}
