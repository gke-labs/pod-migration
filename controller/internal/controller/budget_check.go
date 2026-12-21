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
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
	"github.com/gke-labs/pod-migration/controller/internal/metrics"
	"github.com/gke-labs/pod-migration/controller/internal/util"
)

// The disruption budget check (#42). Before the checkpoint, the controller asks
// the API server, with a dry-run eviction of the source, whether the pod's
// PodDisruptionBudgets allow the disruption now. A checkpoint is followed by
// the source's eviction, so checkpointing a pod whose eviction a budget then
// blocks leaves the workload down: the source is stopped, and the replacement
// waits for the source to go. While the budget is exhausted, the job waits in
// Pending and checkpoints nothing.
const (
	// ConditionDisruptionBudgetChecked reports the last budget check.
	ConditionDisruptionBudgetChecked = util.ConditionDisruptionBudgetChecked

	reasonBudgetAllowed    = "Allowed"
	reasonBudgetExhausted  = "BudgetExhausted"
	reasonBudgetCheckError = "CheckError"
	// reasonPolicyUnavailable: an admission webhook on evictions whose
	// failurePolicy is Fail couldn't be called (#292). An evictor's eviction
	// normally fails on the same webhook, so the job waits as it does for the
	// budget, and times out the same way, to be replaced by a fresh job.
	reasonPolicyUnavailable = "PolicyUnavailable"

	// A waiting job checks the budget again after half the time the budget has
	// blocked it so far, between budgetRecheckInterval and
	// budgetRecheckMaxInterval, plus up to budgetRecheckJitter of that, so the
	// jobs of a large drain neither keep the API server busy nor check in step.
	budgetRecheckInterval    = 5 * time.Second
	budgetRecheckMaxInterval = 30 * time.Second
	budgetRecheckJitter      = 0.2
)

// DisruptionBudgetChecker checks whether the source's disruption budget allows
// its eviction now.
type DisruptionBudgetChecker interface {
	// Check returns the condition reason for the result: Allowed, or
	// BudgetExhausted, MigrationsInFlight, PolicyUnavailable or CheckError
	// together with the error.
	Check(ctx context.Context, job *pmv1alpha1.PodMigrationJob, podName string) (string, error)
}

// EvictionBudgetChecker checks the budget with a dry-run eviction of the source.
type EvictionBudgetChecker struct {
	Client client.Client
}

// Check sends a dry-run eviction of the source. The eviction carries the
// source's UID as a precondition, so a pod that was replaced under the same
// name is never checked in its place. The eviction webhook lets dry runs
// through without side effects.
func (c EvictionBudgetChecker) Check(ctx context.Context, job *pmv1alpha1.PodMigrationJob, podName string) (string, error) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: job.Namespace}}
	eviction := &policyv1.Eviction{
		ObjectMeta:    metav1.ObjectMeta{Name: podName, Namespace: job.Namespace},
		DeleteOptions: &metav1.DeleteOptions{},
	}
	if job.Spec.TargetPodUID != "" {
		uid := types.UID(job.Spec.TargetPodUID)
		eviction.DeleteOptions.Preconditions = &metav1.Preconditions{UID: &uid}
	}
	err := c.Client.SubResource("eviction").Create(ctx, pod, eviction, client.DryRunAll)
	_, webhookDown := webhookCallFailure(err)
	switch {
	case err == nil:
		return reasonBudgetAllowed, nil
	case apierrors.IsTooManyRequests(err) && apierrors.HasStatusCause(err, policyv1.DisruptionBudgetCause):
		// The eviction API marks a budget's refusal with this cause. Any other
		// 429, such as API Priority and Fairness throttling the request, isn't
		// the budget's answer.
		return reasonBudgetExhausted, err
	case webhookDown:
		// An admission webhook with failurePolicy: Fail couldn't be called.
		// Unless the webhook exempts some callers, or fails only dry runs, the
		// evictor's own eviction fails on it too. Then a cold eviction at the
		// deadline wouldn't get anyone through sooner: it would only turn the
		// warm migration that can run once the webhook is back into a cold
		// one (#292).
		return reasonPolicyUnavailable, err
	default:
		return reasonBudgetCheckError, err
	}
}

// skipsDisruptionBudgetCheck reports whether the job skips the budget check.
// Spot preemption is an involuntary disruption, which budgets don't cover,
// and the node goes away whatever the budget says.
func skipsDisruptionBudgetCheck(job *pmv1alpha1.PodMigrationJob) bool {
	return isSpotPreemptionJob(job)
}

// isSpotPreemptionJob reports whether the node preemption controller created
// job, for a Spot preemption or a GKE host maintenance event
// (util.IsNodePreempting): either way the node goes away. Only the controller creates and labels jobs; no
// tenant role is granted write access to PodMigrationJobs.
func isSpotPreemptionJob(job *pmv1alpha1.PodMigrationJob) bool {
	return job.Labels[util.LabelTriggerSource] == util.TriggerSourceSpotPreemption ||
		job.Annotations[util.AnnotationTriggerSource] == util.TriggerSourceSpotPreemption
}

// checkDisruptionBudget runs the budget check and counts the result. On
// Allowed it records the condition on job (the caller persists it) and returns
// proceed=true. A dry run that finds no source pod fails the job, since there's
// nothing left to migrate. On any other result it records the condition,
// persists the status if it changed, emits MigrationDeferredByPDB the first
// time the budget blocks the job, or MigrationDeferredByPolicy the first time
// an admission webhook can't be called, and returns the result that requeues
// the next check.
func (r *PodMigrationJobReconciler) checkDisruptionBudget(ctx context.Context, job, origJob *pmv1alpha1.PodMigrationJob, podName string) (res ctrl.Result, proceed bool, err error) {
	reason, checkErr := r.BudgetChecker.Check(ctx, job, podName)
	switch reason {
	case reasonBudgetAllowed:
		metrics.RecordBudgetCheck("allowed")
		meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
			Type:               ConditionDisruptionBudgetChecked,
			Status:             metav1.ConditionTrue,
			Reason:             reasonBudgetAllowed,
			Message:            "A dry-run eviction of the source was allowed",
			ObservedGeneration: job.Generation,
		})
		return ctrl.Result{}, true, nil
	case reasonBudgetExhausted:
		metrics.RecordBudgetCheck("budget_exhausted")
	case reasonMigrationsInFlight:
		metrics.RecordBudgetCheck("in_flight")
	case reasonPolicyUnavailable:
		metrics.RecordBudgetCheck("policy_unavailable")
	default:
		reason = reasonBudgetCheckError
		metrics.RecordBudgetCheck("check_error")
		if apierrors.IsNotFound(checkErr) {
			return ctrl.Result{}, false, r.failSourceGone(ctx, job, origJob)
		}
	}

	prev := meta.FindStatusCondition(job.Status.Conditions, ConditionDisruptionBudgetChecked)
	// MigrationDeferredByPDB marks the first refusal by the budget or by the
	// migrations in flight under it. During a drain, a job goes back and forth
	// between the two as its siblings migrate, which doesn't repeat it.
	firstBlock := prev == nil || (prev.Reason != reasonBudgetExhausted && prev.Reason != reasonMigrationsInFlight)
	// Likewise MigrationDeferredByPolicy marks the first check that an
	// admission webhook couldn't be called for. Decided before the condition
	// is written below, which overwrites prev in place.
	firstPolicyBlock := prev == nil || prev.Reason != reasonPolicyUnavailable
	status := metav1.ConditionFalse
	refusal := fmt.Sprint(checkErr)
	if cause, ok := apierrors.StatusCause(checkErr, policyv1.DisruptionBudgetCause); ok {
		refusal = cause.Message // names the budget and its healthy pod counts
	}
	message := fmt.Sprintf("A dry-run eviction of the source was refused, so nothing is checkpointed yet: %s", refusal)
	switch reason {
	case reasonBudgetCheckError:
		status = metav1.ConditionUnknown
		message = fmt.Sprintf("The dry-run eviction of the source failed, so nothing is checkpointed yet: %v", checkErr)
	case reasonMigrationsInFlight:
		message = fmt.Sprintf("Other migrations under the PodDisruptionBudget are in flight, so nothing is checkpointed yet: %v", checkErr)
	case reasonPolicyUnavailable:
		// Not the error itself: it carries the webhook's URL.
		message = fmt.Sprintf("A dry-run eviction of the source failed because %s, so nothing is checkpointed yet; the job waits until it can be called", policyUnavailable(checkErr))
	}
	meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
		Type:               ConditionDisruptionBudgetChecked,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: job.Generation,
	})
	// Rechecks that change nothing don't patch the status.
	if !equality.Semantic.DeepEqual(job.Status, origJob.Status) {
		if err := r.patchStatus(ctx, job, origJob); err != nil {
			return ctrl.Result{}, false, err
		}
	}
	if firstBlock && reason == reasonBudgetExhausted {
		r.recordPodEvent(ctx, job, corev1.EventTypeNormal, "MigrationDeferredByPDB",
			"Migration is waiting for the PodDisruptionBudget to allow a disruption (%s); nothing has been checkpointed", refusal)
	}
	if firstBlock && reason == reasonMigrationsInFlight {
		r.recordPodEvent(ctx, job, corev1.EventTypeNormal, "MigrationDeferredByPDB",
			"Migration is waiting for other migrations under the PodDisruptionBudget to finish (%v); nothing has been checkpointed", checkErr)
	}
	if firstPolicyBlock && reason == reasonPolicyUnavailable {
		r.recordPodEvent(ctx, job, corev1.EventTypeNormal, "MigrationDeferredByPolicy",
			"Migration is waiting because %s; nothing has been checkpointed", policyUnavailable(checkErr))
	}
	deadline := migrationDeadlineAnchor(job).Add(r.getMigrationTimeout(job))
	after := budgetRecheckAfter(meta.FindStatusCondition(job.Status.Conditions, ConditionDisruptionBudgetChecked),
		deadline, time.Now())
	logger := log.FromContext(ctx)
	if reason == reasonPolicyUnavailable {
		// The condition and the event leave the error out, since it carries
		// the webhook's URL. The controller's own log keeps it, so operators
		// can tell why the webhook couldn't be called.
		logger = logger.WithValues("dryRunError", fmt.Sprint(checkErr))
	}
	logger.Info("Disruption budget doesn't allow the source's eviction yet; waiting in Pending", "reason", reason, "recheckAfter", after)
	return ctrl.Result{RequeueAfter: after}, false, nil
}

// budgetRecheckAfter returns how long a waiting job waits for its next budget
// check: half the time since cond's last transition, between
// budgetRecheckInterval and budgetRecheckMaxInterval, plus jitter. It never
// waits more than a second past the job's deadline, so the job times out on
// time; I4 allows only 30 s.
func budgetRecheckAfter(cond *metav1.Condition, deadline, now time.Time) time.Duration {
	interval := budgetRecheckInterval
	if cond != nil {
		interval = min(max(now.Sub(cond.LastTransitionTime.Time)/2, budgetRecheckInterval), budgetRecheckMaxInterval)
	}
	after := wait.Jitter(interval, budgetRecheckJitter)
	if untilDeadline := deadline.Sub(now) + time.Second; untilDeadline < after {
		after = max(untilDeadline, time.Second)
	}
	return after
}

// failSourceGone fails a Pending job whose dry-run eviction found no source
// pod, as the source check at the top of the Pending phase does when the pod
// is gone from the cache.
func (r *PodMigrationJobReconciler) failSourceGone(ctx context.Context, job, origJob *pmv1alpha1.PodMigrationJob) error {
	const message = "Origin pod no longer exists in Pending state"
	log.FromContext(ctx).Info("The dry-run eviction found no origin pod in Pending state, failing migration job")
	job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseFailed
	now := metav1.Now()
	job.Status.CompletionTime = &now
	meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             metav1.ConditionFalse,
		Reason:             "PodNotFound",
		Message:            message,
		ObservedGeneration: job.Generation,
	})
	if err := r.patchStatus(ctx, job, origJob); err != nil {
		return err
	}
	metrics.MarkPMJInactive(job.Namespace + "/" + job.Name)
	metrics.RecordPhaseDuration("pending", time.Since(job.CreationTimestamp.Time).Seconds())
	metrics.RecordOutcome("failed")
	r.recordPodEvent(ctx, job, corev1.EventTypeWarning, "MigrationFailed", message)
	return nil
}

// waitingForDisruptionBudget reports whether a Pending job's last budget check
// didn't allow the disruption.
func waitingForDisruptionBudget(job *pmv1alpha1.PodMigrationJob) bool {
	return util.WaitingForDisruptionBudget(job)
}

// refusedByDisruptionBudget reports whether a Pending job's last budget check
// was refused by the budget itself, or by the other migrations in flight under
// it. Only such a job times out as DisruptionBudgetTimeout, which the eviction
// webhook answers with a fresh job. A check that keeps failing for another
// reason, such as an eviction webhook that doesn't support dry runs, times out
// as a plain Timeout, which falls back to a cold eviction instead of waiting
// forever. A check deferred because an admission webhook couldn't be called
// is deferredByEvictionPolicy instead.
func refusedByDisruptionBudget(job *pmv1alpha1.PodMigrationJob) bool {
	if job.Status.Phase != pmv1alpha1.PodMigrationJobPhasePending {
		return false
	}
	cond := meta.FindStatusCondition(job.Status.Conditions, ConditionDisruptionBudgetChecked)
	return cond != nil && cond.Status == metav1.ConditionFalse &&
		(cond.Reason == reasonBudgetExhausted || cond.Reason == reasonMigrationsInFlight)
}

// deferredByEvictionPolicy reports whether a Pending job's last budget check
// was deferred because an admission webhook on evictions couldn't be called
// (#292). Such a job checkpointed nothing either, so it times out as
// DisruptionPolicyTimeout, which the eviction webhook also answers with a
// fresh job.
func deferredByEvictionPolicy(job *pmv1alpha1.PodMigrationJob) bool {
	if job.Status.Phase != pmv1alpha1.PodMigrationJobPhasePending {
		return false
	}
	cond := meta.FindStatusCondition(job.Status.Conditions, ConditionDisruptionBudgetChecked)
	return cond != nil && cond.Status == metav1.ConditionFalse && cond.Reason == reasonPolicyUnavailable
}
