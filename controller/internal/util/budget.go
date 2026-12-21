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

package util

import (
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
)

const (
	// ConditionDisruptionBudgetChecked is the job condition that reports the
	// last disruption budget check before the checkpoint (#42).
	ConditionDisruptionBudgetChecked = "DisruptionBudgetChecked"

	// ReasonDisruptionBudgetTimeout is the Ready reason of a job that waited in
	// Pending for the source's PodDisruptionBudget until its deadline, with the
	// budget refusing its last check. Such a job checkpointed nothing, so the
	// eviction webhook replaces it with a fresh job on the next eviction instead
	// of allowing a cold eviction (#42).
	ReasonDisruptionBudgetTimeout = "DisruptionBudgetTimeout"

	// ReasonDisruptionPolicyTimeout is the Ready reason of a job that waited in
	// Pending until its deadline because an admission webhook on evictions,
	// whose failurePolicy is Fail, couldn't be called on its last check (#292).
	// Like a DisruptionBudgetTimeout job, it checkpointed nothing, and the
	// eviction webhook replaces it with a fresh job on the next eviction.
	ReasonDisruptionPolicyTimeout = "DisruptionPolicyTimeout"
)

// WaitingForDisruptionBudget reports whether a Pending job's last budget check
// didn't allow the disruption.
func WaitingForDisruptionBudget(job *pmv1alpha1.PodMigrationJob) bool {
	if job == nil || job.Status.Phase != pmv1alpha1.PodMigrationJobPhasePending {
		return false
	}
	cond := meta.FindStatusCondition(job.Status.Conditions, ConditionDisruptionBudgetChecked)
	return cond != nil && cond.Status != metav1.ConditionTrue
}

// FailedOnDisruptionBudget reports whether job failed waiting in Pending, with
// nothing checkpointed, for the budget or for an admission webhook on
// evictions that couldn't be called (#292): the jobs that the eviction webhook
// replaces with a fresh one instead of allowing a cold eviction.
func FailedOnDisruptionBudget(job *pmv1alpha1.PodMigrationJob) bool {
	if job == nil || job.Status.Phase != pmv1alpha1.PodMigrationJobPhaseFailed {
		return false
	}
	ready := meta.FindStatusCondition(job.Status.Conditions, "Ready")
	return ready != nil && (ready.Reason == ReasonDisruptionBudgetTimeout || ready.Reason == ReasonDisruptionPolicyTimeout)
}
