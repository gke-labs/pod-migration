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

package invariants

import (
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
)

func buildBenchmarkSnapshot(now time.Time, migratedCount, unmigratedCount int, restoreOrders RestoreOrderFunc) *ReconcileSnapshot {
	pods := make([]corev1.Pod, 0, migratedCount+unmigratedCount)
	jobs := make([]pmv1alpha1.PodMigrationJob, migratedCount)

	for i := 0; i < migratedCount; i++ {
		srcUID := types.UID(fmt.Sprintf("src-uid-%03d", i))
		dstUID := types.UID(fmt.Sprintf("dst-uid-%03d", i))
		podName := fmt.Sprintf("workload-%03d", i)
		pmjName := fmt.Sprintf("pmj-%03d", i)
		snapRef := fmt.Sprintf("snap-%03d", i)

		pods = append(pods, corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:         "default",
				Name:              podName,
				UID:               dstUID,
				CreationTimestamp: metav1.NewTime(now.Add(-2 * time.Minute)),
				Labels: map[string]string{
					LabelPodTemplateHash: "hash-v1",
				},
				Annotations: map[string]string{
					AnnotationAssignedPMJ: pmjName,
					AnnotationPSName:      snapRef,
				},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
			},
		})

		jobs[i] = pmv1alpha1.PodMigrationJob{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:         "default",
				Name:              pmjName,
				CreationTimestamp: metav1.NewTime(now.Add(-3 * time.Minute)),
				Labels: map[string]string{
					LabelPMJPodTemplateHash: "hash-v1",
				},
			},
			Spec: pmv1alpha1.PodMigrationJobSpec{
				PodRef:       corev1.LocalObjectReference{Name: podName},
				TargetPodUID: string(srcUID),
			},
			Status: pmv1alpha1.PodMigrationJobStatus{
				Phase:           pmv1alpha1.PodMigrationJobPhaseSucceeded,
				SnapshotRef:     snapRef,
				Consumed:        true,
				GateReleased:    true,
				RestoredPodName: podName,
				RestoredPodUID:  string(dstUID),
				Conditions: []metav1.Condition{
					{
						Type:   ConditionRestored,
						Status: metav1.ConditionTrue,
						Reason: ReasonRestoreInferred,
					},
				},
			},
		}
	}

	for i := 0; i < unmigratedCount; i++ {
		pods = append(pods, corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:         "default",
				Name:              fmt.Sprintf("ordinary-%03d", i),
				UID:               types.UID(fmt.Sprintf("ordinary-uid-%03d", i)),
				CreationTimestamp: metav1.NewTime(now.Add(-10 * time.Minute)),
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
			},
		})
	}

	return &ReconcileSnapshot{
		Now:           now,
		Reconciler:    "PodMigrationJobReconciler",
		PrimaryPMJ:    &jobs[0],
		NamespacePMJs: jobs,
		NamespacePods: pods,
		RestoreOrders: restoreOrders,
	}
}

func BenchmarkEngineEvaluate_100Pods(b *testing.B) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	b.Run("AssignedOnly", func(b *testing.B) {
		snap := buildBenchmarkSnapshot(now, 100, 0, nil)
		engine := NewEngine(ModeObserve, nil)
		ctx := b.Context()

		if vs, _ := engine.Evaluate(ctx, snap); len(vs) != 0 {
			b.Fatalf("expected 0 violations in benchmark snapshot, got %d: %+v", len(vs), vs[0])
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			vs, _ := engine.Evaluate(ctx, snap)
			if len(vs) != 0 {
				b.Fatalf("unexpected violations: %d", len(vs))
			}
		}
	})

	b.Run("RestoreOrdersWithUnmigrated", func(b *testing.B) {
		restoreOrders := func(_ string, pod *corev1.Pod) (string, bool, bool) {
			if pod == nil || pod.Annotations == nil {
				return "", false, false
			}
			val, ok := pod.Annotations[AnnotationPSName]
			if !ok {
				return "", false, false
			}
			trimmed := strings.TrimSpace(val)
			if trimmed == "" {
				return "", true, true
			}
			return trimmed, false, true
		}
		snap := buildBenchmarkSnapshot(now, 100, 400, restoreOrders)
		engine := NewEngine(ModeObserve, nil)
		ctx := b.Context()

		if vs, _ := engine.Evaluate(ctx, snap); len(vs) != 0 {
			b.Fatalf("expected 0 violations in benchmark snapshot, got %d: %+v", len(vs), vs[0])
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			vs, _ := engine.Evaluate(ctx, snap)
			if len(vs) != 0 {
				b.Fatalf("unexpected violations: %d", len(vs))
			}
		}
	})
}
