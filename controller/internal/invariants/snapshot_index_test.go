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
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
	"github.com/gke-labs/pod-migration/controller/internal/restore"
)

func TestBuildSnapshotIndex_PrecedenceAndDedupe(t *testing.T) {
	primaryPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default",
			Name:      "pod-a",
			UID:       "uid-primary",
			Labels:    map[string]string{"source": "primary"},
		},
	}
	primaryPMJ := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default",
			Name:      "pmj-a",
			Labels:    map[string]string{"source": "primary"},
		},
	}

	snap := &ReconcileSnapshot{
		PrimaryPod: primaryPod,
		PrimaryPMJ: primaryPMJ,
		NamespacePods: []corev1.Pod{
			{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "pod-a", // duplicate of PrimaryPod; must be ignored
					UID:       "uid-ns-dup",
					Labels:    map[string]string{"source": "namespace"},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "pod-no-uid",
					UID:       "", // empty UID must not be indexed in podByUID
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "pod-b",
					UID:       "uid-b",
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "pod-b-dup-uid",
					UID:       "uid-b", // duplicate UID; podByUID keeps first-seen (pod-b)
				},
			},
		},
		NamespacePMJs: []pmv1alpha1.PodMigrationJob{
			{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "pmj-a", // duplicate of PrimaryPMJ; must be ignored
					Labels:    map[string]string{"source": "namespace"},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "pmj-b",
				},
			},
		},
	}

	idx := buildSnapshotIndex(snap)

	if len(idx.pods) != 4 {
		t.Fatalf("len(idx.pods) = %d, want 4", len(idx.pods))
	}
	if idx.pods[0] != primaryPod || idx.podByKey["default/pod-a"] != primaryPod {
		t.Fatalf("expected PrimaryPod to take precedence over duplicate NamespacePod")
	}
	if _, hasEmpty := idx.podByUID[""]; hasEmpty {
		t.Fatalf("expected empty UID to be excluded from podByUID")
	}
	if idx.podByUID["uid-primary"] != primaryPod {
		t.Fatalf("expected podByUID[uid-primary] to point to PrimaryPod")
	}
	if idx.podByUID["uid-b"] == nil || idx.podByUID["uid-b"].Name != "pod-b" {
		t.Fatalf("expected podByUID[uid-b] to keep first-seen pod-b, got %v", idx.podByUID["uid-b"])
	}

	if len(idx.jobs) != 2 {
		t.Fatalf("len(idx.jobs) = %d, want 2", len(idx.jobs))
	}
	if idx.jobs[0] != primaryPMJ || idx.jobByKey["default/pmj-a"] != primaryPMJ {
		t.Fatalf("expected PrimaryPMJ to take precedence over duplicate NamespacePMJ")
	}
}

func TestEngineEvaluate_DoesNotMutateCallerSnapshotIndex(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	snap := &ReconcileSnapshot{
		Now:        now,
		Reconciler: "PodMigrationJobReconciler",
		NamespacePods: []corev1.Pod{
			{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "ok-pod",
					UID:       "uid-1",
				},
			},
		},
	}

	engine := NewEngine(ModeObserve, nil)
	vs, _ := engine.Evaluate(t.Context(), snap)
	if len(vs) != 0 {
		t.Fatalf("expected 0 violations on first evaluate, got %d: %+v", len(vs), vs)
	}
	if snap.index != nil {
		t.Fatalf("expected caller snap.index to remain nil after Engine.Evaluate")
	}

	// Mutate snap in place and re-evaluate to verify no stale index is cached.
	snap.NamespacePMJs = append(snap.NamespacePMJs, pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "kube-system",
			Name:      "forbidden-pmj",
		},
	})
	vs, _ = engine.Evaluate(t.Context(), snap)
	if len(vs) != 1 || vs[0].InvariantID != "I8" || vs[0].Reason != "SystemNamespacePMJCreated" {
		t.Fatalf("expected I8 violation after mutating reused snapshot, got %+v", vs)
	}
	if snap.index != nil {
		t.Fatalf("expected caller snap.index to remain nil after second Engine.Evaluate")
	}
}

func TestEvaluateI1_SamePodMultiOrderDedupeAndUnknownJobIndexing(t *testing.T) {
	const altKey = "alt.example.io/ps-name"
	gvisor := restore.GVisorRuntimeClass

	restoreOrders := func(engineName string, pod *corev1.Pod) (string, bool, bool) {
		if pod == nil || pod.Annotations == nil {
			return "", false, false
		}
		if engineName == "alt-engine" {
			v, ok := pod.Annotations[altKey]
			if !ok {
				return "", false, false
			}
			v = strings.TrimSpace(v)
			return v, v == "", true
		}
		if engineName == "" {
			if v, ok := pod.Annotations[altKey]; ok {
				v = strings.TrimSpace(v)
				return v, v == "", true
			}
		}
		return gkeRestoreOrder(pod)
	}

	t.Run("GVisorPodTwoOrdersSameSnapshotEmitsSingleRebindViolation", func(t *testing.T) {
		// A gVisor pod assigned to an alt-engine job carrying both altKey and
		// podsnapshot.gke.io/ps-name pointing to "snap-1" produces two entries
		// in consumers["snap-1"] for the same podIdx; I1 must emit only one
		// ConsumedSnapshotReboundAfterGateRelease violation for that pod.
		snap := &ReconcileSnapshot{
			RestoreOrders: restoreOrders,
			NamespacePMJs: []pmv1alpha1.PodMigrationJob{
				{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "pmj-consumed",
					},
					Status: pmv1alpha1.PodMigrationJobStatus{
						Phase:          pmv1alpha1.PodMigrationJobPhaseSucceeded,
						Consumed:       true,
						GateReleased:   true,
						SnapshotRef:    "snap-1",
						RestoredPodUID: "uid-original",
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Namespace:   "default",
						Name:        "pmj-alt",
						Annotations: map[string]string{AnnotationEngine: "alt-engine"},
					},
					Status: pmv1alpha1.PodMigrationJobStatus{
						Phase: pmv1alpha1.PodMigrationJobPhaseRestoring,
					},
				},
			},
			NamespacePods: []corev1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "gvisor-rebound",
						UID:       "uid-rebound",
						Annotations: map[string]string{
							AnnotationAssignedPMJ: "pmj-alt",
							altKey:                "snap-1",
							AnnotationPSName:      "snap-1",
						},
					},
					Spec: corev1.PodSpec{
						RuntimeClassName: &gvisor,
					},
				},
			},
		}

		vs := EvaluateI1(snap)
		rebindCount := 0
		for _, v := range vs {
			if v.Reason == "ConsumedSnapshotReboundAfterGateRelease" {
				rebindCount++
			}
		}
		if rebindCount != 1 {
			t.Fatalf("expected exactly 1 ConsumedSnapshotReboundAfterGateRelease violation, got %d (%+v)", rebindCount, vs)
		}
	})

	t.Run("UnknownJobPodWithRestoreOrdersIndexedPerEngineAndOrdered", func(t *testing.T) {
		// Unassigned pods carry both altKey ("snap-alt") and AnnotationPSName ("snap-gke").
		// When RestoreOrders is wired, unknownJobPods must be indexed per engine so the
		// GKE consumed job finds "snap-gke" even though engineName="" returned "snap-alt",
		// and violations preserve pod slice order.
		snap := &ReconcileSnapshot{
			RestoreOrders: restoreOrders,
			NamespacePMJs: []pmv1alpha1.PodMigrationJob{
				{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "pmj-gke-consumed",
					},
					Status: pmv1alpha1.PodMigrationJobStatus{
						Phase:          pmv1alpha1.PodMigrationJobPhaseSucceeded,
						Consumed:       true,
						GateReleased:   true,
						SnapshotRef:    "snap-gke",
						RestoredPodUID: "uid-first",
					},
				},
			},
			NamespacePods: []corev1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "unknown-pod-0",
						UID:       "uid-u0",
						Annotations: map[string]string{
							altKey:           "snap-alt",
							AnnotationPSName: "snap-gke",
						},
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "known-pod-1",
						UID:       "uid-k1",
						Annotations: map[string]string{
							AnnotationAssignedPMJ: "pmj-gke-consumed",
							AnnotationPSName:      "snap-gke",
						},
					},
				},
			},
		}

		vs := EvaluateI1(snap)
		var reboundPods []string
		for _, v := range vs {
			if v.Reason == "ConsumedSnapshotReboundAfterGateRelease" {
				reboundPods = append(reboundPods, v.PodName)
			}
		}
		if len(reboundPods) != 2 || reboundPods[0] != "unknown-pod-0" || reboundPods[1] != "known-pod-1" {
			t.Fatalf("rebound pods = %v, want [unknown-pod-0 known-pod-1]", reboundPods)
		}
	})
}

func TestEvaluateI11_UIDOnlyAndNameOnlyLookups(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	fencedAt := metav1.NewTime(now.Add(-SourceFencedGraceWindow - time.Second))

	t.Run("UIDOnlyLookupViaPodByUID", func(t *testing.T) {
		snap := &ReconcileSnapshot{
			Now: now,
			NamespacePMJs: []pmv1alpha1.PodMigrationJob{
				{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "pmj-uid-only",
					},
					Spec: pmv1alpha1.PodMigrationJobSpec{
						TargetPodUID: "src-uid-only",
						// PodRef.Name intentionally empty to pin podByUID lookup.
					},
					Status: pmv1alpha1.PodMigrationJobStatus{
						Phase: pmv1alpha1.PodMigrationJobPhaseEvicting,
						Conditions: []metav1.Condition{
							{
								Type:               ConditionSourceFenced,
								Status:             metav1.ConditionTrue,
								LastTransitionTime: fencedAt,
							},
						},
					},
				},
			},
			NamespacePods: []corev1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "source-pod-uid",
						UID:       types.UID("src-uid-only"),
					},
				},
			},
		}

		vs := EvaluateI11(snap)
		if len(vs) != 2 {
			t.Fatalf("expected 2 I11 violations (missing label + Ready not fenced), got %d: %+v", len(vs), vs)
		}
		if vs[0].PodName != "source-pod-uid" || vs[0].Reason != "SourcePodMissingFenceLabel" {
			t.Fatalf("unexpected first violation: %+v", vs[0])
		}
		if vs[1].PodName != "source-pod-uid" || vs[1].Reason != "SourcePodReadyNotFenced" {
			t.Fatalf("unexpected second violation: %+v", vs[1])
		}
	})

	t.Run("NameOnlyLookupViaPodByKey", func(t *testing.T) {
		snap := &ReconcileSnapshot{
			Now: now,
			NamespacePMJs: []pmv1alpha1.PodMigrationJob{
				{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "pmj-name-only",
					},
					Spec: pmv1alpha1.PodMigrationJobSpec{
						PodRef: corev1.LocalObjectReference{Name: "source-pod-name"},
						// TargetPodUID intentionally empty to pin podByKey lookup.
					},
					Status: pmv1alpha1.PodMigrationJobStatus{
						Phase: pmv1alpha1.PodMigrationJobPhaseEvicting,
						Conditions: []metav1.Condition{
							{
								Type:               ConditionSourceFenced,
								Status:             metav1.ConditionTrue,
								LastTransitionTime: fencedAt,
							},
						},
					},
				},
			},
			NamespacePods: []corev1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "source-pod-name",
						UID:       types.UID("some-uid"),
					},
				},
			},
		}

		vs := EvaluateI11(snap)
		if len(vs) != 2 {
			t.Fatalf("expected 2 I11 violations (missing label + Ready not fenced), got %d: %+v", len(vs), vs)
		}
		if vs[0].PodName != "source-pod-name" || vs[0].Reason != "SourcePodMissingFenceLabel" {
			t.Fatalf("unexpected first violation: %+v", vs[0])
		}
		if vs[1].PodName != "source-pod-name" || vs[1].Reason != "SourcePodReadyNotFenced" {
			t.Fatalf("unexpected second violation: %+v", vs[1])
		}
	})
}
