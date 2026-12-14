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
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
	"github.com/gke-labs/pod-migration/controller/internal/engine"
	"github.com/gke-labs/pod-migration/controller/internal/metrics"
	"github.com/gke-labs/pod-migration/controller/internal/util"
)

// cordonedTestNode is the cordoned node that tests put a pod without a
// controller on, so that its eviction starts a migration, as in a drain.
const cordonedTestNode = "cordoned-node"

// cordonedNode returns a cordoned node named name.
func cordonedNode(name string) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       corev1.NodeSpec{Unschedulable: true},
	}
}

const (
	barePodTestPod  = "solo-db"
	barePodTestUID  = "solo-db-uid"
	barePodTestNode = "node-1"
	barePodSkipped  = "skipping migration: pod has no controller and its node is not cordoned or draining"
)

// barePodTestObjects returns an opted-in gVisor pod on nodeName, with owners,
// and a Ready manual+stop PodSnapshotPolicy that selects it.
func barePodTestObjects(nodeName string, owners []metav1.OwnerReference) []client.Object {
	gvisor := "gvisor"
	psp := &unstructured.Unstructured{}
	psp.SetGroupVersionKind(schema.GroupVersionKind{Group: "podsnapshot.gke.io", Version: "v1", Kind: "PodSnapshotPolicy"})
	psp.SetName("psp-manual")
	psp.SetNamespace("default")
	psp.Object["spec"] = map[string]interface{}{
		"selector":      map[string]interface{}{"matchLabels": map[string]interface{}{"pod-migration.gke.io/enabled": "true"}},
		"triggerConfig": map[string]interface{}{"type": "manual", "postCheckpoint": "stop"},
	}
	psp.Object["status"] = map[string]interface{}{"conditions": []interface{}{map[string]interface{}{"type": "Ready", "status": "True"}}}
	return []client.Object{
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:       "default",
				Name:            barePodTestPod,
				UID:             types.UID(barePodTestUID),
				Labels:          map[string]string{"pod-migration.gke.io/enabled": "true"},
				OwnerReferences: owners,
			},
			Spec: corev1.PodSpec{RuntimeClassName: &gvisor, NodeName: nodeName},
		},
		psp,
	}
}

// schedulableNode returns a node that is neither cordoned nor being drained.
func schedulableNode(name string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
}

func barePodTestClient(objs []client.Object, funcs *interceptor.Funcs) client.Client {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)
	b := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...)
	if funcs != nil {
		b = b.WithInterceptorFuncs(*funcs)
	}
	return b.Build()
}

func evictBarePod(gate *EvictionGate) admission.Response {
	req := admission.Request{}
	req.Namespace = "default"
	req.Name = barePodTestPod
	req.SubResource = "eviction"
	return gate.Handle(context.Background(), req)
}

func handleBarePodEviction(t *testing.T, objs []client.Object, funcs *interceptor.Funcs) (admission.Response, client.Client) {
	t.Helper()
	c := barePodTestClient(objs, funcs)
	return evictBarePod(&EvictionGate{Client: c, APIReader: c, Recorder: record.NewFakeRecorder(10)}), c
}

func barePodJobExists(t *testing.T, c client.Client) bool {
	t.Helper()
	job := &pmv1alpha1.PodMigrationJob{}
	err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: util.FormatPMJName(barePodTestPod, barePodTestUID)}, job)
	if err != nil && !apierrors.IsNotFound(err) {
		t.Fatalf("getting the job: %v", err)
	}
	return err == nil
}

func barePodSkips() float64 {
	return testutil.ToFloat64(metrics.SkippedMigrationsTotal.WithLabelValues("bare_pod_not_draining", engine.GKEPodSnapshotsName))
}

// TestEvictionGate_BarePodMigratesOnlyOffDrainingNodes: a pod without a
// controller is migrated only when its node is cordoned or the cluster
// autoscaler is draining it. Anywhere else, its eviction is allowed without a
// job. A pod with a controller is migrated wherever it runs.
func TestEvictionGate_BarePodMigratesOnlyOffDrainingNodes(t *testing.T) {
	schedulable := schedulableNode(barePodTestNode)
	autoscalerDraining := schedulableNode(barePodTestNode)
	autoscalerDraining.Spec.Taints = []corev1.Taint{{Key: taintToBeDeletedByClusterAutoscaler, Value: "1765000000", Effect: corev1.TaintEffectNoSchedule}}
	// The cluster autoscaler marks a node it only considers removing with a
	// soft taint; it doesn't evict anything from that node yet.
	autoscalerCandidate := schedulableNode(barePodTestNode)
	autoscalerCandidate.Spec.Taints = []corev1.Taint{{Key: "DeletionCandidateOfClusterAutoscaler", Value: "1765000000", Effect: corev1.TaintEffectPreferNoSchedule}}
	replicaSet := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "solo-db-rs", UID: "solo-db-rs-uid"}}
	controlledByReplicaSet := []metav1.OwnerReference{{
		APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "solo-db-rs", UID: "solo-db-rs-uid", Controller: ptr(true),
	}}
	ownedButNotControlled := []metav1.OwnerReference{{
		APIVersion: "v1", Kind: "ConfigMap", Name: "solo-db-config", UID: "solo-db-config-uid",
	}}

	tests := map[string]struct {
		nodeName string
		node     *corev1.Node
		owners   []metav1.OwnerReference
		wantJob  bool
	}{
		"no controller, schedulable node":                    {nodeName: barePodTestNode, node: schedulable},
		"no controller, not scheduled yet":                   {},
		"no controller, node gone":                           {nodeName: barePodTestNode},
		"no controller, autoscaler only considers the node":  {nodeName: barePodTestNode, node: autoscalerCandidate},
		"no controller, cordoned node":                       {nodeName: barePodTestNode, node: cordonedNode(barePodTestNode), wantJob: true},
		"no controller, cluster autoscaler draining node":    {nodeName: barePodTestNode, node: autoscalerDraining, wantJob: true},
		"owner that isn't its controller, schedulable node":  {nodeName: barePodTestNode, node: schedulable, owners: ownedButNotControlled},
		"ReplicaSet controller, schedulable node":            {nodeName: barePodTestNode, node: schedulable, owners: controlledByReplicaSet, wantJob: true},
		"ReplicaSet controller, not scheduled yet":           {owners: controlledByReplicaSet, wantJob: true},
		"ReplicaSet controller, cluster autoscaler draining": {nodeName: barePodTestNode, node: autoscalerDraining, owners: controlledByReplicaSet, wantJob: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			objs := append(barePodTestObjects(tc.nodeName, tc.owners), replicaSet)
			if tc.node != nil {
				objs = append(objs, tc.node)
			}
			before := barePodSkips()

			resp, c := handleBarePodEviction(t, objs, nil)

			if tc.wantJob {
				if resp.Allowed || resp.Result == nil || resp.Result.Code != 429 || resp.Result.Message != "migration job spawned" {
					t.Fatalf("expected a 429 that spawns a job, got allowed=%t result=%+v", resp.Allowed, resp.Result)
				}
			} else if !resp.Allowed || resp.Result == nil || resp.Result.Message != barePodSkipped {
				t.Fatalf("expected the eviction to be allowed with %q, got allowed=%t result=%+v", barePodSkipped, resp.Allowed, resp.Result)
			}
			if got := barePodJobExists(t, c); got != tc.wantJob {
				t.Errorf("job created = %t, want %t", got, tc.wantJob)
			}
			wantSkips := 1.0
			if tc.wantJob {
				wantSkips = 0
			}
			if got := barePodSkips() - before; got != wantSkips {
				t.Errorf("pod_migration_skipped_total{reason=\"bare_pod_not_draining\"} rose by %v, want %v", got, wantSkips)
			}
		})
	}
}

// TestEvictionGate_OrphanedPodMigratesOnlyOffDrainingNodes: a pod whose
// controller: true owner reference does not resolve to a live parent workload
// (controller deleted with --cascade=orphan, UID-mismatched, direct Deployment
// reference, or detached from the controller's selector) has nothing to
// recreate it and follows the same draining-node guard as a bare pod.
func TestEvictionGate_OrphanedPodMigratesOnlyOffDrainingNodes(t *testing.T) {
	schedulable := schedulableNode(barePodTestNode)
	autoscalerDraining := schedulableNode(barePodTestNode)
	autoscalerDraining.Spec.Taints = []corev1.Taint{{Key: "ToBeDeletedByClusterAutoscaler", Value: "1765000000", Effect: corev1.TaintEffectNoSchedule}}

	rsRef := []metav1.OwnerReference{{
		APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "solo-db-rs", UID: "solo-db-rs-uid", Controller: ptr(true),
	}}
	stsRef := []metav1.OwnerReference{{
		APIVersion: "apps/v1", Kind: "StatefulSet", Name: "solo-db-sts", UID: "solo-db-sts-uid", Controller: ptr(true),
	}}
	directDeployRef := []metav1.OwnerReference{{
		APIVersion: "apps/v1", Kind: "Deployment", Name: "solo-db-deploy", UID: "solo-db-deploy-uid", Controller: ptr(true),
	}}

	matchingRS := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "solo-db-rs", UID: "solo-db-rs-uid"},
		Spec:       appsv1.ReplicaSetSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"pod-migration.gke.io/enabled": "true"}}},
	}
	recreatedRS := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "solo-db-rs", UID: "different-rs-uid"},
		Spec:       appsv1.ReplicaSetSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"pod-migration.gke.io/enabled": "true"}}},
	}
	nonMatchingSelectorRS := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "solo-db-rs", UID: "solo-db-rs-uid"},
		Spec:       appsv1.ReplicaSetSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "other"}}},
	}

	tests := map[string]struct {
		node    *corev1.Node
		owners  []metav1.OwnerReference
		parent  client.Object
		wantJob bool
	}{
		"deleted ReplicaSet (--cascade=orphan), schedulable node": {
			node:   schedulable,
			owners: rsRef,
		},
		"deleted ReplicaSet (--cascade=orphan), cordoned node": {
			node:    cordonedNode(barePodTestNode),
			owners:  rsRef,
			wantJob: true,
		},
		"deleted ReplicaSet (--cascade=orphan), cluster autoscaler draining node": {
			node:    autoscalerDraining,
			owners:  rsRef,
			wantJob: true,
		},
		"deleted StatefulSet, schedulable node": {
			node:   schedulable,
			owners: stsRef,
		},
		"ReplicaSet UID mismatch, schedulable node": {
			node:   schedulable,
			owners: rsRef,
			parent: recreatedRS,
		},
		"pod detached from ReplicaSet selector, schedulable node": {
			node:   schedulable,
			owners: rsRef,
			parent: nonMatchingSelectorRS,
		},
		"direct Deployment ownerRef, schedulable node": {
			node:   schedulable,
			owners: directDeployRef,
		},
		"live matching ReplicaSet, schedulable node": {
			node:    schedulable,
			owners:  rsRef,
			parent:  matchingRS,
			wantJob: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			objs := append(barePodTestObjects(barePodTestNode, tc.owners), tc.node)
			if tc.parent != nil {
				objs = append(objs, tc.parent)
			}
			before := barePodSkips()

			resp, c := handleBarePodEviction(t, objs, nil)

			if tc.wantJob {
				if resp.Allowed || resp.Result == nil || resp.Result.Code != 429 || resp.Result.Message != "migration job spawned" {
					t.Fatalf("expected a 429 that spawns a job, got allowed=%t result=%+v", resp.Allowed, resp.Result)
				}
			} else if !resp.Allowed || resp.Result == nil || resp.Result.Message != barePodSkipped {
				t.Fatalf("expected the eviction to be allowed with %q, got allowed=%t result=%+v", barePodSkipped, resp.Allowed, resp.Result)
			}
			if got := barePodJobExists(t, c); got != tc.wantJob {
				t.Errorf("job created = %t, want %t", got, tc.wantJob)
			}
			wantSkips := 1.0
			if tc.wantJob {
				wantSkips = 0
			}
			if got := barePodSkips() - before; got != wantSkips {
				t.Errorf("pod_migration_skipped_total{reason=\"bare_pod_not_draining\"} rose by %v, want %v", got, wantSkips)
			}
		})
	}
}

// TestEvictionGate_BarePodCordonNotYetCached: a drain cordons the node just
// before it asks for the eviction. When the cache hasn't seen the cordon yet,
// the webhook asks the API server, and the pod is still migrated.
func TestEvictionGate_BarePodCordonNotYetCached(t *testing.T) {
	cache := barePodTestClient(append(barePodTestObjects(barePodTestNode, nil), schedulableNode(barePodTestNode)), nil)
	live := barePodTestClient(append(barePodTestObjects(barePodTestNode, nil), cordonedNode(barePodTestNode)), nil)

	resp := evictBarePod(&EvictionGate{Client: cache, APIReader: live, Recorder: record.NewFakeRecorder(10)})

	if resp.Allowed || resp.Result == nil || resp.Result.Code != 429 || resp.Result.Message != "migration job spawned" {
		t.Fatalf("expected a 429 that spawns a job, got allowed=%t result=%+v", resp.Allowed, resp.Result)
	}
	if !barePodJobExists(t, cache) {
		t.Error("expected a job for the pod on the node the API server reports cordoned")
	}
}

// TestEvictionGate_BarePodCheckRunsAfterJobChecks: the check for a pod without
// a controller only stops a new job. A migration already under way for the
// pod, or the restore of the pod itself, still answers 429 on a schedulable
// node, so the eviction waits instead of going ahead.
func TestEvictionGate_BarePodCheckRunsAfterJobChecks(t *testing.T) {
	jobFor := func(phase pmv1alpha1.PodMigrationJobPhase, conds ...metav1.Condition) *pmv1alpha1.PodMigrationJob {
		return &pmv1alpha1.PodMigrationJob{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: util.FormatPMJName(barePodTestPod, barePodTestUID)},
			Spec:       pmv1alpha1.PodMigrationJobSpec{PodRef: corev1.LocalObjectReference{Name: barePodTestPod}, TargetPodUID: barePodTestUID},
			Status:     pmv1alpha1.PodMigrationJobStatus{Phase: phase, Conditions: conds},
		}
	}
	const restoringJob = "pmj-solo-db-origin"
	restoredBy := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: restoringJob},
		Spec:       pmv1alpha1.PodMigrationJobSpec{PodRef: corev1.LocalObjectReference{Name: "solo-db-origin"}, TargetPodUID: "solo-db-origin-uid"},
		Status:     pmv1alpha1.PodMigrationJobStatus{Phase: pmv1alpha1.PodMigrationJobPhaseRestoring, RestoredPodUID: barePodTestUID},
	}

	tests := map[string]struct {
		job          *pmv1alpha1.PodMigrationJob
		assignedJob  string
		wantMessage  string
		wantOwnJob   bool
		wantJobPhase pmv1alpha1.PodMigrationJobPhase
	}{
		"job still checkpointing": {
			job:          jobFor(pmv1alpha1.PodMigrationJobPhaseSnapshotting),
			wantMessage:  "migration job in progress: status Snapshotting",
			wantOwnJob:   true,
			wantJobPhase: pmv1alpha1.PodMigrationJobPhaseSnapshotting,
		},
		"job waiting for the disruption budget": {
			job: jobFor(pmv1alpha1.PodMigrationJobPhasePending, metav1.Condition{
				Type: util.ConditionDisruptionBudgetChecked, Status: metav1.ConditionFalse, Reason: "BudgetExhausted", LastTransitionTime: metav1.Now(),
			}),
			wantMessage:  "PodDisruptionBudget",
			wantOwnJob:   true,
			wantJobPhase: pmv1alpha1.PodMigrationJobPhasePending,
		},
		"pod still being restored": {
			job:         restoredBy,
			assignedJob: restoringJob,
			wantMessage: "still being restored by migration job " + restoringJob,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			objs := append(barePodTestObjects(barePodTestNode, nil), schedulableNode(barePodTestNode), tc.job)
			if tc.assignedJob != "" {
				objs[0].SetAnnotations(map[string]string{util.AnnotationAssignedPMJ: tc.assignedJob})
			}
			before := barePodSkips()

			resp, c := handleBarePodEviction(t, objs, nil)

			if resp.Allowed || resp.Result == nil || resp.Result.Code != 429 || !strings.Contains(resp.Result.Message, tc.wantMessage) {
				t.Fatalf("expected a 429 with %q, got allowed=%t result=%+v", tc.wantMessage, resp.Allowed, resp.Result)
			}
			if got := barePodJobExists(t, c); got != tc.wantOwnJob {
				t.Errorf("job for the pod exists = %t, want %t", got, tc.wantOwnJob)
			}
			if tc.wantOwnJob {
				job := &pmv1alpha1.PodMigrationJob{}
				if err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: util.FormatPMJName(barePodTestPod, barePodTestUID)}, job); err != nil || job.Status.Phase != tc.wantJobPhase {
					t.Errorf("the job must stay as it was: phase=%q err=%v", job.Status.Phase, err)
				}
			}
			if got := barePodSkips() - before; got != 0 {
				t.Errorf("pod_migration_skipped_total{reason=\"bare_pod_not_draining\"} rose by %v, want 0", got)
			}
		})
	}
}

// TestEvictionGate_BarePodNodeReadError: a failed read of the node of a pod
// without a controller, from the cache or from the API server, is retried.
// It's taken neither as permission to evict the pod without a migration nor as
// a drain. A pod on no node has no node to read.
func TestEvictionGate_BarePodNodeReadError(t *testing.T) {
	failNodeReads := &interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Node); ok {
				return apierrors.NewServiceUnavailable("apiserver busy")
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}

	t.Run("node read fails", func(t *testing.T) {
		objs := append(barePodTestObjects(barePodTestNode, nil), cordonedNode(barePodTestNode))
		resp, c := handleBarePodEviction(t, objs, failNodeReads)
		if resp.Allowed || resp.Result == nil || resp.Result.Code != 429 || !strings.Contains(resp.Result.Message, "transient error reading the pod's node") {
			t.Fatalf("expected a transient 429, got allowed=%t result=%+v", resp.Allowed, resp.Result)
		}
		if barePodJobExists(t, c) {
			t.Error("a job was created although the pod's node couldn't be read")
		}
	})
	t.Run("cache says schedulable, API server read fails", func(t *testing.T) {
		cache := barePodTestClient(append(barePodTestObjects(barePodTestNode, nil), schedulableNode(barePodTestNode)), nil)
		live := barePodTestClient(append(barePodTestObjects(barePodTestNode, nil), cordonedNode(barePodTestNode)), failNodeReads)
		resp := evictBarePod(&EvictionGate{Client: cache, APIReader: live, Recorder: record.NewFakeRecorder(10)})
		if resp.Allowed || resp.Result == nil || resp.Result.Code != 429 || !strings.Contains(resp.Result.Message, "transient error reading the pod's node") {
			t.Fatalf("expected a transient 429, got allowed=%t result=%+v", resp.Allowed, resp.Result)
		}
		if barePodJobExists(t, cache) {
			t.Error("a job was created although the API server read of the pod's node failed")
		}
	})
	t.Run("pod on no node", func(t *testing.T) {
		resp, c := handleBarePodEviction(t, barePodTestObjects("", nil), failNodeReads)
		if !resp.Allowed || resp.Result == nil || resp.Result.Message != barePodSkipped {
			t.Fatalf("expected the eviction to be allowed with %q, got allowed=%t result=%+v", barePodSkipped, resp.Allowed, resp.Result)
		}
		if barePodJobExists(t, c) {
			t.Error("a job was created for a pod on no node")
		}
	})
}
