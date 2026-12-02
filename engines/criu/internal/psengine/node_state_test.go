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

package psengine

// The node agent's verdict on its node's containerd gates checkpoints and
// restores there (C10 R4).

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/gke-labs/pod-migration/engines/criu/internal/psengine/contract"
)

const unsafeNodeReason = "containerd 2.2.5 has a known unsafe restore path (GHSA-p7v4-vr35-mj6f: restore through CreateContainer, which this version can't turn off)"

func fixedNodeState(st NodeState) func() NodeState {
	return func() NodeState { return st }
}

func restoreFixture(t *testing.T, st func() NodeState) (*NodeRestoreReconciler, *fakeRestoreOps, *record.FakeRecorder) {
	t.Helper()
	ps := workOrderSnapshot("ps-web-0-deadbeef")
	if err := contract.SetCondition(ps, metav1.Condition{Type: contract.CondReady, Status: metav1.ConditionTrue, Reason: contract.ReasonSucceeded}); err != nil {
		t.Fatal(err)
	}
	c := newClient(t, ps, replacementPodOnNode("ps-web-0-deadbeef"))
	ops := &fakeRestoreOps{}
	rec := record.NewFakeRecorder(10)
	return &NodeRestoreReconciler{
		Keyring: testArchiveKeyring, ClusterUID: testClusterUID, Client: c, NodeName: "node-a", Ops: ops,
		Store: readySnapshotWithArchive(t, newMemStore()), WorkDir: t.TempDir(), Recorder: rec, NodeState: st,
	}, ops, rec
}

func reconcileReplacement(t *testing.T, r *NodeRestoreReconciler) (ctrl.Result, *corev1.Pod) {
	t.Helper()
	res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "web-1"}})
	if err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{}
	if err := r.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "web-1"}, pod); err != nil {
		t.Fatal(err)
	}
	return res, pod
}

// Until the agent has checked its node's containerd, a restore waits: it
// neither restores nor stamps an outcome.
func TestNodeRestore_WaitsForNodeVerdict(t *testing.T) {
	r, ops, _ := restoreFixture(t, fixedNodeState(NodeState{}))
	res, pod := reconcileReplacement(t, r)
	if res.RequeueAfter != nodeStateWait {
		t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, nodeStateWait)
	}
	if len(ops.extracted) != 0 || len(ops.restored) != 0 {
		t.Fatalf("restored before the node's verdict: extracted=%v restored=%v", ops.extracted, ops.restored)
	}
	if v, ok := pod.Annotations[contract.AnnotationRestoreStatus]; ok {
		t.Fatalf("%s = %q stamped before the node's verdict", contract.AnnotationRestoreStatus, v)
	}
}

// On a node whose containerd has a known unsafe restore path, the agent
// doesn't restore: the replacement starts cold, with the reason NodePostureUnsafe,
// and an event that says why.
func TestNodeRestore_UnsafeNodeStartsCold(t *testing.T) {
	r, ops, rec := restoreFixture(t, fixedNodeState(NodeState{Decided: true, Reason: unsafeNodeReason}))
	res, pod := reconcileReplacement(t, r)
	if !res.IsZero() {
		t.Fatalf("result = %+v, want done", res)
	}
	if len(ops.extracted) != 0 || len(ops.restored) != 0 {
		t.Fatalf("restored on an unsafe node: extracted=%v restored=%v", ops.extracted, ops.restored)
	}
	if got := pod.Annotations[contract.AnnotationRestoreStatus]; got != contract.RestoreStatusFailed {
		t.Fatalf("%s = %q, want failed", contract.AnnotationRestoreStatus, got)
	}
	if got := pod.Annotations[contract.AnnotationRestoreReason]; got != contract.RestoreReasonNodePostureUnsafe {
		t.Fatalf("%s = %q, want %s", contract.AnnotationRestoreReason, got, contract.RestoreReasonNodePostureUnsafe)
	}
	select {
	case ev := <-rec.Events:
		if !strings.Contains(ev, "Warning RestoreFailed") || !strings.Contains(ev, contract.RestoreReasonNodePostureUnsafe) ||
			!strings.Contains(ev, "GHSA-p7v4-vr35-mj6f") {
			t.Fatalf("event = %q, want a RestoreFailed warning naming NodePostureUnsafe and the node's reason", ev)
		}
	default:
		t.Fatal("no RestoreFailed event")
	}
}

// On a node whose containerd was checked and found safe, restores go on.
func TestNodeRestore_SafeNodeRestores(t *testing.T) {
	r, ops, _ := restoreFixture(t, fixedNodeState(NodeState{Decided: true, Safe: true}))
	_, pod := reconcileReplacement(t, r)
	if len(ops.restored) != 1 {
		t.Fatalf("restore calls = %d, want 1", len(ops.restored))
	}
	if got := pod.Annotations[contract.AnnotationRestoreStatus]; got != contract.RestoreStatusRestored {
		t.Fatalf("%s = %q, want restored", contract.AnnotationRestoreStatus, got)
	}
}

// A restore doesn't wait for the node's verdict past nodeStateWaitLimit from
// when the holder started: the holder starts the app cold at 90 s, and a
// restore after that would run next to it.
func TestNodeRestore_StopsWaitingForNodeVerdictBeforeTheHolderGivesUp(t *testing.T) {
	r, ops, _ := restoreFixture(t, fixedNodeState(NodeState{}))
	pod := &corev1.Pod{}
	if err := r.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "web-1"}, pod); err != nil {
		t.Fatal(err)
	}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  "app",
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(time.Now().Add(-nodeStateWaitLimit - time.Second))}},
	}}
	if err := r.Status().Update(context.Background(), pod); err != nil {
		t.Fatal(err)
	}
	res, got := reconcileReplacement(t, r)
	if !res.IsZero() || len(ops.extracted) != 0 || len(ops.restored) != 0 {
		t.Fatalf("result = %+v, extracted = %v, restored = %v; want a refusal without a restore", res, ops.extracted, ops.restored)
	}
	if got.Annotations[contract.AnnotationRestoreStatus] != contract.RestoreStatusFailed ||
		got.Annotations[contract.AnnotationRestoreReason] != contract.RestoreReasonNodePostureUnsafe {
		t.Fatalf("annotations = %v, want failed with %s", got.Annotations, contract.RestoreReasonNodePostureUnsafe)
	}
}

func TestHolderRunningFor(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	pod := replacementPodOnNode("ps")
	if got := holderRunningFor(pod, now); got != 0 {
		t.Errorf("nothing known: %v, want 0", got)
	}
	start := metav1.NewTime(now.Add(-time.Minute))
	pod.Status.StartTime = &start
	if got := holderRunningFor(pod, now); got != time.Minute {
		t.Errorf("pod start only: %v, want 1m", got)
	}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{
		{Name: "other", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(now.Add(-time.Hour))}}},
		{Name: "app", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(now.Add(-10 * time.Second))}}},
	}
	if got := holderRunningFor(pod, now); got != 10*time.Second {
		t.Errorf("app container started 10s ago: %v", got)
	}
}

func pipelineFixture(t *testing.T, st func() NodeState) (*NodeSnapshotReconciler, *fakeNodeOps) {
	t.Helper()
	c := newClient(t, jobWorkOrderObjects("ps-web-0-deadbeef")...)
	ops := &fakeNodeOps{tarContent: "TARBYTES", t: t}
	return &NodeSnapshotReconciler{
		Signer: testArchiveSigner, ClusterUID: testClusterUID, Client: c, NodeName: "node-a",
		Ops: ops, Store: newMemStore(), NodeState: st,
	}, ops
}

func reconcileWorkOrder(t *testing.T, r *NodeSnapshotReconciler) ctrl.Result {
	t.Helper()
	res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "ps-web-0-deadbeef"}})
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// Until the agent has checked its node's containerd, a work order waits,
// with its source untouched.
func TestNodePipeline_WaitsForNodeVerdict(t *testing.T) {
	r, ops := pipelineFixture(t, fixedNodeState(NodeState{}))
	if res := reconcileWorkOrder(t, r); res.RequeueAfter != nodeStateWait {
		t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, nodeStateWait)
	}
	if len(ops.events) != 0 {
		t.Fatalf("touched the source before the node's verdict: %v", ops.events)
	}
	if got := getSnapshot(t, r.Client, "ps-web-0-deadbeef"); hasOutcome(got) {
		t.Fatalf("outcome recorded before the node's verdict: %+v", contract.Conditions(got))
	}
}

// On a node whose containerd has a known unsafe restore path, a work order is
// Refused before its source is frozen, so the orchestrator evicts it cold.
func TestNodePipeline_UnsafeNodeRefusesBeforeFreeze(t *testing.T) {
	r, ops := pipelineFixture(t, fixedNodeState(NodeState{Decided: true, Reason: unsafeNodeReason}))
	if res := reconcileWorkOrder(t, r); !res.IsZero() {
		t.Fatalf("result = %+v, want done", res)
	}
	if len(ops.events) != 0 {
		t.Fatalf("touched the source on an unsafe node: %v", ops.events)
	}
	cond := condition(getSnapshot(t, r.Client, "ps-web-0-deadbeef"), contract.CondCheckpoint)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != contract.ReasonRefused ||
		!strings.Contains(cond.Message, "GHSA-p7v4-vr35-mj6f") || !strings.Contains(cond.Message, "not touched") {
		t.Fatalf("Checkpoint condition = %+v, want Refused naming the node's reason and an untouched source", cond)
	}
}

// On a node whose containerd was checked and found safe, work orders run.
func TestNodePipeline_SafeNodeCheckpoints(t *testing.T) {
	r, ops := pipelineFixture(t, fixedNodeState(NodeState{Decided: true, Safe: true}))
	reconcileWorkOrder(t, r)
	if got := strings.Join(ops.events, ","); got != "freeze,checkpoint,sourceinfo,commit" {
		t.Fatalf("events = %s", got)
	}
	if got := getSnapshot(t, r.Client, "ps-web-0-deadbeef"); !contract.IsSnapshotReady(got) {
		t.Fatalf("snapshot not Ready: %+v", contract.Conditions(got))
	}
}

// A work order doesn't wait for the node's verdict past nodeStateWaitLimit
// from when its PodSnapshot was created: its source is fenced out of its
// Services meanwhile, so it is Refused, with the source untouched, and the
// orchestrator evicts it cold.
func TestNodePipeline_StopsWaitingForNodeVerdict(t *testing.T) {
	ps, trigger := jobWorkOrder("ps-web-0-deadbeef")
	ps.SetCreationTimestamp(metav1.NewTime(time.Now().Add(-nodeStateWaitLimit - time.Second)))
	ops := &fakeNodeOps{tarContent: "TARBYTES", t: t}
	r := &NodeSnapshotReconciler{
		Signer: testArchiveSigner, ClusterUID: testClusterUID, Client: newClient(t, ps, trigger), NodeName: "node-a",
		Ops: ops, Store: newMemStore(), NodeState: fixedNodeState(NodeState{}),
	}
	if res := reconcileWorkOrder(t, r); !res.IsZero() {
		t.Fatalf("result = %+v, want done", res)
	}
	if len(ops.events) != 0 {
		t.Fatalf("touched the source without the node's verdict: %v", ops.events)
	}
	cond := condition(getSnapshot(t, r.Client, "ps-web-0-deadbeef"), contract.CondCheckpoint)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != contract.ReasonRefused ||
		!strings.Contains(cond.Message, "didn't confirm in time that its containerd has no known unsafe restore path and CRIU is installed") || !strings.Contains(cond.Message, "not touched") {
		t.Fatalf("Checkpoint condition = %+v, want Refused with an untouched source", cond)
	}
}
