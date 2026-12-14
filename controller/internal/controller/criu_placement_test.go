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

// The CRIU engine's restore placement (#257) through the pod gate and the
// job reconciler: the same release, deadline and cold-start fallback as GKE
// Pod Snapshots' (#14), with the CRIU compatibility rule's constraints.

import (
	"context"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
	"github.com/gke-labs/pod-migration/controller/internal/criuplacement"
	"github.com/gke-labs/pod-migration/controller/internal/engine"
	"github.com/gke-labs/pod-migration/controller/internal/snapshot"
)

// criuSourceFacts are the source node facts the CRIU node agent recorded in
// the placement job's snapshot.
var criuSourceFacts = criuplacement.Facts{
	Arch:              "amd64",
	CPUVendor:         "GenuineIntel",
	CPUModel:          "Intel(R) Xeon(R) CPU @ 2.20GHz",
	CPUFeatures:       []string{"avx", "avx2", "fpu", "hypervisor", "sse", "sse2"},
	KernelVersion:     "6.6.72+",
	CRIUVersion:       "4.1",
	RuncVersion:       "1.2.5",
	ContainerdVersion: "2.0.4",
	PlacementLabels:   criuplacement.PlacementLabelsVersion,
}

// criuPlacementRegistry returns a registry whose default engine is CRIU,
// reading the placement job's snapshot, with status.sourceNode set to
// sourceNode (none if nil), from its own client.
func criuPlacementRegistry(t *testing.T, sourceNode map[string]interface{}) *engine.Registry {
	t.Helper()
	scheme := runtime.NewScheme()
	ps := &unstructured.Unstructured{}
	ps.SetGroupVersionKind(snapshot.PodSnapshotGVK(engine.CRIUAPIGroup))
	ps.SetNamespace(placementNamespace)
	ps.SetName(placementSnapshot)
	if sourceNode != nil {
		ps.Object["status"] = map[string]interface{}{"sourceNode": sourceNode}
	}
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ps).Build()
	criu, err := engine.NewCRIU(cl, scheme, engine.CRIUAPIGroup)
	if err != nil {
		t.Fatal(err)
	}
	return registryOf(t, criu)
}

func sourceNodeOf(f criuplacement.Facts) map[string]interface{} {
	features := make([]interface{}, len(f.CPUFeatures))
	for i, s := range f.CPUFeatures {
		features[i] = s
	}
	return map[string]interface{}{
		"arch": f.Arch, "cpuVendor": f.CPUVendor, "cpuModel": f.CPUModel, "cpuFeatures": features,
		"kernelVersion": f.KernelVersion, "criuVersion": f.CRIUVersion, "runcVersion": f.RuncVersion,
		"containerdVersion": f.ContainerdVersion, "placementLabels": f.PlacementLabels,
	}
}

// criuNodeLabels are the labels the CRIU node agent publishes for a node
// with the facts f (engines/criu/internal/psengine/contract), restricted to
// the flags these tests use.
// sourceModelLabel is the cpu-model label value of the source node.
func sourceModelLabel() string {
	for _, req := range criuplacement.Requirements(criuSourceFacts) {
		if req.Key == criuplacement.LabelCPUModel {
			return req.Values[0]
		}
	}
	return ""
}

func criuNodeLabels(f criuplacement.Facts) map[string]string {
	code := func(v string) string {
		parts := strings.SplitN(strings.TrimRight(v, "+"), ".", 3)
		n := int64(0)
		for i, scale := range []int64{1_000_000, 1_000, 1} {
			if i < len(parts) {
				p, _ := strconv.ParseInt(parts[i], 10, 64)
				n += p * scale
			}
		}
		return strconv.FormatInt(n, 10)
	}
	labels := map[string]string{
		corev1.LabelArchStable:               f.Arch,
		criuplacement.LabelCPUVendor:         f.CPUVendor,
		criuplacement.LabelCPUModel:          sourceModelLabel(), // same model
		criuplacement.LabelXState:            "avx",
		criuplacement.LabelKernelVersion:     code(f.KernelVersion),
		criuplacement.LabelCRIUVersion:       code(f.CRIUVersion),
		criuplacement.LabelRuncVersion:       code(f.RuncVersion),
		criuplacement.LabelContainerdVersion: code(f.ContainerdVersion),
	}
	for _, flag := range []string{"avx", "avx2", "fpu", "sse", "sse2"} {
		has := false
		for _, have := range f.CPUFeatures {
			has = has || have == flag
		}
		if !has {
			labels[criuplacement.MissingCPUFlagLabelPrefix+flag] = "true"
		}
	}
	return labels
}

// criuNode returns a Ready node named name, opted into CRIU, whose CRIU
// agent published the labels for facts f, changed by mutate.
func criuNode(name string, f criuplacement.Facts, mutate ...func(*corev1.Node)) *corev1.Node {
	return placementNode(name, "n2-standard-4", append([]func(*corev1.Node){func(n *corev1.Node) {
		for k, v := range criuNodeLabels(f) {
			n.Labels[k] = v
		}
		n.Labels[engine.CRIUNodeLabel] = "true"
	}}, mutate...)...)
}

// outOfCRIU returns criuNode(name, f) after it was taken out of CRIU: the
// labels its agent published are still there, but the opt-in label is gone,
// or set to optIn if that isn't empty.
func outOfCRIU(name string, f criuplacement.Facts, optIn string) *corev1.Node {
	n := criuNode(name, f)
	delete(n.Labels, engine.CRIUNodeLabel)
	if optIn != "" {
		n.Labels[engine.CRIUNodeLabel] = optIn
	}
	return n
}

// criuNodeOptIn is the constraint on the CRIU opt-in label that the CRIU
// engine states first: the node must run the agent.
func criuNodeOptIn() corev1.NodeSelectorRequirement {
	return corev1.NodeSelectorRequirement{Key: engine.CRIUNodeLabel, Operator: corev1.NodeSelectorOpIn, Values: []string{"true"}}
}

// criuPlacementReqs are the constraints that the CRIU engine states for a
// checkpoint taken on a node with the facts f: the opt-in label, then the
// rule's requirements.
func criuPlacementReqs(f criuplacement.Facts) []corev1.NodeSelectorRequirement {
	return append([]corev1.NodeSelectorRequirement{criuNodeOptIn()}, criuplacement.Requirements(f)...)
}

func olderKernel() criuplacement.Facts {
	f := criuSourceFacts
	f.KernelVersion = "6.1.100+"
	return f
}

func withoutAVX2() criuplacement.Facts {
	f := criuSourceFacts
	f.CPUFeatures = []string{"avx", "fpu", "sse", "sse2"}
	return f
}

func newerEverything() criuplacement.Facts {
	f := criuSourceFacts
	f.KernelVersion, f.CRIUVersion, f.RuncVersion, f.ContainerdVersion = "6.12.8+", "4.2", "1.3.0", "2.1.1"
	f.CPUFeatures = append([]string{"gfni", "sha_ni"}, f.CPUFeatures...)
	return f
}

func TestPodGateReconciler_CRIURestorePlacement(t *testing.T) {
	wantReqs := criuPlacementReqs(criuSourceFacts)
	if len(wantReqs) < 9 {
		t.Fatalf("constraints = %v, want the opt-in label, vendor, model, xstate, four versions and the flags", wantReqs)
	}
	restoreAnnotation := engine.RestoreAnnotation(engine.CRIUAPIGroup)

	released := func(t *testing.T, run placementRun) {
		t.Helper()
		if run.err != nil {
			t.Fatalf("Reconcile() error = %v", run.err)
		}
		if podHasMigrationGate(run.pod) {
			t.Fatal("pod is still gated, want it released")
		}
		if got := run.pod.Annotations[restoreAnnotation]; got != placementSnapshot {
			t.Errorf("%s = %q, want %q", restoreAnnotation, got, placementSnapshot)
		}
	}

	t.Run("a compatible node exists: released with the CRIU constraints", func(t *testing.T) {
		run := reconcilePlacement(t, true, criuPlacementRegistry(t, sourceNodeOf(criuSourceFacts)), ownedPlacementPod(), placementJob(),
			criuNode("old-kernel", olderKernel()), criuNode("newer", newerEverything()))
		released(t, run)
		want := []corev1.NodeSelectorTerm{{MatchExpressions: wantReqs}}
		if got := requiredTerms(run.pod); !reflect.DeepEqual(got, want) {
			t.Errorf("terms = %+v\nwant %+v", got, want)
		}
		cond := meta.FindStatusCondition(run.job.Status.Conditions, ConditionRestorePlacement)
		if cond == nil || cond.Reason != ReasonNodeConstraintsAdded || strings.Contains(cond.Message, "no node met it") {
			t.Errorf("RestorePlacement = %+v, want constraints added with a node that met them", cond)
		}
		if !strings.Contains(cond.Message, engine.CRIUNodeLabel+" In [true]") {
			t.Errorf("RestorePlacement message = %q, want it to name the opt-in label", cond.Message)
		}
	})

	for _, tc := range []struct{ name, optIn string }{
		{"without the opt-in label", ""},
		{"with the opt-in label false", "false"},
	} {
		t.Run("a node "+tc.name+" doesn't count, though its agent's labels are left", func(t *testing.T) {
			run := reconcilePlacement(t, true, criuPlacementRegistry(t, sourceNodeOf(criuSourceFacts)), ownedPlacementPod(), placementJob(),
				outOfCRIU("out-of-criu", newerEverything(), tc.optIn))
			released(t, run)
			if got := requiredTerms(run.pod); len(got) != 1 || !reflect.DeepEqual(got[0].MatchExpressions, wantReqs) {
				t.Errorf("terms = %+v, want the CRIU constraints", got)
			}
			cond := meta.FindStatusCondition(run.job.Status.Conditions, ConditionRestorePlacement)
			if cond == nil || cond.Reason != ReasonNodeConstraintsAdded || !strings.Contains(cond.Message, "no node met it") {
				t.Errorf("RestorePlacement = %+v, want constraints added with no node meeting them", cond)
			}
		})
	}

	t.Run("no compatible node: released with the constraints to wait for the deadline", func(t *testing.T) {
		run := reconcilePlacement(t, true, criuPlacementRegistry(t, sourceNodeOf(criuSourceFacts)), ownedPlacementPod(), placementJob(),
			criuNode("old-kernel", olderKernel()), criuNode("no-avx2", withoutAVX2()))
		released(t, run)
		if got := requiredTerms(run.pod); len(got) != 1 || !reflect.DeepEqual(got[0].MatchExpressions, wantReqs) {
			t.Errorf("terms = %+v, want the CRIU constraints", got)
		}
		cond := meta.FindStatusCondition(run.job.Status.Conditions, ConditionRestorePlacement)
		if cond == nil || cond.Reason != ReasonNodeConstraintsAdded || !strings.Contains(cond.Message, "no node met it") {
			t.Errorf("RestorePlacement = %+v, want constraints added with no node meeting them", cond)
		}
	})

	t.Run("a node with unknown facts counts as compatible", func(t *testing.T) {
		unknown := placementNode("unknown", "n2-standard-4", func(n *corev1.Node) {
			n.Labels[engine.CRIUNodeLabel] = "true"
			n.Labels[corev1.LabelArchStable] = "amd64"
			for _, key := range []string{criuplacement.LabelCPUVendor, criuplacement.LabelCPUModel, criuplacement.LabelXState} {
				n.Labels[key] = criuplacement.LabelValueUnknown
			}
			for _, key := range []string{criuplacement.LabelKernelVersion, criuplacement.LabelCRIUVersion, criuplacement.LabelRuncVersion, criuplacement.LabelContainerdVersion} {
				n.Labels[key] = "1000000000"
			}
		})
		run := reconcilePlacement(t, true, criuPlacementRegistry(t, sourceNodeOf(criuSourceFacts)), ownedPlacementPod(), placementJob(), unknown)
		released(t, run)
		cond := meta.FindStatusCondition(run.job.Status.Conditions, ConditionRestorePlacement)
		if cond == nil || strings.Contains(cond.Message, "no node met it") {
			t.Errorf("RestorePlacement = %+v, want the unknown node to meet the constraints", cond)
		}
	})

	t.Run("a snapshot from an agent before the label format: no constraints", func(t *testing.T) {
		old := criuSourceFacts
		old.PlacementLabels = ""
		run := reconcilePlacement(t, true, criuPlacementRegistry(t, sourceNodeOf(old)), ownedPlacementPod(), placementJob(), criuNode("old-kernel", olderKernel()))
		released(t, run)
		if got := requiredTerms(run.pod); got != nil {
			t.Errorf("terms = %+v, want none", got)
		}
	})

	t.Run("a snapshot without source facts: no constraints", func(t *testing.T) {
		run := reconcilePlacement(t, true, criuPlacementRegistry(t, nil), ownedPlacementPod(), placementJob(), criuNode("old-kernel", olderKernel()))
		released(t, run)
		if got := requiredTerms(run.pod); got != nil {
			t.Errorf("terms = %+v, want none", got)
		}
	})

	t.Run("placement off: no constraints", func(t *testing.T) {
		run := reconcilePlacement(t, false, criuPlacementRegistry(t, sourceNodeOf(criuSourceFacts)), ownedPlacementPod(), placementJob(), criuNode("old-kernel", olderKernel()))
		released(t, run)
		if got := requiredTerms(run.pod); got != nil {
			t.Errorf("terms = %+v, want none", got)
		}
	})

	t.Run("a Job's replacement: no constraints", func(t *testing.T) {
		pod := placementPodWith(controlledBy("batch/v1", "Job"))
		run := reconcilePlacement(t, true, criuPlacementRegistry(t, sourceNodeOf(criuSourceFacts)), pod, placementJob(), criuNode("old-kernel", olderKernel()))
		released(t, run)
		if got := requiredTerms(run.pod); got != nil {
			t.Errorf("terms = %+v, want none", got)
		}
	})
}

// criuStuckPod is the owned replacement released with the CRIU constraints,
// which the scheduler couldn't place.
func criuStuckPod() *corev1.Pod {
	return criuStuckPodWith(criuPlacementReqs(criuSourceFacts))
}

// criuStuckPodWith is criuStuckPod released with reqs instead.
func criuStuckPodWith(reqs []corev1.NodeSelectorRequirement) *corev1.Pod {
	pod := ownedPlacementPod()
	pod.Spec.SchedulingGates = nil
	pod.Annotations[engine.RestoreAnnotation(engine.CRIUAPIGroup)] = placementSnapshot
	addRequiredNodeAffinity(pod, reqs)
	pod.Status.Phase = corev1.PodPending
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}
	return pod
}

func TestPodMigrationJobReconciler_CRIUPlacementTimeout(t *testing.T) {
	past := DefaultRestorePlacementDeadline + 30*time.Second

	t.Run("an incompatible node could take it: concludes and deletes it to start cold", func(t *testing.T) {
		run := reconcileTimeout(t, releasedJob(past), criuStuckPod(), timeoutSetup{
			engines: criuPlacementRegistry(t, sourceNodeOf(criuSourceFacts)),
			nodes:   []client.Object{criuNode("old-kernel", olderKernel())},
		})
		if run.err != nil {
			t.Fatalf("Reconcile() error = %v", run.err)
		}
		if run.job.Status.Phase != pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore {
			t.Fatalf("phase = %s, want SucceededWithoutRestore", run.job.Status.Phase)
		}
		if cond := meta.FindStatusCondition(run.job.Status.Conditions, "Restored"); cond == nil || cond.Reason != ReasonPlacementTimeout {
			t.Errorf("Restored = %+v, want %s", cond, ReasonPlacementTimeout)
		}
		if run.podExists {
			t.Error("replacement still exists, want it deleted for its owner to recreate cold")
		}
		// The messages name the engine and the one constraint the node
		// that could take it fails (#294).
		signalled(t, run, "engine=criu requirements="+criuplacement.LabelKernelVersion+": ")
	})

	t.Run("only compatible nodes, all full: deleting couldn't help, so it waits", func(t *testing.T) {
		run := reconcileTimeout(t, releasedJob(past), criuStuckPod(), timeoutSetup{
			engines: criuPlacementRegistry(t, sourceNodeOf(criuSourceFacts)),
			nodes:   []client.Object{criuNode("newer", newerEverything())},
		})
		if run.err != nil {
			t.Fatalf("Reconcile() error = %v", run.err)
		}
		if run.job.Status.Phase != pmv1alpha1.PodMigrationJobPhaseRestoring || !run.podExists {
			t.Errorf("phase %s, pod exists %t; want it left to wait", run.job.Status.Phase, run.podExists)
		}
	})

	t.Run("a compatible node taken out of CRIU could take it: concludes and deletes it to start cold", func(t *testing.T) {
		run := reconcileTimeout(t, releasedJob(past), criuStuckPod(), timeoutSetup{
			engines: criuPlacementRegistry(t, sourceNodeOf(criuSourceFacts)),
			nodes:   []client.Object{outOfCRIU("out-of-criu", newerEverything(), "")},
		})
		if run.err != nil {
			t.Fatalf("Reconcile() error = %v", run.err)
		}
		if run.job.Status.Phase != pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore {
			t.Fatalf("phase = %s, want SucceededWithoutRestore", run.job.Status.Phase)
		}
		if cond := meta.FindStatusCondition(run.job.Status.Conditions, "Restored"); cond == nil || cond.Reason != ReasonPlacementTimeout {
			t.Errorf("Restored = %+v, want %s", cond, ReasonPlacementTimeout)
		}
		if run.podExists {
			t.Error("replacement still exists, want it deleted for its owner to recreate cold")
		}
	})

	t.Run("before the deadline: waits", func(t *testing.T) {
		run := reconcileTimeout(t, releasedJob(time.Minute), criuStuckPod(), timeoutSetup{
			engines: criuPlacementRegistry(t, sourceNodeOf(criuSourceFacts)),
			nodes:   []client.Object{criuNode("old-kernel", olderKernel())},
		})
		if run.err != nil || run.job.Status.Phase != pmv1alpha1.PodMigrationJobPhaseRestoring || !run.podExists {
			t.Errorf("err %v, phase %s, pod exists %t; want it left to wait", run.err, run.job.Status.Phase, run.podExists)
		}
	})
}

// TestCRIUPlacement_OptInMatchesTheAgentDaemonSet checks the CRIU engine's
// opt-in constraint against the node agent's DaemonSet, as the engine's
// manifest ships it: every term of the DaemonSet's required node affinity
// has the same requirement, so a restore is only placed on a node that the
// agent can run on.
func TestCRIUPlacement_OptInMatchesTheAgentDaemonSet(t *testing.T) {
	eng, err := criuPlacementRegistry(t, sourceNodeOf(criuSourceFacts)).ForJob(placementJob())
	if err != nil {
		t.Fatal(err)
	}
	advisor, ok := eng.(engine.PlacementAdvisor)
	if !ok {
		t.Fatalf("engine %s states no placement constraints", eng.Name())
	}
	reqs, err := advisor.Placement(context.Background(), placementJob())
	if err != nil {
		t.Fatal(err)
	}
	var optIn []corev1.NodeSelectorRequirement
	for _, req := range reqs {
		if req.Key == engine.CRIUNodeLabel {
			optIn = append(optIn, req)
		}
	}
	if len(optIn) != 1 {
		t.Fatalf("constraints on %s = %v, want one", engine.CRIUNodeLabel, optIn)
	}

	ds := &appsv1.DaemonSet{}
	manifestObject(t, criuManifestPath(), "DaemonSet", "pod-migrate-agent", ds)
	affinity := ds.Spec.Template.Spec.Affinity
	if affinity == nil || affinity.NodeAffinity == nil || affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil ||
		len(affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms) == 0 {
		t.Fatal("the agent DaemonSet has no required node affinity")
	}
	for i, term := range affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		if !hasNodeSelectorRequirement(term.MatchExpressions, optIn[0]) {
			t.Errorf("agent DaemonSet term %d = %+v, want it to require %+v", i, term.MatchExpressions, optIn[0])
		}
	}
}

// TestPodMigrationJobReconciler_CRIURestoreTimeoutRecheck pins that a job
// that concluded RestoreTimeout deletes its unschedulable CRIU replacement
// also when an earlier version released it with only the rule's
// requirements, before the engine required its opt-in label: the pod still
// carries constraints that its release appended.
func TestPodMigrationJobReconciler_CRIURestoreTimeoutRecheck(t *testing.T) {
	timedOut := func() *pmv1alpha1.PodMigrationJob {
		job := releasedJob(DefaultRestorePlacementDeadline + 3*time.Minute)
		completed := metav1.NewTime(time.Now().Add(-time.Minute))
		job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore
		job.Status.CompletionTime = &completed
		meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{Type: "Restored", Status: metav1.ConditionFalse, Reason: reasonRestoreTimeout, Message: "timed out"})
		return job
	}

	for name, pod := range map[string]*corev1.Pod{
		"released with the opt-in label":             criuStuckPod(),
		"released by an earlier version, without it": criuStuckPodWith(criuplacement.Requirements(criuSourceFacts)),
	} {
		t.Run(name+": deleted, and the job keeps its conclusion", func(t *testing.T) {
			run := reconcileTimeout(t, timedOut(), pod, timeoutSetup{engines: criuPlacementRegistry(t, sourceNodeOf(criuSourceFacts))})
			if run.err != nil {
				t.Fatalf("Reconcile() error = %v", run.err)
			}
			if run.podExists || len(run.deletes) != 1 {
				t.Errorf("pod exists %t, deletes %d; want it deleted for its owner to recreate cold", run.podExists, len(run.deletes))
			}
			if cond := meta.FindStatusCondition(run.job.Status.Conditions, "Restored"); cond == nil || cond.Reason != reasonRestoreTimeout {
				t.Errorf("Restored = %+v, want reason %s kept", cond, reasonRestoreTimeout)
			}
		})
	}

	t.Run("released with constraints the engine doesn't state: left alone", func(t *testing.T) {
		pod := criuStuckPodWith([]corev1.NodeSelectorRequirement{instanceTypeIn("n2-standard-4")})
		run := reconcileTimeout(t, timedOut(), pod, timeoutSetup{engines: criuPlacementRegistry(t, sourceNodeOf(criuSourceFacts))})
		if run.err != nil {
			t.Fatalf("Reconcile() error = %v", run.err)
		}
		if !run.podExists || len(run.deletes) != 0 {
			t.Errorf("pod exists %t, deletes %d; want it kept", run.podExists, len(run.deletes))
		}
	})

	t.Run("a record that counts no added constraint: left alone", func(t *testing.T) {
		pod := criuStuckPodWith([]corev1.NodeSelectorRequirement{instanceTypeIn("n2-standard-4")})
		pod.Annotations[RestorePlacementAddedAnnotation] = "0"
		run := reconcileTimeout(t, timedOut(), pod, timeoutSetup{engines: criuPlacementRegistry(t, sourceNodeOf(criuSourceFacts))})
		if run.err != nil {
			t.Fatalf("Reconcile() error = %v", run.err)
		}
		if !run.podExists || len(run.deletes) != 0 {
			t.Errorf("pod exists %t, deletes %d; want it kept", run.podExists, len(run.deletes))
		}
	})
}
