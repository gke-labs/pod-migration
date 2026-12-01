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
	"os"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

const podImmutabilityPolicyName = "pod-migrate-psengine-pod-immutability"

// TestPodImmutabilityPolicy_Envtest applies pod-migrate-psengine-pod-immutability
// from engines/criu/deploy/deploy.yaml to a real API server and verifies:
//   - In pod-migration-criu-system: label, annotation and status updates are
//     allowed; changing a container or init container image and adding an
//     ephemeral container are denied (even for cluster-admin).
//   - In another namespace: all of the above, including image changes and
//     ephemeral containers, are allowed.
func TestPodImmutabilityPolicy_Envtest(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS not set; skipping envtest pod immutability policy test")
	}
	testEnv := &envtest.Environment{}
	cfg, err := testEnv.Start()
	if err != nil {
		t.Fatalf("starting envtest: %v", err)
	}
	t.Cleanup(func() {
		if err := testEnv.Stop(); err != nil {
			t.Errorf("stopping envtest: %v", err)
		}
	})

	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = admissionregistrationv1.AddToScheme(scheme)

	admin, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("creating admin client: %v", err)
	}
	ctx := context.Background()

	policy, binding := admissionPolicy(t, criuManifestPath(), podImmutabilityPolicyName)
	for _, obj := range []client.Object{policy, binding} {
		if err := admin.Create(ctx, obj); err != nil {
			t.Fatalf("creating %T %s: %v", obj, obj.GetName(), err)
		}
	}

	const (
		criuNS  = "pod-migration-criu-system"
		otherNS = "other-workloads"
	)
	for _, ns := range []string{criuNS, otherNS} {
		if err := admin.Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{Name: ns},
		}); err != nil {
			t.Fatalf("creating namespace %s: %v", ns, err)
		}
	}

	newPod := func(t *testing.T, namespace, name string) *corev1.Pod {
		t.Helper()
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: namespace,
				Name:      name,
			},
			Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{{
					Name:    "init",
					Image:   "registry.example.com/init:1",
					Command: []string{"/init"},
				}},
				Containers: []corev1.Container{{
					Name:    "app",
					Image:   "registry.example.com/app:1",
					Command: []string{"/app"},
				}},
			},
		}
		if err := admin.Create(ctx, pod); err != nil {
			t.Fatalf("creating pod %s/%s: %v", namespace, name, err)
		}
		return pod
	}

	patchPod := func(t *testing.T, pod *corev1.Pod, mutate func(*corev1.Pod)) error {
		t.Helper()
		current := &corev1.Pod{}
		if err := admin.Get(ctx, client.ObjectKeyFromObject(pod), current); err != nil {
			t.Fatalf("reading pod %s/%s: %v", pod.Namespace, pod.Name, err)
		}
		base := current.DeepCopy()
		mutate(current)
		return admin.Patch(ctx, current, client.MergeFrom(base))
	}

	patchStatus := func(t *testing.T, pod *corev1.Pod, mutate func(*corev1.Pod)) error {
		t.Helper()
		current := &corev1.Pod{}
		if err := admin.Get(ctx, client.ObjectKeyFromObject(pod), current); err != nil {
			t.Fatalf("reading pod %s/%s: %v", pod.Namespace, pod.Name, err)
		}
		base := current.DeepCopy()
		mutate(current)
		return admin.Status().Patch(ctx, current, client.MergeFrom(base))
	}

	addEphemeral := func(t *testing.T, pod *corev1.Pod, name, image string) error {
		t.Helper()
		current := &corev1.Pod{}
		if err := admin.Get(ctx, client.ObjectKeyFromObject(pod), current); err != nil {
			t.Fatalf("reading pod %s/%s: %v", pod.Namespace, pod.Name, err)
		}
		current.Spec.EphemeralContainers = append(current.Spec.EphemeralContainers, corev1.EphemeralContainer{
			EphemeralContainerCommon: corev1.EphemeralContainerCommon{
				Name:  name,
				Image: image,
			},
		})
		return admin.SubResource("ephemeralcontainers").Update(ctx, current)
	}

	deniedByPolicy := func(err error) bool {
		return err != nil && apierrors.IsForbidden(err) && strings.Contains(err.Error(), podImmutabilityPolicyName)
	}

	// Wait until the API server starts enforcing the policy.
	probe := newPod(t, criuNS, "probe-immutability")
	deadline := time.Now().Add(60 * time.Second)
	for i := 0; ; i++ {
		err := patchPod(t, probe, func(p *corev1.Pod) {
			p.Spec.Containers[0].Image = fmt.Sprintf("registry.example.com/probe:%d", i)
		})
		if deniedByPolicy(err) {
			break
		}
		if err != nil {
			t.Fatalf("probing %s: unexpected error: %v", podImmutabilityPolicyName, err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s still did not deny an image change after 60s", podImmutabilityPolicyName)
		}
		time.Sleep(200 * time.Millisecond)
	}

	criuPod := newPod(t, criuNS, "engine-pod")
	otherPod := newPod(t, otherNS, "workload-pod")

	t.Run("allowed updates in pod-migration-criu-system", func(t *testing.T) {
		if err := patchPod(t, criuPod, func(p *corev1.Pod) {
			if p.Labels == nil {
				p.Labels = map[string]string{}
			}
			p.Labels["example.com/updated"] = "yes"
		}); err != nil {
			t.Errorf("adding label in %s: want allowed, got %v", criuNS, err)
		}

		if err := patchPod(t, criuPod, func(p *corev1.Pod) {
			p.Labels["example.com/updated"] = "again"
		}); err != nil {
			t.Errorf("changing label in %s: want allowed, got %v", criuNS, err)
		}

		if err := patchPod(t, criuPod, func(p *corev1.Pod) {
			if p.Annotations == nil {
				p.Annotations = map[string]string{}
			}
			p.Annotations["example.com/note"] = "hello"
		}); err != nil {
			t.Errorf("adding annotation in %s: want allowed, got %v", criuNS, err)
		}

		if err := patchPod(t, criuPod, func(p *corev1.Pod) {
			p.Annotations["example.com/note"] = "updated"
		}); err != nil {
			t.Errorf("changing annotation in %s: want allowed, got %v", criuNS, err)
		}

		if err := patchStatus(t, criuPod, func(p *corev1.Pod) {
			p.Status.Conditions = []corev1.PodCondition{{
				Type:               corev1.PodConditionType("example.com/checked"),
				Status:             corev1.ConditionTrue,
				Reason:             "Ready",
				LastTransitionTime: metav1.Now(),
			}}
		}); err != nil {
			t.Errorf("status update in %s: want allowed, got %v", criuNS, err)
		}
	})

	t.Run("denied updates in pod-migration-criu-system", func(t *testing.T) {
		err := patchPod(t, criuPod, func(p *corev1.Pod) {
			p.Spec.Containers[0].Image = "registry.example.com/app:2"
		})
		if !deniedByPolicy(err) {
			t.Errorf("changing container image in %s: got %v, want Forbidden by %s", criuNS, err, podImmutabilityPolicyName)
		}

		err = patchPod(t, criuPod, func(p *corev1.Pod) {
			p.Spec.InitContainers[0].Image = "registry.example.com/init:2"
		})
		if !deniedByPolicy(err) {
			t.Errorf("changing init container image in %s: got %v, want Forbidden by %s", criuNS, err, podImmutabilityPolicyName)
		}

		err = addEphemeral(t, criuPod, "debugger", "registry.example.com/debug:1")
		if !deniedByPolicy(err) {
			t.Errorf("adding ephemeral container in %s: got %v, want Forbidden by %s", criuNS, err, podImmutabilityPolicyName)
		}
	})

	t.Run("allowed updates in another namespace", func(t *testing.T) {
		if err := patchPod(t, otherPod, func(p *corev1.Pod) {
			if p.Labels == nil {
				p.Labels = map[string]string{}
			}
			p.Labels["example.com/updated"] = "yes"
			if p.Annotations == nil {
				p.Annotations = map[string]string{}
			}
			p.Annotations["example.com/note"] = "hello"
		}); err != nil {
			t.Errorf("label/annotation update in %s: want allowed, got %v", otherNS, err)
		}

		if err := patchStatus(t, otherPod, func(p *corev1.Pod) {
			p.Status.Conditions = []corev1.PodCondition{{
				Type:               corev1.PodConditionType("example.com/checked"),
				Status:             corev1.ConditionTrue,
				Reason:             "Ready",
				LastTransitionTime: metav1.Now(),
			}}
		}); err != nil {
			t.Errorf("status update in %s: want allowed, got %v", otherNS, err)
		}

		if err := patchPod(t, otherPod, func(p *corev1.Pod) {
			p.Spec.Containers[0].Image = "registry.example.com/app:2"
		}); err != nil {
			t.Errorf("changing container image in %s: want allowed, got %v", otherNS, err)
		}

		if err := patchPod(t, otherPod, func(p *corev1.Pod) {
			p.Spec.InitContainers[0].Image = "registry.example.com/init:2"
		}); err != nil {
			t.Errorf("changing init container image in %s: want allowed, got %v", otherNS, err)
		}

		if err := addEphemeral(t, otherPod, "debugger", "registry.example.com/debug:1"); err != nil {
			t.Errorf("adding ephemeral container in %s: want allowed, got %v", otherNS, err)
		}
	})
}
