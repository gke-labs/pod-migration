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

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	k8syaml "sigs.k8s.io/yaml"

	"github.com/gke-labs/pod-migration/engines/criu/internal/psengine/contract"
)

// The node agent DaemonSet in deploy.yaml must schedule only onto nodes that
// an operator opted in with contract.LabelCRIUNode=true (in addition to
// Linux and non-gVisor), so the agent and the archive signing key Secret it
// mounts are never placed on non-CRIU nodes. The label must be one that a
// node's own kubelet can't set: one under node-restriction.kubernetes.io.
func TestDeployManifestAgentDaemonSetRequiresCRIUNodeLabel(t *testing.T) {
	if prefix, _, _ := strings.Cut(contract.LabelCRIUNode, "/"); prefix != "node-restriction.kubernetes.io" &&
		!strings.HasSuffix(prefix, ".node-restriction.kubernetes.io") {
		t.Errorf("%s isn't under node-restriction.kubernetes.io, so a node's kubelet can set it", contract.LabelCRIUNode)
	}
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "deploy.yaml"))
	if err != nil {
		t.Fatalf("read deploy.yaml: %v", err)
	}
	var agent *appsv1.DaemonSet
	for _, doc := range strings.Split(string(raw), "\n---") {
		var meta struct {
			Kind     string `json:"kind"`
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
		}
		if err := k8syaml.Unmarshal([]byte(doc), &meta); err != nil {
			t.Fatalf("unmarshal a document of deploy.yaml: %v", err)
		}
		if meta.Kind == "DaemonSet" && meta.Metadata.Name == "pod-migrate-agent" {
			agent = &appsv1.DaemonSet{}
			if err := k8syaml.Unmarshal([]byte(doc), agent); err != nil {
				t.Fatalf("unmarshal DaemonSet: %v", err)
			}
			break
		}
	}
	if agent == nil {
		t.Fatal("deploy.yaml has no pod-migrate-agent DaemonSet")
	}

	affinity := agent.Spec.Template.Spec.Affinity
	if affinity == nil || affinity.NodeAffinity == nil || affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		t.Fatal("pod-migrate-agent DaemonSet must set requiredDuringSchedulingIgnoredDuringExecution nodeAffinity")
	}
	terms := affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	if len(terms) == 0 {
		t.Fatal("pod-migrate-agent DaemonSet nodeAffinity must have at least one nodeSelectorTerm")
	}
	// Multiple nodeSelectorTerms are ORed by Kubernetes, so every term must
	// enforce the opt-in label.
	for i, term := range terms {
		hasOptIn := false
		hasLinux := false
		excludesGVisor := false
		for _, expr := range term.MatchExpressions {
			switch expr.Key {
			case contract.LabelCRIUNode:
				if expr.Operator == corev1.NodeSelectorOpIn && slices.Equal(expr.Values, []string{"true"}) {
					hasOptIn = true
				}
			case corev1.LabelOSStable:
				if expr.Operator == corev1.NodeSelectorOpIn && slices.Equal(expr.Values, []string{"linux"}) {
					hasLinux = true
				}
			case "sandbox.gke.io/runtime":
				if expr.Operator == corev1.NodeSelectorOpNotIn && slices.Contains(expr.Values, "gvisor") {
					excludesGVisor = true
				}
			case "pod-migrate.io/criu-node":
				// The label from before the rename: removing it from nodes
				// once they have the new one mustn't remove their agents.
				t.Errorf("nodeSelectorTerms[%d] still requires the old opt-in label: %+v", i, term.MatchExpressions)
			}
		}
		if !hasOptIn {
			t.Errorf("nodeSelectorTerms[%d] does not require %s In [true]: %+v", i, contract.LabelCRIUNode, term.MatchExpressions)
		}
		if !hasLinux {
			t.Errorf("nodeSelectorTerms[%d] does not require %s In [linux]: %+v", i, corev1.LabelOSStable, term.MatchExpressions)
		}
		if !excludesGVisor {
			t.Errorf("nodeSelectorTerms[%d] does not exclude gvisor via sandbox.gke.io/runtime NotIn [gvisor]: %+v", i, term.MatchExpressions)
		}
	}

	hasExistsToleration := false
	for _, tol := range agent.Spec.Template.Spec.Tolerations {
		if tol.Operator == corev1.TolerationOpExists && tol.Key == "" && tol.Effect == "" {
			hasExistsToleration = true
			break
		}
	}
	if !hasExistsToleration {
		t.Errorf("pod-migrate-agent DaemonSet should keep broad Exists toleration for tainted CRIU node pools, got %+v", agent.Spec.Template.Spec.Tolerations)
	}
}
