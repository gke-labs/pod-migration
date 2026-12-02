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
	"reflect"
	"strings"
	"testing"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	k8syaml "sigs.k8s.io/yaml"
)

// TestDeployManifestPodImmutabilityPolicy verifies that deploy.yaml ships the
// pod-migrate-psengine-pod-immutability ValidatingAdmissionPolicy and its
// binding, scoped to UPDATE of pods and pods/ephemeralcontainers in
// pod-migration-criu-system, failing closed with Deny and with no user or
// service account exemption.
func TestDeployManifestPodImmutabilityPolicy(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "deploy.yaml"))
	if err != nil {
		t.Fatalf("read deploy.yaml: %v", err)
	}
	const (
		name      = "pod-migrate-psengine-pod-immutability"
		namespace = "pod-migration-criu-system"
	)
	var (
		policy  *admissionregistrationv1.ValidatingAdmissionPolicy
		binding *admissionregistrationv1.ValidatingAdmissionPolicyBinding
	)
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
		switch {
		case meta.Kind == "ValidatingAdmissionPolicy" && meta.Metadata.Name == name:
			policy = &admissionregistrationv1.ValidatingAdmissionPolicy{}
			if err := k8syaml.Unmarshal([]byte(doc), policy); err != nil {
				t.Fatalf("unmarshal ValidatingAdmissionPolicy: %v", err)
			}
		case meta.Kind == "ValidatingAdmissionPolicyBinding" && meta.Metadata.Name == name:
			binding = &admissionregistrationv1.ValidatingAdmissionPolicyBinding{}
			if err := k8syaml.Unmarshal([]byte(doc), binding); err != nil {
				t.Fatalf("unmarshal ValidatingAdmissionPolicyBinding: %v", err)
			}
		}
	}
	if policy == nil {
		t.Fatalf("deploy.yaml has no ValidatingAdmissionPolicy %s", name)
	}
	if binding == nil || binding.Spec.PolicyName != name {
		t.Fatalf("deploy.yaml has no ValidatingAdmissionPolicyBinding for %s (found %+v)", name, binding)
	}
	if policy.Spec.FailurePolicy == nil || *policy.Spec.FailurePolicy != admissionregistrationv1.Fail {
		t.Errorf("policy failurePolicy = %v, want Fail", policy.Spec.FailurePolicy)
	}
	if len(binding.Spec.ValidationActions) != 1 || binding.Spec.ValidationActions[0] != admissionregistrationv1.Deny {
		t.Errorf("binding validationActions = %v, want [Deny]", binding.Spec.ValidationActions)
	}
	if policy.Spec.MatchConstraints == nil {
		t.Fatal("policy has no matchConstraints")
	}

	// Scope: UPDATE on pods and pods/ephemeralcontainers only (not CREATE,
	// DELETE, or pods/status).
	rules := policy.Spec.MatchConstraints.ResourceRules
	if len(rules) != 1 {
		t.Fatalf("resourceRules count = %d, want 1", len(rules))
	}
	rule := rules[0]
	if !reflect.DeepEqual(rule.APIGroups, []string{""}) {
		t.Errorf("apiGroups = %v, want [\"\"]", rule.APIGroups)
	}
	if !reflect.DeepEqual(rule.APIVersions, []string{"v1"}) {
		t.Errorf("apiVersions = %v, want [\"v1\"]", rule.APIVersions)
	}
	wantOps := []admissionregistrationv1.OperationType{admissionregistrationv1.Update}
	if !reflect.DeepEqual(rule.Operations, wantOps) {
		t.Errorf("operations = %v, want %v", rule.Operations, wantOps)
	}
	wantResources := []string{"pods", "pods/ephemeralcontainers"}
	if !reflect.DeepEqual(rule.Resources, wantResources) {
		t.Errorf("resources = %v, want %v", rule.Resources, wantResources)
	}
	if rule.Scope == nil || *rule.Scope != admissionregistrationv1.NamespacedScope {
		t.Errorf("scope = %v, want Namespaced", rule.Scope)
	}

	// Namespace scope: pod-migration-criu-system only.
	nsSel := policy.Spec.MatchConstraints.NamespaceSelector
	if nsSel == nil {
		t.Fatal("policy has no namespaceSelector")
	}
	wantLabels := map[string]string{"kubernetes.io/metadata.name": namespace}
	if !reflect.DeepEqual(nsSel.MatchLabels, wantLabels) || len(nsSel.MatchExpressions) != 0 {
		t.Errorf("namespaceSelector = %+v, want matchLabels %v with no matchExpressions", nsSel, wantLabels)
	}

	// matchConditions must skip unrelated updates.
	if len(policy.Spec.MatchConditions) == 0 {
		t.Fatal("policy has no matchConditions: it would evaluate every pod update")
	}

	// Validations must use Forbidden and carry clear messages.
	if len(policy.Spec.Validations) < 2 {
		t.Fatalf("validations count = %d, want at least 2 (images and ephemeral containers)", len(policy.Spec.Validations))
	}
	var allCEL strings.Builder
	for _, mc := range policy.Spec.MatchConditions {
		allCEL.WriteString(mc.Expression + "\n")
	}
	for _, v := range policy.Spec.Validations {
		if v.Reason == nil || *v.Reason != "Forbidden" {
			t.Errorf("validation reason = %v, want Forbidden (expr: %s)", v.Reason, v.Expression)
		}
		if strings.TrimSpace(v.Message) == "" {
			t.Errorf("validation has empty message (expr: %s)", v.Expression)
		}
		allCEL.WriteString(v.Expression + "\n")
	}

	// No exemption by user, group, or service account.
	celText := strings.ToLower(allCEL.String())
	for _, forbidden := range []string{"userinfo", "serviceaccount", "username", "groups"} {
		if strings.Contains(celText, forbidden) {
			t.Errorf("policy CEL must not exempt users or service accounts, but contains %q:\n%s", forbidden, allCEL.String())
		}
	}
}
