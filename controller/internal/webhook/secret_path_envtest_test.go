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
	"crypto/tls"
	"fmt"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	ctrlwebhook "sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"github.com/gke-labs/pod-migration/controller/internal/metrics"
)

// TestSecretPathServer_Envtest: a real API server reaches a webhook only at
// its path followed by the secret. The same failurePolicy: Fail webhook is
// configured three times, each for its own namespace: at the secret path, at
// the plain path, and with a wrong secret. Pods are admitted only in the
// first namespace; in the other two the API server gets a 404 and denies them.
func TestSecretPathServer_Envtest(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS not set; skipping secret path envtest")
	}

	const plainPath = "/allow-pods"
	failPolicy := admissionregistrationv1.Fail
	sideEffects := admissionregistrationv1.SideEffectClassNone
	webhookFor := func(name, path, namespaceLabel string) admissionregistrationv1.MutatingWebhook {
		return admissionregistrationv1.MutatingWebhook{
			Name:                    name,
			AdmissionReviewVersions: []string{"v1"},
			FailurePolicy:           &failPolicy,
			SideEffects:             &sideEffects,
			ClientConfig: admissionregistrationv1.WebhookClientConfig{
				Service: &admissionregistrationv1.ServiceReference{Path: &path},
			},
			NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"secret-path-test": namespaceLabel}},
			Rules: []admissionregistrationv1.RuleWithOperations{{
				Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create},
				Rule: admissionregistrationv1.Rule{
					APIGroups:   []string{""},
					APIVersions: []string{"v1"},
					Resources:   []string{"pods"},
				},
			}},
		}
	}
	wrongSecret := strings.Repeat("0", len(testWebhookPathSecret))
	testEnv := &envtest.Environment{
		WebhookInstallOptions: envtest.WebhookInstallOptions{
			MutatingWebhooks: []*admissionregistrationv1.MutatingWebhookConfiguration{{
				ObjectMeta: metav1.ObjectMeta{Name: "secret-path-test"},
				Webhooks: []admissionregistrationv1.MutatingWebhook{
					webhookFor("secret-path.test.gke.io", plainPath+"/"+testWebhookPathSecret, "secret-path"),
					webhookFor("plain-path.test.gke.io", plainPath, "plain-path"),
					webhookFor("wrong-secret.test.gke.io", plainPath+"/"+wrongSecret, "wrong-secret"),
				},
			}},
		},
	}
	cfg, err := testEnv.Start()
	if err != nil {
		t.Fatalf("starting envtest: %v", err)
	}
	t.Cleanup(func() {
		if err := testEnv.Stop(); err != nil {
			t.Errorf("stopping envtest: %v", err)
		}
	})

	whOpts := &testEnv.WebhookInstallOptions
	server := NewSecretPathServer(ctrlwebhook.Options{
		Host:    whOpts.LocalServingHost,
		Port:    whOpts.LocalServingPort,
		CertDir: whOpts.LocalServingCertDir,
	}, testWebhookPathSecret)
	var calls atomic.Int32
	server.Register(plainPath, &ctrlwebhook.Admission{
		Handler: admission.HandlerFunc(func(context.Context, admission.Request) admission.Response {
			calls.Add(1)
			return admission.Allowed("")
		}),
	})

	ctx, cancel := context.WithCancel(context.Background())
	serverDone := make(chan error, 1)
	go func() { serverDone <- server.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-serverDone; err != nil {
			t.Errorf("webhook server: %v", err)
		}
	})
	addr := fmt.Sprintf("%s:%d", whOpts.LocalServingHost, whOpts.LocalServingPort)
	for deadline := time.Now().Add(10 * time.Second); ; {
		conn, dialErr := tls.DialWithDialer(&net.Dialer{Timeout: 200 * time.Millisecond}, "tcp", addr, &tls.Config{InsecureSkipVerify: true})
		if dialErr == nil {
			_ = conn.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("webhook server at %s did not become ready: %v", addr, dialErr)
		}
		time.Sleep(50 * time.Millisecond)
	}

	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	admin, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("creating admin client: %v", err)
	}
	// createPod creates a pod in namespace and returns the API server's answer.
	createPod := func(namespace string) error {
		return admin.Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, GenerateName: "secret-path-"},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "busybox"}}},
		})
	}
	for _, label := range []string{"secret-path", "plain-path", "wrong-secret"} {
		if err := admin.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
			Name: label, Labels: map[string]string{"secret-path-test": label},
		}}); err != nil {
			t.Fatalf("creating namespace %s: %v", label, err)
		}
	}
	rejectedBefore := testutil.ToFloat64(metrics.WebhookRejectedRequestsTotal)

	// The API server picks up webhook configurations a moment after they're
	// created, so retry until each webhook answers.
	waitFor := func(what string, done func() bool) {
		t.Helper()
		for deadline := time.Now().Add(15 * time.Second); !done(); time.Sleep(200 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
		}
	}
	waitFor("the API server to call the webhook at its secret path", func() bool {
		if err := createPod("secret-path"); err != nil {
			t.Fatalf("pod in the secret-path namespace was denied: %v", err)
		}
		return calls.Load() > 0
	})
	for _, tc := range []struct{ namespace, webhook string }{
		{"plain-path", "plain-path.test.gke.io"},
		{"wrong-secret", "wrong-secret.test.gke.io"},
	} {
		var denial error
		waitFor("the API server to deny a pod in namespace "+tc.namespace, func() bool {
			denial = createPod(tc.namespace)
			return denial != nil
		})
		if !strings.Contains(denial.Error(), tc.webhook) {
			t.Errorf("pod in namespace %s was denied by %v, want webhook %s to fail", tc.namespace, denial, tc.webhook)
		}
	}
	if got := testutil.ToFloat64(metrics.WebhookRejectedRequestsTotal) - rejectedBefore; got < 2 {
		t.Errorf("pod_migration_webhook_rejected_requests_total rose by %v, want at least 2", got)
	}
}

// TestShippedWebhookConfigurations_Envtest: the API server accepts the shipped
// webhook configurations, which call the controller through its Service, once
// the placeholder holds a secret from `openssl rand -hex 32`, and refuses them
// with a secret that the controller refuses too. The other envtests install
// webhooks by URL, so the API server never checks a Service path there.
func TestShippedWebhookConfigurations_Envtest(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS not set; skipping shipped webhook configuration envtest")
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
	_ = admissionregistrationv1.AddToScheme(scheme)
	admin, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("creating admin client: %v", err)
	}

	// withSecret returns a service path from the shipped manifest with secret
	// in place of the placeholder.
	withSecret := func(webhook string, svc *admissionregistrationv1.ServiceReference, secret string) {
		t.Helper()
		if svc == nil || svc.Path == nil || !strings.HasSuffix(*svc.Path, "/"+WebhookPathSecretPlaceholder) {
			t.Fatalf("shipped webhook %s: path doesn't end with /%s", webhook, WebhookPathSecretPlaceholder)
		}
		path := strings.TrimSuffix(*svc.Path, WebhookPathSecretPlaceholder) + secret
		svc.Path = &path
	}
	// create creates the shipped webhook configurations, renamed with prefix,
	// with secret in their paths.
	create := func(prefix, secret string) error {
		t.Helper()
		mutating := &admissionregistrationv1.MutatingWebhookConfiguration{}
		manifestObject(t, controllerManifestPath(), "MutatingWebhookConfiguration", "mutating-webhook-configuration", mutating)
		validating := &admissionregistrationv1.ValidatingWebhookConfiguration{}
		manifestObject(t, controllerManifestPath(), "ValidatingWebhookConfiguration", "validating-webhook-configuration", validating)
		for i := range mutating.Webhooks {
			withSecret(mutating.Webhooks[i].Name, mutating.Webhooks[i].ClientConfig.Service, secret)
		}
		for i := range validating.Webhooks {
			withSecret(validating.Webhooks[i].Name, validating.Webhooks[i].ClientConfig.Service, secret)
		}
		mutating.Name, validating.Name = prefix+"-"+mutating.Name, prefix+"-"+validating.Name
		if err := admin.Create(context.Background(), mutating); err != nil {
			return err
		}
		return admin.Create(context.Background(), validating)
	}

	if err := create("generated", testWebhookPathSecret); err != nil {
		t.Fatalf("API server refused the shipped webhook configurations with a secret from openssl rand -hex 32: %v", err)
	}
	for name, secret := range map[string]string{
		"uppercase":  strings.ToUpper(testWebhookPathSecret),
		"underscore": testWebhookPathSecret[:32] + "_" + testWebhookPathSecret[33:],
	} {
		if ValidateWebhookPathSecret(secret) == nil {
			t.Fatalf("the controller accepts a secret with %s characters", name)
		}
		if err := create(name, secret); !apierrors.IsInvalid(err) {
			t.Errorf("API server answered %v to webhook paths with %s characters, want them refused as invalid", err, name)
		}
	}
}
