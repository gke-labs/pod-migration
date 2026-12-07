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
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	ctrlwebhook "sigs.k8s.io/controller-runtime/pkg/webhook"

	"github.com/gke-labs/pod-migration/controller/internal/metrics"
)

// testWebhookPathSecret is what `openssl rand -hex 32` prints.
const testWebhookPathSecret = "9f2c4e6a8b0d1f3e5a7c9b1d3f5e7a9c0b2d4f6e8a1c3e5b7d9f0a2c4e6b8d1f"

// recordingHandler records how the webhook server called it.
type recordingHandler struct {
	calls                  int
	path, rawQuery, reqURI string
}

func (h *recordingHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.calls++
	h.path, h.rawQuery, h.reqURI = r.URL.Path, r.URL.RawQuery, r.RequestURI
	w.WriteHeader(http.StatusOK)
}

// serveThroughFront sends a request to the server's network-facing mux, as
// the API server or any other caller of the webhook port would.
func serveThroughFront(s *SecretPathServer, target string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	s.front.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, target, strings.NewReader("{}")))
	return rec
}

// TestSecretPathServer_ServesOnlyTheSecretPath: a webhook answers only at its
// path followed by /<secret>, and the handler sees the plain path and the
// API server's query. Every other path answers 404 without reaching it, and
// the 404 says nothing about the path.
func TestSecretPathServer_ServesOnlyTheSecretPath(t *testing.T) {
	s := NewSecretPathServer(ctrlwebhook.Options{}, testWebhookPathSecret)
	h := &recordingHandler{}
	s.Register("/validate-v1-pod-eviction", h)

	rec := serveThroughFront(s, "/validate-v1-pod-eviction/"+testWebhookPathSecret+"?timeout=10s")
	if rec.Code != http.StatusOK || h.calls != 1 {
		t.Fatalf("secret path: code=%d calls=%d, want 200 and one call", rec.Code, h.calls)
	}
	if h.path != "/validate-v1-pod-eviction" || h.rawQuery != "timeout=10s" || h.reqURI != "/validate-v1-pod-eviction?timeout=10s" {
		t.Errorf("handler saw path=%q query=%q requestURI=%q, want the plain path with the query", h.path, h.rawQuery, h.reqURI)
	}

	for name, target := range map[string]string{
		"no secret":                      "/validate-v1-pod-eviction",
		"no secret, trailing slash":      "/validate-v1-pod-eviction/",
		"wrong secret":                   "/validate-v1-pod-eviction/" + strings.Repeat("0", len(testWebhookPathSecret)),
		"secret cut short":               "/validate-v1-pod-eviction/" + testWebhookPathSecret[:len(testWebhookPathSecret)-1],
		"secret with a character added":  "/validate-v1-pod-eviction/" + testWebhookPathSecret + "0",
		"secret followed by a slash":     "/validate-v1-pod-eviction/" + testWebhookPathSecret + "/",
		"secret followed by a segment":   "/validate-v1-pod-eviction/" + testWebhookPathSecret + "/x",
		"secret alone":                   "/" + testWebhookPathSecret,
		"secret on an unregistered path": "/mutate-v1-pod-fence/" + testWebhookPathSecret,
	} {
		t.Run(name, func(t *testing.T) {
			calls := h.calls
			rec := serveThroughFront(s, target)
			if rec.Code != http.StatusNotFound {
				t.Errorf("code = %d, want 404", rec.Code)
			}
			if h.calls != calls {
				t.Error("the webhook handler was called")
			}
			if body := rec.Body.String(); strings.Contains(body, testWebhookPathSecret[:16]) || strings.Contains(body, "pod-eviction") {
				t.Errorf("404 body %q echoes the path", body)
			}
		})
	}
}

// TestSecretPathServer_CountsRejectedRequests: a path that doesn't end with
// the secret counts toward pod_migration_webhook_rejected_requests_total, and
// the secret path doesn't.
func TestSecretPathServer_CountsRejectedRequests(t *testing.T) {
	s := NewSecretPathServer(ctrlwebhook.Options{}, testWebhookPathSecret)
	s.Register("/mutate-v1-pod-status", &recordingHandler{})

	before := testutil.ToFloat64(metrics.WebhookRejectedRequestsTotal)
	serveThroughFront(s, "/mutate-v1-pod-status")
	serveThroughFront(s, "/mutate-v1-pod-status/not-the-secret")
	serveThroughFront(s, "/mutate-v1-pod-status/"+testWebhookPathSecret)
	if got := testutil.ToFloat64(metrics.WebhookRejectedRequestsTotal) - before; got != 2 {
		t.Errorf("pod_migration_webhook_rejected_requests_total rose by %v, want 2", got)
	}
}

// TestSecretPathServer_MetricsNeverHoldTheSecret: controller-runtime labels
// its webhook metrics with the path each webhook registered under, which is
// the plain path. No metric in the registry carries the secret.
func TestSecretPathServer_MetricsNeverHoldTheSecret(t *testing.T) {
	s := NewSecretPathServer(ctrlwebhook.Options{}, testWebhookPathSecret)
	s.Register("/mutate-v1-pod-scheduling-gate", &recordingHandler{})
	if rec := serveThroughFront(s, "/mutate-v1-pod-scheduling-gate/"+testWebhookPathSecret); rec.Code != http.StatusOK {
		t.Fatalf("secret path: code=%d, want 200", rec.Code)
	}

	families, err := ctrlmetrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gathering metrics: %v", err)
	}
	sawPlainPath := false
	for _, family := range families {
		for _, m := range family.GetMetric() {
			for _, label := range m.GetLabel() {
				if strings.Contains(label.GetValue(), testWebhookPathSecret) {
					t.Errorf("metric %s has label %s holding the secret", family.GetName(), label.GetName())
				}
				if family.GetName() == "controller_runtime_webhook_requests_total" &&
					label.GetName() == "webhook" && label.GetValue() == "/mutate-v1-pod-scheduling-gate" {
					sawPlainPath = true
				}
			}
		}
	}
	if !sawPlainPath {
		t.Error(`controller_runtime_webhook_requests_total has no series with webhook="/mutate-v1-pod-scheduling-gate"`)
	}
}

// TestLoadWebhookPathSecret: the controller only starts with a secret that a
// URL path can hold, and its errors name the file without its content.
func TestLoadWebhookPathSecret(t *testing.T) {
	tests := map[string]struct {
		content string // "" with noFile: the file doesn't exist
		noFile  bool
		want    string // the secret, when loading succeeds
		wantErr string
	}{
		"hex from openssl":             {content: testWebhookPathSecret, want: testWebhookPathSecret},
		"trailing newline":             {content: testWebhookPathSecret + "\n", want: testWebhookPathSecret},
		"lowercase with dashes":        {content: "f3c9-1b7e-5a2d-8c4f-0e6b-9d1a-2f7c-4e8b", want: "f3c9-1b7e-5a2d-8c4f-0e6b-9d1a-2f7c-4e8b"},
		"missing file":                 {noFile: true, wantErr: "reading the webhook path secret"},
		"empty":                        {content: "", wantErr: "is empty"},
		"only whitespace":              {content: " \n\t\n", wantErr: "is empty"},
		"placeholder left in":          {content: WebhookPathSecretPlaceholder, wantErr: "still holds the <YOUR_WEBHOOK_PATH_SECRET> placeholder"},
		"too short":                    {content: testWebhookPathSecret[:31], wantErr: "must be 32 to 128 characters long"},
		"too long":                     {content: strings.Repeat(testWebhookPathSecret, 3), wantErr: "must be 32 to 128 characters long"},
		"slash":                        {content: testWebhookPathSecret[:40] + "/" + testWebhookPathSecret[:10], wantErr: "may only contain"},
		"percent":                      {content: testWebhookPathSecret[:40] + "%2F" + testWebhookPathSecret[:10], wantErr: "may only contain"},
		"standard base64 with padding": {content: "q83vEjRWeJq8+/DeYWJjZGVmZ2hpamtsbW5vcHFy==", wantErr: "may only contain"},
		"base64url":                    {content: "q83vEjRWeJq8-_DeYWJjZGVmZ2hpamtsbW5vcHFy", wantErr: "may only contain"},
		"uppercase hex":                {content: strings.ToUpper(testWebhookPathSecret), wantErr: "may only contain"},
		"leading dash":                 {content: "-" + testWebhookPathSecret[1:], wantErr: "must start and end with a letter or digit"},
		"trailing dash":                {content: testWebhookPathSecret[1:] + "-", wantErr: "must start and end with a letter or digit"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "secret")
			if !tc.noFile {
				if err := os.WriteFile(file, []byte(tc.content), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			got, err := LoadWebhookPathSecret(file)
			if tc.wantErr == "" {
				if err != nil || got != tc.want {
					t.Fatalf("LoadWebhookPathSecret = %q, %v; want %q", got, err, tc.want)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("LoadWebhookPathSecret error = %v, want it to contain %q", err, tc.wantErr)
			}
			if got != "" {
				t.Errorf("LoadWebhookPathSecret returned %q along with an error", got)
			}
			if trimmed := strings.TrimSpace(tc.content); len(trimmed) >= 8 && strings.Contains(err.Error(), trimmed) &&
				trimmed != WebhookPathSecretPlaceholder {
				t.Errorf("error %q includes the file's content", err)
			}
		})
	}

	t.Run("no file given", func(t *testing.T) {
		if _, err := LoadWebhookPathSecret(""); err == nil || !strings.Contains(err.Error(), "--webhook-path-secret-file is required") {
			t.Fatalf("LoadWebhookPathSecret(\"\") error = %v, want it to name the required flag", err)
		}
	})
}

// TestValidateWebhookPathSecret_OnlyAcceptsPathSegmentsTheAPIServerAccepts:
// the API server rejects a webhook configuration whose service path has a
// segment that isn't a DNS-1123 subdomain, so every secret the controller
// accepts must be one.
func TestValidateWebhookPathSecret_OnlyAcceptsPathSegmentsTheAPIServerAccepts(t *testing.T) {
	for _, candidate := range []string{
		testWebhookPathSecret,
		"f3c9-1b7e-5a2d-8c4f-0e6b-9d1a-2f7c-4e8b",
		strings.Repeat("a", 128),
		strings.ToUpper(testWebhookPathSecret),
		"q83vEjRWeJq8-_DeYWJjZGVmZ2hpamtsbW5vcHFy",
		"-" + testWebhookPathSecret[1:],
		testWebhookPathSecret[1:] + "-",
		testWebhookPathSecret[:32] + "." + testWebhookPathSecret[:32],
	} {
		if ValidateWebhookPathSecret(candidate) != nil {
			continue
		}
		if errs := validation.IsDNS1123Subdomain(candidate); len(errs) > 0 {
			t.Errorf("ValidateWebhookPathSecret accepts %q, which the API server rejects in a webhook path: %v", candidate, errs)
		}
	}
	if err := ValidateWebhookPathSecret(testWebhookPathSecret); err != nil {
		t.Fatalf("ValidateWebhookPathSecret rejects a secret from openssl rand -hex 32: %v", err)
	}
}

// TestSecretPathServer_KeepsTheServerOptions: the network-facing server keeps
// the options it was given (port, TLS settings such as HTTP/1.1 only) with
// the front mux in place of its own, and WebhookMux hands out the mux that is
// only reached through the secret path.
func TestSecretPathServer_KeepsTheServerOptions(t *testing.T) {
	tlsOptCalled := false
	s := NewSecretPathServer(ctrlwebhook.Options{
		Port:    9443,
		TLSOpts: []func(*tls.Config){func(*tls.Config) { tlsOptCalled = true }},
	}, testWebhookPathSecret)
	served, ok := s.Server.(*ctrlwebhook.DefaultServer)
	if !ok {
		t.Fatalf("network-facing server is a %T, want *webhook.DefaultServer", s.Server)
	}
	if served.Options.Port != 9443 || served.Options.WebhookMux != s.front || len(served.Options.TLSOpts) != 1 {
		t.Fatalf("network-facing server options = port %d, front mux %t, %d TLS options; want 9443, true, 1",
			served.Options.Port, served.Options.WebhookMux == s.front, len(served.Options.TLSOpts))
	}
	served.Options.TLSOpts[0](&tls.Config{})
	if !tlsOptCalled {
		t.Error("the network-facing server doesn't apply the given TLS option")
	}

	h := &recordingHandler{}
	s.WebhookMux().Handle("/registered-on-the-mux", h)
	if rec := serveThroughFront(s, "/registered-on-the-mux"); rec.Code != http.StatusNotFound || h.calls != 0 {
		t.Errorf("plain path of a handler added through WebhookMux: code=%d calls=%d, want 404 and no call", rec.Code, h.calls)
	}
	if rec := serveThroughFront(s, "/registered-on-the-mux/"+testWebhookPathSecret); rec.Code != http.StatusOK || h.calls != 1 {
		t.Errorf("secret path of a handler added through WebhookMux: code=%d calls=%d, want 200 and one call", rec.Code, h.calls)
	}
}
