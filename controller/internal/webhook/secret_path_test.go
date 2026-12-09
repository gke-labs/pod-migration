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
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	ctrlwebhook "sigs.k8s.io/controller-runtime/pkg/webhook"

	"github.com/gke-labs/pod-migration/controller/internal/metrics"
)

// The test webhook path secrets, as `openssl rand -hex 32` prints them.
const (
	testEvictionSecret = "9f2c4e6a8b0d1f3e5a7c9b1d3f5e7a9c0b2d4f6e8a1c3e5b7d9f0a2c4e6b8d1f"
	testMutatingSecret = "3a5c7e9b1d3f5a7c9e0b2d4f6a8c1e3b5d7f9a0c2e4b6d8f1a3c5e7b9d0f2a4c"
)

// testWebhookPathSecrets returns the secrets of the controller's webhooks, as
// the controller would load them.
func testWebhookPathSecrets() map[string]string {
	return WebhookPathSecrets(testEvictionSecret, testMutatingSecret)
}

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

// rejected returns pod_migration_webhook_rejected_requests_total for webhook.
func rejected(webhook string) float64 {
	return testutil.ToFloat64(metrics.WebhookRejectedRequestsTotal.WithLabelValues(webhook))
}

// TestSecretPathServer_ServesEachWebhookOnlyAtItsSecretPath: each webhook
// answers only at its path followed by its own secret, and the handler sees
// the plain path and the API server's query. Every other path, including a
// webhook's path followed by another webhook's secret, answers 404 without
// reaching a handler, and the 404 says nothing about the path.
func TestSecretPathServer_ServesEachWebhookOnlyAtItsSecretPath(t *testing.T) {
	s := NewSecretPathServer(ctrlwebhook.Options{}, testWebhookPathSecrets())
	eviction, gate := &recordingHandler{}, &recordingHandler{}
	s.Register(EvictionPath, eviction)
	s.Register(SchedulingGatePath, gate)

	rec := serveThroughFront(s, EvictionPath+"/"+testEvictionSecret+"?timeout=10s")
	if rec.Code != http.StatusOK || eviction.calls != 1 {
		t.Fatalf("eviction secret path: code=%d calls=%d, want 200 and one call", rec.Code, eviction.calls)
	}
	if eviction.path != EvictionPath || eviction.rawQuery != "timeout=10s" || eviction.reqURI != EvictionPath+"?timeout=10s" {
		t.Errorf("handler saw path=%q query=%q requestURI=%q, want the plain path with the query", eviction.path, eviction.rawQuery, eviction.reqURI)
	}
	if rec := serveThroughFront(s, SchedulingGatePath+"/"+testMutatingSecret); rec.Code != http.StatusOK || gate.calls != 1 {
		t.Fatalf("scheduling gate secret path: code=%d calls=%d, want 200 and one call", rec.Code, gate.calls)
	}

	for name, tc := range map[string]struct {
		target   string
		wantCode int
	}{
		"no secret":                          {target: EvictionPath, wantCode: http.StatusNotFound},
		"no secret, trailing slash":          {target: EvictionPath + "/", wantCode: http.StatusNotFound},
		"wrong secret":                       {target: EvictionPath + "/" + strings.Repeat("0", len(testEvictionSecret)), wantCode: http.StatusNotFound},
		"secret cut short":                   {target: EvictionPath + "/" + testEvictionSecret[:len(testEvictionSecret)-1], wantCode: http.StatusNotFound},
		"secret with a character added":      {target: EvictionPath + "/" + testEvictionSecret + "0", wantCode: http.StatusNotFound},
		"secret followed by a slash":         {target: EvictionPath + "/" + testEvictionSecret + "/", wantCode: http.StatusNotFound},
		"secret followed by a segment":       {target: EvictionPath + "/" + testEvictionSecret + "/x", wantCode: http.StatusNotFound},
		"secret alone":                       {target: "/" + testEvictionSecret, wantCode: http.StatusNotFound},
		"mutating secret on eviction path":   {target: EvictionPath + "/" + testMutatingSecret, wantCode: http.StatusNotFound},
		"eviction secret on mutating path":   {target: SchedulingGatePath + "/" + testEvictionSecret, wantCode: http.StatusNotFound},
		"secret on an unregistered path":     {target: "/mutate-v1-pod-other/" + testMutatingSecret, wantCode: http.StatusNotFound},
		"double slash prefix without secret": {target: "//" + strings.TrimPrefix(EvictionPath, "/"), wantCode: http.StatusTemporaryRedirect},
		"double slash suffix without secret": {target: EvictionPath + "//", wantCode: http.StatusTemporaryRedirect},
		"dot dot traversal without secret":   {target: EvictionPath + "/../" + strings.TrimPrefix(EvictionPath, "/"), wantCode: http.StatusTemporaryRedirect},
		"encoded slash without secret":       {target: EvictionPath + "%2F", wantCode: http.StatusNotFound},
		"encoded slash with wrong secret":    {target: EvictionPath + "%2Fwrong", wantCode: http.StatusNotFound},
	} {
		t.Run(name, func(t *testing.T) {
			calls := eviction.calls + gate.calls
			rec := serveThroughFront(s, tc.target)
			if rec.Code != tc.wantCode {
				t.Errorf("code = %d, want %d", rec.Code, tc.wantCode)
			}
			if eviction.calls+gate.calls != calls {
				t.Error("a webhook handler was called")
			}
			body := rec.Body.String()
			for _, leak := range []string{testEvictionSecret[:16], testMutatingSecret[:16], "pod-eviction", "scheduling-gate"} {
				if strings.Contains(body, leak) {
					t.Errorf("404 body %q echoes the path", body)
				}
			}
		})
	}

	for _, tc := range []struct {
		name     string
		method   string
		target   string
		wantCode int
		wantCall bool
	}{
		{
			name:     "HEAD with secret",
			method:   http.MethodHead,
			target:   EvictionPath + "/" + testEvictionSecret,
			wantCode: http.StatusOK,
			wantCall: true,
		},
		{
			name:     "CONNECT with secret path",
			method:   http.MethodConnect,
			target:   EvictionPath + "/" + testEvictionSecret,
			wantCode: http.StatusOK,
			wantCall: true,
		},
		{
			name:     "CONNECT with asterisk target",
			method:   http.MethodConnect,
			target:   "*",
			wantCode: http.StatusBadRequest,
			wantCall: false,
		},
		{
			name:     "CONNECT with authority target",
			method:   http.MethodConnect,
			target:   "example.com:443",
			wantCode: http.StatusNotFound,
			wantCall: false,
		},
		{
			name:     "CONNECT with absolute URI and secret",
			method:   http.MethodConnect,
			target:   "http://example.com" + EvictionPath + "/" + testEvictionSecret,
			wantCode: http.StatusNotFound,
			wantCall: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := eviction.calls + gate.calls
			rec := httptest.NewRecorder()
			s.front.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.target, nil))
			if rec.Code != tc.wantCode {
				t.Errorf("method %s code = %d, want %d", tc.method, rec.Code, tc.wantCode)
			}
			called := eviction.calls+gate.calls > calls
			if called != tc.wantCall {
				t.Errorf("method %s handler called = %v, want %v", tc.method, called, tc.wantCall)
			}
		})
	}
}

// TestSecretPathServer_RefusesAWebhookWithoutASecret: no webhook can be
// served without a secret, so registering a path that has none panics, as
// registering a path twice does.
func TestSecretPathServer_RefusesAWebhookWithoutASecret(t *testing.T) {
	s := NewSecretPathServer(ctrlwebhook.Options{}, testWebhookPathSecrets())
	defer func() {
		if r := recover(); r == nil || !strings.Contains(r.(string), "/mutate-v1-pod-other") {
			t.Fatalf("Register of a path without a secret: recovered %v, want a panic naming the path", r)
		}
	}()
	s.Register("/mutate-v1-pod-other", &recordingHandler{})
}

// TestSecretPathServer_CountsRejectedRequestsByWebhook: a request whose path
// is a webhook's path followed by another secret, as a stale webhook
// configuration sends, counts toward pod_migration_webhook_rejected_requests_total
// for that webhook. A webhook's bare path, a segment that isn't shaped like a
// secret, and any other path count as unknown, so a probe can't pass for a
// stale configuration. A secret path doesn't count.
func TestSecretPathServer_CountsRejectedRequestsByWebhook(t *testing.T) {
	s := NewSecretPathServer(ctrlwebhook.Options{}, testWebhookPathSecrets())
	s.Register(StatusPath, &recordingHandler{})
	s.Register(EvictionPath, &recordingHandler{})

	statusBefore, evictionBefore, unknownBefore := rejected(StatusPath), rejected(EvictionPath), rejected(unknownWebhook)
	serveThroughFront(s, StatusPath)
	serveThroughFront(s, StatusPath+"/not-the-secret")
	serveThroughFront(s, StatusPath+"/"+strings.Repeat("0", len(testMutatingSecret)))
	serveThroughFront(s, StatusPath+"/"+testMutatingSecret)
	serveThroughFront(s, EvictionPath+"/"+testMutatingSecret)
	serveThroughFront(s, EvictionPath+"/"+testEvictionSecret)
	serveThroughFront(s, EvictionPath+"/"+testEvictionSecret+"/x")
	serveThroughFront(s, "/healthz")
	serveThroughFront(s, "/mutate-v1-pod-statusx/"+testMutatingSecret)
	for webhook, want := range map[string]float64{
		StatusPath:     statusBefore + 1,
		EvictionPath:   evictionBefore + 1,
		unknownWebhook: unknownBefore + 5,
	} {
		if got := rejected(webhook); got != want {
			t.Errorf("pod_migration_webhook_rejected_requests_total{webhook=%q} = %v, want %v", webhook, got, want)
		}
	}
}

// TestSecretPathServer_StartsEachRejectedCountAtZero: every webhook's series,
// and unknown, exist at 0 before any request, so that increase() sees the
// first rejected request of a webhook that rarely gets one.
func TestSecretPathServer_StartsEachRejectedCountAtZero(t *testing.T) {
	const path = "/zero-start-check"
	NewSecretPathServer(ctrlwebhook.Options{}, map[string]string{path: testMutatingSecret})
	families, err := ctrlmetrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gathering metrics: %v", err)
	}
	found := map[string]bool{}
	for _, family := range families {
		if family.GetName() != "pod_migration_webhook_rejected_requests_total" {
			continue
		}
		for _, m := range family.GetMetric() {
			for _, label := range m.GetLabel() {
				if label.GetName() == "webhook" && (label.GetValue() == path || label.GetValue() == unknownWebhook) {
					found[label.GetValue()] = true
					if label.GetValue() == path && m.GetCounter().GetValue() != 0 {
						t.Errorf("series for %s starts at %v, want 0", path, m.GetCounter().GetValue())
					}
				}
			}
		}
	}
	if !found[path] || !found[unknownWebhook] {
		t.Errorf("pod_migration_webhook_rejected_requests_total has series %v before any request, want %s and %s", found, path, unknownWebhook)
	}
}

// TestNewSecretPathServer_RefusesAnInvalidSecret: an empty or malformed
// secret would make a webhook reachable at a guessable path, so the server
// refuses it, without printing it.
func TestNewSecretPathServer_RefusesAnInvalidSecret(t *testing.T) {
	for name, secret := range map[string]string{
		"empty":     "",
		"too short": "abc",
		"uppercase": strings.ToUpper(testMutatingSecret),
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				r := recover()
				msg, _ := r.(string)
				if r == nil || !strings.Contains(msg, "/invalid-secret") || (secret != "" && strings.Contains(msg, secret)) {
					t.Fatalf("NewSecretPathServer with an invalid secret: recovered %v, want a panic naming the path, not the secret", r)
				}
			}()
			NewSecretPathServer(ctrlwebhook.Options{}, map[string]string{"/invalid-secret": secret})
		})
	}
}

// TestSecretPathServer_MetricsNeverHoldASecret: controller-runtime labels its
// webhook metrics with the path each webhook registered under, which is the
// plain path, and the rejected counter only with webhook paths. No metric in
// the registry carries a secret.
func TestSecretPathServer_MetricsNeverHoldASecret(t *testing.T) {
	s := NewSecretPathServer(ctrlwebhook.Options{}, testWebhookPathSecrets())
	s.Register(SchedulingGatePath, &recordingHandler{})
	s.Register(EvictionPath, &recordingHandler{})
	if rec := serveThroughFront(s, SchedulingGatePath+"/"+testMutatingSecret); rec.Code != http.StatusOK {
		t.Fatalf("secret path: code=%d, want 200", rec.Code)
	}
	serveThroughFront(s, EvictionPath+"/"+testMutatingSecret)
	serveThroughFront(s, "/"+testEvictionSecret+"/"+testMutatingSecret)

	families, err := ctrlmetrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gathering metrics: %v", err)
	}
	sawPlainPath := false
	for _, family := range families {
		for _, m := range family.GetMetric() {
			for _, label := range m.GetLabel() {
				for _, secret := range []string{testEvictionSecret, testMutatingSecret} {
					if strings.Contains(label.GetValue(), secret) {
						t.Errorf("metric %s has label %s holding a secret", family.GetName(), label.GetName())
					}
				}
				if family.GetName() == "controller_runtime_webhook_requests_total" &&
					label.GetName() == "webhook" && label.GetValue() == SchedulingGatePath {
					sawPlainPath = true
				}
			}
		}
	}
	if !sawPlainPath {
		t.Errorf(`controller_runtime_webhook_requests_total has no series with webhook=%q`, SchedulingGatePath)
	}
}

// TestWebhookPathSecrets_GivesTheEvictionWebhookItsOwnSecret: the eviction
// webhook, the only one that creates objects, has a secret that no other
// webhook uses, and every webhook the controller registers has a secret.
func TestWebhookPathSecrets_GivesTheEvictionWebhookItsOwnSecret(t *testing.T) {
	want := map[string]string{
		EvictionPath:       testEvictionSecret,
		SchedulingGatePath: testMutatingSecret,
		StatusPath:         testMutatingSecret,
		FencePath:          testMutatingSecret,
	}
	got := testWebhookPathSecrets()
	if len(got) != len(want) {
		t.Fatalf("WebhookPathSecrets = %d paths, want %d", len(got), len(want))
	}
	for path, secret := range want {
		if got[path] != secret {
			t.Errorf("secret of %s is the %s, want the %s", path, secretName(got[path]), secretName(secret))
		}
	}

	// The controller's four Setup functions register on a server that holds
	// these secrets; Register panics for a path without one.
	s := NewSecretPathServer(ctrlwebhook.Options{}, got)
	mgr, err := ctrl.NewManager(&rest.Config{Host: "https://127.0.0.1:1"}, ctrl.Options{
		Metrics:       metricsserver.Options{BindAddress: "0"},
		WebhookServer: s,
	})
	if err != nil {
		t.Fatalf("creating a manager: %v", err)
	}
	if err := SetupEvictionWebhookWithManager(mgr, mgr.GetAPIReader(), time.Minute, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := SetupReplacementWebhookWithManager(mgr, mgr.GetAPIReader(), true); err != nil {
		t.Fatal(err)
	}
	if err := SetupStatusWebhookWithManager(mgr, mgr.GetAPIReader()); err != nil {
		t.Fatal(err)
	}
	if err := SetupFenceWebhookWithManager(mgr); err != nil {
		t.Fatal(err)
	}
}

func secretName(secret string) string {
	switch secret {
	case testEvictionSecret:
		return "eviction secret"
	case testMutatingSecret:
		return "mutating secret"
	}
	return "missing secret"
}

// TestLoadWebhookPathSecrets: the controller only starts with two different
// secrets that a URL path can hold, and its errors name the flag or the file
// without their content.
func TestLoadWebhookPathSecrets(t *testing.T) {
	write := func(t *testing.T, content string) string {
		t.Helper()
		file := filepath.Join(t.TempDir(), "secret")
		if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return file
	}
	t.Run("both secrets, trailing newlines", func(t *testing.T) {
		got, err := LoadWebhookPathSecrets(write(t, testEvictionSecret+"\n"), write(t, testMutatingSecret+"\n"))
		if err != nil {
			t.Fatalf("LoadWebhookPathSecrets error = %v", err)
		}
		if got[EvictionPath] != testEvictionSecret || got[FencePath] != testMutatingSecret {
			t.Errorf("LoadWebhookPathSecrets didn't return the eviction secret for the eviction webhook and the mutating one for the others")
		}
	})

	tests := map[string]struct {
		content string // with noFile: the file doesn't exist
		noFile  bool
		wantErr string
	}{
		"lowercase with dashes":        {content: "f3c9-1b7e-5a2d-8c4f-0e6b-9d1a-2f7c-4e8b"},
		"missing file":                 {noFile: true, wantErr: "reading the %s webhook path secret"},
		"empty":                        {content: "", wantErr: "is empty"},
		"only whitespace":              {content: " \n\t\n", wantErr: "is empty"},
		"eviction placeholder left in": {content: EvictionWebhookPathSecretPlaceholder, wantErr: "still holds its placeholder"},
		"mutating placeholder left in": {content: MutatingWebhookPathSecretPlaceholder, wantErr: "still holds its placeholder"},
		"too short":                    {content: testEvictionSecret[:31], wantErr: "must be 32 to 128 characters long"},
		"too long (129 chars)":         {content: strings.Repeat("a", 129), wantErr: "must be 32 to 128 characters long"},
		"too long (192 chars)":         {content: strings.Repeat(testEvictionSecret, 3), wantErr: "must be 32 to 128 characters long"},
		"slash":                        {content: testEvictionSecret[:40] + "/" + testEvictionSecret[:10], wantErr: "may only contain"},
		"percent":                      {content: testEvictionSecret[:40] + "%2F" + testEvictionSecret[:10], wantErr: "may only contain"},
		"standard base64 with padding": {content: "q83vEjRWeJq8+/DeYWJjZGVmZ2hpamtsbW5vcHFy==", wantErr: "may only contain"},
		"base64url":                    {content: "q83vEjRWeJq8-_DeYWJjZGVmZ2hpamtsbW5vcHFy", wantErr: "may only contain"},
		"uppercase hex":                {content: strings.ToUpper(testEvictionSecret), wantErr: "may only contain"},
		"leading dash":                 {content: "-" + testEvictionSecret[1:], wantErr: "must start and end with a letter or digit"},
		"trailing dash":                {content: testEvictionSecret[1:] + "-", wantErr: "must start and end with a letter or digit"},
	}
	for name, tc := range tests {
		for _, which := range []string{"eviction", "mutating"} {
			t.Run(which+"/"+name, func(t *testing.T) {
				file := filepath.Join(t.TempDir(), "secret")
				if !tc.noFile {
					if err := os.WriteFile(file, []byte(tc.content), 0o600); err != nil {
						t.Fatal(err)
					}
				}
				evictionFile, mutatingFile := file, write(t, testMutatingSecret)
				if which == "mutating" {
					evictionFile, mutatingFile = write(t, testEvictionSecret), file
				}
				got, err := LoadWebhookPathSecrets(evictionFile, mutatingFile)
				if tc.wantErr == "" {
					if err != nil || got[map[string]string{"eviction": EvictionPath, "mutating": StatusPath}[which]] != strings.TrimSpace(tc.content) {
						t.Fatalf("LoadWebhookPathSecrets = %v, %v; want the %s secret loaded", got, err, which)
					}
					return
				}
				wantErr := strings.ReplaceAll(tc.wantErr, "%s", which)
				if err == nil || !strings.Contains(err.Error(), wantErr) || !strings.Contains(err.Error(), which) {
					t.Fatalf("LoadWebhookPathSecrets error = %v, want it to name the %s secret and contain %q", err, which, wantErr)
				}
				if got != nil {
					t.Errorf("LoadWebhookPathSecrets returned secrets along with an error")
				}
				if trimmed := strings.TrimSpace(tc.content); len(trimmed) >= 8 && strings.Contains(err.Error(), trimmed) {
					t.Errorf("error %q includes the file's content", err)
				}
			})
		}
	}

	t.Run("same secret twice", func(t *testing.T) {
		_, err := LoadWebhookPathSecrets(write(t, testEvictionSecret), write(t, testEvictionSecret+"\n"))
		if err == nil || !strings.Contains(err.Error(), "are the same") || strings.Contains(err.Error(), testEvictionSecret) {
			t.Fatalf("LoadWebhookPathSecrets error = %v, want it to refuse the same secret twice without printing it", err)
		}
	})
	for _, which := range []string{"eviction", "mutating"} {
		t.Run("no "+which+" file given", func(t *testing.T) {
			evictionFile, mutatingFile := "", write(t, testMutatingSecret)
			if which == "mutating" {
				evictionFile, mutatingFile = write(t, testEvictionSecret), ""
			}
			_, err := LoadWebhookPathSecrets(evictionFile, mutatingFile)
			if want := "--" + which + "-webhook-path-secret-file is required"; err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("LoadWebhookPathSecrets error = %v, want it to contain %q", err, want)
			}
		})
	}
}

// TestValidateWebhookPathSecret_OnlyAcceptsPathSegmentsTheAPIServerAccepts:
// the API server rejects a webhook configuration whose service path has a
// segment that isn't a DNS-1123 subdomain, so every secret the controller
// accepts must be one.
func TestValidateWebhookPathSecret_OnlyAcceptsPathSegmentsTheAPIServerAccepts(t *testing.T) {
	for _, candidate := range []string{
		testEvictionSecret,
		"f3c9-1b7e-5a2d-8c4f-0e6b-9d1a-2f7c-4e8b",
		strings.Repeat("a", 128),
		strings.ToUpper(testEvictionSecret),
		"q83vEjRWeJq8-_DeYWJjZGVmZ2hpamtsbW5vcHFy",
		"-" + testEvictionSecret[1:],
		testEvictionSecret[1:] + "-",
		testEvictionSecret[:32] + "." + testEvictionSecret[:32],
	} {
		if ValidateWebhookPathSecret(candidate) != nil {
			continue
		}
		if errs := validation.IsDNS1123Subdomain(candidate); len(errs) > 0 {
			t.Errorf("ValidateWebhookPathSecret accepts %q, which the API server rejects in a webhook path: %v", candidate, errs)
		}
	}
	if err := ValidateWebhookPathSecret(testEvictionSecret); err != nil {
		t.Fatalf("ValidateWebhookPathSecret rejects a secret from openssl rand -hex 32: %v", err)
	}
	if err := ValidateWebhookPathSecret(strings.Repeat("a", 129)); err == nil || !strings.Contains(err.Error(), "must be 32 to 128 characters long") {
		t.Errorf("ValidateWebhookPathSecret accepts 129 chars: %v", err)
	}
	if err := ValidateWebhookPathSecret(strings.Repeat("a", 31)); err == nil || !strings.Contains(err.Error(), "must be 32 to 128 characters long") {
		t.Errorf("ValidateWebhookPathSecret accepts 31 chars: %v", err)
	}
}

// TestSecretPathServer_KeepsTheServerOptions: the network-facing server keeps
// the options it was given (port, TLS settings such as HTTP/1.1 only) with
// the front mux in place of its own, and WebhookMux hands out the mux that is
// only reached through a secret path.
func TestSecretPathServer_KeepsTheServerOptions(t *testing.T) {
	tlsOptCalled := false
	s := NewSecretPathServer(ctrlwebhook.Options{
		Port:    9443,
		TLSOpts: []func(*tls.Config){func(*tls.Config) { tlsOptCalled = true }},
	}, map[string]string{"/registered-on-the-mux": testMutatingSecret})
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
	if rec := serveThroughFront(s, "/registered-on-the-mux/"+testMutatingSecret); rec.Code != http.StatusOK || h.calls != 1 {
		t.Errorf("secret path of a handler added through WebhookMux: code=%d calls=%d, want 200 and one call", rec.Code, h.calls)
	}
}
