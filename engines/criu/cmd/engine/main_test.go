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

package main

import (
	"crypto/tls"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"github.com/gke-labs/pod-migration/engines/criu/internal/psengine"
)

// TestWebhookServerOptionsServeHTTP1Only checks that the webhook server's TLS
// options replace controller-runtime's default protocol list, h2, with
// http/1.1, as the controller's webhook server does.
func TestWebhookServerOptionsServeHTTP1Only(t *testing.T) {
	opts := webhookServerOptions("/certs")
	if opts.Port != 9443 || opts.CertDir != "/certs" {
		t.Errorf("webhook server on port %d with certificates in %q, want 9443 and /certs", opts.Port, opts.CertDir)
	}
	cfg := &tls.Config{NextProtos: []string{"h2"}} // controller-runtime's default
	for _, opt := range opts.TLSOpts {
		opt(cfg)
	}
	if !slices.Equal(cfg.NextProtos, []string{"http/1.1"}) {
		t.Errorf("webhook server offers %q, want only http/1.1", cfg.NextProtos)
	}
}

// TestMainExitsNonZeroWithoutAUsableWebhookPathSecret: the engine never serves
// its webhook without the secret path. Without --webhook-path-secret-file, or
// with a file that still holds the install manifest's placeholder, it exits
// at startup with an error that says what to fix.
func TestMainExitsNonZeroWithoutAUsableWebhookPathSecret(t *testing.T) {
	if os.Getenv("TEST_SUBPROCESS_MAIN") == "1" {
		os.Args = append([]string{"engine", "--holder-image=test-holder:latest"}, strings.Fields(os.Getenv("TEST_MAIN_ARGS"))...)
		main()
		return
	}

	placeholderFile := t.TempDir() + "/secret"
	if err := os.WriteFile(placeholderFile, []byte("<YOUR_WEBHOOK_PATH_SECRET>\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	tooShortFile := t.TempDir() + "/too-short"
	if err := os.WriteFile(tooShortFile, []byte("short-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	for name, tc := range map[string]struct{ args, want string }{
		"no flag":             {"", "--webhook-path-secret-file is required"},
		"placeholder in file": {"--webhook-path-secret-file=" + placeholderFile, "still holds the <YOUR_WEBHOOK_PATH_SECRET> placeholder"},
		"too short secret":    {"--webhook-path-secret-file=" + tooShortFile, "must be 32 to 128 characters long"},
	} {
		t.Run(name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestMainExitsNonZeroWithoutAUsableWebhookPathSecret$")
			cmd.Env = append(os.Environ(), "TEST_SUBPROCESS_MAIN=1", "TEST_MAIN_ARGS="+tc.args)
			out, err := cmd.CombinedOutput()
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
				t.Fatalf("expected exit code 1, got err=%v output=%s", err, string(out))
			}
			if !strings.Contains(string(out), tc.want) {
				t.Errorf("expected startup error containing %q, got: %s", tc.want, string(out))
			}
		})
	}
}

// TestNewWebhookServer_ServesOnlySecretPath tests that newWebhookServer
// returns a SecretPathServer that serves registered handlers only at their
// secret-suffixed paths. If changed back to webhook.NewServer, this test fails.
func TestNewWebhookServer_ServesOnlySecretPath(t *testing.T) {
	const secret = "9f2c4e6a8b0d1f3e5a7c9b1d3f5e7a9c0b2d4f6e8a1c3e5b7d9f0a2c4e6b8d1f"
	ws := newWebhookServer(t.TempDir(), secret)
	s, ok := ws.(*psengine.SecretPathServer)
	if !ok {
		t.Fatalf("newWebhookServer returned %T, want *psengine.SecretPathServer", ws)
	}

	called := false
	s.Register("/psengine-restore-inject", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	}))

	// Plain path: answers 404 and does not call the handler.
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/psengine-restore-inject", nil))
	if rec.Code != http.StatusNotFound || called {
		t.Errorf("plain path /psengine-restore-inject: code=%d called=%t, want 404 and false", rec.Code, called)
	}

	// Wrong secret: answers 404 and does not call the handler.
	rec = httptest.NewRecorder()
	s.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/psengine-restore-inject/wrongsecret", nil))
	if rec.Code != http.StatusNotFound || called {
		t.Errorf("wrong secret: code=%d called=%t, want 404 and false", rec.Code, called)
	}

	// Secret path: answers 200 and calls the handler.
	rec = httptest.NewRecorder()
	s.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/psengine-restore-inject/"+secret, nil))
	if rec.Code != http.StatusOK || !called {
		t.Errorf("secret path: code=%d called=%t, want 200 and true", rec.Code, called)
	}
}
