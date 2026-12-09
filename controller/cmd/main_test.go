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
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	"github.com/gke-labs/pod-migration/controller/internal/controller"
	"github.com/gke-labs/pod-migration/controller/internal/engine"
	"github.com/gke-labs/pod-migration/controller/internal/snapshot"
	pmwebhook "github.com/gke-labs/pod-migration/controller/internal/webhook"
)

func TestValidateCRIUAPIGroup(t *testing.T) {
	if err := validateCRIUAPIGroup(engine.DefaultCRIUAPIGroup); err != nil {
		t.Fatalf("default CRIU API group %q rejected: %v", engine.DefaultCRIUAPIGroup, err)
	}
	if err := validateCRIUAPIGroup(engine.CRIUAPIGroup); err != nil {
		t.Fatalf("dedicated CRIU API group %q rejected: %v", engine.CRIUAPIGroup, err)
	}

	invalid := []string{
		"",
		"criu",
		"CRIU.podmigration.gke.io",
		"-bad.gke.io",
		strings.Repeat("a", 60) + "." + strings.Repeat("b", 60) + "." + strings.Repeat("c", 60) + "." + strings.Repeat("d", 45),
	}
	for _, g := range invalid {
		if err := validateCRIUAPIGroup(g); err == nil {
			t.Errorf("validateCRIUAPIGroup(%q) = nil, want error", g)
		}
	}
}

func TestMainExitsNonZeroOnInvalidCRIUAPIGroupFlag(t *testing.T) {
	if os.Getenv("TEST_SUBPROCESS_MAIN") == "1" {
		os.Args = []string{"manager", "--criu-api-group=invalid_no_dot"}
		main()
		return
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestMainExitsNonZeroOnInvalidCRIUAPIGroupFlag$")
	cmd.Env = append(os.Environ(), "TEST_SUBPROCESS_MAIN=1")
	out, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
		t.Fatalf("expected exit code 1 on invalid --criu-api-group, got err=%v output=%s", err, string(out))
	}
	if !strings.Contains(string(out), "invalid --criu-api-group flag") {
		t.Errorf("expected startup error mentioning --criu-api-group, got: %s", string(out))
	}
}

// TestMainExitsNonZeroWithoutUsableWebhookPathSecrets: the controller never
// serves its webhooks without their secret paths. Without either secret file,
// with a file that still holds the install manifest's placeholder, or with the
// same secret for the eviction and the mutating webhooks, it exits at startup
// with an error that says what to fix.
func TestMainExitsNonZeroWithoutUsableWebhookPathSecrets(t *testing.T) {
	if os.Getenv("TEST_SUBPROCESS_MAIN") == "1" {
		os.Args = append([]string{"manager"}, strings.Fields(os.Getenv("TEST_MAIN_ARGS"))...)
		main()
		return
	}

	dir := t.TempDir()
	write := func(name, content string) string {
		file := dir + "/" + name
		if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return file
	}
	eviction := write("eviction", "9f2c4e6a8b0d1f3e5a7c9b1d3f5e7a9c0b2d4f6e8a1c3e5b7d9f0a2c4e6b8d1f\n")
	placeholder := write("placeholder", "<YOUR_MUTATING_WEBHOOK_PATH_SECRET>\n")
	for name, tc := range map[string]struct{ args, want string }{
		"no flags":            {"", "--eviction-webhook-path-secret-file is required"},
		"no mutating flag":    {"--eviction-webhook-path-secret-file=" + eviction, "--mutating-webhook-path-secret-file is required"},
		"placeholder in file": {"--eviction-webhook-path-secret-file=" + eviction + " --mutating-webhook-path-secret-file=" + placeholder, "the mutating webhook path secret in " + placeholder + " still holds its placeholder"},
		"same secret twice":   {"--eviction-webhook-path-secret-file=" + eviction + " --mutating-webhook-path-secret-file=" + eviction, "the eviction and mutating webhook path secrets are the same"},
	} {
		t.Run(name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestMainExitsNonZeroWithoutUsableWebhookPathSecrets$")
			cmd.Env = append(os.Environ(), "TEST_SUBPROCESS_MAIN=1", "TEST_MAIN_ARGS="+tc.args)
			out, err := cmd.CombinedOutput()
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
				t.Fatalf("expected exit code 1, got err=%v output=%s", err, string(out))
			}
			if !strings.Contains(string(out), tc.want) {
				t.Errorf("expected startup error containing %q, got: %s", tc.want, string(out))
			}
			if strings.Contains(string(out), "9f2c4e6a8b0d1f3e") {
				t.Errorf("startup output holds a secret: %s", string(out))
			}
		})
	}
}

func TestMainExitsNonZeroOnInvalidWebhookPathSecretReloadFlags(t *testing.T) {
	if os.Getenv("TEST_SUBPROCESS_MAIN") == "1" {
		os.Args = append([]string{"manager"}, strings.Fields(os.Getenv("TEST_MAIN_ARGS"))...)
		main()
		return
	}

	evictionFile := t.TempDir() + "/eviction"
	mutatingFile := t.TempDir() + "/mutating"
	if err := os.WriteFile(evictionFile, []byte("9f2c4e6a8b0d1f3e5a7c9b1d3f5e7a9c0b2d4f6e8a1c3e5b7d9f0a2c4e6b8d1f\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(mutatingFile, []byte("1a2b3c4d5e6f7a8b9c0d1e2f3a4b5c6d7e8f9a0b1c2d3e4f5a6b7c8d9e0f1a2b\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	baseArgs := "--eviction-webhook-path-secret-file=" + evictionFile + " --mutating-webhook-path-secret-file=" + mutatingFile

	for name, tc := range map[string]struct{ args, want string }{
		"negative reload interval": {
			baseArgs + " --webhook-path-secret-reload-interval=-1s",
			"webhook path secret reload interval cannot be negative",
		},
		"subsecond positive reload interval": {
			baseArgs + " --webhook-path-secret-reload-interval=500ms",
			"webhook path secret reload interval must be at least 1s",
		},
		"negative grace period": {
			baseArgs + " --webhook-path-secret-grace-period=-1m",
			"webhook path secret grace period cannot be negative",
		},
		"grace period exceeding 1h cap": {
			baseArgs + " --webhook-path-secret-grace-period=2h",
			"out of range [0s, 1h0m0s]",
		},
	} {
		t.Run(name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestMainExitsNonZeroOnInvalidWebhookPathSecretReloadFlags$")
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

func TestMainExitsNonZeroOnBucketRootStorageWithoutNamespaces(t *testing.T) {
	if os.Getenv("TEST_SUBPROCESS_MAIN") == "1" {
		os.Args = []string{"manager", "--allow-bucket-root-storage=true"}
		main()
		return
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestMainExitsNonZeroOnBucketRootStorageWithoutNamespaces$")
	cmd.Env = append(os.Environ(), "TEST_SUBPROCESS_MAIN=1")
	out, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
		t.Fatalf("expected exit code 1 on --allow-bucket-root-storage=true without a namespace list, got err=%v output=%s", err, string(out))
	}
	if !strings.Contains(string(out), "--allow-bucket-root-storage-namespaces") {
		t.Errorf("expected startup error naming --allow-bucket-root-storage-namespaces, got: %s", string(out))
	}
}

func TestMainExitsNonZeroOnBucketBoundToTwoNamespaces(t *testing.T) {
	if os.Getenv("TEST_SUBPROCESS_MAIN") == "1" {
		os.Args = []string{"manager", "--allow-bucket-root-storage-namespaces=team-a=shared-bucket,team-b=shared-bucket"}
		main()
		return
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestMainExitsNonZeroOnBucketBoundToTwoNamespaces$")
	cmd.Env = append(os.Environ(), "TEST_SUBPROCESS_MAIN=1")
	out, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
		t.Fatalf("expected exit code 1 when one bucket is bound to two namespaces, got err=%v output=%s", err, string(out))
	}
	if !strings.Contains(string(out), "bound to two namespaces") {
		t.Errorf("expected startup error naming the doubly bound bucket, got: %s", string(out))
	}
}

func TestShouldRegisterCRIU(t *testing.T) {
	gvisorOnly, err := engine.ParseRoutes("gvisor=gke-pod-snapshots")
	if err != nil {
		t.Fatalf("ParseRoutes: %v", err)
	}
	withCRIU, err := engine.ParseRoutes("gvisor=gke-pod-snapshots,@default=criu")
	if err != nil {
		t.Fatalf("ParseRoutes: %v", err)
	}
	if shouldRegisterCRIU(false, nil) {
		t.Error("shouldRegisterCRIU(false, nil) = true, want false on stock default install")
	}
	if shouldRegisterCRIU(false, gvisorOnly) {
		t.Error("shouldRegisterCRIU(false, gvisorOnly) = true, want false when routes do not name criu")
	}
	if !shouldRegisterCRIU(true, nil) {
		t.Error("shouldRegisterCRIU(true, nil) = false, want true when --criu-api-group is explicitly set")
	}
	if !shouldRegisterCRIU(false, withCRIU) {
		t.Error("shouldRegisterCRIU(false, withCRIU) = false, want true when --runtime-class-engines names criu")
	}
}

func TestMainLogsDeprecationOnStorageIsolationMode(t *testing.T) {
	if os.Getenv("TEST_SUBPROCESS_MAIN") == "1" {
		os.Args = []string{"manager", "--storage-isolation-mode=enforce", "--criu-api-group=invalid_no_dot"}
		main()
		return
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestMainLogsDeprecationOnStorageIsolationMode$")
	cmd.Env = append(os.Environ(), "TEST_SUBPROCESS_MAIN=1")
	out, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
		t.Fatalf("expected exit code 1, got err=%v output=%s", err, string(out))
	}
	if !strings.Contains(string(out), "--storage-isolation-mode is deprecated") {
		t.Errorf("expected output to contain '--storage-isolation-mode is deprecated', got: %s", string(out))
	}
}

func TestMainDoesNotLogDeprecationWhenStorageIsolationModeUnset(t *testing.T) {
	if os.Getenv("TEST_SUBPROCESS_MAIN") == "1" {
		os.Args = []string{"manager", "--criu-api-group=invalid_no_dot"}
		main()
		return
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestMainDoesNotLogDeprecationWhenStorageIsolationModeUnset$")
	cmd.Env = append(os.Environ(), "TEST_SUBPROCESS_MAIN=1")
	out, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
		t.Fatalf("expected exit code 1, got err=%v output=%s", err, string(out))
	}
	if strings.Contains(string(out), "--storage-isolation-mode is deprecated") {
		t.Errorf("expected output NOT to contain '--storage-isolation-mode is deprecated', got: %s", string(out))
	}
}

// podGateTestManager serves only what newPodGateReconciler uses.
type podGateTestManager struct {
	ctrl.Manager
	client client.Client
	scheme *runtime.Scheme
}

func (m podGateTestManager) GetClient() client.Client    { return m.client }
func (m podGateTestManager) GetAPIReader() client.Reader { return m.client }
func (m podGateTestManager) GetScheme() *runtime.Scheme  { return m.scheme }

// TestNewPodGateReconcilerReadsThroughTheJobReconciler (#231): the pod gate's
// I4 check reads the assigned job's PodSnapshot through the job reconciler,
// which serves the kinds it watches from the cache. Without that wiring the
// pod gate flags jobs whose snapshot is still making progress.
func TestNewPodGateReconcilerReadsThroughTheJobReconciler(t *testing.T) {
	scheme := runtime.NewScheme()
	gvk := snapshot.PodSnapshotGVK(snapshot.DefaultAPIGroup)
	snap := &unstructured.Unstructured{}
	snap.SetGroupVersionKind(gvk)
	snap.SetNamespace("default")
	snap.SetName("snap-b")
	jobs := &controller.PodMigrationJobReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(snap).Build()}
	mgr := podGateTestManager{client: fake.NewClientBuilder().WithScheme(scheme).Build(), scheme: scheme}

	gate := newPodGateReconciler(mgr, nil, nil, nil, false, jobs)
	if gate.ReadForInvariants == nil {
		t.Fatal("the pod gate has no ReadForInvariants, so I4 judges Snapshotting jobs without their progress")
	}
	got := &unstructured.Unstructured{}
	got.SetGroupVersionKind(gvk)
	if err := gate.ReadForInvariants(context.Background(), types.NamespacedName{Namespace: "default", Name: "snap-b"}, got); err != nil {
		t.Fatalf("ReadForInvariants: %v; want the job reconciler's read (only its client has the snapshot)", err)
	}
}

// TestWebhookServerServesHTTP1Only starts the webhook server with the
// manager's options: a client that offers only HTTP/2 is refused, and one
// that offers HTTP/2 and HTTP/1.1, as Go's default HTTP client does, gets
// HTTP/1.1.
func TestWebhookServerServesHTTP1Only(t *testing.T) {
	// envtest only makes a serving certificate and picks a free port here;
	// it starts no API server.
	certs := &envtest.WebhookInstallOptions{LocalServingHost: "127.0.0.1"}
	if err := certs.PrepWithoutInstalling(); err != nil {
		t.Fatalf("preparing serving certificates: %v", err)
	}
	t.Cleanup(func() { _ = certs.Cleanup() })

	opts := webhookServerOptions()
	if opts.Port != 9443 || opts.CertDir != "" {
		t.Errorf("webhook server on port %d with certificates in %q, want 9443 and the default directory, which deploy.yaml mounts", opts.Port, opts.CertDir)
	}
	opts.Host, opts.Port, opts.CertDir = certs.LocalServingHost, certs.LocalServingPort, certs.LocalServingCertDir
	server := webhook.NewServer(opts)
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- server.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Errorf("webhook server: %v", err)
		}
	})
	started := server.StartedChecker()
	for deadline := time.Now().Add(10 * time.Second); started(nil) != nil; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("webhook server didn't start: %v", started(nil))
		}
	}

	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(certs.LocalServingCAData)
	url := "https://" + net.JoinHostPort(opts.Host, strconv.Itoa(opts.Port)) + "/"
	get := func(http1 bool) (*http.Response, error) {
		var protocols http.Protocols
		protocols.SetHTTP1(http1)
		protocols.SetHTTP2(true)
		client := &http.Client{
			Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}, Protocols: &protocols, DisableKeepAlives: true},
			Timeout:   10 * time.Second,
		}
		return client.Get(url)
	}

	resp, err := get(true)
	if err != nil {
		t.Fatalf("client offering HTTP/2 and HTTP/1.1: %v", err)
	}
	_ = resp.Body.Close()
	if resp.ProtoMajor != 1 {
		t.Errorf("client offering HTTP/2 and HTTP/1.1 got %s, want HTTP/1.1", resp.Proto)
	}

	resp, err = get(false)
	if err == nil {
		_ = resp.Body.Close()
		t.Fatalf("client offering only HTTP/2 got a %s response, want its TLS handshake refused", resp.Proto)
	}
	if !strings.Contains(err.Error(), "no application protocol") {
		t.Errorf("client offering only HTTP/2: %v; want the handshake refused for lack of a common protocol", err)
	}
}

type testMsgSink struct {
	logr.LogSink
	infos  []string
	errors []string
}

func (s *testMsgSink) Init(info logr.RuntimeInfo) {}
func (s *testMsgSink) Enabled(level int) bool      { return true }
func (s *testMsgSink) Info(level int, msg string, keysAndValues ...any) {
	s.infos = append(s.infos, msg)
}
func (s *testMsgSink) Error(err error, msg string, keysAndValues ...any) {
	s.errors = append(s.errors, msg)
}
func (s *testMsgSink) WithValues(keysAndValues ...any) logr.LogSink { return s }
func (s *testMsgSink) WithName(name string) logr.LogSink            { return s }

func TestNewWebhookServer_ConfiguresReloadAndLogger(t *testing.T) {
	const secretE1 = "9f2c4e6a8b0d1f3e5a7c9b1d3f5e7a9c0b2d4f6e8a1c3e5b7d9f0a2c4e6b8d1f"
	const secretM1 = "3a5c7e9b1d3f5a7c9e0b2d4f6a8c1e3b5d7f9a0c2e4b6d8f1a3c5e7b9d0f2a4c"
	const secretM2 = "f0e1d2c3b4a5968778695a4b3c2d1e0fa1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6"

	dir := t.TempDir()
	evictionFile := filepath.Join(dir, "eviction")
	mutatingFile := filepath.Join(dir, "mutating")
	if err := os.WriteFile(evictionFile, []byte(secretE1), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(mutatingFile, []byte(secretM1), 0o600); err != nil {
		t.Fatal(err)
	}

	sink := &testMsgSink{}
	logger := logr.New(sink)
	secrets := map[string]string{
		pmwebhook.EvictionPath:       secretE1,
		pmwebhook.SchedulingGatePath: secretM1,
	}

	// 1. With reloadInterval > 0, EnableReload and SetLogger are configured:
	server := newWebhookServer(webhook.Options{}, secrets, evictionFile, mutatingFile, 5*time.Second, 10*time.Minute, logger)

	if err := os.WriteFile(mutatingFile, []byte(secretM2), 0o600); err != nil {
		t.Fatal(err)
	}
	changed, err := server.Reload()
	if err != nil {
		t.Fatalf("Reload failed: %v", err)
	}
	if !changed {
		t.Fatal("expected changed=true when reload is enabled")
	}
	if len(sink.infos) == 0 || !strings.Contains(sink.infos[0], "reloaded webhook path secrets") {
		t.Fatalf("expected logger to receive reload info log, got: %v", sink.infos)
	}

	// 2. With reloadInterval == 0, reload is not enabled:
	serverNoReload := newWebhookServer(webhook.Options{}, secrets, evictionFile, mutatingFile, 0, 10*time.Minute, logger)
	changed, err = serverNoReload.Reload()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if changed {
		t.Fatal("expected changed=false when reload interval is 0")
	}
}
