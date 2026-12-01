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

package node

// The agent's node posture (C10 R4) across its startup and its probes.

import (
	"context"
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// postureFixture is a node whose containerd the test controls: its socket
// inode, its version and the CRI configuration it reports.
type postureFixture struct {
	t        *testing.T
	nd       *Node
	fc       *flakyNodeClient
	insp     *ContainerdReadinessInspector
	ino      uint64
	version  string
	verErr   error
	criCfg   string
	installs int
	removals int
	removeFn func() (bool, error)
	versions int // calls to containerd's version API
}

func newPostureFixture(t *testing.T) *postureFixture {
	t.Helper()
	f := &postureFixture{t: t, ino: 1, version: "v2.3.4", criCfg: criConfig("false")}
	nodeObj := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "test-node", Annotations: map[string]string{NodeAnnotationCRIUReady: "true"}}}
	f.fc = &flakyNodeClient{Client: fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(nodeObj).Build()}
	f.insp = fakeReadyInspector()
	f.insp.GetVersion = func(context.Context) (string, error) {
		f.versions++
		return f.version, f.verErr
	}
	f.insp.GetCRIConfig = func(context.Context) (string, error) { return f.criCfg, nil }
	f.nd = &Node{
		Client:          f.fc,
		NodeName:        "test-node",
		SocketPath:      "/run/containerd/containerd.sock",
		Inspector:       f.insp,
		statSocketFn:    func(string) (uint64, error) { return f.ino, nil },
		installBundleFn: func() (string, error) { f.installs++; return "4.2.1", nil },
		removeWrapperFn: func() (bool, error) {
			f.removals++
			if f.removeFn != nil {
				return f.removeFn()
			}
			return true, nil
		},
		execHostFn: func(context.Context, []string, string, ...string) (string, error) { return "Looks good.\n", nil },
	}
	return f
}

func (f *postureFixture) annotations() map[string]string {
	f.t.Helper()
	var n corev1.Node
	if err := f.fc.Client.Get(context.Background(), types.NamespacedName{Name: "test-node"}, &n); err != nil {
		f.t.Fatal(err)
	}
	return n.Annotations
}

func (f *postureFixture) requireGate(decided, safe bool, reason string) {
	f.t.Helper()
	d, s, r := f.nd.RestoreGate()
	if d != decided || s != safe || !strings.Contains(r, reason) || (reason == "" && r != "") {
		f.t.Fatalf("RestoreGate() = %v, %v, %q; want %v, %v, %q", d, s, r, decided, safe, reason)
	}
}

func (f *postureFixture) requireUnready(reason, remediation string) {
	f.t.Helper()
	if f.nd.IsReady() {
		f.t.Fatal("node is ready")
	}
	a := f.annotations()
	if a[NodeAnnotationCRIUReady] != "false" || !strings.Contains(a[NodeAnnotationCRIUReason], reason) ||
		!strings.Contains(a[NodeAnnotationCRIURemediation], remediation) {
		f.t.Fatalf("annotations = %v; want criu-ready=false, a reason with %q and a remediation with %q", a, reason, remediation)
	}
}

func (f *postureFixture) requireReady() {
	f.t.Helper()
	if !f.nd.IsReady() {
		f.t.Fatalf("node isn't ready: %v", f.annotations())
	}
	a := f.annotations()
	if a[NodeAnnotationCRIUReady] != "true" || a[NodeAnnotationCRIURemediation] != "" {
		f.t.Fatalf("annotations = %v; want criu-ready=true", a)
	}
}

// probeQuietly runs probes that must do nothing: no install, no removal, no
// question to containerd, no API call.
func (f *postureFixture) probeQuietly(n int) {
	f.t.Helper()
	installs, removals, versions := f.installs, f.removals, f.versions
	gets, patches := f.fc.getCalls.Load(), f.fc.patchCalls.Load()
	for i := 0; i < n; i++ {
		if _, err := f.nd.ProbeReadiness(context.Background()); err != nil {
			f.t.Fatalf("quiet probe %d: %v", i, err)
		}
	}
	if f.installs != installs || f.removals != removals || f.versions != versions ||
		f.fc.getCalls.Load() != gets || f.fc.patchCalls.Load() != patches {
		f.t.Fatalf("quiet probes did work: installs +%d, removals +%d, version calls +%d, gets +%d, patches +%d",
			f.installs-installs, f.removals-removals, f.versions-versions, f.fc.getCalls.Load()-gets, f.fc.patchCalls.Load()-patches)
	}
}

// A node whose containerd has a known unsafe restore path never gets CRIU on
// containerd's PATH: it's reported unready with why and how to fix it, stays
// so without work until containerd restarts, and then gets CRIU once a check
// finds no such path.
func TestBootstrap_UnsafeContainerdKeepsCRIUOff(t *testing.T) {
	for _, tc := range []struct {
		name        string
		version     string
		criCfg      string
		reason      string
		remediation string
	}{
		{name: "restore through CreateContainer always on", version: "v2.2.5",
			reason:      "containerd 2.2.5 has a known unsafe restore path (GHSA-p7v4-vr35-mj6f: restore through CreateContainer, which this version can't turn off)",
			remediation: RemediationContainerdVersion},
		{name: "always on in 2.3", version: "v2.3.3", reason: "containerd 2.3.3 has a known unsafe restore path", remediation: RemediationContainerdVersion},
		{name: "turned back on", version: "v2.3.4", criCfg: criConfig("true"),
			reason:      "containerd 2.3.4 runs with enable_experimental_restore_via_create = true, which turns on a known unsafe restore path",
			remediation: RemediationRestoreViaCreate},
		{name: "option not reported where it exists", version: "v2.2.7", criCfg: criConfig(""),
			reason:      "containerd 2.2.7 doesn't report enable_experimental_restore_via_create",
			remediation: RemediationCRIConfig},
		{name: "pre-release", version: "v2.2.7-rc.0", reason: "is a pre-release of 2.2.7", remediation: RemediationContainerdVersion},
		{name: "unrecognized version", version: "2.2", reason: "isn't one the agent recognizes", remediation: RemediationContainerdVersion},
		{name: "containerd 1.x", version: "v1.7.27", reason: "containerd 1.7.27 is older than 2.0", remediation: RemediationContainerdVersion},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPostureFixture(t)
			f.version = tc.version
			if tc.criCfg != "" {
				f.criCfg = tc.criCfg
			}
			err := f.nd.Bootstrap(context.Background())
			if !errors.Is(err, ErrUnsafeRestorePath) {
				t.Fatalf("Bootstrap error = %v, want ErrUnsafeRestorePath", err)
			}
			if f.installs != 0 {
				t.Fatalf("CRIU installed %d times on an unsafe node", f.installs)
			}
			if f.removals != 1 {
				t.Fatalf("removals = %d, want the agent's criu taken off containerd's PATH once", f.removals)
			}
			f.requireUnready(tc.reason, tc.remediation)
			f.requireGate(true, false, tc.reason)
			if f.nd.lastSocketInode != 1 {
				t.Fatalf("lastSocketInode = %d, want the verdict committed to inode 1", f.nd.lastSocketInode)
			}
			f.probeQuietly(3)

			// containerd restarts fixed.
			f.ino, f.version, f.criCfg = 2, "v2.3.4", criConfig("false")
			if ready, err := f.nd.ProbeReadiness(context.Background()); err != nil || !ready {
				t.Fatalf("probe after a fixed containerd restarted: ready=%v err=%v", ready, err)
			}
			if f.installs != 1 {
				t.Fatalf("installs = %d, want CRIU installed once containerd is safe", f.installs)
			}
			f.requireReady()
			f.requireGate(true, true, "")
		})
	}
}

// A check that can't tell (containerd unreachable) keeps CRIU off and the
// node unready, without committing the socket inode: the next probe runs
// Bootstrap again, and the node becomes ready once a check finds containerd
// safe.
func TestBootstrap_PostureCheckThatCantTellRetries(t *testing.T) {
	f := newPostureFixture(t)
	f.verErr = errors.New("connection refused")
	err := f.nd.Bootstrap(context.Background())
	if err == nil || errors.Is(err, ErrUnsafeRestorePath) {
		t.Fatalf("Bootstrap error = %v, want a can't-tell error", err)
	}
	if f.installs != 0 || f.removals != 1 {
		t.Fatalf("installs = %d, removals = %d; want no install and the wrapper taken off", f.installs, f.removals)
	}
	f.requireUnready("can't check containerd for a known unsafe restore path", RemediationPostureProbe)
	f.requireGate(false, false, "")
	if f.nd.lastSocketInode != 0 {
		t.Fatalf("lastSocketInode = %d, want it uncommitted", f.nd.lastSocketInode)
	}

	// Still unreachable on the same socket: Bootstrap again, still no CRIU,
	// and the Node, which already says so, isn't patched again.
	versions := f.versions
	gets, patches := f.fc.getCalls.Load(), f.fc.patchCalls.Load()
	if ready, err := f.nd.ProbeReadiness(context.Background()); ready || err == nil {
		t.Fatalf("probe: ready=%v err=%v; want unready with an error", ready, err)
	}
	if f.versions != versions+1 || f.installs != 0 {
		t.Fatalf("version calls +%d, installs %d; want Bootstrap retried without an install", f.versions-versions, f.installs)
	}
	if f.fc.getCalls.Load() != gets || f.fc.patchCalls.Load() != patches {
		t.Fatalf("probe that still can't tell: gets +%d, patches +%d; want no API call",
			f.fc.getCalls.Load()-gets, f.fc.patchCalls.Load()-patches)
	}
	// A different reason is written.
	f.verErr = errors.New("context deadline exceeded")
	if ready, err := f.nd.ProbeReadiness(context.Background()); ready || err == nil {
		t.Fatalf("probe: ready=%v err=%v; want unready with an error", ready, err)
	}
	f.requireUnready("context deadline exceeded", RemediationPostureProbe)

	f.verErr = nil
	if ready, err := f.nd.ProbeReadiness(context.Background()); err != nil || !ready {
		t.Fatalf("probe once containerd answers: ready=%v err=%v", ready, err)
	}
	if f.installs != 1 {
		t.Fatalf("installs = %d, want 1", f.installs)
	}
	f.requireReady()
	f.requireGate(true, true, "")
}

// A ready node checks containerd again when it restarts: one that comes back
// with a known unsafe restore path loses the agent's criu and the node is
// demoted, with no reinstall.
func TestReadyNode_ContainerdRestartsUnsafe(t *testing.T) {
	f := newPostureFixture(t)
	if err := f.nd.Bootstrap(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.requireReady()

	f.ino, f.version = 2, "v2.3.2"
	ready, err := f.nd.ProbeReadiness(context.Background())
	if ready || !errors.Is(err, ErrUnsafeRestorePath) {
		t.Fatalf("probe after containerd restarted as 2.3.2: ready=%v err=%v", ready, err)
	}
	if f.removals != 1 || f.installs != 1 {
		t.Fatalf("removals = %d, installs = %d; want the wrapper taken off and no reinstall", f.removals, f.installs)
	}
	f.requireUnready("containerd 2.3.2 has a known unsafe restore path", RemediationContainerdVersion)
	f.requireGate(true, false, "containerd 2.3.2")
	f.probeQuietly(3)
}

// A ready node whose containerd restarts safe stays ready, checked again in
// full, and quiet afterwards.
func TestReadyNode_ContainerdRestartsSafe(t *testing.T) {
	f := newPostureFixture(t)
	if err := f.nd.Bootstrap(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.ino = 2
	if ready, err := f.nd.ProbeReadiness(context.Background()); err != nil || !ready {
		t.Fatalf("probe after a safe restart: ready=%v err=%v", ready, err)
	}
	if f.installs != 2 || f.removals != 0 || f.nd.lastSocketInode != 2 {
		t.Fatalf("installs = %d, removals = %d, lastSocketInode = %d; want Bootstrap run again on inode 2",
			f.installs, f.removals, f.nd.lastSocketInode)
	}
	f.requireReady()
	f.probeQuietly(3)
}

// containerd's version and CRI configuration change only when it restarts:
// while its socket stays the same, a ready node doesn't ask it again.
func TestReadyNode_QuietWhileContainerdRuns(t *testing.T) {
	f := newPostureFixture(t)
	if err := f.nd.Bootstrap(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.requireReady()
	f.probeQuietly(5)
}

// The cheap retry after a transient readiness error checks containerd's
// restore paths before it can mark the node ready.
func TestRetryContainerdReadiness_ChecksPostureFirst(t *testing.T) {
	f := newPostureFixture(t)
	f.insp.ReadEnviron = func(int) ([]string, error) { return nil, errors.New("connection reset") }
	if err := f.nd.Bootstrap(context.Background()); err == nil {
		t.Fatal("want the transient readiness error")
	}
	if !f.nd.transientReadiness || f.installs != 1 {
		t.Fatalf("transientReadiness = %v, installs = %d; want the cheap retry armed after one install", f.nd.transientReadiness, f.installs)
	}

	f.insp.ReadEnviron = func(int) ([]string, error) { return []string{"PATH=/usr/local/sbin:/usr/bin"}, nil }
	f.criCfg = criConfig("true")
	ready, err := f.nd.ProbeReadiness(context.Background())
	if ready || !errors.Is(err, ErrUnsafeRestorePath) {
		t.Fatalf("cheap retry: ready=%v err=%v", ready, err)
	}
	if f.removals != 1 || f.installs != 1 || f.nd.transientReadiness || f.nd.lastSocketInode != 1 {
		t.Fatalf("removals = %d, installs = %d, transientReadiness = %v, lastSocketInode = %d",
			f.removals, f.installs, f.nd.transientReadiness, f.nd.lastSocketInode)
	}
	f.requireUnready("enable_experimental_restore_via_create = true", "remove enable_experimental_restore_via_create")
	f.probeQuietly(3)
}

// The cheap retry stops at a posture check that can't tell: it doesn't go on
// to the readiness check, so it can't mark the node ready.
func TestRetryContainerdReadiness_PostureCheckThatCantTell(t *testing.T) {
	f := newPostureFixture(t)
	f.insp.ReadEnviron = func(int) ([]string, error) { return nil, errors.New("connection reset") }
	if err := f.nd.Bootstrap(context.Background()); err == nil {
		t.Fatal("want the transient readiness error")
	}
	if !f.nd.transientReadiness {
		t.Fatal("want the cheap retry armed")
	}
	environs := 0
	f.insp.ReadEnviron = func(int) ([]string, error) {
		environs++
		return []string{"PATH=/usr/local/sbin:/usr/bin"}, nil
	}
	f.verErr = errors.New("connection refused")
	ready, err := f.nd.ProbeReadiness(context.Background())
	if ready || err == nil || errors.Is(err, ErrUnsafeRestorePath) {
		t.Fatalf("cheap retry: ready=%v err=%v; want unready with a can't-tell error", ready, err)
	}
	if environs != 0 || f.nd.IsReady() || !f.nd.transientReadiness {
		t.Fatalf("readiness checks %d, ready %v, transientReadiness %v; want no readiness check and the retry still armed",
			environs, f.nd.IsReady(), f.nd.transientReadiness)
	}
	if f.annotations()[NodeAnnotationCRIUReady] != "false" {
		t.Fatalf("annotations = %v; want criu-ready=false", f.annotations())
	}

	// containerd answers again: the retry goes on and the node is ready.
	f.verErr = nil
	if ready, err := f.nd.ProbeReadiness(context.Background()); err != nil || !ready {
		t.Fatalf("cheap retry once containerd answers: ready=%v err=%v", ready, err)
	}
	f.requireReady()
}

// The gate opens only once CRIU is back on containerd's PATH: a work order
// let through before would have containerd look for a CRIU that isn't there
// yet, and cache the miss (#130). An install that fails keeps it closed.
func TestBootstrap_GateOpensAfterInstall(t *testing.T) {
	f := newPostureFixture(t)
	f.verErr = errors.New("connection refused")
	if err := f.nd.Bootstrap(context.Background()); err == nil {
		t.Fatal("want a can't-tell error")
	}
	f.requireGate(false, false, "")

	f.verErr = nil
	f.nd.installBundleFn = func() (string, error) {
		f.installs++
		return "", errors.New("no space left on device")
	}
	if ready, err := f.nd.ProbeReadiness(context.Background()); ready || err == nil {
		t.Fatalf("probe with a failing install: ready=%v err=%v", ready, err)
	}
	f.requireGate(false, false, "")

	var openDuringInstall bool
	f.nd.installBundleFn = func() (string, error) {
		f.installs++
		openDuringInstall, _, _ = f.nd.RestoreGate()
		return "4.2.1", nil
	}
	f.ino = 2 // containerd restarted
	if ready, err := f.nd.ProbeReadiness(context.Background()); err != nil || !ready {
		t.Fatalf("probe: ready=%v err=%v", ready, err)
	}
	if openDuringInstall {
		t.Fatal("the gate was open while CRIU was being installed")
	}
	f.requireGate(true, true, "")
}

// When a criu stays where containerd finds it, the node's reason says so.
func TestBootstrap_ReasonNamesACRIUThatStays(t *testing.T) {
	for name, tc := range map[string]struct {
		remove func() (bool, error)
		note   string
	}{
		"the node's own criu": {
			remove: func() (bool, error) { return false, &foreignCRIUError{path: "/usr/local/sbin/criu"} },
			note:   "; /usr/local/sbin/criu, which the agent didn't install, stays on containerd's PATH",
		},
		"removing the agent's failed": {
			remove: func() (bool, error) { return false, errors.New("read-only file system") },
			note:   "; taking the agent's criu wrapper off containerd's PATH failed: read-only file system",
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newPostureFixture(t)
			f.version, f.removeFn = "v2.2.6", tc.remove
			if err := f.nd.Bootstrap(context.Background()); !errors.Is(err, ErrUnsafeRestorePath) {
				t.Fatalf("Bootstrap error = %v", err)
			}
			if got := f.annotations()[NodeAnnotationCRIUReason]; !strings.HasSuffix(got, tc.note) {
				t.Fatalf("criu-reason = %q, want it to end in %q", got, tc.note)
			}
		})
	}
}

// Before the agent has checked containerd, nothing may run.
func TestRestoreGate_UndecidedAtStart(t *testing.T) {
	if decided, safe, reason := (&Node{}).RestoreGate(); decided || safe || reason != "" {
		t.Fatalf("RestoreGate() = %v, %v, %q; want undecided", decided, safe, reason)
	}
}

// A ready node with no socket inode on record (it couldn't be read when
// Bootstrap ran, or containerd restarted while the verdict was written)
// still notices containerd's restarts: the first socket it can read counts
// as a change, and is checked.
func TestReadyNode_WithoutASocketInodeStillNoticesRestarts(t *testing.T) {
	f := newPostureFixture(t)
	f.ino = 0
	if err := f.nd.Bootstrap(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !f.nd.IsReady() || f.nd.lastSocketInode != 0 {
		t.Fatalf("ready = %v, lastSocketInode = %d; want ready without an inode", f.nd.IsReady(), f.nd.lastSocketInode)
	}

	f.ino, f.version = 2, "v2.3.2" // containerd restarted with an unsafe version
	if ready, err := f.nd.ProbeReadiness(context.Background()); ready || !errors.Is(err, ErrUnsafeRestorePath) {
		t.Fatalf("probe after the restart: ready=%v err=%v", ready, err)
	}
	if f.removals != 1 {
		t.Fatalf("removals = %d, want the wrapper taken off", f.removals)
	}
	f.requireUnready("containerd 2.3.2 has a known unsafe restore path", RemediationContainerdVersion)
	f.requireGate(true, false, "containerd 2.3.2")
	f.probeQuietly(3)
}

// A ready node whose containerd restarts and can't be checked is demoted,
// with the gate closed until a check gets an answer.
func TestReadyNode_ContainerdRestartsAndCantBeChecked(t *testing.T) {
	f := newPostureFixture(t)
	if err := f.nd.Bootstrap(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.requireGate(true, true, "")
	f.ino, f.verErr = 2, errors.New("connection refused")
	if ready, err := f.nd.ProbeReadiness(context.Background()); ready || err == nil {
		t.Fatalf("probe: ready=%v err=%v; want unready with an error", ready, err)
	}
	f.requireUnready("can't check containerd for a known unsafe restore path", RemediationPostureProbe)
	f.requireGate(false, false, "")
	if f.removals != 1 {
		t.Fatalf("removals = %d, want the wrapper taken off", f.removals)
	}
}

// When writing the verdict on a restarted containerd fails, the next probe
// writes it without asking containerd again.
func TestReadyNode_WritesAPendingVerdictWithoutCheckingAgain(t *testing.T) {
	f := newPostureFixture(t)
	if err := f.nd.Bootstrap(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.fc.failPatch = f.fc.patchCalls.Load() + 1
	f.ino, f.version = 2, "v2.3.2"
	if _, err := f.nd.ProbeReadiness(context.Background()); err == nil {
		t.Fatal("want the failed write's error")
	}
	f.requireGate(true, false, "containerd 2.3.2")
	versions := f.versions
	if ready, err := f.nd.ProbeReadiness(context.Background()); ready || err != nil {
		t.Fatalf("probe that writes the pending verdict: ready=%v err=%v", ready, err)
	}
	if f.versions != versions {
		t.Fatalf("version calls +%d; want the pending verdict written as it was", f.versions-versions)
	}
	f.requireUnready("containerd 2.3.2 has a known unsafe restore path", RemediationContainerdVersion)
}

// A failed removal of the agent's own wrapper from an unsafe containerd's
// PATH is tried again on the next probe, without patching the Node again,
// and the node's reason drops the failure once it works.
func TestBootstrap_RetriesAFailedWrapperRemoval(t *testing.T) {
	f := newPostureFixture(t)
	f.version = "v2.2.6"
	failures := 2
	f.removeFn = func() (bool, error) {
		if failures > 0 {
			failures--
			return false, errors.New("device or resource busy")
		}
		return true, nil
	}
	if err := f.nd.Bootstrap(context.Background()); !errors.Is(err, ErrUnsafeRestorePath) {
		t.Fatalf("Bootstrap error = %v", err)
	}
	f.requireUnready("taking the agent's criu wrapper off containerd's PATH failed: device or resource busy", RemediationContainerdVersion)

	patches := f.fc.patchCalls.Load()
	if _, err := f.nd.ProbeReadiness(context.Background()); !errors.Is(err, ErrUnsafeRestorePath) {
		t.Fatalf("probe: %v", err)
	}
	if f.removals != 2 || f.fc.patchCalls.Load() != patches {
		t.Fatalf("removals = %d, patches +%d; want the removal tried again and no new patch", f.removals, f.fc.patchCalls.Load()-patches)
	}
	if _, err := f.nd.ProbeReadiness(context.Background()); !errors.Is(err, ErrUnsafeRestorePath) {
		t.Fatalf("probe: %v", err)
	}
	if got := f.annotations()[NodeAnnotationCRIUReason]; f.removals != 3 || strings.Contains(got, "failed") {
		t.Fatalf("removals = %d, criu-reason = %q; want the removal done and the failure gone from the reason", f.removals, got)
	}
	f.probeQuietly(3)
}

type fakeContainerdClient struct{ fakeVersionClient }

func (fakeContainerdClient) Conn() any { return nil }

// The production inspector asks the node's containerd client both questions.
func TestAskContainerd(t *testing.T) {
	insp := askContainerd(&ContainerdReadinessInspector{}, &fakeContainerdClient{fakeVersionClient{version: "v2.3.4"}})
	if v, err := insp.GetVersion(context.Background()); err != nil || v != "v2.3.4" {
		t.Fatalf("GetVersion = %q, %v; want the client's version", v, err)
	}
	if _, err := insp.GetCRIConfig(context.Background()); err == nil || !strings.Contains(err.Error(), "not gRPC") {
		t.Fatalf("GetCRIConfig err = %v; want it to use the client's connection", err)
	}
}
