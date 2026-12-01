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

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	containerd "github.com/containerd/containerd/v2/client"
	"google.golang.org/grpc"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

func TestParseContainerdVersion(t *testing.T) {
	v := func(major, minor, patch int, pre bool) containerdVersion {
		return containerdVersion{major: major, minor: minor, patch: patch, preRelease: pre}
	}
	for _, tc := range []struct {
		in   string
		want containerdVersion
	}{
		{"v2.2.7", v(2, 2, 7, false)},
		{"2.2.7", v(2, 2, 7, false)},
		{"containerd://2.2.7", v(2, 2, 7, false)},
		{" v2.3.4\n", v(2, 3, 4, false)},
		{"2.2.7+gke.1", v(2, 2, 7, false)},
		{"2.2.7-gke.0", v(2, 2, 7, false)},
		{"2.2.10", v(2, 2, 10, false)},
		{"1.7.24-0ubuntu1~24.04.2", v(1, 7, 24, false)},
		{"2.2.6-12-gabcdef0", v(2, 2, 6, false)},
		{"2.2.7-rc.0", v(2, 2, 7, true)},
		{"v2.3.0-beta.2-12-gabcdef0", v(2, 3, 0, true)},
		{"2.2.7~rc1", v(2, 2, 7, true)},
		{"2.4.0-alpha.1", v(2, 4, 0, true)},
		{"2.3.0-dev", v(2, 3, 0, true)},
		{"2.4.0-snapshot", v(2, 4, 0, true)},
		{"2.4.1-test.1", v(2, 4, 1, true)},
		{"2.5.0-nightly.20261201", v(2, 5, 0, true)},
		{"2.3.4+unknown", v(2, 3, 4, true)},
	} {
		got, err := parseContainerdVersion(tc.in)
		if err != nil || got != tc.want {
			t.Errorf("parseContainerdVersion(%q) = %+v, %v; want %+v", tc.in, got, err, tc.want)
		}
	}
	for _, in := range []string{"", "2.2", "garbage", "2.-1.0", "v2.x.7", "99999999999999999999.0.0", "-2.2.7"} {
		if got, err := parseContainerdVersion(in); err == nil {
			t.Errorf("parseContainerdVersion(%q) = %+v, want an error", in, got)
		}
	}
}

// The advisory's ranges, at every boundary (C10 R4): restore through
// CreateContainer is on, with no off switch, in >=2.1.0 <2.2.7 and
// >=2.3.0 <2.3.4. A version the agent can't place is refused too.
func TestVersionPosture(t *testing.T) {
	for _, tc := range []struct {
		version string
		safe    bool
		reason  string // a substring of the reason, when not safe
	}{
		{"v2.0.0", true, ""},
		{"2.0.14", true, ""},
		{"2.1.0", false, "containerd 2.1.0 has a known unsafe restore path (GHSA-p7v4-vr35-mj6f: restore through CreateContainer, which this version can't turn off)"},
		{"2.1.9", false, "containerd 2.1.9 has a known unsafe restore path"},
		{"2.2.0", false, "containerd 2.2.0 has a known unsafe restore path"},
		{"2.2.6", false, "containerd 2.2.6 has a known unsafe restore path"},
		{"2.2.6+gke.1", false, "containerd 2.2.6 has a known unsafe restore path"},
		{"2.2.7-rc.0", false, "is a pre-release of 2.2.7"},
		{"2.2.7", true, ""},
		{"v2.2.7", true, ""},
		{"containerd://2.2.7", true, ""},
		{"2.2.7+gke.1", true, ""},
		{"2.2.10", true, ""},
		{"2.3.0", false, "containerd 2.3.0 has a known unsafe restore path"},
		{"2.3.0-beta.1", false, "is a pre-release of 2.3.0"},
		{"2.3.3", false, "containerd 2.3.3 has a known unsafe restore path"},
		{"2.3.4-rc.1", false, "is a pre-release of 2.3.4"},
		{"2.3.4", true, ""},
		{"2.3.7", true, ""},
		{"2.4.0-rc.0", false, "is a pre-release of 2.4.0"},
		{"2.4.0-snapshot", false, "is a pre-release of 2.4.0"},
		{"2.3.4+unknown", false, "is a pre-release of 2.3.4"},
		{"2.4.0", true, ""},
		{"3.0.0", true, ""},
		{"1.7.27", false, "containerd 1.7.27 is older than 2.0"},
		{"2.-1.0", false, "isn't one the agent recognizes"},
		{"2.2", false, "isn't one the agent recognizes"},
		{"", false, "isn't one the agent recognizes"},
		{"garbage", false, "isn't one the agent recognizes, so it can't rule out a known unsafe restore path (GHSA-p7v4-vr35-mj6f)"},
	} {
		safe, reason, remediation := versionPosture(tc.version)
		if safe != tc.safe {
			t.Errorf("versionPosture(%q) safe = %v, want %v (reason %q)", tc.version, safe, tc.safe, reason)
			continue
		}
		if safe {
			if reason != "" || remediation != "" {
				t.Errorf("versionPosture(%q) = safe with reason %q, remediation %q", tc.version, reason, remediation)
			}
			continue
		}
		if !strings.Contains(reason, tc.reason) {
			t.Errorf("versionPosture(%q) reason = %q, want it to contain %q", tc.version, reason, tc.reason)
		}
		if remediation != RemediationContainerdVersion {
			t.Errorf("versionPosture(%q) remediation = %q, want %q", tc.version, remediation, RemediationContainerdVersion)
		}
	}
}

// criConfig is a CRI configuration the way containerd reports it through CRI
// Status: with enableExperimentalRestoreViaCreate set to on ("true" or
// "false"), or without it ("").
func criConfig(on string) string {
	if on == "" {
		return `{"enableCDI":true,"enableCRIU":true,"enableSelinux":false}`
	}
	return `{"enableCDI":true,"enableCRIU":true,"enableExperimentalRestoreViaCreate":` + on + `,"enableSelinux":false}`
}

// The option is read from the CRI configuration exactly as containerd
// writes it; anything else is an error.
func TestRestoreViaCreateInCRIConfig(t *testing.T) {
	for _, tc := range []struct {
		name, cfg   string
		on, present bool
		err         string
	}{
		{name: "off", cfg: criConfig("false"), present: true},
		{name: "on", cfg: criConfig("true"), on: true, present: true},
		{name: "not reported", cfg: criConfig("")},
		{name: "a string", cfg: `{"enableExperimentalRestoreViaCreate":"true"}`, present: true, err: "not a boolean"},
		{name: "null", cfg: `{"enableExperimentalRestoreViaCreate":null}`, present: true, err: "not a boolean"},
		{name: "nothing", cfg: " ", err: "containerd reported no CRI configuration"},
		{name: "not JSON", cfg: "enable_experimental_restore_via_create = true", err: "isn't a JSON object"},
		{name: "not an object", cfg: `["enableExperimentalRestoreViaCreate"]`, err: "isn't a JSON object"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			on, present, err := restoreViaCreateInCRIConfig(tc.cfg)
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) || on {
					t.Fatalf("got on=%v, %v; want an error containing %q", on, err, tc.err)
				}
				return
			}
			if err != nil || on != tc.on || present != tc.present {
				t.Fatalf("got on=%v present=%v err=%v; want on=%v present=%v", on, present, err, tc.on, tc.present)
			}
		})
	}
}

// The verdict on what containerd reports (C10 R4): its version first, then
// the option, which counts on any version that reports it and has to be
// reported by a release that has it.
func TestEvaluateRestorePosture(t *testing.T) {
	for _, tc := range []struct {
		version, cfg        string
		safe                bool
		reason, remediation string
	}{
		{"v2.3.4", criConfig("false"), true, "", ""},
		{"v2.2.7", criConfig("false"), true, "", ""},
		{"v2.3.4", criConfig("true"), false,
			"containerd 2.3.4 runs with enable_experimental_restore_via_create = true, which turns on a known unsafe restore path (GHSA-p7v4-vr35-mj6f: restore through CreateContainer)",
			RemediationRestoreViaCreate},
		{"v2.2.9+gke.2", criConfig("true"), false, "containerd 2.2.9 runs with enable_experimental_restore_via_create = true", RemediationRestoreViaCreate},
		{"v2.3.4", criConfig(""), false, "containerd 2.3.4 doesn't report enable_experimental_restore_via_create in its CRI configuration", RemediationCRIConfig},
		{"v2.2.7", criConfig(""), false, "containerd 2.2.7 doesn't report", RemediationCRIConfig},
		// Releases without the option have nothing to report.
		{"v2.0.14", criConfig(""), true, "", ""},
		{"v2.4.0", criConfig(""), true, "", ""},
		// A vendor build that carries the option is judged by it.
		{"v2.0.14", criConfig("true"), false, "containerd 2.0.14 runs with enable_experimental_restore_via_create = true", RemediationRestoreViaCreate},
		{"v2.4.1", criConfig("true"), false, "containerd 2.4.1 runs with enable_experimental_restore_via_create = true", RemediationRestoreViaCreate},
		{"v2.3.4", "", false, "can't read enable_experimental_restore_via_create from containerd 2.3.4's CRI configuration", RemediationCRIConfig},
		{"v2.0.14", "not json", false, "can't read enable_experimental_restore_via_create", RemediationCRIConfig},
		{"v2.3.4", `{"enableExperimentalRestoreViaCreate":1}`, false, "not a boolean", RemediationCRIConfig},
		// The version decides first.
		{"v2.3.3", criConfig("false"), false, "containerd 2.3.3 has a known unsafe restore path", RemediationContainerdVersion},
		{"v2.2.7-rc.0", criConfig("false"), false, "is a pre-release of 2.2.7", RemediationContainerdVersion},
	} {
		safe, reason, remediation := evaluateRestorePosture(tc.version, tc.cfg)
		if safe != tc.safe || !strings.Contains(reason, tc.reason) || remediation != tc.remediation || (tc.safe && reason != "") {
			t.Errorf("evaluateRestorePosture(%q, %q) = %v, %q, %q; want %v, %q, %q",
				tc.version, tc.cfg, safe, reason, remediation, tc.safe, tc.reason, tc.remediation)
		}
	}
}

func TestCheckRestorePosture(t *testing.T) {
	ctx := context.Background()
	base := func() *ContainerdReadinessInspector {
		insp := fakeReadyInspector()
		insp.GetVersion = func(context.Context) (string, error) { return "v2.3.4", nil }
		insp.GetCRIConfig = func(context.Context) (string, error) { return criConfig("false"), nil }
		return insp
	}

	if safe, reason, _, err := CheckRestorePosture(ctx, base()); err != nil || !safe {
		t.Fatalf("safe containerd: safe=%v reason=%q err=%v", safe, reason, err)
	}
	insp := base()
	insp.GetCRIConfig = func(context.Context) (string, error) { return criConfig("true"), nil }
	if safe, reason, remediation, err := CheckRestorePosture(ctx, insp); err != nil || safe ||
		!strings.Contains(reason, "runs with enable_experimental_restore_via_create = true") || remediation != RemediationRestoreViaCreate {
		t.Fatalf("option on: safe=%v reason=%q remediation=%q err=%v", safe, reason, remediation, err)
	}
	// A version with a known unsafe restore path decides without the CRI
	// configuration.
	insp = base()
	insp.GetVersion = func(context.Context) (string, error) { return "v2.3.3", nil }
	insp.GetCRIConfig = func(context.Context) (string, error) { return "", errors.New("connection refused") }
	if safe, reason, remediation, err := CheckRestorePosture(ctx, insp); err != nil || safe ||
		!strings.Contains(reason, "containerd 2.3.3 has a known unsafe restore path") || remediation != RemediationContainerdVersion {
		t.Fatalf("containerd 2.3.3: safe=%v reason=%q remediation=%q err=%v", safe, reason, remediation, err)
	}

	// Can't tell: an error, not a verdict.
	for name, breakIt := range map[string]func(*ContainerdReadinessInspector){
		"containerd version": func(i *ContainerdReadinessInspector) {
			i.GetVersion = func(context.Context) (string, error) { return "", errors.New("connection refused") }
		},
		"containerd CRI status": func(i *ContainerdReadinessInspector) {
			i.GetCRIConfig = func(context.Context) (string, error) { return "", errors.New("connection refused") }
		},
		"inspector GetVersion is nil":   func(i *ContainerdReadinessInspector) { i.GetVersion = nil },
		"inspector GetCRIConfig is nil": func(i *ContainerdReadinessInspector) { i.GetCRIConfig = nil },
	} {
		insp := base()
		breakIt(insp)
		if safe, _, _, err := CheckRestorePosture(ctx, insp); err == nil || safe || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: safe=%v err=%v; want an error naming it", name, safe, err)
		}
	}
	if _, _, _, err := CheckRestorePosture(ctx, nil); err == nil {
		t.Error("nil inspector: want an error")
	}
}

type fakeVersionClient struct {
	version string
	err     error
	ctx     context.Context
}

func (f *fakeVersionClient) Version(ctx context.Context) (containerd.Version, error) {
	f.ctx = ctx
	return containerd.Version{Version: f.version}, f.err
}

func TestContainerdClientVersion(t *testing.T) {
	c := &fakeVersionClient{version: "v2.3.4"}
	got, err := containerdClientVersion(c)(context.Background())
	if err != nil || got != "v2.3.4" {
		t.Fatalf("version = %q, %v", got, err)
	}
	if dl, ok := c.ctx.Deadline(); !ok || time.Until(dl) > containerdQueryTimeout {
		t.Fatalf("version call deadline = %v, %v; want one within %v", dl, ok, containerdQueryTimeout)
	}
	c.err = errors.New("connection refused")
	if _, err := containerdClientVersion(c)(context.Background()); err == nil {
		t.Fatal("want the version API's error")
	}
}

type fakeCRIStatus struct {
	resp *runtimeapi.StatusResponse
	err  error
	req  *runtimeapi.StatusRequest
	ctx  context.Context
}

func (f *fakeCRIStatus) Status(ctx context.Context, in *runtimeapi.StatusRequest, _ ...grpc.CallOption) (*runtimeapi.StatusResponse, error) {
	f.ctx, f.req = ctx, in
	return f.resp, f.err
}

type fakeConn struct{ conn any }

func (f fakeConn) Conn() any { return f.conn }

// The agent asks for the verbose CRI status, whose "config" is the CRI
// configuration containerd runs with (what crictl info shows).
func TestCRIStatusConfig(t *testing.T) {
	ctx := context.Background()
	f := &fakeCRIStatus{resp: &runtimeapi.StatusResponse{Info: map[string]string{"config": criConfig("false"), "golang": `"go1.24"`}}}
	got, err := criStatusConfig(ctx, f)
	if err != nil || got != criConfig("false") {
		t.Fatalf("config = %q, %v", got, err)
	}
	if !f.req.GetVerbose() {
		t.Fatal("want a verbose status: only that one carries the configuration")
	}
	if dl, ok := f.ctx.Deadline(); !ok || time.Until(dl) > containerdQueryTimeout {
		t.Fatalf("status call deadline = %v, %v; want one within %v", dl, ok, containerdQueryTimeout)
	}
	f.resp = &runtimeapi.StatusResponse{}
	if got, err := criStatusConfig(ctx, f); err != nil || got != "" {
		t.Fatalf("status without a configuration: %q, %v; want none, for the verdict to refuse", got, err)
	}
	f.err = errors.New("unavailable")
	if _, err := criStatusConfig(ctx, f); err == nil {
		t.Fatal("want the status call's error")
	}
	if _, err := containerdCRIConfig(fakeConn{conn: "ttrpc"})(ctx); err == nil || !strings.Contains(err.Error(), "not gRPC") {
		t.Fatalf("a client connection that isn't gRPC: err = %v", err)
	}
}

func writeRootFile(t *testing.T, root, p, content string) {
	t.Helper()
	writeFile(t, filepath.Join(root, p), content, 0o644)
}

// The agent takes off containerd's PATH only the criu wrapper it wrote
// there; a criu of the node's own stays.
func TestRemoveCRIUWrapper(t *testing.T) {
	t.Run("default layout", func(t *testing.T) {
		root := t.TempDir()
		writeRootFile(t, root, "/usr/local/sbin/criu", renderCRIUWrapper(defaultLayout.bundleDir))
		writeRootFile(t, root, "/var/lib/pod-migrate/criu-bundle/criu", renderCRIUWrapper(defaultLayout.bundleDir))
		removed, err := removeCRIUWrapper(root, defaultLayout)
		if err != nil || !removed {
			t.Fatalf("removed, err = %v, %v", removed, err)
		}
		if _, err := os.Lstat(filepath.Join(root, "usr/local/sbin/criu")); !os.IsNotExist(err) {
			t.Fatalf("wrapper still on containerd's PATH: %v", err)
		}
		if _, err := os.Stat(filepath.Join(root, "var/lib/pod-migrate/criu-bundle/criu")); err != nil {
			t.Fatalf("the bundle, which isn't on containerd's PATH, must stay: %v", err)
		}
		if removed, err := removeCRIUWrapper(root, defaultLayout); removed || err != nil {
			t.Fatalf("second removal: removed, err = %v, %v; want nothing to do", removed, err)
		}
	})

	t.Run("an earlier wrapper for the same bundle", func(t *testing.T) {
		root := t.TempDir()
		writeRootFile(t, root, "/usr/local/sbin/criu", "#!/bin/sh\nexec /var/lib/pod-migrate/criu-bundle/criu.bin \"$@\"\n")
		if removed, err := removeCRIUWrapper(root, defaultLayout); err != nil || !removed {
			t.Fatalf("removed, err = %v, %v", removed, err)
		}
	})

	t.Run("COS layout", func(t *testing.T) {
		root := t.TempDir()
		writeRootFile(t, root, "/home/kubernetes/bin/pod-migrate/usr-local/sbin/criu", renderCRIUWrapper(cosLayout.bundleDir))
		if removed, err := removeCRIUWrapper(root, cosLayout); err != nil || !removed {
			t.Fatalf("removed, err = %v, %v", removed, err)
		}
		if _, err := os.Lstat(filepath.Join(root, "home/kubernetes/bin/pod-migrate/usr-local/sbin/criu")); !os.IsNotExist(err) {
			t.Fatalf("wrapper still there: %v", err)
		}
	})

	t.Run("nothing installed", func(t *testing.T) {
		if removed, err := removeCRIUWrapper(t.TempDir(), defaultLayout); removed || err != nil {
			t.Fatalf("removed, err = %v, %v", removed, err)
		}
		root := t.TempDir()
		if err := os.MkdirAll(filepath.Join(root, "usr/local/sbin"), 0o755); err != nil {
			t.Fatal(err)
		}
		if removed, err := removeCRIUWrapper(root, defaultLayout); removed || err != nil {
			t.Fatalf("empty directory: removed, err = %v, %v", removed, err)
		}
	})

	for name, setup := range map[string]func(t *testing.T, root string){
		"the node's own criu binary": func(t *testing.T, root string) {
			writeRootFile(t, root, "/usr/local/sbin/criu", "\x7fELF\x02\x01\x01 a real criu")
		},
		"another script": func(t *testing.T, root string) {
			writeRootFile(t, root, "/usr/local/sbin/criu", "#!/bin/sh\nexec /opt/criu/bin/criu \"$@\"\n")
		},
		"a symlink": func(t *testing.T, root string) {
			writeRootFile(t, root, "/opt/criu/criu", renderCRIUWrapper(defaultLayout.bundleDir))
			if err := os.Symlink("/opt/criu/criu", filepath.Join(root, "usr/local/sbin/criu")); err != nil {
				t.Fatal(err)
			}
		},
		"a large file": func(t *testing.T, root string) {
			writeRootFile(t, root, "/usr/local/sbin/criu", renderCRIUWrapper(defaultLayout.bundleDir)+strings.Repeat("#", maxWrapperBytes))
		},
	} {
		t.Run(name+" stays", func(t *testing.T) {
			root := t.TempDir()
			if err := os.MkdirAll(filepath.Join(root, "usr/local/sbin"), 0o755); err != nil {
				t.Fatal(err)
			}
			setup(t, root)
			removed, err := removeCRIUWrapper(root, defaultLayout)
			var foreign *foreignCRIUError
			if removed || !errors.As(err, &foreign) || foreign.path != "/usr/local/sbin/criu" {
				t.Fatalf("removed, err = %v, %v; want a foreignCRIUError for /usr/local/sbin/criu", removed, err)
			}
			if _, err := os.Lstat(filepath.Join(root, "usr/local/sbin/criu")); err != nil {
				t.Fatalf("criu removed: %v", err)
			}
		})
	}
}

// A COS node whose layout was detected as the default (its /etc/os-release
// couldn't be read) still loses the COS wrapper an earlier start installed:
// the agent tries every layout, and a wrapper for any of their bundles is
// its own.
func TestRemoveCRIUWrappers_EveryLayout(t *testing.T) {
	t.Run("COS install, default layout detected", func(t *testing.T) {
		root := t.TempDir()
		cos := renderCRIUWrapper(cosLayout.bundleDir)
		// The COS wrapper, and the same script as seen at /usr/local/sbin
		// through COS's bind mount over /usr/local.
		writeRootFile(t, root, "/home/kubernetes/bin/pod-migrate/usr-local/sbin/criu", cos)
		writeRootFile(t, root, "/usr/local/sbin/criu", cos)
		if removed, err := removeCRIUWrappers(root, defaultLayout); err != nil || !removed {
			t.Fatalf("removed, err = %v, %v", removed, err)
		}
		for _, p := range []string{"usr/local/sbin/criu", "home/kubernetes/bin/pod-migrate/usr-local/sbin/criu"} {
			if _, err := os.Lstat(filepath.Join(root, p)); !os.IsNotExist(err) {
				t.Fatalf("%s still there: %v", p, err)
			}
		}
	})

	t.Run("a file where a directory should be means no wrapper there", func(t *testing.T) {
		root := t.TempDir()
		writeRootFile(t, root, "/home/kubernetes/bin/pod-migrate", "not a directory")
		writeRootFile(t, root, "/usr/local/sbin/criu", "\x7fELF a real criu")
		removed, err := removeCRIUWrappers(root, defaultLayout)
		var foreign *foreignCRIUError
		if removed || !errors.As(err, &foreign) || foreign.path != "/usr/local/sbin/criu" {
			t.Fatalf("removed, err = %v, %v; want only the foreignCRIUError for /usr/local/sbin/criu", removed, err)
		}
	})

	t.Run("a failed removal of the agent's wrapper wins over a criu it didn't write", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root can remove from a read-only directory")
		}
		root := t.TempDir()
		dir := filepath.Join(root, "home/kubernetes/bin/pod-migrate/usr-local/sbin")
		writeRootFile(t, root, "/home/kubernetes/bin/pod-migrate/usr-local/sbin/criu", renderCRIUWrapper(cosLayout.bundleDir))
		writeRootFile(t, root, "/usr/local/sbin/criu", "\x7fELF a real criu")
		if err := os.Chmod(dir, 0o555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
		removed, err := removeCRIUWrappers(root, defaultLayout)
		var foreign *foreignCRIUError
		if removed || err == nil || errors.As(err, &foreign) {
			t.Fatalf("removed, err = %v, %v; want the removal's error, so the caller tries again", removed, err)
		}
	})

	t.Run("a criu the agent didn't write is reported only at the detected layout's path", func(t *testing.T) {
		root := t.TempDir()
		writeRootFile(t, root, "/home/kubernetes/bin/pod-migrate/usr-local/sbin/criu", "\x7fELF a real criu")
		if removed, err := removeCRIUWrappers(root, defaultLayout); removed || err != nil {
			t.Fatalf("removed, err = %v, %v; want nothing reported for another layout's path", removed, err)
		}
		writeRootFile(t, root, "/usr/local/sbin/criu", "\x7fELF a real criu")
		removed, err := removeCRIUWrappers(root, defaultLayout)
		var foreign *foreignCRIUError
		if removed || !errors.As(err, &foreign) || foreign.path != "/usr/local/sbin/criu" {
			t.Fatalf("removed, err = %v, %v; want a foreignCRIUError for /usr/local/sbin/criu", removed, err)
		}
	})
}
