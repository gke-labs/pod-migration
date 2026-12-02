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
	"testing"
	"time"
)

func TestIsRequestTar(t *testing.T) {
	started := time.Date(2026, 11, 30, 22, 14, 9, 500_000_000, time.UTC)
	req := checkpointRequest{Namespace: "default", Pod: "web-0", Container: "app", Started: started}
	cases := []struct {
		name string
		want bool
	}{
		{"checkpoint-web-0_default-app-2026-11-30T22:14:09Z.tar", true},
		{"checkpoint-web-0_default-app-2026-11-30T22:14:19Z.tar", true},      // 9.5 s later
		{"checkpoint-web-0_default-app-2026-11-30T22:14:00Z.tar", true},      // 9.5 s earlier
		{"checkpoint-web-0_default-app-2026-11-30T23:14:09+01:00.tar", true}, // same time, another zone
		{"checkpoint-web-0_default-app-2026-11-30T22:14:21Z.tar", false},     // another request
		{"checkpoint-web-0_default-app-2026-11-30T22:13:59Z.tar", false},
		{"checkpoint-web-0_default-app-sidecar-2026-11-30T22:14:09Z.tar", false},
		{"checkpoint-web-0_prod-app-2026-11-30T22:14:09Z.tar", false},
		{"checkpoint-web-1_default-app-2026-11-30T22:14:09Z.tar", false},
		{"checkpoint-web-0_default-app-2026-11-30T22:14:09Z.tar.part", false},
		{"checkpoint-web-0_default-app-2026-11-30T22:14:09Z", false},
		{"web-0_default-app-2026-11-30T22:14:09Z.tar", false},
	}
	for _, tc := range cases {
		if got := isRequestTar(tc.name, req); got != tc.want {
			t.Errorf("isRequestTar(%q) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// sweepFixture is a node with a records directory and a kubelet checkpoints
// directory.
type sweepFixture struct {
	node           *Node
	reqDir, tarDir string
}

func newSweepFixture(t *testing.T) *sweepFixture {
	t.Helper()
	reqDir, tarDir := t.TempDir(), t.TempDir()
	return &sweepFixture{
		node:   &Node{CheckpointRequestsDir: reqDir, Kubelet: &kubeletCheckpoint{CheckpointDir: tarDir}},
		reqDir: reqDir,
		tarDir: tarDir,
	}
}

// record writes a record of a request for default/web-0/app.
func (f *sweepFixture) record(t *testing.T, started time.Time) string {
	t.Helper()
	p, err := writeCheckpointRequest(f.reqDir, checkpointRequest{Namespace: "default", Pod: "web-0", Container: "app", Started: started})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// tar writes a file named name into the checkpoints directory, last modified
// at mtime.
func (f *sweepFixture) tar(t *testing.T, name string, mtime time.Time) string {
	t.Helper()
	p := filepath.Join(f.tarDir, name)
	if err := os.WriteFile(p, []byte("tar"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(p, mtime, mtime); err != nil {
		t.Fatal(err)
	}
	return p
}

func (f *sweepFixture) sweep(t *testing.T) {
	t.Helper()
	if err := f.node.SweepCheckpointTars(context.Background()); err != nil {
		t.Fatalf("SweepCheckpointTars: %v", err)
	}
}

// kubeletTarName is the name the kubelet gives a checkpoint tar.
func kubeletTarName(pod, ns, container string, at time.Time) string {
	return "checkpoint-" + pod + "_" + ns + "-" + container + "-" + at.Format(time.RFC3339) + ".tar"
}

func exists(t *testing.T, p string) bool {
	t.Helper()
	_, err := os.Lstat(p)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	return err == nil
}

func TestSweepCheckpointTars(t *testing.T) {
	now := time.Now()

	t.Run("removes the tar a timed-out request left, then the record", func(t *testing.T) {
		f := newSweepFixture(t)
		started := now.Add(-10 * time.Minute)
		rec := f.record(t, started)
		tarPath := f.tar(t, kubeletTarName("web-0", "default", "app", started), now.Add(-5*time.Minute))
		f.sweep(t)
		if exists(t, tarPath) {
			t.Error("the tar the request left is still there")
		}
		if exists(t, rec) {
			t.Error("the record is still there after its tar was removed")
		}
	})

	t.Run("leaves tars that aren't the request's", func(t *testing.T) {
		f := newSweepFixture(t)
		started := now.Add(-10 * time.Minute)
		rec := f.record(t, started)
		old := now.Add(-5 * time.Minute)
		others := []string{
			f.tar(t, kubeletTarName("web-0", "default", "app-sidecar", started), old),
			f.tar(t, kubeletTarName("web-1", "default", "app", started), old),
			f.tar(t, kubeletTarName("web-0", "prod", "app", started), old),
			f.tar(t, kubeletTarName("web-0", "default", "app", started.Add(5*time.Minute)), old), // a later request
			f.tar(t, "backup-web-0.tar", old),                                                    // another tool's file
		}
		dirLikeATar := filepath.Join(f.tarDir, kubeletTarName("web-0", "default", "app", started))
		if err := os.Mkdir(dirLikeATar, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(dirLikeATar, old, old); err != nil {
			t.Fatal(err)
		}
		f.sweep(t)
		for _, p := range append(others, dirLikeATar) {
			if !exists(t, p) {
				t.Errorf("removed %s, which isn't the request's tar", filepath.Base(p))
			}
		}
		if !exists(t, rec) {
			t.Error("dropped the record before its tar appeared and before it expired")
		}
	})

	t.Run("waits while the request may still be running", func(t *testing.T) {
		f := newSweepFixture(t)
		started := now.Add(-30 * time.Second)
		rec := f.record(t, started)
		tarPath := f.tar(t, kubeletTarName("web-0", "default", "app", started), now.Add(-2*time.Minute))
		f.sweep(t)
		if !exists(t, tarPath) || !exists(t, rec) {
			t.Error("acted on a request younger than the kubelet checkpoint timeout")
		}
	})

	t.Run("waits for a tar still being written", func(t *testing.T) {
		f := newSweepFixture(t)
		started := now.Add(-10 * time.Minute)
		rec := f.record(t, started)
		tarPath := f.tar(t, kubeletTarName("web-0", "default", "app", started), now)
		f.sweep(t)
		if !exists(t, tarPath) || !exists(t, rec) {
			t.Fatal("removed a tar modified less than a minute ago")
		}
		settled := now.Add(-2 * time.Minute)
		if err := os.Chtimes(tarPath, settled, settled); err != nil {
			t.Fatal(err)
		}
		f.sweep(t)
		if exists(t, tarPath) || exists(t, rec) {
			t.Error("kept the tar, or its record, after the tar stopped changing")
		}
	})

	t.Run("drops a record whose tar never appeared once it expires", func(t *testing.T) {
		f := newSweepFixture(t)
		expired := f.record(t, now.Add(-2*time.Hour))
		recent := f.record(t, now.Add(-30*time.Minute))
		f.sweep(t)
		if exists(t, expired) {
			t.Error("kept a record older than an hour")
		}
		if !exists(t, recent) {
			t.Error("dropped a record younger than an hour")
		}
	})

	t.Run("keeps an expired record while its tar is still being written", func(t *testing.T) {
		f := newSweepFixture(t)
		started := now.Add(-2 * time.Hour)
		rec := f.record(t, started)
		tarPath := f.tar(t, kubeletTarName("web-0", "default", "app", started), now)
		f.sweep(t)
		if !exists(t, rec) || !exists(t, tarPath) {
			t.Error("dropped the record, or the tar, while the tar was still changing")
		}
	})

	t.Run("drops an unreadable record once it is old", func(t *testing.T) {
		f := newSweepFixture(t)
		oldBroken := filepath.Join(f.reqDir, "request-old.json")
		newBroken := filepath.Join(f.reqDir, "request-new.json")
		for _, p := range []string{oldBroken, newBroken} {
			if err := os.WriteFile(p, []byte("{"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		notAFile := filepath.Join(f.reqDir, "request-dir.json")
		if err := os.Mkdir(notAFile, 0o700); err != nil {
			t.Fatal(err)
		}
		for _, p := range []string{oldBroken, notAFile} {
			if err := os.Chtimes(p, now.Add(-2*time.Hour), now.Add(-2*time.Hour)); err != nil {
				t.Fatal(err)
			}
		}
		f.sweep(t)
		if exists(t, oldBroken) {
			t.Error("kept an unreadable record older than an hour")
		}
		if !exists(t, newBroken) {
			t.Error("dropped an unreadable record younger than an hour")
		}
		if !exists(t, notAFile) {
			t.Error("removed something in the records directory that isn't a record file")
		}
	})

	t.Run("leaves a tar handed to the pipeline", func(t *testing.T) {
		f := newSweepFixture(t)
		started := now.Add(-10 * time.Minute)
		f.record(t, started)
		// A quick retry's tar, stamped within the skew of the older record.
		tarPath := f.tar(t, kubeletTarName("web-0", "default", "app", started.Add(5*time.Second)), now.Add(-5*time.Minute))
		f.node.markCheckpointTarInUse(tarPath)
		f.sweep(t)
		if !exists(t, tarPath) {
			t.Fatal("removed a tar the pipeline is still using")
		}
		if err := os.Remove(tarPath); err != nil { // the pipeline is done with it
			t.Fatal(err)
		}
		f.sweep(t)
		if n := len(f.node.checkpointTarsInUse); n != 0 {
			t.Errorf("still tracks %d tars in use after they were removed, want 0", n)
		}
	})

	t.Run("treats a tar modified in the future as written", func(t *testing.T) {
		f := newSweepFixture(t)
		started := now.Add(-10 * time.Minute)
		rec := f.record(t, started)
		tarPath := f.tar(t, kubeletTarName("web-0", "default", "app", started), now.Add(time.Hour))
		f.sweep(t)
		if exists(t, tarPath) || exists(t, rec) {
			t.Error("kept a tar, or its record, because the tar's time is ahead of the clock")
		}
	})

	t.Run("stops retrying a tar it can't remove once the record expires", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root can remove files from a read-only directory")
		}
		f := newSweepFixture(t)
		started := now.Add(-2 * time.Hour)
		rec := f.record(t, started)
		tarPath := f.tar(t, kubeletTarName("web-0", "default", "app", started), now.Add(-5*time.Minute))
		if err := os.Chmod(f.tarDir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(f.tarDir, 0o700) })
		f.sweep(t)
		if !exists(t, tarPath) {
			t.Fatal("removed a tar from a read-only directory; the test needs the removal to fail")
		}
		if exists(t, rec) {
			t.Error("kept, past an hour, the record of a tar it can't remove")
		}
	})

	t.Run("does nothing without records", func(t *testing.T) {
		f := newSweepFixture(t)
		started := now.Add(-10 * time.Minute)
		tarPath := f.tar(t, kubeletTarName("web-0", "default", "app", started), now.Add(-5*time.Minute))
		f.sweep(t) // empty records directory
		f.node.CheckpointRequestsDir = filepath.Join(f.reqDir, "missing")
		f.sweep(t)
		f.node.CheckpointRequestsDir = "" // records off
		f.sweep(t)
		if !exists(t, tarPath) {
			t.Error("removed a tar no record asked for")
		}
	})
}

// RunProbeLoop's periodic sweep removes tars that timed-out requests left.
func TestRunProbeLoopSweepsCheckpointTars(t *testing.T) {
	f := newSweepFixture(t)
	f.node.SweepInterval = 10 * time.Millisecond
	started := time.Now().Add(-10 * time.Minute)
	f.record(t, started)
	tarPath := f.tar(t, kubeletTarName("web-0", "default", "app", started), time.Now().Add(-5*time.Minute))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		f.node.RunProbeLoop(ctx, time.Hour) // no readiness probe within the test
		close(done)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for exists(t, tarPath) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	if exists(t, tarPath) {
		t.Fatal("the periodic sweep left the tar a timed-out request left")
	}
}

// NewNode turns the records on, and removes tars only from the kubelet's
// checkpoints directory, which the agent's DaemonSet mounts.
func TestNewNodeDefaults(t *testing.T) {
	r := newRestorer(nil)
	n := newNode(nil, "node-a", r, NewDefaultContainerdInspector(r.execHost))
	if n.CheckpointRequestsDir != "/var/lib/pod-migrate/checkpoint-requests" {
		t.Errorf("CheckpointRequestsDir = %q, want /var/lib/pod-migrate/checkpoint-requests", n.CheckpointRequestsDir)
	}
	if got := n.Kubelet.checkpointDir(); got != "/var/lib/kubelet/checkpoints" {
		t.Errorf("checkpoint directory = %q, want /var/lib/kubelet/checkpoints", got)
	}
}
