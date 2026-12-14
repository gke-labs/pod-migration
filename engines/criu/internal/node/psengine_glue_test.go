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
	"archive/tar"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/core/leases"
	"github.com/containerd/errdefs"
	"github.com/gke-labs/pod-migration/engines/criu/internal/psengine/contract"
	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/types"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

type fakeGlueTask struct {
	containerd.Task
	pid            uint32
	status         containerd.ProcessStatus
	statusErr      error
	pauseCalled    bool
	pauseErr       error
	resumeCalled   bool
	resumeErr      error
	resumeDeadline time.Time
}

func (t *fakeGlueTask) Pid() uint32 { return t.pid }

func (t *fakeGlueTask) Status(context.Context) (containerd.Status, error) {
	return containerd.Status{Status: t.status}, t.statusErr
}

func (t *fakeGlueTask) Pause(context.Context) error {
	t.pauseCalled = true
	return t.pauseErr
}

func (t *fakeGlueTask) Resume(ctx context.Context) error {
	t.resumeCalled = true
	if d, ok := ctx.Deadline(); ok {
		t.resumeDeadline = d
	}
	return t.resumeErr
}

func TestPSEngineFreezeContainer_PausesTaskAndIdempotent(t *testing.T) {
	ctx := context.Background()

	// 1. Task already paused: does not call Pause again (idempotent).
	taskPaused := &fakeGlueTask{pid: 1234, status: containerd.Paused}
	cPaused := &fakeContainer{
		id:   "c-paused",
		task: taskPaused,
	}
	var observedFreezeUID string
	nodePaused := &Node{
		Restorer: &restorer{
			findContainerFn: func(ctx context.Context, podNS, podName, podUID, containerName string) (*containerRef, error) {
				observedFreezeUID = podUID
				return &containerRef{ID: "c-paused", Pid: 1234}, nil
			},
			listContainersFn: func(ctx context.Context) ([]containerd.Container, error) {
				return []containerd.Container{cPaused}, nil
			},
		},
	}
	if err := nodePaused.PSEngineFreezeContainer(ctx, "ns", "pod", "pod-uid-42", "ctr"); err != nil {
		t.Fatalf("unexpected error on already paused task: %v", err)
	}
	if observedFreezeUID != "pod-uid-42" {
		t.Fatalf("expected podUID 'pod-uid-42', got %q", observedFreezeUID)
	}
	if taskPaused.pauseCalled {
		t.Fatal("pause must not be called when task is already paused")
	}

	// 2. Task running: calls Pause.
	taskRunning := &fakeGlueTask{pid: 5678, status: containerd.Running}
	cRunning := &fakeContainer{
		id:   "c-running",
		task: taskRunning,
	}
	nodeRunning := &Node{
		Restorer: &restorer{
			findContainerFn: func(ctx context.Context, podNS, podName, podUID, containerName string) (*containerRef, error) {
				return &containerRef{ID: "c-running", Pid: 5678}, nil
			},
			listContainersFn: func(ctx context.Context) ([]containerd.Container, error) {
				return []containerd.Container{cRunning}, nil
			},
		},
	}
	if err := nodeRunning.PSEngineFreezeContainer(ctx, "ns", "pod", "pod-uid-42", "ctr"); err != nil {
		t.Fatalf("unexpected error on running task: %v", err)
	}
	if !taskRunning.pauseCalled {
		t.Fatal("pause must be called when task is running")
	}
}

func TestPSEngineUnfreezeContainer_ContainerdUnreachableReturnsError(t *testing.T) {
	ctx := context.Background()

	// When containerd returns connection refused during findContainer, Unfreeze must return an error (not nil!).
	nodeUnreachable := &Node{
		Restorer: &restorer{
			findContainerFn: func(ctx context.Context, podNS, podName, podUID, containerName string) (*containerRef, error) {
				return nil, errors.New("containerd list: connection refused")
			},
		},
	}
	err := nodeUnreachable.PSEngineUnfreezeContainer(ctx, "ns", "pod", "pod-uid-42", "ctr")
	if err == nil {
		t.Fatal("expected error when containerd is unreachable, got nil")
	}
}

func TestPSEngineUnfreezeContainer_NotFoundReturnsNil(t *testing.T) {
	ctx := context.Background()

	// When container is genuinely not found, Unfreeze treats it as already gone and returns nil.
	nodeNotFound := &Node{
		Restorer: &restorer{
			findContainerFn: func(ctx context.Context, podNS, podName, podUID, containerName string) (*containerRef, error) {
				return nil, ErrContainerNotFound
			},
		},
	}
	if err := nodeNotFound.PSEngineUnfreezeContainer(ctx, "ns", "pod", "pod-uid-42", "ctr"); err != nil {
		t.Fatalf("expected nil when container not found, got: %v", err)
	}

	// Also when findContainer returns errdefs.ErrNotFound.
	nodeErrdefsNotFound := &Node{
		Restorer: &restorer{
			findContainerFn: func(ctx context.Context, podNS, podName, podUID, containerName string) (*containerRef, error) {
				return nil, errdefs.ErrNotFound
			},
		},
	}
	if err := nodeErrdefsNotFound.PSEngineUnfreezeContainer(ctx, "ns", "pod", "pod-uid-42", "ctr"); err != nil {
		t.Fatalf("expected nil when container is errdefs.ErrNotFound, got: %v", err)
	}
}

func TestPSEngineUnfreezeContainer_TaskStatusRunningOrStoppedReturnsNil(t *testing.T) {
	ctx := context.Background()

	// Running task does not need Resume.
	taskRunning := &fakeGlueTask{pid: 100, status: containerd.Running}
	cRunning := &fakeContainer{id: "c-run", task: taskRunning}
	nodeRunning := &Node{
		Restorer: &restorer{
			findContainerFn: func(ctx context.Context, podNS, podName, podUID, containerName string) (*containerRef, error) {
				return &containerRef{ID: "c-run", Pid: 100}, nil
			},
			listContainersFn: func(ctx context.Context) ([]containerd.Container, error) {
				return []containerd.Container{cRunning}, nil
			},
		},
	}
	if err := nodeRunning.PSEngineUnfreezeContainer(ctx, "ns", "pod", "pod-uid-42", "ctr"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if taskRunning.resumeCalled {
		t.Fatal("resume must not be called when task is already running")
	}

	// Stopped task does not need Resume.
	taskStopped := &fakeGlueTask{pid: 101, status: containerd.Stopped}
	cStopped := &fakeContainer{id: "c-stop", task: taskStopped}
	nodeStopped := &Node{
		Restorer: &restorer{
			findContainerFn: func(ctx context.Context, podNS, podName, podUID, containerName string) (*containerRef, error) {
				return &containerRef{ID: "c-stop", Pid: 101}, nil
			},
			listContainersFn: func(ctx context.Context) ([]containerd.Container, error) {
				return []containerd.Container{cStopped}, nil
			},
		},
	}
	if err := nodeStopped.PSEngineUnfreezeContainer(ctx, "ns", "pod", "pod-uid-42", "ctr"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if taskStopped.resumeCalled {
		t.Fatal("resume must not be called when task is stopped")
	}
}

func TestPSEngineUnfreezeContainer_PausedTaskResumesWithBoundedContext(t *testing.T) {
	// Cancel the caller's context beforehand to prove Resume uses a fresh bounded context,
	// not the cancelled caller context.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	taskPaused := &fakeGlueTask{pid: 200, status: containerd.Paused}
	cPaused := &fakeContainer{id: "c-paused", task: taskPaused}
	var observedUnfreezeUID string
	nodePaused := &Node{
		Restorer: &restorer{
			findContainerFn: func(ctx context.Context, podNS, podName, podUID, containerName string) (*containerRef, error) {
				if err := ctx.Err(); err != nil {
					t.Fatalf("findContainer called with error context: %v", err)
				}
				if dl, ok := ctx.Deadline(); !ok || dl.IsZero() {
					t.Fatal("findContainer must be called with a bounded context with a deadline")
				}
				observedUnfreezeUID = podUID
				return &containerRef{ID: "c-paused", Pid: 200}, nil
			},
			listContainersFn: func(ctx context.Context) ([]containerd.Container, error) {
				return []containerd.Container{cPaused}, nil
			},
		},
	}

	before := time.Now()
	if err := nodePaused.PSEngineUnfreezeContainer(canceledCtx, "ns", "pod", "pod-uid-42", "ctr"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if observedUnfreezeUID != "pod-uid-42" {
		t.Fatalf("expected podUID 'pod-uid-42', got %q", observedUnfreezeUID)
	}
	if !taskPaused.resumeCalled {
		t.Fatal("resume must be called when task is paused")
	}
	if taskPaused.resumeDeadline.IsZero() {
		t.Fatal("resume must use a context with deadline")
	}
	remaining := time.Until(taskPaused.resumeDeadline)
	if remaining <= 0 || remaining > 16*time.Second {
		t.Fatalf("expected ~15s timeout on resume context, got remaining %v (since %v)", remaining, before)
	}
}

func TestPSEngineUnfreezeContainer_TaskLookupErrors(t *testing.T) {
	ctx := context.Background()

	// Task lookup error that is errdefs.ErrNotFound returns nil (task already gone).
	cTaskNotFound := &fakeContainer{id: "c-tnf", taskErr: errdefs.ErrNotFound}
	nodeTaskNotFound := &Node{
		Restorer: &restorer{
			findContainerFn: func(ctx context.Context, podNS, podName, podUID, containerName string) (*containerRef, error) {
				return &containerRef{ID: "c-tnf", Pid: 300}, nil
			},
			listContainersFn: func(ctx context.Context) ([]containerd.Container, error) {
				return []containerd.Container{cTaskNotFound}, nil
			},
		},
	}
	if err := nodeTaskNotFound.PSEngineUnfreezeContainer(ctx, "ns", "pod", "pod-uid-42", "ctr"); err != nil {
		t.Fatalf("expected nil when task is ErrNotFound, got: %v", err)
	}

	// Task lookup error that is NOT not-found returns an error.
	cTaskErr := &fakeContainer{id: "c-terr", taskErr: errors.New("rpc error: connection reset")}
	nodeTaskErr := &Node{
		Restorer: &restorer{
			findContainerFn: func(ctx context.Context, podNS, podName, podUID, containerName string) (*containerRef, error) {
				return &containerRef{ID: "c-terr", Pid: 301}, nil
			},
			listContainersFn: func(ctx context.Context) ([]containerd.Container, error) {
				return []containerd.Container{cTaskErr}, nil
			},
		},
	}
	if err := nodeTaskErr.PSEngineUnfreezeContainer(ctx, "ns", "pod", "pod-uid-42", "ctr"); err == nil {
		t.Fatal("expected error on non-notfound task lookup error, got nil")
	}
}

func TestPSEngineRestore_PreservesArchiveRejectedError(t *testing.T) {
	ctx := context.Background()
	srcSpecBytes, err := json.Marshal(sampleSpec())
	if err != nil {
		t.Fatal(err)
	}
	for _, withNotes := range []bool{false, true} {
		name := "without notes"
		if withNotes {
			name = "with notes"
		}
		t.Run(name, func(t *testing.T) {
			tmpDir := t.TempDir()
			holderSpec := sampleTargetSpec()
			n := &Node{
				Restorer: &restorer{
					pmRootDir: tmpDir,
					findContainerFn: func(ctx context.Context, podNS, podName, podUID, containerName string) (*containerRef, error) {
						return &containerRef{
							ID:        "holder-1",
							SandboxID: "sb-1",
							Pid:       1234,
							Spec:      holderSpec,
							ImageName: "app:v1",
						}, nil
					},
					readProcCgroupFn: func(pid int) ([]byte, error) {
						return []byte("0::/kubepods.slice/kubepods-pod1.slice/cri-containerd-holder.scope\n"), nil
					},
					openPodNetnsFn: func(holderPid int) (*os.File, error) {
						return os.CreateTemp(t.TempDir(), "netns")
					},
					execNetnsFn: func(ctx context.Context, netns *os.File, name string, args ...string) (string, error) {
						if withNotes {
							return "", nil
						}
						return "not found", errors.New("not found")
					},
					runcDeleteFn:     func(ctx context.Context, cid string) error { return nil },
					unmountTreeFn:    func(dir string) error { return nil },
					removeSnapshotFn: func(ctx context.Context, k string) error { return nil },
					deleteLeaseFn:    func(ctx context.Context, lid string) error { return nil },
					prepareRootfsFn: func(ctx context.Context, imageName, key, bundleDir, rootfsDiffTar string, labels map[string]string) (string, error) {
						return "", fmt.Errorf("apply rootfs-diff: %w: rootfs-diff archive contains disallowed device entry", contract.ErrArchiveRejected)
					},
				},
			}
			_, _, err := n.PSEngineRestore(ctx, PSEngineRestoreInputs{
				SnapshotName:  "ps-1",
				PodNamespace:  "default",
				TargetPod:     "web-1",
				ContainerName: "app",
				SourcePodUID:  "src-uid",
				TargetPodUID:  "tgt-uid",
				CheckpointDir: filepath.Join(tmpDir, "chk"),
				SpecJSON:      srcSpecBytes,
				ImageName:     "app:v1",
			})
			if !errors.Is(err, contract.ErrArchiveRejected) {
				t.Fatalf("PSEngineRestore err = %v, want errors.Is(err, contract.ErrArchiveRejected)", err)
			}
			if withNotes && !strings.Contains(err.Error(), " | ") {
				t.Fatalf("expected notes separator in error when notes present, got: %v", err)
			}
		})
	}
}

// PSEngineRestore records the pod it restores into on the restore's containerd
// lease. PSEngineRestoredSnapshot reads that record back: it names the restore
// for that pod, by namespace and UID, and for no other, until PSEngineCleanup
// has removed the restore.
func TestPSEngineRestoredSnapshot_ReadsWhatRestoreRecords(t *testing.T) {
	ctx := context.Background()
	srcSpecBytes, err := json.Marshal(sampleSpec())
	if err != nil {
		t.Fatal(err)
	}
	tmpDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(tmpDir, "runc.conf"), []byte("file-validation buildid\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	holderSpec := sampleTargetSpec()
	r := newPrepareRootfsRestorer(tmpDir, nil, nil)
	r.criuConfDirPath = tmpDir
	r.findContainerFn = func(context.Context, string, string, string, string) (*containerRef, error) {
		return &containerRef{ID: "holder-1", SandboxID: "tgtsandbox222", Pid: 2222, Spec: holderSpec, ImageName: "app:v1"}, nil
	}
	r.readProcCgroupFn = func(int) ([]byte, error) {
		return []byte("0::/kubepods.slice/kubepods-pod1.slice/cri-containerd-holder.scope\n"), nil
	}
	r.openPodNetnsFn = func(int) (*os.File, error) { return os.CreateTemp(t.TempDir(), "netns") }
	r.execNetnsFn = func(context.Context, *os.File, string, ...string) (string, error) {
		return "not found", errors.New("not found")
	}
	// runc on the host: every call succeeds, and the restore writes its pid file.
	r.execHost = func(context.Context, []string, string, ...string) (string, error) { return "", nil }
	r.execRestoreFn = func(_ context.Context, _ []string, _ string, _ string, args ...string) (string, error) {
		for i := 0; i < len(args)-1; i++ {
			if args[i] == "--pid-file" {
				return "", os.WriteFile(args[i+1], []byte("5678\n"), 0o644)
			}
		}
		return "", errors.New("runc restore without --pid-file")
	}
	// The node's leases, as containerd keeps them.
	nodeLeases := map[string]leases.Lease{}
	var listErr error
	r.createLeaseFn = func(_ context.Context, id string, labels map[string]string) error {
		nodeLeases[id] = leases.Lease{ID: id, Labels: labels}
		return nil
	}
	r.deleteLeaseFn = func(_ context.Context, id string) error {
		delete(nodeLeases, id)
		return nil
	}
	r.listLeasesFn = func(ctx context.Context) ([]leases.Lease, error) {
		if _, bounded := ctx.Deadline(); !bounded {
			t.Error("the lease listing has no deadline")
		}
		var all []leases.Lease
		for _, l := range nodeLeases {
			all = append(all, l)
		}
		return all, listErr
	}
	n := &Node{Restorer: r}

	if _, _, err := n.PSEngineRestore(ctx, PSEngineRestoreInputs{
		SnapshotName:  "ps-web-0-deadbeef",
		PodNamespace:  "default",
		TargetPod:     "web-1",
		ContainerName: "app",
		SourcePodUID:  "src-uid",
		TargetPodUID:  "tgt-uid",
		CheckpointDir: filepath.Join(tmpDir, "chk"),
		SpecJSON:      srcSpecBytes,
		ImageName:     "app:v1",
	}); err != nil {
		t.Fatalf("restore: %v", err)
	}
	// Leases that are no restore's record of a pod: another owner's, and a
	// restore's without labels.
	nodeLeases["lease-other"] = leases.Lease{ID: "lease-other", Labels: map[string]string{
		"pod-migrate.io/pod-uid":       "other-uid",
		"pod-migrate.io/pod-namespace": "default",
	}}
	nodeLeases["lease-pm-psengine-ps-old-0-0badcafe"] = leases.Lease{ID: "lease-pm-psengine-ps-old-0-0badcafe"}

	for _, tc := range []struct {
		name, namespace string
		uid             types.UID
		want            string
	}{
		{"the pod it restored into", "default", "tgt-uid", "ps-web-0-deadbeef"},
		{"another pod", "default", "web-2-uid", ""},
		{"the same UID in another namespace", "batch", "tgt-uid", ""},
		{"a lease that isn't a restore's", "default", "other-uid", ""},
		{"no pod UID", "", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := n.PSEngineRestoredSnapshot(ctx, tc.namespace, tc.uid)
			if err != nil || got != tc.want {
				t.Fatalf("PSEngineRestoredSnapshot(%q, %q) = %q, %v; want %q", tc.namespace, tc.uid, got, err, tc.want)
			}
		})
	}

	// Leases that can't be listed are an error, not "restored nothing".
	listErr = errors.New("containerd unavailable")
	if got, err := n.PSEngineRestoredSnapshot(ctx, "default", "tgt-uid"); err == nil || got != "" {
		t.Fatalf("PSEngineRestoredSnapshot = %q, %v; want an error", got, err)
	}
	listErr = nil
	if got, err := (&Node{Restorer: &restorer{}}).PSEngineRestoredSnapshot(ctx, "default", "tgt-uid"); err == nil || got != "" {
		t.Fatalf("without a containerd client, PSEngineRestoredSnapshot = %q, %v; want an error", got, err)
	}

	// A cleanup that fails partway keeps the record, so its retry still finds
	// the restore.
	r.removeSnapshotFn = func(context.Context, string) error { return errors.New("snapshot busy") }
	if err := n.PSEngineCleanup(ctx, "ps-web-0-deadbeef"); err == nil {
		t.Fatal("cleanup: want the snapshot removal's error")
	}
	if got, err := n.PSEngineRestoredSnapshot(ctx, "default", "tgt-uid"); err != nil || got != "ps-web-0-deadbeef" {
		t.Fatalf("after a failed cleanup, PSEngineRestoredSnapshot = %q, %v; want the restore still recorded", got, err)
	}
	r.removeSnapshotFn = func(context.Context, string) error { return nil }

	// Once the restore is cleaned up, its record is gone with it.
	if err := n.PSEngineCleanup(ctx, "ps-web-0-deadbeef"); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	if got, err := n.PSEngineRestoredSnapshot(ctx, "default", "tgt-uid"); err != nil || got != "" {
		t.Fatalf("after cleanup, PSEngineRestoredSnapshot = %q, %v; want none", got, err)
	}
}

func TestPSEngineExtract_MissingRequiredFileReturnsArchiveRejected(t *testing.T) {
	// Valid tar entries and headers, but missing checkpoint/pstree.img.
	tarPath := createTestTar(t, []tar.Header{
		{Name: "spec.dump", Mode: 0o644, Typeflag: tar.TypeReg, Size: 5},
		{Name: "config.dump", Mode: 0o644, Typeflag: tar.TypeReg, Size: 5},
		{Name: "checkpoint/pages-1.img", Mode: 0o644, Typeflag: tar.TypeReg, Size: 5},
	})

	err := (&Node{}).PSEngineExtract(tarPath, t.TempDir())
	if !errors.Is(err, contract.ErrArchiveRejected) {
		t.Fatalf("PSEngineExtract err = %v, want errors.Is(err, contract.ErrArchiveRejected)", err)
	}
	if !strings.Contains(err.Error(), "checkpoint/pstree.img") {
		t.Fatalf("PSEngineExtract err = %v, want error naming missing checkpoint/pstree.img", err)
	}
}

// A checkpoint tar that fails validation is removed when it is directly in
// the kubelet checkpoints directory. PSEngineCheckpoint then returns no path,
// and the pipeline removes only a path it gets back, so otherwise the
// kubelet's tar would stay on the node.
func TestPSEngineCheckpoint_RemovesRejectedTar(t *testing.T) {
	// checkpoint runs PSEngineCheckpoint against a fake kubelet that writes
	// into checkpointDir and reports tarPath, and counts the errors it logs.
	checkpoint := func(t *testing.T, checkpointDir, tarPath string) (string, int32, error) {
		t.Helper()
		k := testKubelet(t, func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string][]string{"items": {tarPath}})
		}, 10*time.Second)
		k.CheckpointDir = checkpointDir
		sink := &errSink{}
		ctx := logf.IntoContext(context.Background(), logr.New(sink))
		got, err := (&Node{Kubelet: k}).PSEngineCheckpoint(ctx, "default", "web-0", "app")
		return got, sink.errCalls.Load(), err
	}
	// tarIn writes a checkpoint tar of headers into dir, named as the kubelet
	// names it.
	tarIn := func(t *testing.T, dir string, headers []tar.Header) string {
		t.Helper()
		p := filepath.Join(dir, "checkpoint-web-0_default-app-2026-11-30T22:14:09Z.tar")
		if err := os.Rename(createTestTar(t, headers), p); err != nil {
			t.Fatal(err)
		}
		return p
	}
	rejected := append(baseCheckpointHeaders(), tar.Header{
		Name: "checkpoint/link", Mode: 0o777, Typeflag: tar.TypeSymlink, Linkname: "pstree.img",
	})

	t.Run("rejected tar is removed", func(t *testing.T) {
		dir := t.TempDir()
		tarPath := tarIn(t, dir, rejected)
		got, errLogs, err := checkpoint(t, dir, tarPath)
		if got != "" || !errors.Is(err, contract.ErrArchiveRejected) {
			t.Fatalf("PSEngineCheckpoint = %q, %v; want \"\" and ErrArchiveRejected", got, err)
		}
		if _, statErr := os.Stat(tarPath); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("rejected tar is still on disk (stat err = %v)", statErr)
		}
		if errLogs != 0 {
			t.Fatalf("logged %d errors, want 0", errLogs)
		}
	})

	t.Run("valid tar is kept for the pipeline", func(t *testing.T) {
		dir := t.TempDir()
		tarPath := tarIn(t, dir, baseCheckpointHeaders())
		got, _, err := checkpoint(t, dir, tarPath)
		if err != nil || got != tarPath {
			t.Fatalf("PSEngineCheckpoint = %q, %v; want %q, nil", got, err, tarPath)
		}
		if _, statErr := os.Stat(tarPath); statErr != nil {
			t.Fatalf("valid tar was removed: %v", statErr)
		}
	})

	t.Run("tar already gone is not logged", func(t *testing.T) {
		dir := t.TempDir()
		got, errLogs, err := checkpoint(t, dir, filepath.Join(dir, "gone.tar"))
		if got != "" || err == nil {
			t.Fatalf("PSEngineCheckpoint = %q, %v; want \"\" and an error", got, err)
		}
		if errLogs != 0 {
			t.Fatalf("logged %d errors for a tar that was already gone, want 0", errLogs)
		}
	})

	t.Run("failed removal is logged and the validation error returned", func(t *testing.T) {
		// A non-empty directory fails validation, and os.Remove can't remove it.
		dir := t.TempDir()
		sub := filepath.Join(dir, "sub")
		if err := os.Mkdir(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sub, "keep"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		got, errLogs, err := checkpoint(t, dir, sub)
		if got != "" || !errors.Is(err, contract.ErrArchiveRejected) || !strings.Contains(err.Error(), "tar invalid") {
			t.Fatalf("PSEngineCheckpoint = %q, %v; want \"\" and the validation error", got, err)
		}
		if errLogs != 1 {
			t.Fatalf("logged %d errors, want 1 for the failed removal", errLogs)
		}
	})

	t.Run("rejected tar outside the checkpoints directory is kept", func(t *testing.T) {
		tarPath := tarIn(t, t.TempDir(), rejected)
		got, errLogs, err := checkpoint(t, t.TempDir(), tarPath)
		if got != "" || !errors.Is(err, contract.ErrArchiveRejected) {
			t.Fatalf("PSEngineCheckpoint = %q, %v; want \"\" and ErrArchiveRejected", got, err)
		}
		if _, statErr := os.Stat(tarPath); statErr != nil {
			t.Fatalf("a rejected tar outside the checkpoints directory was removed: %v", statErr)
		}
		if errLogs != 0 {
			t.Fatalf("logged %d errors, want 0", errLogs)
		}
	})

	t.Run("a path that climbs out of the checkpoints directory is kept", func(t *testing.T) {
		parent := t.TempDir()
		dir := filepath.Join(parent, "checkpoints")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		tarPath := tarIn(t, parent, rejected)
		got, _, err := checkpoint(t, dir, dir+"/../"+filepath.Base(tarPath))
		if got != "" || !errors.Is(err, contract.ErrArchiveRejected) {
			t.Fatalf("PSEngineCheckpoint = %q, %v; want \"\" and ErrArchiveRejected", got, err)
		}
		if _, statErr := os.Stat(tarPath); statErr != nil {
			t.Fatalf("a rejected tar reached through .. was removed: %v", statErr)
		}
	})
}

// The request is recorded before the kubelet call, and the record is kept
// only when the call may still leave a tar behind, for SweepCheckpointTars.
func TestPSEngineCheckpoint_RecordsRequestsThatMayLeaveATar(t *testing.T) {
	validTar := createTestTar(t, baseCheckpointHeaders())
	returnsTar := func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string][]string{"items": {validTar}})
	}
	cases := []struct {
		name       string
		handler    http.HandlerFunc
		timeout    time.Duration
		wantRecord bool
	}{
		{name: "tar returned", handler: returnsTar, timeout: 10 * time.Second},
		{
			name: "refused before the runtime ran",
			handler: func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "forbidden", http.StatusForbidden)
			},
			timeout: 10 * time.Second,
		},
		{
			// containerd writes the archive in place, and leaves a partial
			// one when writing fails (for example on a full disk).
			name: "runtime failed",
			handler: func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "checkpointing of default/web-0/app failed (rpc error: code = Unknown desc = write: no space left on device)", http.StatusInternalServerError)
			},
			timeout:    10 * time.Second,
			wantRecord: true,
		},
		{
			name: "client timeout",
			handler: func(w http.ResponseWriter, r *http.Request) {
				<-r.Context().Done()
			},
			timeout:    20 * time.Millisecond,
			wantRecord: true,
		},
		{
			name: "kubelet CRI deadline",
			handler: func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "checkpointing of default/web-0/app failed (rpc error: code = DeadlineExceeded desc = context deadline exceeded)", http.StatusInternalServerError)
			},
			timeout:    10 * time.Second,
			wantRecord: true,
		},
		{
			name: "unparseable reply",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte("not json"))
			},
			timeout:    10 * time.Second,
			wantRecord: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			nd := &Node{Kubelet: testKubelet(t, tc.handler, tc.timeout), CheckpointRequestsDir: dir}
			before := time.Now()
			_, _ = nd.PSEngineCheckpoint(context.Background(), "default", "web-0", "app")
			wantOneRecord(t, dir, tc.wantRecord, before)
		})
	}

	t.Run("no reply", func(t *testing.T) {
		// A kubelet that isn't listening: the call fails without a timeout
		// and without a reply, and whether a tar comes is unknown.
		srv := httptest.NewServer(http.NotFoundHandler())
		k := testKubelet(t, http.NotFound, 10*time.Second)
		k.Endpoint = srv.URL
		srv.Close()
		dir := t.TempDir()
		before := time.Now()
		if _, err := (&Node{Kubelet: k, CheckpointRequestsDir: dir}).PSEngineCheckpoint(context.Background(), "default", "web-0", "app"); err == nil || isTimeout(err) {
			t.Fatalf("PSEngineCheckpoint err = %v, want a failure that isn't a timeout", err)
		}
		wantOneRecord(t, dir, true, before)
	})

	t.Run("the returned tar is left to the pipeline", func(t *testing.T) {
		dir := t.TempDir()
		nd := &Node{Kubelet: testKubelet(t, returnsTar, 10*time.Second), CheckpointRequestsDir: dir}
		got, err := nd.PSEngineCheckpoint(context.Background(), "default", "web-0", "app")
		if err != nil || got != validTar {
			t.Fatalf("PSEngineCheckpoint = %q, %v; want %q, nil", got, err, validTar)
		}
		if _, ok := nd.checkpointTarsStillInUse()[filepath.Clean(got)]; !ok {
			t.Fatal("the tar handed to the pipeline isn't marked in use, so a sweep could remove it mid-upload")
		}
	})

	t.Run("a record that can't be written doesn't stop the checkpoint", func(t *testing.T) {
		notADir := filepath.Join(t.TempDir(), "file")
		if err := os.WriteFile(notADir, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		sink := &errSink{}
		ctx := logf.IntoContext(context.Background(), logr.New(sink))
		nd := &Node{Kubelet: testKubelet(t, returnsTar, 10*time.Second), CheckpointRequestsDir: filepath.Join(notADir, "records")}
		got, err := nd.PSEngineCheckpoint(ctx, "default", "web-0", "app")
		if err != nil || got != validTar {
			t.Fatalf("PSEngineCheckpoint = %q, %v; want %q, nil", got, err, validTar)
		}
		if n := sink.errCalls.Load(); n != 1 {
			t.Fatalf("logged %d errors, want 1 for the record that couldn't be written", n)
		}
	})
}

// wantOneRecord checks that dir holds one record, of a request for
// default/web-0/app started after before, or no record when want is false.
func wantOneRecord(t *testing.T, dir string, want bool, before time.Time) {
	t.Helper()
	records, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !want {
		if len(records) != 0 {
			t.Fatalf("left %d records, want none", len(records))
		}
		return
	}
	if len(records) != 1 {
		t.Fatalf("left %d records, want 1", len(records))
	}
	req, err := readCheckpointRequest(filepath.Join(dir, records[0].Name()))
	if err != nil {
		t.Fatal(err)
	}
	if req.Namespace != "default" || req.Pod != "web-0" || req.Container != "app" || req.Started.Before(before) || req.Started.After(time.Now()) {
		t.Fatalf("record = %+v, want default/web-0/app started during the call", req)
	}
}
