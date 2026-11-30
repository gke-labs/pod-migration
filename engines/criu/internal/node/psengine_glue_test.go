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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/errdefs"
	"github.com/gke-labs/pod-migration/engines/criu/internal/psengine/contract"
	"github.com/go-logr/logr"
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

// A checkpoint tar that fails validation is removed. PSEngineCheckpoint then
// returns no path, and the pipeline removes only a path it gets back, so
// otherwise the kubelet's tar would stay on the node.
func TestPSEngineCheckpoint_RemovesRejectedTar(t *testing.T) {
	// checkpoint runs PSEngineCheckpoint against a fake kubelet that reports
	// tarPath, and counts the errors it logs.
	checkpoint := func(t *testing.T, tarPath string) (string, int32, error) {
		t.Helper()
		k := testKubelet(t, func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string][]string{"items": {tarPath}})
		}, 10*time.Second)
		sink := &errSink{}
		ctx := logf.IntoContext(context.Background(), logr.New(sink))
		got, err := (&Node{Kubelet: k}).PSEngineCheckpoint(ctx, "default", "web-0", "app")
		return got, sink.errCalls.Load(), err
	}

	t.Run("rejected tar is removed", func(t *testing.T) {
		tarPath := createTestTar(t, append(baseCheckpointHeaders(), tar.Header{
			Name: "checkpoint/link", Mode: 0o777, Typeflag: tar.TypeSymlink, Linkname: "pstree.img",
		}))
		got, errLogs, err := checkpoint(t, tarPath)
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
		tarPath := createTestTar(t, baseCheckpointHeaders())
		got, _, err := checkpoint(t, tarPath)
		if err != nil || got != tarPath {
			t.Fatalf("PSEngineCheckpoint = %q, %v; want %q, nil", got, err, tarPath)
		}
		if _, statErr := os.Stat(tarPath); statErr != nil {
			t.Fatalf("valid tar was removed: %v", statErr)
		}
	})

	t.Run("tar already gone is not logged", func(t *testing.T) {
		got, errLogs, err := checkpoint(t, filepath.Join(t.TempDir(), "gone.tar"))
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
		if err := os.WriteFile(filepath.Join(dir, "keep"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		got, errLogs, err := checkpoint(t, dir)
		if got != "" || !errors.Is(err, contract.ErrArchiveRejected) || !strings.Contains(err.Error(), "tar invalid") {
			t.Fatalf("PSEngineCheckpoint = %q, %v; want \"\" and the validation error", got, err)
		}
		if errLogs != 1 {
			t.Fatalf("logged %d errors, want 1 for the failed removal", errLogs)
		}
	})
}
