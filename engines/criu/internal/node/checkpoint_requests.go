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

// Kubelet checkpoint requests whose tar the agent may still have to remove.
//
// The kubelet writes a checkpoint tar even after the agent's call to it has
// timed out: the dump goes on, and the tar appears later with no caller left
// to remove it. So the agent records each request in its own host directory
// before sending it, and keeps the record when the call timed out or got no
// usable reply (an agent restart during the call leaves it too).
// SweepCheckpointTars, run at agent startup and then periodically, removes the
// tar such a request produced once it is clearly stale, then the record.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	// defaultCheckpointRequestsDir holds the records. It is on the agent's own
	// hostPath, so the records outlast an agent restart.
	defaultCheckpointRequestsDir = pmRoot + "/checkpoint-requests"

	// checkpointRequestGrace is how old a record must be before the sweep acts
	// on it. By then the call that wrote it has returned: the client gives up
	// after kubeletCheckpointTimeout.
	checkpointRequestGrace = kubeletCheckpointTimeout + time.Minute
	// checkpointTarSettle is how long a tar must go unmodified before the sweep
	// treats it as fully written.
	checkpointTarSettle = time.Minute
	// checkpointRequestMaxAge is when the sweep drops a record whose tar never
	// appeared.
	checkpointRequestMaxAge = time.Hour
	// checkpointNameSkew is how far the time in a tar's name may be from the
	// recorded start of its request. The kubelet stamps the name, to the
	// second, when it starts on the request, on the same node clock.
	checkpointNameSkew = 10 * time.Second
)

// checkpointRequest is one kubelet checkpoint request, as recorded.
type checkpointRequest struct {
	Namespace string    `json:"namespace"`
	Pod       string    `json:"pod"`
	Container string    `json:"container"`
	Started   time.Time `json:"started"`
}

// recordCheckpointRequest writes a record of req before it is sent and returns
// its path, or "" when records are off (no directory configured) or the write
// failed. A failure is logged: the checkpoint goes ahead, but a tar it leaves
// after a timeout won't be removed.
func (n *Node) recordCheckpointRequest(ctx context.Context, req checkpointRequest) string {
	if n.CheckpointRequestsDir == "" {
		return ""
	}
	path, err := writeCheckpointRequest(n.CheckpointRequestsDir, req)
	if err != nil {
		logf.FromContext(ctx).Error(err, "failed to record kubelet checkpoint request; a tar it leaves after a timeout won't be removed",
			"namespace", req.Namespace, "pod", req.Pod, "container", req.Container)
		return ""
	}
	return path
}

func writeCheckpointRequest(dir string, req checkpointRequest) (string, error) {
	data, err := json.Marshal(req)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	f, err := os.CreateTemp(dir, "request-*.json")
	if err != nil {
		return "", err
	}
	_, err = f.Write(data)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		_ = os.Remove(f.Name())
		return "", err
	}
	return f.Name(), nil
}

func readCheckpointRequest(path string) (checkpointRequest, error) {
	var req checkpointRequest
	data, err := os.ReadFile(path)
	if err != nil {
		return req, err
	}
	if err := json.Unmarshal(data, &req); err != nil {
		return req, err
	}
	if req.Namespace == "" || req.Pod == "" || req.Container == "" || req.Started.IsZero() {
		return req, fmt.Errorf("incomplete checkpoint request record %s", path)
	}
	return req, nil
}

// checkpointMayLeaveTar reports whether a checkpoint call that gave the caller
// no tar may still leave one in the checkpoints directory: it timed out (the
// dump goes on), got no reply, got a 200 the agent couldn't parse, or got a
// 5xx (containerd writes the archive in place and leaves a partial one when
// writing fails, for example on a full disk). A call that returned a tar path
// hands that tar to the caller.
func checkpointMayLeaveTar(res *checkpointResult, err error) bool {
	if err == nil {
		return false
	}
	var te interface{ Timeout() bool }
	if errors.As(err, &te) && te.Timeout() {
		return true
	}
	return res == nil || res.HTTPStatus == http.StatusOK || res.HTTPStatus >= http.StatusInternalServerError
}

// markCheckpointTarInUse notes a tar handed to the caller, which removes it
// when it is done; SweepCheckpointTars leaves it alone until then.
func (n *Node) markCheckpointTarInUse(path string) {
	n.checkpointTarsMu.Lock()
	defer n.checkpointTarsMu.Unlock()
	if n.checkpointTarsInUse == nil {
		n.checkpointTarsInUse = map[string]struct{}{}
	}
	n.checkpointTarsInUse[filepath.Clean(path)] = struct{}{}
}

// checkpointTarsStillInUse returns the tars handed to callers that still
// exist, and forgets the ones that are gone.
func (n *Node) checkpointTarsStillInUse() map[string]struct{} {
	n.checkpointTarsMu.Lock()
	defer n.checkpointTarsMu.Unlock()
	inUse := make(map[string]struct{}, len(n.checkpointTarsInUse))
	for p := range n.checkpointTarsInUse {
		if _, err := os.Lstat(p); errors.Is(err, os.ErrNotExist) {
			delete(n.checkpointTarsInUse, p)
			continue
		}
		inUse[p] = struct{}{}
	}
	return inUse
}

// isRequestTar reports whether name is the tar the kubelet writes for req,
// "checkpoint-<pod>_<namespace>-<container>-<RFC 3339 time>.tar", stamped
// within checkpointNameSkew of req.Started.
func isRequestTar(name string, req checkpointRequest) bool {
	stamp, ok := strings.CutPrefix(name, "checkpoint-"+req.Pod+"_"+req.Namespace+"-"+req.Container+"-")
	if !ok {
		return false
	}
	if stamp, ok = strings.CutSuffix(stamp, ".tar"); !ok {
		return false
	}
	t, err := time.Parse(time.RFC3339, stamp)
	if err != nil {
		return false
	}
	d := t.Sub(req.Started)
	return d >= -checkpointNameSkew && d <= checkpointNameSkew
}

// SweepCheckpointTars removes checkpoint tars left by kubelet checkpoint
// requests this agent recorded, and drops the records it is done with. A tar
// is removed only when it is a regular file directly in the kubelet checkpoints
// directory, its name matches a record's pod, namespace and container and is
// stamped within checkpointNameSkew of the record's start, the record is older
// than checkpointRequestGrace, and the tar hasn't changed for
// checkpointTarSettle. A tar this process handed to the pipeline is left
// alone until the pipeline has removed it, even if a quick retry stamped it
// close to an older record.
//
// Tars from other users of the kubelet checkpoint API match no record, with
// one exception the kubelet's naming allows: it joins namespace and container
// with a dash, so another container whose names join to the same string,
// checkpointed within checkpointNameSkew of one of ours, matches too.
func (n *Node) SweepCheckpointTars(ctx context.Context) error {
	if n.CheckpointRequestsDir == "" {
		return nil
	}
	records, err := os.ReadDir(n.CheckpointRequestsDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read checkpoint request records: %w", err)
	}
	if len(records) == 0 {
		return nil
	}
	tarDir := n.Kubelet.checkpointDir()
	tars, err := os.ReadDir(tarDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("read %s: %w", tarDir, err)
	}
	log := logf.FromContext(ctx)
	inUse := n.checkpointTarsStillInUse()
	now := time.Now()
	for _, rec := range records {
		if !rec.Type().IsRegular() {
			continue
		}
		recPath := filepath.Join(n.CheckpointRequestsDir, rec.Name())
		req, err := readCheckpointRequest(recPath)
		if err != nil {
			// For example cut short by a crash: drop it once it is old.
			if info, ierr := rec.Info(); ierr == nil && now.Sub(info.ModTime()) > checkpointRequestMaxAge {
				_ = os.Remove(recPath)
			}
			continue
		}
		if now.Sub(req.Started) < checkpointRequestGrace {
			continue // the call may still be running
		}
		removed, waiting := 0, false
		for _, t := range tars {
			if !t.Type().IsRegular() || !isRequestTar(t.Name(), req) {
				continue
			}
			tarPath := filepath.Join(tarDir, t.Name())
			if _, ok := inUse[tarPath]; ok {
				continue // the pipeline removes it when it is done
			}
			info, err := t.Info()
			if err != nil {
				continue // gone since the listing
			}
			// A future modification time, after the clock stepped back, counts
			// as written.
			if age := now.Sub(info.ModTime()); age >= 0 && age < checkpointTarSettle {
				waiting = true // still being written
				continue
			}
			if err := os.Remove(tarPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				// Retried on each sweep until the record expires.
				log.Error(err, "failed to remove checkpoint tar left by a timed-out kubelet checkpoint request", "path", tarPath)
				continue
			}
			log.Info("removed checkpoint tar left by a timed-out kubelet checkpoint request", "path", tarPath)
			removed++
		}
		if !waiting && (removed > 0 || now.Sub(req.Started) > checkpointRequestMaxAge) {
			if err := os.Remove(recPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				log.Error(err, "failed to remove kubelet checkpoint request record", "path", recPath)
			}
		}
	}
	return nil
}
