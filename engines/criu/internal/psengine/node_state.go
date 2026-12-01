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

package psengine

import (
	"errors"
	"time"

	corev1 "k8s.io/api/core/v1"
)

// NodeState is the node agent's verdict on its own node's containerd (C10 R4
// in docs/design/engine-contract.md): the agent checkpoints and restores on
// the node only once it found no known unsafe restore path there.
type NodeState struct {
	// Decided is false until the agent has checked containerd, and while it
	// can't tell, for example right after containerd restarted.
	Decided bool
	// Safe: containerd has no known unsafe restore path.
	Safe bool
	// Reason says why the node isn't safe.
	Reason string
}

// nodeStateWait is how soon a checkpoint or a restore waiting for the
// agent's verdict on its node looks again.
const nodeStateWait = 2 * time.Second

// nodeStateWaitLimit bounds how long a checkpoint or a restore waits for
// that verdict. A restore counts from when the replacement's app container,
// which the holder wraps, started: the holder waits 90 s (defaultRestoreWait
// in cmd/holder) for an outcome before it starts the app cold, and a restore
// still running then would run next to the cold app, so the limit leaves
// most of that time to the restore itself; past it, the restore is refused.
// A checkpoint counts from when its PodSnapshot was created: its source is
// fenced out of its Services while it waits, so past the limit it is refused
// and evicted cold.
const nodeStateWaitLimit = 30 * time.Second

// errNodePostureUnsafe marks a restore refused because the node's containerd
// has a known unsafe restore path, or the agent didn't confirm in time that
// there's none and CRIU is installed (C10 R4).
var errNodePostureUnsafe = errors.New("no CRIU restore")

// holderRunningFor is how long the replacement's app container, which the
// holder wraps, has been running at now; the pod's start time stands in when
// the container's isn't known, and 0 when neither is.
func holderRunningFor(pod *corev1.Pod, now time.Time) time.Duration {
	if len(pod.Spec.Containers) > 0 {
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.Name == pod.Spec.Containers[0].Name && cs.State.Running != nil {
				return now.Sub(cs.State.Running.StartedAt.Time)
			}
		}
	}
	if pod.Status.StartTime != nil {
		return now.Sub(pod.Status.StartTime.Time)
	}
	return 0
}
