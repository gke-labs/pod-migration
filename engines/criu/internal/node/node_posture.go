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

// The node's restore posture (C10 R4, restore_posture.go): what the agent
// found about containerd's restore paths, kept up to date as containerd
// restarts, and the gate that keeps checkpoints and restores off a node
// whose containerd has a known unsafe restore path.

import (
	"context"
	"errors"
	"fmt"

	containerd "github.com/containerd/containerd/v2/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// hostExec is the node's runner of commands in the host's namespaces.
func (n *Node) hostExec() func(context.Context, []string, string, ...string) (string, error) {
	if n.execHostFn != nil {
		return n.execHostFn
	}
	if n.Restorer != nil {
		return n.Restorer.execHost
	}
	return nil
}

// inspector is the containerd inspector the node checks with: Inspector, or
// else the production one, which asks containerd for its version and CRI
// configuration through the restorer's client when there is one.
func (n *Node) inspector(execFn func(context.Context, []string, string, ...string) (string, error)) *ContainerdReadinessInspector {
	if n.Inspector != nil {
		return n.Inspector
	}
	insp := NewDefaultContainerdInspector(execFn)
	if n.Restorer != nil && n.Restorer.cclient != nil {
		askContainerd(insp, n.Restorer.cclient)
	}
	return insp
}

// askContainerd points insp's questions about containerd's restore paths
// (C10 R4) at the containerd client c: its version, and the CRI
// configuration it runs with.
func askContainerd(insp *ContainerdReadinessInspector, c interface {
	Version(context.Context) (containerd.Version, error)
	Conn() any
}) *ContainerdReadinessInspector {
	insp.GetVersion = containerdClientVersion(c)
	insp.GetCRIConfig = containerdCRIConfig(c)
	return insp
}

// setPosture records what the agent found about containerd's restore paths.
func (n *Node) setPosture(s restorePostureState, reason string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.posture = s
	n.postureReason = reason
}

// RestoreGate reports whether checkpoints and restores may run on this node
// (C10 R4). decided is false until the agent has checked containerd for a
// known unsafe restore path, and while it can't tell, for example right after
// containerd restarted; then safe says whether it found none, and reason why
// the node isn't safe.
func (n *Node) RestoreGate() (decided, safe bool, reason string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	switch n.posture {
	case postureSafe:
		return true, true, ""
	case postureUnsafe:
		return true, false, n.postureReason
	}
	return false, false, ""
}

// publishedUnready reports whether the Node already says what v says: not
// ready, with v's reason and remediation, and nothing left to write.
func (n *Node) publishedUnready(v nodeVerdict) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return !n.ready && !v.ready && !n.pendingDemote && n.pendingVerdict == nil &&
		n.unreadyReason == v.reason && n.unreadyRemediation == v.remediation
}

// keepCRIUOff takes the agent's criu wrapper off containerd's PATH, so that
// containerd can't run CRIU for a restore through CreateContainer (C10 R4).
// It returns a note for the node's reason when a criu stays where containerd
// finds it: the agent's own, when removing it failed, or one the agent
// didn't install, which it leaves alone. retry is set when removing the
// agent's own failed, for the caller to try again on the next probe.
func (n *Node) keepCRIUOff(ctx context.Context) (note string, retry bool) {
	if n.removeWrapperFn == nil {
		return "", false
	}
	log := logf.FromContext(ctx)
	removed, err := n.removeWrapperFn()
	var foreign *foreignCRIUError
	switch {
	case errors.As(err, &foreign):
		log.Error(err, "a criu the agent didn't install is where containerd finds CRIU; leaving it in place")
		return fmt.Sprintf("; %s, which the agent didn't install, stays on containerd's PATH", foreign.path), false
	case err != nil:
		log.Error(err, "couldn't take the agent's criu wrapper off containerd's PATH; trying again on the next probe")
		return "; taking the agent's criu wrapper off containerd's PATH failed: " + truncate(err.Error(), 120), true
	case removed:
		log.Info("took the agent's criu wrapper off containerd's PATH")
	}
	return "", false
}

// recheckReadyNode checks a ready node again (C10 R4) once containerd's
// socket changed: a restarted containerd may run another version or
// configuration, and those change only when it restarts. A ready node with
// no socket inode on record (it couldn't be read, or containerd restarted
// while the verdict was written) counts as changed, so it's checked once
// more and gets one.
func (n *Node) recheckReadyNode(ctx context.Context, lastIno uint64, pv *nodeVerdict) (bool, error) {
	currIno, ok := n.statCurrentSocket()
	if !ok || currIno == 0 || currIno == lastIno {
		return true, nil
	}
	if pv != nil && pv.ino == currIno {
		// Bootstrap already checked this containerd; only writing its
		// verdict failed.
		err := n.publish(ctx, *pv)
		return n.IsReady(), err
	}
	logf.FromContext(ctx).Info("containerd restarted on a CRIU-ready node, checking the node again",
		"oldSocketInode", lastIno, "newSocketInode", currIno)
	err := n.Bootstrap(ctx)
	return n.IsReady(), err
}
