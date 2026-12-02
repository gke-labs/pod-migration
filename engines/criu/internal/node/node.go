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

// Package node is the node-side worker (privileged DaemonSet) for the CRIU
// snapshot engine. It owns node-level operations: CRIU bundle installation,
// capability annotation, kubelet checkpoint execution, and sandbox-sibling
// container restore.
package node

import (
	corev1 "k8s.io/api/core/v1"

	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"syscall"
	"time"

	containerd "github.com/containerd/containerd/v2/client"
	"github.com/gke-labs/pod-migration/engines/criu/internal/psengine/contract"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// Node holds the node-local clients (containerd, kubelet checkpoint API, and
// runc restorer) and runs the startup CRIU bundle installation and node
// capability probe.
type Node struct {
	client.Client
	APIReader client.Reader
	NodeName  string

	Kubelet  *kubeletCheckpoint
	Restorer *restorer

	SocketPath    string
	SweepInterval time.Duration // default 5m
	Inspector     *ContainerdReadinessInspector
	// CheckpointRequestsDir holds records of kubelet checkpoint requests whose
	// tar the agent may still have to remove (see SweepCheckpointTars). Empty
	// turns the records off; NewNode sets defaultCheckpointRequestsDir.
	CheckpointRequestsDir string

	// checkpointTarsInUse holds the tars PSEngineCheckpoint handed to the
	// pipeline in this process; SweepCheckpointTars leaves them alone until
	// they are gone. Guarded by checkpointTarsMu.
	checkpointTarsMu    sync.Mutex
	checkpointTarsInUse map[string]struct{}

	// annotateMu serializes Node annotation GET/PATCH calls so concurrent
	// Bootstrap and DemoteNode writes never land out of order on the API server.
	annotateMu sync.Mutex

	mu                 sync.Mutex
	ready              bool
	version            string
	lastSocketInode    uint64
	poisonedInode      uint64
	demoteSeq          uint64
	demoteInode        uint64
	pendingDemote      bool
	pendingVerdict     *nodeVerdict
	readyReason        string
	unreadyReason      string
	unreadyRemediation string
	transientReadiness bool
	transientIno       uint64
	transientDemoteSeq uint64

	// posture is what the agent last found about containerd's restore paths
	// (C10 R4), which decides whether checkpoints and restores run here
	// (RestoreGate); postureReason says why it's unsafe.
	posture       restorePostureState
	postureReason string

	// layout is where this node's CRIU is installed (#109); the zero value
	// means defaultLayout.
	layout          criuLayout
	statSocketFn    func(string) (uint64, error)
	installBundleFn func() (string, error)
	// removeWrapperFn takes the agent's criu wrapper off containerd's PATH
	// (C10 R4); useLayout sets it, and nil does nothing. hostRoot is where
	// it finds the host's root; empty means hostRootDir.
	removeWrapperFn func() (bool, error)
	hostRoot        string
	execHostFn      func(context.Context, []string, string, ...string) (string, error)
}

// restorePostureState is what the agent knows about containerd's restore
// paths on its node (C10 R4).
type restorePostureState int

const (
	// postureUnknown: not checked yet, or the last check couldn't tell.
	postureUnknown restorePostureState = iota
	// postureSafe: containerd has no known unsafe restore path.
	postureSafe
	// postureUnsafe: containerd has one, or the agent can't rule one out.
	postureUnsafe
)

// NewNode wires the node worker against containerd and the local kubelet
// checkpoint endpoint.
func NewNode(c client.Client, nodeName string) (*Node, error) {
	cc, err := containerd.New("/run/containerd/containerd.sock",
		containerd.WithDefaultNamespace("k8s.io"))
	if err != nil {
		return nil, fmt.Errorf("containerd client: %w", err)
	}
	r := newRestorer(cc)
	n := newNode(c, nodeName, r, askContainerd(NewDefaultContainerdInspector(r.execHost), cc))
	n.useLayout(detectCRIULayout(hostRootDir))
	return n, nil
}

// newNode is the Node NewNode returns, with its production defaults, before
// the CRIU layout is detected.
func newNode(c client.Client, nodeName string, r *restorer, insp *ContainerdReadinessInspector) *Node {
	return &Node{
		Client:                c,
		NodeName:              nodeName,
		Kubelet:               newKubeletCheckpoint(),
		Restorer:              r,
		SocketPath:            "/run/containerd/containerd.sock",
		CheckpointRequestsDir: defaultCheckpointRequestsDir,
		statSocketFn:          getSocketInode,
		execHostFn:            r.execHost,
		Inspector:             insp,
	}
}

// useLayout installs CRIU in layout l and has the kernel check and the
// restores run that install's bundle (#109).
func (n *Node) useLayout(l criuLayout) {
	n.layout = l
	exec := n.execHostFn
	if n.Restorer != nil {
		n.Restorer.bundleDir = l.bundleDir
		if exec == nil {
			exec = n.Restorer.execHost
		}
	}
	n.installBundleFn = func() (string, error) { return installCRIUBundle(context.Background(), l, exec) }
	n.removeWrapperFn = func() (bool, error) {
		root := n.hostRoot
		if root == "" {
			root = hostRootDir
		}
		return removeCRIUWrappers(root, l)
	}
}

// criuLayout is where this node's CRIU is installed.
func (n *Node) criuLayout() criuLayout {
	if n.layout.bundleDir == "" {
		return defaultLayout
	}
	return n.layout
}

func getSocketInode(path string) (uint64, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	stat, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, fmt.Errorf("unexpected FileInfo.Sys() type %T", fi.Sys())
	}
	return stat.Ino, nil
}

// Bootstrap installs the CRIU bundle, verifies it against the host kernel, and
// annotates the node with its capability verdict. If the final Node annotation
// write fails, the computed verdict is buffered in pendingVerdict so subsequent
// ProbeReadiness ticks retry only the annotation write without re-installing
// the bundle or re-running `criu check --all`.
func (n *Node) Bootstrap(ctx context.Context) error {
	startIno, _ := n.statCurrentSocket()
	n.mu.Lock()
	startDemoteSeq := n.demoteSeq
	n.transientReadiness = false
	n.transientIno = 0
	if startIno != 0 && n.pendingVerdict != nil && n.pendingVerdict.ino != startIno {
		n.pendingVerdict = nil
	}
	n.mu.Unlock()
	return n.bootstrapInternal(ctx, startIno, startDemoteSeq)
}

func (n *Node) statCurrentSocket() (uint64, bool) {
	n.mu.Lock()
	statFn := n.statSocketFn
	sockPath := n.SocketPath
	n.mu.Unlock()
	if statFn == nil || sockPath == "" {
		return 0, false
	}
	ino, err := statFn(sockPath)
	if err != nil {
		return 0, false
	}
	return ino, true
}

func (n *Node) isPoisonedInode(ino uint64) bool {
	if ino == 0 {
		return false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return ino == n.poisonedInode
}

type nodeVerdict struct {
	ready          bool
	version        string
	reason         string
	remediation    string
	ino            uint64
	startDemoteSeq uint64
}

func isStaleDemote(bootIno, demoteIno, currIno uint64, hasCurr bool) bool {
	return bootIno != 0 && demoteIno != 0 && demoteIno != bootIno && hasCurr && currIno == bootIno
}

func (n *Node) publish(ctx context.Context, v nodeVerdict) error {
	n.annotateMu.Lock()
	defer n.annotateMu.Unlock()

	currIno, hasCurr := n.statCurrentSocket()
	if v.ino != 0 && hasCurr && currIno != 0 && currIno != v.ino {
		n.mu.Lock()
		if n.pendingVerdict != nil && n.pendingVerdict.ino == v.ino {
			n.pendingVerdict = nil
		}
		n.mu.Unlock()
		return fmt.Errorf("containerd socket inode changed during bootstrap (%d -> %d); deferring to next probe", v.ino, currIno)
	}

	n.mu.Lock()
	poisoned := v.ready && v.ino != 0 && v.ino == n.poisonedInode
	concurrentDemote := v.ready && n.demoteSeq != v.startDemoteSeq && !isStaleDemote(v.ino, n.demoteInode, currIno, hasCurr)
	demoteReason := n.unreadyReason
	demoteRemediation := n.unreadyRemediation
	prePatchDemoteSeq := n.demoteSeq
	n.mu.Unlock()

	if poisoned {
		v.ready = false
		v.reason = ReasonContainerdCachedCRIU
		v.remediation = RemediationRestartContainerd
	} else if concurrentDemote {
		v.ready = false
		v.reason = demoteReason
		v.remediation = demoteRemediation
	}

	if err := annotateNode(ctx, n.Client, n.NodeName, v.version, v.reason, v.remediation, v.ready); err != nil {
		postCurrIno, hasPostCurr := n.statCurrentSocket()
		n.mu.Lock()
		if v.version != "" {
			n.version = v.version
		}
		socketMoved := hasPostCurr && postCurrIno != 0 && v.ino != 0 && postCurrIno != v.ino
		midPatchDemote := n.demoteSeq != prePatchDemoteSeq && !isStaleDemote(v.ino, n.demoteInode, postCurrIno, hasPostCurr)
		if socketMoved {
			n.pendingVerdict = nil
		} else if midPatchDemote {
			if n.demoteInode != 0 {
				n.pendingVerdict = nil
			} else if ctx.Err() == nil && v.ino != 0 {
				cp := v
				cp.ready = false
				cp.reason = n.unreadyReason
				cp.remediation = n.unreadyRemediation
				cp.startDemoteSeq = n.demoteSeq
				n.pendingVerdict = &cp
			}
		} else if ctx.Err() == nil && (!concurrentDemote || n.demoteInode == 0) {
			cp := v
			if concurrentDemote {
				cp.startDemoteSeq = prePatchDemoteSeq
			}
			n.pendingVerdict = &cp
		} else if concurrentDemote && n.demoteInode != 0 {
			n.pendingVerdict = nil
		}
		n.mu.Unlock()
		if poisoned {
			return errors.Join(ErrContainerdCachedCRIU, err)
		}
		return err
	}

	postCurrIno, hasPostCurr := n.statCurrentSocket()
	n.mu.Lock()
	defer n.mu.Unlock()
	n.pendingVerdict = nil
	if v.version != "" {
		n.version = v.version
	}
	if n.demoteSeq != prePatchDemoteSeq && !isStaleDemote(v.ino, n.demoteInode, postCurrIno, hasPostCurr) {
		if v.ino != 0 && n.demoteInode == 0 && (!hasPostCurr || postCurrIno == 0 || postCurrIno == v.ino) {
			n.lastSocketInode = v.ino
		}
		if v.ino != 0 && v.ino == n.poisonedInode {
			return ErrContainerdCachedCRIU
		}
		return nil
	}
	n.ready = v.ready
	if v.ino != 0 && (!concurrentDemote || n.demoteInode == 0 || n.demoteInode == v.ino) && (!hasPostCurr || postCurrIno == 0 || postCurrIno == v.ino) {
		n.lastSocketInode = v.ino
	}
	if v.ready {
		n.poisonedInode = 0
		n.readyReason = v.reason
		n.unreadyReason = ""
		n.unreadyRemediation = ""
	} else {
		n.unreadyReason = v.reason
		n.unreadyRemediation = v.remediation
	}
	n.pendingDemote = false
	if poisoned {
		return ErrContainerdCachedCRIU
	}
	return nil
}

func (n *Node) bootstrapInternal(ctx context.Context, startIno, startDemoteSeq uint64) error {
	log := logf.FromContext(ctx)

	// C10 R4: check containerd for a known unsafe restore path before
	// putting CRIU on its PATH, and keep CRIU off it until a check finds none.
	// A check that can't tell (containerd restarting, say) doesn't commit the
	// socket inode, so the next probe runs Bootstrap again.
	safe, pReason, pRemediation, pErr := CheckRestorePosture(ctx, n.inspector(n.hostExec()))
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if pErr != nil || !safe {
		v := nodeVerdict{ready: false, ino: startIno, startDemoteSeq: startDemoteSeq}
		var err error
		if pErr != nil {
			n.setPosture(postureUnknown, "")
			v.reason = "can't check containerd for a known unsafe restore path: " + truncate(pErr.Error(), 200)
			v.remediation = RemediationPostureProbe
			v.ino = 0
			err = fmt.Errorf("check containerd for a known unsafe restore path: %w", pErr)
		} else {
			n.setPosture(postureUnsafe, pReason)
			v.reason, v.remediation = pReason, pRemediation
			err = fmt.Errorf("%w: %s", ErrUnsafeRestorePath, pReason)
		}
		note, retry := n.keepCRIUOff(ctx)
		v.reason += note
		if retry {
			// The agent's own wrapper is still on containerd's PATH: don't
			// commit the socket inode, so the next probe tries again.
			v.ino = 0
		}
		log.Error(err, "not installing CRIU on this node; the node stays unready")
		if (pErr != nil || retry) && n.publishedUnready(v) {
			// Nothing new to say, and the Node already says it: don't patch
			// it again on every probe while this lasts.
			return err
		}
		return errors.Join(err, n.publish(ctx, v))
	}

	layout := n.criuLayout()
	log.Info("criu install layout", "layout", layout.name, "bundleDir", layout.bundleDir)
	installFn := n.installBundleFn
	if installFn == nil {
		installFn = func() (string, error) { return installCRIUBundle(ctx, layout, n.execHostFn) }
	}
	version, err := installFn()
	if err != nil {
		pubErr := n.publish(ctx, nodeVerdict{
			ready:          false,
			reason:         "criu bundle install failed: " + err.Error(),
			remediation:    "check node disk space and writable host paths, then restart pod-migrate-agent",
			ino:            startIno,
			startDemoteSeq: startDemoteSeq,
		})
		return errors.Join(err, pubErr)
	}
	// Only now that the wrapper is back in place: a work order let through
	// before would have containerd look for a CRIU that isn't there yet, and
	// cache the miss (#130).
	n.setPosture(postureSafe, "")
	if n.isPoisonedInode(startIno) {
		pubErr := n.publish(ctx, nodeVerdict{
			ready:          false,
			version:        version,
			reason:         ReasonContainerdCachedCRIU,
			remediation:    RemediationRestartContainerd,
			ino:            startIno,
			startDemoteSeq: startDemoteSeq,
		})
		return errors.Join(ErrContainerdCachedCRIU, pubErr)
	}
	execFn := n.hostExec()
	if execFn == nil {
		return fmt.Errorf("host command runner is not configured")
	}
	ok, criuReason, raw := verifyCRIU(ctx, execFn, layout.bundleDir)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	log.Info("criu capability", "version", version, "checkAll", ok, "reason", criuReason, "raw", truncate(raw, 200))

	var reason, remediation string
	var transientErr error
	if !ok {
		reason = criuReason
		if reason == "" {
			reason = "criu check --all failed"
		}
		remediation = "check host kernel support for CRIU"
	} else {
		reason = criuReason
		// Kernel check passed; verify containerd readiness so an unready containerd
		// is never sent a checkpoint that would poison its lookup cache (#130).
		insp := n.inspector(execFn)
		cOk, cReason, cRemediation, cErr := CheckContainerdReadiness(ctx, insp, n.SocketPath)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if cErr != nil {
			log.Error(cErr, "containerd readiness check error")
			ok = false
			reason = "containerd readiness probe error: " + truncate(cErr.Error(), 200)
			remediation = "verify containerd is running and accessible"
			transientErr = cErr
		} else if !cOk {
			ok = false
			reason = cReason
			remediation = cRemediation
		}
	}

	verdictIno := startIno
	if transientErr != nil {
		// Transient lookup error during probe/restart: do NOT commit socket inode.
		// Passing ino: 0 prevents publish from recording startIno as lastSocketInode.
		// Mark transientReadiness so subsequent ProbeReadiness ticks retry only the
		// containerd readiness check cheaply without full Bootstrap (no bundle reinstall).
		verdictIno = 0
		n.mu.Lock()
		n.transientReadiness = true
		n.transientIno = startIno
		n.transientDemoteSeq = startDemoteSeq
		n.mu.Unlock()
	} else {
		n.mu.Lock()
		n.transientReadiness = false
		n.transientIno = 0
		n.mu.Unlock()
	}
	pubErr := n.publish(ctx, nodeVerdict{
		ready:          ok,
		version:        version,
		reason:         reason,
		remediation:    remediation,
		ino:            verdictIno,
		startDemoteSeq: startDemoteSeq,
	})
	if transientErr != nil {
		return errors.Join(transientErr, pubErr)
	}
	return pubErr
}

// DemoteNode marks the node unready with reason and remediation, preserving existing version.
func (n *Node) DemoteNode(ctx context.Context, reason, remediation string) error {
	ino, _ := n.statCurrentSocket()
	return n.demoteNodeAtInode(ctx, reason, remediation, ino)
}

func (n *Node) demoteNodeAtInode(ctx context.Context, reason, remediation string, ino uint64) error {
	currIno, hasCurr := n.statCurrentSocket()
	n.mu.Lock()
	if ino != 0 && hasCurr && currIno != 0 && currIno != ino && n.ready && n.lastSocketInode == currIno {
		n.mu.Unlock()
		return nil
	}
	n.ready = false
	n.unreadyReason = reason
	n.unreadyRemediation = remediation
	n.demoteSeq++
	seq := n.demoteSeq
	n.demoteInode = ino
	n.pendingDemote = true
	if ino != 0 {
		n.pendingVerdict = nil
		n.lastSocketInode = ino
		n.transientReadiness = false
		n.transientIno = 0
		if reason == ReasonContainerdCachedCRIU {
			n.poisonedInode = ino
		}
	} else if n.pendingVerdict != nil {
		n.pendingVerdict.ready = false
		n.pendingVerdict.reason = reason
		n.pendingVerdict.remediation = remediation
		n.pendingVerdict.startDemoteSeq = seq
	}
	n.mu.Unlock()

	n.annotateMu.Lock()
	defer n.annotateMu.Unlock()
	n.mu.Lock()
	if n.ready || n.demoteSeq != seq {
		n.mu.Unlock()
		return nil
	}
	ver := n.version
	n.mu.Unlock()
	if err := annotateNode(ctx, n.Client, n.NodeName, ver, reason, remediation, false); err != nil {
		return err
	}
	n.mu.Lock()
	if !n.ready && n.demoteSeq == seq {
		n.pendingDemote = false
	}
	n.mu.Unlock()
	return nil
}

// IsReady returns whether the node is currently considered CRIU-ready.
func (n *Node) IsReady() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.ready
}

// ProbeReadiness checks whether conditions have changed to restore node readiness.
// If the node is currently unready, it checks whether containerd was restarted
// (new socket inode) or whether an earlier Bootstrap failed transiently before
// committing its socket inode, and retries any unwritten demotion annotation.
// If the node is ready, it checks the node again once containerd restarts
// (C10 R4).
func (n *Node) ProbeReadiness(ctx context.Context) (bool, error) {
	n.mu.Lock()
	isReady := n.ready
	lastIno := n.lastSocketInode
	pendingDemote := n.pendingDemote
	seq := n.demoteSeq
	transientRetry := n.transientReadiness
	transIno := n.transientIno
	var pv *nodeVerdict
	if n.pendingVerdict != nil {
		vc := *n.pendingVerdict
		pv = &vc
	}
	n.mu.Unlock()

	if isReady {
		return n.recheckReadyNode(ctx, lastIno, pv)
	}

	currIno, ok := n.statCurrentSocket()
	if ok && currIno != 0 && currIno != lastIno {
		if pv != nil && (pv.ino == currIno || (pv.ino == 0 && transientRetry && currIno == transIno)) {
			if err := n.publish(ctx, *pv); err != nil {
				return false, err
			}
			if pv.ready || (!transientRetry || currIno != transIno) {
				return n.IsReady(), nil
			}
		}
		if transientRetry && currIno == transIno {
			// Containerd socket is unchanged after a transient readiness error.
			// Retry only the readiness check cheaply without full Bootstrap (no Node GET,
			// no bundle reinstall, no criu check --all).
			return n.retryContainerdReadiness(ctx, currIno)
		}
		n.mu.Lock()
		n.transientReadiness = false
		n.transientIno = 0
		n.mu.Unlock()
		logf.FromContext(ctx).Info("containerd restart or uncommitted bootstrap detected, probing CRIU readiness",
			"oldSocketInode", lastIno, "newSocketInode", currIno)
		if err := n.Bootstrap(ctx); err != nil {
			return false, err
		}
		return n.IsReady(), nil
	}

	if pendingDemote {
		n.annotateMu.Lock()
		defer n.annotateMu.Unlock()
		n.mu.Lock()
		stillPending := !n.ready && n.pendingDemote && n.demoteSeq == seq
		ver := n.version
		reason := n.unreadyReason
		remediation := n.unreadyRemediation
		n.mu.Unlock()
		if stillPending {
			if err := annotateNode(ctx, n.Client, n.NodeName, ver, reason, remediation, false); err != nil {
				return false, err
			}
			n.mu.Lock()
			if !n.ready && n.demoteSeq == seq {
				n.pendingDemote = false
			}
			n.mu.Unlock()
		}
		return false, nil
	}

	if pv != nil && (!ok || currIno == 0 || pv.ino == currIno) {
		if err := n.publish(ctx, *pv); err != nil {
			return false, err
		}
		return n.IsReady(), nil
	}

	return false, nil
}

func (n *Node) retryContainerdReadiness(ctx context.Context, ino uint64) (bool, error) {
	n.mu.Lock()
	version := n.version
	startDemoteSeq := n.transientDemoteSeq
	n.mu.Unlock()

	insp := n.inspector(n.hostExec())

	// C10 R4, before anything that can mark the node ready. A check that
	// can't tell keeps the cheap retry going.
	safe, pReason, pRemediation, pErr := CheckRestorePosture(ctx, insp)
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	if pErr != nil {
		return false, fmt.Errorf("check containerd for a known unsafe restore path: %w", pErr)
	}
	if !safe {
		n.setPosture(postureUnsafe, pReason)
		note, retry := n.keepCRIUOff(ctx)
		if retry {
			ino = 0 // try the removal again on the next probe
		}
		n.mu.Lock()
		n.transientReadiness = false
		n.transientIno = 0
		n.mu.Unlock()
		err := fmt.Errorf("%w: %s", ErrUnsafeRestorePath, pReason)
		logf.FromContext(ctx).Error(err, "took CRIU off containerd's PATH; the node stays unready")
		return false, errors.Join(err, n.publish(ctx, nodeVerdict{
			ready:          false,
			version:        version,
			reason:         pReason + note,
			remediation:    pRemediation,
			ino:            ino,
			startDemoteSeq: startDemoteSeq,
		}))
	}
	n.setPosture(postureSafe, "")

	cOk, cReason, cRemediation, cErr := CheckContainerdReadiness(ctx, insp, n.SocketPath)
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	if cErr != nil {
		// Still transiently failing (e.g. dial error).
		// Keep transientReadiness active; do not reinstall bundle or re-patch node.
		return false, cErr
	}

	n.mu.Lock()
	n.transientReadiness = false
	n.transientIno = 0
	n.mu.Unlock()

	var reason, remediation string
	if !cOk {
		reason = cReason
		remediation = cRemediation
	} else {
		n.mu.Lock()
		reason = n.readyReason
		n.mu.Unlock()
	}

	if err := n.publish(ctx, nodeVerdict{
		ready:          cOk,
		version:        version,
		reason:         reason,
		remediation:    remediation,
		ino:            ino,
		startDemoteSeq: startDemoteSeq,
	}); err != nil {
		return false, err
	}
	return n.IsReady(), nil
}

// RunProbeLoop runs periodic readiness probes while ctx is active.
// Orphan restore and checkpoint tar sweeps run on their own longer interval
// (default 5m).
func (n *Node) RunProbeLoop(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	sweepInterval := n.SweepInterval
	if sweepInterval <= 0 {
		sweepInterval = 5 * time.Minute
	}
	sweepTicker := time.NewTicker(sweepInterval)
	defer sweepTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := n.ProbeReadiness(ctx); err != nil {
				logf.FromContext(ctx).Error(err, "readiness re-probe failed", "node", n.NodeName)
			}
		case <-sweepTicker.C:
			n.periodicSweeps(ctx)
		}
	}
}

// periodicSweeps runs the sweeps RunProbeLoop repeats, logging their errors.
func (n *Node) periodicSweeps(ctx context.Context) {
	if err := n.SweepOrphanRestores(ctx); err != nil {
		logf.FromContext(ctx).Error(err, "periodic orphan restore sweep failed", "node", n.NodeName)
	}
	if err := n.SweepCheckpointTars(ctx); err != nil {
		logf.FromContext(ctx).Error(err, "periodic checkpoint tar sweep failed", "node", n.NodeName)
	}
}

// SweepOrphanRestores lists pods on this node from the API reader and cleans up
// any leftover CRIU restore containers, mounts, snapshots, or leases whose pods
// are gone or terminating.
func (n *Node) SweepOrphanRestores(ctx context.Context) error {
	sweepStart := time.Now()
	var podList corev1.PodList
	reader := n.APIReader
	if reader == nil {
		reader = n.Client
	}
	if reader == nil {
		return nil
	}
	var listOpts []client.ListOption
	if n.NodeName != "" {
		listOpts = append(listOpts, client.MatchingFields{"spec.nodeName": n.NodeName})
	}
	if err := reader.List(ctx, &podList, listOpts...); err != nil {
		return fmt.Errorf("list pods on node %s: %w", n.NodeName, err)
	}
	livingUIDs := make(map[string]bool)
	livingSnaps := make(map[string]bool)
	now := time.Now()
	for _, p := range podList.Items {
		if p.Spec.NodeName != n.NodeName && n.NodeName != "" {
			continue
		}
		// Treat terminal pods (Succeeded, Failed) or failed restores as dead.
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		if p.Annotations != nil && p.Annotations[contract.AnnotationRestoreStatus] == contract.RestoreStatusFailed {
			continue
		}
		// Count terminating pods as alive until their grace deadline has elapsed.
		alive := p.DeletionTimestamp == nil
		if !alive && p.DeletionGracePeriodSeconds != nil && *p.DeletionGracePeriodSeconds > 0 {
			if now.Before(p.DeletionTimestamp.Time) {
				alive = true
			}
		}
		if alive {
			livingUIDs[string(p.UID)] = true
			for k, v := range p.Annotations {
				if strings.HasSuffix(k, "/ps-name") && v != "" {
					livingSnaps[v] = true
				}
			}
			if snap := p.Annotations[contract.AnnotationSnapshot]; snap != "" {
				livingSnaps[snap] = true
			}
			if snap := p.Annotations["pod-migration.gke.io/restore-completed"]; snap != "" {
				livingSnaps[snap] = true
			}
		}
	}
	if n.Restorer == nil {
		return nil
	}
	swept, err := n.Restorer.SweepOrphans(ctx, livingUIDs, livingSnaps, sweepStart)
	if len(swept) > 0 {
		logf.FromContext(ctx).Info("swept orphan restore artifacts", "count", len(swept), "migrations", swept)
	}
	return err
}

func joinNotes(notes []string) string {
	s := ""
	for i, n := range notes {
		if i > 0 {
			s += " ; "
		}
		s += n
	}
	return s
}
