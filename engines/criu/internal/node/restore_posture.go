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

// Node posture (C10 R4 in docs/design/engine-contract.md): the agent doesn't
// put CRIU on containerd's PATH on a node whose containerd has a known unsafe
// restore path, and reports such a node as not ready, with a reason.
//
// The path is restore through CreateContainer (GHSA-p7v4-vr35-mj6f): asked to
// run a container whose image is a checkpoint, containerd has CRIU restore
// the checkpointed process, which keeps the credentials, capabilities,
// no_new_privs and seccomp state recorded in the checkpoint instead of the
// container's security context. containerd looks CRIU up on its PATH, where
// a stock node has none; the agent's criu wrapper is what puts it there. The
// path is on in containerd 2.1.0 to 2.2.6 and 2.3.0 to 2.3.3, with no way to
// turn it off. 2.2.7 and 2.3.4 turn it off unless
// enable_experimental_restore_via_create = true, 2.4.0 removed it, and 2.0
// never had it.
//
// The agent asks the running containerd rather than reading its files: for
// its version, through containerd's version API, and for the CRI
// configuration it runs with, through CRI Status (what crictl info shows), so
// imports, drop-ins and files edited since containerd started don't matter.
// Both change only when containerd restarts, which the agent watches for.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	containerd "github.com/containerd/containerd/v2/client"
	"google.golang.org/grpc"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

const (
	// restoreViaCreateAdvisory is the advisory for containerd's restore
	// through CreateContainer.
	restoreViaCreateAdvisory = "GHSA-p7v4-vr35-mj6f"

	// restoreViaCreateKey is the containerd CRI option that turns restore
	// through CreateContainer back on in 2.2.7 and later 2.2, and in 2.3.4
	// and later 2.3; restoreViaCreateJSONKey is its name in the CRI
	// configuration containerd reports through CRI Status.
	restoreViaCreateKey     = "enable_experimental_restore_via_create"
	restoreViaCreateJSONKey = "enableExperimentalRestoreViaCreate"

	// RemediationContainerdVersion is the remediation for a containerd
	// version with a known unsafe restore path, or one the agent can't place.
	RemediationContainerdVersion = "run containerd 2.0, 2.2.7 or later 2.2, 2.3.4 or later 2.3, or 2.4 or later, " +
		"and restart it; the agent checks the node again when containerd restarts"
	// RemediationRestoreViaCreate is the remediation for a containerd that
	// runs with enable_experimental_restore_via_create on.
	RemediationRestoreViaCreate = "remove enable_experimental_restore_via_create from containerd's configuration " +
		"(or set it to false) and restart containerd; crictl info shows the value containerd runs with, " +
		"and the agent checks the node again when containerd restarts"
	// RemediationCRIConfig is the remediation for a containerd whose CRI
	// configuration doesn't tell whether that option is on.
	RemediationCRIConfig = "check what containerd reports in crictl info, or run containerd 2.0, 2.2.7 or later 2.2, " +
		"2.3.4 or later 2.3, or 2.4 or later; the agent checks the node again when containerd restarts"
	// RemediationPostureProbe is the remediation while the agent can't
	// reach containerd to check it.
	RemediationPostureProbe = "verify containerd is running and accessible; the agent tries again every 10s"

	// containerdQueryTimeout bounds each question the agent asks
	// containerd.
	containerdQueryTimeout = 5 * time.Second
)

// ErrUnsafeRestorePath marks a node whose containerd has a known unsafe
// restore path (C10 R4), or one the agent can't rule out.
var ErrUnsafeRestorePath = errors.New("containerd has a known unsafe restore path")

// containerdVersion is a containerd release version.
type containerdVersion struct {
	major, minor, patch int
	// preRelease marks an alpha, beta, release candidate or development
	// build of that version, which comes before it.
	preRelease bool
}

func (v containerdVersion) String() string {
	return fmt.Sprintf("%d.%d.%d", v.major, v.minor, v.patch)
}

// restoreViaCreateAlwaysOn reports whether containerd v restores checkpoints
// through CreateContainer with no way to turn it off: 2.1.0 to 2.2.6, and
// 2.3.0 to 2.3.3.
func (v containerdVersion) restoreViaCreateAlwaysOn() bool {
	if v.major != 2 {
		return false
	}
	switch v.minor {
	case 1:
		return true
	case 2:
		return v.patch < 7
	case 3:
		return v.patch < 4
	}
	return false
}

// hasRestoreViaCreateOption reports whether containerd v has the option
// that turns restore through CreateContainer back on: 2.2.7 and later 2.2,
// and 2.3.4 and later 2.3.
func (v containerdVersion) hasRestoreViaCreateOption() bool {
	return v.major == 2 && ((v.minor == 2 && v.patch >= 7) || (v.minor == 3 && v.patch >= 4))
}

var containerdVersionPattern = regexp.MustCompile(`^(\d+)\.(\d+)\.(\d+)(.*)$`)

// preReleaseWords start the suffix of a pre-release or development build:
// "2.2.7-rc.0", "2.3.0-beta.2-12-gabcdef0", "2.4.0-snapshot".
var preReleaseWords = []string{"alpha", "beta", "rc", "pre", "dev", "snapshot", "test", "nightly"}

// parseContainerdVersion parses the version containerd reports through its
// version API ("v2.2.7"), or the kubelet's form of it ("containerd://2.2.7").
// Build metadata after "+" is dropped, except "+unknown", which containerd
// reports when it was built without release version information and which
// marks a development build. Any other suffix is dropped too, such as a
// vendor's ("2.2.7-gke.1", "2.2.7-0ubuntu1"): a vendor build is judged by the
// release it says it's built from. A suffix that starts with one of
// preReleaseWords marks a pre-release.
func parseContainerdVersion(s string) (containerdVersion, error) {
	v := strings.TrimSpace(s)
	v = strings.TrimPrefix(v, "containerd://")
	v = strings.TrimPrefix(strings.TrimPrefix(v, "v"), "V")
	devBuild := false
	if i := strings.IndexByte(v, '+'); i >= 0 {
		devBuild = strings.EqualFold(v[i+1:], "unknown")
		v = v[:i]
	}
	m := containerdVersionPattern.FindStringSubmatch(v)
	if m == nil {
		return containerdVersion{}, fmt.Errorf("unrecognized containerd version %q", s)
	}
	var n [3]int
	for i := range n {
		x, err := strconv.Atoi(m[i+1])
		if err != nil {
			return containerdVersion{}, fmt.Errorf("unrecognized containerd version %q", s)
		}
		n[i] = x
	}
	suffix := strings.ToLower(strings.TrimLeft(m[4], "-.~_"))
	pre := devBuild
	for _, w := range preReleaseWords {
		if strings.HasPrefix(suffix, w) {
			pre = true
			break
		}
	}
	return containerdVersion{major: n[0], minor: n[1], patch: n[2], preRelease: pre}, nil
}

// versionPosture judges containerd's version for a known unsafe restore path
// (C10 R4). It refuses what it can't place against the advisory: a version
// it can't parse, a pre-release (which may predate the fix, or come before
// the release that a range starts at), and containerd 1.x, which the engine
// doesn't support.
func versionPosture(raw string) (safe bool, reason, remediation string) {
	v, err := parseContainerdVersion(raw)
	switch {
	case err != nil:
		return false, fmt.Sprintf("containerd version %q isn't one the agent recognizes, so it can't rule out a known unsafe restore path (%s)",
			truncate(strings.TrimSpace(raw), 64), restoreViaCreateAdvisory), RemediationContainerdVersion
	case v.major < 2:
		return false, fmt.Sprintf("containerd %s is older than 2.0, which the CRIU engine doesn't support", v), RemediationContainerdVersion
	case v.preRelease:
		return false, fmt.Sprintf("containerd %s is a pre-release of %s, so the agent can't tell whether it has the fix for a known unsafe restore path (%s)",
			truncate(strings.TrimSpace(raw), 64), v, restoreViaCreateAdvisory), RemediationContainerdVersion
	case v.restoreViaCreateAlwaysOn():
		return false, fmt.Sprintf("containerd %s has a known unsafe restore path (%s: restore through CreateContainer, which this version can't turn off)",
			v, restoreViaCreateAdvisory), RemediationContainerdVersion
	}
	return true, "", ""
}

// evaluateRestorePosture is the verdict on a containerd that reports the
// given version and CRI configuration (C10 R4). The option counts on any
// version that reports it, so a vendor build that carries it is judged by it
// too, and a release that has the option has to report it.
func evaluateRestorePosture(version, criConfig string) (safe bool, reason, remediation string) {
	if ok, r, rem := versionPosture(version); !ok {
		return false, r, rem
	}
	v, _ := parseContainerdVersion(version)
	on, present, err := restoreViaCreateInCRIConfig(criConfig)
	switch {
	case err != nil:
		return false, truncate(fmt.Sprintf("can't read %s from containerd %s's CRI configuration, so the agent can't rule out a known unsafe restore path (%s): %v",
			restoreViaCreateKey, v, restoreViaCreateAdvisory, err), 250), RemediationCRIConfig
	case on:
		return false, fmt.Sprintf("containerd %s runs with %s = true, which turns on a known unsafe restore path (%s: restore through CreateContainer)",
			v, restoreViaCreateKey, restoreViaCreateAdvisory), RemediationRestoreViaCreate
	case !present && v.hasRestoreViaCreateOption():
		return false, fmt.Sprintf("containerd %s doesn't report %s in its CRI configuration, so the agent can't rule out a known unsafe restore path (%s)",
			v, restoreViaCreateKey, restoreViaCreateAdvisory), RemediationCRIConfig
	}
	return true, "", ""
}

// restoreViaCreateInCRIConfig reads enable_experimental_restore_via_create
// from the CRI configuration containerd reports: a JSON object, with the
// option as enableExperimentalRestoreViaCreate. present is false when it
// isn't there; a value that isn't a boolean is an error.
func restoreViaCreateInCRIConfig(criConfig string) (on, present bool, err error) {
	if strings.TrimSpace(criConfig) == "" {
		return false, false, errors.New("containerd reported no CRI configuration")
	}
	var cfg map[string]json.RawMessage
	if err := json.Unmarshal([]byte(criConfig), &cfg); err != nil {
		return false, false, fmt.Errorf("CRI configuration isn't a JSON object: %w", err)
	}
	raw, ok := cfg[restoreViaCreateJSONKey]
	if !ok {
		return false, false, nil
	}
	switch strings.TrimSpace(string(raw)) {
	case "true":
		return true, true, nil
	case "false":
		return false, true, nil
	}
	return false, true, fmt.Errorf("%s is %s, not a boolean", restoreViaCreateJSONKey, truncate(string(raw), 32))
}

// CheckRestorePosture checks the running containerd for a known unsafe
// restore path (C10 R4). It returns an error when it can't tell, for example
// while containerd restarts, and otherwise a verdict: safe, or not, with a
// reason and a remediation. It asks containerd for its version rather than
// reading the kubelet's report on the Node, which lags behind a containerd
// upgraded or downgraded in place.
func CheckRestorePosture(ctx context.Context, insp *ContainerdReadinessInspector) (safe bool, reason, remediation string, err error) {
	switch {
	case insp == nil:
		return false, "", "", errors.New("inspector is nil")
	case insp.GetVersion == nil:
		return false, "", "", errors.New("inspector GetVersion is nil")
	case insp.GetCRIConfig == nil:
		return false, "", "", errors.New("inspector GetCRIConfig is nil")
	}
	version, err := insp.GetVersion(ctx)
	if err != nil {
		return false, "", "", fmt.Errorf("containerd version: %w", err)
	}
	if ok, r, rem := versionPosture(version); !ok {
		return false, r, rem, nil
	}
	criConfig, err := insp.GetCRIConfig(ctx)
	if err != nil {
		return false, "", "", fmt.Errorf("containerd CRI status: %w", err)
	}
	safe, reason, remediation = evaluateRestorePosture(version, criConfig)
	return safe, reason, remediation, nil
}

// containerdClientVersion asks containerd for its version through c, its
// version API.
func containerdClientVersion(c interface {
	Version(context.Context) (containerd.Version, error)
}) func(context.Context) (string, error) {
	return func(ctx context.Context) (string, error) {
		ctx, cancel := context.WithTimeout(ctx, containerdQueryTimeout)
		defer cancel()
		v, err := c.Version(ctx)
		if err != nil {
			return "", err
		}
		return v.Version, nil
	}
}

// containerdCRIConfig asks containerd, over c's connection, for the CRI
// configuration it runs with.
func containerdCRIConfig(c interface{ Conn() any }) func(context.Context) (string, error) {
	return func(ctx context.Context) (string, error) {
		conn, ok := c.Conn().(grpc.ClientConnInterface)
		if !ok {
			return "", fmt.Errorf("containerd client connection is %T, not gRPC", c.Conn())
		}
		return criStatusConfig(ctx, runtimeapi.NewRuntimeServiceClient(conn))
	}
}

// criStatus is the CRI runtime service call the agent makes.
type criStatus interface {
	Status(ctx context.Context, in *runtimeapi.StatusRequest, opts ...grpc.CallOption) (*runtimeapi.StatusResponse, error)
}

// criStatusConfig returns the CRI configuration a CRI runtime runs with:
// the "config" of its verbose Status, as JSON (what crictl info shows).
func criStatusConfig(ctx context.Context, rs criStatus) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, containerdQueryTimeout)
	defer cancel()
	resp, err := rs.Status(ctx, &runtimeapi.StatusRequest{Verbose: true})
	if err != nil {
		return "", err
	}
	return resp.GetInfo()["config"], nil
}
