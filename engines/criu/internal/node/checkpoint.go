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
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gke-labs/pod-migration/engines/criu/internal/psengine/contract"
)

// ErrContainerdCachedCRIU indicates that containerd ran a CheckpointContainer call before
// CRIU was discoverable on its PATH and cached the failure in sync.Once.
var ErrContainerdCachedCRIU = errors.New("containerd cached failed CRIU lookup; restart containerd to clear")

// kubeletCheckpoint drives POST /checkpoint/{ns}/{pod}/{container} on the
// node-local kubelet (agent runs hostNetwork, so localhost:10250) using the
// mounted ServiceAccount token (RBAC: nodes/checkpoint create only).
type kubeletCheckpoint struct {
	TokenPath string // default /var/run/secrets/kubernetes.io/serviceaccount/token
	Endpoint  string // default https://localhost:10250
	Client    *http.Client
	// CheckpointDir is where the kubelet writes checkpoint tars; the agent
	// mounts it at the same path. Empty means kubeletCheckpointsDir.
	CheckpointDir string
}

// kubeletCheckpointsDir is the kubelet's default checkpoints directory, which
// the agent's DaemonSet mounts at the same path.
const kubeletCheckpointsDir = "/var/lib/kubelet/checkpoints"

func (k *kubeletCheckpoint) checkpointDir() string {
	if k == nil || k.CheckpointDir == "" {
		return kubeletCheckpointsDir
	}
	return filepath.Clean(k.CheckpointDir)
}

// kubeletCheckpointTimeout outlasts the kubelet's own deadline on the CRI
// checkpoint call (its --runtime-request-timeout, 2 min by default), with a
// margin for the response. The kubelet runs that call on the request's
// context, so a client that gives up first cancels it while the dump keeps
// running with the source frozen, and the agent would hear back before the
// source runs again (#106). A kubelet configured with a longer runtime
// request timeout than this brings that back.
const kubeletCheckpointTimeout = 150 * time.Second

func newKubeletCheckpoint() *kubeletCheckpoint {
	return &kubeletCheckpoint{
		TokenPath:     "/var/run/secrets/kubernetes.io/serviceaccount/token",
		Endpoint:      "https://localhost:10250",
		CheckpointDir: kubeletCheckpointsDir,
		Client: &http.Client{
			Timeout: kubeletCheckpointTimeout,
			// kubelet serves a self-signed serving cert; authn is the bearer
			// token, authz is nodes/checkpoint.
			Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}},
		},
	}
}

// checkpointTimeoutError marks a checkpoint call that ran out of time: the
// client's timeout, or the kubelet's CRI deadline. The dump may still be
// running, and past the CRI deadline containerd can leave the source frozen
// until it is resumed by hand (#106). Callers find it through
// errors.As(err, &interface{ Timeout() bool }).
type checkpointTimeoutError struct{ err error }

func (e *checkpointTimeoutError) Error() string { return e.err.Error() }
func (e *checkpointTimeoutError) Unwrap() error { return e.err }
func (e *checkpointTimeoutError) Timeout() bool { return true }

type checkpointResult struct {
	TarPath    string
	TarBytes   int64
	DurationMs int64
	HTTPStatus int
}

func (k *kubeletCheckpoint) checkpoint(ctx context.Context, ns, pod, container string) (*checkpointResult, error) {
	token, err := os.ReadFile(k.TokenPath)
	if err != nil {
		return nil, fmt.Errorf("read SA token: %w", err)
	}
	url := fmt.Sprintf("%s/checkpoint/%s/%s/%s", k.Endpoint, ns, pod, container)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))

	start := time.Now()
	resp, err := k.Client.Do(req)
	if err != nil {
		err = fmt.Errorf("kubelet checkpoint: %w", err)
		var te interface{ Timeout() bool }
		if errors.As(err, &te) && te.Timeout() {
			return nil, &checkpointTimeoutError{err}
		}
		return nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	res := &checkpointResult{DurationMs: time.Since(start).Milliseconds(), HTTPStatus: resp.StatusCode}
	if resp.StatusCode != http.StatusOK {
		bodyStr := string(body)
		if strings.Contains(bodyStr, "criu binary not found in shim path or system PATH") {
			return res, fmt.Errorf("%w (kubelet HTTP %d: %s)", ErrContainerdCachedCRIU, resp.StatusCode, truncate(bodyStr, 300))
		}
		err := fmt.Errorf("kubelet checkpoint HTTP %d: %s", resp.StatusCode, truncate(bodyStr, 300))
		// The kubelet reports its CRI deadline as a gRPC DeadlineExceeded
		// inside a 500.
		if resp.StatusCode == http.StatusInternalServerError &&
			(strings.Contains(bodyStr, "DeadlineExceeded") || strings.Contains(bodyStr, "context deadline exceeded")) {
			return res, &checkpointTimeoutError{err}
		}
		return res, err
	}
	var out struct {
		Items []string `json:"items"`
	}
	if err := json.Unmarshal(body, &out); err != nil || len(out.Items) == 0 {
		return res, fmt.Errorf("kubelet checkpoint: unparseable response %q", truncate(string(body), 300))
	}
	res.TarPath = out.Items[0]
	if fi, err := os.Stat(res.TarPath); err == nil {
		res.TarBytes = fi.Size()
	}
	return res, nil
}

const (
	// DefaultCheckpointMaxEntries is the maximum number of tar entries allowed
	// in checkpoint.tar (C10 R6).
	DefaultCheckpointMaxEntries = 4096
	// DefaultCheckpointMaxBytes is the maximum total unpacked payload bytes
	// allowed in checkpoint.tar (C10 R6), shared with the download cap.
	DefaultCheckpointMaxBytes = contract.MaxCheckpointTarBytes
	// DefaultCheckpointMaxNameBytes is the longest entry name or link name
	// allowed in checkpoint.tar (C10 R6). 4096 is Linux's PATH_MAX.
	DefaultCheckpointMaxNameBytes = 4096
	// DefaultCheckpointMaxHeaderMetaBytes is the most header metadata (entry
	// names, link names, and PAX record keys and values) allowed in
	// checkpoint.tar, summed over all entries (C10 R6). The entry names stay
	// in memory until the whole archive has been read.
	DefaultCheckpointMaxHeaderMetaBytes int64 = 1 << 20

	// checkpointTarOverheadPerEntry is the raw tar framing (headers, PAX
	// records, 512-byte padding) allowed per entry when bounding the raw
	// stream, so oversized extended headers can't get past the payload byte
	// cap. It is summed into one stream limit, not enforced per entry; header
	// metadata has its own cap.
	checkpointTarOverheadPerEntry int64 = 64 << 10
)

// Package-level unpack limits that unit tests may override with small values.
var (
	checkpointMaxEntries         = DefaultCheckpointMaxEntries
	checkpointMaxBytes           = DefaultCheckpointMaxBytes
	checkpointMaxNameBytes       = DefaultCheckpointMaxNameBytes
	checkpointMaxHeaderMetaBytes = DefaultCheckpointMaxHeaderMetaBytes
)

// maxBytesReader wraps r and fails closed with contract.ErrArchiveRejected once
// more than max bytes have been read from it.
type maxBytesReader struct {
	r    io.Reader
	n    int64
	max  int64
	name string
}

func (m *maxBytesReader) Read(p []byte) (int, error) {
	if m.max < 0 || m.n > m.max {
		return 0, fmt.Errorf("%w: %s exceeds %d bytes", contract.ErrArchiveRejected, m.name, m.max)
	}
	rem := m.max - m.n
	if rem < math.MaxInt64 && int64(len(p)) > rem+1 {
		p = p[:rem+1]
	}
	n, err := m.r.Read(p)
	m.n += int64(n)
	if m.n > m.max {
		return 0, fmt.Errorf("%w: %s exceeds %d bytes", contract.ErrArchiveRejected, m.name, m.max)
	}
	return n, err
}

func rawTarReadLimit(maxBytes int64, maxEntries int) int64 {
	if maxBytes < 0 {
		return 0
	}
	entries := int64(maxEntries)
	if entries < 0 {
		entries = 0
	}
	overhead := (entries + 2) * checkpointTarOverheadPerEntry
	if maxBytes > math.MaxInt64-overhead {
		return math.MaxInt64
	}
	return maxBytes + overhead
}

// tarHeaderMetaBytes is the header metadata an entry carries: its name, its
// link name, and the keys and values of its PAX records. Readers keep some of
// it until the whole archive has been read (the entry list here; directory
// headers and entry paths in containerd's archive.Apply), so C10 R6 caps the
// sum over all entries.
func tarHeaderMetaBytes(hdr *tar.Header) int64 {
	n := int64(len(hdr.Name)) + int64(len(hdr.Linkname))
	for k, v := range hdr.PAXRecords {
		n += int64(len(k)) + int64(len(v))
	}
	return n
}

// checkTarHeaderNames fails closed when an entry's name or link name, as read
// or as written in its PAX path and linkpath records, is longer than maxBytes.
// The PAX records are checked too because a reader may clean the name before
// a filter sees it (containerd's archive.Apply does). Errors quote only the
// start of the name.
func checkTarHeaderNames(hdr *tar.Header, maxBytes int, archive string) error {
	for _, f := range []struct{ what, val string }{
		{"name", hdr.Name},
		{"link name", hdr.Linkname},
		{"PAX path", hdr.PAXRecords["path"]},
		{"PAX linkpath", hdr.PAXRecords["linkpath"]},
	} {
		if len(f.val) > maxBytes {
			return fmt.Errorf("%w: %s entry %q has a %d-byte %s, exceeding %d bytes",
				contract.ErrArchiveRejected, archive, truncate(hdr.Name, 64), len(f.val), f.what, maxBytes)
		}
	}
	return nil
}

func checkSafeTarHeader(hdr *tar.Header, maxNameBytes int) error {
	// First, so the errors below quote a name of bounded length.
	if err := checkTarHeaderNames(hdr, maxNameBytes, "checkpoint archive"); err != nil {
		return err
	}
	name := filepath.Clean(hdr.Name)
	if strings.HasPrefix(name, "..") || filepath.IsAbs(name) {
		return fmt.Errorf("%w: checkpoint tar has unsafe path %q", contract.ErrArchiveRejected, hdr.Name)
	}
	if hdr.Typeflag == tar.TypeGNUSparse {
		return fmt.Errorf("%w: sparse tar entry %q not supported", contract.ErrArchiveRejected, hdr.Name)
	}
	if hdr.Typeflag != tar.TypeDir && hdr.Typeflag != tar.TypeReg {
		return fmt.Errorf("%w: unsupported tar entry type %q for %q", contract.ErrArchiveRejected, hdr.Typeflag, hdr.Name)
	}
	if hdr.Typeflag == tar.TypeReg && name == "." {
		return fmt.Errorf("%w: checkpoint tar has unsafe path %q", contract.ErrArchiveRejected, hdr.Name)
	}
	for k := range hdr.PAXRecords {
		if strings.HasPrefix(k, "GNU.sparse.") || k == "GNU.sparse" {
			return fmt.Errorf("%w: PAX sparse tar entry %q not supported", contract.ErrArchiveRejected, hdr.Name)
		}
	}
	return nil
}

// validateCheckpointTarFile lists the tar's entries and verifies that the
// required CRIU checkpoint files are present without extracting.
func validateCheckpointTarFile(tarPath string) error {
	f, err := os.Open(tarPath)
	if err != nil {
		return err
	}
	defer f.Close()
	maxEntries := checkpointMaxEntries
	maxBytes := checkpointMaxBytes
	maxNameBytes := checkpointMaxNameBytes
	maxHeaderMeta := checkpointMaxHeaderMetaBytes
	var entries []string
	tr := tar.NewReader(&maxBytesReader{
		r:    f,
		max:  rawTarReadLimit(maxBytes, maxEntries),
		name: "checkpoint archive stream",
	})
	var entryCount int
	var totalBytes, headerMeta int64
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			if errors.Is(err, contract.ErrArchiveRejected) {
				return err
			}
			return fmt.Errorf("%w: read checkpoint tar: %w", contract.ErrArchiveRejected, err)
		}
		entryCount++
		if entryCount > maxEntries {
			return fmt.Errorf("%w: checkpoint archive has more than %d entries", contract.ErrArchiveRejected, maxEntries)
		}
		if err := checkSafeTarHeader(hdr, maxNameBytes); err != nil {
			return err
		}
		meta := tarHeaderMetaBytes(hdr)
		if meta > maxHeaderMeta-headerMeta {
			return fmt.Errorf("%w: checkpoint archive header metadata exceeds %d bytes", contract.ErrArchiveRejected, maxHeaderMeta)
		}
		headerMeta += meta
		if hdr.Size < 0 {
			return fmt.Errorf("%w: checkpoint archive entry %q has negative size %d", contract.ErrArchiveRejected, hdr.Name, hdr.Size)
		}
		if hdr.Size > maxBytes-totalBytes {
			return fmt.Errorf("%w: checkpoint archive exceeds %d bytes", contract.ErrArchiveRejected, maxBytes)
		}
		totalBytes += hdr.Size
		// A copy: a name read from a PAX record points into the whole
		// extended header, and the entry list outlives it.
		entries = append(entries, strings.Clone(hdr.Name))
	}
	return ValidateCheckpointTar(entries)
}

// extractCheckpoint validates the tar and unpacks it into dst, returning the
// entry list.
func extractCheckpoint(tarPath, dst string) ([]string, error) {
	f, err := os.Open(tarPath)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	maxEntries := checkpointMaxEntries
	maxBytes := checkpointMaxBytes
	maxNameBytes := checkpointMaxNameBytes
	maxHeaderMeta := checkpointMaxHeaderMetaBytes
	var entries []string
	tr := tar.NewReader(&maxBytesReader{
		r:    f,
		max:  rawTarReadLimit(maxBytes, maxEntries),
		name: "checkpoint archive stream",
	})
	var entryCount int
	var totalBytes, headerMeta int64
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			if errors.Is(err, contract.ErrArchiveRejected) {
				return entries, err
			}
			return entries, fmt.Errorf("%w: read checkpoint tar: %w", contract.ErrArchiveRejected, err)
		}
		entryCount++
		if entryCount > maxEntries {
			return entries, fmt.Errorf("%w: checkpoint archive has more than %d entries", contract.ErrArchiveRejected, maxEntries)
		}
		if err := checkSafeTarHeader(hdr, maxNameBytes); err != nil {
			return entries, err
		}
		meta := tarHeaderMetaBytes(hdr)
		if meta > maxHeaderMeta-headerMeta {
			return entries, fmt.Errorf("%w: checkpoint archive header metadata exceeds %d bytes", contract.ErrArchiveRejected, maxHeaderMeta)
		}
		headerMeta += meta
		if hdr.Size < 0 {
			return entries, fmt.Errorf("%w: checkpoint archive entry %q has negative size %d", contract.ErrArchiveRejected, hdr.Name, hdr.Size)
		}
		if hdr.Size > maxBytes-totalBytes {
			return entries, fmt.Errorf("%w: checkpoint archive exceeds %d bytes", contract.ErrArchiveRejected, maxBytes)
		}
		totalBytes += hdr.Size
		name := filepath.Clean(hdr.Name)
		// A copy: a name read from a PAX record points into the whole
		// extended header, and the entry list outlives it.
		entries = append(entries, strings.Clone(hdr.Name))
		target := filepath.Join(dst, name)
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				return entries, err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return entries, err
			}
			w, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, os.FileMode(hdr.Mode)&0o777)
			if err != nil {
				return entries, err
			}
			if _, err := io.Copy(w, tr); err != nil {
				_ = w.Close()
				if errors.Is(err, contract.ErrArchiveRejected) {
					return entries, err
				}
				if errors.Is(err, io.ErrUnexpectedEOF) {
					return entries, fmt.Errorf("%w: read checkpoint tar entry %q: %w", contract.ErrArchiveRejected, hdr.Name, err)
				}
				return entries, err
			}
			if err := w.Close(); err != nil {
				return entries, err
			}
		}
	}
	if err := ValidateCheckpointTar(entries); err != nil {
		return entries, err
	}
	return entries, nil
}

// truncate shortens s to at most n bytes plus an ellipsis, cutting at a rune
// boundary so the result stays valid UTF-8.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + "…"
}
