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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/pod-migration/engines/criu/internal/psengine/contract"
)

func createTestTar(t *testing.T, entries []tar.Header) string {
	t.Helper()
	dir := t.TempDir()
	tarPath := filepath.Join(dir, "test.tar")
	f, err := os.Create(tarPath)
	if err != nil {
		t.Fatalf("create tar: %v", err)
	}
	defer f.Close()

	tw := tar.NewWriter(f)
	defer tw.Close()

	for _, hdr := range entries {
		h := hdr
		if err := tw.WriteHeader(&h); err != nil {
			t.Fatalf("write tar header: %v", err)
		}
		if h.Size > 0 {
			buf := make([]byte, h.Size)
			if _, err := tw.Write(buf); err != nil {
				t.Fatalf("write tar body: %v", err)
			}
		}
	}
	return tarPath
}

func writeRawOldGNUSparseHeader(w io.Writer, name string, size int64, realSize int64) error {
	var blk [512]byte
	copy(blk[0:100], name)
	copy(blk[100:108], fmt.Sprintf("%07o\x00", 0o644))
	copy(blk[108:116], fmt.Sprintf("%07o\x00", 0))
	copy(blk[116:124], fmt.Sprintf("%07o\x00", 0))
	copy(blk[124:136], fmt.Sprintf("%011o\x00", size))
	copy(blk[136:148], fmt.Sprintf("%011o\x00", time.Now().Unix()))
	for i := 148; i < 156; i++ {
		blk[i] = ' '
	}
	blk[156] = tar.TypeGNUSparse
	copy(blk[257:265], "ustar  \x00")
	// sparse map entry 0: offset at 386:398, length at 398:410
	copy(blk[386:398], fmt.Sprintf("%011o\x00", 0))
	copy(blk[398:410], fmt.Sprintf("%011o\x00", size))
	// realSize at 483:495
	copy(blk[483:495], fmt.Sprintf("%011o\x00", realSize))
	var sum int64
	for _, b := range blk {
		sum += int64(b)
	}
	copy(blk[148:156], fmt.Sprintf("%06o\x00 ", sum))
	_, err := w.Write(blk[:])
	return err
}

func TestCheckpointTar_RejectsGNUSparse(t *testing.T) {
	dir := t.TempDir()
	tarPath := filepath.Join(dir, "gnu_sparse.tar")
	f, err := os.Create(tarPath)
	if err != nil {
		t.Fatalf("create tar: %v", err)
	}

	tw := tar.NewWriter(f)
	for _, name := range []string{"spec.dump", "config.dump", "checkpoint/pstree.img"} {
		if err := tw.WriteHeader(&tar.Header{
			Name:     name,
			Mode:     0o644,
			Typeflag: tar.TypeReg,
			Size:     5,
		}); err != nil {
			t.Fatalf("write header: %v", err)
		}
		if _, err := tw.Write([]byte("12345")); err != nil {
			t.Fatalf("write data: %v", err)
		}
	}
	if err := tw.Flush(); err != nil {
		t.Fatalf("flush tw: %v", err)
	}

	// Write raw OldGNU sparse header 'S' with realSize 1000 and payload size 5
	if err := writeRawOldGNUSparseHeader(f, "checkpoint/pages-1.img", 5, 1000); err != nil {
		t.Fatalf("write raw gnu sparse header: %v", err)
	}
	var dataPadded [512]byte
	copy(dataPadded[:], []byte("12345"))
	if _, err := f.Write(dataPadded[:]); err != nil {
		t.Fatalf("write data payload: %v", err)
	}

	// Two 512-byte zero blocks for tar EOF
	var zeroBlocks [1024]byte
	if _, err := f.Write(zeroBlocks[:]); err != nil {
		t.Fatalf("write tar eof: %v", err)
	}
	f.Close()

	valErr := validateCheckpointTarFile(tarPath)
	if valErr == nil {
		t.Fatalf("validateCheckpointTarFile accepted OldGNU sparse tar, want error")
	}
	if !errors.Is(valErr, contract.ErrArchiveRejected) || !strings.Contains(valErr.Error(), "sparse") {
		t.Fatalf("validateCheckpointTarFile error = %v, want ErrArchiveRejected mentioning 'sparse'", valErr)
	}

	dst := t.TempDir()
	_, extErr := extractCheckpoint(tarPath, dst)
	if extErr == nil {
		t.Fatalf("extractCheckpoint accepted OldGNU sparse tar, want error")
	}
	if !errors.Is(extErr, contract.ErrArchiveRejected) || !strings.Contains(extErr.Error(), "sparse") {
		t.Fatalf("extractCheckpoint error = %v, want ErrArchiveRejected mentioning 'sparse'", extErr)
	}
}

func writeRawTarHeader(w io.Writer, name string, typeflag byte, size int64) error {
	var blk [512]byte
	copy(blk[0:100], name)
	copy(blk[100:108], fmt.Sprintf("%07o\x00", 0o644))
	copy(blk[108:116], fmt.Sprintf("%07o\x00", 0))
	copy(blk[116:124], fmt.Sprintf("%07o\x00", 0))
	copy(blk[124:136], fmt.Sprintf("%011o\x00", size))
	copy(blk[136:148], fmt.Sprintf("%011o\x00", time.Now().Unix()))
	for i := 148; i < 156; i++ {
		blk[i] = ' '
	}
	blk[156] = typeflag
	copy(blk[257:263], "ustar\x00")
	copy(blk[263:265], "00")
	var sum int64
	for _, b := range blk {
		sum += int64(b)
	}
	copy(blk[148:156], fmt.Sprintf("%06o\x00 ", sum))
	_, err := w.Write(blk[:])
	return err
}

func TestCheckpointTar_RejectsPAXSparse(t *testing.T) {
	dir := t.TempDir()
	tarPath := filepath.Join(dir, "pax_sparse.tar")
	f, err := os.Create(tarPath)
	if err != nil {
		t.Fatalf("create tar: %v", err)
	}

	tw := tar.NewWriter(f)
	// Write standard valid headers first
	for _, name := range []string{"spec.dump", "config.dump", "checkpoint/pstree.img"} {
		if err := tw.WriteHeader(&tar.Header{
			Name:     name,
			Mode:     0o644,
			Typeflag: tar.TypeReg,
			Size:     5,
		}); err != nil {
			t.Fatalf("write header: %v", err)
		}
		if _, err := tw.Write([]byte("12345")); err != nil {
			t.Fatalf("write data: %v", err)
		}
	}
	if err := tw.Flush(); err != nil {
		t.Fatalf("flush tw: %v", err)
	}

	// Write raw PAX extended header 'x' directly to file
	paxPayload := []byte("24 GNU.sparse.size=1000\n")
	if err := writeRawTarHeader(f, "PaxHeaders.X/pages-1.img", tar.TypeXHeader, int64(len(paxPayload))); err != nil {
		t.Fatalf("write pax raw header: %v", err)
	}
	var paxPadded [512]byte
	copy(paxPadded[:], paxPayload)
	if _, err := f.Write(paxPadded[:]); err != nil {
		t.Fatalf("write pax payload: %v", err)
	}

	// Write raw regular file header and content
	if err := writeRawTarHeader(f, "checkpoint/pages-1.img", tar.TypeReg, 5); err != nil {
		t.Fatalf("write reg raw header: %v", err)
	}
	var regPadded [512]byte
	copy(regPadded[:], []byte("12345"))
	if _, err := f.Write(regPadded[:]); err != nil {
		t.Fatalf("write reg payload: %v", err)
	}

	// Two 512-byte zero blocks for tar EOF
	var zeroBlocks [1024]byte
	if _, err := f.Write(zeroBlocks[:]); err != nil {
		t.Fatalf("write tar eof: %v", err)
	}
	f.Close()

	if err := validateCheckpointTarFile(tarPath); !errors.Is(err, contract.ErrArchiveRejected) {
		t.Fatalf("validateCheckpointTarFile error = %v, want ErrArchiveRejected", err)
	}

	dst := t.TempDir()
	if _, err := extractCheckpoint(tarPath, dst); !errors.Is(err, contract.ErrArchiveRejected) {
		t.Fatalf("extractCheckpoint error = %v, want ErrArchiveRejected", err)
	}
}

func TestCheckpointTar_ValidExtract(t *testing.T) {
	dir := t.TempDir()
	tarPath := filepath.Join(dir, "valid.tar")
	f, err := os.Create(tarPath)
	if err != nil {
		t.Fatalf("create tar: %v", err)
	}
	tw := tar.NewWriter(f)
	if err := tw.WriteHeader(&tar.Header{Name: "checkpoint/", Mode: 0o755, Typeflag: tar.TypeDir}); err != nil {
		t.Fatalf("write dir header: %v", err)
	}
	files := map[string]string{
		"spec.dump":              "spec!",
		"config.dump":            "conf!",
		"checkpoint/pstree.img":  "tree!",
		"checkpoint/pages-1.img": "pages",
	}
	for _, name := range []string{"spec.dump", "config.dump", "checkpoint/pstree.img", "checkpoint/pages-1.img"} {
		body := files[name]
		if err := tw.WriteHeader(&tar.Header{
			Name:     name,
			Mode:     0o644,
			Typeflag: tar.TypeReg,
			Size:     int64(len(body)),
		}); err != nil {
			t.Fatalf("write header %s: %v", name, err)
		}
		if _, err := tw.Write([]byte(body)); err != nil {
			t.Fatalf("write body %s: %v", name, err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close file: %v", err)
	}

	if err := validateCheckpointTarFile(tarPath); err != nil {
		t.Fatalf("validateCheckpointTarFile rejected valid tar: %v", err)
	}

	dst := t.TempDir()
	entries, err := extractCheckpoint(tarPath, dst)
	if err != nil {
		t.Fatalf("extractCheckpoint failed on valid tar: %v", err)
	}
	if len(entries) != 5 {
		t.Fatalf("extractCheckpoint returned %d entries, want 5", len(entries))
	}
	for name, want := range files {
		got, err := os.ReadFile(filepath.Join(dst, name))
		if err != nil {
			t.Fatalf("read extracted %s: %v", name, err)
		}
		if string(got) != want {
			t.Fatalf("extracted %s = %q, want %q", name, string(got), want)
		}
	}
}

func baseCheckpointHeaders() []tar.Header {
	return []tar.Header{
		{Name: "spec.dump", Mode: 0o644, Typeflag: tar.TypeReg, Size: 5},
		{Name: "config.dump", Mode: 0o644, Typeflag: tar.TypeReg, Size: 5},
		{Name: "checkpoint/pstree.img", Mode: 0o644, Typeflag: tar.TypeReg, Size: 5},
		{Name: "checkpoint/pages-1.img", Mode: 0o644, Typeflag: tar.TypeReg, Size: 5},
	}
}

func TestCheckpointTar_RejectsOverEntryCap(t *testing.T) {
	orig := checkpointMaxEntries
	checkpointMaxEntries = 5
	t.Cleanup(func() { checkpointMaxEntries = orig })

	// Exact boundary (5 entries) must succeed.
	atCap := append(baseCheckpointHeaders(), tar.Header{
		Name: "checkpoint/core-1.img", Mode: 0o644, Typeflag: tar.TypeReg, Size: 5,
	})
	atCapPath := createTestTar(t, atCap)
	if err := validateCheckpointTarFile(atCapPath); err != nil {
		t.Fatalf("validateCheckpointTarFile rejected archive at entry cap: %v", err)
	}
	if _, err := extractCheckpoint(atCapPath, t.TempDir()); err != nil {
		t.Fatalf("extractCheckpoint rejected archive at entry cap: %v", err)
	}

	// Exceeding the cap (6 entries) must fail closed with ErrArchiveRejected.
	overCap := append(atCap, tar.Header{
		Name: "checkpoint/core-2.img", Mode: 0o644, Typeflag: tar.TypeReg, Size: 5,
	})
	overCapPath := createTestTar(t, overCap)

	valErr := validateCheckpointTarFile(overCapPath)
	if !errors.Is(valErr, contract.ErrArchiveRejected) || !strings.Contains(valErr.Error(), "checkpoint archive has more than 5 entries") {
		t.Fatalf("validateCheckpointTarFile err = %v, want ErrArchiveRejected with 'checkpoint archive has more than 5 entries'", valErr)
	}

	dst := t.TempDir()
	_, extErr := extractCheckpoint(overCapPath, dst)
	if !errors.Is(extErr, contract.ErrArchiveRejected) || !strings.Contains(extErr.Error(), "checkpoint archive has more than 5 entries") {
		t.Fatalf("extractCheckpoint err = %v, want ErrArchiveRejected with 'checkpoint archive has more than 5 entries'", extErr)
	}
	if _, err := os.Stat(filepath.Join(dst, "checkpoint/core-2.img")); !os.IsNotExist(err) {
		t.Fatalf("overflowing entry checkpoint/core-2.img was written to disk")
	}
}

func TestCheckpointTar_RejectsOverByteCap(t *testing.T) {
	orig := checkpointMaxBytes
	checkpointMaxBytes = 100
	t.Cleanup(func() { checkpointMaxBytes = orig })

	// Exact boundary (4 * 25 = 100 bytes) must succeed.
	atCap := []tar.Header{
		{Name: "spec.dump", Mode: 0o644, Typeflag: tar.TypeReg, Size: 25},
		{Name: "config.dump", Mode: 0o644, Typeflag: tar.TypeReg, Size: 25},
		{Name: "checkpoint/pstree.img", Mode: 0o644, Typeflag: tar.TypeReg, Size: 25},
		{Name: "checkpoint/pages-1.img", Mode: 0o644, Typeflag: tar.TypeReg, Size: 25},
	}
	atCapPath := createTestTar(t, atCap)
	if err := validateCheckpointTarFile(atCapPath); err != nil {
		t.Fatalf("validateCheckpointTarFile rejected archive at byte cap: %v", err)
	}
	if _, err := extractCheckpoint(atCapPath, t.TempDir()); err != nil {
		t.Fatalf("extractCheckpoint rejected archive at byte cap: %v", err)
	}

	// Cumulative overflow (100 + 1 = 101 bytes) must fail BEFORE writing the overflowing file.
	overCap := append(atCap, tar.Header{
		Name: "checkpoint/overflow.img", Mode: 0o644, Typeflag: tar.TypeReg, Size: 1,
	})
	overCapPath := createTestTar(t, overCap)

	valErr := validateCheckpointTarFile(overCapPath)
	if !errors.Is(valErr, contract.ErrArchiveRejected) || !strings.Contains(valErr.Error(), "checkpoint archive exceeds 100 bytes") {
		t.Fatalf("validateCheckpointTarFile err = %v, want ErrArchiveRejected with 'checkpoint archive exceeds 100 bytes'", valErr)
	}

	dst := t.TempDir()
	_, extErr := extractCheckpoint(overCapPath, dst)
	if !errors.Is(extErr, contract.ErrArchiveRejected) || !strings.Contains(extErr.Error(), "checkpoint archive exceeds 100 bytes") {
		t.Fatalf("extractCheckpoint err = %v, want ErrArchiveRejected with 'checkpoint archive exceeds 100 bytes'", extErr)
	}
	if _, err := os.Stat(filepath.Join(dst, "checkpoint/overflow.img")); !os.IsNotExist(err) {
		t.Fatalf("overflowing file checkpoint/overflow.img was written before byte cap check")
	}

	// Single entry larger than cap must fail before writing.
	singleOverPath := createTestTar(t, []tar.Header{
		{Name: "spec.dump", Mode: 0o644, Typeflag: tar.TypeReg, Size: 101},
	})
	singleDst := t.TempDir()
	if _, err := extractCheckpoint(singleOverPath, singleDst); !errors.Is(err, contract.ErrArchiveRejected) || !strings.Contains(err.Error(), "checkpoint archive exceeds 100 bytes") {
		t.Fatalf("extractCheckpoint single-entry overflow err = %v, want ErrArchiveRejected exceeding 100 bytes", err)
	}
	if _, err := os.Stat(filepath.Join(singleDst, "spec.dump")); !os.IsNotExist(err) {
		t.Fatalf("oversized file spec.dump was created on disk")
	}
}

func TestCheckpointTar_CounterOrderingOnReadError(t *testing.T) {
	orig := checkpointMaxEntries
	checkpointMaxEntries = 2
	t.Cleanup(func() { checkpointMaxEntries = orig })

	// Write 2 valid entries followed by corrupt non-zero bytes so the 3rd tr.Next()
	// returns a read/header error rather than io.EOF. The read error must be checked
	// BEFORE incrementing entryCount, so the error is "read checkpoint tar", not
	// "more than 2 entries".
	tarPath := filepath.Join(t.TempDir(), "corrupt_tail.tar")
	f, err := os.Create(tarPath)
	if err != nil {
		t.Fatal(err)
	}
	tw := tar.NewWriter(f)
	for _, name := range []string{"spec.dump", "config.dump"} {
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Typeflag: tar.TypeReg, Size: 3}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte("abc")); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Flush(); err != nil {
		t.Fatal(err)
	}
	var corruptBlock [512]byte
	for i := range corruptBlock {
		corruptBlock[i] = 0xFF
	}
	if _, err := f.Write(corruptBlock[:]); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	valErr := validateCheckpointTarFile(tarPath)
	if !errors.Is(valErr, contract.ErrArchiveRejected) || !strings.Contains(valErr.Error(), "read checkpoint tar") {
		t.Fatalf("validateCheckpointTarFile err = %v, want ErrArchiveRejected wrapping 'read checkpoint tar'", valErr)
	}
	if strings.Contains(valErr.Error(), "more than") {
		t.Fatalf("validateCheckpointTarFile misreported read error as entry limit: %v", valErr)
	}

	_, extErr := extractCheckpoint(tarPath, t.TempDir())
	if !errors.Is(extErr, contract.ErrArchiveRejected) || !strings.Contains(extErr.Error(), "read checkpoint tar") {
		t.Fatalf("extractCheckpoint err = %v, want ErrArchiveRejected wrapping 'read checkpoint tar'", extErr)
	}
	if strings.Contains(extErr.Error(), "more than") {
		t.Fatalf("extractCheckpoint misreported read error as entry limit: %v", extErr)
	}
}

func TestCheckpointTar_RejectsDisallowedEntries(t *testing.T) {
	cases := []struct {
		name       string
		badHeader  tar.Header
		wantErrSub string
	}{
		{
			name:       "symlink",
			badHeader:  tar.Header{Name: "checkpoint/evil-link", Mode: 0o777, Typeflag: tar.TypeSymlink, Linkname: "/etc/passwd"},
			wantErrSub: "unsupported tar entry type",
		},
		{
			name:       "hardlink",
			badHeader:  tar.Header{Name: "checkpoint/evil-hardlink", Mode: 0o644, Typeflag: tar.TypeLink, Linkname: "spec.dump"},
			wantErrSub: "unsupported tar entry type",
		},
		{
			name:       "character device",
			badHeader:  tar.Header{Name: "checkpoint/evil-char", Mode: 0o600, Typeflag: tar.TypeChar, Devmajor: 1, Devminor: 3},
			wantErrSub: "unsupported tar entry type",
		},
		{
			name:       "block device",
			badHeader:  tar.Header{Name: "checkpoint/evil-block", Mode: 0o600, Typeflag: tar.TypeBlock, Devmajor: 8, Devminor: 0},
			wantErrSub: "unsupported tar entry type",
		},
		{
			name:       "FIFO",
			badHeader:  tar.Header{Name: "checkpoint/evil-fifo", Mode: 0o600, Typeflag: tar.TypeFifo},
			wantErrSub: "unsupported tar entry type",
		},
		{
			name:       "parent directory traversal",
			badHeader:  tar.Header{Name: "../escape.txt", Mode: 0o644, Typeflag: tar.TypeReg, Size: 4},
			wantErrSub: "unsafe path",
		},
		{
			name:       "nested directory traversal",
			badHeader:  tar.Header{Name: "checkpoint/../../escape.txt", Mode: 0o644, Typeflag: tar.TypeReg, Size: 4},
			wantErrSub: "unsafe path",
		},
		{
			name:       "absolute path",
			badHeader:  tar.Header{Name: "/etc/evil.conf", Mode: 0o644, Typeflag: tar.TypeReg, Size: 4},
			wantErrSub: "unsafe path",
		},
		{
			name:       "regular file named dot",
			badHeader:  tar.Header{Name: ".", Mode: 0o644, Typeflag: tar.TypeReg, Size: 4},
			wantErrSub: "unsafe path",
		},
	}

	// Verify the unsabotaged baseline passes first.
	basePath := createTestTar(t, baseCheckpointHeaders())
	if err := validateCheckpointTarFile(basePath); err != nil {
		t.Fatalf("baseline tar failed validation: %v", err)
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			headers := append(baseCheckpointHeaders(), tc.badHeader)
			tarPath := createTestTar(t, headers)

			valErr := validateCheckpointTarFile(tarPath)
			if !errors.Is(valErr, contract.ErrArchiveRejected) || !strings.Contains(valErr.Error(), tc.wantErrSub) {
				t.Fatalf("validateCheckpointTarFile(%s) err = %v, want ErrArchiveRejected mentioning %q", tc.name, valErr, tc.wantErrSub)
			}

			parent := t.TempDir()
			dst := filepath.Join(parent, "extracted")
			_, extErr := extractCheckpoint(tarPath, dst)
			if !errors.Is(extErr, contract.ErrArchiveRejected) || !strings.Contains(extErr.Error(), tc.wantErrSub) {
				t.Fatalf("extractCheckpoint(%s) err = %v, want ErrArchiveRejected mentioning %q", tc.name, extErr, tc.wantErrSub)
			}
			if _, err := os.Stat(filepath.Join(parent, "escape.txt")); !os.IsNotExist(err) {
				t.Fatalf("path traversal created file outside destination directory")
			}
		})
	}
}

func TestMaxBytesReader(t *testing.T) {
	cases := []struct {
		name      string
		payload   []byte
		limit     int64
		bufSize   int
		wantErr   bool
		wantBytes int
	}{
		{name: "exact limit accepted", payload: bytes.Repeat([]byte("a"), 10), limit: 10, bufSize: 64, wantErr: false, wantBytes: 10},
		{name: "one byte over rejected", payload: bytes.Repeat([]byte("a"), 11), limit: 10, bufSize: 64, wantErr: true},
		{name: "chunked read exact limit accepted", payload: bytes.Repeat([]byte("b"), 10), limit: 10, bufSize: 3, wantErr: false, wantBytes: 10},
		{name: "chunked read one byte over rejected", payload: bytes.Repeat([]byte("b"), 11), limit: 10, bufSize: 3, wantErr: true},
		{name: "zero limit empty accepted", payload: nil, limit: 0, bufSize: 8, wantErr: false, wantBytes: 0},
		{name: "zero limit one byte rejected", payload: []byte("x"), limit: 0, bufSize: 8, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := &maxBytesReader{r: bytes.NewReader(tc.payload), max: tc.limit, name: "test stream"}
			buf := make([]byte, tc.bufSize)
			var total int
			var gotErr error
			for {
				n, err := r.Read(buf)
				total += n
				if err == io.EOF {
					break
				}
				if err != nil {
					gotErr = err
					break
				}
			}
			if tc.wantErr {
				if !errors.Is(gotErr, contract.ErrArchiveRejected) {
					t.Fatalf("err = %v, want ErrArchiveRejected", gotErr)
				}
				return
			}
			if gotErr != nil {
				t.Fatalf("unexpected err: %v", gotErr)
			}
			if total != tc.wantBytes {
				t.Fatalf("read %d bytes, want %d", total, tc.wantBytes)
			}
		})
	}
}

func TestCheckpointTar_RejectsOversizedRawStream(t *testing.T) {
	origEntries := checkpointMaxEntries
	origBytes := checkpointMaxBytes
	checkpointMaxEntries = 1
	checkpointMaxBytes = 100
	t.Cleanup(func() {
		checkpointMaxEntries = origEntries
		checkpointMaxBytes = origBytes
	})

	// Build a tar with a single 0-byte file whose PAX extended header exceeds
	// rawTarReadLimit(100, 1) = 100 + 3*64 KiB, proving the raw stream cap
	// blocks oversized framing/PAX headers.
	tarPath := filepath.Join(t.TempDir(), "giant_pax.tar")
	f, err := os.Create(tarPath)
	if err != nil {
		t.Fatal(err)
	}
	tw := tar.NewWriter(f)
	if err := tw.WriteHeader(&tar.Header{
		Name:       "spec.dump",
		Mode:       0o644,
		Typeflag:   tar.TypeReg,
		Size:       0,
		PAXRecords: map[string]string{"comment": strings.Repeat("x", 256*1024)},
	}); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	if err := validateCheckpointTarFile(tarPath); !errors.Is(err, contract.ErrArchiveRejected) || !strings.Contains(err.Error(), "checkpoint archive stream exceeds") {
		t.Fatalf("validateCheckpointTarFile err = %v, want ErrArchiveRejected exceeding stream limit", err)
	}
	if _, err := extractCheckpoint(tarPath, t.TempDir()); !errors.Is(err, contract.ErrArchiveRejected) || !strings.Contains(err.Error(), "checkpoint archive stream exceeds") {
		t.Fatalf("extractCheckpoint err = %v, want ErrArchiveRejected exceeding stream limit", err)
	}
}

func TestCheckpointTar_RejectsTruncatedEntryBody(t *testing.T) {
	tarPath := filepath.Join(t.TempDir(), "truncated.tar")
	f, err := os.Create(tarPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeRawTarHeader(f, "spec.dump", tar.TypeReg, 50); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("short-body")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	if err := validateCheckpointTarFile(tarPath); !errors.Is(err, contract.ErrArchiveRejected) {
		t.Fatalf("validateCheckpointTarFile err = %v, want ErrArchiveRejected", err)
	}
	if _, err := extractCheckpoint(tarPath, t.TempDir()); !errors.Is(err, contract.ErrArchiveRejected) {
		t.Fatalf("extractCheckpoint err = %v, want ErrArchiveRejected", err)
	}
}

func TestKubeletCheckpoint_DetectsContainerdCachedCRIUFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte(`{"message":"checkpoint failed: criu binary not found in shim path or system PATH"}`))
	}))
	defer srv.Close()

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("fake-token"), 0o600); err != nil {
		t.Fatalf("write token: %v", err)
	}

	kc := &kubeletCheckpoint{
		TokenPath: tokenFile,
		Endpoint:  srv.URL,
		Client:    srv.Client(),
	}

	_, err := kc.checkpoint(context.Background(), "default", "pod-1", "container-1")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !errors.Is(err, ErrContainerdCachedCRIU) {
		t.Fatalf("expected ErrContainerdCachedCRIU, got: %v", err)
	}

	// Verify that arbitrary errors mentioning CheckCriu without the verified string are not classified as ErrContainerdCachedCRIU.
	srvOther := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte(`{"message":"internal error in CheckCriu helper: connection reset"}`))
	}))
	defer srvOther.Close()

	kcOther := &kubeletCheckpoint{
		TokenPath: tokenFile,
		Endpoint:  srvOther.URL,
		Client:    srvOther.Client(),
	}

	_, errOther := kcOther.checkpoint(context.Background(), "default", "pod-1", "container-1")
	if errOther == nil {
		t.Fatal("expected error, got nil")
	}
	if errors.Is(errOther, ErrContainerdCachedCRIU) {
		t.Fatalf("did not expect ErrContainerdCachedCRIU for generic error, got: %v", errOther)
	}
}
