// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package quicraft

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"testing/iotest"
)

// TestOSSnapshotFS_MkdirTempMode: each call makes a directory of its own, with
// the mode of the snapshot tree. The reference directory is made under the
// same umask, so the test does not depend on it.
func TestOSSnapshotFS_MkdirTempMode(t *testing.T) {
	dir := t.TempDir()
	reference := filepath.Join(dir, "reference")
	if err := os.Mkdir(reference, 0o750); err != nil {
		t.Fatalf("make the reference directory: %v", err)
	}
	want, err := os.Stat(reference)
	if err != nil {
		t.Fatalf("stat the reference directory: %v", err)
	}

	var made [2]string
	for i := range made {
		made[i], err = osSnapshotFS{}.MkdirTemp(dir, "x-*")
		if err != nil {
			t.Fatalf("MkdirTemp call %d: %v", i+1, err)
		}
		got, err := os.Stat(made[i])
		if err != nil {
			t.Fatalf("stat the directory of call %d: %v", i+1, err)
		}
		if got.Mode() != want.Mode() {
			t.Errorf("call %d: mode = %v, want %v", i+1, got.Mode(), want.Mode())
		}
	}
	if made[0] == made[1] {
		t.Errorf("both calls returned %s", made[0])
	}
}

// renamePinsFS records, at each Rename, how many pins the barrier holds for
// every epoch a frame was sealed under.
type renamePinsFS struct {
	osSnapshotFS
	barrier *countingBarrier
	sealed  func() []uint64
	held    map[uint64]int
	renames int
}

func (f *renamePinsFS) Rename(oldPath, newPath string) error {
	f.renames++
	for _, epoch := range f.sealed() {
		f.held[epoch] = f.barrier.held(epoch)
	}
	return f.osSnapshotFS.Rename(oldPath, newPath)
}

// TestPinBalance_ReencryptSnapshotFileHoldsPinsAtRename: every epoch a frame
// of the new file is sealed under stays pinned until the file is published.
func TestPinBalance_ReencryptSnapshotFileHoldsPinsAtRename(t *testing.T) {
	inner := newRotatingMockBarrier(3, true)
	dst := newCountingBarrier(inner)
	fsys := &renamePinsFS{barrier: dst, held: map[uint64]int{}, sealed: func() []uint64 {
		inner.emu.Lock()
		defer inner.emu.Unlock()
		var epochs []uint64
		for epoch := range inner.used {
			epochs = append(epochs, epoch)
		}
		return epochs
	}}
	dir := t.TempDir()
	srcPath := writePlainSnapshot(t, dir)
	dstPath := filepath.Join(dir, "out", "snapshot.dat")

	if _, err := reencryptSnapshotFile(fsys, srcPath, dstPath, testSnapShardID, testSnapReplicaID,
		testSnapIndex, nil, dst); err != nil {
		t.Fatalf("reencryptSnapshotFile: %v", err)
	}
	if fsys.renames != 1 {
		t.Fatalf("%d renames, want 1", fsys.renames)
	}
	if len(fsys.held) < 2 {
		t.Fatalf("fixture: frames sealed under %d epochs, want at least 2: %s", len(fsys.held), dst.counts())
	}
	for epoch, held := range fsys.held {
		if held != 1 {
			t.Errorf("epoch %d had %d pins at the rename, want 1", epoch, held)
		}
	}
	dst.assertBalanced(t, "reencryptSnapshotFile after its rename")
}

// TestArtifactPayloadReader_SourceErrorAfterPayload: a source that fails with
// more than a trailer already read gives the caller its error and only payload
// bytes, never a complete artifact.
func TestArtifactPayloadReader_SourceErrorAfterPayload(t *testing.T) {
	payload := bytes.Repeat([]byte("0123456789abcdef"), 100<<10/16)
	var buf bytes.Buffer
	pw := newArtifactPayloadWriter(&buf, testArtifactHeader)
	if _, err := pw.Write(payload); err != nil {
		t.Fatalf("write payload: %v", err)
	}
	buf.Write(pw.trailer())

	errSource := errors.New("test: source failed")
	r := newArtifactPayloadReader(testArtifactHeader,
		io.MultiReader(bytes.NewReader(buf.Bytes()[:50<<10]), iotest.ErrReader(errSource)))
	got, err := io.ReadAll(r)
	if !errors.Is(err, errSource) {
		t.Errorf("ReadAll = %v, want the source error", err)
	}
	if len(got) == 0 || !bytes.HasPrefix(payload, got) {
		t.Errorf("read %d bytes that are not a non-empty prefix of the payload", len(got))
	}
}
