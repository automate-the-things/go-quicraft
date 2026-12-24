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
	"math"
	"os"
	"path/filepath"
	"testing"
)

// requireNoIdentityTemp fails the test when dir holds a temporary identity file.
func requireNoIdentityTemp(t *testing.T, dir string) {
	t.Helper()
	tmp := filepath.Join(dir, hostIdentityTempFileName)
	if _, err := os.Lstat(tmp); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the temporary identity file is still there (stat err %v): %s", err, tmp)
	}
}

// TestNewHost_LeftoverIdentityTempIsReplaced: a crash during the first start
// can leave the temporary identity file behind without a record. The next
// start overwrites all of it, so none of its bytes reach the record.
func TestNewHost_LeftoverIdentityTempIsReplaced(t *testing.T) {
	walDir, nodeDir := t.TempDir(), t.TempDir()
	longest := hostIdentityHeaderSize + math.MaxUint16 + hostIdentityTrailerSize
	leftover := bytes.Repeat([]byte{0xa5}, longest+1)
	if err := os.WriteFile(filepath.Join(nodeDir, hostIdentityTempFileName), leftover, hostIDFilePerms); err != nil {
		t.Fatalf("write the leftover temporary file: %v", err)
	}

	h, err := newDirLockTestHost(t, walDir, nodeDir, 41)
	if err != nil {
		t.Fatalf("NewHost over a leftover temporary identity file: %v", err)
	}
	t.Cleanup(func() { _ = h.Close() })
	data, err := os.ReadFile(filepath.Join(nodeDir, hostIdentityFileName))
	if err != nil {
		t.Fatalf("read the identity record: %v", err)
	}
	id, err := parseHostIdentity(data)
	if err != nil {
		t.Fatalf("parse the published identity record of %d bytes: %v", len(data), err)
	}
	if id.deploymentID != 41 {
		t.Fatalf("the identity record holds deployment ID %d, want 41", id.deploymentID)
	}
	requireNoIdentityTemp(t, nodeDir)
	mustCloseHost(t, h)

	again, err := newDirLockTestHost(t, walDir, nodeDir, 41)
	if err != nil {
		t.Fatalf("second NewHost under the same DeploymentID: %v", err)
	}
	mustCloseHost(t, again)

	other, err := newDirLockTestHost(t, walDir, nodeDir, 42)
	if err == nil {
		_ = other.Close()
	}
	if !errors.Is(err, ErrHostIdentityMismatch) {
		t.Fatalf("NewHost under another DeploymentID: err = %v, want %v", err, ErrHostIdentityMismatch)
	}
}

// TestWriteHostIdentity_FailedPublishRemovesItsTemp: when the record cannot be
// renamed into place, the temporary file is removed and what stands at the
// record's path is left alone.
func TestWriteHostIdentity_FailedPublishRemovesItsTemp(t *testing.T) {
	dir := t.TempDir()
	record := filepath.Join(dir, hostIdentityFileName)
	if err := os.Mkdir(record, 0o700); err != nil {
		t.Fatalf("create a directory at the record's path: %v", err)
	}
	inside := filepath.Join(record, "inside")
	content := []byte("unchanged")
	if err := os.WriteFile(inside, content, 0o600); err != nil {
		t.Fatalf("write the directory's file: %v", err)
	}

	if err := writeHostIdentity(dir, hostIdentity{deploymentID: 41, raftAddress: "127.0.0.1:5000"}); err == nil {
		t.Fatal("writeHostIdentity succeeded with a directory at the record's path")
	}
	requireNoIdentityTemp(t, dir)
	entries, err := os.ReadDir(record)
	if err != nil {
		t.Fatalf("read the directory at the record's path: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != "inside" {
		t.Fatalf("the directory at the record's path holds %v, want only the file it had", entries)
	}
	got, err := os.ReadFile(inside)
	if err != nil {
		t.Fatalf("read the directory's file: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("the directory's file holds %q, want %q", got, content)
	}
}
