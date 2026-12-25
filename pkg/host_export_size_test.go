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
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// TestExportSnapshot_RecordedFileSizeChecked pins that an export makes the
// size check recovery makes: a snapshot.dat and snapshot.meta that agree with
// each other but not with the FileSize the LogDB record states are refused
// with ErrSnapshotSizeMismatch before anything reaches the writer, while the
// same pair under a record of its own size, or of no size, exports.
func TestExportSnapshot_RecordedFileSizeChecked(t *testing.T) {
	payload := bytes.Repeat([]byte("exported-state"), 64)
	cases := []struct {
		name     string
		fileSize uint64
		wantErr  error
	}{
		{name: "record_longer", fileSize: uint64(len(payload)) + 1, wantErr: ErrSnapshotSizeMismatch},
		{name: "record_shorter", fileSize: uint64(len(payload)) - 1, wantErr: ErrSnapshotSizeMismatch},
		{name: "record_matches", fileSize: uint64(len(payload))},
		{name: "record_without_size", fileSize: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := newMockLogDB()
			h, err := NewHost(testHostConfig(t), WithLogDB(db), WithoutTransport(), WithoutEncryption())
			if err != nil {
				t.Fatalf("NewHost: %v", err)
			}
			defer h.Close()
			if startErr := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false,
				testCreateFunc, testShardConfig(1, 1)); startErr != nil {
				t.Fatalf("StartShard: %v", startErr)
			}

			dir := t.TempDir()
			writeRecordedSnapshot(t, dir, payload)
			if saveErr := db.SaveSnapshot(1, 1, logdb.Snapshot{
				Index: 500, Term: 3, Filepath: dir, FileSize: tc.fileSize,
			}); saveErr != nil {
				t.Fatalf("SaveSnapshot: %v", saveErr)
			}

			var out bytes.Buffer
			expErr := h.ExportSnapshot(context.Background(), 1, &out)
			if tc.wantErr == nil {
				if expErr != nil {
					t.Fatalf("ExportSnapshot with FileSize %d: %v, want nil", tc.fileSize, expErr)
				}
				if out.Len() <= len(payload) {
					t.Fatalf("export wrote %d bytes, want the %d-byte payload framed", out.Len(), len(payload))
				}
				return
			}
			if !errors.Is(expErr, tc.wantErr) {
				t.Fatalf("ExportSnapshot with FileSize %d of a %d-byte file: err = %v, want %v",
					tc.fileSize, len(payload), expErr, tc.wantErr)
			}
			if out.Len() != 0 {
				t.Fatalf("a refused export wrote %d bytes; nothing may reach the writer", out.Len())
			}
		})
	}
}
