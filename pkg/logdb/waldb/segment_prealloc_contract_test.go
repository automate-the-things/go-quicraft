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

package waldb

import (
	"errors"
	"io/fs"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// preallocFailFS makes PreAllocate fail on every segment file it opens for
// writing.
type preallocFailFS struct {
	FS
}

func (f *preallocFailFS) OpenFile(name string, flag int, perm fs.FileMode) (File, error) {
	file, err := f.FS.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	if _, ok := parseSegmentFilename(filepath.Base(name)); !ok {
		return file, nil
	}
	return &preallocFailFile{File: file}, nil
}

type preallocFailFile struct {
	File
}

func (f *preallocFailFile) PreAllocate(int64) error {
	return errors.New("injected preallocation failure")
}

// TestCreateSegment_PreallocFailureIsReported verifies that a segment whose
// disk space could not be reserved is still usable, that the failure is
// reported, and that the DB answers it with one forced disk usage query.
func TestCreateSegment_PreallocFailureIsReported(t *testing.T) {
	t.Run("segment", func(t *testing.T) {
		seg, preallocFailed, err := createSegment(&preallocFailFS{FS: defaultFS()}, t.TempDir(), 1, 1024, 64*1024)
		if err != nil {
			t.Fatalf("createSegment = %v, want nil: the reservation is best effort", err)
		}
		defer seg.Close()
		if !preallocFailed {
			t.Error("preallocFailed = false, want true")
		}
		if _, err := seg.Write([]byte("record")); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if err := seg.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		records, _, err := seg.ReadAll()
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		if len(records) != 1 || string(records[0]) != "record" {
			t.Fatalf("ReadAll = %q, want the one record written", records)
		}
	})

	for _, tc := range []struct {
		name        string
		fsys        FS
		wantQueries int64
	}{
		{"db forces one disk query", &preallocFailFS{FS: defaultFS()}, 1},
		{"db forces none when the reservation succeeds", defaultFS(), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var queries atomic.Int64
			// The sampling interval is far above the writes made here, so any
			// query counted is a forced one.
			db, err := Open(t.TempDir(),
				WithFS(tc.fsys),
				WithBlockSize(1024),
				WithMaxFileSize(64*1024),
				WithDiskMonitorOpts(1000,
					WithCheckEvery(1<<20),
					WithDiskUsageFunc(func(string) (uint64, error) {
						queries.Add(1)
						return 0, nil
					}),
				),
			)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer db.Close()
			if got := queries.Load(); got != 0 {
				t.Fatalf("disk queries before the first segment = %d, want 0", got)
			}

			// The first write creates the segment; the second reuses it.
			for i := uint64(1); i <= 2; i++ {
				if err := db.SaveState([]logdb.Update{{
					ShardID:   1,
					ReplicaID: 1,
					State:     logdb.State{Term: i, Vote: 1},
				}}); err != nil {
					t.Fatalf("SaveState %d: %v", i, err)
				}
				if got := queries.Load(); got != tc.wantQueries {
					t.Fatalf("disk queries after write %d = %d, want %d", i, got, tc.wantQueries)
				}
			}
		})
	}
}
