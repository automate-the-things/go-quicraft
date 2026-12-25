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

package engine

import (
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
)

// zeroAfterFirstSnapshotter reports a non-zero applied index on its first
// LastApplied call and 0 on every later one, so a save passes the cheap
// early-out and meets nothing applied at the drained capture point.
type zeroAfterFirstSnapshotter struct {
	*snapshotTestSnapshotter
	calls atomic.Int32
}

func (z *zeroAfterFirstSnapshotter) LastApplied() uint64 {
	if z.calls.Add(1) == 1 {
		return 5
	}
	return 0
}

// TestExportNothingApplied_FailsAsNotAdvanced checks both early returns of a
// save on a replica that has applied nothing: an export fails with
// ErrSnapshotIndexNotAdvanced, and a plain save keeps its index-0 success.
func TestExportNothingApplied_FailsAsNotAdvanced(t *testing.T) {
	tests := []struct {
		name      string
		atCapture bool
		export    bool
	}{
		{name: "early-out/export", export: true},
		{name: "early-out/plain"},
		{name: "capture/export", atCapture: true, export: true},
		{name: "capture/plain", atCapture: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newResaveFixture(t, 0)
			if tt.atCapture {
				f.node.snapshotter = &zeroAfterFirstSnapshotter{snapshotTestSnapshotter: f.sm}
			}
			req := f.req
			if tt.export {
				req.exportPath = filepath.Join(t.TempDir(), "export")
			}
			index, err := f.pool.saveSnapshot(req)
			if index != 0 {
				t.Fatalf("saveSnapshot index = %d, want 0", index)
			}
			if !tt.export {
				if err != nil {
					t.Fatalf("plain save with nothing applied: got %v, want nil", err)
				}
				return
			}
			var se *SnapshotError
			if !errors.As(err, &se) || !errors.Is(err, ErrSnapshotIndexNotAdvanced) || !se.Save {
				t.Fatalf("export with nothing applied: got %v, want a save SnapshotError with ErrSnapshotIndexNotAdvanced", err)
			}
			if se.ShardID != f.req.shardID || se.ReplicaID != f.req.replicaID {
				t.Fatalf("error names shard %d replica %d, want %d/%d",
					se.ShardID, se.ReplicaID, f.req.shardID, f.req.replicaID)
			}
		})
	}
}
