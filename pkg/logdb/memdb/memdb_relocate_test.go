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

package memdb

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

const (
	relocShard   = uint64(7)
	relocReplica = uint64(3)
	relocOldDir  = "/old/data"
	relocNewDir  = "/new/data"
	relocOldSnap = "/old/data/snapshot-000010"
	relocNewSnap = "/new/data/snapshot-000010"
)

// relocSetup seeds a MemDB for one RelocateNode case.
type relocSetup struct {
	bootstrap bool   // save a bootstrap record with relocOldDir
	snapshot  bool   // save a snapshot record at index 10
	snapPath  string // the snapshot record's Filepath
	remove    bool   // retire the node with RemoveNodeData
	close     bool   // close the database
}

func (c relocSetup) build(t *testing.T) *MemDB {
	t.Helper()
	db := New()
	if c.bootstrap {
		if err := db.SaveBootstrap(relocShard, relocReplica, logdb.Bootstrap{
			Addresses: map[uint64]string{relocReplica: "127.0.0.1:9000"},
			DataDir:   relocOldDir,
		}); err != nil {
			t.Fatalf("SaveBootstrap: %v", err)
		}
	}
	if c.snapshot {
		if err := db.SaveSnapshot(relocShard, relocReplica, logdb.Snapshot{
			Index:    10,
			Term:     2,
			Filepath: c.snapPath,
		}); err != nil {
			t.Fatalf("SaveSnapshot: %v", err)
		}
	}
	if c.remove {
		if err := db.RemoveNodeData(relocShard, relocReplica); err != nil {
			t.Fatalf("RemoveNodeData: %v", err)
		}
	}
	if c.close {
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}
	return db
}

// relocRecords reads back the bootstrap DataDir and the snapshot Filepath
// ("" when there is no snapshot record).
func relocRecords(t *testing.T, db *MemDB) (string, string) {
	t.Helper()
	boot, ok, err := db.GetBootstrap(relocShard, relocReplica)
	if err != nil || !ok {
		t.Fatalf("GetBootstrap = ok %v, err %v; want a record", ok, err)
	}
	snap, err := db.GetSnapshot(relocShard, relocReplica)
	if errors.Is(err, logdb.ErrNoSnapshot) {
		return boot.DataDir, ""
	}
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	return boot.DataDir, snap.Filepath
}

func TestRelocateNode_Success(t *testing.T) {
	cases := []struct {
		name     string
		setup    relocSetup
		dataDir  string
		snapPath string
		wantSnap string
	}{
		{
			name:     "bootstrap and snapshot move together",
			setup:    relocSetup{bootstrap: true, snapshot: true, snapPath: relocOldSnap},
			dataDir:  relocNewDir,
			snapPath: relocNewSnap,
			wantSnap: relocNewSnap,
		},
		{
			name:    "bootstrap only",
			setup:   relocSetup{bootstrap: true},
			dataDir: relocNewDir,
		},
		{
			name:    "snapshot record without a file path keeps it empty",
			setup:   relocSetup{bootstrap: true, snapshot: true},
			dataDir: relocNewDir,
		},
		{
			name:     "empty DataDir is recorded as given",
			setup:    relocSetup{bootstrap: true, snapshot: true, snapPath: relocOldSnap},
			dataDir:  "",
			snapPath: relocNewSnap,
			wantSnap: relocNewSnap,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := tc.setup.build(t)
			for call := 1; call <= 2; call++ {
				if err := db.RelocateNode(relocShard, relocReplica, tc.dataDir, tc.snapPath); err != nil {
					t.Fatalf("RelocateNode call %d: %v", call, err)
				}
				dir, snap := relocRecords(t, db)
				if dir != tc.dataDir {
					t.Fatalf("call %d: DataDir = %q, want %q", call, dir, tc.dataDir)
				}
				if snap != tc.wantSnap {
					t.Fatalf("call %d: snapshot Filepath = %q, want %q", call, snap, tc.wantSnap)
				}
			}
			// The rest of the records are untouched.
			boot, _, _ := db.GetBootstrap(relocShard, relocReplica)
			if boot.Addresses[relocReplica] != "127.0.0.1:9000" {
				t.Fatalf("bootstrap Addresses = %v, changed by RelocateNode", boot.Addresses)
			}
			if tc.setup.snapshot {
				snap, err := db.GetSnapshot(relocShard, relocReplica)
				if err != nil || snap.Index != 10 || snap.Term != 2 {
					t.Fatalf("snapshot = %+v, %v; want index 10 term 2", snap, err)
				}
			}
		})
	}
}

func TestRelocateNode_Refusals(t *testing.T) {
	cases := []struct {
		name     string
		setup    relocSetup
		snapPath string
		want     error
	}{
		{
			name:     "closed database",
			setup:    relocSetup{bootstrap: true, snapshot: true, snapPath: relocOldSnap, close: true},
			snapPath: relocNewSnap,
			want:     logdb.ErrClosed,
		},
		{
			name:     "retired replica",
			setup:    relocSetup{bootstrap: true, snapshot: true, snapPath: relocOldSnap, remove: true},
			snapPath: relocNewSnap,
			want:     logdb.ErrReplicaRetired,
		},
		{
			name:  "unknown replica",
			setup: relocSetup{},
			want:  logdb.ErrNoBootstrap,
		},
		{
			name:  "snapshot record without a path and no bootstrap",
			setup: relocSetup{snapshot: true},
			want:  logdb.ErrNoBootstrap,
		},
		{
			name:  "recorded snapshot path but none given",
			setup: relocSetup{bootstrap: true, snapshot: true, snapPath: relocOldSnap},
			want:  logdb.ErrRelocateSnapshotPath,
		},
		{
			name:     "snapshot path given but no snapshot record",
			setup:    relocSetup{bootstrap: true},
			snapPath: relocNewSnap,
			want:     logdb.ErrRelocateSnapshotPath,
		},
		{
			name:     "snapshot path given but the record has none",
			setup:    relocSetup{bootstrap: true, snapshot: true},
			snapPath: relocNewSnap,
			want:     logdb.ErrRelocateSnapshotPath,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := tc.setup.build(t)
			for call := 1; call <= 2; call++ {
				err := db.RelocateNode(relocShard, relocReplica, relocNewDir, tc.snapPath)
				if !errors.Is(err, tc.want) {
					t.Fatalf("RelocateNode call %d = %v, want %v", call, err, tc.want)
				}
			}
			if tc.setup.close || tc.setup.remove {
				return
			}
			// A refusal writes nothing: no record is created or changed.
			boot, ok, err := db.GetBootstrap(relocShard, relocReplica)
			if err != nil {
				t.Fatalf("GetBootstrap: %v", err)
			}
			if ok != tc.setup.bootstrap {
				t.Fatalf("GetBootstrap ok = %v, want %v", ok, tc.setup.bootstrap)
			}
			if ok && boot.DataDir != relocOldDir {
				t.Fatalf("DataDir = %q after a refusal, want %q", boot.DataDir, relocOldDir)
			}
			snap, err := db.GetSnapshot(relocShard, relocReplica)
			if !tc.setup.snapshot {
				if !errors.Is(err, logdb.ErrNoSnapshot) {
					t.Fatalf("GetSnapshot = %+v, %v; want ErrNoSnapshot", snap, err)
				}
				return
			}
			if err != nil || snap.Filepath != tc.setup.snapPath {
				t.Fatalf("snapshot Filepath = %q (%v) after a refusal, want %q", snap.Filepath, err, tc.setup.snapPath)
			}
		})
	}
}

// TestRelocateNode_LegacyNodeWithoutBootstrap: a node that joined before
// joins were recorded has a snapshot record naming a file and no bootstrap
// record. Its snapshot path relocates alone and no bootstrap record is
// created, as in waldb.
func TestRelocateNode_LegacyNodeWithoutBootstrap(t *testing.T) {
	db := relocSetup{snapshot: true, snapPath: relocOldSnap}.build(t)
	if err := db.RelocateNode(relocShard, relocReplica, relocNewDir, relocNewSnap); err != nil {
		t.Fatalf("RelocateNode without bootstrap: %v", err)
	}
	if _, ok, err := db.GetBootstrap(relocShard, relocReplica); err != nil || ok {
		t.Fatalf("GetBootstrap = ok %v, err %v; want no bootstrap record", ok, err)
	}
	snap, err := db.GetSnapshot(relocShard, relocReplica)
	if err != nil || snap.Filepath != relocNewSnap {
		t.Fatalf("snapshot Filepath = %q (%v), want %q", snap.Filepath, err, relocNewSnap)
	}
}

// TestRelocateNode_UnknownReplicaCreatesNoNode checks the refusal of a node
// with no record leaves no empty node behind for ListNodeInfo to report.
func TestRelocateNode_UnknownReplicaCreatesNoNode(t *testing.T) {
	db := New()
	if err := db.RelocateNode(relocShard, relocReplica, relocNewDir, ""); !errors.Is(err, logdb.ErrNoBootstrap) {
		t.Fatalf("RelocateNode = %v, want ErrNoBootstrap", err)
	}
	nodes, err := db.ListNodeInfo()
	if err != nil {
		t.Fatalf("ListNodeInfo: %v", err)
	}
	if len(nodes) != 0 {
		t.Fatalf("ListNodeInfo = %v after a refused relocation, want none", nodes)
	}
}
