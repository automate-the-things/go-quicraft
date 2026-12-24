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
	"encoding/binary"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
)

// unsupportedCompression is a Compression value no reader exists for.
const unsupportedCompression = config.CompressionType(2)

// unsupportedSnapshotWrites returns the two doors a snapshot enters a LogDB
// by, each saving a snapshot that declares unsupportedCompression for shard 1
// replica 1.
func unsupportedSnapshotWrites() map[string]func(logdb.LogDB) error {
	ss := logdb.Snapshot{Index: 5, Term: 1, Compression: unsupportedCompression}
	return map[string]func(logdb.LogDB) error{
		"SaveSnapshot": func(db logdb.LogDB) error { return db.SaveSnapshot(1, 1, ss) },
		"SaveState": func(db logdb.LogDB) error {
			return db.SaveState([]logdb.Update{{ShardID: 1, ReplicaID: 1, Snapshot: ss}})
		},
	}
}

// checkNoSnapshot fails the test unless db stores no snapshot for shard 1
// replica 1.
func checkNoSnapshot(t *testing.T, db logdb.LogDB) {
	t.Helper()
	if ss, err := db.GetSnapshot(1, 1); !errors.Is(err, logdb.ErrNoSnapshot) {
		t.Fatalf("GetSnapshot = %+v, %v; want ErrNoSnapshot", ss, err)
	}
}

// TestUnsupportedSnapshotCompression_WALRefusesAndWritesNothing checks that
// both snapshot doors of the WAL store refuse a compression no reader exists
// for, write no byte, and leave a store that reopens.
func TestUnsupportedSnapshotCompression_WALRefusesAndWritesNothing(t *testing.T) {
	for name, write := range unsupportedSnapshotWrites() {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			sink := &countingMetrics{}
			db, err := Open(dir, WithBlockSize(1024), WithMaxFileSize(64*1024), WithMetrics(sink))
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			closed := false
			t.Cleanup(func() {
				if !closed {
					_ = db.Close()
				}
			})
			base := sink.snapshot()
			if err := write(db); !errors.Is(err, ErrUnsupportedSnapshotCompression) {
				t.Fatalf("%s = %v, want ErrUnsupportedSnapshotCompression", name, err)
			}
			if got := sink.snapshot().delta(base); got.bytes != 0 || got.byteCalls != 0 {
				t.Fatalf("%s wrote %d bytes in %d writes, want none", name, got.bytes, got.byteCalls)
			}
			checkNoSnapshot(t, db)
			closed = true
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			db, err = Open(dir, WithBlockSize(1024), WithMaxFileSize(64*1024))
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			t.Cleanup(func() { _ = db.Close() })
			checkNoSnapshot(t, db)
		})
	}
}

// TestUnsupportedSnapshotCompression_MemDBRefuses checks that the in-memory
// store refuses the same snapshots with the same error and stores nothing.
func TestUnsupportedSnapshotCompression_MemDBRefuses(t *testing.T) {
	for name, write := range unsupportedSnapshotWrites() {
		t.Run(name, func(t *testing.T) {
			db := memdb.New()
			defer func() { _ = db.Close() }()
			if err := write(db); !errors.Is(err, ErrUnsupportedSnapshotCompression) {
				t.Fatalf("%s = %v, want ErrUnsupportedSnapshotCompression", name, err)
			}
			checkNoSnapshot(t, db)
		})
	}
}

// TestReplaySnapshot_MembershipPolicyFlag replays a well-formed snapshot
// record whose membership policy flag byte is 0, 1 or 2: the writer emits only
// 0 and 1, so 2 is refused as a corrupt record and nothing is stored.
func TestReplaySnapshot_MembershipPolicyFlag(t *testing.T) {
	for _, tc := range []struct {
		flag    byte
		refused bool
	}{{0, false}, {1, false}, {2, true}} {
		s := newBareShard()
		data := make([]byte, snapshotRecordBaseSize+membershipSize(logdb.Membership{}))
		binary.LittleEndian.PutUint64(data[0:], 1)  // shardID
		binary.LittleEndian.PutUint64(data[8:], 1)  // replicaID
		binary.LittleEndian.PutUint64(data[16:], 5) // index
		binary.LittleEndian.PutUint64(data[24:], 1) // term
		pos := snapshotRecordBaseSize               // empty filepath
		data[pos] = membershipSectionVersion
		data[pos+1+8+8] = tc.flag // after ConfigChangeID and MaxWitnesses

		err := s.replaySnapshot(data, 0)
		if tc.refused {
			if !errors.Is(err, ErrTruncatedSnapshotRecord) {
				t.Fatalf("flag %d: replaySnapshot = %v, want ErrTruncatedSnapshotRecord", tc.flag, err)
			}
			if len(s.snapshots) != 0 {
				t.Fatalf("flag %d: the refused record was stored", tc.flag)
			}
			continue
		}
		if err != nil {
			t.Fatalf("flag %d: replaySnapshot = %v, want nil", tc.flag, err)
		}
		ss, ok := s.snapshots[nodeKey{ShardID: 1, ReplicaID: 1}]
		if !ok || ss.Membership.RequireFullReplicaMajority != (tc.flag == 1) {
			t.Fatalf("flag %d: stored %+v (present %v)", tc.flag, ss.Membership, ok)
		}
	}
}
