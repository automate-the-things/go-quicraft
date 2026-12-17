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

	"github.com/jeremyhahn/go-quicraft/pkg/internal/golden"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

func openStateHoldWAL(t *testing.T, dir string) *DB {
	t.Helper()
	db, err := Open(dir, WithNoSync(true), WithBlockSize(1024), WithMaxFileSize(64*1024))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return db
}

func readGoldenNodeState(t *testing.T, db *DB) logdb.State {
	t.Helper()
	st, _, err := db.ReadState(goldenKey.ShardID, goldenKey.ReplicaID)
	if err != nil {
		t.Fatalf("ReadState: %v", err)
	}
	return st
}

// TestReplay_RC2StateRecordReadsAsNoHold opens a directory whose only hard
// state is the rc.2 record (payload type 0x0d, no log hold). It must replay
// as the same state with no hold, and a later save with a hold must win on
// the next open.
func TestReplay_RC2StateRecordReadsAsNoHold(t *testing.T) {
	dir := t.TempDir()
	rc2 := golden.Load(t, "record-state.bin")
	if rc2[0] != 0x0d {
		t.Fatalf("record-state.bin has payload type %#x, want the rc.2 type 0x0d", rc2[0])
	}
	writeRawShardRecord(t, dir, 1, rc2)

	db := openStateHoldWAL(t, dir)
	want := goldenWALState()
	want.LogHoldIndex, want.LogHoldTerm, want.LogHoldCause = 0, 0, 0
	got := readGoldenNodeState(t, db)
	if got != want {
		t.Fatalf("rc.2 state replayed as %+v, want %+v", got, want)
	}
	if got.LogHoldIndex != 0 || got.LogHoldTerm != 0 || got.LogHoldCause != 0 {
		t.Fatalf("rc.2 state replayed with a log hold %+v, want none", got)
	}

	held := want
	held.LogHoldIndex, held.LogHoldTerm, held.LogHoldCause = 41, 6, 2
	if err := db.SaveNodeState(goldenKey.ShardID, goldenKey.ReplicaID, held); err != nil {
		t.Fatalf("SaveNodeState: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	db = openStateHoldWAL(t, dir)
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()
	if got := readGoldenNodeState(t, db); got != held {
		t.Fatalf("after reopen state = %+v, want the held state %+v", got, held)
	}
}

// TestReplay_StateRecordWrongSizeRefused checks that each state payload type
// accepts only its own length: a 0x0f record of 48 bytes (rc.2 length) or
// 56 bytes (its earlier one-field form), and a 0x0d record of 56 or 72 bytes,
// are all corruption.
func TestReplay_StateRecordWrongSizeRefused(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  byte
		size int
	}{
		{"current type with rc.2 length", 0x0f, 48},
		{"current type with single-field hold length", 0x0f, 56},
		{"rc.2 type with single-field hold length", 0x0d, 56},
		{"rc.2 type with current length", 0x0d, 72},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := make([]byte, 1+tc.size)
			rec[0] = tc.typ
			binary.LittleEndian.PutUint64(rec[1:], goldenKey.ShardID)
			binary.LittleEndian.PutUint64(rec[9:], goldenKey.ReplicaID)
			binary.LittleEndian.PutUint64(rec[17:], 7)
			s := newReplayShard()
			if _, _, err := s.replayRecord(rec, 1); !errors.Is(err, ErrTruncatedStateRecord) {
				t.Fatalf("replayRecord = %v, want ErrTruncatedStateRecord", err)
			}
			if _, ok := s.states[goldenKey]; ok {
				t.Fatalf("a malformed state record was applied")
			}
		})
	}
}

// TestSaveNodeState_ZeroStateClearsHold saves a hold-only state, clears it by
// saving logdb.State{}, and reopens: the cleared state must be what reads
// return, before and after the reopen (#1499).
func TestSaveNodeState_ZeroStateClearsHold(t *testing.T) {
	dir := t.TempDir()
	db := openStateHoldWAL(t, dir)
	held := logdb.State{LogHoldIndex: 41, LogHoldTerm: 6, LogHoldCause: 2}
	if err := db.SaveNodeState(goldenKey.ShardID, goldenKey.ReplicaID, held); err != nil {
		t.Fatalf("SaveNodeState(held): %v", err)
	}
	if got := readGoldenNodeState(t, db); got != held {
		t.Fatalf("after set state = %+v, want %+v", got, held)
	}
	if err := db.SaveNodeState(goldenKey.ShardID, goldenKey.ReplicaID, logdb.State{}); err != nil {
		t.Fatalf("SaveNodeState(zero): %v", err)
	}
	if got := readGoldenNodeState(t, db); got != (logdb.State{}) {
		t.Fatalf("after clear state = %+v, want the zero state", got)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	db = openStateHoldWAL(t, dir)
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()
	if got := readGoldenNodeState(t, db); got != (logdb.State{}) {
		t.Fatalf("after reopen state = %+v, want the zero state", got)
	}
}

// TestSaveState_ZeroStateInUpdateKeepsStoredState checks that SaveState
// still treats an all-zero State as "no hard state in this update": the
// stored state stays.
func TestSaveState_ZeroStateInUpdateKeepsStoredState(t *testing.T) {
	db := openStateHoldWAL(t, t.TempDir())
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()
	held := logdb.State{Term: 3, Vote: 2, LogHoldIndex: 41, LogHoldTerm: 6, LogHoldCause: 2}
	if err := db.SaveNodeState(goldenKey.ShardID, goldenKey.ReplicaID, held); err != nil {
		t.Fatalf("SaveNodeState: %v", err)
	}
	if err := db.SaveState([]logdb.Update{{ShardID: goldenKey.ShardID, ReplicaID: goldenKey.ReplicaID}}); err != nil {
		t.Fatalf("SaveState: %v", err)
	}
	if got := readGoldenNodeState(t, db); got != held {
		t.Fatalf("state = %+v, want the stored %+v", got, held)
	}
}
