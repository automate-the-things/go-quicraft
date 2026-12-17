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

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/internal/hardstate"
)

// writeRawStateRecord appends a state record to a fresh segment without the
// SaveState check, the way a build without that check could have written
// it, and rotates so the record's segment is sealed.
func writeRawStateRecord(t *testing.T, db *DB, shardID, replicaID uint64, st logdb.State) {
	t.Helper()
	shard := db.getShard(shardID)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if err := shard.rotateSegment(); err != nil {
		t.Fatalf("rotateSegment(pre): %v", err)
	}
	buf := shard.getMarshalBuf(1 + stateRecordSize)
	buf[0] = payloadTypeState
	binary.LittleEndian.PutUint64(buf[1:], shardID)
	binary.LittleEndian.PutUint64(buf[9:], replicaID)
	binary.LittleEndian.PutUint64(buf[17:], st.Term)
	binary.LittleEndian.PutUint64(buf[25:], st.Vote)
	binary.LittleEndian.PutUint64(buf[33:], st.Commit)
	binary.LittleEndian.PutUint64(buf[41:], st.VoteWindow)
	if _, err := shard.writeRecord(buf[:1+stateRecordSize]); err != nil {
		t.Fatalf("writeRecord(state): %v", err)
	}
	if err := shard.syncSegment(); err != nil {
		t.Fatalf("syncSegment: %v", err)
	}
	if err := shard.rotateSegment(); err != nil {
		t.Fatalf("rotateSegment(post): %v", err)
	}
}

// TestReplayKeepsHighestTermVote opens a log that holds a term-5 vote
// followed by a term-3 state. Replay restores the term-5 vote and the
// highest commit, so a vote for another candidate in term 5 is refused, and
// the state survives a compaction and a second restart.
func TestReplayKeepsHighestTermVote(t *testing.T) {
	dir := t.TempDir()
	opts := []Option{WithNoSync(true), WithBlockSize(1024), WithMaxFileSize(64 * 1024)}
	db, err := Open(dir, opts...)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	high := logdb.State{Term: 5, Vote: 2, Commit: 4, VoteWindow: 7}
	if err := db.SaveNodeState(1, 1, high); err != nil {
		t.Fatalf("SaveNodeState(high): %v", err)
	}
	writeRawStateRecord(t, db, 1, 1, logdb.State{Term: 3, Vote: 1, Commit: 6, VoteWindow: 3})
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	want := logdb.State{Term: 5, Vote: 2, Commit: 6, VoteWindow: 7}
	for round := 0; round < 2; round++ {
		db, err = Open(dir, opts...)
		if err != nil {
			t.Fatalf("Open round %d: %v", round, err)
		}
		got, err := db.GetState(1, 1)
		if err != nil {
			t.Fatalf("GetState round %d: %v", round, err)
		}
		if got != want {
			t.Fatalf("round %d: replayed state = %+v, want %+v", round, got, want)
		}
		// A vote request for term 5 from replica 3: granting it would be a
		// second vote in term 5.
		err = db.SaveNodeState(1, 1, logdb.State{Term: 5, Vote: 3, Commit: 6})
		if !errors.Is(err, hardstate.ErrHardStateRegression) {
			t.Fatalf("round %d: second vote in term 5 = %v, want ErrHardStateRegression", round, err)
		}
		if err := db.Compact(1, 1); err != nil {
			t.Fatalf("Compact round %d: %v", round, err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("Close round %d: %v", round, err)
		}
	}
}
