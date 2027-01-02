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
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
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
	landing, err := shard.writeRecord(buf[:1+stateRecordSize])
	if err != nil {
		t.Fatalf("writeRecord(state): %v", err)
	}
	if err := shard.syncSegment(); err != nil {
		t.Fatalf("syncSegment: %v", err)
	}
	// Commit the landing so its seal pin, if a barrier took one, is the
	// shard's and is released when the shard closes.
	shard.commitEpoch(landing)
	if err := shard.rotateSegment(); err != nil {
		t.Fatalf("rotateSegment(post): %v", err)
	}
}

// TestReplayKeepsHighestTermVote opens a log that holds a term-5 vote
// followed by a term-3 state. Replay restores the term-5 vote with the last
// record's commit and hold window, so a vote for another
// candidate in term 5 is refused, and the state survives a compaction and a
// second restart.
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

	// The commit and the hold window are the last record's.
	want := logdb.State{Term: 5, Vote: 2, Commit: 6, VoteWindow: 3}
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

// openReplayRounds opens dir twice. Each round checks the replayed state is
// want, that a second vote in want's term is refused and a commit below
// want's is not (the commit index is not guarded), then saves want again,
// compacts and closes, so the second round replays what the
// first round's compaction kept.
func openReplayRounds(t *testing.T, dir string, opts []Option, want logdb.State) {
	t.Helper()
	for round := 0; round < 2; round++ {
		db, err := Open(dir, opts...)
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
		other := want
		other.Vote = want.Vote + 1
		if err := db.SaveNodeState(1, 1, other); !errors.Is(err, hardstate.ErrHardStateRegression) {
			t.Fatalf("round %d: second vote in term %d = %v, want ErrHardStateRegression", round, want.Term, err)
		}
		lower := want
		lower.Commit = want.Commit - 1
		if err := db.SaveNodeState(1, 1, lower); err != nil {
			t.Fatalf("round %d: commit lowered to %d = %v, want nil", round, lower.Commit, err)
		}
		if err := db.SaveNodeState(1, 1, want); err != nil {
			t.Fatalf("round %d: commit raised back to %d = %v, want nil", round, want.Commit, err)
		}
		if err := db.Compact(1, 1); err != nil {
			t.Fatalf("Compact round %d: %v", round, err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("Close round %d: %v", round, err)
		}
	}
}

// TestReplayThreeSegmentHistory opens a log of three state records in
// three segments, (term, vote, commit) = (5,2,4) (5,3,6) (5,2,5), the
// second a vote change in term 5 that a build without the SaveState check
// could have written. Replay keeps vote 2, the last named in term 5, and
// commit 5, the last record's; the last record is the state, so a
// compaction that keeps only its segment gives the same on a reopen.
func TestReplayThreeSegmentHistory(t *testing.T) {
	dir := t.TempDir()
	opts := []Option{WithNoSync(true), WithBlockSize(1024), WithMaxFileSize(64 * 1024)}
	db, err := Open(dir, opts...)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	writeRawStateRecord(t, db, 1, 1, logdb.State{Term: 5, Vote: 2, Commit: 4})
	writeRawStateRecord(t, db, 1, 1, logdb.State{Term: 5, Vote: 3, Commit: 6})
	writeRawStateRecord(t, db, 1, 1, logdb.State{Term: 5, Vote: 2, Commit: 5})
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	openReplayRounds(t, dir, opts, logdb.State{Term: 5, Vote: 2, Commit: 5})
}

// TestReplayExpiredHoldWindowStaysExpired opens a log whose last state
// record goes back in term and holds no vote window: the window an earlier
// record held has run out. Replay keeps the term-5 vote and gives the
// window as expired, after a compaction and a reopen too.
func TestReplayExpiredHoldWindowStaysExpired(t *testing.T) {
	dir := t.TempDir()
	opts := []Option{WithNoSync(true), WithBlockSize(1024), WithMaxFileSize(64 * 1024)}
	db, err := Open(dir, opts...)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := db.SaveNodeState(1, 1, logdb.State{Term: 5, Vote: 2, Commit: 4, VoteWindow: 7}); err != nil {
		t.Fatalf("SaveNodeState: %v", err)
	}
	writeRawStateRecord(t, db, 1, 1, logdb.State{Term: 3, Vote: 1, Commit: 4})
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	openReplayRounds(t, dir, opts, logdb.State{Term: 5, Vote: 2, Commit: 4})
}

// TestReplayLastRecordIsTheState checks that after an open the shard's one
// state pin names a segment whose last record for the replica is the
// replayed state: the open wrote the merged state when the log's last
// record was not it, and wrote nothing when it was.
func TestReplayLastRecordIsTheState(t *testing.T) {
	dir := t.TempDir()
	opts := []Option{WithNoSync(true), WithBlockSize(1024), WithMaxFileSize(64 * 1024)}
	db, err := Open(dir, opts...)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	writeRawStateRecord(t, db, 1, 1, logdb.State{Term: 5, Vote: 2, Commit: 4})
	writeRawStateRecord(t, db, 1, 1, logdb.State{Term: 4, Vote: 1, Commit: 6})
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	want := logdb.State{Term: 5, Vote: 2, Commit: 6}
	var pinned uint64
	for round := 0; round < 2; round++ {
		db, err = Open(dir, opts...)
		if err != nil {
			t.Fatalf("Open round %d: %v", round, err)
		}
		shard := db.getShard(1)
		m, ok := shard.metaSegments[nodeKey{ShardID: 1, ReplicaID: 1}]
		if !ok || !m.hasState {
			t.Fatalf("round %d: no state pin", round)
		}
		switch round {
		case 0:
			if m.state != shard.activeSegmentID {
				t.Fatalf("round 0: state pinned to segment %d, want the open's segment %d holding the merged record", m.state, shard.activeSegmentID)
			}
			pinned = m.state
		case 1:
			// The merged record is the last one now: nothing is written again.
			if m.state != pinned {
				t.Fatalf("round 1: state pinned to segment %d, want %d", m.state, pinned)
			}
		}
		if got, _ := db.GetState(1, 1); got != want {
			t.Fatalf("round %d: state %+v, want %+v", round, got, want)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("Close round %d: %v", round, err)
		}
	}
}

// writeStateSegment writes st for replica (1, 1) as a raw state record in a
// segment of its own and returns that segment's ID. With otherEntries the
// segment also holds live entries of shard 1+DefaultShardCount, which maps
// to the same WAL shard, so compaction keeps it.
func writeStateSegment(t *testing.T, db *DB, st logdb.State, otherEntries bool) uint64 {
	t.Helper()
	shard := db.getShard(1)
	shard.mu.Lock()
	if err := shard.rotateSegment(); err != nil {
		shard.mu.Unlock()
		t.Fatalf("rotateSegment(pre): %v", err)
	}
	segID := shard.activeSegmentID
	buf := shard.getMarshalBuf(1 + stateRecordSize)
	buf[0] = payloadTypeState
	binary.LittleEndian.PutUint64(buf[1:], 1)
	binary.LittleEndian.PutUint64(buf[9:], 1)
	binary.LittleEndian.PutUint64(buf[17:], st.Term)
	binary.LittleEndian.PutUint64(buf[25:], st.Vote)
	binary.LittleEndian.PutUint64(buf[33:], st.Commit)
	binary.LittleEndian.PutUint64(buf[41:], st.VoteWindow)
	landing, err := shard.writeRecord(buf[:1+stateRecordSize])
	if err != nil {
		shard.mu.Unlock()
		t.Fatalf("writeRecord(state): %v", err)
	}
	if err := shard.syncSegment(); err != nil {
		shard.mu.Unlock()
		t.Fatalf("syncSegment: %v", err)
	}
	shard.commitEpoch(landing)
	shard.mu.Unlock()
	if otherEntries {
		entries := []logdb.Entry{{Index: 1, Term: 1, Type: 1}, {Index: 2, Term: 1, Type: 1}}
		if err := db.SaveEntries(1+DefaultShardCount, 1, entries); err != nil {
			t.Fatalf("SaveEntries(other shard): %v", err)
		}
	}
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if shard.activeSegmentID != segID {
		t.Fatalf("state segment %d rotated to %d before the other shard's entries", segID, shard.activeSegmentID)
	}
	if err := shard.rotateSegment(); err != nil {
		t.Fatalf("rotateSegment(post): %v", err)
	}
	return segID
}

// TestReplayVoteStableAcrossCompaction opens a log with two state records of
// term 5 naming different votes: segment A holds (5, vote 2) alone, segment
// B holds (5, vote 3) and live entries of another shard. Replay keeps the
// last vote; the open writes nothing when the last record is the state, and
// compaction may delete A while it keeps B. The vote must be the same after
// every open and compaction, in both orders of the two segments: had replay
// kept the first vote and written it as a new record, deleting A would leave
// B's vote first, and the next open would restore another vote in term 5.
func TestReplayVoteStableAcrossCompaction(t *testing.T) {
	a := logdb.State{Term: 5, Vote: 2, Commit: 3}
	b := logdb.State{Term: 5, Vote: 3, Commit: 4}
	for _, order := range []string{"A then B", "B then A"} {
		t.Run(order, func(t *testing.T) {
			dir := t.TempDir()
			opts := []Option{WithNoSync(true), WithBlockSize(1024), WithMaxFileSize(64 * 1024)}
			db, err := Open(dir, opts...)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			var segA uint64
			var want logdb.State
			if order == "A then B" {
				segA = writeStateSegment(t, db, a, false)
				writeStateSegment(t, db, b, true)
				want = b
			} else {
				writeStateSegment(t, db, b, true)
				segA = writeStateSegment(t, db, a, false)
				want = a
			}
			shardDir := db.getShard(1).dir
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			for round := 0; round < 3; round++ {
				db, err = Open(dir, opts...)
				if err != nil {
					t.Fatalf("Open round %d: %v", round, err)
				}
				got, err := db.GetState(1, 1)
				if err != nil {
					t.Fatalf("GetState round %d: %v", round, err)
				}
				if got.Term != want.Term || got.Vote != want.Vote {
					t.Fatalf("round %d: replayed term %d vote %d, want term %d vote %d",
						round, got.Term, got.Vote, want.Term, want.Vote)
				}
				if err := db.Compact(1, 1); err != nil {
					t.Fatalf("Compact round %d: %v", round, err)
				}
				if err := db.Close(); err != nil {
					t.Fatalf("Close round %d: %v", round, err)
				}
				_, statErr := os.Stat(filepath.Join(shardDir, segmentFilename(segA)))
				if order == "A then B" && round == 0 && !os.IsNotExist(statErr) {
					t.Fatalf("compaction kept segment A (%v); the test needs it deleted", statErr)
				}
			}
		})
	}
}

// TestFailedOpenReleasesMergedStatePins covers an open that fails after an
// earlier shard wrote its merged state (persistMergedStates): that write
// took a seal pin on epoch 1, and the cleanup the failed open runs on every
// shard (closeAfterFailedOpen) must release it, or the barrier can never
// purge epoch 1 while the process lives. A relocation record on shard 2
// whose bootstrap record is gone is what makes the open fail.
func TestFailedOpenReleasesMergedStatePins(t *testing.T) {
	const brokenShard = uint64(2)
	ctx := context.Background()
	barrier := newTestBarrier(t)
	dir := t.TempDir()
	opts := []Option{WithBlockSize(1024), WithMaxFileSize(64 * 1024), WithBarrier(barrier)}
	db, err := Open(dir, opts...)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	writeRawStateRecord(t, db, 1, 1, logdb.State{Term: 5, Vote: 2, Commit: 4})
	writeRawStateRecord(t, db, 1, 1, logdb.State{Term: 3, Vote: 1, Commit: 6})
	if err := db.SaveBootstrap(brokenShard, 1, goldenWALBootstrap()); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	bootSeg := db.getShard(brokenShard).activeSegmentID
	rotateShard(t, db, brokenShard)
	if err := db.RelocateNode(brokenShard, 1, "/new", ""); err != nil {
		t.Fatalf("RelocateNode: %v", err)
	}
	rotateShard(t, db, brokenShard)
	bootPath := segmentPath(db, brokenShard, bootSeg)
	mergedDir := db.getShard(1).dir
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := os.Remove(bootPath); err != nil {
		t.Fatalf("remove bootstrap segment: %v", err)
	}
	before, err := os.ReadDir(mergedDir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}

	if db, err = Open(dir, opts...); !errors.Is(err, ErrRelocateRecordUnresolved) {
		if err == nil {
			_ = db.Close()
		}
		t.Fatalf("Open with an unresolved relocation = %v, want ErrRelocateRecordUnresolved", err)
	}
	// A failed open unlinks the segment it created unless a record was
	// written to it, so the extra file is the merged state of shard 1.
	after, err := os.ReadDir(mergedDir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(after) != len(before)+1 {
		t.Fatalf("fixture: shard 1 has %d files after the refused open, want %d: the merged state was not written",
			len(after), len(before)+1)
	}

	if epoch, err := barrier.Rotate(ctx); err != nil || epoch != 2 {
		t.Fatalf("barrier.Rotate = %d, %v; want epoch 2", epoch, err)
	}
	if n, err := barrier.PurgeEpochsBefore(ctx, 2); err != nil || n != 1 {
		t.Fatalf("PurgeEpochsBefore(2) after the failed open = %d, %v; want 1: the pin leaked", n, err)
	}
}

// TestReplayMergedStatePinsEpochUntilClose is the control of
// TestFailedOpenReleasesMergedStatePins: it shows that the merged state an
// open writes does hold a seal pin on epoch 1. The merged state is the only
// record the second open writes, so while the shard is open that pin alone
// keeps the purge off epoch 1, and the close releases it.
func TestReplayMergedStatePinsEpochUntilClose(t *testing.T) {
	ctx := context.Background()
	barrier := newTestBarrier(t)
	dir := t.TempDir()
	opts := []Option{WithBlockSize(1024), WithMaxFileSize(64 * 1024), WithBarrier(barrier)}
	db, err := Open(dir, opts...)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	writeRawStateRecord(t, db, 1, 1, logdb.State{Term: 5, Vote: 2, Commit: 4})
	writeRawStateRecord(t, db, 1, 1, logdb.State{Term: 3, Vote: 1, Commit: 6})
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if db, err = Open(dir, opts...); err != nil {
		t.Fatalf("second Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if epoch, err := barrier.Rotate(ctx); err != nil || epoch != 2 {
		t.Fatalf("barrier.Rotate = %d, %v; want epoch 2", epoch, err)
	}
	if n, err := barrier.PurgeEpochsBefore(ctx, 2); err != nil || n != 0 {
		t.Fatalf("PurgeEpochsBefore(2) while the shard is open = %d, %v; want 0: the merged state holds no pin", n, err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if n, err := barrier.PurgeEpochsBefore(ctx, 2); err != nil || n != 1 {
		t.Fatalf("PurgeEpochsBefore(2) after the close = %d, %v; want 1: the pin leaked", n, err)
	}
}
