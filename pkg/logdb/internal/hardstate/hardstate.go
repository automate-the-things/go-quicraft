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

// Package hardstate holds the rules the LogDB backends share for the updates
// they refuse: a stored hard state never goes back, a refusal that concerns
// one shard of a batch names that shard (RefuseShard), and a snapshot whose
// compression no reader exists for is never stored. It is internal to
// pkg/logdb so the rules and their errors are not part of the public API.
package hardstate

import (
	"errors"
	"strconv"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// ErrHardStateRegression is returned by SaveState when an update carries a
// hard state that goes back from the one stored (or from an earlier update
// for the same replica in the same batch): a lower term, or in the same term a
// change of a vote that is set. Raft never writes one; storing it would let
// the replica vote twice in a term. The commit index is not compared: a lower
// one is safe (Raft learns it again), and recovery saves one on purpose when
// the stored commit is past the last entry. The whole batch is refused
// before anything is written. It is never checked at replay: replay merges
// the records it finds (Merge).
var ErrHardStateRegression = errors.New("logdb: hard state goes back")

// RegressionError reports the replica whose hard state went back,
// with the stored and the refused state. It wraps ErrHardStateRegression.
type RegressionError struct {
	// ShardID is the shard whose write was refused.
	ShardID uint64
	// ReplicaID is the replica whose write was refused.
	ReplicaID uint64
	// Stored is the state the refused one is compared with: the stored
	// state, or an earlier state for the same replica in the same batch.
	Stored logdb.State
	// Refused is the state that was refused.
	Refused logdb.State
}

// Error implements the error interface.
func (e *RegressionError) Error() string {
	return ErrHardStateRegression.Error() +
		" (shard " + strconv.FormatUint(e.ShardID, 10) +
		", replica " + strconv.FormatUint(e.ReplicaID, 10) +
		", stored term " + strconv.FormatUint(e.Stored.Term, 10) +
		" vote " + strconv.FormatUint(e.Stored.Vote, 10) +
		" commit " + strconv.FormatUint(e.Stored.Commit, 10) +
		", refused term " + strconv.FormatUint(e.Refused.Term, 10) +
		" vote " + strconv.FormatUint(e.Refused.Vote, 10) +
		" commit " + strconv.FormatUint(e.Refused.Commit, 10) + ")"
}

// Unwrap returns the sentinel so errors.Is holds against it.
func (e *RegressionError) Unwrap() error {
	return ErrHardStateRegression
}

// RefusedShard returns the shard whose write was refused. The engine finds
// it through this method, by an interface of its own, and fails that shard
// alone: the refusal is about that shard's state, so no retry changes it and
// the rest of the batch may still be saved.
func (e *RegressionError) RefusedShard() uint64 {
	return e.ShardID
}

// ErrUnsupportedSnapshotCompression is the refusal of a snapshot whose
// Compression is not a valid config.CompressionType. Both backends refuse
// it on SaveSnapshot and SaveState, before anything is written, and waldb's
// replay refuses such a record: a value no reader exists for must not become
// durable. waldb exports it as its ErrUnsupportedSnapshotCompression.
var ErrUnsupportedSnapshotCompression = errors.New(
	"logdb: snapshot declares an unsupported compression algorithm")

// RefuseShard returns err as the refusal of shardID's update: an error whose
// RefusedShard method names shardID and whose Unwrap returns err, so errors.Is
// and errors.As find what they find in err. The backends wrap in it these
// batch refusals, which no retry changes: entries at or below the compaction
// floor, a retired replica, and a snapshot out of bounds or with an
// unsupported compression. The engine then fails that shard alone and saves
// the rest of the batch. Other refusals are not wrapped and fail the whole
// batch, among them waldb's entry over the size limit (ErrCmdTooLarge) and
// membership over its bound (checkMembershipSize). Its message is err's.
func RefuseShard(shardID uint64, err error) error {
	return &shardRefusal{shard: shardID, err: err}
}

// shardRefusal is the error RefuseShard returns.
type shardRefusal struct {
	shard uint64
	err   error
}

// Error returns the wrapped error's message.
func (e *shardRefusal) Error() string { return e.err.Error() }

// Unwrap returns the wrapped error.
func (e *shardRefusal) Unwrap() error { return e.err }

// RefusedShard returns the shard whose update was refused.
func (e *shardRefusal) RefusedShard() uint64 { return e.shard }

// CheckSuccessor reports whether next may replace prev as a replica's hard
// state. It refuses a lower term, and in the same term any change of a vote
// that is set (to none as well). Commit and VoteWindow are not compared. An equal state passes. The returned error is a
// *RegressionError with ShardID and ReplicaID zero; the store fills them in.
func CheckSuccessor(prev, next logdb.State) error {
	if next.Term < prev.Term ||
		(next.Term == prev.Term && prev.Vote != 0 && next.Vote != prev.Vote) {
		return &RegressionError{Stored: prev, Refused: next}
	}
	return nil
}

// Merge returns the hard state replay restores when a record holding next
// follows one or more records that rebuilt cur. Replay keeps the highest
// term, and in that term the LAST record that names a vote: a log an earlier
// build wrote can hold a state that goes back after a newer one. The last
// vote, not the first, because the open writes the merged state as the new
// last record, and compaction may then delete an older segment and keep a
// conflicting one; the last vote is what every later open finds again.
// SaveState refuses a change of vote inside a term (CheckSuccessor), so for
// a log written since, last and only are the same. A record of the kept
// term with no vote leaves the vote. Commit and VoteWindow are the last
// record's: a lower commit is safe, Raft learns it again, and a window that
// ran out stays out.
func Merge(cur, next logdb.State) logdb.State {
	merged := cur
	switch {
	case next.Term > cur.Term:
		merged.Term, merged.Vote = next.Term, next.Vote
	case next.Term == cur.Term && next.Vote != 0:
		merged.Vote = next.Vote
	}
	merged.Commit = next.Commit
	merged.VoteWindow = next.VoteWindow
	return merged
}
