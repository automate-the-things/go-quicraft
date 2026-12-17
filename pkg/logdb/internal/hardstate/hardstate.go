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

// Package hardstate holds the rule the LogDB backends apply before they
// replace a replica's hard state: a stored hard state never goes back. It is
// internal to pkg/logdb so the rule and its error are not part of the public
// API.
package hardstate

import (
	"errors"
	"strconv"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// ErrHardStateRegression is returned by SaveState when an update carries a
// hard state that goes back from the one stored (or from an earlier update
// for the same replica in the same batch): a lower term, in the same term a
// change of a vote that is set, or a lower commit. Raft never writes one;
// storing it would let the replica vote twice in a term, or forget a commit
// it reported. The whole batch is refused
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

// CheckSuccessor reports whether next may replace prev as a replica's hard
// state. It refuses a lower term, in the same term any change of a vote
// that is set (to none as well), and a lower commit. VoteWindow is not
// compared. An equal state passes. The returned error is a
// *RegressionError with ShardID and ReplicaID zero; the store fills them in.
func CheckSuccessor(prev, next logdb.State) error {
	if next.Term < prev.Term ||
		(next.Term == prev.Term && prev.Vote != 0 && next.Vote != prev.Vote) ||
		next.Commit < prev.Commit {
		return &RegressionError{Stored: prev, Refused: next}
	}
	return nil
}

// Merge returns the hard state replay restores when a record holding next
// follows one or more records that rebuilt cur. Replay keeps the highest
// term with the first vote cast in it, and the highest commit: a log an
// earlier build wrote can hold a state that goes back after a newer one, and
// restoring it would let the replica vote a second time in a term it voted
// in. In the term it keeps, the first vote set stays; a later record of
// that term may only set a vote where none was. VoteWindow, the lease time
// the replica may still owe, is the last record's: a window that ran out
// stays out.
func Merge(cur, next logdb.State) logdb.State {
	merged := cur
	switch {
	case next.Term > cur.Term:
		merged.Term, merged.Vote = next.Term, next.Vote
	case next.Term == cur.Term && cur.Vote == 0:
		merged.Vote = next.Vote
	}
	merged.Commit = max(cur.Commit, next.Commit)
	merged.VoteWindow = next.VoteWindow
	return merged
}
