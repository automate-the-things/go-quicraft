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

package hardstate

import (
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

func TestCheckSuccessor(t *testing.T) {
	cases := []struct {
		name       string
		prev, next logdb.State
		refused    bool
	}{
		{"equal", logdb.State{Term: 3, Vote: 2, Commit: 5}, logdb.State{Term: 3, Vote: 2, Commit: 5}, false},
		{"higher term", logdb.State{Term: 3, Vote: 2}, logdb.State{Term: 4}, false},
		{"lower term", logdb.State{Term: 3}, logdb.State{Term: 2, Vote: 1}, true},
		{"vote set in the term", logdb.State{Term: 3}, logdb.State{Term: 3, Vote: 1}, false},
		{"vote changed in the term", logdb.State{Term: 3, Vote: 1}, logdb.State{Term: 3, Vote: 2}, true},
		{"vote cleared in the term", logdb.State{Term: 3, Vote: 1}, logdb.State{Term: 3}, true},
		{"vote window not compared", logdb.State{Term: 3, Vote: 1, Commit: 9, VoteWindow: 7}, logdb.State{Term: 3, Vote: 1, Commit: 9}, false},
		{"commit raised", logdb.State{Term: 3, Vote: 1, Commit: 4}, logdb.State{Term: 3, Vote: 1, Commit: 9}, false},
		// The commit index is not guarded: the recovery clamp saves a lower
		// one on purpose, and Raft learns it again.
		{"commit lowered", logdb.State{Term: 3, Vote: 1, Commit: 9}, logdb.State{Term: 3, Vote: 1, Commit: 4}, false},
		{"commit lowered in a higher term", logdb.State{Term: 3, Vote: 1, Commit: 9}, logdb.State{Term: 4, Commit: 4}, false},
		{"commit lowered with a vote change", logdb.State{Term: 3, Vote: 1, Commit: 9}, logdb.State{Term: 3, Vote: 2, Commit: 4}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckSuccessor(tc.prev, tc.next)
			if !tc.refused {
				if err != nil {
					t.Fatalf("CheckSuccessor = %v, want nil", err)
				}
				return
			}
			var re *RegressionError
			if !errors.As(err, &re) || !errors.Is(err, ErrHardStateRegression) {
				t.Fatalf("CheckSuccessor = %v, want *RegressionError", err)
			}
			if re.Stored != tc.prev || re.Refused != tc.next || re.ShardID != 0 || re.ReplicaID != 0 {
				t.Fatalf("error = %+v, want stored %+v refused %+v and no replica", *re, tc.prev, tc.next)
			}
		})
	}
}

func TestRegressionError_NamesShard(t *testing.T) {
	e := &RegressionError{ShardID: 7, ReplicaID: 2, Stored: logdb.State{Term: 5, Vote: 1}, Refused: logdb.State{Term: 4}}
	if e.RefusedShard() != 7 {
		t.Fatalf("RefusedShard = %d, want 7", e.RefusedShard())
	}
	if msg := e.Error(); !strings.Contains(msg, "shard 7") || !strings.Contains(msg, "replica 2") {
		t.Fatalf("Error() = %q, want the shard and replica named", msg)
	}
}

func TestRegressionError_NamesCommit(t *testing.T) {
	e := &RegressionError{ShardID: 7, ReplicaID: 2, Stored: logdb.State{Term: 5, Vote: 1, Commit: 9}, Refused: logdb.State{Term: 5, Vote: 1, Commit: 4}}
	if msg := e.Error(); !strings.Contains(msg, "commit 9") || !strings.Contains(msg, "commit 4") {
		t.Fatalf("Error() = %q, want both commits named", msg)
	}
}

func TestMerge(t *testing.T) {
	cases := []struct {
		name      string
		cur, next logdb.State
		want      logdb.State
	}{
		{"higher term wins", logdb.State{Term: 3, Vote: 1, Commit: 2}, logdb.State{Term: 5, Vote: 2, Commit: 1},
			logdb.State{Term: 5, Vote: 2, Commit: 1}},
		{"lower term keeps term and vote", logdb.State{Term: 5, Vote: 2, Commit: 4, VoteWindow: 7}, logdb.State{Term: 3, Vote: 1, Commit: 6, VoteWindow: 3},
			logdb.State{Term: 5, Vote: 2, Commit: 6, VoteWindow: 3}},
		{"vote set in the term", logdb.State{Term: 5}, logdb.State{Term: 5, Vote: 2},
			logdb.State{Term: 5, Vote: 2}},
		{"vote kept against a cleared one", logdb.State{Term: 5, Vote: 2}, logdb.State{Term: 5, Commit: 3},
			logdb.State{Term: 5, Vote: 2, Commit: 3}},
		{"last vote in the term wins", logdb.State{Term: 5, Vote: 2}, logdb.State{Term: 5, Vote: 3},
			logdb.State{Term: 5, Vote: 3}},
		{"(5,2) then (5,no vote) keeps vote 2", logdb.State{Term: 5, Vote: 2, Commit: 7}, logdb.State{Term: 5, Commit: 4},
			logdb.State{Term: 5, Vote: 2, Commit: 4}},
		{"(5,2) then (3,1) keeps term 5 vote 2", logdb.State{Term: 5, Vote: 2}, logdb.State{Term: 3, Vote: 1},
			logdb.State{Term: 5, Vote: 2}},
		{"commit is the last record's", logdb.State{Term: 5, Vote: 2, Commit: 10}, logdb.State{Term: 5, Vote: 2, Commit: 5},
			logdb.State{Term: 5, Vote: 2, Commit: 5}},
		{"equal", logdb.State{Term: 5, Vote: 2, Commit: 4}, logdb.State{Term: 5, Vote: 2, Commit: 4},
			logdb.State{Term: 5, Vote: 2, Commit: 4}},
		// The hold window is the last record's: a window that ran out stays
		// out, whatever an earlier record held.
		{"expired window stays expired", logdb.State{Term: 5, Vote: 2, Commit: 4, VoteWindow: 7}, logdb.State{Term: 5, Vote: 2, Commit: 4},
			logdb.State{Term: 5, Vote: 2, Commit: 4}},
		{"three records", logdb.State{Term: 5, Vote: 2, Commit: 6, VoteWindow: 9}, logdb.State{Term: 5, Vote: 2, Commit: 5, VoteWindow: 1},
			logdb.State{Term: 5, Vote: 2, Commit: 5, VoteWindow: 1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Merge(tc.cur, tc.next); got != tc.want {
				t.Fatalf("Merge(%+v, %+v) = %+v; want %+v", tc.cur, tc.next, got, tc.want)
			}
		})
	}
}

func TestRefuseShard_NamesShardAndKeepsError(t *testing.T) {
	cause := &RegressionError{ShardID: 3, ReplicaID: 1}
	err := RefuseShard(7, cause)

	var refused interface{ RefusedShard() uint64 }
	if !errors.As(err, &refused) || refused.RefusedShard() != 7 {
		t.Fatalf("RefuseShard(7) = %v, want an error that names shard 7", err)
	}
	var re *RegressionError
	if !errors.Is(err, ErrHardStateRegression) || !errors.As(err, &re) || re != cause {
		t.Fatalf("RefuseShard hides the error it was given: %v", err)
	}
	if err.Error() != cause.Error() {
		t.Fatalf("Error() = %q, want the given error's message %q", err.Error(), cause.Error())
	}
}
