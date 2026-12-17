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
		{"commit and vote window not compared", logdb.State{Term: 3, Vote: 1, Commit: 9, VoteWindow: 7}, logdb.State{Term: 3, Vote: 1}, false},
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
			var re *HardStateRegressionError
			if !errors.As(err, &re) || !errors.Is(err, ErrHardStateRegression) {
				t.Fatalf("CheckSuccessor = %v, want *HardStateRegressionError", err)
			}
			if re.Stored != tc.prev || re.Refused != tc.next || re.ShardID != 0 || re.ReplicaID != 0 {
				t.Fatalf("error = %+v, want stored %+v refused %+v and no replica", *re, tc.prev, tc.next)
			}
		})
	}
}

func TestHardStateRegressionError_NamesShard(t *testing.T) {
	e := &HardStateRegressionError{ShardID: 7, ReplicaID: 2, Stored: logdb.State{Term: 5, Vote: 1}, Refused: logdb.State{Term: 4}}
	if e.RefusedShard() != 7 {
		t.Fatalf("RefusedShard = %d, want 7", e.RefusedShard())
	}
	if msg := e.Error(); !strings.Contains(msg, "shard 7") || !strings.Contains(msg, "replica 2") {
		t.Fatalf("Error() = %q, want the shard and replica named", msg)
	}
}
