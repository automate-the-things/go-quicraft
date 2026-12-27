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

package logdb_test

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// TestConformanceHardStateRegressionAcrossStatelessUpdateInBatch pins that a
// hard state is compared with the last state of its replica in the batch, also
// when an update of the same replica without a state is between the two. The
// whole batch is refused, its entries included.
func TestConformanceHardStateRegressionAcrossStatelessUpdateInBatch(t *testing.T) {
	forEachReopenableBackend(t, func(t *testing.T, r *reopener) {
		const shardID, replicaID = uint64(1), uint64(1)
		first := logdb.State{Term: 5, Vote: 2}
		second := logdb.State{Term: 5, Vote: 3}
		err := r.DB().SaveState([]logdb.Update{
			{ShardID: shardID, ReplicaID: replicaID, State: first},
			{ShardID: shardID, ReplicaID: replicaID, Entries: []logdb.Entry{{Index: 1, Term: 5}}},
			{ShardID: shardID, ReplicaID: replicaID, State: second},
		})
		assertRegression(t, err, shardID, replicaID, first, second)

		assertAbsent := func(where string, db logdb.LogDB) {
			t.Helper()
			if st, err := readHardState(db, shardID, replicaID); !errors.Is(err, logdb.ErrNoState) {
				t.Fatalf("hard state %s = %+v, %v; want ErrNoState", where, st, err)
			}
			if index, count, err := db.EntryRange(shardID, replicaID); err != nil || count != 0 {
				t.Fatalf("EntryRange %s = (%d, %d), %v; want no entry of the refused batch", where, index, count, err)
			}
		}
		assertAbsent("after the refusal", r.DB())
		assertAbsent("after reopen", r.Reopen(t))
	})
}
