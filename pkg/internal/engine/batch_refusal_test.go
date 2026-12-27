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

package engine

import (
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestStoreRefusal_FailsOnlyRefusedShard sends a batch of two shards to each
// built-in store, with shard 1 refused for each reason a store refuses one
// shard of a batch: entries below its compaction floor, a retired replica and
// a snapshot out of bounds. The store names the refused shard, so shard 2 is
// stored and goes on, shard 1 alone fails, and only shard 2 gets a commit
// latency sample.
func TestStoreRefusal_FailsOnlyRefusedShard(t *testing.T) {
	stores := []struct {
		name string
		open func(t *testing.T) logdb.LogDB
	}{
		{"waldb", func(t *testing.T) logdb.LogDB {
			db, err := waldb.Open(t.TempDir(), waldb.WithNoSync(true))
			if err != nil {
				t.Fatalf("waldb.Open: %v", err)
			}
			t.Cleanup(func() { _ = db.Close() })
			return db
		}},
		{"memdb", func(t *testing.T) logdb.LogDB {
			db := memdb.New()
			t.Cleanup(func() { _ = db.Close() })
			return db
		}},
	}
	reasons := []struct {
		name   string
		refuse func(t *testing.T, db logdb.LogDB, u *proto.Update)
		want   error
	}{
		{"below the compaction floor", func(t *testing.T, db logdb.LogDB, u *proto.Update) {
			last := u.EntriesToSave[len(u.EntriesToSave)-1].Index
			if err := db.RemoveEntriesTo(1, 1, last); err != nil {
				t.Fatalf("RemoveEntriesTo: %v", err)
			}
		}, logdb.ErrEntriesBelowCompactionFloor},
		{"retired replica", func(t *testing.T, db logdb.LogDB, _ *proto.Update) {
			if err := db.RemoveNodeData(1, 1); err != nil {
				t.Fatalf("RemoveNodeData: %v", err)
			}
		}, logdb.ErrReplicaRetired},
		{"snapshot out of bounds", func(_ *testing.T, _ logdb.LogDB, u *proto.Update) {
			u.Snapshot = proto.Snapshot{Index: proto.MaxLogIndex, Term: 1}
		}, proto.ErrLogIndexOutOfRange},
	}
	for _, st := range stores {
		for _, r := range reasons {
			t.Run(st.name+"/"+r.name, func(t *testing.T) {
				db := st.open(t)
				w := newRealWALWorker(t, db, nil)
				metrics := newTestRaftMetrics()
				w.cw.metrics = metrics
				nodeA, uA := newLeaderNode(t, 1)
				nodeB, uB := newLeaderNode(t, 2)
				r.refuse(t, db, &uA)

				// The store's own answer names shard 1 and keeps its kind.
				probe, _ := protoUpdatesToLogDBReuse(nil, nil, []proto.Update{uA, uB})
				err := db.SaveState(probe)
				if !errors.Is(err, r.want) {
					t.Fatalf("SaveState = %v, want %v", err, r.want)
				}
				var named shardRefusal
				if !errors.As(err, &named) || named.RefusedShard() != 1 {
					t.Fatalf("SaveState = %v (%T), want a refusal naming shard 1", err, err)
				}
				if _, n, rerr := db.EntryRange(2, 1); rerr != nil || n != 0 {
					t.Fatalf("the refused batch stored shard 2: %d entries, %v", n, rerr)
				}

				created := time.Now().Add(-time.Millisecond)
				w.cw.commitTimes[1] = created
				w.cw.commitTimes[2] = created
				w.process([]*Node{nodeA, nodeB}, []proto.Update{uA, uB})

				if !nodeA.IsFailed() || nodeA.commitPending.Load() {
					t.Fatalf("refused shard failed=%v commitPending=%v, want failed and released",
						nodeA.IsFailed(), nodeA.commitPending.Load())
				}
				if nodeB.IsFailed() {
					t.Fatal("shard 2 failed with shard 1's refusal")
				}
				if n := w.cb.shardFailedCount.Load(); n != 1 {
					t.Fatalf("%d shard(s) failed, want 1", n)
				}
				if n := w.retries.Load(); n != 0 {
					t.Fatalf("the refusal was retried %d time(s), want none", n)
				}
				if _, n, rerr := db.EntryRange(2, 1); rerr != nil || n != uint64(len(uB.EntriesToSave)) {
					t.Fatalf("shard 2 holds %d entries (%v), want %d", n, rerr, len(uB.EntriesToSave))
				}
				if got := commitLatencySamples(metrics, 2); got != 1 {
					t.Fatalf("shard 2 has %d commit latency samples, want 1", got)
				}
				if got := commitLatencySamples(metrics, 1); got != 0 {
					t.Fatalf("refused shard 1 has %d commit latency samples, want none", got)
				}
			})
		}
	}
}

// commitLatencySamples is the number of commit latency samples m holds for
// shardID.
func commitLatencySamples(m *testRaftMetrics, shardID uint64) int64 {
	v, ok := m.commitLatencies.Load(shardID)
	if !ok {
		return 0
	}
	return v.(interface{ Load() int64 }).Load()
}
