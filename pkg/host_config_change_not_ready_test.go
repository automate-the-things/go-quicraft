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

package quicraft

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

const notReadyWait = 20 * time.Second

// electionHoldLogDB blocks every write of a term above the bootstrap's until
// release is closed. The sole voter of a shard leads from the moment it
// elects itself but commits nothing before its election is written, so it
// stays a leader that is not ready for as long as the test wants.
type electionHoldLogDB struct {
	*memdb.MemDB
	release chan struct{}
}

func (d *electionHoldLogDB) SaveState(updates []logdb.Update) error {
	for i := range updates {
		if updates[i].State.Term > 1 {
			<-d.release
			break
		}
	}
	return d.MemDB.SaveState(updates)
}

// startNotReadyLeader starts a shard of one voter that leads and has not
// committed an entry of its term. letReady lets it commit and returns once
// OnLeaderReady reported it.
func startNotReadyLeader(t *testing.T, opts ...HostOption) (h *Host, letReady func()) {
	t.Helper()
	db := &electionHoldLogDB{MemDB: memdb.New(), release: make(chan struct{})}
	readyC := make(chan config.LeaderInfo, 8)
	cfg := testHostConfig(t)
	cfg.EventListener = &config.EventListener{
		OnLeaderReady: func(info config.LeaderInfo) { readyC <- info },
	}
	h, err := NewHost(cfg, append([]HostOption{WithLogDB(db), WithoutTransport(), WithoutEncryption()}, opts...)...)
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { h.Close() })
	// Registered after Close, so it runs first: Close waits for the write.
	release := sync.OnceFunc(func() { close(db.release) })
	t.Cleanup(release)

	if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, testCreateFunc, testShardConfig(1, 1)); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	ns := testLoadNode(h, 1)
	if !waitUntil(notReadyWait, ns.isLeader.Load) {
		t.Fatal("the sole voter never led")
	}
	requireReadReady(t, h, false)
	return h, func() {
		t.Helper()
		release()
		select {
		case <-readyC:
		case <-time.After(notReadyWait):
			t.Fatal("OnLeaderReady was not called")
		}
		requireReadReady(t, h, true)
	}
}

func requireReadReady(t *testing.T, h *Host, want bool) {
	t.Helper()
	leaderID, term, ready, err := h.ShardReadReady(1)
	if err != nil || leaderID != 1 || ready != want {
		t.Fatalf("ShardReadReady = (%d, %d, %v, %v), want leader 1 and ready=%v", leaderID, term, ready, err, want)
	}
}

// configChangesInLog returns the types of the config changes in the shard's
// durable log, in log order.
func configChangesInLog(t *testing.T, h *Host) []uint64 {
	t.Helper()
	lr := h.engine.GetNode(1).LogReader()
	first, last := lr.IndexRange()
	entries, err := lr.GetRangeCopy(first, last+1, math.MaxUint64)
	if err != nil {
		t.Fatalf("read the log [%d, %d]: %v", first, last, err)
	}
	var types []uint64
	for _, e := range entries {
		if e.Type&proto.EntryTypeMask != proto.EntryConfigChange {
			continue
		}
		var cc proto.ConfigChange
		if _, err := cc.UnmarshalFrom(e.Cmd); err != nil {
			t.Fatalf("decode the config change at %d: %v", e.Index, err)
		}
		types = append(types, cc.Type)
	}
	return types
}

// TestRequestConfigChange_LeaderNotReadyIsRejected: a leader that has not
// committed an entry of its term answers a change with ErrRejected, a
// definite refusal, and puts nothing in the log. The same call succeeds once
// OnLeaderReady was called.
func TestRequestConfigChange_LeaderNotReadyIsRejected(t *testing.T) {
	h, letReady := startNotReadyLeader(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*notReadyWait)
	defer cancel()
	add := func() error { return h.SyncRequestAddObserver(ctx, 1, 2, "127.0.0.1:5001", 0) }

	for range 2 {
		if err := add(); !errors.Is(err, ErrRejected) || MaybeApplied(err) {
			t.Fatalf("change at a leader that is not ready: %v (maybe applied %v), want a definite ErrRejected",
				err, MaybeApplied(err))
		}
	}
	letReady()
	if got := configChangesInLog(t, h); len(got) != 0 {
		t.Fatalf("refused changes reached the log: types %v", got)
	}

	if err := add(); err != nil {
		t.Fatalf("the same change after OnLeaderReady: %v", err)
	}
	if got := configChangesInLog(t, h); len(got) != 1 || got[0] != proto.AddNonVoting {
		t.Fatalf("config changes in the log: types %v, want the one add", got)
	}
}

// TestWireSwitch_RetriesAfterLeaderNotReadyRefusal: a leader that proposes the
// wire-version switch before it has committed an entry of its term has it
// refused, and proposes it again in the same term.
func TestWireSwitch_RetriesAfterLeaderNotReadyRefusal(t *testing.T) {
	next := proto.WireVersion + 1
	var attempts atomic.Int32
	h, letReady := startNotReadyLeader(t, WithNextWireWindow(),
		withWireSwitchFault(func() error { attempts.Add(1); return nil }))
	ns := testLoadNode(h, 1)
	term := ns.term.Load()

	// What a peer's batch does at a leader.
	h.maybeProposeWireSwitch(ns)
	if n := attempts.Load(); n != 1 {
		t.Fatalf("%d switch proposals before the leader was ready, want 1", n)
	}
	// Proposals are taken in order, so this answer comes after the switch
	// was judged.
	ctx, cancel := context.WithTimeout(context.Background(), 2*notReadyWait)
	defer cancel()
	if err := h.SyncRequestUpdateWitnessPolicy(ctx, 1, config.WitnessConfig{}, 0); !errors.Is(err, ErrRejected) {
		t.Fatalf("change at a leader that is not ready: %v, want ErrRejected", err)
	}
	letReady()

	if !waitUntil(notReadyWait, func() bool { return h.engine.GetNode(1).Peer().WireVersion() == next }) {
		t.Fatalf("shard at WireVersion %d after %d proposals, never switched to %d",
			h.engine.GetNode(1).Peer().WireVersion(), attempts.Load(), next)
	}
	if n := attempts.Load(); n < 2 {
		t.Fatalf("switched after %d proposals, want the first one refused and another", n)
	}
	if got := ns.term.Load(); got != term {
		t.Fatalf("switched in term %d, want the term %d of the refusal", got, term)
	}
	if got := configChangesInLog(t, h); len(got) != 1 || got[0] != proto.UpdateWireVersion {
		t.Fatalf("config changes in the log: types %v, want the one switch", got)
	}
}
