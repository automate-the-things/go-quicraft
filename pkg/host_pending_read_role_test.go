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
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// pendingReadRoleHost is one host with three replicas, each replica 1 of its
// shard: shard 1 is a single voter, shard 2 is a full replica the membership
// lists as a witness, and shard 3 is a full replica listed as the voter it is.
// The other members of shards 2 and 3 do not exist, so neither ever learns a
// leader and the engine delivers no leader event for them.
type pendingReadRoleHost struct {
	h       *Host
	cb      *hostEngineCallback
	ready   *readyRecorder
	pending int64 // pendingOps before any read of the test
}

func newPendingReadRoleHost(t *testing.T) *pendingReadRoleHost {
	t.Helper()
	db := memdb.New()
	seed := func(shardID uint64, ms logdb.Membership) {
		ms.ConfigChangeID = 5
		if err := db.SaveSnapshot(shardID, 1, logdb.Snapshot{Index: 10, Term: 1, Membership: ms}); err != nil {
			t.Fatalf("SaveSnapshot(shard %d): %v", shardID, err)
		}
	}
	seed(2, logdb.Membership{
		Addresses: map[uint64]string{2: "127.0.0.1:5002", 3: "127.0.0.1:5003"},
		Witnesses: map[uint64]string{1: "127.0.0.1:5000"},
	})
	seed(3, logdb.Membership{
		Addresses: map[uint64]string{1: "127.0.0.1:5000", 2: "127.0.0.1:5002", 3: "127.0.0.1:5003"},
	})

	rec := &readyRecorder{}
	cfg := testHostConfig(t)
	cfg.EventListener = rec.listener()
	h, err := NewHost(cfg, WithLogDB(db), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { h.Close() })
	if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, testCreateFunc, testShardConfig(1, 1)); err != nil {
		t.Fatalf("StartShard(1): %v", err)
	}
	for _, shardID := range []uint64{2, 3} {
		if err := h.StartShard(nil, true, testCreateFunc, testShardConfig(shardID, 1)); err != nil {
			t.Fatalf("StartShard(%d): %v", shardID, err)
		}
	}
	if !waitUntil(20*time.Second, func() bool { return h.roleMismatch(testLoadNode(h, 2)) }) {
		t.Fatal("shard 2 did not report a role mismatch within 20s")
	}
	for _, shardID := range []uint64{1, 3} {
		if h.roleMismatch(testLoadNode(h, shardID)) {
			t.Fatalf("fixture: shard %d reports a role mismatch", shardID)
		}
	}
	return &pendingReadRoleHost{h: h, cb: &hostEngineCallback{h: h}, ready: rec, pending: h.pendingOps.Load()}
}

// matchingNode returns a nodeState the host does not know, so no engine worker
// or sweep touches it. Its role agrees with the membership until changeRole.
func (f *pendingReadRoleHost) matchingNode() *nodeState {
	return &nodeState{
		shardID:      1,
		replicaID:    1,
		peer:         testLoadNode(f.h, 1).peer,
		requestPool:  NewRequestStatePool(),
		pendingReads: make(map[uint64]*pendingRead),
	}
}

// changeRole models the membership change that lists ns as a witness.
func (f *pendingReadRoleHost) changeRole(ns *nodeState) {
	ns.peer = testLoadNode(f.h, 2).peer
}

// addRead admits and registers a pending read the way ReadIndex does.
func (f *pendingReadRoleHost) addRead(t *testing.T, ns *nodeState, key uint64, deadline time.Time, aliases ...uint64) *RequestState {
	t.Helper()
	rs := newRequestState(ns.requestPool, key, deadline, false)
	if err := f.h.admitPendingOp(); err != nil {
		t.Fatalf("admitPendingOp: %v", err)
	}
	rs.acquireRef()
	ns.pendingReadsMu.Lock()
	defer ns.pendingReadsMu.Unlock()
	if ns.pendingReads == nil {
		ns.pendingReads = make(map[uint64]*pendingRead)
	}
	ns.pendingReads[key] = &pendingRead{rs: rs, aliases: aliases}
	return rs
}

// requirePending requires that none of the reads has completed.
func (f *pendingReadRoleHost) requirePending(t *testing.T, ns *nodeState, reads ...*RequestState) {
	t.Helper()
	for _, rs := range reads {
		select {
		case res := <-rs.ResultC():
			t.Fatalf("read %d completed with %+v, want it pending", rs.Key(), res)
		default:
		}
	}
	if got := len(ns.pendingReads); got != len(reads) {
		t.Fatalf("%d pending reads, want %d", got, len(reads))
	}
}

// requireRefused requires that every read has completed with
// ErrInvalidOperation, and that no read and no pending operation is left.
func (f *pendingReadRoleHost) requireRefused(t *testing.T, ns *nodeState, reads ...*RequestState) {
	t.Helper()
	for _, rs := range reads {
		select {
		case res := <-rs.ResultC():
			if !errors.Is(res.Err, ErrInvalidOperation) {
				t.Errorf("read %d = %+v, want ErrInvalidOperation", rs.Key(), res)
			}
		default:
			t.Errorf("read %d is still pending, want ErrInvalidOperation", rs.Key())
		}
	}
	if t.Failed() {
		t.FailNow()
	}
	ns.pendingReadsMu.Lock()
	left := len(ns.pendingReads)
	ns.pendingReadsMu.Unlock()
	if left != 0 {
		t.Fatalf("%d pending reads left, want 0", left)
	}
	if got := f.h.pendingOps.Load(); got != f.pending {
		t.Fatalf("pendingOps = %d, want the initial %d", got, f.pending)
	}
	for _, rs := range reads {
		rs.Release()
	}
}

// TestPendingReadRole_ApplyBelowIndexRefuses checks that an apply on a replica
// whose role changed ends every pending read: one confirmed above the applied
// index and one never confirmed. Neither would be completed later.
func TestPendingReadRole_ApplyBelowIndexRefuses(t *testing.T) {
	f := newPendingReadRoleHost(t)
	ns := f.matchingNode()
	confirmed := f.addRead(t, ns, 100, time.Time{})
	unconfirmed := f.addRead(t, ns, 101, time.Time{})
	f.cb.confirmReadyReads(ns, []proto.ReadyToRead{{Key: 100, Index: 20}}, nil)

	// Control: with matching roles the same apply completes neither.
	f.cb.completeAppliedReads(ns, 1, 10)
	f.requirePending(t, ns, confirmed, unconfirmed)

	f.changeRole(ns)
	f.cb.completeAppliedReads(ns, 1, 10)
	f.requireRefused(t, ns, confirmed, unconfirmed)
}

// TestPendingReadRole_ConfirmationRefuses checks that a confirmation arriving
// after the role changed ends the batch key and its alias with the refusal,
// whether or not the confirmed index is applied.
func TestPendingReadRole_ConfirmationRefuses(t *testing.T) {
	f := newPendingReadRoleHost(t)
	for _, tc := range []struct {
		name  string
		index uint64
	}{
		{"applied", 5},
		{"above applied", 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ns := f.matchingNode()
			ns.lastApplied.Store(10)
			batch := f.addRead(t, ns, 200, time.Time{}, 201)
			alias := f.addRead(t, ns, 201, time.Time{})
			f.changeRole(ns)
			f.cb.confirmReadyReads(ns, []proto.ReadyToRead{{Key: 200, Index: tc.index}}, nil)
			f.requireRefused(t, ns, batch, alias)
		})
	}
}

// TestPendingReadRole_AppliedConfirmedRefuses checks that a read confirmed
// before the role changed gets the refusal, not its read index, once the
// index is applied.
func TestPendingReadRole_AppliedConfirmedRefuses(t *testing.T) {
	f := newPendingReadRoleHost(t)
	ns := f.matchingNode()
	rs := f.addRead(t, ns, 300, time.Time{})
	f.cb.confirmReadyReads(ns, []proto.ReadyToRead{{Key: 300, Index: 5}}, nil)
	f.requirePending(t, ns, rs)

	f.changeRole(ns)
	f.cb.completeAppliedReads(ns, 1, 10)
	f.requireRefused(t, ns, rs)
}

// TestPendingReadRole_SweepRefuses checks that the sweep ends the reads of a
// replica whose role changed without waiting for a deadline.
func TestPendingReadRole_SweepRefuses(t *testing.T) {
	f := newPendingReadRoleHost(t)
	ns := f.matchingNode()
	now := time.Now()
	later := f.addRead(t, ns, 400, now.Add(time.Hour))
	unbounded := f.addRead(t, ns, 401, time.Time{})

	// Control: with matching roles neither has expired.
	f.h.sweepPendingReads(ns, now)
	f.requirePending(t, ns, later, unbounded)

	f.changeRole(ns)
	f.h.sweepPendingReads(ns, now)
	f.requireRefused(t, ns, later, unbounded)
}

// TestPendingReadRole_LateAliasRefuses checks that aliases attached after the
// role change removed their batch key get the refusal, not ErrTimeout.
//
// The host's own sweep also ends an alias of shard 2 with the refusal, and may
// reach it before OnReadIndexBatched does. The rounds pin the branch itself:
// a wrong error there goes unseen only if the sweep wins every one of them.
func TestPendingReadRole_LateAliasRefuses(t *testing.T) {
	f := newPendingReadRoleHost(t)
	ns := testLoadNode(f.h, 2)
	for i := uint64(0); i < 50; i++ {
		batchKey, aliasKey := 1000+2*i, 1001+2*i
		alias := f.addRead(t, ns, aliasKey, time.Time{})
		f.cb.OnReadIndexBatched(2, batchKey, []uint64{aliasKey})
		f.requireRefused(t, ns, alias)
	}
}

// TestPendingReadRole_LeaderChangeFirstRefuses checks that a leadership change
// handled before any apply, confirmation or sweep has seen the role change
// ends the reads with the refusal, not with the leadership error.
func TestPendingReadRole_LeaderChangeFirstRefuses(t *testing.T) {
	f := newPendingReadRoleHost(t)
	ns := f.matchingNode()
	leaderErr := &NotLeaderError{ShardID: 1, LeaderID: 2}

	// Control: with matching roles the read gets the leadership error.
	control := f.addRead(t, ns, 500, time.Time{})
	f.h.failLeaderChangeRequests(ns, leaderErr)
	select {
	case res := <-control.ResultC():
		if !errors.Is(res.Err, leaderErr) {
			t.Fatalf("read with matching roles = %+v, want %v", res, leaderErr)
		}
	default:
		t.Fatal("read with matching roles is still pending after the leadership change")
	}
	control.Release()

	confirmed := f.addRead(t, ns, 501, time.Time{})
	unconfirmed := f.addRead(t, ns, 502, time.Time{})
	f.cb.confirmReadyReads(ns, []proto.ReadyToRead{{Key: 501, Index: 20}}, nil)
	f.requirePending(t, ns, confirmed, unconfirmed)

	f.changeRole(ns)
	f.h.failLeaderChangeRequests(ns, leaderErr)
	f.requireRefused(t, ns, confirmed, unconfirmed)
}

// TestPendingReadRole_ShardEndRefuses checks that a halt, a stop or a host
// close ends the reads of a role-changed replica with the refusal, and those of
// a replica with matching roles with the error of the event.
func TestPendingReadRole_ShardEndRefuses(t *testing.T) {
	for _, endErr := range []error{ErrShardFailed, ErrAborted, ErrClosed} {
		t.Run(endErr.Error(), func(t *testing.T) {
			f := newPendingReadRoleHost(t)
			ns := f.matchingNode()

			control := f.addRead(t, ns, 600, time.Time{})
			f.h.failPendingRequests(ns, endErr)
			select {
			case res := <-control.ResultC():
				if !errors.Is(res.Err, endErr) {
					t.Fatalf("read with matching roles = %+v, want %v", res, endErr)
				}
			default:
				t.Fatal("read with matching roles is still pending after the shard ended")
			}
			control.Release()

			read := f.addRead(t, ns, 601, time.Time{})
			f.changeRole(ns)
			f.h.failPendingRequests(ns, endErr)
			f.requireRefused(t, ns, read)
		})
	}
}

// TestPendingReadRole_ReadIndexFailedFirstRefuses checks that a refused
// forwarded read handled before any other event has seen the role change ends
// the batch key and its alias with the refusal, not with the leader's error.
//
// The rounds are there for the reason TestPendingReadRole_LateAliasRefuses
// gives: the host's own sweep may end the reads of a round first.
func TestPendingReadRole_ReadIndexFailedFirstRefuses(t *testing.T) {
	f := newPendingReadRoleHost(t)
	ns := testLoadNode(f.h, 2)
	for i := uint64(0); i < 50; i++ {
		batchKey, aliasKey := 2000+2*i, 2001+2*i
		batch := f.addRead(t, ns, batchKey, time.Time{}, aliasKey)
		alias := f.addRead(t, ns, aliasKey, time.Time{})
		f.cb.OnReadIndexFailed(2, []uint64{batchKey}, &raft.NotLeaderError{})
		f.requireRefused(t, ns, batch, alias)
	}
}

// TestOnLeaderReadyRole_MismatchNotAnnounced checks that the listener is not
// told of readiness on a replica whose configured witness role disagrees with
// the membership, while the cached pair is still marked ready: the mark only
// mirrors the engine's pair, and ShardReadReady checks the role itself.
func TestOnLeaderReadyRole_MismatchNotAnnounced(t *testing.T) {
	f := newPendingReadRoleHost(t)
	const leader, term = 2, 1 << 40 // a term no real event reaches
	announced := func(shardID uint64) int {
		n := 0
		ready, _ := f.ready.snapshot()
		for _, info := range ready {
			if info.ShardID == shardID && info.LeaderID == leader && info.Term == term {
				n++
			}
		}
		return n
	}
	for _, tc := range []struct {
		name    string
		shardID uint64
		want    int
	}{
		{"mismatched", 2, 0},
		{"matching", 3, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ns := testLoadNode(f.h, tc.shardID)
			f.cb.OnLeaderUpdated(ns.peer, tc.shardID, leader, term)
			f.cb.OnLeaderReady(ns.peer, tc.shardID, 1, leader, term)
			assertMirror(t, ns, leader, term, true)
			if got := announced(tc.shardID); got != tc.want {
				t.Fatalf("OnLeaderReady announced %d times, want %d", got, tc.want)
			}
		})
	}
}
