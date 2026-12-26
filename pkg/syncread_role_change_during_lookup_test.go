// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// pooledLookupGateSM is lookupGateSM for the pooled lookup: it counts the
// lookups it enters and parks each one until release is closed. It answers
// with the key.
type pooledLookupGateSM struct {
	mockStateMachine
	entered *atomic.Int64
	release <-chan struct{}
}

// BytesLookup satisfies sm.NALookup, which sm.NALookupInto embeds.
func (s *pooledLookupGateSM) BytesLookup(key []byte) ([]byte, error) {
	return s.BytesLookupInto(key, nil)
}

// BytesLookupInto copies the key into dst once the gate is open.
func (s *pooledLookupGateSM) BytesLookupInto(key, dst []byte) ([]byte, error) {
	s.entered.Add(1)
	<-s.release
	return append(dst[:0], key...), nil
}

var _ sm.NALookupInto = (*pooledLookupGateSM)(nil)

// roleChangeFixture is an observer cluster whose replica 4 runs as a full
// replica the membership does not list yet, on a state machine whose lookups
// wait at a gate.
type roleChangeFixture struct {
	c       *observerCluster
	n       *observerNode
	ns      *nodeState
	entered atomic.Int64
	// release opens the gate. It is idempotent.
	release func()
}

// newRoleChangeFixture starts the fixture; pooled selects the state machine
// that supports the pooled lookup.
func newRoleChangeFixture(t *testing.T, pooled bool) *roleChangeFixture {
	t.Helper()
	c := newObserverCluster(t)
	c.startVoters()
	c.put("k", "v")
	gate := make(chan struct{})
	f := &roleChangeFixture{
		c:       c,
		n:       c.nodes[observerID-1],
		release: sync.OnceFunc(func() { close(gate) }),
	}
	// Registered after the cluster's own cleanup, so it runs before any host
	// closes and waits for a parked lookup.
	t.Cleanup(f.release)
	create := func(_, _ uint64) interface{} {
		if pooled {
			return &pooledLookupGateSM{entered: &f.entered, release: gate}
		}
		return &lookupGateSM{entered: &f.entered, release: gate}
	}
	scfg := testShardConfig(observerShard, observerID)
	scfg.CheckQuorum = config.BoolPtr(false)
	scfg.MemberIdentities = c.voterIdentities()
	if err := f.n.host.StartShard(nil, true, create, scfg); err != nil {
		t.Fatalf("replica 4 StartShard(join=true): %v", err)
	}
	ns, err := f.n.host.getNode(observerShard)
	if err != nil {
		t.Fatalf("getNode (replica 4): %v", err)
	}
	f.ns = ns
	return f
}

// changeRole admits replica 4 as a witness and waits until it has latched the
// role mismatch.
func (f *roleChangeFixture) changeRole(t *testing.T) {
	t.Helper()
	if f.n.host.roleMismatch(f.ns) {
		t.Fatal("fixture: replica 4 reports a role mismatch before its admission")
	}
	addReplica4AsWitness(t, f.c, f.n)
	if !waitUntil(20*time.Second, func() bool { return f.n.host.roleMismatch(f.ns) }) {
		t.Fatal("replica 4 never latched the role mismatch of its admission as a witness")
	}
}

// roleChangeCall is one read; a nil byte slice is returned as a nil result.
type roleChangeCall func(ctx context.Context, h *Host) (any, error)

// roleChangeBufResult releases a pooled read and turns its answer into a
// roleChangeCall result.
func roleChangeBufResult(buf []byte, release func(), err error) (any, error) {
	answer := string(buf)
	release()
	if buf == nil {
		return nil, err
	}
	return answer, err
}

func roleChangeSyncRead(ctx context.Context, h *Host) (any, error) {
	return h.SyncRead(ctx, observerShard, []byte("k"))
}

func roleChangeSyncReadBuf(ctx context.Context, h *Host) (any, error) {
	return roleChangeBufResult(h.SyncReadBuf(ctx, observerShard, []byte("k")))
}

// roleChangeRead is a read running in its own goroutine.
type roleChangeRead struct {
	finished chan struct{}
	result   any // result and err are set before finished is closed
	err      error
}

// start runs call on h. A cleanup opens the gate and waits for the read, so
// it has returned before a cleanup registered earlier runs.
func (f *roleChangeFixture) start(t *testing.T, h *Host, call roleChangeCall) *roleChangeRead {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	r := &roleChangeRead{finished: make(chan struct{})}
	t.Cleanup(func() {
		f.release()
		cancel()
		select {
		case <-r.finished:
		case <-time.After(30 * time.Second):
			t.Error("the read did not return after its context was cancelled")
		}
	})
	go func() {
		defer close(r.finished)
		r.result, r.err = call(ctx, h)
	}()
	return r
}

// requireRefused waits for the read and checks that its answer was dropped.
func (r *roleChangeRead) requireRefused(t *testing.T) {
	t.Helper()
	select {
	case <-r.finished:
	case <-time.After(30 * time.Second):
		t.Fatal("the read did not return after the role change")
	}
	if !errors.Is(r.err, ErrInvalidOperation) {
		t.Errorf("read across the role change = %v, want ErrInvalidOperation", r.err)
	}
	if r.result != nil {
		t.Errorf("read across the role change returned %v, want a nil result", r.result)
	}
}

// requireRefusedDuringLookup starts call on h, changes the role of replica 4
// while the lookup is at the gate, and checks that the read is refused.
func (f *roleChangeFixture) requireRefusedDuringLookup(t *testing.T, h *Host, call roleChangeCall) {
	t.Helper()
	r := f.start(t, h, call)
	if !waitUntil(20*time.Second, func() bool { return f.entered.Load() == 1 }) {
		t.Fatalf("the read entered %d lookups on replica 4, want 1", f.entered.Load())
	}
	f.changeRole(t)
	f.release()
	r.requireRefused(t)
}

// newReplica4ReadHost returns a host that leads a shard with the ID of the
// fixture's shard and whose reads are registered on a node state carrying
// replica 4's peer and state machine: a linearizable read on it is confirmed
// by the host's own shard and answered from replica 4, on the one node state
// it was registered on.
func (f *roleChangeFixture) newReplica4ReadHost(t *testing.T) *Host {
	t.Helper()
	x := newTestHost(t)
	create := func(_, _ uint64) interface{} { return &mockStateMachine{} }
	if err := x.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, create,
		testShardConfig(observerShard, 1)); err != nil {
		t.Fatalf("StartShard (read host): %v", err)
	}
	waitForLeader(t, x, observerShard)
	// A read answered here means own has applied every index a later read is
	// confirmed at.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := x.SyncRead(ctx, observerShard, []byte("k")); err != nil {
		t.Fatalf("SyncRead (read host, own replica): %v", err)
	}
	own := testLoadNode(x, observerShard)
	view := &nodeState{
		shardID:          observerShard,
		replicaID:        own.replicaID,
		cfg:              own.cfg,
		nodes:            map[uint64]string{own.replicaID: "127.0.0.1:5000"},
		requestPool:      own.requestPool,
		pendingReads:     make(map[uint64]*pendingRead),
		pendingSnapshots: make(map[uint64]*RequestState),
		openStopper:      make(chan struct{}),
		peer:             f.ns.peer,
		rsm:              f.ns.rsm,
	}
	view.health.Store(uint32(ShardHealthy))
	view.lastApplied.Store(own.lastApplied.Load())
	x.nodes.Store(observerShard, view)
	t.Cleanup(func() { x.nodes.Store(observerShard, own) })
	return x
}

// newOwnReadHost returns a host whose single replica leads the fixture's shard
// and so confirms its own reads. Lookups pass at once and are counted in
// f.entered, so a missing check fails the test and does not hang it.
func newOwnReadHost(t *testing.T, pooled bool) (*roleChangeFixture, *Host) {
	t.Helper()
	gate := make(chan struct{})
	close(gate)
	f := &roleChangeFixture{release: func() {}}
	create := func(_, _ uint64) interface{} {
		if pooled {
			return &pooledLookupGateSM{entered: &f.entered, release: gate}
		}
		return &lookupGateSM{entered: &f.entered, release: gate}
	}
	h := newTestHost(t)
	if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, create,
		testShardConfig(observerShard, 1)); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	waitForLeader(t, h, observerShard)
	f.ns = testLoadNode(h, observerShard)
	return f, h
}

// makeOwnReplicaWitness commits a change that names replica 1, the fixture's
// own, a witness. No leader of this build proposes one for an existing voter,
// so the entry arrives as the append of a leader of the next term. The sender,
// replica 2, is no member: this relies on raft taking a Replicate of a higher
// term from any sender. If the step path comes to refuse a non-member, the
// wait below fails, and the fixture then needs a second voter as the sender.
func (f *roleChangeFixture) makeOwnReplicaWitness(t *testing.T, h *Host) {
	t.Helper()
	cc := proto.ConfigChange{Type: proto.AddWitness, ReplicaID: 1, Address: "127.0.0.1:5000"}
	cmd := make([]byte, cc.Size())
	if _, err := cc.MarshalTo(cmd); err != nil {
		t.Fatalf("MarshalTo: %v", err)
	}
	last := h.engine.GetNode(observerShard).CommittedIndex()
	_, term := f.ns.peer.LeaderAndTerm()
	if !h.engine.DeliverMessage(observerShard, proto.Message{
		Type: proto.Replicate, From: 2, To: 1, ShardID: observerShard, Term: term + 1,
		LogIndex: last, LogTerm: term, Commit: last + 1,
		Entries: []proto.Entry{{Index: last + 1, Term: term + 1, Type: proto.EntryConfigChange, Cmd: cmd}},
	}) {
		t.Fatal("the append that changes the role was not delivered")
	}
	if !waitUntil(20*time.Second, func() bool { return h.roleMismatch(f.ns) }) {
		t.Fatal("the replica never latched the role mismatch of its change to a witness")
	}
}

// TestSyncRead_RoleChangeAroundLookupRefused checks that SyncRead and
// SyncReadBuf give no answer from a replica the membership names a witness
// after the read index was confirmed: not when the change lands before the
// lookup, and not when it lands while the lookup runs. It must not run in
// parallel, because syncReadLookupHook is global.
func TestSyncRead_RoleChangeAroundLookupRefused(t *testing.T) {
	during := []struct {
		name   string
		pooled bool
		call   roleChangeCall
	}{
		{"SyncRead", false, roleChangeSyncRead},
		{"SyncReadBuf pooled", true, roleChangeSyncReadBuf},
		{"SyncReadBuf fallback", false, roleChangeSyncReadBuf},
	}
	for _, tc := range during {
		t.Run("during lookup/"+tc.name, func(t *testing.T) {
			f := newRoleChangeFixture(t, tc.pooled)
			f.requireRefusedDuringLookup(t, f.newReplica4ReadHost(t), tc.call)
		})
	}

	before := []struct {
		name   string
		pooled bool
		call   roleChangeCall
	}{
		{"SyncRead", false, roleChangeSyncRead},
		{"SyncReadBuf", true, roleChangeSyncReadBuf},
	}
	for _, tc := range before {
		t.Run("before lookup/"+tc.name, func(t *testing.T) {
			f, h := newOwnReadHost(t, tc.pooled)
			reached, proceed := make(chan struct{}), make(chan struct{})
			goOn := sync.OnceFunc(func() { close(proceed) })
			hook := sync.OnceFunc(func() { close(reached); <-proceed })
			syncReadLookupHook.Store(&hook)
			t.Cleanup(func() { syncReadLookupHook.Store(nil) })
			r := f.start(t, h, tc.call)
			t.Cleanup(goOn)
			select {
			case <-reached:
			case <-r.finished:
				t.Fatalf("the read ended before its lookup: %v, %v", r.result, r.err)
			case <-time.After(30 * time.Second):
				t.Fatal("the read did not get its read index")
			}
			f.makeOwnReplicaWitness(t, h)
			goOn()
			r.requireRefused(t)
			if n := f.entered.Load(); n != 0 {
				t.Errorf("the read entered %d lookups after the role change, want 0", n)
			}
		})
	}
}
