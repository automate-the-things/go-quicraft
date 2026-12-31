package raft

import (
	"errors"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// forwardTestBindings is a stand-in for Peer.boundConfigChanges on a bare raft.
type forwardTestBindings struct {
	mu   sync.Mutex
	keys map[uint64]struct{}
}

func (b *forwardTestBindings) bind(key uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.keys[key] = struct{}{}
}

func (b *forwardTestBindings) take(key uint64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.keys[key]
	delete(b.keys, key)
	return ok
}

func (b *forwardTestBindings) bound(key uint64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.keys[key]
	return ok
}

func forwardTestConfigChange(t *testing.T, key, replicaID uint64) proto.Message {
	t.Helper()
	cc := proto.ConfigChange{Type: proto.AddNonVoting, ReplicaID: replicaID, Address: "127.0.0.1:7000"}
	return proto.Message{
		Type:    proto.Propose,
		Origin:  proto.OriginLocal,
		Entries: []proto.Entry{{Type: proto.EntryConfigChange, Key: key, Cmd: marshalConfigChange(t, cc)}},
	}
}

// TestRaft_BoundConfigChangeNotForwarded: the binding of a bound config change
// (index 0 with MustMatchConfigChangeID) lives only on the replica that
// proposed it, and the encoded entry carries index 0. Once leadership has
// moved, forwarding the entry to the new leader would commit it as an
// unbound add, so the former leader refuses it locally with
// ErrStaleConfigChange, forwards nothing and forgets the binding. An unbound
// config change is still forwarded.
func TestRaft_BoundConfigChangeNotForwarded(t *testing.T) {
	members := map[uint64]string{1: "a1", 2: "a2", 3: "a3"}
	r1 := newTestRaftWithMembers(1, members)
	r2 := newTestRaftWithMembers(2, members)
	b := &forwardTestBindings{keys: map[uint64]struct{}{}}
	r1.takeBoundConfigChange = b.take

	// The add is bound and queued while replica 1 leads.
	electLeader(r1)
	const boundKey, unboundKey = 101, 102
	b.bind(boundKey)

	// Leadership moves to replica 2 before the worker takes the entry.
	r1.becomeFollower(r1.term+1, 2)
	electLeader(r2)
	commitOwnTermEntry(t, r2)
	r1.msgs = nil
	lastBefore := r2.log.lastIndex()

	err := r1.step(forwardTestConfigChange(t, boundKey, 50))
	if !errors.Is(err, ErrStaleConfigChange) {
		t.Fatalf("bound config change on a non-leader = %v, want ErrStaleConfigChange", err)
	}
	if fwd := collectMessages(r1, proto.Propose); len(fwd) != 0 {
		t.Fatalf("bound config change forwarded to the new leader: %d Propose messages", len(fwd))
	}
	if b.bound(boundKey) {
		t.Fatal("refused bound config change left its binding behind")
	}
	if got := r2.log.lastIndex(); got != lastBefore {
		t.Fatalf("new leader log grew from %d to %d", lastBefore, got)
	}

	// An unbound config change forwards as before, and the new leader
	// appends it.
	if err := r1.step(forwardTestConfigChange(t, unboundKey, 51)); err != nil {
		t.Fatalf("unbound config change on a follower: %v", err)
	}
	fwd := collectMessages(r1, proto.Propose)
	if len(fwd) != 1 || fwd[0].To != 2 {
		t.Fatalf("unbound config change: %d Propose messages, want 1 to replica 2", len(fwd))
	}
	fwd[0].From = 1
	fwd[0].Term = r2.term
	fwd[0].Origin = 0
	if err := r2.step(fwd[0]); err != nil {
		t.Fatalf("new leader refused the forwarded unbound change: %v", err)
	}
	if got := r2.log.lastIndex(); got != lastBefore+1 {
		t.Fatalf("new leader log at %d after the forwarded change, want %d", got, lastBefore+1)
	}
}

// TestRaft_BoundConfigChangeRefusedAlone pins that a bound config change in
// a batch on a non-leader is refused for its own entry: the batch's other
// entries, an unbound change among them, are forwarded to the leader in
// order and appended there, and with no leader known, or while campaigning,
// each is refused with its own error.
func TestRaft_BoundConfigChangeRefusedAlone(t *testing.T) {
	members := map[uint64]string{1: "a1", 2: "a2", 3: "a3"}
	r1 := newTestRaftWithMembers(1, members)
	r2 := newTestRaftWithMembers(2, members)
	b := &forwardTestBindings{keys: map[uint64]struct{}{}}
	r1.takeBoundConfigChange = b.take
	const boundKey, unboundKey = 101, 102
	batch := func() proto.Message {
		msg := forwardTestConfigChange(t, unboundKey, 51)
		bound := forwardTestConfigChange(t, boundKey, 50).Entries[0]
		msg.Entries = []proto.Entry{
			{Key: 1, Type: proto.EntryNormal, Cmd: []byte("a")},
			msg.Entries[0],
			bound,
			{Key: 3, Type: proto.EntryNormal, Cmd: []byte("c")},
		}
		return msg
	}

	// No leader known: every entry is refused, each with its own error.
	b.bind(boundKey)
	err := r1.step(batch())
	var refused *ProposalEntriesRefusedError
	if !errors.As(err, &refused) || len(refused.Refused) != 4 {
		t.Fatalf("no leader: step returned %v, want a *ProposalEntriesRefusedError naming all 4 entries", err)
	}
	for i, got := range refused.Refused {
		var notLeader *NotLeaderError
		ok := errors.As(got.Err, &notLeader)
		if i == 2 {
			ok = errors.Is(got.Err, ErrBoundConfigChangeNotLeader)
		}
		if got.Pos != i || !ok {
			t.Fatalf("no leader: refused[%d] = pos %d %v", i, got.Pos, got.Err)
		}
	}
	if b.bound(boundKey) {
		t.Fatal("no leader: refused bound config change left its binding behind")
	}

	// Leader known: only the bound change is refused.
	electLeader(r2)
	commitOwnTermEntry(t, r2)
	r1.becomeFollower(r2.term, 2)
	r1.msgs = nil
	lastBefore := r2.log.lastIndex()
	b.bind(boundKey)
	in := batch()
	err = r1.step(in)
	refused = nil
	if !errors.As(err, &refused) || len(refused.Refused) != 1 ||
		refused.Refused[0].Pos != 2 || refused.Refused[0].Entry.Key != boundKey ||
		!errors.Is(refused.Refused[0].Err, ErrBoundConfigChangeNotLeader) {
		t.Fatalf("leader known: step returned %v, want the bound change at position 2 refused alone", err)
	}
	if b.bound(boundKey) {
		t.Fatal("leader known: refused bound config change left its binding behind")
	}
	// The queued Propose must own its entries: the engine recycles the
	// input batch's buffer before raft sends the message, so overwrite every
	// input entry struct before inspecting what is forwarded. A filter that
	// compacted the kept entries in place would forward the overwrites.
	for i := range in.Entries {
		in.Entries[i] = proto.Entry{Key: 900 + uint64(i), Type: proto.EntryNormal, Cmd: []byte("recycled")}
	}
	fwd := collectMessages(r1, proto.Propose)
	if len(fwd) != 1 || fwd[0].To != 2 || len(fwd[0].Entries) != 3 {
		t.Fatalf("leader known: forwarded %+v, want one Propose of 3 entries to replica 2", fwd)
	}
	for i, key := range []uint64{1, unboundKey, 3} {
		if fwd[0].Entries[i].Key != key {
			t.Fatalf("leader known: forwarded entry %d has key %d, want %d", i, fwd[0].Entries[i].Key, key)
		}
	}
	fwd[0].From = 1
	fwd[0].Term = r2.term
	fwd[0].Origin = 0
	if err := r2.step(fwd[0]); err != nil {
		t.Fatalf("leader refused the forwarded entries: %v", err)
	}
	if got := r2.log.lastIndex(); got != lastBefore+3 {
		t.Fatalf("leader log at %d after the forwarded entries, want %d", got, lastBefore+3)
	}

	// Campaigning: a candidate knows no leader, so every entry is refused
	// with its own error, the binding is consumed, and nothing is forwarded
	// or appended.
	r1.becomeCandidate()
	if r1.state != candidate {
		t.Fatalf("replica 1 state = %v, want candidate", r1.state)
	}
	r1.msgs = nil
	candLast := r1.log.lastIndex()
	b.bind(boundKey)
	err = r1.step(batch())
	refused = nil
	if !errors.As(err, &refused) || len(refused.Refused) != 4 {
		t.Fatalf("candidate: step returned %v, want a *ProposalEntriesRefusedError naming all 4 entries", err)
	}
	for i, got := range refused.Refused {
		var notLeader *NotLeaderError
		ok := errors.As(got.Err, &notLeader)
		if i == 2 {
			ok = errors.Is(got.Err, ErrBoundConfigChangeNotLeader)
		}
		if got.Pos != i || !ok {
			t.Fatalf("candidate: refused[%d] = pos %d %v", i, got.Pos, got.Err)
		}
	}
	if b.bound(boundKey) {
		t.Fatal("candidate: refused bound config change left its binding behind")
	}
	if fwd := collectMessages(r1, proto.Propose); len(fwd) != 0 {
		t.Fatalf("candidate: forwarded %d Propose messages, want none", len(fwd))
	}
	if got := r1.log.lastIndex(); got != candLast {
		t.Fatalf("candidate: log grew from %d to %d", candLast, got)
	}
}
