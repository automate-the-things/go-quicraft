// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"context"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// logPosition is the index and the term of one entry.
type logPosition struct{ index, term uint64 }

// scriptedLeader is replica 1 of a shard with the voters 1, 2 and 3 of which
// only replica 1 runs. The test sends it the appends of a leader, so it decides
// which entries are in the log of replica 1 and how far they are committed.
type scriptedLeader struct {
	t  *testing.T
	h  *Host
	ns *nodeState
	// from is the replica the test plays, and term that of its last append.
	from uint64
	term uint64
	last logPosition
	// committed is the last commit index the test sent.
	committed uint64
	// key is the proposal key of the entries the test sends.
	key uint64
}

// scriptedMembers are the bootstrap members of the scripted shard.
func scriptedMembers() map[uint64]string {
	return map[uint64]string{1: "127.0.0.1:5000", 2: "127.0.0.1:5002", 3: "127.0.0.1:5003"}
}

// startScriptedFollower starts replica 1 with only the bootstrap entry in its
// log.
func startScriptedFollower(t *testing.T) *scriptedLeader {
	t.Helper()
	h := newTestHost(t)
	l := &scriptedLeader{t: t, h: h, from: 2, last: logPosition{index: 1, term: 1}, committed: 1}
	l.start()
	return l
}

// start starts replica 1, on its kept log if it has one, and waits until it has
// applied the bootstrap entry. A long election timeout keeps it from
// campaigning between two appends.
func (l *scriptedLeader) start() {
	l.t.Helper()
	scfg := testShardConfig(1, 1)
	scfg.ElectionRTT = 1000
	if err := l.h.StartShard(scriptedMembers(), false, testCreateFunc, scfg); err != nil {
		l.t.Fatalf("StartShard: %v", err)
	}
	l.ns = testLoadNode(l.h, 1)
	if !waitUntil(addressOwnerWait, func() bool { return l.ns.lastApplied.Load() >= 1 }) {
		l.t.Fatal("replica 1 never applied its bootstrap entry")
	}
}

// appendAt sends the entries of a new leader directly after prev, with the
// given commit index, and returns the position of the last one. Whatever the
// log of replica 1 holds after prev is replaced. The term rises by far more
// than replica 1 can raise its own by campaigning while a test runs.
func (l *scriptedLeader) appendAt(prev logPosition, commit uint64, changes ...proto.ConfigChange) logPosition {
	l.t.Helper()
	l.term += 1000
	msg := proto.Message{
		Type: proto.Replicate, From: l.from, To: 1, ShardID: 1, Term: l.term,
		LogIndex: prev.index, LogTerm: prev.term, Commit: commit,
	}
	l.last = prev
	for i := range changes {
		cmd := make([]byte, changes[i].Size())
		if _, err := changes[i].MarshalTo(cmd); err != nil {
			l.t.Fatalf("MarshalTo: %v", err)
		}
		l.last = logPosition{index: l.last.index + 1, term: l.term}
		msg.Entries = append(msg.Entries, proto.Entry{
			Index: l.last.index, Term: l.last.term, Type: proto.EntryConfigChange, Key: l.key, Cmd: cmd,
		})
	}
	l.committed = commit
	if !l.h.engine.DeliverMessage(1, msg) {
		l.t.Fatal("the append was not delivered")
	}
	return l.last
}

// append sends uncommitted entries after the last one.
func (l *scriptedLeader) append(changes ...proto.ConfigChange) logPosition {
	l.t.Helper()
	return l.appendAt(l.last, l.committed, changes...)
}

// commit commits the log of replica 1 through its last entry.
func (l *scriptedLeader) commit() {
	l.t.Helper()
	l.appendAt(l.last, l.last.index)
}

// truncateAfter replaces the entries after prev by one that adds replica 9, and
// waits until that entry is in the log. The wait needs no address, so a test
// that expects an address to be unchanged knows when to look.
func (l *scriptedLeader) truncateAfter(prev logPosition) {
	l.t.Helper()
	n := l.term
	l.appendAt(prev, l.committed, markerAdd(n))
	l.waitMarker(n)
}

// markerAdd adds replica 9 with an identity that names n.
func markerAdd(n uint64) proto.ConfigChange {
	return proto.ConfigChange{
		Type: proto.AddNonVoting, ReplicaID: 9, Address: "127.0.0.1:5999", NodeIdentity: testIdentity(n),
	}
}

// waitMarker waits until the log of replica 1 holds markerAdd(n).
func (l *scriptedLeader) waitMarker(n uint64) {
	l.t.Helper()
	node := l.h.engine.GetNode(1)
	if !waitUntil(addressOwnerWait, func() bool {
		identity, ok := node.PendingMemberIdentity(9)
		return ok && identity == testIdentity(n)
	}) {
		l.t.Fatalf("the log never held the marker entry %d", n)
	}
}

// stop stops replica 1 once its last entry is on disk, so that a restart
// recovers it.
func (l *scriptedLeader) stop() {
	l.t.Helper()
	if !waitUntil(addressOwnerWait, func() bool {
		saved, _, err := l.h.logdb.IterateEntries(nil, 0, 1, 1, l.last.index, l.last.index+1, 1<<20)
		return err == nil && len(saved) == 1 && saved[0].Term == l.last.term
	}) {
		l.t.Fatalf("entry %d was never saved", l.last.index)
	}
	if err := l.h.StopShard(1); err != nil {
		l.t.Fatalf("StopShard: %v", err)
	}
}

// waitAddress waits until the registry gives want for replica; empty means that
// it has no address.
func (l *scriptedLeader) waitAddress(replica uint64, want, when string) {
	l.t.Helper()
	if !waitUntil(addressOwnerWait, func() bool {
		got, err := l.h.registry.Resolve(1, replica)
		return (err == nil) == (want != "") && got == want
	}) {
		requireAddress(l.t, l.h, replica, want, when)
		l.t.FailNow()
	}
}

// addCommitted commits an add of replica at addr and waits for its apply.
func (l *scriptedLeader) addCommitted(typ uint64, replica uint64, addr string) {
	l.t.Helper()
	before := l.ns.configChangeIndex.Load()
	l.append(addOf(typ, replica, addr))
	l.commit()
	waitAddApplied(l.t, l.ns, before, replica, addr, addressOwnerWait)
	requireAddress(l.t, l.h, replica, addr, "after its add committed")
}

func addOf(typ uint64, replica uint64, addr string) proto.ConfigChange {
	return proto.ConfigChange{Type: typ, ReplicaID: replica, Address: addr}
}

const (
	appendedAddr = "127.0.0.1:6401"
	earlierAddr  = "127.0.0.1:6402"
	laterAddr    = "127.0.0.1:6403"
)

// TestAppendedConfigChange_RegistersTheAddress appends an add on a replica that
// did not propose it. The replica must know the address before the entry
// commits, and keep it when it does.
func TestAppendedConfigChange_RegistersTheAddress(t *testing.T) {
	for name, typ := range map[string]uint64{
		"voter": proto.AddNode, "observer": proto.AddNonVoting, "witness": proto.AddWitness,
	} {
		t.Run(name, func(t *testing.T) {
			l := startScriptedFollower(t)
			before := l.ns.configChangeIndex.Load()
			l.append(addOf(typ, 4, appendedAddr))
			l.waitAddress(4, appendedAddr, "with its add in the log")
			if got := l.ns.configChangeIndex.Load(); got != before {
				t.Fatalf("the add applied at %d; the test must see it uncommitted", got)
			}

			l.commit()
			waitAddApplied(t, l.ns, before, 4, appendedAddr, addressOwnerWait)
			requireAddress(t, l.h, 4, appendedAddr, "after its add committed")
		})
	}
}

// TestTruncatedConfigChange_RestoresTheAddress replaces an add in the log by an
// entry of a later leader. The address from before the add must return.
func TestTruncatedConfigChange_RestoresTheAddress(t *testing.T) {
	t.Run("new member", func(t *testing.T) {
		l := startScriptedFollower(t)
		start := l.last
		l.append(addOf(proto.AddNode, 4, appendedAddr))
		l.waitAddress(4, appendedAddr, "with its add in the log")
		l.truncateAfter(start)
		l.waitAddress(4, "", "after its add was replaced")
	})
	t.Run("member with a new address", func(t *testing.T) {
		l := startScriptedFollower(t)
		l.addCommitted(proto.AddNonVoting, 4, earlierAddr)
		start := l.last
		l.append(addOf(proto.AddNode, 4, appendedAddr))
		l.waitAddress(4, appendedAddr, "with its add in the log")
		l.truncateAfter(start)
		l.waitAddress(4, earlierAddr, "after its add was replaced")
	})
	t.Run("role change that keeps the address", func(t *testing.T) {
		l := startScriptedFollower(t)
		l.addCommitted(proto.AddNonVoting, 4, earlierAddr)
		start := l.last
		l.append(addOf(proto.AddNode, 4, earlierAddr), markerAdd(1))
		l.waitMarker(1)
		requireAddress(t, l.h, 4, earlierAddr, "with its promotion in the log")
		l.truncateAfter(start)
		requireAddress(t, l.h, 4, earlierAddr, "after its promotion was replaced")
	})
	t.Run("only the later of two entries", func(t *testing.T) {
		l := startScriptedFollower(t)
		start := l.last
		first := l.append(addOf(proto.AddNonVoting, 4, earlierAddr))
		l.waitAddress(4, earlierAddr, "with its first add in the log")
		l.append(addOf(proto.AddNode, 4, laterAddr))
		l.waitAddress(4, laterAddr, "with its second add in the log")
		l.truncateAfter(first)
		l.waitAddress(4, earlierAddr, "after its second add was replaced")
		l.truncateAfter(start)
		l.waitAddress(4, "", "after its first add was replaced")
	})
	t.Run("both entries in one append", func(t *testing.T) {
		l := startScriptedFollower(t)
		start := l.last
		l.append(addOf(proto.AddNonVoting, 4, earlierAddr), addOf(proto.AddNode, 4, laterAddr))
		l.waitAddress(4, laterAddr, "with two adds in the log")
		l.truncateAfter(start)
		l.waitAddress(4, "", "after both adds were replaced")
	})
}

// TestAppendedRemoval_KeepsTheAddressUntilCommit appends a removal. The replica
// must keep the address until the removal commits.
func TestAppendedRemoval_KeepsTheAddressUntilCommit(t *testing.T) {
	l := startScriptedFollower(t)
	l.addCommitted(proto.AddNonVoting, 4, earlierAddr)
	l.append(proto.ConfigChange{Type: proto.RemoveNode, ReplicaID: 4}, markerAdd(1))
	l.waitMarker(1)
	requireAddress(t, l.h, 4, earlierAddr, "with its removal in the log")
	l.commit()
	l.waitAddress(4, "", "after its removal committed")
}

// TestAppendedConfigChange_EarlierEntryCommits commits the first of two adds of
// a member. The address of the second must stay, and the committed one must
// return when the second is replaced.
func TestAppendedConfigChange_EarlierEntryCommits(t *testing.T) {
	l := startScriptedFollower(t)
	first := l.append(addOf(proto.AddNonVoting, 4, earlierAddr))
	second := l.append(addOf(proto.AddNode, 4, laterAddr))
	l.waitAddress(4, laterAddr, "with two adds in the log")
	l.appendAt(second, first.index)
	if !waitUntil(addressOwnerWait, func() bool { return l.ns.configChangeIndex.Load() >= first.index }) {
		t.Fatal("the first add never applied")
	}
	requireAddress(t, l.h, 4, laterAddr, "after the first add applied")
	l.truncateAfter(first)
	l.waitAddress(4, earlierAddr, "after the second add was replaced")
}

// TestAppendedConfigChange_RefusedAtApply commits an add that the configuration
// refuses, because an observer cannot become a witness. The registry must end as
// the apply step leaves it, with no record of the entry.
func TestAppendedConfigChange_RefusedAtApply(t *testing.T) {
	l := startScriptedFollower(t)
	l.addCommitted(proto.AddNonVoting, 4, earlierAddr)
	before := l.ns.configChangeIndex.Load()
	l.append(addOf(proto.AddWitness, 4, appendedAddr))
	l.waitAddress(4, appendedAddr, "with the refused add in the log")
	l.commit()
	waitAddApplied(t, l.ns, before, 4, appendedAddr, addressOwnerWait)
	requireAddress(t, l.h, 4, appendedAddr, "after the apply step")
	if member, ok := l.ns.peer.MemberBinding(4); !ok || member.Address != earlierAddr {
		t.Fatalf("fixture: the configuration has %+v, %v for replica 4, want the refused add ignored", member, ok)
	}
	requireNoLoggedAddress(t, l.ns)
}

// TestAppendedConfigChange_StopAndRestart stops the shard with an add in the
// uncommitted part of its log. Nothing may stay in the registry, and the address
// must be back after a restart, before any leader has sent a message.
func TestAppendedConfigChange_StopAndRestart(t *testing.T) {
	l := startScriptedFollower(t)
	start := l.last
	l.append(addOf(proto.AddNode, 4, appendedAddr))
	l.waitAddress(4, appendedAddr, "with its add in the log")

	l.stop()
	for replica := uint64(1); replica <= 4; replica++ {
		requireAddress(t, l.h, replica, "", "after the stop")
	}

	l.start()
	requireAddress(t, l.h, 4, appendedAddr, "after the restart")
	l.truncateAfter(start)
	l.waitAddress(4, "", "after its add was replaced")
}

// TestAppendedConfigChange_RestartKeepsAMemberAddress restarts with an entry in
// the uncommitted part of the log that moves replica 3, a member StartShard is
// given with its earlier address.
func TestAppendedConfigChange_RestartKeepsAMemberAddress(t *testing.T) {
	l := startScriptedFollower(t)
	start := l.last
	l.append(addOf(proto.AddNode, 3, appendedAddr))
	l.waitAddress(3, appendedAddr, "with its new address in the log")
	l.stop()
	l.start()
	requireAddress(t, l.h, 3, appendedAddr, "after the restart")
	l.truncateAfter(start)
	l.waitAddress(3, scriptedMembers()[3], "after the entry was replaced")
}

// startWithLoggedProposal starts replica 1 as the leader of a shard whose other
// voter, replica 3, does not run, and requests an add of replica 2 there. It
// returns with the entry of the add in the log and on disk, last. The add cannot
// commit until the test takes the place of replica 3.
func startWithLoggedProposal(t *testing.T) *scriptedLeader {
	t.Helper()
	h := startSingleVoterShard(t)
	l := &scriptedLeader{t: t, h: h, ns: testLoadNode(h, 1), from: 3}
	ctx, cancel := context.WithTimeout(context.Background(), 2*addressOwnerWait)
	t.Cleanup(cancel)
	addAbsentVoter(ctx, t, h, 1, 3, "127.0.0.1:6404")
	pending, err := h.RequestAddObserver(ctx, 1, 2, appendedAddr, 0)
	if err != nil {
		t.Fatalf("RequestAddObserver: %v", err)
	}
	t.Cleanup(pending.Release)
	// The entry is looked up by its replica: the count of logged addresses can
	// still be that of the promotion of replica 3.
	var index uint64
	if !waitUntil(addressOwnerWait, func() bool {
		l.ns.lifecycleMu.Lock()
		defer l.ns.lifecycleMu.Unlock()
		index = l.ns.pendingAddrs[2].Index
		return index != 0
	}) {
		t.Fatal("the entry of the add was never followed")
	}
	requireAddress(t, h, 2, appendedAddr, "with the add in the log")
	l.last = l.savedAt(index)
	l.committed = index - 1
	return l
}

// savedAt waits until the entry at index is on disk and returns its position.
func (l *scriptedLeader) savedAt(index uint64) logPosition {
	l.t.Helper()
	pos, _ := l.savedEntry(index)
	return pos
}

// savedEntry is savedAt that returns the proposal key of the entry too.
func (l *scriptedLeader) savedEntry(index uint64) (pos logPosition, key uint64) {
	l.t.Helper()
	pos.index = index
	if !waitUntil(addressOwnerWait, func() bool {
		saved, _, err := l.h.logdb.IterateEntries(nil, 0, 1, 1, index, index+1, 1<<20)
		if err != nil || len(saved) != 1 {
			return false
		}
		pos.term, key = saved[0].Term, saved[0].Key
		return true
	}) {
		l.t.Fatalf("entry %d was never saved", index)
	}
	return pos, key
}

// waitNotLogged waits until the host has followed a log in which no entry gives
// replica an address.
func (l *scriptedLeader) waitNotLogged(replica uint64) {
	l.t.Helper()
	if !waitUntil(addressOwnerWait, func() bool {
		l.ns.lifecycleMu.Lock()
		defer l.ns.lifecycleMu.Unlock()
		_, logged := l.ns.pendingAddrs[replica]
		return !logged
	}) {
		l.t.Fatalf("an entry still gives replica %d an address", replica)
	}
}

// TestAppendedConfigChange_SharesTheRecordOfItsProposal lets a proposal of this
// host reach the log. The proposal and its entry must be one owner.
func TestAppendedConfigChange_SharesTheRecordOfItsProposal(t *testing.T) {
	l := startWithLoggedProposal(t)
	requireSpeculativeRecords(t, l.ns, 1)
	l.ns.lifecycleMu.Lock()
	defer l.ns.lifecycleMu.Unlock()
	if l.ns.loggedAddrs[2] != l.ns.speculativeAddrs[2] {
		t.Error("the add and its log entry have a record each, want one")
	}
}

// TestAppendedConfigChange_PromotionSharesTheRecordOfItsCall promotes an
// observer while the other voter does not run, so that the entry of the
// promotion stays in the log uncommitted. The entry must have the key of the
// call, and with it find the address record the call made.
func TestAppendedConfigChange_PromotionSharesTheRecordOfItsCall(t *testing.T) {
	h := startSingleVoterShard(t)
	ns := testLoadNode(h, 1)
	ctx, cancel := context.WithTimeout(context.Background(), addVoterWait)
	defer cancel()
	if err := h.SyncRequestAddObserver(ctx, 1, 2, earlierAddr, 0); err != nil {
		t.Fatalf("SyncRequestAddObserver: %v", err)
	}
	addAbsentVoter(ctx, t, h, 1, 3, "127.0.0.1:6404")
	standInReplica(t, h, 1, 2)

	var call *RequestState
	var entry raft.PendingAddress
	err := untilCaughtUp(ctx, func() error {
		rs, err := h.RequestAddNode(ctx, 1, 2, appendedAddr, 0)
		if err != nil {
			return err
		}
		t.Cleanup(rs.Release)
		call = rs
		var ended error
		if !waitUntil(addVoterWait, func() bool {
			select {
			case res := <-rs.ResultC():
				ended = res.Err
				return true
			default:
			}
			ns.lifecycleMu.Lock()
			defer ns.lifecycleMu.Unlock()
			entry = ns.pendingAddrs[2]
			return entry.Index != 0
		}) {
			t.Fatal("the entry of the promotion was never followed")
		}
		return ended
	})
	if err != nil {
		t.Fatalf("the promotion: %v", err)
	}
	if entry.Index == 0 {
		t.Fatal("fixture: the promotion ended, want its entry in the log uncommitted")
	}

	requireAddress(t, h, 2, appendedAddr, "with the promotion in the log")
	if entry.Key != call.key {
		t.Errorf("the entry of the promotion has key %d, want %d of its call", entry.Key, call.key)
	}
	requireSpeculativeRecords(t, ns, 1)
	ns.lifecycleMu.Lock()
	defer ns.lifecycleMu.Unlock()
	if logged := ns.loggedAddrs[2]; logged == nil || logged != ns.speculativeAddrs[2] || logged.key != entry.Key {
		t.Errorf("the entry holds the record %+v and the call %+v, want one record with key %d",
			logged, ns.speculativeAddrs[2], entry.Key)
	}
}

// TestAppendedConfigChange_OutlivesItsProposal lets a request of this host fail
// with its entry in the log. The entry can still commit, so the address stays
// until the entry is replaced, and for good when it commits.
func TestAppendedConfigChange_OutlivesItsProposal(t *testing.T) {
	for _, tc := range []struct {
		name string
		end  func(t *testing.T, l *scriptedLeader)
	}{
		{"the entry is replaced", func(_ *testing.T, l *scriptedLeader) {
			l.truncateAfter(l.savedAt(l.last.index - 1))
			l.waitAddress(2, "", "after the add was replaced")
		}},
		{"the entry commits", func(t *testing.T, l *scriptedLeader) {
			before := l.ns.configChangeIndex.Load()
			l.commit()
			waitAddApplied(t, l.ns, before, 2, appendedAddr, addressOwnerWait)
			requireAddress(t, l.h, 2, appendedAddr, "after the add committed")
			requireNoLoggedAddress(t, l.ns)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := startWithLoggedProposal(t)
			l.h.sweepPendingProposals(l.ns, time.Now().Add(time.Hour))
			requireAddress(t, l.h, 2, appendedAddr, "after the request failed")
			requireSpeculativeRecords(t, l.ns, 0)
			tc.end(t, l)
			requireSpeculativeRecords(t, l.ns, 0)
		})
	}
}

// TestTruncatedConfigChange_ReplacedProposal lets another leader replace the
// entry of a request of this host that has not ended. The address of the
// request may return only with its entry.
func TestTruncatedConfigChange_ReplacedProposal(t *testing.T) {
	// The loss of the leadership ends the request too, at a moment the test
	// cannot choose, so the rollback of the request waits until endRequest.
	replaced := func(t *testing.T) (l *scriptedLeader, prev logPosition, key uint64, request *heldRollback) {
		t.Helper()
		l = startWithLoggedProposal(t)
		_, key = l.savedEntry(l.last.index)
		request = sweepAndHoldRollback(t, l.h, l.ns)
		prev = l.savedAt(l.last.index - 1)
		l.appendAt(prev, l.committed, addOf(proto.AddNonVoting, 2, laterAddr))
		l.waitAddress(2, laterAddr, "after another add replaced the one of the request")
		requireSpeculativeRecords(t, l.ns, 2)
		return l, prev, key, request
	}
	endRequest := func(t *testing.T, l *scriptedLeader, request *heldRollback, want string) {
		t.Helper()
		request.finish(t)
		requireAddress(t, l.h, 2, want, "after the request ended")
		requireSpeculativeRecords(t, l.ns, 0)
	}
	t.Run("the other entry is replaced too", func(t *testing.T) {
		l, prev, _, request := replaced(t)
		l.truncateAfter(prev)
		l.waitAddress(2, "", "with neither add in the log")
		endRequest(t, l, request, "")
	})
	t.Run("the entry returns", func(t *testing.T) {
		l, prev, key, request := replaced(t)
		l.key = key
		l.appendAt(prev, l.committed, addOf(proto.AddNonVoting, 2, appendedAddr))
		l.key = 0
		l.waitAddress(2, appendedAddr, "with the add of the request in the log again")
		requireSpeculativeRecords(t, l.ns, 1)
		endRequest(t, l, request, appendedAddr)
		l.truncateAfter(prev)
		l.waitAddress(2, "", "after the add was replaced again")
	})
	t.Run("the entry returns before that of a second request", func(t *testing.T) {
		l := startWithLoggedProposal(t)
		prev := l.savedAt(l.last.index - 1)
		_, key := l.savedEntry(l.last.index)
		// The first request ends, and its entry stays in the log.
		l.h.sweepPendingProposals(l.ns, time.Now().Add(time.Hour))
		var second *heldRollback
		beforeNextDelivery(t, func() {
			second = sweepAndHoldRollback(t, l.h, l.ns)
			l.appendAt(prev, l.committed, addOf(proto.AddNonVoting, 2, laterAddr))
			l.waitAddress(2, laterAddr, "after another add replaced the one of the first request")
			l.key = key
			l.appendAt(prev, l.committed, addOf(proto.AddNonVoting, 2, appendedAddr))
			l.key = 0
			l.waitAddress(2, appendedAddr, "with the add of the first request in the log again")
			l.truncateAfter(prev)
			l.waitNotLogged(2)
			requireAddress(t, l.h, 2, appendedAddr, "with the second request not ended")
			requireSpeculativeRecords(t, l.ns, 1)
		})
		ctx, cancel := context.WithTimeout(context.Background(), 2*addressOwnerWait)
		defer cancel()
		rs, err := l.h.RequestAddObserver(ctx, 1, 2, appendedAddr, 0)
		if err != nil {
			t.Fatalf("second RequestAddObserver: %v", err)
		}
		defer rs.Release()
		endRequest(t, l, second, "")
	})
}

// TestFollowPendingAddresses_WithProposals mixes the entries of another host
// with proposals of this one, in the orders a leader change can give.
func TestFollowPendingAddresses_WithProposals(t *testing.T) {
	// view is a log with the entry of another host, own one with the entry of a
	// proposal of this host.
	view := func(index uint64, addr string) map[uint64]raft.PendingAddress {
		return map[uint64]raft.PendingAddress{2: {Address: addr, Index: index, Key: 1}}
	}
	own := func(index uint64, rec *speculativeAddress) map[uint64]raft.PendingAddress {
		return map[uint64]raft.PendingAddress{2: {Address: rec.addr, Index: index, Key: rec.key}}
	}
	propose := func(t *testing.T, h *Host, ns *nodeState, addr string) *speculativeAddress {
		t.Helper()
		rec, err := h.preRegisterAddress(ns, ns.peer, addOf(proto.AddNonVoting, 2, addr), nextRequestKey())
		if err != nil {
			t.Fatalf("preRegisterAddress: %v", err)
		}
		return rec
	}
	for _, tc := range []struct {
		name string
		run  func(t *testing.T, h *Host, ns *nodeState)
	}{
		{"the proposal reaches the log after another entry", func(t *testing.T, h *Host, ns *nodeState) {
			rec := propose(t, h, ns, earlierAddr)
			h.followPendingAddresses(ns, view(100, laterAddr))
			requireAddress(t, h, 2, laterAddr, "with the other entry in the log")
			h.followPendingAddresses(ns, own(101, rec))
			requireAddress(t, h, 2, earlierAddr, "with the entry of the proposal in the log")
			requireSpeculativeRecords(t, ns, 1)
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, rec)
		}},
		{"the entry goes before the proposal fails", func(t *testing.T, h *Host, ns *nodeState) {
			h.followPendingAddresses(ns, view(100, earlierAddr))
			rec := propose(t, h, ns, laterAddr)
			requireSpeculativeRecords(t, ns, 2)
			h.followPendingAddresses(ns, nil)
			requireAddress(t, h, 2, laterAddr, "after the entry left the log")
			requireSpeculativeRecords(t, ns, 1)
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, rec)
		}},
		{"the proposal fails before the entry goes", func(t *testing.T, h *Host, ns *nodeState) {
			h.followPendingAddresses(ns, view(100, earlierAddr))
			rec := propose(t, h, ns, laterAddr)
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, rec)
			requireAddress(t, h, 2, earlierAddr, "after the proposal failed")
			h.followPendingAddresses(ns, nil)
		}},
		{"the proposal fails before its own entry goes", func(t *testing.T, h *Host, ns *nodeState) {
			rec := propose(t, h, ns, earlierAddr)
			h.followPendingAddresses(ns, own(100, rec))
			later := propose(t, h, ns, laterAddr)
			// Twice: a failed delivery can run the rollback a second time.
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, rec)
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, rec)
			requireAddress(t, h, 2, laterAddr, "with a later proposal")
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, later)
			requireAddress(t, h, 2, earlierAddr, "after both proposals failed")
			requireSpeculativeRecords(t, ns, 0)
			h.followPendingAddresses(ns, nil)
			requireAddress(t, h, 2, "", "after the entry left the log")
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, rec)
		}},
		{"a later proposal fails after both entries went", func(t *testing.T, h *Host, ns *nodeState) {
			rec := propose(t, h, ns, appendedAddr)
			h.followPendingAddresses(ns, own(100, rec))
			h.followPendingAddresses(ns, view(100, earlierAddr))
			later := propose(t, h, ns, laterAddr)
			requireSpeculativeRecords(t, ns, 3)
			h.followPendingAddresses(ns, nil)
			requireAddress(t, h, 2, laterAddr, "with a proposal that has not reached the log")
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, later)
			requireAddress(t, h, 2, "", "after the later proposal failed")
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, rec)
		}},
		{"an unlogged proposal is below the entry that goes", func(t *testing.T, h *Host, ns *nodeState) {
			rec := propose(t, h, ns, appendedAddr)
			h.followPendingAddresses(ns, own(100, rec))
			unlogged := propose(t, h, ns, laterAddr)
			h.followPendingAddresses(ns, view(100, earlierAddr))
			requireAddress(t, h, 2, earlierAddr, "with the other entry in the log")
			h.followPendingAddresses(ns, nil)
			requireAddress(t, h, 2, laterAddr, "after the other entry left the log")
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, unlogged)
			requireAddress(t, h, 2, "", "after the unlogged proposal failed")
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, rec)
		}},
		{"the later of two logged proposals is replaced", func(t *testing.T, h *Host, ns *nodeState) {
			rec := propose(t, h, ns, earlierAddr)
			later := propose(t, h, ns, laterAddr)
			h.followPendingAddresses(ns, own(100, rec))
			h.followPendingAddresses(ns, own(101, later))
			requireAddress(t, h, 2, laterAddr, "with both entries in the log")
			h.followPendingAddresses(ns, own(100, rec))
			requireAddress(t, h, 2, earlierAddr, "after the later entry left the log")
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, later)
			requireAddress(t, h, 2, earlierAddr, "after the later proposal failed")
			h.followPendingAddresses(ns, nil)
			requireAddress(t, h, 2, "", "after the earlier entry left the log")
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, rec)
		}},
		{"a second proposal of the address reaches the log", func(t *testing.T, h *Host, ns *nodeState) {
			rec := propose(t, h, ns, appendedAddr)
			h.followPendingAddresses(ns, own(100, rec))
			h.followPendingAddresses(ns, view(100, earlierAddr))
			second := propose(t, h, ns, appendedAddr)
			h.followPendingAddresses(ns, own(101, second))
			requireAddress(t, h, 2, appendedAddr, "with the entry of the second proposal in the log")
			h.followPendingAddresses(ns, nil)
			requireAddress(t, h, 2, "", "after that entry left the log")
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, second)
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, rec)
		}},
		{"the entry of a replaced proposal returns below a later one", func(t *testing.T, h *Host, ns *nodeState) {
			rec := propose(t, h, ns, appendedAddr)
			h.followPendingAddresses(ns, own(100, rec))
			h.followPendingAddresses(ns, view(100, earlierAddr))
			later := propose(t, h, ns, laterAddr)
			h.followPendingAddresses(ns, own(100, rec))
			requireAddress(t, h, 2, laterAddr, "with a later proposal")
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, later)
			requireAddress(t, h, 2, appendedAddr, "after the later proposal failed")
			h.followPendingAddresses(ns, nil)
			requireAddress(t, h, 2, "", "after the entry left the log again")
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, rec)
		}},
		{"the entry of a replaced proposal returns below a second one of the address", func(t *testing.T, h *Host, ns *nodeState) {
			rec := propose(t, h, ns, appendedAddr)
			h.followPendingAddresses(ns, own(100, rec))
			h.followPendingAddresses(ns, view(100, earlierAddr))
			second := propose(t, h, ns, appendedAddr)
			h.followPendingAddresses(ns, own(100, rec))
			requireAddress(t, h, 2, appendedAddr, "with the entry in the log again")
			h.followPendingAddresses(ns, nil)
			requireAddress(t, h, 2, appendedAddr, "with the second proposal not ended")
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, second)
			requireAddress(t, h, 2, "", "after the second proposal failed")
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, rec)
		}},
		{"an entry of another host has the address of an unlogged proposal", func(t *testing.T, h *Host, ns *nodeState) {
			rec := propose(t, h, ns, appendedAddr)
			h.followPendingAddresses(ns, view(100, appendedAddr))
			requireSpeculativeRecords(t, ns, 2)
			h.followPendingAddresses(ns, nil)
			requireAddress(t, h, 2, appendedAddr, "with the proposal not ended")
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, rec)
		}},
		{"an entry of another host replaces that of a proposal at its index and address", func(t *testing.T, h *Host, ns *nodeState) {
			rec := propose(t, h, ns, appendedAddr)
			h.followPendingAddresses(ns, own(100, rec))
			h.followPendingAddresses(ns, view(100, appendedAddr))
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, rec)
			requireAddress(t, h, 2, appendedAddr, "after the proposal failed")
			requireSpeculativeRecords(t, ns, 0)
			h.followPendingAddresses(ns, nil)
			requireAddress(t, h, 2, "", "after the other entry left the log")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := startSingleVoterShard(t)
			ns := testLoadNode(h, 1)
			tc.run(t, h, ns)
			h.followPendingAddresses(ns, nil)
			requireAddress(t, h, 2, "", "at the end")
			requireSpeculativeRecords(t, ns, 0)
			requireNoLoggedAddress(t, ns)
		})
	}
}

// TestFollowPendingAddresses_ReplacedProposalOfMember replaces the entry of a
// proposal that moves a committed member, and then the entry in its place. The
// committed address must return, not that of the proposal.
func TestFollowPendingAddresses_ReplacedProposalOfMember(t *testing.T) {
	h := startSingleVoterShard(t)
	ns := testLoadNode(h, 1)
	ctx, cancel := context.WithTimeout(context.Background(), addressOwnerWait)
	defer cancel()
	before := ns.configChangeIndex.Load()
	add, err := h.RequestAddObserver(ctx, 1, 2, earlierAddr, 0)
	if err != nil {
		t.Fatalf("RequestAddObserver: %v", err)
	}
	defer add.Release()
	waitAddApplied(t, ns, before, 2, earlierAddr, addressOwnerWait)

	rec, err := h.preRegisterAddress(ns, ns.peer, addOf(proto.AddNode, 2, appendedAddr), nextRequestKey())
	if err != nil {
		t.Fatalf("preRegisterAddress: %v", err)
	}
	for _, entry := range []raft.PendingAddress{
		{Address: appendedAddr, Index: 100, Key: rec.key},
		{Address: laterAddr, Index: 100, Key: 1},
	} {
		h.followPendingAddresses(ns, map[uint64]raft.PendingAddress{2: entry})
		requireAddress(t, h, 2, entry.Address, "with its entry in the log")
	}
	h.followPendingAddresses(ns, nil)
	requireAddress(t, h, 2, earlierAddr, "with neither entry in the log")
	h.rollbackPreRegisteredAddress(ns, ns.peer, 2, rec)
	requireAddress(t, h, 2, earlierAddr, "after the proposal failed")
	requireSpeculativeRecords(t, ns, 0)
	requireNoLoggedAddress(t, ns)
}

// TestReassertLoggedAddress covers an entry that reaches the log between the
// settling of an earlier commit and the registration of its address.
func TestReassertLoggedAddress(t *testing.T) {
	h := startSingleVoterShard(t)
	ns := testLoadNode(h, 1)
	if ns.settleSpeculativeAddress(2, 100, earlierAddr) {
		t.Fatal("an entry above 100 is reported with an empty log")
	}
	h.followPendingAddresses(ns, map[uint64]raft.PendingAddress{2: {Address: laterAddr, Index: 101}})
	h.publishCommittedAddress(1, 2, earlierAddr)
	h.reassertLoggedAddress(ns, 2, 100, earlierAddr)
	requireAddress(t, h, 2, laterAddr, "after the earlier address was published")
	h.followPendingAddresses(ns, nil)
	requireAddress(t, h, 2, earlierAddr, "after the later entry left the log")
	requireNoLoggedAddress(t, ns)
}

// requireNoLoggedAddress checks that no log entry holds an address record.
func requireNoLoggedAddress(t *testing.T, ns *nodeState) {
	t.Helper()
	ns.lifecycleMu.Lock()
	defer ns.lifecycleMu.Unlock()
	if len(ns.loggedAddrs) != 0 || ns.loggedCount.Load() != 0 {
		t.Errorf("%d logged addresses and count %d, want none", len(ns.loggedAddrs), ns.loggedCount.Load())
	}
}
