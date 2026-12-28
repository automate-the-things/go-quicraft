// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// logPosition is the index and the term of one entry.
type logPosition struct{ index, term uint64 }

// scriptedLeader is replica 1 of a shard with the voters 1, 2 and 3 of which
// only replica 1 runs. The test sends it the appends of a leader, so it decides
// which entries are in the log of replica 1 and how far they are committed.
type scriptedLeader struct {
	t    *testing.T
	h    *Host
	ns   *nodeState
	term uint64
	last logPosition
	// committed is the last commit index the test sent.
	committed uint64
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
	l := &scriptedLeader{t: t, h: h, last: logPosition{index: 1, term: 1}, committed: 1}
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
		Type: proto.Replicate, From: 2, To: 1, ShardID: 1, Term: l.term,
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
			Index: l.last.index, Term: l.last.term, Type: proto.EntryConfigChange, Cmd: cmd,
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
