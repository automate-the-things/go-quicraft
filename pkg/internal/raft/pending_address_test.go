// SPDX-License-Identifier: Apache-2.0

package raft

import (
	gomaps "maps"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// addressEntry is an add of replicaID at addr with no node identity.
func addressEntry(t *testing.T, index, term, replicaID uint64, addr string) proto.Entry {
	t.Helper()
	cc := proto.ConfigChange{Type: proto.AddNonVoting, ReplicaID: replicaID, Address: addr}
	cmd := make([]byte, cc.Size())
	if _, err := cc.MarshalTo(cmd); err != nil {
		t.Fatalf("MarshalTo: %v", err)
	}
	return proto.Entry{Index: index, Term: term, Type: proto.EntryConfigChange, Cmd: cmd}
}

// addressViews records what a Peer reports.
type addressViews struct {
	t     *testing.T
	calls int
	last  map[uint64]PendingAddress
}

func followAddresses(t *testing.T, p *Peer) *addressViews {
	v := &addressViews{t: t}
	p.SetPendingAddressNotify(func(addrs map[uint64]PendingAddress) {
		v.calls++
		v.last = addrs
	})
	return v
}

// require checks the number of calls so far and the last view.
func (v *addressViews) require(calls int, want map[uint64]PendingAddress, when string) {
	v.t.Helper()
	if v.calls != calls || !gomaps.Equal(v.last, want) {
		v.t.Fatalf("%s: %d calls, last view %v; want %d calls, view %v", when, v.calls, v.last, calls, want)
	}
}

func replaceTail(t *testing.T, l *raftLog, prevIndex, prevTerm uint64, entries ...proto.Entry) {
	t.Helper()
	if _, ok, _, err := l.tryAppend(prevIndex, prevTerm, entries); err != nil || !ok {
		t.Fatalf("tryAppend: ok=%v err=%v", ok, err)
	}
}

// TestPendingAddress_FollowsTheLog checks that each change of the addresses in
// the log is reported once, and nothing else is.
func TestPendingAddress_FollowsTheLog(t *testing.T) {
	p := newTestPeer(t, testConfig(), proto.State{Term: 1}, threeNodeMembership())
	l := p.r.log
	v := followAddresses(t, p)
	v.require(0, nil, "with an empty log")

	l.append([]proto.Entry{addNodeEntry(t, 1, 1, 4, "spki:4"), addressEntry(t, 2, 1, 5, "a5")})
	p.PublishPendingConfig()
	both := map[uint64]PendingAddress{4: {Address: "addr", Index: 1}, 5: {Address: "a5", Index: 2}}
	v.require(1, both, "after two adds, one without an identity")
	if _, ok := p.PendingMemberIdentity(5); ok {
		t.Fatal("an add without an identity is reported as a pending identity")
	}

	p.PublishPendingConfig()
	l.append([]proto.Entry{
		{Index: 3, Term: 1, Type: proto.EntryNormal},
		removeNodeEntry(t, 4, 1, 4),
	})
	p.PublishPendingConfig()
	v.require(1, both, "after an unchanged log, a normal entry and a removal")

	l.append([]proto.Entry{addressEntry(t, 5, 1, 5, "b5")})
	p.PublishPendingConfig()
	v.require(2, map[uint64]PendingAddress{4: {Address: "addr", Index: 1}, 5: {Address: "b5", Index: 5}}, "after a second add of replica 5")

	replaceTail(t, l, 4, 1, proto.Entry{Index: 5, Term: 2, Type: proto.EntryNormal})
	p.PublishPendingConfig()
	v.require(3, both, "after the second add was replaced")

	replaceTail(t, l, 1, 1, proto.Entry{Index: 2, Term: 3, Type: proto.EntryNormal})
	p.PublishPendingConfig()
	v.require(4, map[uint64]PendingAddress{4: {Address: "addr", Index: 1}}, "after the first add was replaced")

	l.restore(proto.Snapshot{Index: 10, Term: 3, Membership: threeNodeMembership()})
	p.PublishPendingConfig()
	v.require(5, nil, "after a snapshot replaced the log")
}

// TestPendingAddress_LeavesAtTheFold checks that a committed add leaves the view
// when the configuration is folded past it, also if the configuration refused
// it.
func TestPendingAddress_LeavesAtTheFold(t *testing.T) {
	p := newTestPeer(t, testConfig(), proto.State{Term: 1}, threeNodeMembership())
	v := followAddresses(t, p)
	p.r.log.append([]proto.Entry{addressEntry(t, 1, 1, 4, "a4"), addressEntry(t, 2, 1, 5, "a5")})
	p.r.log.commitTo(2)
	p.PublishPendingConfig()
	v.require(1, map[uint64]PendingAddress{4: {Address: "a4", Index: 1}, 5: {Address: "a5", Index: 2}}, "committed and not folded")

	p.membership.configChangeID = 1
	p.PublishPendingConfig()
	v.require(2, map[uint64]PendingAddress{5: {Address: "a5", Index: 2}}, "after the first add was applied")

	p.configFoldedThrough = 2
	p.PublishPendingConfig()
	v.require(3, nil, "after the second add was refused")
}

// TestPendingAddress_ReportsTheRecoveredTail checks that a callback set after a
// restart gets the addresses of the recovered entries.
func TestPendingAddress_ReportsTheRecoveredTail(t *testing.T) {
	entries := []proto.Entry{
		{Index: 1, Term: 1, Type: proto.EntryNormal},
		addressEntry(t, 2, 1, 4, "a4"),
	}
	p := newTestPeerWithLog(t, testConfig(), entries, proto.State{Term: 1, Commit: 1}, threeNodeMembership())
	v := followAddresses(t, p)
	p.PublishPendingConfig()
	v.require(1, map[uint64]PendingAddress{4: {Address: "a4", Index: 2}}, "after the restart")
}

// TestPendingAddress_InitialMembership checks that the bootstrap entry gives the
// address of every role, with or without identities.
func TestPendingAddress_InitialMembership(t *testing.T) {
	p := newTestPeer(t, testConfig(), proto.State{Term: 1}, proto.Membership{})
	v := followAddresses(t, p)
	entry, err := BuildInitialMembershipEntry(proto.Membership{
		Addresses:  map[uint64]string{1: "a1"},
		Observers:  map[uint64]string{2: "a2"},
		Witnesses:  map[uint64]string{3: "a3"},
		Identities: map[uint64]string{1: "spki:1"},
	})
	if err != nil {
		t.Fatalf("BuildInitialMembershipEntry: %v", err)
	}
	p.r.log.append([]proto.Entry{entry})
	p.PublishPendingConfig()
	v.require(1, map[uint64]PendingAddress{1: {Address: "a1", Index: 1}, 2: {Address: "a2", Index: 1}, 3: {Address: "a3", Index: 1}}, "with the bootstrap entry")
}

// TestPendingAddress_ReportedBeforeMessages checks every way a message leaves
// the Peer: the address must have been reported when it returns.
// TestPendingAddress_CarriesTheProposalKey checks that the view names the
// proposal of each entry, and that an entry of another proposal at the same
// index and address is a change.
func TestPendingAddress_CarriesTheProposalKey(t *testing.T) {
	withKey := func(e proto.Entry, key uint64) proto.Entry {
		e.Key = key
		return e
	}
	t.Run("proposal", func(t *testing.T) {
		p := newTestPeer(t, testConfig(), proto.State{Term: 1}, threeNodeMembership())
		v := followAddresses(t, p)
		p.r.log.append([]proto.Entry{withKey(addressEntry(t, 1, 1, 4, "a4"), 71)})
		p.PublishPendingConfig()
		v.require(1, map[uint64]PendingAddress{4: {Address: "a4", Index: 1, Key: 71}}, "with the first proposal")

		replaceTail(t, p.r.log, 0, 0, withKey(addressEntry(t, 1, 2, 4, "a4"), 72))
		p.PublishPendingConfig()
		v.require(2, map[uint64]PendingAddress{4: {Address: "a4", Index: 1, Key: 72}}, "with the second in its place")
	})
	t.Run("bootstrap entry", func(t *testing.T) {
		entry, err := BuildInitialMembershipEntry(proto.Membership{Addresses: map[uint64]string{1: "a1", 2: "a2"}})
		if err != nil {
			t.Fatalf("BuildInitialMembershipEntry: %v", err)
		}
		if entry.Key != 0 {
			t.Fatalf("the bootstrap entry has the key %d, want none", entry.Key)
		}
		// The second key only shows that the view takes the key of the entry.
		for _, key := range []uint64{entry.Key, 73} {
			p := newTestPeer(t, testConfig(), proto.State{Term: 1}, proto.Membership{})
			v := followAddresses(t, p)
			p.r.log.append([]proto.Entry{withKey(entry, key)})
			p.PublishPendingConfig()
			v.require(1, map[uint64]PendingAddress{
				1: {Address: "a1", Index: 1, Key: key}, 2: {Address: "a2", Index: 1, Key: key},
			}, "with the bootstrap entry")
		}
	})
}

func TestPendingAddress_ReportedBeforeMessages(t *testing.T) {
	for name, send := range map[string]func(p *Peer) error{
		"DrainMessages":          func(p *Peer) error { p.DrainMessages(); return nil },
		"DrainFreeOrderMessages": func(p *Peer) error { p.DrainFreeOrderMessages(); return nil },
		"GetUpdate":              func(p *Peer) error { _, err := p.GetUpdate(true, 0); return err },
		"GetPiggybackUpdate":     func(p *Peer) error { _, err := p.GetPiggybackUpdate(0); return err },
	} {
		t.Run(name, func(t *testing.T) {
			p := newTestPeer(t, testConfig(), proto.State{Term: 1}, threeNodeMembership())
			v := followAddresses(t, p)
			// The committed entry gives GetPiggybackUpdate something to return.
			p.r.log.append([]proto.Entry{
				{Index: 1, Term: 1, Type: proto.EntryNormal},
				addressEntry(t, 2, 1, 4, "a4"),
			})
			p.r.log.commitTo(1)
			if err := send(p); err != nil {
				t.Fatal(err)
			}
			v.require(1, map[uint64]PendingAddress{4: {Address: "a4", Index: 2}}, "after "+name)
		})
	}
}
