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

package raft

import (
	"bytes"
	"errors"
	"fmt"
	mathrand "math/rand"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// commitOwnTermEntry commits the no-op a new leader appended at its election,
// through an acknowledgement from every other server, so that the leader
// accepts a config change.
func commitOwnTermEntry(tb testing.TB, r *raft) {
	tb.Helper()
	persistLog(r)
	last := r.log.lastIndex()
	ids := make([]uint64, 0, len(r.remotes))
	for id := range r.remotes {
		if id != r.replicaID {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	for _, id := range ids {
		if err := r.step(proto.Message{
			Type: proto.ReplicateResp, From: id, Term: r.term, LogIndex: last,
		}); err != nil {
			tb.Fatalf("acknowledge %d from replica %d: %v", last, id, err)
		}
	}
	if !r.hasCommittedEntryAtCurrentTerm() {
		tb.Fatalf("leader of term %d has not committed an entry of its term (commit %d, last %d)",
			r.term, r.log.committed, last)
	}
	r.drainMessages()
}

// refusedAsPending reports whether err refuses a config change because another
// one is unfinished, as opposed to a leader that is not ready for any.
func refusedAsPending(err error) bool {
	return errors.Is(err, ErrPendingConfigChange) && !errors.Is(err, ErrConfigChangeLeaderNotReady)
}

// ownTermChanges is one valid change of every type for the voters 1 to 3 of a
// peer whose wire window holds a next version.
func ownTermChanges() map[string]proto.ConfigChange {
	return map[string]proto.ConfigChange{
		"AddNode":             {Type: proto.AddNode, ReplicaID: 4, Address: "addr4"},
		"RemoveNode":          {Type: proto.RemoveNode, ReplicaID: 3},
		"AddNonVoting":        {Type: proto.AddNonVoting, ReplicaID: 4, Address: "addr4"},
		"AddWitness":          {Type: proto.AddWitness, ReplicaID: 4, Address: "addr4"},
		"UpdateWitnessPolicy": {Type: proto.UpdateWitnessPolicy, MaxWitnesses: 1},
		"UpdateWireVersion":   wireSwitch(proto.WireVersion + 1),
	}
}

// newOwnTermLeader elects replica 1 of the voters 1 to 3 and leaves the no-op
// of its term uncommitted.
func newOwnTermLeader(t *testing.T) *Peer {
	t.Helper()
	cfg := testConfig()
	cfg.PreVote = config.BoolPtr(false)
	p := newTestPeer(t, cfg, proto.State{}, threeNodeMembership())
	if err := p.SetWireWindow(nextWindow()); err != nil {
		t.Fatalf("SetWireWindow: %v", err)
	}
	electLeader(p.r)
	p.syncLeaderID()
	if !p.IsLeader() || p.r.hasCommittedEntryAtCurrentTerm() {
		t.Fatalf("leader=%v, own-term entry committed=%v; want a leader without one",
			p.IsLeader(), p.r.hasCommittedEntryAtCurrentTerm())
	}
	return p
}

// ownTermProposal carries entries as this replica proposes them, or as
// replica 2 forwards them.
func ownTermProposal(p *Peer, forwarded bool, entries ...proto.Entry) proto.Message {
	if forwarded {
		return proto.Message{
			Type: proto.Propose, From: 2, To: p.replicaID, Term: p.r.term, Entries: entries,
		}
	}
	return proto.Message{
		Type: proto.Propose, From: p.replicaID, Origin: proto.OriginLocal, Entries: entries,
	}
}

// requireNotReadyRefusal proposes cc and checks that the leader refuses it for
// want of an entry of its term, keeps its log and releases the binding.
func requireNotReadyRefusal(t *testing.T, p *Peer, cc proto.ConfigChange, forwarded bool) {
	t.Helper()
	const key = 77
	last, bound := p.r.log.lastIndex(), p.r.log.confChangeIndex
	if !forwarded {
		p.BindConfigChange(key)
	}
	err := p.r.step(ownTermProposal(p, forwarded,
		proto.Entry{Type: proto.EntryConfigChange, Key: key, Cmd: marshalConfigChange(t, cc)}))
	if !errors.Is(err, ErrConfigChangeLeaderNotReady) || !errors.Is(err, ErrPendingConfigChange) {
		t.Fatalf("change before an entry of the term is committed: got %v, "+
			"want ErrConfigChangeLeaderNotReady wrapping ErrPendingConfigChange", err)
	}
	if got := p.r.log.lastIndex(); got != last {
		t.Fatalf("refused change reached the log: last index %d, want %d", got, last)
	}
	if got := p.r.log.confChangeIndex; got != bound || p.r.pendingConfigChange {
		t.Fatalf("refused change left confChangeIndex=%d pending=%v, want %d and false",
			got, p.r.pendingConfigChange, bound)
	}
	if _, held := p.boundConfigChanges.Load(uint64(key)); held {
		t.Fatal("refused change left its binding behind")
	}
}

// TestConfigChange_RefusedBeforeAnEntryOfTheLeadersTerm pins the third
// condition on a config change, for every change type and for a local and a
// forwarded proposal: a leader that has not committed an entry of its term
// refuses it, in its first term and again when it is elected later with
// everything of its earlier term committed.
func TestConfigChange_RefusedBeforeAnEntryOfTheLeadersTerm(t *testing.T) {
	for name, cc := range ownTermChanges() {
		for _, forwarded := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/forwarded=%v", name, forwarded), func(t *testing.T) {
				p := newOwnTermLeader(t)
				requireNotReadyRefusal(t, p, cc, forwarded)

				commitOwnTermEntry(t, p.r)
				p.r.log.appliedTo(p.r.log.committed)
				p.r.becomeFollower(p.r.term+1, noNode)
				electLeader(p.r)
				if p.r.log.committed == 0 || p.r.log.committed == p.r.log.lastIndex() {
					t.Fatalf("second election: commit %d, last %d; want an earlier term's commit only",
						p.r.log.committed, p.r.log.lastIndex())
				}
				requireNotReadyRefusal(t, p, cc, forwarded)
			})
		}
	}
}

// TestConfigChange_AcceptedOnceTheNoOpIsCommitted: the commit of the no-op is
// all a refused proposer waits for. The same change is appended then, with no
// other entry between.
func TestConfigChange_AcceptedOnceTheNoOpIsCommitted(t *testing.T) {
	for name, cc := range ownTermChanges() {
		for _, forwarded := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/forwarded=%v", name, forwarded), func(t *testing.T) {
				p := newOwnTermLeader(t)
				requireNotReadyRefusal(t, p, cc, forwarded)
				noOp := p.r.log.lastIndex()
				commitOwnTermEntry(t, p.r)

				if err := p.r.step(ownTermProposal(p, forwarded,
					proto.Entry{Type: proto.EntryConfigChange, Cmd: marshalConfigChange(t, cc)})); err != nil {
					t.Fatalf("change once the no-op is committed: %v", err)
				}
				if got := p.r.log.lastIndex(); got != noOp+1 || p.r.log.confChangeIndex != got {
					t.Fatalf("last index %d, confChangeIndex %d; want both %d",
						got, p.r.log.confChangeIndex, noOp+1)
				}
			})
		}
	}
}

// TestConfigChange_SingleVoterAcceptsAfterItsFirstCommit: a shard of one voter
// commits the no-op with its first write, and a change goes through then.
func TestConfigChange_SingleVoterAcceptsAfterItsFirstCommit(t *testing.T) {
	p := newTestPeer(t, testConfig(), proto.State{}, singleNodeMembership())
	electSingleNodeLeader(t, p)
	add := proto.ConfigChange{Type: proto.AddNonVoting, ReplicaID: 2, Address: "addr2"}
	requireNotReadyRefusal(t, p, add, false)

	runUpdateCycles(t, p)
	if err := p.ProposeConfigChange(add); err != nil {
		t.Fatalf("change after the first commit: %v", err)
	}
	runUpdateCycles(t, p)
	if _, ok := p.GetMembership().Observers[2]; !ok {
		t.Fatalf("the accepted change did not apply: %+v", p.GetMembership())
	}
}

// TestConfigChange_RefusalKeepsTheRestOfTheBatch: the refusal names the change
// alone, and the entries beside it are appended in order.
func TestConfigChange_RefusalKeepsTheRestOfTheBatch(t *testing.T) {
	for _, forwarded := range []bool{false, true} {
		t.Run(fmt.Sprintf("forwarded=%v", forwarded), func(t *testing.T) {
			p := newOwnTermLeader(t)
			last := p.r.log.lastIndex()
			change := proto.ConfigChange{Type: proto.RemoveNode, ReplicaID: 3}
			err := p.r.step(ownTermProposal(p, forwarded,
				proto.Entry{Type: proto.EntryNormal, Key: 1, Cmd: []byte("a")},
				proto.Entry{Type: proto.EntryConfigChange, Key: 2, Cmd: marshalConfigChange(t, change)},
				proto.Entry{Type: proto.EntryNormal, Key: 3, Cmd: []byte("b")},
			))
			var refused *ProposalEntriesRefusedError
			if !errors.As(err, &refused) {
				t.Fatalf("got %v, want *ProposalEntriesRefusedError", err)
			}
			if len(refused.Refused) != 1 || refused.Refused[0].Pos != 1 ||
				!errors.Is(refused.Refused[0].Err, ErrConfigChangeLeaderNotReady) {
				t.Fatalf("refused %+v, want position 1 alone with ErrConfigChangeLeaderNotReady", refused.Refused)
			}
			got, err := p.r.log.entries(last+1, p.r.log.lastIndex()+1, 0)
			if err != nil {
				t.Fatalf("read the appended entries: %v", err)
			}
			if len(got) != 2 || !bytes.Equal(got[0].Cmd, []byte("a")) || !bytes.Equal(got[1].Cmd, []byte("b")) {
				t.Fatalf("appended %+v, want the entries a and b", got)
			}
		})
	}
}

// ownTermShard is a simulated shard a test drives by hand: the simulation's
// replicas, network and invariants, without its random schedule.
type ownTermShard struct {
	*clusterSim
	t *testing.T
}

// newOwnTermShard starts servers 1 to 6. The first four are the voters.
func newOwnTermShard(t *testing.T) *ownTermShard {
	t.Helper()
	base := make(map[uint64]string)
	for id := uint64(1); id <= 4; id++ {
		base[id] = simAddress(id)
	}
	bootstrap, err := BuildInitialMembershipEntry(proto.Membership{Addresses: base})
	if err != nil {
		t.Fatalf("BuildInitialMembershipEntry: %v", err)
	}
	s := &ownTermShard{t: t, clusterSim: &clusterSim{
		seed:    1,
		rng:     mathrand.New(mathrand.NewSource(1)),
		removed: make(map[uint64]bool),
		history: newSimHistory(),
	}}
	for id := uint64(1); id <= 6; id++ {
		st := &simStore{testLogReader: *newTestLogReader(
			[]proto.Entry{bootstrap}, proto.State{Term: 1, Commit: 1})}
		st.membership = proto.Membership{Addresses: maps(base)}
		r := &simReplica{id: id, store: st, durableCommit: 1}
		if err := s.start(r); err != nil {
			t.Fatal(err)
		}
		s.replicas = append(s.replicas, r)
	}
	return s
}

// check fails the test when a step failed or left an invariant broken: one
// leader per term, and every committed entry kept and agreed on.
func (s *ownTermShard) check(err error) {
	s.t.Helper()
	if err == nil {
		err = s.observe()
	}
	if err != nil {
		s.t.Fatal(s.fail(err))
	}
}

// settle runs update cycles and delivers messages until neither is left.
func (s *ownTermShard) settle() {
	s.t.Helper()
	for range 1000 {
		idle := len(s.net) == 0
		for _, r := range s.replicas {
			if r.peer.HasUpdate(r.lastApplied) {
				idle = false
				s.check(s.cycle(r, false))
			}
		}
		if idle {
			return
		}
		for len(s.net) > 0 {
			s.check(s.deliverOne())
		}
	}
	s.t.Fatal(s.fail(errors.New("the shard did not settle")))
}

// tickOne advances the clock of one server.
func (s *ownTermShard) tickOne(id uint64) {
	s.t.Helper()
	r := s.replica(id)
	r.peer.Tick()
	r.viewStale = true
	s.sendFreeOrder(r)
	s.check(s.recordLeader(r))
}

// cut separates the servers from the rest of the shard, or heals the network
// when there are none.
func (s *ownTermShard) cut(ids ...uint64) {
	s.side = nil
	for _, id := range ids {
		if s.side == nil {
			s.side = make(map[uint64]bool)
		}
		s.side[id] = true
	}
}

// ask proposes cc at server id and returns its answer.
func (s *ownTermShard) ask(id uint64, cc proto.ConfigChange) error {
	s.t.Helper()
	r := s.replica(id)
	err := r.peer.ProposeConfigChange(cc)
	r.viewStale = true
	s.check(nil)
	return err
}

// stores reports whether server id's durable log holds cc.
func (s *ownTermShard) stores(id uint64, cc proto.ConfigChange) bool {
	cmd := marshalConfigChange(s.t, cc)
	return slices.ContainsFunc(s.replica(id).store.entries, func(e proto.Entry) bool {
		return e.Type == proto.EntryConfigChange && bytes.Equal(e.Cmd, cmd)
	})
}

// runSingleServerChangesAcrossTerms walks one schedule of two single-server
// changes that share no majority. Leader 1 of the voters 1 to 4 appends first,
// which only it stores, and loses leadership; leader 2 is asked for second.
// Leader 2 has to refuse until its no-op is committed. From then on server 1
// wins no election with the change it holds, and nothing committed is lost.
func runSingleServerChangesAcrossTerms(t *testing.T, first, second proto.ConfigChange) {
	t.Helper()
	s := newOwnTermShard(t)
	one, two := s.replica(1).peer, s.replica(2).peer
	for range 40 {
		if one.IsLeader() {
			break
		}
		s.tickOne(1)
		s.settle()
	}
	if !one.IsLeader() || !one.r.hasCommittedEntryAtCurrentTerm() {
		t.Fatalf("server 1: leader=%v, commit %d; want a ready leader", one.IsLeader(), one.r.log.committed)
	}

	s.cut(1)
	if err := s.ask(1, first); err != nil {
		t.Fatalf("leader 1 refused its change: %v", err)
	}
	s.settle()
	for id := uint64(1); id <= 6; id++ {
		if got := s.stores(id, first); got != (id == 1) {
			t.Fatalf("server %d stores leader 1's change: %v", id, got)
		}
	}

	// A transfer message sent before the cut makes server 2 campaign at once.
	s.cut()
	s.send([]proto.Message{{Type: proto.TimeoutNow, From: 1, To: 2, Term: one.r.term}})
	s.check(s.deliverOne())
	s.cut(1)
	for range 20 {
		if two.IsLeader() {
			break
		}
		for _, id := range []uint64{2, 3, 4} {
			if r := s.replica(id); r.peer.HasUpdate(r.lastApplied) {
				s.check(s.cycle(r, false))
			}
		}
		for n := len(s.net); n > 0 && !two.IsLeader(); n-- {
			s.check(s.deliverOne())
		}
	}
	if !two.IsLeader() {
		t.Fatal(s.fail(errors.New("server 2 did not win its election")))
	}

	last := two.r.log.lastIndex()
	if err := s.ask(2, second); !errors.Is(err, ErrConfigChangeLeaderNotReady) {
		t.Fatalf("leader 2 before its no-op is committed: got %v, want ErrConfigChangeLeaderNotReady", err)
	}
	if got := two.r.log.lastIndex(); got != last {
		t.Fatalf("the refused change reached leader 2's log: last index %d, want %d", got, last)
	}
	s.settle()
	if !two.r.hasCommittedEntryAtCurrentTerm() {
		t.Fatal(s.fail(errors.New("leader 2 did not commit its no-op")))
	}
	if err := s.ask(2, second); err != nil {
		t.Fatalf("leader 2 once its no-op is committed: %v", err)
	}
	s.settle()
	if got := two.r.log.committed; got != last+1 || !s.stores(2, second) {
		t.Fatalf("leader 2 commit %d, change stored %v; want the change committed at %d",
			got, s.stores(2, second), last+1)
	}

	// Server 1 campaigns with the change it holds while leader 2 is silent.
	// The other voters are past the time in which they refuse a vote because
	// they heard a leader, and do not campaign themselves.
	for _, id := range []uint64{3, 4} {
		r := s.replica(id).peer.r
		r.randomizedElectionTimeout = 1000
		for range r.electionTimeout + 1 {
			s.tickOne(id)
		}
	}
	s.settle()
	s.cut(2)
	term, asked := two.r.term, 0
	for range 100 {
		s.tickOne(1)
		if r := s.replica(1); r.peer.HasUpdate(r.lastApplied) {
			s.check(s.cycle(r, false))
		}
		for len(s.net) > 0 {
			m := s.net[0]
			if m.From == 1 && (m.To == 3 || m.To == 4) &&
				(m.Type == proto.RequestVote || m.Type == proto.RequestPreVote) {
				asked++
			}
			s.check(s.deliverOne())
		}
		for _, id := range []uint64{3, 4} {
			if r := s.replica(id); r.peer.HasUpdate(r.lastApplied) {
				s.check(s.cycle(r, false))
			}
		}
		if one.IsLeader() && one.r.term >= term {
			t.Fatal(s.fail(errors.New("server 1 won an election with its unfinished change")))
		}
	}
	if asked == 0 || one.IsLeader() || !s.stores(1, first) {
		t.Fatalf("server 1 asked for %d votes, leader=%v, holds its change=%v; want votes asked with the change held",
			asked, one.IsLeader(), s.stores(1, first))
	}

	// With the network whole, what leader 2 committed is still there and
	// leader 1's change is nowhere else.
	s.cut()
	for range 5 {
		s.tickOne(2)
		s.settle()
	}
	for _, id := range []uint64{2, 3, 4} {
		if s.stores(id, first) {
			t.Fatalf("server %d holds leader 1's change", id)
		}
	}
	if !s.stores(2, second) {
		t.Fatal("server 2 lost the committed change")
	}
}

// TestSingleServerChange_AddThenRemoveAcrossTerms: leader 1 adds server 5,
// leader 2 removes server 1.
func TestSingleServerChange_AddThenRemoveAcrossTerms(t *testing.T) {
	runSingleServerChangesAcrossTerms(t,
		proto.ConfigChange{Type: proto.AddNode, ReplicaID: 5, Address: simAddress(5)},
		proto.ConfigChange{Type: proto.RemoveNode, ReplicaID: 1})
}

// TestSingleServerChange_TwoAddsAcrossTerms: leader 1 adds server 5, leader 2
// adds server 6.
func TestSingleServerChange_TwoAddsAcrossTerms(t *testing.T) {
	runSingleServerChangesAcrossTerms(t,
		proto.ConfigChange{Type: proto.AddNode, ReplicaID: 5, Address: simAddress(5)},
		proto.ConfigChange{Type: proto.AddNode, ReplicaID: 6, Address: simAddress(6)})
}

// TestSingleServerChange_TwoRemovesAcrossTerms: leader 1 removes server 2,
// leader 2 removes server 1.
func TestSingleServerChange_TwoRemovesAcrossTerms(t *testing.T) {
	runSingleServerChangesAcrossTerms(t,
		proto.ConfigChange{Type: proto.RemoveNode, ReplicaID: 2},
		proto.ConfigChange{Type: proto.RemoveNode, ReplicaID: 1})
}
