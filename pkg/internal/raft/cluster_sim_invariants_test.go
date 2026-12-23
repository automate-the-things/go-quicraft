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
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"math"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// The simulated cluster is judged after every step, on the replica the step
// touched, by four properties of the Raft paper (Figure 3):
//
//	Election Safety       at most one leader in a term
//	Log Matching          one (index, term) is one entry with one predecessor
//	Leader Completeness   a new leader holds every entry committed before it,
//	                      and a committed index never changes its entry
//	State Machine Safety  every replica applies the same entries in order, and
//	                      so reaches the same state at the same index

// simViolation is a broken property, as opposed to a panic in the code.
type simViolation struct{ msg string }

func (v *simViolation) Error() string { return v.msg }

type simPosition struct{ index, term uint64 }

type simRecord struct {
	fingerprint uint64
	prevTerm    uint64
}

type simCommitted struct {
	term        uint64
	fingerprint uint64
	// by is the term of the replica first seen to have committed the entry.
	// Only a leader of a later term owes it.
	by uint64
}

// simObserved is how far one incarnation of a replica has been checked.
type simObserved struct {
	commit  uint64
	last    simPosition
	ledTerm uint64
}

type simInvariants struct {
	leaders   map[uint64]uint64
	log       map[simPosition]simRecord
	committed map[uint64]simCommitted
	states    map[uint64]uint64
	maxCommit uint64
}

func newSimInvariants() *simInvariants {
	return &simInvariants{
		leaders:   map[uint64]uint64{},
		log:       map[simPosition]simRecord{},
		committed: map[uint64]simCommitted{},
		states:    map[uint64]uint64{},
	}
}

func (c *clusterSim) fail(format string, args ...any) {
	panic(&simViolation{msg: fmt.Sprintf(format, args...)})
}

func simHash(seed uint64, words []uint64, data []byte) uint64 {
	h := fnv.New64a()
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], seed)
	_, _ = h.Write(b[:]) // a hash never returns an error
	for _, w := range words {
		binary.LittleEndian.PutUint64(b[:], w)
		_, _ = h.Write(b[:])
	}
	_, _ = h.Write(data)
	return h.Sum64()
}

func simFingerprint(e *proto.Entry) uint64 {
	return simHash(0, []uint64{uint64(e.Type)}, e.Cmd)
}

// check judges a replica after a step, and folds what it sees into the trace.
func (c *clusterSim) check(n *simNode) {
	if n.peer == nil {
		return
	}
	r := n.peer.r
	c.trace = simHash(c.trace, []uint64{
		uint64(c.step), n.id, r.term, r.vote, r.leaderID, uint64(r.state),
		r.log.committed, r.log.lastIndex(), n.lastApplied, uint64(len(c.net)),
	}, nil)
	c.checkLog(n)
	c.checkCommitted(n)
	c.checkLeader(n)
}

func (c *clusterSim) checkLeader(n *simNode) {
	r := n.peer.r
	if r.state != leader || n.observed.ledTerm == r.term {
		return
	}
	n.observed.ledTerm = r.term
	if other, ok := c.inv.leaders[r.term]; ok {
		c.fail("Election Safety: replicas %d and %d both lead term %d (voters of %d: %v)",
			other, n.id, r.term, n.id, n.peer.GetMembership().Addresses)
	}
	c.inv.leaders[r.term] = n.id
	c.cov.elections++

	first := r.log.firstIndex()
	for i := first; i <= c.inv.maxCommit; i++ {
		want, ok := c.inv.committed[i]
		if !ok || want.by >= r.term {
			continue
		}
		term, err := r.log.term(i)
		if err != nil || term != want.term {
			c.fail("Leader Completeness: replica %d leads term %d without entry %d "+
				"of term %d, committed in term %d (it holds term %d, %v)",
				n.id, r.term, i, want.term, want.by, term, err)
		}
	}
}

// readLog returns the entries [low, high] of a replica's log.
func (c *clusterSim) readLog(n *simNode, low, high uint64) []proto.Entry {
	var out []proto.Entry
	for low <= high {
		entries, err := n.peer.r.log.entries(low, high+1, math.MaxUint64)
		if err != nil || len(entries) == 0 {
			c.fail("replica %d cannot read its log at %d of %d: %v", n.id, low, high, err)
		}
		out = append(out, entries...)
		low = entries[len(entries)-1].Index + 1
	}
	return out
}

func (c *clusterSim) checkLog(n *simNode) {
	l := n.peer.r.log
	last := simPosition{index: l.lastIndex()}
	first := l.firstIndex()
	if last.index < first {
		return
	}
	term, err := l.term(last.index)
	if err != nil {
		c.fail("replica %d cannot read the term of its last entry %d: %v", n.id, last.index, err)
	}
	last.term = term
	// By Log Matching itself, an unchanged last position is an unchanged log.
	if last == n.observed.last {
		return
	}
	n.observed.last = last
	entries := c.readLog(n, first, last.index)
	for i := range entries {
		e := &entries[i]
		pos := simPosition{e.Index, e.Term}
		rec := simRecord{fingerprint: simFingerprint(e)}
		if i > 0 {
			rec.prevTerm = entries[i-1].Term
		} else if rec.prevTerm, err = l.term(e.Index - 1); err != nil {
			continue // the predecessor was compacted away
		}
		if have, ok := c.inv.log[pos]; !ok {
			c.inv.log[pos] = rec
		} else if have != rec {
			c.fail("Log Matching: entry %d of term %d on replica %d is %+v, elsewhere %+v",
				e.Index, e.Term, n.id, rec, have)
		}
	}
}

func (c *clusterSim) checkCommitted(n *simNode) {
	l := n.peer.r.log
	if l.committed <= n.observed.commit {
		return
	}
	// A snapshot commits indexes the log no longer holds.
	low := max(n.observed.commit+1, l.firstIndex())
	n.observed.commit = l.committed
	if low > l.committed {
		return
	}
	entries := c.readLog(n, low, l.committed)
	for i := range entries {
		e := &entries[i]
		fp := simFingerprint(e)
		have, ok := c.inv.committed[e.Index]
		if !ok {
			c.inv.committed[e.Index] = simCommitted{e.Term, fp, n.peer.r.term}
			c.inv.maxCommit = max(c.inv.maxCommit, e.Index)
			c.cov.commits++
			continue
		}
		if have.term != e.Term || have.fingerprint != fp {
			c.fail("committed entry %d changed: term %d on replica %d, term %d before",
				e.Index, e.Term, n.id, have.term)
		}
	}
}

// applied judges one applied entry and returns the state it leads to.
func (inv *simInvariants) applied(n *simNode, e *proto.Entry) uint64 {
	if e.Index != n.lastApplied+1 {
		panic(&simViolation{msg: fmt.Sprintf(
			"State Machine Safety: replica %d applies entry %d after %d", n.id, e.Index, n.lastApplied)})
	}
	state := simHash(n.stateHash, []uint64{e.Index, e.Term, uint64(e.Type)}, e.Cmd)
	if have, ok := inv.states[e.Index]; ok && have != state {
		panic(&simViolation{msg: fmt.Sprintf(
			"State Machine Safety: replica %d reaches another state at entry %d (term %d)",
			n.id, e.Index, e.Term)})
	}
	inv.states[e.Index] = state
	return state
}

// stateAt is the state a snapshot at index carries. It was recorded when the
// replica that took the snapshot applied the entry.
func (inv *simInvariants) stateAt(index uint64) uint64 {
	state, ok := inv.states[index]
	if !ok {
		panic(&simViolation{msg: fmt.Sprintf("snapshot at %d, which no replica applied", index)})
	}
	return state
}

// TestClusterSim_InvariantsReport breaks each property by hand and requires
// its report: a check that never fires would make every seed pass.
func TestClusterSim_InvariantsReport(t *testing.T) {
	quietLogs(t)
	entry := func(index, term uint64, cmd string) proto.Entry {
		return proto.Entry{Index: index, Term: term, Type: proto.EntryNormal, Cmd: []byte(cmd)}
	}
	// replica starts with the given log, all of it committed up to commit.
	replica := func(c *clusterSim, id, commit uint64, entries ...proto.Entry) *simNode {
		n := c.addNode(id, false)
		n.disk.entries = entries
		n.disk.state = proto.State{Term: entries[len(entries)-1].Term, Commit: commit}
		c.start(n)
		return n
	}
	for _, tc := range []struct {
		name, want string
		run        func(c *clusterSim)
	}{
		{"two leaders", "Election Safety", func(c *clusterSim) {
			for id := uint64(1); id <= 2; id++ {
				n := replica(c, id, 0, entry(1, 1, "a"))
				n.peer.r.state = leader
				c.check(n)
			}
		}},
		{"different entry at one position", "Log Matching", func(c *clusterSim) {
			replica(c, 1, 0, entry(1, 1, "a"))
			replica(c, 2, 0, entry(1, 1, "b"))
		}},
		{"different predecessor", "Log Matching", func(c *clusterSim) {
			replica(c, 1, 0, entry(1, 1, "a"), entry(2, 3, "c"))
			replica(c, 2, 0, entry(1, 2, "a"), entry(2, 3, "c"))
		}},
		{"committed entry changed", "committed entry 1 changed", func(c *clusterSim) {
			replica(c, 1, 1, entry(1, 1, "a"))
			replica(c, 2, 1, entry(1, 2, "a"))
		}},
		{"leader without a committed entry", "Leader Completeness", func(c *clusterSim) {
			replica(c, 1, 2, entry(1, 1, "a"), entry(2, 1, "b"))
			n := replica(c, 2, 1, entry(1, 1, "a"))
			n.peer.r.term, n.peer.r.state = 2, leader
			c.check(n)
		}},
		{"different state", "another state at entry 1", func(c *clusterSim) {
			a, b := entry(1, 1, "a"), entry(1, 1, "b")
			c.inv.applied(&simNode{id: 1}, &a)
			c.inv.applied(&simNode{id: 2}, &b)
		}},
		{"skipped entry", "applies entry 2 after 0", func(c *clusterSim) {
			b := entry(2, 1, "b")
			c.inv.applied(&simNode{id: 1}, &b)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				v, ok := recover().(*simViolation)
				if !ok || !strings.Contains(v.msg, tc.want) {
					t.Fatalf("got %v, want a report of %q", v, tc.want)
				}
			}()
			c := newClusterSim(1, simOptions{})
			tc.run(c)
		})
	}
}
