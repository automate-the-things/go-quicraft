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
	"errors"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/server"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// fullStoredSource reports more stored bytes than any limit the tests set.
func fullStoredSource() uint64 { return 1 << 30 }

// forwardedPropose builds a Propose forwarded by follower 2 at r's term.
func forwardedPropose(r *raft, entries ...proto.Entry) proto.Message {
	return proto.Message{
		Type: proto.Propose, From: 2, To: r.replicaID, Term: r.term,
		Origin: proto.OriginRemote, Entries: entries,
	}
}

// TestLeader_RefusesForwardedProposalWhenFull pins that a leader whose
// shard or host limiter is limited refuses a forwarded batch with
// ErrLogMemoryFull and does not grow its log, while a local batch and a
// forwarded batch carrying a membership change are still appended.
func TestLeader_RefusesForwardedProposalWhenFull(t *testing.T) {
	cases := []struct {
		name string
		make func() *raft
	}{
		{"shard", func() *raft {
			r := newTestRaftRateLimited(1, 100)
			r.rl.SetStoredSource(fullStoredSource)
			return r
		}},
		{"host", func() *raft {
			r := newTestRaftRateLimited(1, 0)
			g := server.NewRateLimiter(100)
			g.SetStoredSource(fullStoredSource)
			r.log.inmem.globalRL = g
			return r
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := tc.make()
			electLeader(r)
			r.drainMessages()
			r.rateLimited()

			last := r.log.lastIndex()
			err := r.step(forwardedPropose(r, proto.Entry{Cmd: []byte("forwarded")}))
			if !errors.Is(err, ErrLogMemoryFull) {
				t.Fatalf("forwarded propose when full = %v, want ErrLogMemoryFull", err)
			}
			if got := r.log.lastIndex(); got != last {
				t.Fatalf("log grew from %d to %d on a refused forwarded propose", last, got)
			}
			// The forwarding replica is told the leader is full.
			notes := collectMessages(r, proto.RateLimit)
			if len(notes) != 1 || notes[0].To != 2 || notes[0].Hint != logMemoryFullHint {
				t.Fatalf("RateLimit to the forwarder = %+v, want one to 2 with Hint %d", notes, logMemoryFullHint)
			}

			cc := proto.Entry{Type: proto.EntryConfigChange, Cmd: testConfigChangeCmd(4)}
			if err := r.step(forwardedPropose(r, cc)); err != nil {
				t.Fatalf("forwarded membership change when full = %v, want nil", err)
			}
			if got := r.log.lastIndex(); got != last+1 {
				t.Fatalf("lastIndex after membership change = %d, want %d", got, last+1)
			}

			if err := r.step(proto.Message{
				Type: proto.Propose, Origin: proto.OriginLocal,
				Entries: []proto.Entry{{Cmd: []byte("local")}},
			}); err != nil {
				t.Fatalf("local propose when full = %v, want nil", err)
			}
			if got := r.log.lastIndex(); got != last+2 {
				t.Fatalf("lastIndex after local propose = %d, want %d", got, last+2)
			}
		})
	}
}

// TestLeader_FullKeepsOnlyMembershipChangesOfForwardedBatch pins that a
// forwarded batch mixing a membership change with other entries appends
// only the membership change when the leader is full: the change must
// pass, and it must not carry the other entries past the limit.
func TestLeader_FullKeepsOnlyMembershipChangesOfForwardedBatch(t *testing.T) {
	r := newTestRaftRateLimited(1, 100)
	r.rl.SetStoredSource(fullStoredSource)
	electLeader(r)
	r.drainMessages()
	r.rateLimited()

	last := r.log.lastIndex()
	cc := proto.Entry{Type: proto.EntryConfigChange, Cmd: testConfigChangeCmd(4)}
	batch := []proto.Entry{{Cmd: []byte("a")}, cc, {Cmd: []byte("b")}}
	if err := r.step(forwardedPropose(r, batch...)); err != nil {
		t.Fatalf("forwarded mixed batch when full = %v, want nil", err)
	}
	if got := r.log.lastIndex(); got != last+1 {
		t.Fatalf("lastIndex = %d, want %d: only the membership change is appended", got, last+1)
	}
	ents, err := r.log.entries(last+1, last+2, 0)
	if err != nil || len(ents) != 1 || ents[0].Type&proto.EntryTypeMask != proto.EntryConfigChange {
		t.Fatalf("appended = %+v (err %v), want the one membership change", ents, err)
	}
	if string(batch[0].Cmd) != "a" || batch[1].Type != proto.EntryConfigChange {
		t.Fatal("the forwarded batch was written in place")
	}
	if notes := collectMessages(r, proto.RateLimit); len(notes) != 1 || notes[0].To != 2 {
		t.Fatalf("RateLimit to the forwarder = %+v, want one to 2", notes)
	}
}

// TestFollower_LearnsForwardedProposalRefused pins that a follower whose
// forwarded proposal the leader refused is limited at once, so the host
// refuses its next proposals with BusyError instead of forwarding them, and
// that the report expires once the leader stops refusing. A report from a
// replica that is not the leader is ignored.
func TestFollower_LearnsForwardedProposalRefused(t *testing.T) {
	r := newTestRaftRateLimited(1, 1000)
	r.becomeFollower(1, 2)
	r.rateLimited()

	if err := r.step(proto.Message{Type: proto.RateLimit, From: 3, To: 1, Term: r.term, Hint: logMemoryFullHint}); err != nil {
		t.Fatalf("step RateLimit from 3 = %v", err)
	}
	if r.rl.IsLimited() {
		t.Fatal("limited by a report from a replica that is not the leader")
	}
	if err := r.step(proto.Message{Type: proto.RateLimit, From: 2, To: 1, Term: r.term, Hint: logMemoryFullHint}); err != nil {
		t.Fatalf("step RateLimit from the leader = %v", err)
	}
	if !r.rl.IsLimited() {
		t.Fatal("not limited after the leader refused a forwarded proposal")
	}
	// The report lives two report intervals; leaving the limited state
	// then waits out the debounce.
	ticks := 2*r.electionTimeout + int(server.ChangeTickThreshold) + 2
	for i := 0; i < ticks; i++ {
		r.tickFunc(r)
	}
	if r.rl.IsLimited() {
		t.Fatalf("still limited %d ticks after the leader's last refusal", ticks)
	}
}

// TestLimiter_QuiescedFollowsFreedBytes pins that a quiesced replica's
// limiter still follows its held bytes: a full shard refuses every
// proposal, so it goes idle and quiesces, and the snapshot that frees its
// log must still end the refusals, or the shard stays full for good.
func TestLimiter_QuiescedFollowsFreedBytes(t *testing.T) {
	for _, role := range []string{"leader", "follower"} {
		t.Run(role, func(t *testing.T) {
			r := newTestRaftRateLimited(1, 1000)
			var stored atomic.Uint64
			stored.Store(1 << 30)
			r.rl.SetStoredSource(stored.Load)
			if role == "leader" {
				electLeader(r)
			} else {
				r.becomeFollower(1, 2)
			}
			r.rateLimited()
			if !r.rl.IsLimited() {
				t.Fatal("not limited with the stored log full")
			}
			r.quiesce.active = true
			stored.Store(10) // a snapshot compacted the log
			for i := 0; i < int(server.ChangeTickThreshold)+2; i++ {
				r.tickFunc(r)
			}
			if r.rl.IsLimited() {
				t.Fatal("quiesced replica still limited after its stored log was freed")
			}
		})
	}
}

// TestLeader_ForwardedProposalAdmittedBelowLimit pins that the refusal
// is tied to the limit: a leader below it appends a forwarded batch.
func TestLeader_ForwardedProposalAdmittedBelowLimit(t *testing.T) {
	r := newTestRaftRateLimited(1, 1<<20)
	electLeader(r)
	r.drainMessages()
	r.rateLimited()
	last := r.log.lastIndex()
	if err := r.step(forwardedPropose(r, proto.Entry{Cmd: []byte("forwarded")})); err != nil {
		t.Fatalf("forwarded propose below the limit = %v, want nil", err)
	}
	if got := r.log.lastIndex(); got != last+1 {
		t.Fatalf("lastIndex = %d, want %d", got, last+1)
	}
}

// TestFollower_RateLimitHintIncludesStoredBytes pins that a follower's
// RateLimit report carries its held bytes: in-memory plus stored.
func TestFollower_RateLimitHintIncludesStoredBytes(t *testing.T) {
	r := newTestRaftRateLimited(1, 1000)
	r.becomeFollower(1, 2)
	r.rl.Set(500)
	r.rl.SetStoredSource(func() uint64 { return 300 })
	for i := 0; i < r.electionTimeout; i++ {
		r.tickRateLimit()
	}
	msgs := collectMessages(r, proto.RateLimit)
	if len(msgs) != 1 {
		t.Fatalf("RateLimit messages = %d, want 1", len(msgs))
	}
	if msgs[0].Hint != 800 {
		t.Fatalf("Hint = %d, want 800 (in-memory 500 + stored 300)", msgs[0].Hint)
	}
}

// TestLeader_BecomeLeaderKeepsHeldBytes pins that a new leader counts the
// entries it still holds in memory instead of starting from zero.
func TestLeader_BecomeLeaderKeepsHeldBytes(t *testing.T) {
	r := newTestRaftRateLimited(1, 1<<20)
	electLeader(r)
	r.drainMessages()
	want := getEntrySliceInMemSize(r.log.inmem.entries)
	if want == 0 {
		t.Fatal("fixture: the new leader holds no unapplied entries")
	}
	r.rl.Set(0)
	r.becomeFollower(r.term+1, noLeader)
	electLeader(r)
	if got, held := r.rl.Get(), getEntrySliceInMemSize(r.log.inmem.entries); got != held {
		t.Fatalf("local size after becoming leader = %d, want %d", got, held)
	}
}
