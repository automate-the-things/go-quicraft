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
