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
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// publishOrderMembership lists replica 4 as a witness or as a full voter.
func publishOrderMembership(witness bool) *membership {
	ms := proto.Membership{
		ConfigChangeID: 2,
		Addresses:      map[uint64]string{1: "a1", 2: "a2", 3: "a3"},
	}
	if witness {
		ms.Witnesses = map[uint64]string{4: "a4"}
	} else {
		ms.Addresses[4] = "a4"
	}
	return newMembership(ms)
}

// newPublishOrderPeer returns replica 4, configured as a full replica and
// listed as one by its published membership.
func newPublishOrderPeer(t *testing.T) *Peer {
	t.Helper()
	quietLogs(t)
	p := newTestPeer(t, testConfigWithID(1, 4), proto.State{}, proto.Membership{
		ConfigChangeID: 1,
		Addresses:      map[uint64]string{1: "a1", 2: "a2", 3: "a3", 4: "a4"},
	})
	if p.RoleMismatch() {
		t.Fatal("fixture: a replica listed with its own role reports a mismatch")
	}
	return p
}

// TestPeer_PublishMembershipOrder_RoleBeforeSnapshot checks that
// publishMembership decides the role refusal before it stores the snapshot.
//
// The role comparison is the only part of publishMembership that reads p.r:
// the membership helpers work on p.membership alone. With p.r nil the call
// therefore stops at the comparison, and whatever is visible afterwards was
// stored before it. A new snapshot there would mean a reader can see the
// membership while the refusal is still undecided.
func TestPeer_PublishMembershipOrder_RoleBeforeSnapshot(t *testing.T) {
	p := newPublishOrderPeer(t)
	before := p.membershipSnap.Load()
	p.membership = publishOrderMembership(true)
	p.r = nil

	panicked := func() (panicked bool) {
		defer func() { panicked = recover() != nil }()
		p.publishMembership()
		return false
	}()
	if !panicked {
		t.Fatal("publishMembership returned without reading the raft role")
	}
	if p.membershipSnap.Load() != before {
		t.Fatal("the new membership was visible before the role refusal was decided")
	}
}

// TestPeer_PublishMembershipOrder_ConcurrentReader checks the order as a
// concurrent reader sees it: while a membership listing the replica as a
// witness is published, the refusal is set. The writer clears the refusal
// only after it has published a voter membership again, as syncRaftRemotes
// does, so a reader that finds the same witness snapshot on both sides of a
// clear flag has seen the snapshot published ahead of the refusal.
func TestPeer_PublishMembershipOrder_ConcurrentReader(t *testing.T) {
	const (
		minRounds = 5000
		maxRounds = 5_000_000
		wantSeen  = 500
	)
	p := newPublishOrderPeer(t)

	type result struct{ seen, wrong int }
	stop := make(chan struct{})
	enough := make(chan struct{})
	done := make(chan result, 1)
	go func() {
		var res result
		for {
			select {
			case <-stop:
				done <- res
				return
			default:
			}
			snap := p.membershipSnap.Load()
			if _, witness := snap.witnesses[4]; !witness {
				continue
			}
			refused := p.roleMismatch.Load()
			if p.membershipSnap.Load() != snap {
				continue
			}
			res.seen++
			if res.seen == wantSeen {
				close(enough)
			}
			if !refused {
				res.wrong++
			}
		}
	}()

	deadline := time.Now().Add(20 * time.Second)
	sawEnough := false
	for i := 0; i < maxRounds && (i < minRounds || !sawEnough); i++ {
		p.membership = publishOrderMembership(true)
		p.publishMembership()
		p.membership = publishOrderMembership(false)
		p.publishMembership()
		p.roleMismatch.Store(false)
		select {
		case <-enough:
			sawEnough = true
		default:
		}
		if time.Now().After(deadline) {
			break
		}
	}
	close(stop)

	select {
	case res := <-done:
		if res.wrong != 0 {
			t.Fatalf("%d of %d reads found the witness membership published with the refusal clear", res.wrong, res.seen)
		}
		if res.seen == 0 {
			t.Fatal("the reader never saw a witness membership: the test checked nothing")
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the reader did not stop within 20s")
	}
}
