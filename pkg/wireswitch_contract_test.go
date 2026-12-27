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

package quicraft

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// waitWireSwitchRetryEnd waits until the host's background retry of the switch
// has ended.
func waitWireSwitchRetryEnd(t *testing.T, h *Host) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		h.wireSwitchWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the background retry of the wire-version switch did not end within 10s")
	}
}

// TestMaybeProposeWireSwitch_RateLimited: however often the leader is given the
// chance to propose the switch, it tries once per wireSwitchRetryInterval.
func TestMaybeProposeWireSwitch_RateLimited(t *testing.T) {
	var attempts atomic.Int32
	h, _ := startSingleMemberNextWire(t, func() error {
		attempts.Add(1)
		return ErrSystemBusy
	})
	if !waitUntil(10*time.Second, func() bool { return attempts.Load() > 0 }) {
		t.Fatal("the leader did not attempt the switch within 10s")
	}
	ns, err := h.getNode(1)
	if err != nil {
		t.Fatalf("getNode: %v", err)
	}
	// The background retry ends once the term it was started for is over, so
	// every attempt counted from here on is one this test asked for.
	ns.term.Add(1)
	waitWireSwitchRetryEnd(t, h)

	// The calls prove something only when all of them fit in one interval; on
	// a machine that stalled between them they are made again.
	deadline := time.Now().Add(30 * time.Second)
	for {
		ns.wireSwitchAt.Store(0)
		before := attempts.Load()
		start := time.Now()
		for range 50 {
			h.maybeProposeWireSwitch(ns)
		}
		if time.Since(start) < wireSwitchRetryInterval {
			if n := attempts.Load() - before; n != 1 {
				t.Fatalf("%d attempts in 50 calls within one interval, want 1", n)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("50 calls did not fit in one retry interval within 30s")
		}
	}

	// One interval later, as the rate limit sees it, the next call tries again.
	before := attempts.Load()
	ns.wireSwitchAt.Add(-int64(wireSwitchRetryInterval))
	h.maybeProposeWireSwitch(ns)
	if n := attempts.Load() - before; n != 1 {
		t.Fatalf("%d attempts in one call after the interval, want 1", n)
	}
}

// TestWireSwitch_MembershipChangeBetweenCheckAndApplyIsRefused: a member that
// joins after the leader checked what the members advertise is never switched
// to a version it has not advertised.
//
// Here the host refuses the switch in requestConfigChange, before it is handed
// to the shard. The membership that was checked is the initial one, whose
// ConfigChangeID is 0, which the comparison with the host's own config-change
// index lets pass; the validation against the current membership that follows
// refuses it. The test holds the whole property, not each later check.
func TestWireSwitch_MembershipChangeBetweenCheckAndApplyIsRefused(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	hostC := make(chan *Host, 1)
	added := make(chan struct{})
	var once atomic.Bool
	// The hook runs between the check and the proposal. The member it adds is
	// an observer, which leaves the one voter a quorum of its own.
	h, next := startSingleMemberNextWire(t, func() error {
		if once.Load() {
			return nil
		}
		var h *Host
		select {
		case h = <-hostC:
		case <-ctx.Done():
			return ctx.Err()
		}
		if err := h.SyncRequestAddObserver(ctx, 1, 10, "127.0.0.1:6010", 0); err != nil {
			hostC <- h // the next attempt tries again
			return err
		}
		once.Store(true)
		close(added)
		return nil
	})
	hostC <- h
	select {
	case <-added:
	case <-ctx.Done():
		t.Fatal("no member was added between the check and the proposal within 30s")
	}

	// The retry ends once the shard has a second member, which is after the
	// attempt at the switch has returned. Had the switch reached the shard, a
	// later change that has applied would prove the shard has decided it.
	waitWireSwitchRetryEnd(t, h)
	if err := h.SyncRequestAddObserver(ctx, 1, 11, "127.0.0.1:6011", 0); err != nil {
		t.Errorf("a config change after the switch was proposed: %v", err)
	}
	got := proto.EffectiveWireVersion(h.engine.GetNode(1).Peer().WireVersion())
	if got != proto.EffectiveWireVersion(proto.WireVersion) || got == next {
		t.Errorf("wire version = %d, want the previous version %d", got, proto.WireVersion)
	}
}
