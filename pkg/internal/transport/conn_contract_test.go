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

package transport

import (
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestDialAndPool_StopDuringDialClosesConn pins the stopped check a dial makes
// before it pools: a transport that stopped while the peer was being judged
// closes the fresh connection with the shutdown code and keeps nothing. The
// flag is set directly, because Stop also cancels the dial's context and the
// dial could then end before it reaches the check.
func TestDialAndPool_StopDuringDialClosesConn(t *testing.T) {
	ms := newMembers(t, 2)
	a, b := ms[0], ms[1]
	entered, release := a.hook.holdVerify(t)
	errc := make(chan error, 1)
	go func() {
		_, err := a.tr.getConnection(b.addr(), "")
		errc <- err
	}()
	select {
	case <-entered:
	case err := <-errc:
		t.Fatalf("the dial ended before its Verify hook ran: %v", err)
	case <-time.After(peerProofTestDeadline):
		t.Fatal("the dial never reached its Verify hook")
	}
	remote := b.awaitInbound(t, a)

	// Cleared before the member's own cleanup, whose Stop must still run.
	t.Cleanup(func() { a.tr.stopped.Store(false) })
	a.tr.stopped.Store(true)
	release()

	select {
	case err := <-errc:
		if !errors.Is(err, ErrStreamClosed) {
			t.Fatalf("dial over a stopped transport returned %v, want ErrStreamClosed", err)
		}
	case <-time.After(peerProofTestDeadline):
		t.Fatal("the released dial did not return")
	}
	if got := a.tr.ConnectionCount(); got != 0 {
		t.Fatalf("ConnectionCount = %d after the refused dial, want 0", got)
	}
	wantRemoteClose(t, remote, QUICErrShutdown, "transport stopped during dial")
}

// TestPeerIncarnation_RingWrapAndZero pins the bounded history of retired
// epochs: the oldest one leaves when the ring is full, and neither epoch zero
// nor an epoch already retired takes a slot.
func TestPeerIncarnation_RingWrapAndZero(t *testing.T) {
	check := func(t *testing.T, p *peerIncarnation, epoch uint64, want bool) {
		t.Helper()
		if got := p.isSuperseded(epoch); got != want {
			t.Fatalf("isSuperseded(%d) = %v, want %v (ring %v)", epoch, got, want, p.superseded)
		}
	}

	t.Run("the oldest epoch leaves a full ring", func(t *testing.T) {
		var p peerIncarnation
		for e := uint64(1); e <= supersededEpochRing; e++ {
			p.retire(e)
		}
		for e := uint64(1); e <= supersededEpochRing; e++ {
			check(t, &p, e, true)
		}
		p.retire(supersededEpochRing + 1)
		check(t, &p, 1, false)
		for e := uint64(2); e <= supersededEpochRing+1; e++ {
			check(t, &p, e, true)
		}
	})

	t.Run("epoch zero is never retired", func(t *testing.T) {
		var p peerIncarnation
		check(t, &p, 0, false)
		p.retire(7)
		before := p
		p.retire(0)
		if p != before {
			t.Fatalf("retire(0) changed the history from %+v to %+v", before, p)
		}
		check(t, &p, 0, false)
	})

	t.Run("a repeated epoch takes one slot", func(t *testing.T) {
		var p peerIncarnation
		p.retire(7)
		next := p.next
		p.retire(7)
		if p.next != next {
			t.Fatalf("next moved from %d to %d on a repeated epoch", next, p.next)
		}
	})
}

// TestSetWireVersionLookup_NilClears pins that a nil lookup uninstalls the
// current one, so sends go back to the pair a transport with no lookup stamps.
func TestSetWireVersionLookup_NilClears(t *testing.T) {
	w := nextBuildWindow()
	tr := &QUICTransport{}
	tr.cfg.Wire = w
	msgs := []proto.Message{{ShardID: 1}, {ShardID: 2}}
	check := func(when string, payload uint64, frame byte) {
		t.Helper()
		if p, f := tr.batchSendVersions(msgs); p != payload || f != frame {
			t.Fatalf("%s: batchSendVersions = (%d, %d), want (%d, %d)", when, p, f, payload, frame)
		}
		if p, f := tr.shardSendVersions(1); p != payload || f != frame {
			t.Fatalf("%s: shardSendVersions = (%d, %d), want (%d, %d)", when, p, f, payload, frame)
		}
	}

	check("before a lookup", w.Proto.Previous, w.FramePrevious)
	tr.SetWireVersionLookup(func(uint64) uint64 { return w.Proto.Current })
	check("with a lookup", w.Proto.Current, w.FrameCurrent)
	tr.SetWireVersionLookup(nil)
	check("after the lookup was cleared", w.Proto.Previous, w.FramePrevious)
}
