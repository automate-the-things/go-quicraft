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
)

// recvBeforeCloseDeadline returns the next value of ch, or fails the test
// saying that what did not happen.
func recvBeforeCloseDeadline[T any](t *testing.T, what string, ch <-chan T) T {
	t.Helper()
	timer := time.NewTimer(peerProofTestDeadline)
	defer timer.Stop()
	select {
	case v := <-ch:
		return v
	case <-timer.C:
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

// startMemberDial dials p from m and returns where the dial's error arrives.
func (m *member) startMemberDial(p *member) <-chan error {
	errc := make(chan error, 1)
	go func() {
		_, err := m.tr.getConnection(p.addr(), "")
		errc <- err
	}()
	return errc
}

// wantNoRefusal checks that m reported no refused peer beyond before.
func (m *member) wantNoRefusal(t *testing.T, name string, before uint64) {
	t.Helper()
	if got := m.tr.PeerRefusals(); got != before {
		t.Errorf("%s counts %d refused peers, want %d", name, got, before)
	}
	if got := m.refusals(); len(got) != 0 {
		t.Errorf("%s reported refused peers: %v", name, got)
	}
}

// wantNoRememberedRefusal checks that m would dial p at once.
func (m *member) wantNoRememberedRefusal(t *testing.T, name string, p *member) {
	t.Helper()
	if v, remembered := m.tr.dialRefusals.Load(dialRefusalKey{target: p.addr()}); remembered {
		t.Errorf("%s remembers the closed dial as a refusal: %v", name, v.(dialRefusal).err)
	}
}

// TestCloseMember_DuringProofExchangeIsNotARefusal checks that a connection
// CloseMember closes while its proof exchange runs, in either direction, is
// neither reported nor remembered as a refused peer.
func TestCloseMember_DuringProofExchangeIsNotARefusal(t *testing.T) {
	t.Run("dial_waiting_for_the_peers_proof", func(t *testing.T) {
		ms := newMembers(t, 2)
		a, b := ms[0], ms[1]
		beforeA, beforeB := a.tr.PeerRefusals(), b.tr.PeerRefusals()
		entered, release := b.hook.holdVerify(t)
		errc := a.startMemberDial(b)
		if id := recvBeforeCloseDeadline(t, "B to judge A's proof", entered); id != a.id {
			t.Fatalf("held Verify judges %q, want A %q", id, a.id)
		}
		bFromA := b.awaitInbound(t, a)

		if got := a.tr.CloseMember(b.id); got != 1 {
			t.Fatalf("CloseMember closed %d connections, want 1", got)
		}
		// B is still held: the dial ends because of the close alone.
		if err := recvBeforeCloseDeadline(t, "A's closed dial to return", errc); !errors.Is(err, errMemberClosed) {
			t.Errorf("the closed dial returned %v, want errMemberClosed", err)
		}
		a.wantNoRefusal(t, "A", beforeA)
		a.wantNoRememberedRefusal(t, "A", b)
		// The close alone ends B's exchange too. B lets go of the inbound
		// only after it would have reported a refusal.
		wantClosedWith(t, "B's inbound from A", bFromA, true)
		awaitMember(t, "B to let go of the closed inbound", func() bool { return len(b.inboundFrom(a)) == 0 })
		b.wantNoRefusal(t, "B", beforeB)

		release()
		a.dial(t, b)
		b.wantNoRefusal(t, "B after the next dial", beforeB)
	})

	t.Run("inbound_in_verify", func(t *testing.T) {
		ms := newMembers(t, 2)
		a, b := ms[0], ms[1]
		beforeA, beforeB := a.tr.PeerRefusals(), b.tr.PeerRefusals()
		entered, release := a.hook.holdVerify(t)
		errc := b.startMemberDial(a)
		if id := recvBeforeCloseDeadline(t, "A to judge B's proof", entered); id != b.id {
			t.Fatalf("held Verify judges %q, want B %q", id, b.id)
		}

		if got := a.tr.CloseMember(b.id); got != 1 {
			t.Fatalf("CloseMember closed %d connections, want 1", got)
		}
		release()
		if err := recvBeforeCloseDeadline(t, "B's dial to return", errc); err == nil {
			t.Fatal("B's dial passed over a connection A closed in its exchange")
		}
		awaitMember(t, "A to let go of the closed inbound", func() bool { return len(a.inboundFrom(b)) == 0 })
		a.wantNoRefusal(t, "A", beforeA)
		b.wantNoRefusal(t, "B", beforeB)
		b.wantNoRememberedRefusal(t, "B", a)

		b.dial(t, a)
	})
}
