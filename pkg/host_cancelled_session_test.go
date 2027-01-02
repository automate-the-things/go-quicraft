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
	"errors"
	"testing"
	"time"
)

// sessionOp is a call that proposes an operation on the session it is given.
type sessionOp struct {
	name string
	call func(context.Context, *Session) error
}

// sessionOps returns the session operations of h on a session of shard 1.
func sessionOps(h *Host) []sessionOp {
	return []sessionOp{
		{"CloseSession", func(ctx context.Context, s *Session) error {
			rs, err := h.CloseSession(ctx, 1, s)
			if rs != nil {
				rs.Release()
			}
			return err
		}},
		{"RegisterSession", func(ctx context.Context, s *Session) error {
			_, err := h.RegisterSession(ctx, s)
			return err
		}},
	}
}

// newUsedSession returns a session of shard 1 after two proposals, which move
// its series ID and its responded-to value off their initial ones.
func newUsedSession(ctx context.Context, t *testing.T, h *Host, csm *applyCountingSM, name string) *Session {
	t.Helper()
	s, err := h.NewSession(ctx, 1)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	proposeAppliedOnce(ctx, t, h, csm, s, name+" first")
	proposeAppliedOnce(ctx, t, h, csm, s, name+" second")
	return s
}

// TestEndedContextLeavesSessionUsable checks that CloseSession and
// RegisterSession, called with a context that has already ended, leave the
// series ID and the responded-to value of the caller's session as they were,
// and that the session still proposes.
func TestEndedContextLeavesSessionUsable(t *testing.T) {
	h, csm := startRegisterSessionShard(t, testShardConfig(1, 1))

	live, stop := context.WithTimeout(context.Background(), 30*time.Second)
	defer stop()
	cancelled, cancel := context.WithCancel(live)
	cancel()
	expired, cancelExpired := context.WithDeadline(live, time.Now().Add(-time.Second))
	defer cancelExpired()

	contexts := []struct {
		name string
		ctx  context.Context
		want error
	}{
		{"cancelled", cancelled, ErrCanceled},
		{"expired", expired, ErrTimeout},
	}
	for _, call := range sessionOps(h) {
		for _, c := range contexts {
			name := call.name + "/" + c.name
			t.Run(name, func(t *testing.T) {
				s := newUsedSession(live, t, h, csm, name)
				series, responded := s.SeriesID(), s.RespondedTo()

				if err := call.call(c.ctx, s); !errors.Is(err, c.want) {
					t.Fatalf("%s = %v, want %v", name, err, c.want)
				}
				if got := s.SeriesID(); got != series {
					t.Errorf("SeriesID after the call = %d, want %d", got, series)
				}
				if got := s.RespondedTo(); got != responded {
					t.Errorf("RespondedTo after the call = %d, want %d", got, responded)
				}
				proposeAppliedOnce(live, t, h, csm, s, name+" after")
				closeSessionWait(live, t, h, s)
			})
		}
	}
}

// TestRefusedSessionOpLeavesSessionUsable checks that CloseSession and
// RegisterSession, refused before their entry is accepted, leave the series ID
// and the responded-to value of the caller's session as they were, and that
// the session still proposes once the reason for the refusal is gone.
func TestRefusedSessionOpLeavesSessionUsable(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 60*time.Second)
	defer stop()

	pause := func(t *testing.T, h *Host, _ *nodeState) {
		if err := h.PauseShard(ctx, 1); err != nil {
			t.Fatalf("PauseShard: %v", err)
		}
	}
	// resume also waits for the new election: a pause gives up the leadership.
	resume := func(t *testing.T, h *Host, _ *nodeState) {
		_, term := h.engine.GetNode(1).LeaderAndTerm()
		if err := h.ResumeShard(ctx, 1); err != nil {
			t.Fatalf("ResumeShard: %v", err)
		}
		waitForLeaderReportAfter(t, h, 1, term)
	}

	refusals := []struct {
		name   string
		refuse func(*testing.T, *Host, *nodeState)
		// undo ends the refusal; nil when the shard cannot recover.
		undo func(*testing.T, *Host, *nodeState)
		want error
	}{
		{name: "paused shard", refuse: pause, undo: resume, want: ErrShardPaused},
		{
			name:   "draining host",
			refuse: func(_ *testing.T, h *Host, _ *nodeState) { h.draining.Store(true) },
			undo:   func(_ *testing.T, h *Host, _ *nodeState) { h.draining.Store(false) },
			want:   ErrDraining,
		},
		{
			name: "no known leader",
			refuse: func(t *testing.T, h *Host, ns *nodeState) {
				// A leader report still on its way would name the leader again.
				// After a new election every report has been handled.
				pause(t, h, ns)
				resume(t, h, ns)
				ns.isLeader.Store(false)
				ns.leaderID.Store(0)
			},
			undo: func(_ *testing.T, _ *Host, ns *nodeState) {
				ns.leaderID.Store(1)
				ns.isLeader.Store(true)
			},
			want: ErrNotLeader,
		},
		{
			// Refused by proposeEntry, after the checks of proposeSession.
			name: "failed shard",
			refuse: func(_ *testing.T, h *Host, _ *nodeState) {
				h.engine.FailShard(h.engine.GetNode(1), errors.New("latched for the test"))
			},
			want: ErrShardFailed,
		},
	}

	for _, r := range refusals {
		for i := range sessionOps(nil) {
			h, csm := startRegisterSessionShard(t, testShardConfig(1, 1))
			op := sessionOps(h)[i]
			name := op.name + "/" + r.name
			t.Run(name, func(t *testing.T) {
				ns, err := h.getNode(1)
				if err != nil {
					t.Fatalf("getNode: %v", err)
				}
				s := newUsedSession(ctx, t, h, csm, name)
				series, responded := s.SeriesID(), s.RespondedTo()

				r.refuse(t, h, ns)
				if err := op.call(ctx, s); !errors.Is(err, r.want) {
					t.Fatalf("%s = %v, want %v", name, err, r.want)
				}
				if got := s.SeriesID(); got != series {
					t.Errorf("SeriesID after the refusal = %d, want %d", got, series)
				}
				if got := s.RespondedTo(); got != responded {
					t.Errorf("RespondedTo after the refusal = %d, want %d", got, responded)
				}
				if r.undo == nil {
					return
				}
				r.undo(t, h, ns)
				proposeAppliedOnce(ctx, t, h, csm, s, name+" after")
				closeSessionWait(ctx, t, h, s)
			})
		}
	}
}

// TestAcceptedSessionOpMarksSession checks that an operation whose entry was
// accepted marks the session, also when the caller stops waiting for it: the
// entry may still be applied, so the earlier series must not come back.
func TestAcceptedSessionOpMarksSession(t *testing.T) {
	live, stop := context.WithTimeout(context.Background(), 60*time.Second)
	defer stop()
	h, csm := startRegisterSessionShard(t, testShardConfig(1, 1))

	s := newUsedSession(live, t, h, csm, "register")
	// Nothing is applied while mu is held, so the registration stays pending.
	csm.mu.Lock()
	held, err := h.Propose(live, 1, []byte("held"))
	if err != nil {
		csm.mu.Unlock()
		t.Fatalf("Propose: %v", err)
	}
	ctx, cancel := context.WithCancel(live)
	defer cancel()
	registered := make(chan error, 1)
	go func() {
		_, err := h.RegisterSession(ctx, s)
		registered <- err
	}()
	pending := waitUntil(30*time.Second, func() bool { return h.pendingOps.Load() == 2 })
	cancel()
	err = <-registered
	csm.mu.Unlock()
	if !pending {
		t.Fatal("the registration did not become pending")
	}
	if !errors.Is(err, ErrCanceled) || !MaybeApplied(err) {
		t.Fatalf("RegisterSession = %v, want ErrCanceled that may be applied", err)
	}
	if got, responded := s.SeriesID(), s.RespondedTo(); got != SeriesIDForRegister || responded != 0 {
		t.Errorf("session after the registration = (%d, %d), want (%d, 0)", got, responded, SeriesIDForRegister)
	}
	_, err = awaitResult(live, held)
	held.Release()
	if err != nil {
		t.Fatalf("held proposal: %v", err)
	}

	s = newUsedSession(live, t, h, csm, "close")
	closeSessionWait(live, t, h, s)
	if got, responded := s.SeriesID(), s.RespondedTo(); got != SeriesIDForUnregister || responded != 0 {
		t.Errorf("session after the close = (%d, %d), want (%d, 0)", got, responded, SeriesIDForUnregister)
	}
}
