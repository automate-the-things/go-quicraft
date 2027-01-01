// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"context"
	"errors"
	"testing"
	"time"
)

// sessionCallHold starts shard 1 on h with its apply goroutine parked, so no
// entry proposed later can apply. setup runs before the hold. It returns the
// key of the held proposal and the function that ends the hold.
func sessionCallHold(ctx context.Context, t *testing.T, h *Host, setup func()) (heldKey uint64, release func()) {
	t.Helper()
	machine := newHeldCountingSM(t)
	startMaybeAppliedShard(t, h, machine)
	if setup != nil {
		setup()
	}
	heldRS, err := h.Propose(ctx, 1, maybeAppliedHoldCmd)
	if err != nil {
		t.Fatalf("Propose held: %v", err)
	}
	select {
	case <-machine.held:
	case <-time.After(5 * time.Second):
		t.Fatal("the held proposal never reached apply")
	}
	return heldRS.key, machine.release
}

// cancelSessionCallAfterHandOff runs call, cancels its context once the step
// worker has taken its entry, and checks that the error reports an unknown
// outcome.
func cancelSessionCallAfterHandOff(t *testing.T, h *Host, heldKey uint64, call func(ctx context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- call(ctx) }()

	ns := testLoadNode(h, 1)
	if !waitUntil(5*time.Second, func() bool {
		handedOff := false
		ns.pendingProposals.Range(func(key, value any) bool {
			if key == any(heldKey) {
				return true
			}
			pp := value.(*pendingProposal)
			handedOff, _ = pp.node.ProposalTaken(&pp.enqueuedAt)
			return !handedOff
		})
		return handedOff
	}) {
		t.Fatal("the session entry was never taken by the step worker")
	}
	cancel()

	var err error
	select {
	case err = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the session call did not return after its context was cancelled")
	}
	if !errors.Is(err, ErrCanceled) {
		t.Fatalf("session call cancelled after the hand-off = %v, want ErrCanceled", err)
	}
	if !MaybeApplied(err) {
		t.Fatalf("session call cancelled after the hand-off = %v (%T) reports MaybeApplied false", err, err)
	}
	assertWrappedOnce(t, err)
}

// TestSessionCalls_CancelledAfterHandOffReportMaybeApplied checks that a call
// waiting for a session entry reports MaybeApplied when its caller gives up
// after the entry was handed to Raft, and that the entry does take effect
// (for NewSession, only that the shard applies a later proposal).
func TestSessionCalls_CancelledAfterHandOffReportMaybeApplied(t *testing.T) {
	const clientID uint64 = 0x1202
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	t.Run("NewSession", func(t *testing.T) {
		h := newTestHost(t)
		heldKey, release := sessionCallHold(ctx, t, h, nil)
		cancelSessionCallAfterHandOff(t, h, heldKey, func(ctx context.Context) error {
			_, err := h.NewSession(ctx, 1)
			return err
		})
		release()
		// The caller never learned the client ID, so only the shard's
		// progress past the entry can be checked.
		if _, err := h.SyncPropose(ctx, 1, []byte("after-new-session")); err != nil {
			t.Fatalf("SyncPropose after the abandoned registration: %v", err)
		}
	})

	t.Run("RegisterSession", func(t *testing.T) {
		h := newTestHost(t)
		heldKey, release := sessionCallHold(ctx, t, h, nil)
		cancelSessionCallAfterHandOff(t, h, heldKey, func(ctx context.Context) error {
			_, err := h.RegisterSession(ctx, NewSession(1, clientID))
			return err
		})
		release()
		_, err := h.RegisterSession(ctx, NewSession(1, clientID))
		requireSessionError(t, "second RegisterSession", clientID, err)
	})

	t.Run("CloseSession", func(t *testing.T) {
		h := newTestHost(t)
		session := NewSession(1, clientID)
		heldKey, release := sessionCallHold(ctx, t, h, func() {
			if _, err := h.RegisterSession(ctx, session); err != nil {
				t.Fatalf("RegisterSession: %v", err)
			}
		})
		cancelSessionCallAfterHandOff(t, h, heldKey, func(ctx context.Context) error {
			rs, err := h.CloseSession(ctx, 1, session)
			if err != nil {
				return err
			}
			defer rs.Release()
			_, err = rs.Wait(ctx)
			return err
		})
		release()
		late := staleSessionEntry(1, clientID, SeriesIDFirstProposal, 0)
		if _, err := h.SyncProposeWithSession(ctx, late, []byte("after-close")); !errors.Is(err, ErrSessionExpired) {
			t.Fatalf("proposal on the closed session = %v, want ErrSessionExpired", err)
		}
	})
}
