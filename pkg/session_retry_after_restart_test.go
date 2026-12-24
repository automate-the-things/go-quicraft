// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"context"
	"io"
	"sync/atomic"
	"testing"
	"time"
)

// restartCountingSM is applyCountingSM that also counts the snapshots it is
// recovered from. Its counts start at zero in every incarnation, so they show
// what that incarnation applied.
type restartCountingSM struct {
	applyCountingSM
	recovered atomic.Int64
}

func (m *restartCountingSM) RecoverFromSnapshot(ctx context.Context, r io.Reader, stop <-chan struct{}) error {
	m.recovered.Add(1)
	return m.applyCountingSM.RecoverFromSnapshot(ctx, r, stop)
}

// TestSessionRetry_AfterShardRestartReturnsFirstResult checks that a session
// proposal retried after its shard restarted gets the first result and is not
// applied again, whether the session table comes back by replaying the log or
// from a snapshot.
func TestSessionRetry_AfterShardRestartReturnsFirstResult(t *testing.T) {
	for _, tc := range []struct {
		name     string
		snapshot bool
		// applied and recovered are the restarted state machine's counts.
		applied   int
		recovered int64
	}{
		{name: "from the log", applied: 1},
		{name: "from a snapshot", snapshot: true, recovered: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const (
				clientID uint64 = 0x1202
				cmd             = "retried"
				nextCmd         = "next"
			)
			h, err := NewHost(testHostConfig(t), WithoutTransport(), WithoutEncryption())
			if err != nil {
				t.Fatalf("NewHost: %v", err)
			}
			t.Cleanup(func() { h.Close() })

			// StartShard calls create before it returns.
			var machines []*restartCountingSM
			create := func(_, _ uint64) interface{} {
				m := &restartCountingSM{applyCountingSM: applyCountingSM{counts: make(map[string]int)}}
				machines = append(machines, m)
				return m
			}
			start := func() {
				t.Helper()
				if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, create,
					testShardConfig(1, 1)); err != nil {
					t.Fatalf("StartShard: %v", err)
				}
				waitForLeader(t, h, 1)
			}
			start()

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			session, err := h.RegisterSession(ctx, NewSession(1, clientID))
			if err != nil {
				t.Fatalf("RegisterSession: %v", err)
			}
			series, respondedTo := session.SeriesID(), session.RespondedTo()
			first, err := h.SyncProposeWithSession(ctx, session, []byte(cmd))
			if err != nil {
				t.Fatalf("first proposal: %v", err)
			}
			if tc.snapshot {
				index, err := h.SyncRequestSnapshot(ctx, 1, SnapshotOption{})
				if err != nil {
					t.Fatalf("SyncRequestSnapshot: %v", err)
				}
				if index < first.Value {
					t.Fatalf("snapshot index %d does not cover the proposal at %d", index, first.Value)
				}
			}

			if err := h.StopShard(1); err != nil {
				t.Fatalf("StopShard: %v", err)
			}
			start()
			if len(machines) != 2 {
				t.Fatalf("%d state machines were created, want one per start", len(machines))
			}
			restarted := machines[1]

			retry := staleSessionEntry(1, clientID, series, respondedTo)
			again, err := h.SyncProposeWithSession(ctx, retry, []byte(cmd))
			if err != nil {
				t.Fatalf("retry after the restart: %v", err)
			}
			if again.Value != first.Value {
				t.Errorf("retry result = %d, want the first result %d", again.Value, first.Value)
			}
			if got := restarted.count(cmd); got != tc.applied {
				t.Errorf("the restarted state machine applied the command %d times, want %d", got, tc.applied)
			}
			if got := restarted.recovered.Load(); got != tc.recovered {
				t.Errorf("the restarted state machine was recovered from %d snapshots, want %d", got, tc.recovered)
			}

			// The retry completed its series, so this one carries the next.
			if got := retry.SeriesID(); got != series+1 {
				t.Fatalf("series after the retry = %d, want %d", got, series+1)
			}
			if _, err := h.SyncProposeWithSession(ctx, retry, []byte(nextCmd)); err != nil {
				t.Fatalf("next proposal on the session: %v", err)
			}
			if got := restarted.count(nextCmd); got != 1 {
				t.Errorf("the next command was applied %d times, want once", got)
			}
		})
	}
}
