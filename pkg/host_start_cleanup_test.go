// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// startCleanupWait bounds every wait in these tests.
const startCleanupWait = 10 * time.Second

var errStartCleanupOpen = errors.New("injected Open failure")

// startCleanupDiskSM is an on-disk state machine whose Open the test drives
// and whose Close calls are counted.
type startCleanupDiskSM struct {
	mockOnDiskSM
	open   func(stopper <-chan struct{}) (uint64, error)
	closes *atomic.Int32
}

func (m *startCleanupDiskSM) Open(_ context.Context, _ string, stopper <-chan struct{}) (uint64, error) {
	if m.open != nil {
		return m.open(stopper)
	}
	return 0, nil
}

func (m *startCleanupDiskSM) Close(_ context.Context) error {
	m.closes.Add(1)
	return nil
}

// startCleanupMemSM is an in-memory state machine whose snapshot restore the
// test drives and whose Close calls are counted.
type startCleanupMemSM struct {
	mockStateMachine
	recover func(stopper <-chan struct{}) error
	closes  *atomic.Int32
}

func (m *startCleanupMemSM) RecoverFromSnapshot(_ context.Context, r io.Reader, stopper <-chan struct{}) error {
	if _, err := io.Copy(io.Discard, r); err != nil {
		return err
	}
	if m.recover != nil {
		return m.recover(stopper)
	}
	return nil
}

func (m *startCleanupMemSM) Close(_ context.Context) error {
	m.closes.Add(1)
	return nil
}

// waitClosed fails the test unless c closes within startCleanupWait.
func waitClosed(t *testing.T, c <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-c:
	case <-time.After(startCleanupWait):
		t.Fatalf("%s within %v", what, startCleanupWait)
	}
}

// TestStartShard_StartCleanup_PolicyMismatchClosesOnce verifies that a
// restart refused for a session policy mismatch closes the state machine the
// factory made once, and that a retry with the committed values starts.
func TestStartShard_StartCleanup_PolicyMismatchClosesOnce(t *testing.T) {
	h := newTestHost(t)
	scfg := testShardConfig(1, 1)
	recordSnapshotWithSessionPolicy(t, h, 40, logdb.Membership{
		SessionExpiryEntries:   scfg.SessionExpiryEntries,
		MaxTotalSessions:       scfg.MaxTotalSessions,
		MaxResponsesPerSession: scfg.MaxResponsesPerSession,
		MaxSessionsPerOwner:    scfg.MaxSessionsPerOwner,
	})

	var refused atomic.Int32
	disagreeing := scfg
	disagreeing.MaxTotalSessions = scfg.MaxTotalSessions + 1
	err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false,
		func(_, _ uint64) interface{} { return &startCleanupMemSM{closes: &refused} }, disagreeing)
	if !errors.Is(err, ErrSessionPolicyMismatch) {
		t.Fatalf("StartShard with a disagreeing MaxTotalSessions = %v, want ErrSessionPolicyMismatch", err)
	}
	if n := refused.Load(); n != 1 {
		t.Fatalf("refused state machine closed %d times, want 1", n)
	}

	var started atomic.Int32
	if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false,
		func(_, _ uint64) interface{} { return &startCleanupMemSM{closes: &started} }, scfg); err != nil {
		t.Fatalf("StartShard with the committed values: %v", err)
	}
	waitForLeader(t, h, 1)
	if err := h.StopShard(1); err != nil {
		t.Fatalf("StopShard: %v", err)
	}
	if n := started.Load(); n != 1 {
		t.Fatalf("started state machine closed %d times after StopShard, want 1", n)
	}
	if n := refused.Load(); n != 1 {
		t.Fatalf("refused state machine closed %d times after the retry, want 1", n)
	}
}

// TestStartShard_StartCleanup_FailedOpenClosesOnce verifies that a StartShard
// whose Open fails closes the state machine once, so what Open acquired
// before it failed is released, and that a retry whose Open succeeds starts.
func TestStartShard_StartCleanup_FailedOpenClosesOnce(t *testing.T) {
	h := newTestHost(t)
	scfg := testShardConfig(1, 1)
	members := map[uint64]string{1: "127.0.0.1:5000"}

	var failed atomic.Int32
	err := h.StartShard(members, false, func(_, _ uint64) interface{} {
		return &startCleanupDiskSM{closes: &failed, open: func(<-chan struct{}) (uint64, error) {
			return 0, errStartCleanupOpen
		}}
	}, scfg)
	if !errors.Is(err, errStartCleanupOpen) {
		t.Fatalf("StartShard with a failing Open = %v, want the Open error", err)
	}
	if n := failed.Load(); n != 1 {
		t.Fatalf("state machine whose Open failed closed %d times, want 1", n)
	}

	var started atomic.Int32
	if err := h.StartShard(members, false, func(_, _ uint64) interface{} {
		return &startCleanupDiskSM{closes: &started}
	}, scfg); err != nil {
		t.Fatalf("StartShard retry: %v", err)
	}
	waitForLeader(t, h, 1)
	if err := h.StopShard(1); err != nil {
		t.Fatalf("StopShard: %v", err)
	}
	if n := started.Load(); n != 1 {
		t.Fatalf("started state machine closed %d times after StopShard, want 1", n)
	}
	if n := failed.Load(); n != 1 {
		t.Fatalf("failed state machine closed %d times after the retry, want 1", n)
	}
}

// startUntilStopped runs start in the background, waits for it to block in
// the state machine (entered), closes the host, and checks that start returns
// an error and that the state machine was closed once. release is closed at
// cleanup so a start that was never stopped can end.
func startUntilStopped(t *testing.T, h *Host, entered, release chan struct{}, closes *atomic.Int32,
	start func() error) {
	t.Helper()
	t.Cleanup(func() { close(release) })
	errC := make(chan error, 1)
	go func() { errC <- start() }()
	waitClosed(t, entered, "StartShard did not reach the blocking state machine call")

	closed := make(chan struct{})
	go func() {
		_ = h.Close()
		close(closed)
	}()
	select {
	case err := <-errC:
		if err == nil {
			t.Fatal("StartShard stopped by Host.Close returned nil, want an error")
		}
	case <-time.After(startCleanupWait):
		t.Fatalf("StartShard did not return within %v of Host.Close: its stopper was not closed", startCleanupWait)
	}
	waitClosed(t, closed, "Host.Close did not return")
	if n := closes.Load(); n != 1 {
		t.Fatalf("state machine closed %d times after the stopped start, want 1", n)
	}
}

// TestStartShard_OpenStopper_HostCloseStopsOpen verifies that Host.Close
// closes the stopper of a StartShard still in DiskStateMachine.Open, so an
// Open that waits on it returns and the start fails.
func TestStartShard_OpenStopper_HostCloseStopsOpen(t *testing.T) {
	h := newTestHost(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var closes atomic.Int32
	create := func(_, _ uint64) interface{} {
		return &startCleanupDiskSM{closes: &closes, open: func(stopper <-chan struct{}) (uint64, error) {
			close(entered)
			select {
			case <-stopper:
				return 0, errStartCleanupOpen
			case <-release:
				return 0, errors.New("Open was never stopped")
			}
		}}
	}
	startUntilStopped(t, h, entered, release, &closes, func() error {
		return h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, create, testShardConfig(1, 1))
	})
}

// TestStartShard_OpenStopper_HostCloseStopsRestore verifies that Host.Close
// closes the stopper of a StartShard still in the start-up snapshot restore,
// which is the stopper Open was given.
func TestStartShard_OpenStopper_HostCloseStopsRestore(t *testing.T) {
	h := newTestHost(t)
	scfg := testShardConfig(1, 1)
	recordSnapshotWithSessionPolicy(t, h, 40, logdb.Membership{
		SessionExpiryEntries:   scfg.SessionExpiryEntries,
		MaxTotalSessions:       scfg.MaxTotalSessions,
		MaxResponsesPerSession: scfg.MaxResponsesPerSession,
		MaxSessionsPerOwner:    scfg.MaxSessionsPerOwner,
	})
	entered, release := make(chan struct{}), make(chan struct{})
	var closes atomic.Int32
	create := func(_, _ uint64) interface{} {
		return &startCleanupMemSM{closes: &closes, recover: func(stopper <-chan struct{}) error {
			close(entered)
			select {
			case <-stopper:
				return errStartCleanupOpen
			case <-release:
				return errors.New("restore was never stopped")
			}
		}}
	}
	startUntilStopped(t, h, entered, release, &closes, func() error {
		return h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, create, scfg)
	})
}
