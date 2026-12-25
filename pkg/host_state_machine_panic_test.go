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
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// The tests below pin how a panic in Lookup, Sync or PrepareSnapshot is
// contained (docs/state-machines/engineering.md, "Propagation"): none of
// them applies an entry, so the shard keeps running and the panic must not
// fail it.

// panicKind names the user callback a panicSwitch makes panic.
type panicKind int32

const (
	panicNone panicKind = iota
	panicLookup
	panicPrepare
	panicSync
)

// panicSwitch panics in the armed callback, once: the arm is cleared before
// the panic so the next call behaves.
type panicSwitch struct{ armed atomic.Int32 }

func (p *panicSwitch) arm(k panicKind) { p.armed.Store(int32(k)) }

func (p *panicSwitch) fire(k panicKind) {
	if p.armed.CompareAndSwap(int32(k), int32(panicNone)) {
		panic("quicraft_test: injected state machine panic")
	}
}

// panicDiskSM is the on-disk test store with a panic switch on Lookup,
// PrepareSnapshot and Sync.
type panicDiskSM struct {
	*openIndexDiskSM
	panicSwitch
}

func (m *panicDiskSM) Lookup(ctx context.Context, query interface{}) (interface{}, error) {
	m.fire(panicLookup)
	return m.openIndexDiskSM.Lookup(ctx, query)
}

func (m *panicDiskSM) Sync() error {
	m.fire(panicSync)
	return m.openIndexDiskSM.Sync()
}

func (m *panicDiskSM) PrepareSnapshot() (interface{}, error) {
	m.fire(panicPrepare)
	return m.openIndexDiskSM.PrepareSnapshot()
}

var _ sm.DiskStateMachine = (*panicDiskSM)(nil)

// panicConcurrentSM is the same store as a concurrent state machine: it has
// no Open or Sync, so the host runs it on the concurrent tier.
type panicConcurrentSM struct{ d *panicDiskSM }

func (m panicConcurrentSM) Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error {
	return m.d.Update(ctx, entries, results)
}

func (m panicConcurrentSM) Lookup(ctx context.Context, query interface{}) (interface{}, error) {
	return m.d.Lookup(ctx, query)
}

func (m panicConcurrentSM) PrepareSnapshot() (interface{}, error) { return m.d.PrepareSnapshot() }

func (m panicConcurrentSM) SaveSnapshot(ctx context.Context, snapCtx interface{}, w io.Writer, stopper <-chan struct{}) error {
	return m.d.SaveSnapshot(ctx, snapCtx, w, stopper)
}

func (m panicConcurrentSM) RecoverFromSnapshot(ctx context.Context, r io.Reader, stopper <-chan struct{}) error {
	return m.d.RecoverFromSnapshot(ctx, r, stopper)
}

func (m panicConcurrentSM) Close(ctx context.Context) error { return m.d.Close(ctx) }

var _ sm.ConcurrentStateMachine = panicConcurrentSM{}

// panicRegularSM is the same store as a regular (in-memory tier) state
// machine, whose Apply takes the read guard exclusively.
type panicRegularSM struct{ d *panicDiskSM }

func (m panicRegularSM) Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error {
	return m.d.Update(ctx, entries, results)
}

func (m panicRegularSM) Lookup(ctx context.Context, query interface{}) (interface{}, error) {
	return m.d.Lookup(ctx, query)
}

func (m panicRegularSM) SaveSnapshot(ctx context.Context, w io.Writer, stopper <-chan struct{}) error {
	snapCtx, err := m.d.PrepareSnapshot()
	if err != nil {
		return err
	}
	return m.d.SaveSnapshot(ctx, snapCtx, w, stopper)
}

func (m panicRegularSM) RecoverFromSnapshot(ctx context.Context, r io.Reader, stopper <-chan struct{}) error {
	return m.d.RecoverFromSnapshot(ctx, r, stopper)
}

func (m panicRegularSM) Close(ctx context.Context) error { return m.d.Close(ctx) }

var _ sm.StateMachine = panicRegularSM{}

// panicTier names the tier startPanicHost runs the store on.
type panicTier int

const (
	tierOnDisk panicTier = iota
	tierConcurrent
	tierInMemory
)

// startPanicHost starts a one-replica shard whose state machine is m on the
// given tier, and counts OnShardFailed.
func startPanicHost(t *testing.T, m *panicDiskSM, tier panicTier) (*Host, *atomic.Int32) {
	t.Helper()
	failed := new(atomic.Int32)
	cfg := testHostConfig(t)
	cfg.EventListener = &config.EventListener{
		OnShardFailed: func(config.ShardFailedInfo) { failed.Add(1) },
	}
	h, err := NewHost(cfg, WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	create := func(uint64, uint64) interface{} {
		switch tier {
		case tierConcurrent:
			return panicConcurrentSM{d: m}
		case tierInMemory:
			return panicRegularSM{d: m}
		}
		return m
	}
	if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, create, testShardConfig(1, 1)); err != nil {
		h.Close()
		t.Fatalf("StartShard: %v", err)
	}
	waitForLeader(t, h, 1)
	return h, failed
}

// requestPanicSnapshot asks for a snapshot and returns the requester's error.
func requestPanicSnapshot(t *testing.T, h *Host) (uint64, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return h.SyncRequestSnapshot(ctx, 1, SnapshotOption{
		OverrideCompactionOverhead: true,
		CompactionOverhead:         0,
	})
}

// closeAndCountFailed closes h, which drains the listener dispatcher, and
// fails the test if OnShardFailed fired. Closing the state machine takes the
// read guard exclusively, so a guard the panic left held blocks Close: the
// test fails at a deadline instead of waiting for it.
func closeAndCountFailed(t *testing.T, h *Host, failed *atomic.Int32, what string) {
	t.Helper()
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		h.Close()
	}()
	select {
	case <-closed:
	case <-time.After(30 * time.Second):
		t.Fatalf("Close did not return within 30s after a panic in %s: a guard is still held", what)
	}
	if n := failed.Load(); n != 0 {
		t.Fatalf("OnShardFailed fired %d times after a panic in %s, want 0", n, what)
	}
}

// TestStateMachinePanic_LookupDoesNotFailShard pins a panic in Lookup during
// SyncRead. Lookup runs on the caller's goroutine, not the apply worker, and
// nothing between SyncRead and the user's Lookup recovers it: the panic
// reaches the SyncRead caller. The read guard Lookup holds is released as the
// panic unwinds, so the shard is not failed: a proposal and a normal read on
// it succeed afterwards.
func TestStateMachinePanic_LookupDoesNotFailShard(t *testing.T) {
	for _, tc := range []struct {
		name string
		tier panicTier
	}{
		// On the on-disk tier Apply takes the read guard shared, so a guard
		// left held would block no later proposal or read, only Close; on
		// the in-memory tier Apply takes it exclusively, so the next
		// proposal shows it.
		{name: "on-disk", tier: tierOnDisk},
		{name: "in-memory", tier: tierInMemory},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &panicDiskSM{openIndexDiskSM: newOpenIndexDiskSM(0, nil)}
			h, failed := startPanicHost(t, m, tc.tier)
			closed := false
			defer func() {
				// A failed case may have left the read guard held, and Close
				// then waits on it forever: leave the host to the process.
				if !closed && !t.Failed() {
					h.Close()
				}
			}()
			putOpenIndex(t, h, "k1", "v1")

			m.arm(panicLookup)
			recovered, readErr := func() (r any, err error) {
				defer func() { r = recover() }()
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				_, err = h.SyncRead(ctx, 1, "k1")
				return nil, err
			}()
			if recovered == nil {
				t.Fatalf("SyncRead with a panicking Lookup returned (err %v) instead of panicking in the caller", readErr)
			}

			putOpenIndex(t, h, "k2", "v2")
			readOpenIndex(t, h, "k1", "v1")
			readOpenIndex(t, h, "k2", "v2")
			closed = true
			closeAndCountFailed(t, h, failed, tc.name+" Lookup")
		})
	}
}

// TestStateMachinePanic_SnapshotCaptureDoesNotFailShard pins a panic in the
// snapshot capture (PrepareSnapshot on the concurrent and on-disk tiers, Sync
// on the on-disk tier) during a requested snapshot: the requester gets a
// *SnapshotError wrapping a *SnapshotSavePanicError, which does not match
// ErrShardFailed; the shard is not failed, still commits, and the next
// snapshot request succeeds. The engine resolves the requester with a
// *SnapshotError; the host maps it to its public *SnapshotFailedError
// (host.go, hostEngineCallback's save error mapping), so the caller's
// errors.As finds that and, inside it, the *SnapshotSavePanicError.
func TestStateMachinePanic_SnapshotCaptureDoesNotFailShard(t *testing.T) {
	for _, tc := range []struct {
		name string
		tier panicTier
		kind panicKind
	}{
		{name: "concurrent PrepareSnapshot", tier: tierConcurrent, kind: panicPrepare},
		{name: "on-disk PrepareSnapshot", tier: tierOnDisk, kind: panicPrepare},
		{name: "on-disk Sync", tier: tierOnDisk, kind: panicSync},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &panicDiskSM{openIndexDiskSM: newOpenIndexDiskSM(0, nil)}
			h, failed := startPanicHost(t, m, tc.tier)
			closed := false
			defer func() {
				if !closed {
					h.Close()
				}
			}()
			putOpenIndex(t, h, "k1", "v1")

			m.arm(tc.kind)
			_, snapErr := requestPanicSnapshot(t, h)
			var sfe *SnapshotFailedError
			if !errors.As(snapErr, &sfe) || sfe.Recovery {
				t.Fatalf("SyncRequestSnapshot = %v (%T), want a save *SnapshotFailedError", snapErr, snapErr)
			}
			var spe *SnapshotSavePanicError
			if !errors.As(sfe, &spe) || spe.Value == nil || len(spe.Stack) == 0 {
				t.Fatalf("SyncRequestSnapshot = %v, want a *SnapshotSavePanicError with value and stack inside the save error", snapErr)
			}
			if errors.Is(snapErr, ErrShardFailed) {
				t.Fatalf("SyncRequestSnapshot = %v matches ErrShardFailed; a capture panic only read the state", snapErr)
			}

			k2Index := putOpenIndex(t, h, "k2", "v2")
			readOpenIndex(t, h, "k2", "v2")
			index, err := requestPanicSnapshot(t, h)
			if err != nil {
				t.Fatalf("SyncRequestSnapshot after the panicked one: %v", err)
			}
			if index < k2Index {
				t.Fatalf("SyncRequestSnapshot after the panicked one = index %d, want at least %d (the entry of k2): no snapshot was made", index, k2Index)
			}
			putOpenIndex(t, h, "k3", "v3")
			closed = true
			closeAndCountFailed(t, h, failed, tc.name)
		})
	}
}
