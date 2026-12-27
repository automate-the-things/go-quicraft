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

// The tests below pin how a panic in user code OUTSIDE Update is contained
// (docs/state-machines/engineering.md, "Propagation"): such code only reads
// the state machine, so the panic must not fail the shard.

// panicKind names the user callback a panicSwitch makes panic.
type panicKind int32

const (
	panicNone panicKind = iota
	panicLookup
	panicPrepare
	panicSync
	panicSave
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
// PrepareSnapshot, Sync and SaveSnapshot.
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

func (m *panicDiskSM) SaveSnapshot(ctx context.Context, snapCtx interface{}, w io.Writer, stopper <-chan struct{}) error {
	m.fire(panicSave)
	return m.openIndexDiskSM.SaveSnapshot(ctx, snapCtx, w, stopper)
}

var _ sm.DiskStateMachine = (*panicDiskSM)(nil)

// panicRegularSM is the same store as a regular state machine: Apply takes
// the adapter's read guard exclusively, so a guard a panicking Lookup left
// held stops every later apply.
type panicRegularSM struct{ d *panicDiskSM }

func (m panicRegularSM) Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error {
	return m.d.Update(ctx, entries, results)
}

func (m panicRegularSM) Lookup(ctx context.Context, query interface{}) (interface{}, error) {
	return m.d.Lookup(ctx, query)
}

func (m panicRegularSM) SaveSnapshot(ctx context.Context, w io.Writer, stopper <-chan struct{}) error {
	m.d.fire(panicPrepare)
	snapCtx, err := m.d.openIndexDiskSM.PrepareSnapshot()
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

// panicTier names the tier a panic test runs its store on.
type panicTier string

const (
	tierDisk       panicTier = "on-disk"
	tierConcurrent panicTier = "concurrent"
	tierRegular    panicTier = "regular"
)

// panicCloseBound bounds Host.Close in these tests: a read guard that a panic
// left held makes Close wait for it forever.
const panicCloseBound = 30 * time.Second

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
	// Close may be called twice: closeAndCountFailed closes the host itself,
	// and this closes one that a failed step left running.
	t.Cleanup(func() { closePanicHostWithin(t, h, "cleanup") })
	create := func(uint64, uint64) interface{} {
		switch tier {
		case tierConcurrent:
			return panicConcurrentSM{d: m}
		case tierRegular:
			return panicRegularSM{d: m}
		}
		return m
	}
	if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, create, testShardConfig(1, 1)); err != nil {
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
// fails the test if OnShardFailed fired.
func closeAndCountFailed(t *testing.T, h *Host, failed *atomic.Int32, what string) {
	t.Helper()
	closePanicHostWithin(t, h, "after a panic in "+what)
	if n := failed.Load(); n != 0 {
		t.Fatalf("OnShardFailed fired %d times after a panic in %s, want 0", n, what)
	}
}

// closePanicHostWithin closes h and fails the test if Close does not return
// within panicCloseBound, which is how a read guard left held shows on a tier
// whose applies share it with reads.
func closePanicHostWithin(t *testing.T, h *Host, what string) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.Close()
	}()
	select {
	case <-done:
	case <-time.After(panicCloseBound):
		t.Fatalf("Host.Close (%s) did not return within %v: the state machine's read guard is still held", what, panicCloseBound)
	}
}

// TestStateMachinePanic_LookupDoesNotFailShard pins a panic in Lookup during
// SyncRead. Lookup runs on the caller's goroutine, not the apply worker, and
// nothing between SyncRead and the user's Lookup recovers it: the panic
// reaches the SyncRead caller. The read guard Lookup holds is released as the
// panic unwinds, so the shard is not failed: a proposal and a normal read on
// it succeed afterwards. It runs on the on-disk tier, where applies and reads
// share the guard, so a guard left held shows only as a Close that does not
// return, and on the regular tier, where Apply needs the guard exclusively and
// the proposal after the panic would not apply.
func TestStateMachinePanic_LookupDoesNotFailShard(t *testing.T) {
	for _, tier := range []panicTier{tierDisk, tierRegular} {
		t.Run(string(tier), func(t *testing.T) {
			m := &panicDiskSM{openIndexDiskSM: newOpenIndexDiskSM(0, nil)}
			h, failed := startPanicHost(t, m, tier)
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

			// On the regular tier the apply needs the read guard exclusively,
			// so a guard the panic left held stops this proposal.
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_, err := h.SyncPropose(ctx, 1, []byte("k2=v2"))
			cancel()
			if err != nil {
				t.Fatalf("SyncPropose after the panicking Lookup: %v; the state machine's read guard is still held", err)
			}
			readOpenIndex(t, h, "k1", "v1")
			readOpenIndex(t, h, "k2", "v2")
			closeAndCountFailed(t, h, failed, "Lookup")
		})
	}
}

// TestStateMachinePanic_SnapshotCaptureDoesNotFailShard pins a panic in the
// snapshot save (PrepareSnapshot on the concurrent and on-disk tiers, Sync on
// the on-disk tier, SaveSnapshot itself on every tier) during a requested
// snapshot: the requester gets a save *SnapshotFailedError wrapping a
// *SnapshotSavePanicError, which does not match ErrShardFailed; the shard is
// not failed, still commits, and the next snapshot request succeeds. (The
// host maps the engine's internal snapshot error to the public
// *SnapshotFailedError in hostEngineCallback's save error mapping.)
func TestStateMachinePanic_SnapshotCaptureDoesNotFailShard(t *testing.T) {
	for _, tc := range []struct {
		name string
		tier panicTier
		kind panicKind
	}{
		{name: "concurrent PrepareSnapshot", tier: tierConcurrent, kind: panicPrepare},
		{name: "on-disk PrepareSnapshot", tier: tierDisk, kind: panicPrepare},
		{name: "on-disk Sync", tier: tierDisk, kind: panicSync},
		{name: "regular SaveSnapshot", tier: tierRegular, kind: panicSave},
		{name: "concurrent SaveSnapshot", tier: tierConcurrent, kind: panicSave},
		{name: "on-disk SaveSnapshot", tier: tierDisk, kind: panicSave},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &panicDiskSM{openIndexDiskSM: newOpenIndexDiskSM(0, nil)}
			h, failed := startPanicHost(t, m, tc.tier)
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

			putOpenIndex(t, h, "k2", "v2")
			readOpenIndex(t, h, "k2", "v2")
			if _, err := requestPanicSnapshot(t, h); err != nil {
				t.Fatalf("SyncRequestSnapshot after the panicked one: %v", err)
			}
			putOpenIndex(t, h, "k3", "v3")
			closeAndCountFailed(t, h, failed, tc.name)
		})
	}
}
