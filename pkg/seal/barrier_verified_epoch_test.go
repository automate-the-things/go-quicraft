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

package seal

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-enclave"
)

// verifiedEpochRecorder wires a StatePersister and a VerifiedEpochHook that
// record what each one is handed.
type verifiedEpochRecorder struct {
	persisted   []uint64
	verified    []uint64
	failPersist bool
	hookErr     error
}

func (r *verifiedEpochRecorder) config() BarrierConfig {
	cfg := DefaultBarrierConfig(1)
	cfg.StatePersister = func(s *SealedRootKey) error {
		if r.failPersist {
			return errors.New("disk full")
		}
		r.persisted = append(r.persisted, s.Epoch)
		return nil
	}
	cfg.VerifiedEpochHook = func(epoch uint64) error {
		r.verified = append(r.verified, epoch)
		return r.hookErr
	}
	return cfg
}

// sealedBlobForVerifiedEpochTest initializes a barrier, seals it and returns
// its genuine sealed state at epoch 1.
func sealedBlobForVerifiedEpochTest(t *testing.T, s SealingStrategy) *SealedRootKey {
	t.Helper()
	b := MustNewBarrier(DefaultBarrierConfig(1))
	if err := b.Initialize(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal failed: %v", err)
	}
	blob := b.SealedRootKeyData()
	if blob == nil || blob.Epoch != 1 {
		t.Fatalf("sealed blob = %+v, want epoch 1", blob)
	}
	return blob
}

// TestBarrier_VerifiedEpochHook_UnverifiedEpochNeverReported loads a blob
// whose Epoch an attacker raised. The failed Unseal still writes the backoff
// through the StatePersister with that unverified epoch, which is why the
// persister cannot be the floor's source; the hook must see nothing, neither
// on the wrong credential nor on the right one that the StateMAC then refuses.
func TestBarrier_VerifiedEpochHook_UnverifiedEpochNeverReported(t *testing.T) {
	s := testStrategy(t)
	defer s.Close()
	blob := sealedBlobForVerifiedEpochTest(t, s)

	const forged = 1000
	blob.Epoch = forged
	blob.KnownEpochs = append(blob.KnownEpochs, forged)

	rec := &verifiedEpochRecorder{}
	b := MustNewBarrier(rec.config())
	if err := b.SetSealedRootKey(blob); err != nil {
		t.Fatalf("SetSealedRootKey(forged epoch) failed: %v", err)
	}

	wrong, err := newTestStrategy([]byte("wrong"))
	if err != nil {
		t.Fatalf("newTestStrategy failed: %v", err)
	}
	defer wrong.Close()
	if err := b.Unseal(context.Background(), wrong, Credentials{}); err == nil {
		t.Fatal("Unseal with the wrong credential succeeded")
	}
	if !slices.Equal(rec.persisted, []uint64{forged}) {
		t.Fatalf("persisted epochs = %v, want the backoff write [%d]", rec.persisted, forged)
	}

	if err := b.Unseal(context.Background(), s, Credentials{}); !errors.Is(err, ErrSealedStateUnauthenticated) {
		t.Fatalf("Unseal of the forged blob = %v, want ErrSealedStateUnauthenticated", err)
	}
	if len(rec.verified) != 0 {
		t.Fatalf("VerifiedEpochHook saw %v, want nothing: no root key verified epoch %d",
			rec.verified, uint64(forged))
	}
}

// TestBarrier_VerifiedEpochHook_ReportsFinishedRotationsOnly verifies the hook
// sees each epoch a finished rotation installs, once and in order, and nothing
// from any other operation: not from Initialize, a rotation whose state the
// persister refused, PurgeEpochsBefore, SetSealedRootKey (live or sealed), an
// Unseal of the same barrier, or a restart's Unseal, which rotates by itself.
func TestBarrier_VerifiedEpochHook_ReportsFinishedRotationsOnly(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	defer s.Close()

	rec := &verifiedEpochRecorder{}
	b := MustNewBarrier(rec.config())
	expect := func(b *Barrier, rec *verifiedEpochRecorder, step string, epoch uint64, want ...uint64) {
		t.Helper()
		if got := b.CurrentEpoch(); got != epoch {
			t.Fatalf("epoch after %s = %d, want %d", step, got, epoch)
		}
		if !slices.Equal(rec.verified, want) {
			t.Fatalf("VerifiedEpochHook saw %v after %s, want %v", rec.verified, step, want)
		}
	}
	if err := b.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}
	expect(b, rec, "Initialize", 1)

	rec.failPersist = true
	var persistErr *StatePersistError
	if _, err := b.Rotate(ctx); !errors.As(err, &persistErr) {
		t.Fatalf("Rotate with a failing persister = %v, want a *StatePersistError", err)
	}
	expect(b, rec, "a refused rotation", 1)
	rec.failPersist = false

	for want := uint64(2); want <= 3; want++ {
		if got, err := b.Rotate(ctx); err != nil || got != want {
			t.Fatalf("Rotate = (%d, %v), want (%d, nil)", got, err, want)
		}
	}
	expect(b, rec, "two rotations", 3, 2, 3)
	for _, e := range rec.verified {
		if !slices.Contains(rec.persisted, e) {
			t.Fatalf("reported epoch %d was never persisted (persisted %v)", e, rec.persisted)
		}
	}

	writes := len(rec.persisted)
	if _, err := b.PurgeEpochsBefore(ctx, 3); err != nil {
		t.Fatalf("PurgeEpochsBefore failed: %v", err)
	}
	if len(rec.persisted) == writes {
		t.Fatal("PurgeEpochsBefore purged nothing; the case would not be exercised")
	}
	expect(b, rec, "PurgeEpochsBefore", 3, 2, 3)

	if err := b.SetSealedRootKey(b.SealedRootKeyData()); err != nil {
		t.Fatalf("SetSealedRootKey on an unsealed barrier failed: %v", err)
	}
	expect(b, rec, "a live reload", 3, 2, 3)

	// A restart does not know the loaded epoch's spent budget, so its Unseal
	// rotates to epoch 4 by itself.
	restartRec := &verifiedEpochRecorder{}
	restarted := MustNewBarrier(restartRec.config())
	if err := restarted.SetSealedRootKey(b.SealedRootKeyData()); err != nil {
		t.Fatalf("SetSealedRootKey on restart failed: %v", err)
	}
	expect(restarted, restartRec, "SetSealedRootKey on a fresh barrier", 3)
	if err := restarted.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal on restart failed: %v", err)
	}
	expect(restarted, restartRec, "an Unseal that rotates", 4)
	if got, err := restarted.Rotate(ctx); err != nil || got != 5 {
		t.Fatalf("Rotate after restart = (%d, %v), want (5, nil)", got, err)
	}
	expect(restarted, restartRec, "a rotation after a restart", 5, 5)
}

// TestBarrier_VerifiedEpochHook_ReportsHostStartedRotation rotates the way the
// host does when the invocation threshold is reached: through the interface
// methods ShouldRotateKey and Rotate, without the embedder's own call. The
// config's hook sees the new epoch once.
func TestBarrier_VerifiedEpochHook_ReportsHostStartedRotation(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	defer s.Close()

	rec := &verifiedEpochRecorder{}
	cfg := rec.config()
	cfg.InvocationLimit = 100
	b := MustNewBarrier(cfg)
	if err := b.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}
	var host interface {
		ShouldRotateKey() bool
		Rotate(ctx context.Context) (uint64, error)
	} = b
	for i := 0; !host.ShouldRotateKey(); i++ {
		if i == 100 {
			t.Fatal("the invocation threshold was not reached within the limit")
		}
		if _, err := b.Encrypt(nil, []byte("x")); err != nil {
			t.Fatalf("Encrypt %d: %v", i, err)
		}
	}
	if len(rec.verified) != 0 {
		t.Fatalf("VerifiedEpochHook saw %v before any rotation, want nothing", rec.verified)
	}
	if _, err := host.Rotate(ctx); err != nil {
		t.Fatalf("Rotate at the threshold: %v", err)
	}
	if !slices.Equal(rec.verified, []uint64{2}) || host.ShouldRotateKey() {
		t.Fatalf("VerifiedEpochHook saw %v (rotation still due: %v), want [2] and none due",
			rec.verified, host.ShouldRotateKey())
	}
}

// TestBarrier_VerifiedEpochHook_ErrorComesBackWithTheNewEpoch verifies that a
// hook error does not undo the rotation: Rotate returns the new epoch with an
// error matching the hook's, the new epoch is active, persisted and usable, and
// the next rotation carries on from it.
func TestBarrier_VerifiedEpochHook_ErrorComesBackWithTheNewEpoch(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	defer s.Close()

	errRecord := errors.New("epoch record is not writable")
	rec := &verifiedEpochRecorder{hookErr: errRecord}
	b := MustNewBarrier(rec.config())
	if err := b.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}
	got, err := b.Rotate(ctx)
	if got != 2 || !errors.Is(err, errRecord) {
		t.Fatalf("Rotate with a failing hook = (%d, %v), want epoch 2 with the hook's error", got, err)
	}
	if cur := b.CurrentEpoch(); cur != 2 {
		t.Fatalf("epoch after a failing hook = %d, want the rotation to stand at 2", cur)
	}
	if !slices.Equal(rec.persisted, []uint64{2}) {
		t.Fatalf("persisted epochs = %v, want [2]", rec.persisted)
	}
	ct, err := b.Encrypt(nil, []byte("under epoch 2"))
	if err != nil {
		t.Fatalf("Encrypt after a failing hook: %v", err)
	}
	if pt, err := b.Decrypt(nil, ct); err != nil || string(pt) != "under epoch 2" {
		t.Fatalf("Decrypt after a failing hook = %q, %v", pt, err)
	}

	rec.hookErr = nil
	if got, err := b.Rotate(ctx); err != nil || got != 3 {
		t.Fatalf("Rotate after the hook recovered = (%d, %v), want (3, nil)", got, err)
	}
	if !slices.Equal(rec.verified, []uint64{2, 3}) {
		t.Fatalf("VerifiedEpochHook saw %v, want [2 3]", rec.verified)
	}
}

// TestBarrier_VerifiedEpochHook_PanicReleasesTheLock verifies that a hook that
// panics leaves the barrier's lock free and the rotation in place.
func TestBarrier_VerifiedEpochHook_PanicReleasesTheLock(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	defer s.Close()

	cfg := (&verifiedEpochRecorder{}).config()
	cfg.VerifiedEpochHook = func(uint64) error { panic("hook panic") }
	b := MustNewBarrier(cfg)
	if err := b.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Error("Rotate swallowed the hook's panic")
			}
		}()
		_, _ = b.Rotate(ctx)
	}()
	if !b.mu.TryLock() {
		t.Fatal("the barrier's lock is still held after the hook panicked")
	}
	b.mu.Unlock()
	if got := b.CurrentEpoch(); got != 2 {
		t.Fatalf("epoch after the hook panicked = %d, want 2", got)
	}
}

// recoverFrom runs f and returns the value it panicked with, nil for none.
func recoverFrom(f func()) (value any) {
	defer func() { value = recover() }()
	f()
	return nil
}

// trackerPanics arms a barrier with a tracker that panics when a rotation
// resets it, by the value it panics with.
var trackerPanics = map[string]func(*Barrier){
	"counter reset": func(b *Barrier) { b.invocations = panickingCounter{b.invocations} },
	"tracker clear": func(b *Barrier) { b.nonceTracker = panickingTracker{b.nonceTracker} },
}

// TestBarrier_VerifiedEpochHook_TrackerPanicReportsTheEpoch pins that a
// rotation whose epoch is committed reports it once, under the write lock, also
// when a caller's tracker panics afterwards, and that the caller gets the
// tracker's panic whatever the hook does.
func TestBarrier_VerifiedEpochHook_TrackerPanicReportsTheEpoch(t *testing.T) {
	for want, arm := range trackerPanics {
		for outcome, finish := range map[string]func() error{
			"hook returns nil": func() error { return nil },
			"hook fails":       func() error { return errors.New("epoch record is not writable") },
			"hook panics":      func() error { panic("hook panic") },
		} {
			t.Run(want+"/"+outcome, func(t *testing.T) {
				ctx := context.Background()
				s := testStrategy(t)
				defer s.Close()

				probe := &lockProbe{}
				cfg := (&verifiedEpochRecorder{}).config()
				cfg.VerifiedEpochHook = func(epoch uint64) error {
					_ = probe.hook(epoch)
					return finish()
				}
				b := MustNewBarrier(cfg)
				probe.b = b
				if err := b.Initialize(ctx, s, Credentials{}); err != nil {
					t.Fatalf("Initialize failed: %v", err)
				}
				arm(b)

				if got := recoverFrom(func() { _, _ = b.Rotate(ctx) }); got != want {
					t.Errorf("Rotate panicked with %v, want the tracker's %q", got, want)
				}
				if !slices.Equal(probe.verified, []uint64{2}) {
					t.Errorf("VerifiedEpochHook saw %v, want [2]", probe.verified)
				}
				if len(probe.unlocked) != 0 {
					t.Errorf("VerifiedEpochHook ran without the write lock for %v", probe.unlocked)
				}
				if !b.mu.TryLock() {
					t.Fatal("the barrier's lock is still held after the tracker panicked")
				}
				b.mu.Unlock()
				if got := b.CurrentEpoch(); got != 2 {
					t.Fatalf("epoch after the tracker panicked = %d, want 2", got)
				}
			})
		}
	}
}

// TestBarrier_VerifiedEpochHook_PanicBeforeTheCommitReportsNothing pins that a
// rotation that panics before its epoch is committed calls no hook.
func TestBarrier_VerifiedEpochHook_PanicBeforeTheCommitReportsNothing(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	defer s.Close()

	rec := &verifiedEpochRecorder{}
	cfg := rec.config()
	cfg.StatePersister = func(*SealedRootKey) error { panic("persister panic") }
	b := MustNewBarrier(cfg)
	if err := b.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}
	if got := recoverFrom(func() { _, _ = b.Rotate(ctx) }); got != "persister panic" {
		t.Fatalf("Rotate panicked with %v, want the persister's panic", got)
	}
	if got := b.CurrentEpoch(); got != 1 || len(rec.verified) != 0 {
		t.Fatalf("epoch = %d, VerifiedEpochHook saw %v; want epoch 1 and nothing reported", got, rec.verified)
	}
	if !b.mu.TryLock() {
		t.Fatal("the barrier's lock is still held after the persister panicked")
	}
	b.mu.Unlock()
}

// TestBarrier_VerifiedEpochHook_UnsealTrackerPanicReportsNothing pins that the
// rotation Unseal makes at a restart stays unreported when a tracker panics
// after its commit.
func TestBarrier_VerifiedEpochHook_UnsealTrackerPanicReportsNothing(t *testing.T) {
	for want, arm := range trackerPanics {
		t.Run(want, func(t *testing.T) {
			s := testStrategy(t)
			defer s.Close()
			blob := sealedBlobForVerifiedEpochTest(t, s)

			rec := &verifiedEpochRecorder{}
			b := MustNewBarrier(rec.config())
			if err := b.SetSealedRootKey(blob); err != nil {
				t.Fatalf("SetSealedRootKey failed: %v", err)
			}
			arm(b)
			got := recoverFrom(func() { _ = b.Unseal(context.Background(), s, Credentials{}) })
			if got != want {
				t.Fatalf("Unseal panicked with %v, want the tracker's %q", got, want)
			}
			if epoch := b.CurrentEpoch(); epoch != blob.Epoch+1 || len(rec.verified) != 0 {
				t.Fatalf("epoch = %d, VerifiedEpochHook saw %v; want epoch %d and nothing reported",
					epoch, rec.verified, blob.Epoch+1)
			}
		})
	}
}

// verifiedEpochCountingOffConfig is rec.config with invocation counting off,
// so a successful Unseal keeps the loaded epoch instead of rotating off it.
func verifiedEpochCountingOffConfig(rec *verifiedEpochRecorder) BarrierConfig {
	cfg := rec.config()
	cfg.InvocationLimit = -1
	return cfg
}

// TestBarrier_VerifiedEpochHook_UnsealReportsNothing pins the exact hook
// sequence of a software-mode barrier whose Unseal keeps the loaded epoch: no
// Unseal reports anything, before or after a rotation, and the one Rotate
// reports its new epoch.
func TestBarrier_VerifiedEpochHook_UnsealReportsNothing(t *testing.T) {
	s := testStrategy(t)
	defer s.Close()
	blob := sealedBlobForVerifiedEpochTest(t, s)

	rec := &verifiedEpochRecorder{}
	b := MustNewBarrier(verifiedEpochCountingOffConfig(rec))
	if err := b.SetSealedRootKey(blob); err != nil {
		t.Fatalf("SetSealedRootKey failed: %v", err)
	}
	if len(rec.verified) != 0 {
		t.Fatalf("verified before Unseal = %v, want nothing", rec.verified)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal failed: %v", err)
	}
	if got := b.CurrentEpoch(); got != 1 {
		t.Fatalf("CurrentEpoch after Unseal = %d, want the loaded epoch 1", got)
	}
	if len(rec.verified) != 0 {
		t.Fatalf("verified after first Unseal = %v, want nothing", rec.verified)
	}

	if err := b.Seal(); err != nil {
		t.Fatalf("Seal failed: %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("second Unseal failed: %v", err)
	}
	if len(rec.verified) != 0 {
		t.Fatalf("verified after a Seal/Unseal cycle = %v, want nothing", rec.verified)
	}

	newEpoch, err := b.Rotate(context.Background())
	if err != nil {
		t.Fatalf("Rotate failed: %v", err)
	}
	if newEpoch != 2 || !slices.Equal(rec.verified, []uint64{2}) {
		t.Fatalf("Rotate = %d, verified = %v; want 2 and [2]", newEpoch, rec.verified)
	}

	if err := b.Seal(); err != nil {
		t.Fatalf("Seal failed: %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("third Unseal failed: %v", err)
	}
	if !slices.Equal(rec.verified, []uint64{2}) {
		t.Fatalf("verified after the last Seal/Unseal cycle = %v, want [2]", rec.verified)
	}
}

// TestBarrier_VerifiedEpochHook_DelegatedUnsealReportsNothing covers the
// delegated (hardware-encryptor) return path: it never rotates, so neither its
// Unseal, a Seal/Unseal cycle nor the refusal of an edited blob reports
// anything.
func TestBarrier_VerifiedEpochHook_DelegatedUnsealReportsNothing(t *testing.T) {
	newHW := func() *hwStrategy { return &hwStrategy{hwEnc: &mockHWEncryptor{prefix: []byte("HW:")}} }
	blob := sealedBlobForVerifiedEpochTest(t, newHW())

	forged := cloneSealedRootKey(blob)
	forged.Epoch = 1000
	forged.KnownEpochs = append(forged.KnownEpochs, 1000)
	rec := &verifiedEpochRecorder{}
	b := MustNewBarrier(rec.config())
	if err := b.SetSealedRootKey(forged); err != nil {
		t.Fatalf("SetSealedRootKey(forged) failed: %v", err)
	}
	if err := b.Unseal(context.Background(), newHW(), Credentials{}); !errors.Is(err, ErrSealedStateUnauthenticated) {
		t.Fatalf("delegated Unseal of the forged blob = %v, want ErrSealedStateUnauthenticated", err)
	}
	if len(rec.verified) != 0 {
		t.Fatalf("verified after a refused delegated Unseal = %v, want nothing", rec.verified)
	}

	rec = &verifiedEpochRecorder{}
	b = MustNewBarrier(rec.config())
	if err := b.SetSealedRootKey(blob); err != nil {
		t.Fatalf("SetSealedRootKey failed: %v", err)
	}
	if err := b.Unseal(context.Background(), newHW(), Credentials{}); err != nil {
		t.Fatalf("delegated Unseal failed: %v", err)
	}
	if len(rec.verified) != 0 {
		t.Fatalf("verified after delegated Unseal = %v, want nothing", rec.verified)
	}
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal failed: %v", err)
	}
	if err := b.Unseal(context.Background(), newHW(), Credentials{}); err != nil {
		t.Fatalf("second delegated Unseal failed: %v", err)
	}
	if len(rec.verified) != 0 {
		t.Fatalf("verified after a delegated Seal/Unseal cycle = %v, want nothing", rec.verified)
	}
}

// TestBarrier_VerifiedEpochHook_NoneStrategyReportsNothing covers the
// no-encryption return path: it holds no root key, so no epoch is ever
// verified and the hook is never called, across Initialize and Unseal.
func TestBarrier_VerifiedEpochHook_NoneStrategyReportsNothing(t *testing.T) {
	rec := &verifiedEpochRecorder{}
	b := MustNewBarrier(rec.config())
	if err := b.Initialize(context.Background(), NewNoneStrategy(), Credentials{}); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal failed: %v", err)
	}
	if err := b.Unseal(context.Background(), NewNoneStrategy(), Credentials{}); err != nil {
		t.Fatalf("Unseal failed: %v", err)
	}
	if got := b.CurrentEpoch(); got != 1 {
		t.Fatalf("CurrentEpoch = %d, want 1", got)
	}
	if len(rec.verified) != 0 {
		t.Fatalf("VerifiedEpochHook saw %v in no-encryption mode, want nothing", rec.verified)
	}
}

// lockProbe is a VerifiedEpochHook that records each epoch it is handed and,
// separately, each epoch it was handed while b.mu was free.
type lockProbe struct {
	b        *Barrier
	verified []uint64
	unlocked []uint64
}

func (p *lockProbe) hook(epoch uint64) error {
	p.verified = append(p.verified, epoch)
	if p.b.mu.TryRLock() {
		p.b.mu.RUnlock()
		p.unlocked = append(p.unlocked, epoch)
	}
	return nil
}

// TestBarrier_VerifiedEpochHook_DeliveredUnderWriteLock verifies that the hook
// runs while the barrier's write lock is held (#1679): delivered after unlock,
// concurrent rotations could hand the embedder's floor writer their epochs out
// of order. Single goroutine, so a TryRLock that succeeds inside the hook can
// only mean the lock is free.
func TestBarrier_VerifiedEpochHook_DeliveredUnderWriteLock(t *testing.T) {
	s := testStrategy(t)
	defer s.Close()
	probe := &lockProbe{}
	cfg := (&verifiedEpochRecorder{}).config()
	cfg.VerifiedEpochHook = probe.hook
	probe.b = MustNewBarrier(cfg)
	if err := probe.b.Initialize(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}
	if _, err := probe.b.Rotate(context.Background()); err != nil {
		t.Fatalf("Rotate failed: %v", err)
	}
	if !slices.Equal(probe.verified, []uint64{2}) {
		t.Fatalf("VerifiedEpochHook saw %v, want [2]", probe.verified)
	}
	if len(probe.unlocked) != 0 {
		t.Fatalf("VerifiedEpochHook ran without the write lock held for epochs %v", probe.unlocked)
	}
}

// TestBarrier_SetSealedRootKey_UnsealedRefusesUnauthenticatedReload verifies
// that an unsealed barrier refuses a live reload whose StateMAC the active root
// key does not authenticate, keeps its epoch, and so cannot rotate to and
// report an epoch derived from it; an authentic reload is still adopted.
func TestBarrier_SetSealedRootKey_UnsealedRefusesUnauthenticatedReload(t *testing.T) {
	s := testStrategy(t)
	defer s.Close()
	blob := sealedBlobForVerifiedEpochTest(t, s)

	rec := &verifiedEpochRecorder{}
	b := MustNewBarrier(verifiedEpochCountingOffConfig(rec))
	if err := b.SetSealedRootKey(blob); err != nil {
		t.Fatalf("SetSealedRootKey failed: %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal failed: %v", err)
	}

	before := b.SealedRootKeyData()
	refused := func(name string, blob *SealedRootKey) {
		t.Helper()
		err := b.SetSealedRootKey(blob)
		if !errors.Is(err, ErrLiveReloadKeyChange) || !errors.Is(err, ErrSealedStateUnauthenticated) {
			t.Fatalf("SetSealedRootKey(%s) on an unsealed barrier = %v, want ErrLiveReloadKeyChange "+
				"wrapping ErrSealedStateUnauthenticated", name, err)
		}
		if got := b.CurrentEpoch(); got != 1 {
			t.Fatalf("CurrentEpoch after the refused %s = %d, want 1", name, got)
		}
		if got := b.SealedRootKeyData(); !reflect.DeepEqual(got, before) {
			t.Fatalf("the refused %s changed the retained blob: %+v, want %+v", name, got, before)
		}
		if b.IsSuperseded() {
			t.Fatalf("the refused %s superseded the barrier", name)
		}
	}
	forged := cloneSealedRootKey(blob)
	forged.Epoch = 1000
	forged.KnownEpochs = append(forged.KnownEpochs, 1000)
	forged.LoadGeneration = before.LoadGeneration + 1
	refused("forged blob", forged)
	stripped := cloneSealedRootKey(blob)
	stripped.StateMAC = nil
	refused("blob without a MAC", stripped)

	newEpoch, err := b.Rotate(context.Background())
	if err != nil {
		t.Fatalf("Rotate failed: %v", err)
	}
	if newEpoch != 2 || !slices.Equal(rec.verified, []uint64{2}) {
		t.Fatalf("Rotate = %d, verified = %v; want 2 and [2]", newEpoch, rec.verified)
	}

	// The authentic state just rotated to is still accepted live.
	if err := b.SetSealedRootKey(b.SealedRootKeyData()); err != nil {
		t.Fatalf("SetSealedRootKey(authentic) on an unsealed barrier failed: %v", err)
	}
}

// TestBarrier_SetSealedRootKey_LiveReloadRaisesFloor covers #1702: a live
// reload the root key authenticates raises the rollback floor by itself. The
// reloaded blob is a valid same-root, same-generation blob with a HIGHER epoch
// than any the barrier rotated to, so no Unseal or Rotate has raised the floor
// that far; a lower authentic blob must then be refused, and the reload itself
// delivers nothing to VerifiedEpochHook.
func TestBarrier_SetSealedRootKey_LiveReloadRaisesFloor(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	defer s.Close()

	rec := &verifiedEpochRecorder{}
	b := MustNewBarrier(verifiedEpochCountingOffConfig(rec))
	if err := b.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}
	if _, err := b.Rotate(ctx); err != nil {
		t.Fatalf("Rotate failed: %v", err)
	}
	lower := cloneSealedRootKey(b.SealedRootKeyData())
	if lower.Epoch != 2 {
		t.Fatalf("epoch after one rotation = %d, want 2", lower.Epoch)
	}

	rootKey, err := b.RootKey(ctx)
	if err != nil {
		t.Fatalf("RootKey failed: %v", err)
	}
	const higherEpoch = 5
	higher := cloneSealedRootKey(lower)
	higher.Epoch = higherEpoch
	higher.KnownEpochs = append(slices.Clone(lower.KnownEpochs), higherEpoch)
	higher.StateMAC = nil
	if err := StampSealedStateMACWithRootKey(rootKey, b.config.DeploymentID, higher); err != nil {
		t.Fatalf("StampSealedStateMACWithRootKey failed: %v", err)
	}

	// Live: the authentic higher epoch is refused, because the barrier would
	// keep encrypting under epoch 2's key while labelling records epoch 5.
	before := slices.Clone(rec.verified)
	if err := b.SetSealedRootKey(cloneSealedRootKey(higher)); !errors.Is(err, ErrLiveReloadKeyChange) {
		t.Fatalf("SetSealedRootKey(higher authentic) on an unsealed barrier = %v, want ErrLiveReloadKeyChange", err)
	}
	if got := b.CurrentEpoch(); got != lower.Epoch {
		t.Fatalf("epoch after a refused live reload = %d, want %d", got, lower.Epoch)
	}
	if !slices.Equal(rec.verified, before) {
		t.Fatalf("VerifiedEpochHook saw %v after a refused live reload, want it unchanged at %v", rec.verified, before)
	}
	underLower, err := b.Encrypt(nil, []byte("written under epoch 2"))
	if err != nil {
		t.Fatalf("Encrypt after the refused live reload failed: %v", err)
	}
	if got, err := b.Decrypt(nil, underLower); err != nil || string(got) != "written under epoch 2" {
		t.Fatalf("Decrypt after the refused live reload = %q, %v", got, err)
	}

	// Through Seal and Unseal the same blob is verified, its keys derived and
	// its epoch becomes the floor.
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal failed: %v", err)
	}
	if err := b.SetSealedRootKey(cloneSealedRootKey(higher)); err != nil {
		t.Fatalf("SetSealedRootKey(higher authentic) on a sealed barrier failed: %v", err)
	}
	if err := b.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal of the higher blob failed: %v", err)
	}
	if got := b.CurrentEpoch(); got != higherEpoch {
		t.Fatalf("epoch after Unseal of the higher blob = %d, want %d", got, uint64(higherEpoch))
	}
	if !slices.Equal(rec.verified, before) {
		t.Fatalf("VerifiedEpochHook saw %v after Unseal, want it unchanged at %v", rec.verified, before)
	}
	underHigher, err := b.Encrypt(nil, []byte("written under epoch 5"))
	if err != nil {
		t.Fatalf("Encrypt under the higher epoch failed: %v", err)
	}
	for _, ct := range [][]byte{underLower, underHigher} {
		if _, err := b.Decrypt(nil, ct); err != nil {
			t.Fatalf("Decrypt after Unseal of the higher blob failed: %v", err)
		}
	}
	if err := b.SetSealedRootKey(cloneSealedRootKey(lower)); !errors.Is(err, ErrSealedEpochRollback) {
		t.Fatalf("SetSealedRootKey(lower authentic) after a verified higher epoch = %v, want ErrSealedEpochRollback", err)
	}

	// A restart reads both records back.
	restarted := MustNewBarrier(verifiedEpochCountingOffConfig(&verifiedEpochRecorder{}))
	if err := restarted.SetSealedRootKey(cloneSealedRootKey(b.SealedRootKeyData())); err != nil {
		t.Fatalf("SetSealedRootKey on restart failed: %v", err)
	}
	if err := restarted.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal on restart failed: %v", err)
	}
	for _, ct := range [][]byte{underLower, underHigher} {
		if _, err := restarted.Decrypt(nil, ct); err != nil {
			t.Fatalf("Decrypt after restart failed: %v", err)
		}
	}
}

// TestBarrier_SetSealedRootKey_UnsealedForgedGenerationDoesNotSupersede
// verifies that the live-reload MAC check runs before the load-generation
// fence (#1679): a blob claiming a higher generation without an authentic
// StateMAC is refused and leaves the barrier usable, while an authentic blob
// of a higher generation still supersedes it.
func TestBarrier_SetSealedRootKey_UnsealedForgedGenerationDoesNotSupersede(t *testing.T) {
	s := testStrategy(t)
	defer s.Close()
	blob := sealedBlobForVerifiedEpochTest(t, s)

	b := MustNewBarrier(verifiedEpochCountingOffConfig(&verifiedEpochRecorder{}))
	if err := b.SetSealedRootKey(blob); err != nil {
		t.Fatalf("SetSealedRootKey failed: %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal failed: %v", err)
	}
	current := b.SealedRootKeyData()
	if current.LoadGeneration == 0 {
		t.Fatal("Unseal claimed no load generation; the fence would not be exercised")
	}

	forged := cloneSealedRootKey(current)
	forged.LoadGeneration = current.LoadGeneration + 1
	if err := b.SetSealedRootKey(forged); !errors.Is(err, ErrLiveReloadKeyChange) {
		t.Fatalf("SetSealedRootKey(forged higher generation) = %v, want ErrLiveReloadKeyChange", err)
	}
	if b.IsSuperseded() {
		t.Fatal("an unauthenticated blob superseded the barrier")
	}
	if _, err := b.Encrypt(nil, []byte("still usable")); err != nil {
		t.Fatalf("Encrypt after a refused forged reload failed: %v", err)
	}
	if _, err := b.Rotate(context.Background()); err != nil {
		t.Fatalf("Rotate after a refused forged reload failed: %v", err)
	}

	authentic := cloneSealedRootKey(b.SealedRootKeyData())
	authentic.LoadGeneration++
	b.mu.Lock()
	err := b.restampStateMACFromEnclaveLocked(context.Background(), authentic)
	b.mu.Unlock()
	if err != nil {
		t.Fatalf("restamping the authentic blob failed: %v", err)
	}
	var superseded *SupersededError
	if err := b.SetSealedRootKey(authentic); !errors.As(err, &superseded) {
		t.Fatalf("SetSealedRootKey(authentic higher generation) = %v, want *SupersededError", err)
	}
	if !b.IsSuperseded() {
		t.Fatal("an authentic higher generation did not supersede the barrier")
	}
}

// blockingOpenSealed stands in for a root key whose provider never answers:
// Open waits until its context ends.
type blockingOpenSealed struct {
	enclave.Sealed
}

func (blockingOpenSealed) Open(ctx context.Context) (enclave.ByteAccess, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestBarrier_SetSealedRootKey_LiveReloadOpenIsBounded verifies that the
// root-key open a live reload does under the write lock is bounded (#1679):
// a provider that never answers fails the reload with the deadline error, and
// the barrier keeps its state and stays usable once the original key is back.
func TestBarrier_SetSealedRootKey_LiveReloadOpenIsBounded(t *testing.T) {
	s := testStrategy(t)
	defer s.Close()
	blob := sealedBlobForVerifiedEpochTest(t, s)

	b := MustNewBarrier(verifiedEpochCountingOffConfig(&verifiedEpochRecorder{}))
	if err := b.SetSealedRootKey(blob); err != nil {
		t.Fatalf("SetSealedRootKey failed: %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal failed: %v", err)
	}
	current := b.SealedRootKeyData()

	prev := liveReloadOpenTimeout
	liveReloadOpenTimeout = 20 * time.Millisecond
	defer func() { liveReloadOpenTimeout = prev }()
	root := b.rootKey
	b.rootKey = blockingOpenSealed{Sealed: root}

	done := make(chan error, 1)
	go func() { done <- b.SetSealedRootKey(cloneSealedRootKey(current)) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("SetSealedRootKey with a stalled root key = %v, want context.DeadlineExceeded", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("SetSealedRootKey did not return: the live-reload open is unbounded")
	}
	b.rootKey = root

	if b.IsSealed() || b.IsSuperseded() || b.CurrentEpoch() != current.Epoch {
		t.Fatalf("barrier state changed by a timed-out reload: sealed=%v superseded=%v epoch=%d",
			b.IsSealed(), b.IsSuperseded(), b.CurrentEpoch())
	}
	if _, err := b.Encrypt(nil, []byte("still usable")); err != nil {
		t.Fatalf("Encrypt after a timed-out reload failed: %v", err)
	}
	if err := b.SetSealedRootKey(cloneSealedRootKey(current)); err != nil {
		t.Fatalf("SetSealedRootKey(authentic) after a timed-out reload failed: %v", err)
	}
}

// TestBarrier_SetSealedRootKey_LiveReloadOpenFailureSupersedes verifies that a
// live reload whose root-key open fails still applies the load-generation
// fence (#1679). The open reads only this barrier's own enclave, so its
// failure says nothing about the blob; a higher generation then supersedes
// the barrier, which refuses Encrypt and Rotate, and the error names both the
// lost claim and the open failure.
func TestBarrier_SetSealedRootKey_LiveReloadOpenFailureSupersedes(t *testing.T) {
	s := testStrategy(t)
	defer s.Close()
	blob := sealedBlobForVerifiedEpochTest(t, s)

	b := MustNewBarrier(verifiedEpochCountingOffConfig(&verifiedEpochRecorder{}))
	if err := b.SetSealedRootKey(blob); err != nil {
		t.Fatalf("SetSealedRootKey failed: %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal failed: %v", err)
	}
	current := b.SealedRootKeyData()
	if current.LoadGeneration == 0 {
		t.Fatal("Unseal claimed no load generation; the fence would not be exercised")
	}
	claimed := cloneSealedRootKey(current)
	claimed.LoadGeneration = current.LoadGeneration + 1

	prev := liveReloadOpenTimeout
	liveReloadOpenTimeout = 20 * time.Millisecond
	defer func() { liveReloadOpenTimeout = prev }()
	root := b.rootKey
	b.rootKey = blockingOpenSealed{Sealed: root}

	err := b.SetSealedRootKey(claimed)
	b.rootKey = root
	if !errors.Is(err, ErrBarrierSuperseded) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("SetSealedRootKey(higher generation, open failed) = %v, want ErrBarrierSuperseded and context.DeadlineExceeded", err)
	}
	var superseded *SupersededError
	if !errors.As(err, &superseded) || superseded.Observed != claimed.LoadGeneration ||
		superseded.Claimed != current.LoadGeneration {
		t.Fatalf("SetSealedRootKey error = %v, want *SupersededError{Observed: %d, Claimed: %d}",
			err, claimed.LoadGeneration, current.LoadGeneration)
	}
	if !b.IsSuperseded() {
		t.Fatal("a higher generation did not supersede the barrier when its root key could not be opened")
	}
	if b.CurrentEpoch() != current.Epoch {
		t.Fatalf("CurrentEpoch = %d, want %d: the claimed state must not be adopted", b.CurrentEpoch(), current.Epoch)
	}
	if _, err := b.Encrypt(nil, []byte("refused")); !errors.Is(err, ErrBarrierSuperseded) {
		t.Fatalf("Encrypt on a superseded barrier = %v, want ErrBarrierSuperseded", err)
	}
	if _, err := b.Rotate(context.Background()); !errors.Is(err, ErrBarrierSuperseded) {
		t.Fatalf("Rotate on a superseded barrier = %v, want ErrBarrierSuperseded", err)
	}
}

// wipedBorrowSealed opens the real root key and wipes the opened buffer before
// handing it back, so the Open succeeds but the WithBytes borrow refuses with
// ErrEnclaveDestroyed before it calls its callback.
type wipedBorrowSealed struct {
	enclave.Sealed
}

func (w wipedBorrowSealed) Open(ctx context.Context) (enclave.ByteAccess, error) {
	buf, err := w.Sealed.Open(ctx)
	if err != nil {
		return nil, err
	}
	if err := buf.Destroy(); err != nil {
		return nil, err
	}
	return buf, nil
}

// TestBarrier_SetSealedRootKey_LiveReloadRefusedBorrowSupersedes verifies that a
// live reload whose root-key Open succeeds but whose borrow is refused before
// the MAC check runs still applies the load-generation fence (#1684). The
// refusal is about this barrier's own key, so it decides nothing about the
// blob: a higher generation supersedes the barrier and the error carries both
// the lost claim and the borrow's ErrEnclaveDestroyed.
func TestBarrier_SetSealedRootKey_LiveReloadRefusedBorrowSupersedes(t *testing.T) {
	s := testStrategy(t)
	defer s.Close()
	blob := sealedBlobForVerifiedEpochTest(t, s)

	b := MustNewBarrier(verifiedEpochCountingOffConfig(&verifiedEpochRecorder{}))
	if err := b.SetSealedRootKey(blob); err != nil {
		t.Fatalf("SetSealedRootKey failed: %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal failed: %v", err)
	}
	current := b.SealedRootKeyData()
	if current.LoadGeneration == 0 {
		t.Fatal("Unseal claimed no load generation; the fence would not be exercised")
	}
	claimed := cloneSealedRootKey(current)
	claimed.LoadGeneration = current.LoadGeneration + 1

	root := b.rootKey
	b.rootKey = wipedBorrowSealed{Sealed: root}
	err := b.SetSealedRootKey(claimed)
	b.rootKey = root

	if !errors.Is(err, ErrBarrierSuperseded) || !errors.Is(err, enclave.ErrEnclaveDestroyed) {
		t.Fatalf("SetSealedRootKey(higher generation, borrow refused) = %v, want ErrBarrierSuperseded and enclave.ErrEnclaveDestroyed", err)
	}
	var superseded *SupersededError
	if !errors.As(err, &superseded) || superseded.Observed != claimed.LoadGeneration ||
		superseded.Claimed != current.LoadGeneration {
		t.Fatalf("SetSealedRootKey error = %v, want *SupersededError{Observed: %d, Claimed: %d}",
			err, claimed.LoadGeneration, current.LoadGeneration)
	}
	if !b.IsSuperseded() {
		t.Fatal("a higher generation did not supersede the barrier when its root-key borrow was refused")
	}
	if b.CurrentEpoch() != current.Epoch {
		t.Fatalf("CurrentEpoch = %d, want %d: the claimed state must not be adopted", b.CurrentEpoch(), current.Epoch)
	}
	if _, err := b.Encrypt(nil, []byte("refused")); !errors.Is(err, ErrBarrierSuperseded) {
		t.Fatalf("Encrypt on a superseded barrier = %v, want ErrBarrierSuperseded", err)
	}
	if _, err := b.Rotate(context.Background()); !errors.Is(err, ErrBarrierSuperseded) {
		t.Fatalf("Rotate on a superseded barrier = %v, want ErrBarrierSuperseded", err)
	}
}

// TestBarrier_SetSealedRootKey_LiveReloadRefusedBorrowWithoutClaimChangesNothing
// verifies the other side of #1684: a refused borrow with no higher generation
// returns the borrow's error and leaves the barrier writing.
func TestBarrier_SetSealedRootKey_LiveReloadRefusedBorrowWithoutClaimChangesNothing(t *testing.T) {
	s := testStrategy(t)
	defer s.Close()
	blob := sealedBlobForVerifiedEpochTest(t, s)

	b := MustNewBarrier(verifiedEpochCountingOffConfig(&verifiedEpochRecorder{}))
	if err := b.SetSealedRootKey(blob); err != nil {
		t.Fatalf("SetSealedRootKey failed: %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal failed: %v", err)
	}
	current := b.SealedRootKeyData()

	root := b.rootKey
	b.rootKey = wipedBorrowSealed{Sealed: root}
	err := b.SetSealedRootKey(cloneSealedRootKey(current))
	b.rootKey = root

	if !errors.Is(err, enclave.ErrEnclaveDestroyed) || errors.Is(err, ErrBarrierSuperseded) {
		t.Fatalf("SetSealedRootKey(same generation, borrow refused) = %v, want enclave.ErrEnclaveDestroyed only", err)
	}
	if b.IsSuperseded() || b.IsSealed() {
		t.Fatalf("barrier state changed by a refused borrow: superseded=%v sealed=%v", b.IsSuperseded(), b.IsSealed())
	}
	if _, err := b.Encrypt(nil, []byte("still usable")); err != nil {
		t.Fatalf("Encrypt after a refused borrow failed: %v", err)
	}
}

// forgedEpochBlob returns a copy of blob whose Epoch an attacker raised to
// epoch without the root key, so its StateMAC no longer verifies.
func forgedEpochBlob(blob *SealedRootKey, epoch uint64) *SealedRootKey {
	forged := cloneSealedRootKey(blob)
	forged.Epoch = epoch
	forged.KnownEpochs = append(forged.KnownEpochs, epoch)
	return forged
}

// TestBarrier_VerifiedEpochHook_FailedUnsealMovesNoFloor covers the backoff
// write of a failed Unseal (row U1). It hands the persister the blob exactly
// as loaded, never a raised epoch; the hook sees nothing; and the unverified
// epoch does not become the in-process rollback floor, so the genuine blob
// still loads and unseals afterwards.
func TestBarrier_VerifiedEpochHook_FailedUnsealMovesNoFloor(t *testing.T) {
	s := testStrategy(t)
	defer s.Close()
	blob := sealedBlobForVerifiedEpochTest(t, s)
	const forged = 1000

	rec := &verifiedEpochRecorder{}
	b := MustNewBarrier(verifiedEpochCountingOffConfig(rec))
	if err := b.SetSealedRootKey(forgedEpochBlob(blob, forged)); err != nil {
		t.Fatalf("SetSealedRootKey(forged epoch) failed: %v", err)
	}
	wrong, err := newTestStrategy([]byte("wrong"))
	if err != nil {
		t.Fatalf("newTestStrategy failed: %v", err)
	}
	defer wrong.Close()
	if err := b.Unseal(context.Background(), wrong, Credentials{}); err == nil {
		t.Fatal("Unseal with the wrong credential succeeded")
	}
	if !slices.Equal(rec.persisted, []uint64{forged}) {
		t.Fatalf("persisted epochs = %v, want exactly the loaded epoch [%d]", rec.persisted, uint64(forged))
	}
	if len(rec.verified) != 0 {
		t.Fatalf("VerifiedEpochHook saw %v after a failed Unseal, want nothing", rec.verified)
	}

	if err := b.SetSealedRootKey(cloneSealedRootKey(blob)); err != nil {
		t.Fatalf("SetSealedRootKey(genuine epoch-1 blob) after a failed Unseal = %v, want nil: "+
			"an unverified epoch became the rollback floor", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal(genuine blob) failed: %v", err)
	}
	if len(rec.verified) != 0 {
		t.Fatalf("VerifiedEpochHook saw %v after an Unseal, want nothing", rec.verified)
	}
}

// TestBarrier_NoneStrategyUnsealRaisesNoFloor covers row U2: a no-encryption
// Unseal adopts the blob's Epoch with no root key to check it, so that epoch
// must not become the in-process rollback floor.
func TestBarrier_NoneStrategyUnsealRaisesNoFloor(t *testing.T) {
	src := MustNewBarrier(DefaultBarrierConfig(1))
	if err := src.Initialize(context.Background(), NewNoneStrategy(), Credentials{}); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}
	if err := src.Seal(); err != nil {
		t.Fatalf("Seal failed: %v", err)
	}
	blob := src.SealedRootKeyData()

	rec := &verifiedEpochRecorder{}
	b := MustNewBarrier(rec.config())
	if err := b.SetSealedRootKey(forgedEpochBlob(blob, 7)); err != nil {
		t.Fatalf("SetSealedRootKey(epoch 7) failed: %v", err)
	}
	if err := b.Unseal(context.Background(), NewNoneStrategy(), Credentials{}); err != nil {
		t.Fatalf("Unseal failed: %v", err)
	}
	if got := b.CurrentEpoch(); got != 7 {
		t.Fatalf("CurrentEpoch = %d, want the loaded 7", got)
	}
	if err := b.SetSealedRootKey(cloneSealedRootKey(blob)); err != nil {
		t.Fatalf("SetSealedRootKey(epoch 1) after a no-encryption Unseal = %v, want nil: "+
			"an unchecked epoch became the rollback floor", err)
	}
	if len(rec.verified) != 0 {
		t.Fatalf("VerifiedEpochHook saw %v in no-encryption mode, want nothing", rec.verified)
	}
}

// TestBarrier_SetSealedRootKey_SealedForgedEpochRaisesNoFloor covers row L3 on
// a sealed barrier. A sealed barrier holds no root key, so a reloaded blob is
// not checked until Unseal; one forged high-epoch blob must not become the
// floor that refuses the genuine blob, which must still load and unseal.
func TestBarrier_SetSealedRootKey_SealedForgedEpochRaisesNoFloor(t *testing.T) {
	s := testStrategy(t)
	defer s.Close()

	rec := &verifiedEpochRecorder{}
	b := MustNewBarrier(verifiedEpochCountingOffConfig(rec))
	if err := b.Initialize(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal failed: %v", err)
	}
	genuine := cloneSealedRootKey(b.SealedRootKeyData())

	if err := b.SetSealedRootKey(forgedEpochBlob(genuine, 1000)); err != nil {
		t.Fatalf("SetSealedRootKey(forged epoch) on a sealed barrier failed: %v", err)
	}
	if err := b.SetSealedRootKey(cloneSealedRootKey(genuine)); err != nil {
		t.Fatalf("SetSealedRootKey(genuine) after a forged reload = %v, want nil: "+
			"an unverified epoch became the rollback floor", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal(genuine) failed: %v", err)
	}
	if len(rec.verified) != 0 {
		t.Fatalf("VerifiedEpochHook saw %v after an Unseal, want nothing", rec.verified)
	}

	// The verified floor still holds: once sealed again at epoch 2, the
	// epoch-1 blob is a rollback.
	if _, err := b.Rotate(context.Background()); err != nil {
		t.Fatalf("Rotate failed: %v", err)
	}
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal failed: %v", err)
	}
	if err := b.SetSealedRootKey(cloneSealedRootKey(genuine)); !errors.Is(err, ErrSealedEpochRollback) {
		t.Fatalf("SetSealedRootKey(epoch 1) below the verified epoch 2 = %v, want ErrSealedEpochRollback", err)
	}
}

// supersessionAuthenticated returns the "authenticated" attribute of the
// supersession log record h captured, and whether there was one.
func supersessionAuthenticated(h *recordingHandler) (authenticated, found bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.records {
		if r.Level != slog.LevelError || !strings.Contains(r.Message, "claimed by another loader") {
			continue
		}
		r.Attrs(func(a slog.Attr) bool {
			if a.Key == "authenticated" {
				authenticated, found = a.Value.Bool(), true
				return false
			}
			return true
		})
	}
	return authenticated, found
}

// TestBarrier_SetSealedRootKey_SealedSupersessionLogsUnauthenticated covers
// row L2b: a higher load generation handed to a SEALED barrier, which
// consults no root key, supersedes it with a log that does not claim the
// competing blob was authenticated; an unsealed barrier whose root key
// verified the blob still logs authenticated=true.
func TestBarrier_SetSealedRootKey_SealedSupersessionLogsUnauthenticated(t *testing.T) {
	for _, sealFirst := range []bool{true, false} {
		s := testStrategy(t)
		blob := sealedBlobForVerifiedEpochTest(t, s)

		b := MustNewBarrier(verifiedEpochCountingOffConfig(&verifiedEpochRecorder{}))
		if err := b.SetSealedRootKey(blob); err != nil {
			t.Fatalf("SetSealedRootKey failed: %v", err)
		}
		if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
			t.Fatalf("Unseal failed: %v", err)
		}
		claimed := cloneSealedRootKey(b.SealedRootKeyData())
		if claimed.LoadGeneration == 0 {
			t.Fatal("Unseal claimed no load generation; the fence would not be exercised")
		}
		claimed.LoadGeneration++
		b.mu.Lock()
		err := b.restampStateMACFromEnclaveLocked(context.Background(), claimed)
		b.mu.Unlock()
		if err != nil {
			t.Fatalf("restamping the higher-generation blob failed: %v", err)
		}
		if sealFirst {
			if err := b.Seal(); err != nil {
				t.Fatalf("Seal failed: %v", err)
			}
		}

		h := captureLogs(t)
		var superseded *SupersededError
		if err := b.SetSealedRootKey(claimed); !errors.As(err, &superseded) {
			t.Fatalf("sealed=%v: SetSealedRootKey(higher generation) = %v, want *SupersededError", sealFirst, err)
		}
		if !b.IsSuperseded() {
			t.Fatalf("sealed=%v: a higher generation did not supersede the barrier", sealFirst)
		}
		got, found := supersessionAuthenticated(h)
		if !found {
			t.Fatalf("sealed=%v: no supersession log record with an authenticated attribute", sealFirst)
		}
		if want := !sealFirst; got != want {
			t.Fatalf("sealed=%v: supersession logged authenticated=%v, want %v", sealFirst, got, want)
		}
		s.Close()
	}
}

// TestBarrier_SetSealedRootKey_SealedReloadKeepsClaimedGeneration covers row
// L4. A sealed barrier checks no MAC on reload, so a blob naming a LOWER load
// generation must not lower the generation this barrier claimed: otherwise
// reloading its own claimed blob afterwards would look like another loader's
// claim and supersede it.
func TestBarrier_SetSealedRootKey_SealedReloadKeepsClaimedGeneration(t *testing.T) {
	s := testStrategy(t)
	defer s.Close()
	blob := sealedBlobForVerifiedEpochTest(t, s)

	b := MustNewBarrier(verifiedEpochCountingOffConfig(&verifiedEpochRecorder{}))
	if err := b.SetSealedRootKey(cloneSealedRootKey(blob)); err != nil {
		t.Fatalf("SetSealedRootKey failed: %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal failed: %v", err)
	}
	claimed := cloneSealedRootKey(b.SealedRootKeyData())
	if claimed.LoadGeneration <= blob.LoadGeneration {
		t.Fatalf("claimed generation %d is not above the loaded %d", claimed.LoadGeneration, blob.LoadGeneration)
	}
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal failed: %v", err)
	}

	if err := b.SetSealedRootKey(cloneSealedRootKey(blob)); err != nil {
		t.Fatalf("SetSealedRootKey(lower generation) failed: %v", err)
	}
	b.mu.RLock()
	got := b.loadGeneration
	b.mu.RUnlock()
	if got != claimed.LoadGeneration {
		t.Fatalf("loadGeneration after an unchecked lower reload = %d, want the claimed %d", got, claimed.LoadGeneration)
	}
	if err := b.SetSealedRootKey(cloneSealedRootKey(claimed)); err != nil {
		t.Fatalf("SetSealedRootKey(own claimed blob) = %v, want nil", err)
	}
	if b.IsSuperseded() {
		t.Fatal("reloading this barrier's own claim superseded it")
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal(own claimed blob) failed: %v", err)
	}
}

// TestBarrier_DelegatedUnsealAdoptsVerifiedGeneration keeps the load
// generation fence armed on the delegated path, which makes no claim: since
// SetSealedRootKey no longer adopts an unchecked generation, the delegated
// Unseal takes the loaded one after its StateMAC check.
func TestBarrier_DelegatedUnsealAdoptsVerifiedGeneration(t *testing.T) {
	newHW := func() *hwStrategy { return &hwStrategy{hwEnc: &mockHWEncryptor{prefix: []byte("HW:")}} }
	blob := sealedBlobForVerifiedEpochTest(t, newHW())
	if blob.LoadGeneration == 0 {
		t.Fatal("the sealed blob names no load generation")
	}

	b := MustNewBarrier(verifiedEpochCountingOffConfig(&verifiedEpochRecorder{}))
	if err := b.SetSealedRootKey(cloneSealedRootKey(blob)); err != nil {
		t.Fatalf("SetSealedRootKey failed: %v", err)
	}
	if err := b.Unseal(context.Background(), newHW(), Credentials{}); err != nil {
		t.Fatalf("delegated Unseal failed: %v", err)
	}
	b.mu.RLock()
	got := b.loadGeneration
	b.mu.RUnlock()
	if got != blob.LoadGeneration {
		t.Fatalf("loadGeneration after a delegated Unseal = %d, want the verified %d", got, blob.LoadGeneration)
	}
}

// TestBarrier_StampSealedStateMAC_UnboundedAndHook covers row S3 and #1702.
// Stamping keeps its contract: neither StampSealedStateMAC nor
// StampSealedStateMACWithRootKey bounds the blob's Epoch; SetSealedRootKey
// enforces the floor when the blob is loaded. Neither the stamp nor a later
// Unseal of the stamped blob reaches VerifiedEpochHook.
func TestBarrier_StampSealedStateMAC_UnboundedAndHook(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	defer s.Close()

	rec := &verifiedEpochRecorder{}
	b := MustNewBarrier(verifiedEpochCountingOffConfig(rec))
	if err := b.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}
	for range 2 {
		if _, err := b.Rotate(ctx); err != nil {
			t.Fatalf("Rotate failed: %v", err)
		}
	}
	current := cloneSealedRootKey(b.SealedRootKeyData())
	if current.Epoch != 3 {
		t.Fatalf("epoch after two rotations = %d, want 3", current.Epoch)
	}

	// The stamp is unbounded (#1702): a historical epoch is stamped, and the
	// floor is enforced where the blob is loaded.
	stale := cloneSealedRootKey(current)
	stale.Epoch = 1
	stale.KnownEpochs = []uint64{1}
	stale.StateMAC = nil
	if err := b.StampSealedStateMAC(ctx, stale); err != nil {
		t.Fatalf("StampSealedStateMAC(epoch 1) on an epoch-3 barrier = %v, want nil", err)
	}
	if len(stale.StateMAC) == 0 {
		t.Fatal("StampSealedStateMAC left no StateMAC on the blob")
	}
	if err := b.SetSealedRootKey(stale); !errors.Is(err, ErrSealedEpochRollback) {
		t.Fatalf("SetSealedRootKey(stamped epoch 1) on an epoch-3 barrier = %v, want ErrSealedEpochRollback", err)
	}

	rootKey, err := b.RootKey(ctx)
	if err != nil {
		t.Fatalf("RootKey failed: %v", err)
	}
	zero := cloneSealedRootKey(current)
	zero.Epoch = 0
	zero.StateMAC = nil
	if err := StampSealedStateMACWithRootKey(rootKey, b.config.DeploymentID, zero); err != nil {
		t.Fatalf("StampSealedStateMACWithRootKey(epoch 0) = %v, want nil", err)
	}
	if err := MustNewBarrier(DefaultBarrierConfig(1)).SetSealedRootKey(zero); !errors.Is(err, ErrInvalidSealedEpoch) {
		t.Fatalf("SetSealedRootKey(stamped epoch 0) = %v, want ErrInvalidSealedEpoch", err)
	}

	before := slices.Clone(rec.verified)
	rewrapped := cloneSealedRootKey(current)
	rewrapped.StateMAC = nil
	if err := b.StampSealedStateMAC(ctx, rewrapped); err != nil {
		t.Fatalf("StampSealedStateMAC(current epoch) failed: %v", err)
	}
	if !slices.Equal(rec.verified, before) {
		t.Fatalf("VerifiedEpochHook saw %v after a stamp, want it unchanged at %v", rec.verified, before)
	}

	later := &verifiedEpochRecorder{}
	fresh := MustNewBarrier(verifiedEpochCountingOffConfig(later))
	if err := fresh.SetSealedRootKey(rewrapped); err != nil {
		t.Fatalf("SetSealedRootKey(stamped) failed: %v", err)
	}
	if len(later.verified) != 0 {
		t.Fatalf("VerifiedEpochHook saw %v on reload, want nothing before Unseal", later.verified)
	}
	if err := fresh.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal(stamped) failed: %v", err)
	}
	if len(later.verified) != 0 {
		t.Fatalf("VerifiedEpochHook saw %v after Unseal of the stamped blob, want nothing", later.verified)
	}
}

// TestBarrier_VerifiedEpochHook_UnsealFailsAfterAuthentication covers the two
// failures an Unseal can meet AFTER the root key has authenticated the blob's
// StateMAC. A refused load-generation claim aborts the Unseal (row U6). A
// refused forced rotation (row U8) leaves the Unseal successful on the loaded
// epoch (read-only: encryption is refused). The hook sees nothing in either.
func TestBarrier_VerifiedEpochHook_UnsealFailsAfterAuthentication(t *testing.T) {
	t.Run("failed claim", func(t *testing.T) {
		s := testStrategy(t)
		defer s.Close()
		blob := sealedBlobForVerifiedEpochTest(t, s)

		rec := &verifiedEpochRecorder{failPersist: true}
		b := MustNewBarrier(rec.config())
		if err := b.SetSealedRootKey(blob); err != nil {
			t.Fatalf("SetSealedRootKey failed: %v", err)
		}
		var persistErr *StatePersistError
		if err := b.Unseal(context.Background(), s, Credentials{}); !errors.As(err, &persistErr) || persistErr.Op != "claim" {
			t.Fatalf("Unseal with a refused claim = %v, want a *StatePersistError for the claim", err)
		}
		if !b.IsSealed() {
			t.Fatal("Unseal with a refused claim left the barrier unsealed")
		}
		if len(rec.verified) != 0 {
			t.Fatalf("VerifiedEpochHook saw %v after a refused claim, want nothing", rec.verified)
		}
	})

	t.Run("failed rotation", func(t *testing.T) {
		s := testStrategy(t)
		defer s.Close()
		blob := sealedBlobForVerifiedEpochTest(t, s)

		var verified []uint64
		cfg := DefaultBarrierConfig(1)
		cfg.StatePersister = func(st *SealedRootKey) error {
			// The claim re-persists the loaded epoch; the forced rotation's
			// candidate names the next one.
			if st.Epoch > blob.Epoch {
				return errors.New("disk full")
			}
			return nil
		}
		cfg.VerifiedEpochHook = func(epoch uint64) error {
			verified = append(verified, epoch)
			return nil
		}
		b := MustNewBarrier(cfg)
		if err := b.SetSealedRootKey(blob); err != nil {
			t.Fatalf("SetSealedRootKey failed: %v", err)
		}
		if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
			t.Fatalf("Unseal with a refused forced rotation failed: %v", err)
		}
		if got := b.CurrentEpoch(); got != blob.Epoch {
			t.Fatalf("CurrentEpoch = %d, want the loaded epoch %d", got, blob.Epoch)
		}
		if _, err := b.Encrypt(nil, []byte("refused")); err == nil {
			t.Fatal("Encrypt succeeded under the loaded epoch's unprovable budget")
		}
		if len(verified) != 0 {
			t.Fatalf("VerifiedEpochHook saw %v after a refused forced rotation, want nothing", verified)
		}
	})
}

// TestBarrier_UnsealFailedClaimKeepsVerifiedFloor covers #1702: an Unseal that
// authenticates the blob and then fails to persist its load-generation claim
// leaves the barrier sealed, but the epoch its root key verified is still the
// in-process rollback floor, so an older authentic backup is refused. The hook
// sees nothing, because the Unseal failed.
func TestBarrier_UnsealFailedClaimKeepsVerifiedFloor(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	defer s.Close()

	src := MustNewBarrier(verifiedEpochCountingOffConfig(&verifiedEpochRecorder{}))
	if err := src.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}
	older := cloneSealedRootKey(src.SealedRootKeyData())
	if _, err := src.Rotate(ctx); err != nil {
		t.Fatalf("Rotate failed: %v", err)
	}
	if err := src.Seal(); err != nil {
		t.Fatalf("Seal failed: %v", err)
	}
	newer := cloneSealedRootKey(src.SealedRootKeyData())
	if newer.Epoch <= older.Epoch {
		t.Fatalf("newer epoch %d is not above older epoch %d", newer.Epoch, older.Epoch)
	}

	rec := &verifiedEpochRecorder{failPersist: true}
	b := MustNewBarrier(rec.config())
	if err := b.SetSealedRootKey(newer); err != nil {
		t.Fatalf("SetSealedRootKey(newer) failed: %v", err)
	}
	var persistErr *StatePersistError
	if err := b.Unseal(ctx, s, Credentials{}); !errors.As(err, &persistErr) || persistErr.Op != "claim" {
		t.Fatalf("Unseal with a refused claim = %v, want a *StatePersistError for the claim", err)
	}
	if !b.IsSealed() {
		t.Fatal("Unseal with a refused claim left the barrier unsealed")
	}
	if err := b.SetSealedRootKey(cloneSealedRootKey(older)); !errors.Is(err, ErrSealedEpochRollback) {
		t.Fatalf("SetSealedRootKey(older) after an authenticated failed Unseal = %v, want ErrSealedEpochRollback", err)
	}
	if len(rec.verified) != 0 {
		t.Fatalf("VerifiedEpochHook saw %v after a failed Unseal, want nothing", rec.verified)
	}
}

// TestBarrier_SetSealedRootKey_LiveReloadKeepsHighestClaim covers #1702: an
// in-process Seal/Unseal claims a new load generation without rotating, so two
// authentic blobs share an epoch and differ in generation. Reloading the older
// one live must not lower the generation the barrier claimed, or reloading its
// own newer claim afterwards would supersede it.
func TestBarrier_SetSealedRootKey_LiveReloadKeepsHighestClaim(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	defer s.Close()

	var stored *SealedRootKey
	cfg := verifiedEpochCountingOffConfig(&verifiedEpochRecorder{})
	cfg.StatePersister = func(sk *SealedRootKey) error {
		stored = cloneSealedRootKey(sk)
		return nil
	}
	b := MustNewBarrier(cfg)
	if err := b.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal failed: %v", err)
	}
	older := cloneSealedRootKey(b.SealedRootKeyData())
	if err := b.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal failed: %v", err)
	}
	newer := cloneSealedRootKey(b.SealedRootKeyData())
	if newer.Epoch != older.Epoch || newer.LoadGeneration <= older.LoadGeneration {
		t.Fatalf("blobs (epoch %d gen %d) and (epoch %d gen %d): want one epoch, a higher second generation",
			older.Epoch, older.LoadGeneration, newer.Epoch, newer.LoadGeneration)
	}

	if err := b.SetSealedRootKey(cloneSealedRootKey(older)); err != nil {
		t.Fatalf("SetSealedRootKey(older) on an unsealed barrier failed: %v", err)
	}
	if got := b.LoadGeneration(); got != newer.LoadGeneration {
		t.Fatalf("claimed generation after reloading the older blob = %d, want %d", got, newer.LoadGeneration)
	}
	// The retained copy carries the claim, re-stamped: another barrier
	// authenticates it.
	retained := cloneSealedRootKey(b.SealedRootKeyData())
	if retained.LoadGeneration != newer.LoadGeneration {
		t.Fatalf("retained blob generation after reloading the older blob = %d, want the claimed %d",
			retained.LoadGeneration, newer.LoadGeneration)
	}
	check := MustNewBarrier(verifiedEpochCountingOffConfig(&verifiedEpochRecorder{}))
	if err := check.SetSealedRootKey(retained); err != nil {
		t.Fatalf("SetSealedRootKey(retained) on a fresh barrier failed: %v", err)
	}
	if err := check.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal of the retained blob failed (claim not re-stamped?): %v", err)
	}

	if err := b.SetSealedRootKey(cloneSealedRootKey(newer)); err != nil {
		t.Fatalf("SetSealedRootKey(newer) on an unsealed barrier failed: %v", err)
	}
	if b.IsSuperseded() {
		t.Fatal("reloading its own newer claim superseded the barrier")
	}
	if _, err := b.Encrypt(nil, []byte("still the owner")); err != nil {
		t.Fatalf("Encrypt after both reloads failed: %v", err)
	}

	// Reload the older blob again and rotate: the persisted state carries the
	// claim, so a second loader claims above it and supersedes this barrier.
	if err := b.SetSealedRootKey(cloneSealedRootKey(older)); err != nil {
		t.Fatalf("SetSealedRootKey(older) before Rotate failed: %v", err)
	}
	if _, err := b.Rotate(ctx); err != nil {
		t.Fatalf("Rotate failed: %v", err)
	}
	if stored == nil || stored.LoadGeneration != newer.LoadGeneration {
		t.Fatalf("Rotate persisted %+v, want the claimed generation %d", stored, newer.LoadGeneration)
	}
	var second *SealedRootKey
	secondCfg := verifiedEpochCountingOffConfig(&verifiedEpochRecorder{})
	secondCfg.StatePersister = func(sk *SealedRootKey) error {
		second = cloneSealedRootKey(sk)
		return nil
	}
	loader := MustNewBarrier(secondCfg)
	if err := loader.SetSealedRootKey(cloneSealedRootKey(stored)); err != nil {
		t.Fatalf("second loader SetSealedRootKey failed: %v", err)
	}
	if err := loader.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("second loader Unseal failed: %v", err)
	}
	if got := loader.LoadGeneration(); got <= newer.LoadGeneration {
		t.Fatalf("second loader claimed generation %d, want above this barrier's %d", got, newer.LoadGeneration)
	}
	if err := b.SetSealedRootKey(cloneSealedRootKey(second)); !errors.Is(err, ErrBarrierSuperseded) {
		t.Fatalf("SetSealedRootKey(second loader's claim) = %v, want ErrBarrierSuperseded", err)
	}
	if !b.IsSuperseded() {
		t.Fatal("the second loader's claim did not supersede this barrier")
	}
}

// TestBarrier_SetSealedRootKey_LiveReloadRefusesSaltChange pins that an
// authentic blob at the same epoch but a different Salt is refused live: the
// barrier's cipher was derived from the old Salt.
func TestBarrier_SetSealedRootKey_LiveReloadRefusesSaltChange(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	defer s.Close()

	b := MustNewBarrier(verifiedEpochCountingOffConfig(&verifiedEpochRecorder{}))
	if err := b.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}
	rootKey, err := b.RootKey(ctx)
	if err != nil {
		t.Fatalf("RootKey failed: %v", err)
	}
	original := cloneSealedRootKey(b.SealedRootKeyData())
	resalted := cloneSealedRootKey(original)
	resalted.Salt[0] ^= 0xff
	resalted.StateMAC = nil
	if err := StampSealedStateMACWithRootKey(rootKey, b.config.DeploymentID, resalted); err != nil {
		t.Fatalf("StampSealedStateMACWithRootKey failed: %v", err)
	}
	if err := b.SetSealedRootKey(resalted); !errors.Is(err, ErrLiveReloadKeyChange) {
		t.Fatalf("SetSealedRootKey(new Salt) on an unsealed barrier = %v, want ErrLiveReloadKeyChange", err)
	}
	if !slices.Equal(b.SealedRootKeyData().Salt, original.Salt) {
		t.Fatal("a refused live reload replaced the retained Salt")
	}
	ct, err := b.Encrypt(nil, []byte("same key"))
	if err != nil {
		t.Fatalf("Encrypt after the refused reload failed: %v", err)
	}
	if _, err := b.Decrypt(nil, ct); err != nil {
		t.Fatalf("Decrypt after the refused reload failed: %v", err)
	}
}

// maxEpochBlob returns an authentic sealed blob whose only epoch is the
// largest representable one.
func maxEpochBlob(t *testing.T, s SealingStrategy) *SealedRootKey {
	t.Helper()
	ctx := context.Background()
	b := MustNewBarrier(DefaultBarrierConfig(1))
	if err := b.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}
	rootKey, err := b.RootKey(ctx)
	if err != nil {
		t.Fatalf("RootKey failed: %v", err)
	}
	blob := cloneSealedRootKey(b.SealedRootKeyData())
	blob.Epoch = math.MaxUint64
	blob.KnownEpochs = []uint64{math.MaxUint64}
	blob.StateMAC = nil
	if err := StampSealedStateMACWithRootKey(rootKey, b.config.DeploymentID, blob); err != nil {
		t.Fatalf("StampSealedStateMACWithRootKey failed: %v", err)
	}
	return blob
}

// TestBarrier_Rotate_RefusesEpochExhaustion pins that Rotate at the largest
// epoch refuses before persisting: epoch+1 would wrap to 0.
func TestBarrier_Rotate_RefusesEpochExhaustion(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	defer s.Close()

	rec := &verifiedEpochRecorder{}
	b := MustNewBarrier(verifiedEpochCountingOffConfig(rec))
	if err := b.SetSealedRootKey(maxEpochBlob(t, s)); err != nil {
		t.Fatalf("SetSealedRootKey failed: %v", err)
	}
	if err := b.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal failed: %v", err)
	}
	persisted := slices.Clone(rec.persisted)
	before := b.SealedRootKeyData()
	if got, err := b.Rotate(ctx); got != 0 || !errors.Is(err, ErrEpochExhausted) || errors.Is(err, ErrInvalidSealedEpoch) {
		t.Fatalf("Rotate at MaxUint64 = (%d, %v), want 0 and ErrEpochExhausted alone", got, err)
	}
	if got := b.SealedRootKeyData(); !reflect.DeepEqual(got, before) {
		t.Fatalf("Rotate at MaxUint64 changed the sealed state: %+v, want %+v", got, before)
	}
	if !slices.Equal(rec.persisted, persisted) {
		t.Fatalf("Rotate at MaxUint64 persisted %v, want nothing beyond %v", rec.persisted, persisted)
	}
	if got := b.CurrentEpoch(); got != math.MaxUint64 {
		t.Fatalf("epoch after a refused rotation = %d, want MaxUint64", got)
	}
	if len(rec.verified) != 0 {
		t.Fatalf("VerifiedEpochHook saw %v, want nothing", rec.verified)
	}
}

// TestBarrier_Unseal_RotationRefusesEpochExhaustion pins the forced rotation
// Unseal runs when the loaded epoch's invocation count is unknown: at the
// largest epoch it persists no epoch 0 and encryption stays refused.
func TestBarrier_Unseal_RotationRefusesEpochExhaustion(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	defer s.Close()

	rec := &verifiedEpochRecorder{}
	cfg := rec.config()
	if cfg.InvocationLimit < 0 {
		t.Fatalf("InvocationLimit = %d; the forced rotation needs counting on", cfg.InvocationLimit)
	}
	b := MustNewBarrier(cfg)
	if err := b.SetSealedRootKey(maxEpochBlob(t, s)); err != nil {
		t.Fatalf("SetSealedRootKey failed: %v", err)
	}
	if err := b.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal failed: %v", err)
	}
	if slices.Contains(rec.persisted, 0) {
		t.Fatalf("Unseal at MaxUint64 persisted epochs %v, including the wrapped epoch 0", rec.persisted)
	}
	if got := b.CurrentEpoch(); got != math.MaxUint64 {
		t.Fatalf("epoch after Unseal = %d, want MaxUint64", got)
	}
	if len(rec.verified) != 0 {
		t.Fatalf("VerifiedEpochHook saw %v, want nothing", rec.verified)
	}
	if _, err := b.Encrypt(nil, []byte("no budget")); err == nil {
		t.Fatal("Encrypt succeeded under an epoch whose invocation budget is unknown and cannot rotate")
	}
}
