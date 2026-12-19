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
	cfg.VerifiedEpochHook = func(epoch uint64) {
		r.verified = append(r.verified, epoch)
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

// TestBarrier_VerifiedEpochHook_ReportsUnsealAndDurableRotation verifies the
// hook sees the epoch a successful Unseal leaves active and each epoch a
// durable rotation installs, once each and in order, and nothing for a
// rotation whose state the persister refused.
func TestBarrier_VerifiedEpochHook_ReportsUnsealAndDurableRotation(t *testing.T) {
	s := testStrategy(t)
	defer s.Close()
	blob := sealedBlobForVerifiedEpochTest(t, s)

	rec := &verifiedEpochRecorder{}
	b := MustNewBarrier(rec.config())
	if err := b.SetSealedRootKey(blob); err != nil {
		t.Fatalf("SetSealedRootKey failed: %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal failed: %v", err)
	}
	// A restart's Unseal rotates off the loaded epoch (its spent budget is
	// unknowable), so the verified, active epoch is 2.
	if got := b.CurrentEpoch(); got != 2 {
		t.Fatalf("CurrentEpoch after Unseal = %d, want 2", got)
	}
	if !slices.Equal(rec.verified, []uint64{2}) {
		t.Fatalf("verified after Unseal = %v, want [2]", rec.verified)
	}

	rec.failPersist = true
	if _, err := b.Rotate(context.Background()); err == nil {
		t.Fatal("Rotate with a failing persister succeeded")
	}
	if !slices.Equal(rec.verified, []uint64{2}) {
		t.Fatalf("verified after a refused rotation = %v, want [2]", rec.verified)
	}

	rec.failPersist = false
	newEpoch, err := b.Rotate(context.Background())
	if err != nil {
		t.Fatalf("Rotate failed: %v", err)
	}
	if !slices.Equal(rec.verified, []uint64{2, newEpoch}) {
		t.Fatalf("verified after Rotate = %v, want [2 %d]", rec.verified, newEpoch)
	}
	for _, e := range rec.verified {
		if !slices.Contains(rec.persisted, e) {
			t.Fatalf("verified epoch %d was never persisted (persisted %v)", e, rec.persisted)
		}
	}

	// A Seal/Unseal cycle on the same epoch reports it no second time.
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal failed: %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("second Unseal failed: %v", err)
	}
	for i := 1; i < len(rec.verified); i++ {
		if rec.verified[i] <= rec.verified[i-1] {
			t.Fatalf("verified epochs %v are not strictly increasing", rec.verified)
		}
	}
}

// verifiedEpochCountingOffConfig is rec.config with invocation counting off,
// so a successful Unseal keeps the loaded epoch instead of rotating off it:
// the only report of that epoch is the one Unseal itself makes.
func verifiedEpochCountingOffConfig(rec *verifiedEpochRecorder) BarrierConfig {
	cfg := rec.config()
	cfg.InvocationLimit = -1
	return cfg
}

// TestBarrier_VerifiedEpochHook_UnsealReportsLoadedEpoch pins the exact hook
// sequence of a software-mode barrier whose Unseal keeps the loaded epoch: the
// first authenticated Unseal reports it, a Seal/Unseal cycle on the same epoch
// reports nothing, a durable Rotate reports the next epoch, and a further
// Seal/Unseal cycle reports nothing again.
func TestBarrier_VerifiedEpochHook_UnsealReportsLoadedEpoch(t *testing.T) {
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
	if !slices.Equal(rec.verified, []uint64{1}) {
		t.Fatalf("verified after first Unseal = %v, want [1]", rec.verified)
	}

	if err := b.Seal(); err != nil {
		t.Fatalf("Seal failed: %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("second Unseal failed: %v", err)
	}
	if !slices.Equal(rec.verified, []uint64{1}) {
		t.Fatalf("verified after a Seal/Unseal cycle = %v, want [1]", rec.verified)
	}

	newEpoch, err := b.Rotate(context.Background())
	if err != nil {
		t.Fatalf("Rotate failed: %v", err)
	}
	if newEpoch != 2 || !slices.Equal(rec.verified, []uint64{1, 2}) {
		t.Fatalf("Rotate = %d, verified = %v; want 2 and [1 2]", newEpoch, rec.verified)
	}

	if err := b.Seal(); err != nil {
		t.Fatalf("Seal failed: %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("third Unseal failed: %v", err)
	}
	if !slices.Equal(rec.verified, []uint64{1, 2}) {
		t.Fatalf("verified after the last Seal/Unseal cycle = %v, want [1 2]", rec.verified)
	}
}

// TestBarrier_VerifiedEpochHook_DelegatedUnsealReportsLoadedEpoch covers the
// delegated (hardware-encryptor) return path: it never rotates, so its Unseal
// reports the loaded epoch once, a Seal/Unseal cycle reports nothing more, and
// a blob whose Epoch was edited is refused with nothing reported.
func TestBarrier_VerifiedEpochHook_DelegatedUnsealReportsLoadedEpoch(t *testing.T) {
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
	if !slices.Equal(rec.verified, []uint64{1}) {
		t.Fatalf("verified after delegated Unseal = %v, want [1]", rec.verified)
	}
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal failed: %v", err)
	}
	if err := b.Unseal(context.Background(), newHW(), Credentials{}); err != nil {
		t.Fatalf("second delegated Unseal failed: %v", err)
	}
	if !slices.Equal(rec.verified, []uint64{1}) {
		t.Fatalf("verified after a delegated Seal/Unseal cycle = %v, want [1]", rec.verified)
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

func (p *lockProbe) hook(epoch uint64) {
	p.verified = append(p.verified, epoch)
	if p.b.mu.TryRLock() {
		p.b.mu.RUnlock()
		p.unlocked = append(p.unlocked, epoch)
	}
}

// TestBarrier_VerifiedEpochHook_DeliveredUnderWriteLock verifies that the hook
// runs while the barrier's write lock is held on every path that calls it
// (#1679): delivered after unlock, concurrent rotations could hand the
// embedder's floor writer their epochs out of order. Each case pins the epoch
// its path reports, so a case fails if its path stops delivering or another
// path delivers in its place: a software Unseal that keeps the loaded epoch
// reports 1 from Unseal itself, while a rotation reports 2. Single goroutine,
// so a TryRLock that succeeds inside the hook can only mean the lock is free.
func TestBarrier_VerifiedEpochHook_DeliveredUnderWriteLock(t *testing.T) {
	sw := testStrategy(t)
	defer sw.Close()
	swBlob := sealedBlobForVerifiedEpochTest(t, sw)
	newHW := func() SealingStrategy { return &hwStrategy{hwEnc: &mockHWEncryptor{prefix: []byte("HW:")}} }
	hwBlob := sealedBlobForVerifiedEpochTest(t, newHW())

	tests := []struct {
		name     string
		blob     *SealedRootKey
		strategy func() SealingStrategy
		// countingOff keeps the software Unseal from rotating off the
		// loaded epoch, so Unseal reports it directly.
		countingOff bool
		rotate      bool
		want        []uint64
	}{
		{"software unseal", swBlob, func() SealingStrategy { return sw }, true, false, []uint64{1}},
		{"software unseal rotation", swBlob, func() SealingStrategy { return sw }, false, false, []uint64{2}},
		{"rotate", swBlob, func() SealingStrategy { return sw }, true, true, []uint64{2}},
		{"delegated unseal", hwBlob, newHW, false, false, []uint64{1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			probe := &lockProbe{}
			cfg := DefaultBarrierConfig(1)
			cfg.StatePersister = func(*SealedRootKey) error { return nil }
			cfg.VerifiedEpochHook = probe.hook
			if tt.countingOff {
				cfg.InvocationLimit = -1
			}
			probe.b = MustNewBarrier(cfg)
			if err := probe.b.SetSealedRootKey(cloneSealedRootKey(tt.blob)); err != nil {
				t.Fatalf("SetSealedRootKey failed: %v", err)
			}
			if err := probe.b.Unseal(context.Background(), tt.strategy(), Credentials{}); err != nil {
				t.Fatalf("Unseal failed: %v", err)
			}
			if tt.rotate {
				probe.verified, probe.unlocked = nil, nil
				if _, err := probe.b.Rotate(context.Background()); err != nil {
					t.Fatalf("Rotate failed: %v", err)
				}
			}
			if !slices.Equal(probe.verified, tt.want) {
				t.Fatalf("VerifiedEpochHook saw %v, want %v", probe.verified, tt.want)
			}
			if len(probe.unlocked) != 0 {
				t.Fatalf("VerifiedEpochHook ran without the write lock held for epochs %v", probe.unlocked)
			}
		})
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

	forged := cloneSealedRootKey(blob)
	forged.Epoch = 1000
	forged.KnownEpochs = append(forged.KnownEpochs, 1000)
	if err := b.SetSealedRootKey(forged); !errors.Is(err, ErrSealedStateUnauthenticated) {
		t.Fatalf("SetSealedRootKey(forged) on an unsealed barrier = %v, want ErrSealedStateUnauthenticated", err)
	}
	stripped := cloneSealedRootKey(blob)
	stripped.StateMAC = nil
	if err := b.SetSealedRootKey(stripped); !errors.Is(err, ErrSealedStateUnauthenticated) {
		t.Fatalf("SetSealedRootKey(no MAC) on an unsealed barrier = %v, want ErrSealedStateUnauthenticated", err)
	}
	if got := b.CurrentEpoch(); got != 1 {
		t.Fatalf("CurrentEpoch after refused reloads = %d, want 1", got)
	}

	newEpoch, err := b.Rotate(context.Background())
	if err != nil {
		t.Fatalf("Rotate failed: %v", err)
	}
	if newEpoch != 2 || !slices.Equal(rec.verified, []uint64{1, 2}) {
		t.Fatalf("Rotate = %d, verified = %v; want 2 and [1 2]", newEpoch, rec.verified)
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
	if got := rec.verified[len(rec.verified)-1]; got != higherEpoch {
		t.Fatalf("VerifiedEpochHook saw %v after Unseal, want it to end at %d", rec.verified, higherEpoch)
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
	if err := b.SetSealedRootKey(forged); !errors.Is(err, ErrSealedStateUnauthenticated) {
		t.Fatalf("SetSealedRootKey(forged higher generation) = %v, want ErrSealedStateUnauthenticated", err)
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

// TestBarrier_VerifiedEpochHook_ResetReenablesEpochOne verifies that Reset
// restarts epoch reporting (#1684): on one barrier, two first boots separated
// by a successful Reset each deliver epoch 1 on their first authenticated
// Unseal, and Initialize itself delivers nothing. Without the
// verifiedEpochReported reset in Reset, the second boot's epoch 1 is
// suppressed.
func TestBarrier_VerifiedEpochHook_ResetReenablesEpochOne(t *testing.T) {
	s := testStrategy(t)
	defer s.Close()

	rec := &verifiedEpochRecorder{}
	b := MustNewBarrier(verifiedEpochCountingOffConfig(rec))
	want := []uint64{}
	for boot := 1; boot <= 2; boot++ {
		if err := b.Initialize(context.Background(), s, Credentials{}); err != nil {
			t.Fatalf("boot %d: Initialize failed: %v", boot, err)
		}
		if !slices.Equal(rec.verified, want) {
			t.Fatalf("boot %d: verified after Initialize = %v, want %v", boot, rec.verified, want)
		}
		// Initialize leaves the barrier unsealed; the first authenticated
		// Unseal of the boot follows a Seal.
		if err := b.Seal(); err != nil {
			t.Fatalf("boot %d: Seal after Initialize failed: %v", boot, err)
		}
		if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
			t.Fatalf("boot %d: Unseal failed: %v", boot, err)
		}
		if got := b.CurrentEpoch(); got != 1 {
			t.Fatalf("boot %d: CurrentEpoch after Unseal = %d, want 1", boot, got)
		}
		want = append(want, 1)
		if !slices.Equal(rec.verified, want) {
			t.Fatalf("boot %d: verified after first Unseal = %v, want %v", boot, rec.verified, want)
		}
		if err := b.Seal(); err != nil {
			t.Fatalf("boot %d: Seal failed: %v", boot, err)
		}
		if err := b.Reset(); err != nil {
			t.Fatalf("boot %d: Reset failed: %v", boot, err)
		}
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
	if !slices.Equal(rec.verified, []uint64{1}) {
		t.Fatalf("VerifiedEpochHook saw %v, want [1]", rec.verified)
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
	if !slices.Equal(rec.verified, []uint64{1}) {
		t.Fatalf("VerifiedEpochHook saw %v, want [1]", rec.verified)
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
// enforces the floor when the blob is loaded. A stamped blob reaches
// VerifiedEpochHook only through a later Unseal, never through the stamp.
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
	if !slices.Equal(later.verified, []uint64{current.Epoch}) {
		t.Fatalf("VerifiedEpochHook saw %v after Unseal of the stamped blob, want [%d]", later.verified, current.Epoch)
	}
}

// TestBarrier_VerifiedEpochHook_UnsealFailsAfterAuthentication covers the two
// failures an Unseal can meet AFTER the root key has authenticated the blob's
// StateMAC. A refused load-generation claim aborts the Unseal (row U6), so the
// verified candidate never becomes active and the hook sees nothing. A
// refused forced rotation (row U8) leaves the Unseal successful on the loaded
// epoch (read-only: encryption is refused), so the hook sees exactly that
// epoch and not the rotation's.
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
		cfg.VerifiedEpochHook = func(epoch uint64) { verified = append(verified, epoch) }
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
		if !slices.Equal(verified, []uint64{blob.Epoch}) {
			t.Fatalf("VerifiedEpochHook saw %v, want exactly the loaded epoch [%d]", verified, blob.Epoch)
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

// TestBarrier_VerifiedEpochHook_ForeignBlobEpochReachesHook pins row S1 as it
// stands. The Unseal StateMAC is keyed by the root key recovered from the
// blob itself and by DeploymentID, so a valid blob from ANOTHER barrier with
// the same DeploymentID and wrapping credential unseals and its epoch reaches
// the hook: "verified" means internally consistent, not "this node's state".
// BarrierConfig.VerifiedEpochHook documents that an embedder must bind its
// floor record to its root key by other means; if the barrier ever does, this
// test must change with it.
func TestBarrier_VerifiedEpochHook_ForeignBlobEpochReachesHook(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	defer s.Close()
	own := sealedBlobForVerifiedEpochTest(t, s)

	other := MustNewBarrier(verifiedEpochCountingOffConfig(&verifiedEpochRecorder{}))
	if err := other.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize(other) failed: %v", err)
	}
	for range 2 {
		if _, err := other.Rotate(ctx); err != nil {
			t.Fatalf("Rotate(other) failed: %v", err)
		}
	}
	if err := other.Seal(); err != nil {
		t.Fatalf("Seal(other) failed: %v", err)
	}
	foreign := other.SealedRootKeyData()
	if foreign.Epoch <= own.Epoch {
		t.Fatalf("foreign epoch %d is not above own epoch %d", foreign.Epoch, own.Epoch)
	}

	rec := &verifiedEpochRecorder{}
	b := MustNewBarrier(verifiedEpochCountingOffConfig(rec))
	if err := b.SetSealedRootKey(cloneSealedRootKey(foreign)); err != nil {
		t.Fatalf("SetSealedRootKey(foreign) failed: %v", err)
	}
	if err := b.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal(foreign) failed: %v", err)
	}
	if !slices.Equal(rec.verified, []uint64{foreign.Epoch}) {
		t.Fatalf("VerifiedEpochHook saw %v, want the foreign epoch [%d]", rec.verified, foreign.Epoch)
	}
}

// TestBarrier_VerifiedEpochHook_SaltIdentifiesRootKey covers #1702: the
// documented way for an embedder to keep a foreign blob's epoch out of its
// durable floor. The blob's Salt is fixed for the life of a root key (it
// survives Rotate, Seal and Unseal), and differs for another barrier that
// shares the DeploymentID and wrapping credential, so a hook gated on the
// Salt captured before Unseal advances the floor for its own blob only.
func TestBarrier_VerifiedEpochHook_SaltIdentifiesRootKey(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	defer s.Close()

	own := MustNewBarrier(verifiedEpochCountingOffConfig(&verifiedEpochRecorder{}))
	if err := own.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize(own) failed: %v", err)
	}
	identity := slices.Clone(own.SealedRootKeyData().Salt)
	if _, err := own.Rotate(ctx); err != nil {
		t.Fatalf("Rotate(own) failed: %v", err)
	}
	if err := own.Seal(); err != nil {
		t.Fatalf("Seal(own) failed: %v", err)
	}
	ownBlob := cloneSealedRootKey(own.SealedRootKeyData())
	if !slices.Equal(ownBlob.Salt, identity) {
		t.Fatal("Rotate changed the blob's Salt; it cannot identify the root key")
	}

	other := MustNewBarrier(verifiedEpochCountingOffConfig(&verifiedEpochRecorder{}))
	if err := other.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize(other) failed: %v", err)
	}
	for range 3 {
		if _, err := other.Rotate(ctx); err != nil {
			t.Fatalf("Rotate(other) failed: %v", err)
		}
	}
	if err := other.Seal(); err != nil {
		t.Fatalf("Seal(other) failed: %v", err)
	}
	foreign := cloneSealedRootKey(other.SealedRootKeyData())
	if slices.Equal(foreign.Salt, identity) {
		t.Fatal("a foreign barrier's blob carries this root key's Salt")
	}

	// The embedder's floor record, advanced only for the recorded identity.
	for _, tc := range []struct {
		name    string
		blob    *SealedRootKey
		advance bool
	}{
		{"own", ownBlob, true},
		{"foreign", foreign, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var floor uint64
			var loaded []byte
			cfg := verifiedEpochCountingOffConfig(&verifiedEpochRecorder{})
			cfg.VerifiedEpochHook = func(epoch uint64) {
				if slices.Equal(loaded, identity) && epoch > floor {
					floor = epoch
				}
			}
			b := MustNewBarrier(cfg)
			blob := cloneSealedRootKey(tc.blob)
			loaded = slices.Clone(blob.Salt)
			if err := b.SetSealedRootKey(blob); err != nil {
				t.Fatalf("SetSealedRootKey failed: %v", err)
			}
			if err := b.Unseal(ctx, s, Credentials{}); err != nil {
				t.Fatalf("Unseal failed: %v", err)
			}
			if got := floor > 0; got != tc.advance {
				t.Fatalf("floor advanced = %v (floor %d), want %v", got, floor, tc.advance)
			}
		})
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
	if _, err := b.Rotate(ctx); !errors.Is(err, ErrEpochExhausted) {
		t.Fatalf("Rotate at MaxUint64 = %v, want ErrEpochExhausted", err)
	}
	if !slices.Equal(rec.persisted, persisted) {
		t.Fatalf("Rotate at MaxUint64 persisted %v, want nothing beyond %v", rec.persisted, persisted)
	}
	if got := b.CurrentEpoch(); got != math.MaxUint64 {
		t.Fatalf("epoch after a refused rotation = %d, want MaxUint64", got)
	}
	if !slices.Equal(rec.verified, []uint64{math.MaxUint64}) {
		t.Fatalf("VerifiedEpochHook saw %v, want only MaxUint64", rec.verified)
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
	if !slices.Equal(rec.verified, []uint64{math.MaxUint64}) {
		t.Fatalf("VerifiedEpochHook saw %v, want only MaxUint64", rec.verified)
	}
	if _, err := b.Encrypt(nil, []byte("no budget")); err == nil {
		t.Fatal("Encrypt succeeded under an epoch whose invocation budget is unknown and cannot rotate")
	}
}
