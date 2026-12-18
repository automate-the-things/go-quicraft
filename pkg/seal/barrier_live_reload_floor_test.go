package seal

import (
	"context"
	"testing"
)

// TestLiveReloadEpochIsNotAnIndependentFloor pins the live-reload limit that
// BarrierConfig.MinEpoch, SECURITY.md and docs/seal-barrier/user.md ("Set
// MinEpoch") document: SetSealedRootKey on an unsealed barrier adopts the
// blob's epoch without verifying its StateMAC (only Unseal verifies it), and
// Rotate rotates from that epoch and restamps the state with a valid MAC. The
// epoch Rotate returns after a live reload is therefore not established
// independently of the blob, and raising a protected record from it can push
// the floor past the genuine state.
func TestLiveReloadEpochIsNotAnIndependentFloor(t *testing.T) {
	ctx := context.Background()
	var persisted *SealedRootKey
	cfg := DefaultBarrierConfig(1)
	cfg.StatePersister = func(s *SealedRootKey) error {
		persisted = cloneSealedRootKey(s)
		return nil
	}
	b := MustNewBarrier(cfg)
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	if err := b.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	genuine := b.CurrentEpoch()

	// An unverified blob: a genuine one edited to name a far higher epoch,
	// with no MAC over the edit.
	const jump = 5
	forged := cloneSealedRootKey(b.SealedRootKeyData())
	forged.Epoch = genuine + jump
	forged.KnownEpochs = append(forged.KnownEpochs, forged.Epoch)
	forged.StateMAC = nil

	// Sealed and unsealed again, the barrier refuses it: Unseal verifies the MAC.
	probe := MustNewBarrier(DefaultBarrierConfig(1))
	if err := probe.SetSealedRootKey(cloneSealedRootKey(forged)); err != nil {
		t.Fatalf("SetSealedRootKey(forged) on a fresh barrier: %v", err)
	}
	if err := probe.Unseal(ctx, s, Credentials{}); err == nil {
		t.Fatal("Unseal must refuse a blob whose epoch was edited without a MAC")
	}

	// Loaded into the unsealed barrier, it is adopted without that check.
	if err := b.SetSealedRootKey(forged); err != nil {
		t.Fatalf("SetSealedRootKey(forged) on an unsealed barrier: %v", err)
	}
	if got := b.CurrentEpoch(); got != genuine+jump {
		t.Fatalf("epoch after live reload = %d, want %d (adopted unverified)", got, genuine+jump)
	}

	// Rotate rotates from the unverified epoch and restamps the state.
	next, err := b.Rotate(ctx)
	if err != nil {
		t.Fatalf("Rotate after live reload: %v", err)
	}
	if next != genuine+jump+1 {
		t.Fatalf("Rotate after live reload = %d, want %d", next, genuine+jump+1)
	}
	if persisted == nil || persisted.Epoch != next {
		t.Fatalf("persisted state after Rotate does not name epoch %d", next)
	}
	restarted := MustNewBarrier(DefaultBarrierConfig(1))
	if err := restarted.SetSealedRootKey(cloneSealedRootKey(persisted)); err != nil {
		t.Fatalf("SetSealedRootKey(restamped): %v", err)
	}
	if err := restarted.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal(restamped) = %v; Rotate restamps the unverified epoch with a valid MAC", err)
	}
}
