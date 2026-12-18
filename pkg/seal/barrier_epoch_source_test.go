package seal

import (
	"context"
	"errors"
	"testing"
)

// forgedHigherEpoch returns a copy of sealed that names epoch, with a
// StateMAC no root key produced.
func forgedHigherEpoch(sealed *SealedRootKey, epoch uint64) *SealedRootKey {
	f := cloneSealedRootKey(sealed)
	f.Epoch = epoch
	f.KnownEpochs = append(f.KnownEpochs, epoch)
	f.StateMAC = make([]byte, len(sealed.StateMAC))
	for i := range f.StateMAC {
		f.StateMAC[i] = 0xA5
	}
	return f
}

// TestRotateEpochIsRecordSourceOnlyAfterFreshUnseal pins what
// BarrierConfig.MinEpoch, SECURITY.md and docs/seal-barrier/user.md say about
// the epoch Rotate returns (#1662, #1665): SetSealedRootKey on an unsealed
// software barrier adopts a blob's epoch without verifying its StateMAC, and
// the next Rotate names that epoch's successor and stamps a valid MAC over it,
// so that return is a source for the MinEpoch record only after a fresh Unseal
// has verified the loaded state. Seal followed by Unseal is that verification:
// it refuses the unauthenticated blob. Under NoneStrategy Unseal verifies no
// StateMAC, and Rotate refuses the barrier, so neither is a source.
func TestRotateEpochIsRecordSourceOnlyAfterFreshUnseal(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultBarrierConfig(1)
	cfg.StatePersister = func(*SealedRootKey) error { return nil }
	b := MustNewBarrier(cfg)
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	if err := b.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if _, err := b.Rotate(ctx); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	genuine := cloneSealedRootKey(b.SealedRootKeyData())
	forged := forgedHigherEpoch(genuine, 50)

	// Live reload: the unsealed barrier adopts the forged epoch unverified.
	if err := b.SetSealedRootKey(cloneSealedRootKey(forged)); err != nil {
		t.Fatalf("SetSealedRootKey(forged) on an unsealed barrier = %v, want nil (no MAC check)", err)
	}
	if got := b.CurrentEpoch(); got != 50 {
		t.Fatalf("epoch after live reload = %d, want 50", got)
	}
	ep, err := b.Rotate(ctx)
	if err != nil {
		t.Fatalf("Rotate after live reload: %v", err)
	}
	if ep != 51 {
		t.Fatalf("Rotate after live reload = %d, want 51 (successor of the unverified epoch)", ep)
	}

	// A fresh verification refuses the unauthenticated blob.
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	fresh := MustNewBarrier(cfg)
	if err := fresh.SetSealedRootKey(cloneSealedRootKey(forged)); err != nil {
		t.Fatalf("SetSealedRootKey(forged) on a new barrier: %v", err)
	}
	if err := fresh.Unseal(ctx, s, Credentials{}); !errors.Is(err, ErrSealedStateUnauthenticated) {
		t.Fatalf("Unseal(forged) = %v, want ErrSealedStateUnauthenticated", err)
	}

	// NoneStrategy: Unseal adopts a forged epoch without a MAC check, and
	// Rotate refuses the barrier.
	ncfg := DefaultBarrierConfig(1)
	ncfg.StatePersister = func(*SealedRootKey) error { return nil }
	nb := MustNewBarrier(ncfg)
	if err := nb.Initialize(ctx, NewNoneStrategy(), Credentials{}); err != nil {
		t.Fatalf("Initialize(NoneStrategy): %v", err)
	}
	nforged := forgedHigherEpoch(nb.SealedRootKeyData(), 40)
	nr := MustNewBarrier(ncfg)
	if err := nr.SetSealedRootKey(nforged); err != nil {
		t.Fatalf("SetSealedRootKey(forged, NoneStrategy): %v", err)
	}
	if err := nr.Unseal(ctx, NewNoneStrategy(), Credentials{}); err != nil {
		t.Fatalf("Unseal(forged, NoneStrategy) = %v, want nil (no MAC check)", err)
	}
	if got := nr.CurrentEpoch(); got != 40 {
		t.Fatalf("NoneStrategy epoch after Unseal(forged) = %d, want 40", got)
	}
	if _, err := nr.Rotate(ctx); !errors.Is(err, ErrHardwareMode) {
		t.Fatalf("Rotate(NoneStrategy) = %v, want ErrHardwareMode", err)
	}
}
