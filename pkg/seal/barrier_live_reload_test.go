package seal

import (
	"context"
	"errors"
	"math"
	"testing"
)

// TestRotateRefusesTheMaximumEpoch pins that a barrier whose epoch is the
// largest value an epoch can hold refuses to rotate: there is no next epoch,
// so no key is derived and no state is persisted.
func TestRotateRefusesTheMaximumEpoch(t *testing.T) {
	ctx := context.Background()
	persists := 0
	cfg := DefaultBarrierConfig(1)
	cfg.StatePersister = func(*SealedRootKey) error {
		persists++
		return nil
	}
	b := MustNewBarrier(cfg)
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	if err := b.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	atMax := cloneSealedRootKey(b.SealedRootKeyData())
	atMax.Epoch = math.MaxUint64
	atMax.KnownEpochs = append(atMax.KnownEpochs, atMax.Epoch)
	atMax.StateMAC = nil
	if err := b.StampSealedStateMAC(ctx, atMax); err != nil {
		t.Fatalf("StampSealedStateMAC: %v", err)
	}
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if err := b.SetSealedRootKey(atMax); err != nil {
		t.Fatalf("SetSealedRootKey(max epoch): %v", err)
	}
	if err := b.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal(max epoch): %v", err)
	}
	if got := b.CurrentEpoch(); got != math.MaxUint64 {
		t.Fatalf("epoch after Unseal = %d, want the maximum", got)
	}
	before := persists
	beforeState := cloneSealedRootKey(b.SealedRootKeyData())

	next, err := b.Rotate(ctx)
	if !errors.Is(err, ErrInvalidSealedEpoch) {
		t.Fatalf("Rotate at the maximum epoch = (%d, %v), want ErrInvalidSealedEpoch", next, err)
	}
	if persists != before {
		t.Fatalf("Rotate at the maximum epoch persisted state %d time(s)", persists-before)
	}
	if got := b.CurrentEpoch(); got != math.MaxUint64 {
		t.Fatalf("epoch after the refused Rotate = %d, want the maximum", got)
	}
	if _, ok := b.ciphers[0]; ok {
		t.Fatal("the refused Rotate installed a cipher for epoch 0")
	}
	after := b.SealedRootKeyData()
	if after.Epoch != beforeState.Epoch || len(after.KnownEpochs) != len(beforeState.KnownEpochs) {
		t.Fatal("the refused Rotate changed the sealed state")
	}
}
