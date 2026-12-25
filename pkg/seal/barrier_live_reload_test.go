package seal

import (
	"context"
	"errors"
	"maps"
	"math"
	"testing"
)

// newMaxEpochBarrier returns an unsealed barrier whose epoch is the largest
// value an epoch can hold, and a pointer to the number of times its state
// persister ran.
func newMaxEpochBarrier(t *testing.T) (*Barrier, *int) {
	t.Helper()
	ctx := context.Background()
	persists := new(int)
	cfg := DefaultBarrierConfig(1)
	cfg.StatePersister = func(*SealedRootKey) error {
		*persists++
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
	return b, persists
}

// TestRotateRefusesTheMaximumEpoch pins that a barrier whose epoch is the
// largest value an epoch can hold refuses to rotate: there is no next epoch,
// so no key is derived and no state is persisted.
func TestRotateRefusesTheMaximumEpoch(t *testing.T) {
	ctx := context.Background()
	b, persists := newMaxEpochBarrier(t)
	before := *persists
	beforeState := cloneSealedRootKey(b.SealedRootKeyData())

	next, err := b.Rotate(ctx)
	if !errors.Is(err, ErrInvalidSealedEpoch) {
		t.Fatalf("Rotate at the maximum epoch = (%d, %v), want ErrInvalidSealedEpoch", next, err)
	}
	if *persists != before {
		t.Fatalf("Rotate at the maximum epoch persisted state %d time(s)", *persists-before)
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

// TestRotateAtTheMaximumEpochWithAFullEpochSet pins the order of the two
// refusals: a barrier at the largest epoch that also names MaxKnownEpochs
// epochs reports ErrInvalidSealedEpoch, which no purge can clear, and not
// ErrKnownEpochsExhausted, which tells the caller to purge and retry.
func TestRotateAtTheMaximumEpochWithAFullEpochSet(t *testing.T) {
	ctx := context.Background()
	b, persists := newMaxEpochBarrier(t)
	fillKnownEpochsToBound(t, b)
	before := *persists
	knownBefore := maps.Clone(b.knownEpochs)
	if len(knownBefore) != MaxKnownEpochs {
		t.Fatalf("fixture: %d known epochs, want %d", len(knownBefore), MaxKnownEpochs)
	}

	next, err := b.Rotate(ctx)
	if !errors.Is(err, ErrInvalidSealedEpoch) || errors.Is(err, ErrKnownEpochsExhausted) {
		t.Fatalf("Rotate at the maximum epoch with a full epoch set = (%d, %v), want ErrInvalidSealedEpoch", next, err)
	}
	if next != 0 {
		t.Fatalf("refused Rotate returned epoch %d, want 0", next)
	}
	if *persists != before {
		t.Fatalf("refused Rotate persisted state %d time(s)", *persists-before)
	}
	if got := b.CurrentEpoch(); got != math.MaxUint64 {
		t.Fatalf("epoch after the refused Rotate = %d, want the maximum", got)
	}
	if got := b.knownEpochs; !maps.Equal(got, knownBefore) {
		t.Fatalf("refused Rotate changed the known epochs: %d before, %d after", len(knownBefore), len(got))
	}
}

// TestRotateAtTheMaximumEpochRefusesBeforeOpeningTheRootKey pins that the
// refusal at the largest epoch comes before the root key is opened: with a
// context already cancelled, Rotate still reports ErrInvalidSealedEpoch, not
// the cancellation the opening would return.
func TestRotateAtTheMaximumEpochRefusesBeforeOpeningTheRootKey(t *testing.T) {
	b, persists := newMaxEpochBarrier(t)
	before := *persists
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	next, err := b.Rotate(ctx)
	if !errors.Is(err, ErrInvalidSealedEpoch) || errors.Is(err, context.Canceled) {
		t.Fatalf("Rotate at the maximum epoch with a cancelled context = (%d, %v), want ErrInvalidSealedEpoch", next, err)
	}
	if *persists != before {
		t.Fatalf("refused Rotate persisted state %d time(s)", *persists-before)
	}
}
