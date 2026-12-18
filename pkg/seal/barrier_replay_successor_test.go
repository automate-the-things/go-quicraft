package seal

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

// TestReplayedBlobReusesSuccessorKey pins what BarrierConfig.MinEpoch and
// docs/seal-barrier/user.md ("Set MinEpoch") say a replayed sealed blob
// costs: loading it grants no budget for the epoch it names; with the default
// counter Unseal rotates to that epoch's successor, and the successor's key is
// the very key the barrier used before the rollback, now counted from zero:
// the full InvocationLimit again, with an empty nonce tracker.
// It also pins that a rotation whose persist fails installs nothing, so the
// epoch a successful Rotate returns is the one the barrier writes under.
func TestReplayedBlobReusesSuccessorKey(t *testing.T) {
	ctx := context.Background()
	var blobs []*SealedRootKey
	cfg := DefaultBarrierConfig(1)
	cfg.StatePersister = func(s *SealedRootKey) error {
		blobs = append(blobs, cloneSealedRootKey(s))
		return nil
	}
	orig := MustNewBarrier(cfg)
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	if err := orig.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	for orig.CurrentEpoch() < 2 {
		if _, err := orig.Rotate(ctx); err != nil {
			t.Fatalf("Rotate: %v", err)
		}
	}
	replayed := cloneSealedRootKey(orig.SealedRootKeyData())
	if replayed.Epoch != 2 {
		t.Fatalf("captured blob epoch = %d, want 2", replayed.Epoch)
	}
	if _, err := orig.Rotate(ctx); err != nil {
		t.Fatalf("Rotate to 3: %v", err)
	}
	plaintext := []byte("written under epoch 3 before the rollback")
	ct3, epoch, err := orig.EncryptWithEpoch(nil, plaintext)
	if err != nil || epoch != 3 {
		t.Fatalf("EncryptWithEpoch = epoch %d, %v; want epoch 3", epoch, err)
	}
	if _, err := orig.Rotate(ctx); err != nil {
		t.Fatalf("Rotate to 4: %v", err)
	}

	// The attacker restores the genuine epoch-2 blob. With no floor it loads,
	// and Unseal rotates to epoch 3: the successor of the replayed epoch.
	const replayLimit = 4
	rcfg := DefaultBarrierConfig(1)
	rcfg.InvocationLimit = replayLimit
	rcfg.StatePersister = func(*SealedRootKey) error { return nil }
	victim := MustNewBarrier(rcfg)
	if err := victim.SetSealedRootKey(replayed); err != nil {
		t.Fatalf("SetSealedRootKey(replayed): %v", err)
	}
	if err := victim.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal(replayed): %v", err)
	}
	if got := victim.CurrentEpoch(); got != 3 {
		t.Fatalf("epoch after replay = %d, want 3 (successor of the replayed epoch)", got)
	}
	// The successor's key is the one already used before the rollback: the
	// pre-rollback epoch-3 ciphertext authenticates under it.
	pt, err := victim.Decrypt(nil, ct3)
	if err != nil {
		t.Fatalf("Decrypt(pre-rollback epoch-3 ciphertext) = %v; the successor key must be the reused key", err)
	}
	if !bytes.Equal(pt, plaintext) {
		t.Fatal("decrypted plaintext differs")
	}
	// And it encrypts again from a fresh count: a second nonce sequence under
	// that key, which only a MinEpoch at the current epoch (4) prevents. The
	// successor's budget is the full InvocationLimit again, with an empty
	// nonce tracker: exactly replayLimit encryptions succeed, the next fails.
	if got := victim.InvocationCounter().Count(); got != 0 {
		t.Fatalf("invocation count of the successor after replay = %d, want 0", got)
	}
	nt := victim.NonceTracker()
	if nt == nil || !nt.IsEnabled() {
		t.Fatal("default barrier must track nonces")
	}
	if got := nt.Count(); got != 0 {
		t.Fatalf("tracked nonces after replay = %d, want 0", got)
	}
	for i := range replayLimit {
		if _, err := victim.Encrypt(nil, []byte("second sequence")); err != nil {
			t.Fatalf("Encrypt %d of %d after replay: %v; the successor must get the full budget", i+1, replayLimit, err)
		}
	}
	if got := victim.InvocationCounter().Count(); got != replayLimit {
		t.Fatalf("invocation count after the full budget = %d, want %d", got, replayLimit)
	}
	if got := nt.Count(); got != replayLimit {
		t.Fatalf("tracked nonces after the full budget = %d, want %d", got, replayLimit)
	}
	if _, err := victim.Encrypt(nil, []byte("past the budget")); !errors.Is(err, ErrInvocationLimitExceeded) {
		t.Fatalf("Encrypt past the successor's budget = %v, want ErrInvocationLimitExceeded", err)
	}
	fcfg := DefaultBarrierConfig(1)
	fcfg.MinEpoch = 4
	if err := MustNewBarrier(fcfg).SetSealedRootKey(cloneSealedRootKey(replayed)); !errors.Is(err, ErrSealedEpochRollback) {
		t.Fatalf("SetSealedRootKey(replayed, floor=current 4) = %v, want ErrSealedEpochRollback", err)
	}

	// A rotation whose persist fails installs nothing: writes under a new
	// epoch begin only after the persister (and the record it advances) succeeds.
	failErr := errors.New("protected record not advanced")
	failing := false
	pcfg := DefaultBarrierConfig(1)
	pcfg.StatePersister = func(*SealedRootKey) error {
		if failing {
			return failErr
		}
		return nil
	}
	strict := MustNewBarrier(pcfg)
	if err := strict.SetSealedRootKey(cloneSealedRootKey(blobs[len(blobs)-1])); err != nil {
		t.Fatalf("SetSealedRootKey(current): %v", err)
	}
	if err := strict.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal(current): %v", err)
	}
	failing = true
	before := strict.CurrentEpoch()
	if _, err := strict.Rotate(ctx); !errors.Is(err, failErr) {
		t.Fatalf("Rotate with failing persister = %v, want %v", err, failErr)
	}
	if got := strict.CurrentEpoch(); got != before {
		t.Fatalf("epoch after failed persist = %d, want %d (nothing installed)", got, before)
	}
}
