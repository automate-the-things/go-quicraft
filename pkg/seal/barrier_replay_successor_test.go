package seal

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
)

// TestReplayedBlobReusesSuccessorKey pins what BarrierConfig.MinEpoch and
// docs/seal-barrier/user.md ("Set MinEpoch") say a replayed sealed blob
// costs: loading it grants no budget for the epoch it names; with the default
// counter Unseal rotates to that epoch's successor, and the successor's key is
// the very key the barrier used before the rollback, now counted from zero.
// It also pins the ordering the docs require of the StatePersister: a rotation
// whose persist fails installs nothing, so a persister that advances the
// protected current-epoch record before returning never lags the live epoch.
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
	rcfg := DefaultBarrierConfig(1)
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
	// that key, which only a MinEpoch at the current epoch (4) prevents.
	if _, err := victim.Encrypt(nil, []byte("second sequence")); err != nil {
		t.Fatalf("Encrypt after replay: %v", err)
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

// TestEpochRecorderSeesOnlyAuthenticatedEpochs pins the hook the docs tell an
// embedder to advance its protected MinEpoch record from. The StatePersister
// also receives the blob as loaded after a failed unseal, whose epoch no root
// key has checked; a floor raised from that would let anyone who can write the
// blob lock the node out. EpochRecorder must see only an epoch the barrier
// has authenticated, after the blob naming it is durable, and a recorder that
// fails must leave nothing installed.
func TestEpochRecorderSeesOnlyAuthenticatedEpochs(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	icfg := testBarrierConfig(1)
	orig := MustNewBarrier(icfg)
	if err := orig.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	genuine := cloneSealedRootKey(orig.SealedRootKeyData())

	var persisted []uint64
	var recorded []uint64
	var recordErr error
	cfg := DefaultBarrierConfig(1)
	cfg.StatePersister = func(sk *SealedRootKey) error {
		persisted = append(persisted, sk.Epoch)
		return nil
	}
	cfg.EpochRecorder = func(epoch uint64) error {
		if len(persisted) == 0 || persisted[len(persisted)-1] != epoch {
			t.Errorf("EpochRecorder(%d) before a blob naming it was persisted (persisted %v)", epoch, persisted)
		}
		recorded = append(recorded, epoch)
		return recordErr
	}

	// A blob whose epoch was raised on disk, then a wrong credential: the
	// failed unseal persists its backoff through the StatePersister, with the
	// forged epoch, and must not reach the recorder.
	forged := cloneSealedRootKey(genuine)
	forged.Epoch = 1000
	forged.KnownEpochs = append(append([]uint64(nil), forged.KnownEpochs...), 1000)
	victim := MustNewBarrier(cfg)
	if err := victim.SetSealedRootKey(forged); err != nil {
		t.Fatalf("SetSealedRootKey(forged): %v", err)
	}
	wrong, err := newTestStrategy([]byte("not-the-passphrase"))
	if err != nil {
		t.Fatalf("newTestStrategy: %v", err)
	}
	t.Cleanup(func() { _ = wrong.Close() })
	if err := victim.Unseal(ctx, wrong, Credentials{}); err == nil {
		t.Fatal("Unseal with the wrong passphrase succeeded")
	}
	if len(persisted) == 0 || persisted[len(persisted)-1] != 1000 {
		t.Fatalf("persisted epochs = %v; the failed unseal must persist its backoff with the loaded blob", persisted)
	}
	if len(recorded) != 0 {
		t.Fatalf("EpochRecorder saw %v from an unauthenticated blob", recorded)
	}

	// A genuine unseal records the authenticated epoch, then the epoch the
	// restart rotation moves to.
	persisted, recorded = nil, nil
	good := MustNewBarrier(cfg)
	if err := good.SetSealedRootKey(cloneSealedRootKey(genuine)); err != nil {
		t.Fatalf("SetSealedRootKey(genuine): %v", err)
	}
	if err := good.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal(genuine): %v", err)
	}
	if want := []uint64{genuine.Epoch, genuine.Epoch + 1}; !slices.Equal(recorded, want) {
		t.Fatalf("recorded = %v, want %v", recorded, want)
	}

	// A recorder that fails aborts the rotation with nothing installed.
	recordErr = errors.New("protected record not advanced")
	before := good.CurrentEpoch()
	if _, err := good.Rotate(ctx); !errors.Is(err, recordErr) {
		t.Fatalf("Rotate with failing recorder = %v, want %v", err, recordErr)
	}
	if got := good.CurrentEpoch(); got != before {
		t.Fatalf("epoch after failed record = %d, want %d (nothing installed)", got, before)
	}
}
