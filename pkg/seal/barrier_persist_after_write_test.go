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
	"bytes"
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
)

// errStoredThenFailed is what a persister returns after it already wrote the
// blob: a lost acknowledgement, a failed fsync of the directory, a timeout
// after the store accepted the write.
var errStoredThenFailed = errors.New("stored, then the acknowledgement was lost")

// writeThenFailPersister stores every blob in store and, while armed, returns
// errStoredThenFailed after storing it. Each armed call consumes one arming.
func writeThenFailPersister(t *testing.T, store *fenceStore, armed *atomic.Int32) StatePersister {
	return func(sealed *SealedRootKey) error {
		store.save(t, sealed)
		if armed.Add(-1) >= 0 {
			return errStoredThenFailed
		}
		armed.Store(0)
		return nil
	}
}

// persistAfterWriteBarrier loads the stored state into a barrier whose
// persister is writeThenFailPersister.
func persistAfterWriteBarrier(t *testing.T, deploymentID uint64, store *fenceStore, armed *atomic.Int32) *Barrier {
	t.Helper()
	cfg := DefaultBarrierConfig(deploymentID)
	cfg.StatePersister = writeThenFailPersister(t, store, armed)
	b := MustNewBarrier(cfg)
	if err := b.SetSealedRootKey(store.read(t)); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}
	return b
}

func requirePersistOp(t *testing.T, err error, op string) {
	t.Helper()
	var spe *StatePersistError
	if !errors.As(err, &spe) {
		t.Fatalf("got %v, want a *StatePersistError with Op %q", err, op)
	}
	if spe.Op != op {
		t.Fatalf("StatePersistError.Op = %q, want %q", spe.Op, op)
	}
	if !errors.Is(err, errStoredThenFailed) {
		t.Fatalf("StatePersistError does not wrap the persister's error: %v", err)
	}
}

// TestPersistAfterWriteClaimRetryOnSameBarrier: a claim the persister stored
// before failing leaves the barrier sealed; calling Unseal again on the SAME
// barrier writes the same claim again before anything else and unseals.
func TestPersistAfterWriteClaimRetryOnSameBarrier(t *testing.T) {
	captureLogs(t)
	store := bootstrapFenced(t, 201)
	original := store.read(t)
	before := original.LoadGeneration

	var armed atomic.Int32
	armed.Store(1)
	persist := writeThenFailPersister(t, store, &armed)
	var writes []*SealedRootKey
	cfg := DefaultBarrierConfig(201)
	cfg.StatePersister = func(sealed *SealedRootKey) error {
		writes = append(writes, sealed)
		return persist(sealed)
	}
	b := MustNewBarrier(cfg)
	if err := b.SetSealedRootKey(store.read(t)); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}

	err := b.Unseal(context.Background(), testStrategy(t), Credentials{})
	requirePersistOp(t, err, "claim")
	if !b.IsSealed() {
		t.Fatal("a barrier whose claim persist failed must stay sealed")
	}
	if got := store.read(t).LoadGeneration; got != before+1 {
		t.Fatalf("stored LoadGeneration = %d, want %d (the persister wrote the claim)", got, before+1)
	}

	writes = nil
	if err := b.Unseal(context.Background(), testStrategy(t), Credentials{}); err != nil {
		t.Fatalf("Unseal retried on the same barrier: %v", err)
	}
	// The rotation that follows the claim carries the claimed generation too, so
	// only the first write, still at the original epoch, shows the claim itself.
	if len(writes) == 0 {
		t.Fatal("the retried Unseal wrote nothing; it must write the claim again")
	}
	if got := writes[0]; got.Epoch != original.Epoch || got.LoadGeneration != before+1 {
		t.Fatalf("first write of the retry has epoch %d and generation %d, want the claim: epoch %d, generation %d",
			got.Epoch, got.LoadGeneration, original.Epoch, before+1)
	}
	if b.IsSuperseded() {
		t.Fatal("the retried Unseal must not supersede the barrier")
	}
	if got, want := b.LoadGeneration(), store.read(t).LoadGeneration; got != want {
		t.Fatalf("LoadGeneration = %d, stored %d; the retry must claim the stored generation", got, want)
	}
	if got := b.LoadGeneration(); got != before+1 {
		t.Fatalf("LoadGeneration = %d after the retry, want %d (the generation of the failed claim)", got, before+1)
	}
	if _, err := b.Encrypt(nil, []byte("after retry")); err != nil {
		t.Fatalf("Encrypt after the retried Unseal: %v", err)
	}
}

// TestPersistAfterWriteFirstClaimReloadAdopts: a barrier whose first claim the
// persister stored before failing has claimed no generation, so it adopts the
// stored blob when it is loaded again and claims the generation above it.
func TestPersistAfterWriteFirstClaimReloadAdopts(t *testing.T) {
	captureLogs(t)
	store := bootstrapFenced(t, 202)

	var armed atomic.Int32
	armed.Store(1)
	b := persistAfterWriteBarrier(t, 202, store, &armed)
	requirePersistOp(t, b.Unseal(context.Background(), testStrategy(t), Credentials{}), "claim")

	stored := store.read(t)
	if err := b.SetSealedRootKey(stored); err != nil {
		t.Fatalf("reloading the stored claim: %v", err)
	}
	if b.IsSuperseded() {
		t.Fatal("a barrier that never claimed a generation must not be superseded by the reload")
	}
	if err := b.Unseal(context.Background(), testStrategy(t), Credentials{}); err != nil {
		t.Fatalf("Unseal after the reload: %v", err)
	}
	if got, want := b.LoadGeneration(), stored.LoadGeneration+1; got != want {
		t.Fatalf("LoadGeneration = %d after the reload, want %d", got, want)
	}
	if _, err := b.Encrypt(nil, []byte("after reload")); err != nil {
		t.Fatalf("Encrypt after the reload: %v", err)
	}
}

// TestPersistAfterWriteLaterClaimReloadSupersedes: on a barrier that claimed a
// generation earlier in the process, loading the stored blob again after a
// claim that was stored and then failed finds a generation above the barrier's
// own and supersedes it; a fresh process loading the same blob unseals.
func TestPersistAfterWriteLaterClaimReloadSupersedes(t *testing.T) {
	captureLogs(t)
	store := bootstrapFenced(t, 202)

	var armed atomic.Int32
	b := persistAfterWriteBarrier(t, 202, store, &armed)
	if err := b.Unseal(context.Background(), testStrategy(t), Credentials{}); err != nil {
		t.Fatalf("first Unseal: %v", err)
	}
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	armed.Store(1)
	requirePersistOp(t, b.Unseal(context.Background(), testStrategy(t), Credentials{}), "claim")

	err := b.SetSealedRootKey(store.read(t))
	if !errors.Is(err, ErrBarrierSuperseded) {
		t.Fatalf("reloading the stored claim returned %v, want ErrBarrierSuperseded", err)
	}
	if !b.IsSuperseded() {
		t.Fatal("the reloaded barrier must report itself superseded")
	}

	restarted := fenceBarrier(t, 202, store)
	if err := restarted.Unseal(context.Background(), testStrategy(t), Credentials{}); err != nil {
		t.Fatalf("Unseal in a restarted process: %v", err)
	}
	if _, err := restarted.Encrypt(nil, []byte("restarted")); err != nil {
		t.Fatalf("Encrypt in a restarted process: %v", err)
	}
}

// TestPersistAfterWriteRotateRestartReadsOldEpoch: a rotation the persister
// stored before failing leaves the barrier on its old epoch, and the stored
// blob names the new one. A restart from that blob still opens and reads the
// data written under the old epoch, before and after the failed rotation.
func TestPersistAfterWriteRotateRestartReadsOldEpoch(t *testing.T) {
	captureLogs(t)
	store := bootstrapFenced(t, 203)

	var armed atomic.Int32
	b := persistAfterWriteBarrier(t, 203, store, &armed)
	if err := b.Unseal(context.Background(), testStrategy(t), Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	oldEpoch := b.CurrentEpoch()
	plainBefore := []byte("written before the failed rotate")
	ctBefore, err := b.Encrypt(nil, plainBefore)
	if err != nil {
		t.Fatalf("Encrypt before rotate: %v", err)
	}

	armed.Store(1)
	_, err = b.Rotate(context.Background())
	requirePersistOp(t, err, "rotate")
	if got := b.CurrentEpoch(); got != oldEpoch {
		t.Fatalf("CurrentEpoch after the failed rotate = %d, want %d", got, oldEpoch)
	}
	stored := store.read(t)
	if stored.Epoch != oldEpoch+1 {
		t.Fatalf("stored Epoch = %d, want %d (the persister wrote the rotation)", stored.Epoch, oldEpoch+1)
	}
	if !slices.Contains(stored.KnownEpochs, oldEpoch) {
		t.Fatalf("stored KnownEpochs %v lost the old epoch %d", stored.KnownEpochs, oldEpoch)
	}
	plainAfter := []byte("written after the failed rotate")
	ctAfter, err := b.Encrypt(nil, plainAfter)
	if err != nil {
		t.Fatalf("Encrypt after the failed rotate: %v", err)
	}

	restarted := fenceBarrier(t, 203, store)
	if err := restarted.Unseal(context.Background(), testStrategy(t), Credentials{}); err != nil {
		t.Fatalf("Unseal from the stored blob: %v", err)
	}
	for _, c := range []struct {
		name  string
		ct    []byte
		plain []byte
	}{{"before", ctBefore, plainBefore}, {"after", ctAfter, plainAfter}} {
		got, err := restarted.Decrypt(nil, c.ct)
		if err != nil {
			t.Fatalf("Decrypt of the old-epoch frame written %s the failed rotate: %v", c.name, err)
		}
		if !bytes.Equal(got, c.plain) {
			t.Fatalf("Decrypt %s: got %q, want %q", c.name, got, c.plain)
		}
	}
}

// TestPersistAfterWritePurgeKeepsKeys: a purge the persister stored before
// failing drops no key from the live barrier, and the next successful Rotate
// writes the full epoch set back.
func TestPersistAfterWritePurgeKeepsKeys(t *testing.T) {
	captureLogs(t)
	store := bootstrapFenced(t, 204)

	var armed atomic.Int32
	b := persistAfterWriteBarrier(t, 204, store, &armed)
	if err := b.Unseal(context.Background(), testStrategy(t), Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	oldEpoch := b.CurrentEpoch()
	plain := []byte("old epoch data")
	ct, err := b.Encrypt(nil, plain)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	newEpoch, err := b.Rotate(context.Background())
	if err != nil {
		t.Fatalf("Rotate: %v", err)
	}

	armed.Store(1)
	_, err = b.PurgeEpochsBefore(context.Background(), newEpoch)
	requirePersistOp(t, err, "purge")
	if slices.Contains(store.read(t).KnownEpochs, oldEpoch) {
		t.Fatalf("stored KnownEpochs still names epoch %d; the persister should have written the purge", oldEpoch)
	}
	got, err := b.Decrypt(nil, ct)
	if err != nil {
		t.Fatalf("Decrypt of epoch %d after the failed purge: %v", oldEpoch, err)
	}
	if !bytes.Equal(got, plain) {
		t.Fatalf("Decrypt: got %q, want %q", got, plain)
	}

	if _, err := b.Rotate(context.Background()); err != nil {
		t.Fatalf("Rotate after the failed purge: %v", err)
	}
	if known := store.read(t).KnownEpochs; !slices.Contains(known, oldEpoch) {
		t.Fatalf("stored KnownEpochs %v after the next Rotate, want epoch %d written back", known, oldEpoch)
	}
}
