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
	"math"
	"reflect"
	"testing"
	"time"
)

// maxLoadGeneration is the largest generation a blob can name.
const maxLoadGeneration uint64 = math.MaxUint64

// blobsAtGenerations returns authentic blobs of one sealed state that differ
// only in the load generation they name.
func blobsAtGenerations(t *testing.T, s SealingStrategy, generations ...uint64) []*SealedRootKey {
	t.Helper()
	ctx := context.Background()
	b := MustNewBarrier((&reloadStore{}).config())
	if err := b.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	blobs := make([]*SealedRootKey, 0, len(generations))
	for _, generation := range generations {
		blob := cloneSealedRootKey(b.SealedRootKeyData())
		blob.LoadGeneration = generation
		if err := b.StampSealedStateMAC(ctx, blob); err != nil {
			t.Fatalf("StampSealedStateMAC(generation %d): %v", generation, err)
		}
		blobs = append(blobs, blob)
	}
	return blobs
}

// requireClaim loads blob into the sealed barrier b, unseals it and checks the
// generation it claimed in memory and in the store.
func requireClaim(t *testing.T, b *Barrier, store *reloadStore, s SealingStrategy, blob *SealedRootKey, want uint64) {
	t.Helper()
	if err := b.SetSealedRootKey(blob); err != nil {
		t.Fatalf("SetSealedRootKey(generation %d): %v", blob.LoadGeneration, err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal(generation %d): %v", blob.LoadGeneration, err)
	}
	if got := b.LoadGeneration(); got != want {
		t.Fatalf("claimed generation = %d, want %d", got, want)
	}
	if store.stored == nil || store.stored.LoadGeneration != want {
		t.Fatalf("persisted state = %+v, want generation %d", store.stored, want)
	}
}

// requireNoClaim loads blob into the sealed barrier b and checks that Unseal
// refuses it with nothing persisted and the barrier still sealed.
func requireNoClaim(t *testing.T, b *Barrier, store *reloadStore, s SealingStrategy, blob *SealedRootKey) {
	t.Helper()
	if err := b.SetSealedRootKey(blob); err != nil {
		t.Fatalf("SetSealedRootKey(generation %d): %v", blob.LoadGeneration, err)
	}
	generation, writes := b.LoadGeneration(), store.writes
	if err := b.Unseal(context.Background(), s, Credentials{}); !errors.Is(err, ErrInvalidSealedKey) {
		t.Fatalf("Unseal without a next generation = %v, want ErrInvalidSealedKey", err)
	}
	if store.writes != writes {
		t.Fatalf("the refused claim ran the persister %d time(s), want none", store.writes-writes)
	}
	if !b.IsSealed() {
		t.Fatal("the barrier is unsealed after a refused claim")
	}
	if got := b.LoadGeneration(); got != generation {
		t.Fatalf("claimed generation after the refusal = %d, want %d", got, generation)
	}
	if got := b.SealedRootKeyData(); !reflect.DeepEqual(got, blob) {
		t.Fatalf("retained state after the refusal = %+v, want %+v", got, blob)
	}
}

// TestUnsealBoundsTheClaimByTheBlob pins that a blob one below the largest
// generation is claimed at the largest, and that a blob at the largest, which
// has no successor, is refused.
func TestUnsealBoundsTheClaimByTheBlob(t *testing.T) {
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	blobs := blobsAtGenerations(t, s, maxLoadGeneration-1, maxLoadGeneration)

	store := &reloadStore{}
	requireClaim(t, MustNewBarrier(store.config()), store, s, blobs[0], maxLoadGeneration)

	store = &reloadStore{}
	requireNoClaim(t, MustNewBarrier(store.config()), store, s, blobs[1])
}

// TestUnsealBoundsTheClaimByTheBarriersOwn pins the same bound when the
// barrier's own claim is the higher one and the loaded blob is an older state.
func TestUnsealBoundsTheClaimByTheBarriersOwn(t *testing.T) {
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	blobs := blobsAtGenerations(t, s, firstLoadGeneration, maxLoadGeneration-2)
	older, high := blobs[0], blobs[1]

	store := &reloadStore{}
	b := MustNewBarrier(store.config())
	requireClaim(t, b, store, s, high, maxLoadGeneration-1)
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	requireClaim(t, b, store, s, older, maxLoadGeneration)
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	requireNoClaim(t, b, store, s, older)
}

// TestUnsealWithoutAPersisterClaimsNothingAtTheBound pins that a barrier
// without a StatePersister makes no claim, so it unseals a blob at the largest
// generation and holds that one.
func TestUnsealWithoutAPersisterClaimsNothingAtTheBound(t *testing.T) {
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	blob := blobsAtGenerations(t, s, maxLoadGeneration)[0]

	cfg := (&reloadStore{}).config()
	cfg.StatePersister = nil
	b := MustNewBarrier(cfg)
	if err := b.SetSealedRootKey(blob); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	if got := b.LoadGeneration(); got != maxLoadGeneration {
		t.Fatalf("generation = %d, want the loaded %d", got, maxLoadGeneration)
	}
}

// lockedOutCopy returns a copy of blob that is past the brute-force threshold,
// with its last failure one hour after now: a backward clock step. The counters
// are outside the StateMAC, so the copy stays authentic.
func lockedOutCopy(blob *SealedRootKey, now time.Time) *SealedRootKey {
	cp := cloneSealedRootKey(blob)
	cp.FailedAttempts = bruteForceThreshold
	cp.LastFailedUnixNano = now.Add(time.Hour).UnixNano()
	return cp
}

// TestRefusedUnsealWritesNothing pins that an Unseal refused at the largest
// claim leaves the stored state and the write count as they were when the
// loaded blob is older and its last failure lies in the future, and that the
// backoff delay is measured from the re-anchored clock afterwards.
func TestRefusedUnsealWritesNothing(t *testing.T) {
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	now := time.Now()
	blobs := blobsAtGenerations(t, s, firstLoadGeneration, maxLoadGeneration-1)
	older, high := lockedOutCopy(blobs[0], now), blobs[1]

	store := &reloadStore{}
	b := MustNewBarrier(store.config())
	b.timeNow = func() time.Time { return now }
	requireClaim(t, b, store, s, high, maxLoadGeneration)
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	held := cloneSealedRootKey(store.stored)

	requireNoClaim(t, b, store, s, older)
	if !reflect.DeepEqual(store.stored, held) {
		t.Fatalf("stored state after the refusal = %+v, want %+v", store.stored, held)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); !errors.Is(err, ErrUnsealBackoff) {
		t.Fatalf("Unseal within the re-anchored delay = %v, want ErrUnsealBackoff", err)
	}
}

// TestClaimCarriesTheReanchoredClock pins that a backward clock step makes no
// write of its own: the first write of the Unseal is the claim, which carries
// the attempt count and the re-anchored time, and the second is the reset of
// the counters after the success.
func TestClaimCarriesTheReanchoredClock(t *testing.T) {
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	now := time.Now()
	blob := lockedOutCopy(blobsAtGenerations(t, s, firstLoadGeneration)[0], now)

	type write struct {
		Generation     uint64
		FailedAttempts int64
		LastFailed     int64
	}
	var writes []write
	cfg := (&reloadStore{}).config()
	cfg.StatePersister = func(sealed *SealedRootKey) error {
		writes = append(writes, write{sealed.LoadGeneration, sealed.FailedAttempts, sealed.LastFailedUnixNano})
		return nil
	}
	b := MustNewBarrier(cfg)
	b.timeNow = func() time.Time { return now }
	if err := b.SetSealedRootKey(blob); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	claim := blob.LoadGeneration + 1
	want := []write{{claim, bruteForceThreshold, now.UnixNano()}, {claim, 0, 0}}
	if !reflect.DeepEqual(writes, want) {
		t.Fatalf("writes = %+v, want %+v", writes, want)
	}
}

// failUnseal loads blob into the sealed barrier b and makes one counted failed
// attempt, which must reach the store in exactly one write.
func failUnseal(t *testing.T, b *Barrier, store *reloadStore, blob *SealedRootKey) {
	t.Helper()
	wrong, err := newTestStrategy([]byte("another-passphrase"))
	if err != nil {
		t.Fatalf("newTestStrategy: %v", err)
	}
	t.Cleanup(func() { _ = wrong.Close() })
	if err := b.SetSealedRootKey(blob); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}
	writes := store.writes
	if err := b.Unseal(context.Background(), wrong, Credentials{}); !errors.Is(err, ErrDecryptionFailed) {
		t.Fatalf("Unseal with another passphrase = %v, want ErrDecryptionFailed", err)
	}
	if got := store.writes - writes; got != 1 {
		t.Fatalf("the counted failure ran the persister %d time(s), want 1", got)
	}
}

// TestCleanLoadClearsTheFailureTime pins that a blob without a failure time
// clears the one this barrier holds from an earlier attempt: the claim of the
// next Unseal carries no failure time, and no second write has to remove it.
func TestCleanLoadClearsTheFailureTime(t *testing.T) {
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	store := &reloadStore{}
	b, _, clean := store.twoClaims(t, s)
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	failUnseal(t, b, store, cloneSealedRootKey(clean))
	if store.stored.LastFailedUnixNano == 0 || clean.LastFailedUnixNano != 0 {
		t.Fatalf("fixture: failure time %d stored and %d in the clean blob, want one and none",
			store.stored.LastFailedUnixNano, clean.LastFailedUnixNano)
	}

	type write struct {
		Generation     uint64
		FailedAttempts int64
		LastFailed     int64
	}
	var writes []write
	b.config.StatePersister = func(sealed *SealedRootKey) error {
		writes = append(writes, write{sealed.LoadGeneration, sealed.FailedAttempts, sealed.LastFailedUnixNano})
		return nil
	}
	if err := b.SetSealedRootKey(clean); err != nil {
		t.Fatalf("SetSealedRootKey(clean): %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	if want := []write{{clean.LoadGeneration + 1, 0, 0}}; !reflect.DeepEqual(writes, want) {
		t.Fatalf("writes = %+v, want the claim alone, %+v", writes, want)
	}
}

// TestCountedFailureKeepsTheClaim pins that the write of a counted failure
// keeps the generation this barrier claimed when the loaded blob is the same
// sealed state from before that claim: the stored state is the claimed one with
// the new counters, it still unseals, and the delay holds for its next loader.
func TestCountedFailureKeepsTheClaim(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	now := time.Now()
	store := &reloadStore{}
	b, older, newer := store.twoClaims(t, s)
	b.timeNow = func() time.Time { return now }
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}

	failUnseal(t, b, store, lockedOutCopy(older, now))
	want := cloneSealedRootKey(newer)
	want.FailedAttempts = bruteForceThreshold + 1
	want.LastFailedUnixNano = now.UnixNano()
	if !reflect.DeepEqual(store.stored, want) {
		t.Fatalf("stored state after the failure = %+v, want %+v", store.stored, want)
	}

	next := MustNewBarrier((&reloadStore{}).config())
	next.timeNow = func() time.Time { return now }
	if err := next.SetSealedRootKey(store.stored); err != nil {
		t.Fatalf("next barrier SetSealedRootKey: %v", err)
	}
	if err := next.Unseal(ctx, s, Credentials{}); !errors.Is(err, ErrUnsealBackoff) {
		t.Fatalf("next barrier Unseal within the delay = %v, want ErrUnsealBackoff", err)
	}
	next.timeNow = func() time.Time { return now.Add(bruteForceMaxDelay) }
	if err := next.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("next barrier Unseal after the delay: %v", err)
	}
	if got, want := next.LoadGeneration(), newer.LoadGeneration+1; got != want {
		t.Fatalf("next barrier claimed generation %d, want %d", got, want)
	}
}

// TestCountedFailureKeepsTheLoadedState pins that a counted failure never
// replaces a loaded blob that differs from the claimed state in more than its
// claim: that blob is written back as loaded, with the new counters.
func TestCountedFailureKeepsTheLoadedState(t *testing.T) {
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	store := &reloadStore{}
	b, older, _ := store.twoClaims(t, s)
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}

	other := cloneSealedRootKey(older)
	other.ShamirTotal++
	failUnseal(t, b, store, other)
	want := cloneSealedRootKey(other)
	want.FailedAttempts = 1
	want.LastFailedUnixNano = store.stored.LastFailedUnixNano
	if want.LastFailedUnixNano == 0 || !reflect.DeepEqual(store.stored, want) {
		t.Fatalf("stored state after the failure = %+v, want %+v with a failure time", store.stored, want)
	}
}
