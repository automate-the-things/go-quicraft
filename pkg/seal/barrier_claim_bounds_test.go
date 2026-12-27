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
