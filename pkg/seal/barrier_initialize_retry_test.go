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
	"crypto/cipher"
	"errors"
	"sync/atomic"
	"testing"
)

var errInjectedInitFailure = errors.New("injected initialize failure")

// failOnceEncryptorStrategy is a plain SealingStrategy whose BarrierEncryptor
// fails the first time it is called and delegates afterwards. BarrierEncryptor
// runs after the root key is sealed and the state MAC computed, so a failure
// there is one of the late steps of Initialize.
type failOnceEncryptorStrategy struct {
	plainStrategy
	failed atomic.Bool
}

func (p *failOnceEncryptorStrategy) BarrierEncryptor(ctx context.Context, rootKey []byte) (SymmetricEncrypter, error) {
	if p.failed.CompareAndSwap(false, true) {
		return nil, errInjectedInitFailure
	}
	return p.plainStrategy.BarrierEncryptor(ctx, rootKey)
}

// failOnceAEADProvider fails the first NewAEAD call after it is armed, so key
// derivation in Initialize fails once and every later derivation succeeds.
type failOnceAEADProvider struct {
	inner AEADProvider
	armed atomic.Bool
}

func (p *failOnceAEADProvider) NewAEAD(alg SymmetricAlgorithm, key []byte) (cipher.AEAD, error) {
	if p.armed.CompareAndSwap(true, false) {
		return nil, errInjectedInitFailure
	}
	return p.inner.NewAEAD(alg, key)
}

var _ AEADProvider = (*failOnceAEADProvider)(nil)

// assertNoInitializeResidue checks that a failed Initialize changed none of the
// fields it used to set before its last fallible step.
func assertNoInitializeResidue(t *testing.T, b *Barrier) {
	t.Helper()
	if got := b.LoadGeneration(); got != 0 {
		t.Fatalf("LoadGeneration after a failed Initialize = %d, want 0: the barrier claims a generation it never persisted", got)
	}
	if got := b.ContextBinding(); got != ContextBindingUnresolved {
		t.Fatalf("ContextBinding after a failed Initialize = %v, want unresolved", got)
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.binding != ContextBindingUnresolved || b.strategyID != "" || b.strategyHardwareBacked || b.plaintextMode {
		t.Fatalf("a failed Initialize left strategy fields set: binding=%v strategyID=%q hardwareBacked=%v plaintext=%v",
			b.binding, b.strategyID, b.strategyHardwareBacked, b.plaintextMode)
	}
	if b.state == barrierUnsealed || b.sealed != nil {
		t.Fatal("a failed Initialize left the barrier unsealed or holding a sealed blob")
	}
}

// storedKeyAtGenerationTwo bootstraps a sealed state and has another loader
// claim it, so the stored blob carries load generation 2.
func storedKeyAtGenerationTwo(t *testing.T, deploymentID uint64) *fenceStore {
	t.Helper()
	store := bootstrapFenced(t, deploymentID)
	other := fenceBarrier(t, deploymentID, store)
	if err := other.Unseal(context.Background(), testStrategy(t), Credentials{}); err != nil {
		t.Fatalf("other loader Unseal: %v", err)
	}
	if got := store.read(t).LoadGeneration; got < 2 {
		t.Fatalf("stored load generation = %d, want 2 or higher", got)
	}
	return store
}

// loadStoredAfterFailure loads and unseals the stored key on a barrier whose
// Initialize failed, and checks that it is a working, unsuperseded barrier.
func loadStoredAfterFailure(t *testing.T, b *Barrier, store *fenceStore) {
	t.Helper()
	if err := b.SetSealedRootKey(store.read(t)); err != nil {
		t.Fatalf("SetSealedRootKey after a failed Initialize: %v", err)
	}
	if b.IsSuperseded() {
		t.Fatal("a barrier whose Initialize failed was marked superseded by a stored key")
	}
	if err := b.Unseal(context.Background(), testStrategy(t), Credentials{}); err != nil {
		t.Fatalf("Unseal after a failed Initialize: %v", err)
	}
	if b.IsSuperseded() {
		t.Fatal("barrier is superseded after unsealing the stored key")
	}
	plaintext := []byte("written after a failed Initialize")
	ct, err := b.Encrypt(nil, plaintext)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	pt, err := b.Decrypt(nil, ct)
	if err != nil {
		t.Fatalf("Decrypt: %v", err)
	}
	if !bytes.Equal(pt, plaintext) {
		t.Fatalf("round trip returned %q, want %q", pt, plaintext)
	}
}

func TestInitializeRetry_EncryptorFailureThenStoredKeyLoads(t *testing.T) {
	const deploymentID = 1202
	store := storedKeyAtGenerationTwo(t, deploymentID)

	cfg := DefaultBarrierConfig(deploymentID)
	cfg.StatePersister = store.persister(t)
	b := MustNewBarrier(cfg)
	strategy := &failOnceEncryptorStrategy{plainStrategy: plainStrategy{inner: testStrategy(t)}}
	err := b.Initialize(context.Background(), strategy, Credentials{})
	if !errors.Is(err, errInjectedInitFailure) {
		t.Fatalf("Initialize returned %v, want the injected failure", err)
	}
	assertNoInitializeResidue(t, b)
	loadStoredAfterFailure(t, b, store)
}

func TestInitializeRetry_KeyDerivationFailureThenStoredKeyLoads(t *testing.T) {
	const deploymentID = 1203
	store := storedKeyAtGenerationTwo(t, deploymentID)

	provider := &failOnceAEADProvider{inner: NewSoftwareAEADProvider()}
	cfg := DefaultBarrierConfig(deploymentID)
	cfg.StatePersister = store.persister(t)
	cfg.AEADProvider = provider
	b := MustNewBarrier(cfg)
	provider.armed.Store(true)
	err := b.Initialize(context.Background(), testStrategy(t), Credentials{})
	if !errors.Is(err, errInjectedInitFailure) {
		t.Fatalf("Initialize returned %v, want the injected failure", err)
	}
	if provider.armed.Load() {
		t.Fatal("Initialize did not reach key derivation")
	}
	assertNoInitializeResidue(t, b)
	loadStoredAfterFailure(t, b, store)
}

func TestInitializeRetry_SecondInitializeSucceeds(t *testing.T) {
	b := MustNewBarrier(DefaultBarrierConfig(1204))
	strategy := &failOnceEncryptorStrategy{plainStrategy: plainStrategy{inner: testStrategy(t)}}
	if err := b.Initialize(context.Background(), strategy, Credentials{}); !errors.Is(err, errInjectedInitFailure) {
		t.Fatalf("first Initialize returned %v, want the injected failure", err)
	}
	assertNoInitializeResidue(t, b)
	if err := b.Initialize(context.Background(), strategy, Credentials{}); err != nil {
		t.Fatalf("second Initialize: %v", err)
	}
	if got := b.LoadGeneration(); got != firstLoadGeneration {
		t.Fatalf("LoadGeneration after retried Initialize = %d, want %d", got, firstLoadGeneration)
	}
	if got := b.ContextBinding(); got == ContextBindingUnresolved {
		t.Fatal("ContextBinding unresolved after a successful Initialize")
	}
	ct, err := b.Encrypt(nil, []byte("retried"))
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	if _, err := b.Decrypt(nil, ct); err != nil {
		t.Fatalf("Decrypt: %v", err)
	}
}

func TestInitializeRetry_SuccessfulInitializeStillFenced(t *testing.T) {
	const deploymentID = 1205
	store := &fenceStore{}
	cfg := DefaultBarrierConfig(deploymentID)
	cfg.StatePersister = store.persister(t)
	b := MustNewBarrier(cfg)
	if err := b.Initialize(context.Background(), testStrategy(t), Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if got := b.LoadGeneration(); got != firstLoadGeneration {
		t.Fatalf("LoadGeneration after Initialize = %d, want %d", got, firstLoadGeneration)
	}
	store.save(t, b.SealedRootKeyData())

	other := fenceBarrier(t, deploymentID, store)
	if err := other.Unseal(context.Background(), testStrategy(t), Credentials{}); err != nil {
		t.Fatalf("other loader Unseal: %v", err)
	}
	if got := store.read(t).LoadGeneration; got <= firstLoadGeneration {
		t.Fatalf("stored load generation = %d, want above %d", got, firstLoadGeneration)
	}
	if err := b.SetSealedRootKey(store.read(t)); !errors.Is(err, ErrBarrierSuperseded) {
		t.Fatalf("SetSealedRootKey of a newer claim after Initialize returned %v, want ErrBarrierSuperseded", err)
	}
	if !b.IsSuperseded() {
		t.Fatal("the initializing barrier was not marked superseded")
	}
}
