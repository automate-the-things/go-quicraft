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

// TestPinnedEncryptRefusalLeavesNoPin pins that a refused pinned encrypt holds
// no epoch: the caller got no epoch to deregister, so a pin left behind would
// keep the old key from ever being purged.
func TestPinnedEncryptRefusalLeavesNoPin(t *testing.T) {
	ctx := context.Background()
	b := MustNewBarrier(testBarrierConfig(1))
	if err := b.Initialize(ctx, contractStrategy(t), Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	b.maxPlaintext = 64
	oversized := make([]byte, 65)

	if _, _, err := b.EncryptWithEpochPinned(nil, oversized); !errors.Is(err, ErrPlaintextTooLarge) {
		t.Fatalf("EncryptWithEpochPinned = %v, want ErrPlaintextTooLarge", err)
	}
	if _, _, err := b.EncryptWithEpochPinnedContext(nil, oversized, []byte("ctx")); !errors.Is(err, ErrPlaintextTooLarge) {
		t.Fatalf("EncryptWithEpochPinnedContext = %v, want ErrPlaintextTooLarge", err)
	}
	b.inFlightMu.Lock()
	pins := len(b.inFlightEpochs)
	b.inFlightMu.Unlock()
	if pins != 0 {
		t.Fatalf("refused pinned encrypts left %d epochs in flight, want 0", pins)
	}

	epoch, err := b.Rotate(ctx)
	if err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	if n, err := b.PurgeEpochsBefore(ctx, epoch); err != nil || n != 1 {
		t.Fatalf("PurgeEpochsBefore(%d) = (%d, %v), want (1, nil)", epoch, n, err)
	}
}

// errContractAEADRefused is the failure contractNthAEADProvider injects.
var errContractAEADRefused = errors.New("injected AEAD provider failure")

// contractNthAEADProvider fails the call on which its countdown reaches zero;
// a countdown that starts at zero never fails.
type contractNthAEADProvider struct {
	inner     SoftwareAEADProvider
	countdown atomic.Int64
}

func (p *contractNthAEADProvider) NewAEAD(alg SymmetricAlgorithm, key []byte) (cipher.AEAD, error) {
	if p.countdown.Add(-1) == 0 {
		return nil, errContractAEADRefused
	}
	return p.inner.NewAEAD(alg, key)
}

// TestUnsealFailureAfterClaimLeavesSealedAndRetryable pins the failure between
// the durable load-generation claim and the commit: the barrier stays sealed,
// can be retried, and has adopted the claim it persisted.
//
// "reload before the retry" proves that the barrier holds the claimed
// generation: reading its own blob back does not count as another loader.
// "retry without a reload" proves that the barrier holds the claimed blob: the
// retry claims the generation after it, and does not hand the same one out twice.
func TestUnsealFailureAfterClaimLeavesSealedAndRetryable(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		reload bool
	}{
		{"reload before the retry", true},
		{"retry without a reload", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := &contractNthAEADProvider{}
			var persisted atomic.Pointer[SealedRootKey]
			cfg := DefaultBarrierConfig(1)
			cfg.AEADProvider = provider
			cfg.StatePersister = func(k *SealedRootKey) error {
				persisted.Store(k)
				return nil
			}
			b := MustNewBarrier(cfg)
			s := contractStrategy(t)
			if err := b.Initialize(ctx, s, Credentials{}); err != nil {
				t.Fatalf("Initialize: %v", err)
			}
			plaintext := []byte("sealed under the first epoch")
			first, err := b.Encrypt(nil, plaintext)
			if err != nil {
				t.Fatalf("Encrypt: %v", err)
			}
			if _, err := b.Rotate(ctx); err != nil {
				t.Fatalf("Rotate: %v", err)
			}
			if err := b.Seal(); err != nil {
				t.Fatalf("Seal: %v", err)
			}

			before := persisted.Load().LoadGeneration
			provider.countdown.Store(2)
			if err := b.Unseal(ctx, s, Credentials{}); !errors.Is(err, errContractAEADRefused) {
				t.Fatalf("Unseal with a failing second epoch = %v, want %v", err, errContractAEADRefused)
			}
			if got := persisted.Load().LoadGeneration; got != before+1 {
				t.Fatalf("persisted load generation = %d, want %d: the failure must come after the claim", got, before+1)
			}
			if !b.IsSealed() {
				t.Fatal("a failed Unseal left the barrier unsealed")
			}
			if _, err := b.Encrypt(nil, plaintext); !errors.Is(err, ErrBarrierSealed) {
				t.Fatalf("Encrypt after a failed Unseal = %v, want ErrBarrierSealed", err)
			}

			if tc.reload {
				if err := b.SetSealedRootKey(persisted.Load()); err != nil {
					t.Fatalf("SetSealedRootKey with the barrier's own claim = %v, want nil", err)
				}
				if b.IsSuperseded() {
					t.Fatal("the barrier is superseded by its own earlier claim")
				}
			}
			if err := b.Unseal(ctx, s, Credentials{}); err != nil {
				t.Fatalf("Unseal retry: %v", err)
			}
			if got := persisted.Load().LoadGeneration; got != before+2 {
				t.Fatalf("persisted load generation after the retry = %d, want %d", got, before+2)
			}
			if _, err := b.Encrypt(nil, plaintext); err != nil {
				t.Fatalf("Encrypt after the retry: %v", err)
			}
			mustDecrypt(t, b, first, plaintext)
		})
	}
}

// TestDecryptForEpochContextWrongEpochDelegated pins that a delegated frame is
// bound to the epoch the caller names, and not only to its context.
func TestDecryptForEpochContextWrongEpochDelegated(t *testing.T) {
	b, err := hwBarrier(t, testBarrierConfig(1), newMockAADEncryptor(t))
	if err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	plaintext, frame := []byte("delegated frame"), []byte("segment=7|seq=11")
	ct, epoch, err := b.EncryptWithEpochContext(nil, plaintext, frame)
	if err != nil {
		t.Fatalf("EncryptWithEpochContext: %v", err)
	}
	if _, err := b.DecryptForEpochContext(nil, ct, epoch+1, frame); !errors.Is(err, ErrDecryptionFailed) {
		t.Fatalf("DecryptForEpochContext(epoch %d) of an epoch %d frame = %v, want ErrDecryptionFailed", epoch+1, epoch, err)
	}
	got, err := b.DecryptForEpochContext(nil, ct, epoch, frame)
	if err != nil {
		t.Fatalf("DecryptForEpochContext with the right epoch: %v", err)
	}
	if !bytes.Equal(got, plaintext) {
		t.Fatalf("DecryptForEpochContext = %q, want %q", got, plaintext)
	}
}

// TestUnsealProbesContextAADAgain pins that Unseal measures the encryptor it is
// given: one that ignores the AAD does not inherit the capability of the honest
// encryptor the barrier was initialized with.
func TestUnsealProbesContextAADAgain(t *testing.T) {
	ctx := context.Background()
	sealedByHonest := func(t *testing.T, require bool) *Barrier {
		t.Helper()
		cfg := testBarrierConfig(1)
		cfg.RequireContextAAD = require
		b, err := hwBarrier(t, cfg, newHonestAADEncryptor(t))
		if err != nil {
			t.Fatalf("Initialize with an honest encryptor: %v", err)
		}
		if got := b.ContextBinding(); got != ContextBindingDelegated {
			t.Fatalf("ContextBinding() with an honest encryptor = %v, want %v", got, ContextBindingDelegated)
		}
		if err := b.Seal(); err != nil {
			t.Fatalf("Seal: %v", err)
		}
		return b
	}

	t.Run("binding is downgraded", func(t *testing.T) {
		b := sealedByHonest(t, false)
		if err := b.Unseal(ctx, &hwStrategy{hwEnc: newLyingAADEncryptor(t)}, Credentials{}); err != nil {
			t.Fatalf("Unseal: %v", err)
		}
		if got := b.ContextBinding(); got != ContextBindingUnsupported {
			t.Fatalf("ContextBinding() = %v, want %v", got, ContextBindingUnsupported)
		}
		if _, err := b.EncryptWithContext(nil, []byte("frame"), []byte("ctx")); !errors.Is(err, ErrHardwareMode) {
			t.Fatalf("EncryptWithContext = %v, want ErrHardwareMode", err)
		}
	})

	t.Run("required binding refuses the unseal", func(t *testing.T) {
		b := sealedByHonest(t, true)
		if err := b.Unseal(ctx, &hwStrategy{hwEnc: newLyingAADEncryptor(t)}, Credentials{}); !errors.Is(err, ErrContextAADUnsupported) {
			t.Fatalf("Unseal = %v, want ErrContextAADUnsupported", err)
		}
		if !b.IsSealed() {
			t.Fatal("a refused Unseal left the barrier unsealed")
		}
	})
}
