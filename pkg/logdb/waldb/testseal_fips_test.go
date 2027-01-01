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

//go:build fips

package waldb

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/seal"
)

// chachaCompiledIn reports whether this build contains ChaCha20-Poly1305. It
// comes from the build tag, not from the seal package, so a cipher missing from
// that package's registry is a failure and not an expected refusal.
const chachaCompiledIn = false

// openChaChaFrame has no cipher to open a frame with in this build; see the
// !fips variant of this file. The tests stop at the barrier's refusal before
// they reach it.
func openChaChaFrame(_ []byte, _ uint64, _, _ []byte) ([]byte, error) {
	return nil, errors.New("ChaCha20-Poly1305 is not part of a FIPS build")
}

// newTestSealStrategy returns a passphrase sealing strategy with a low-cost
// KDF setting, below the production floor of 100,000 iterations. See the !fips
// variant of this file: Argon2id is not compiled into a -tags fips build, so
// tests seal with PBKDF2-SHA256 there.
// Callers must have enabled seal.AllowWeakKDFParams.
func newTestSealStrategy(passphrase []byte) (*seal.SoftwareStrategy, error) {
	return seal.NewSoftwareStrategyFIPS(context.Background(), passphrase, 1000)
}

// TestChaChaFrameRefusedByBarrier is the refusal of ChaCha20-Poly1305 by a
// barrier of this build. Its first part holds in every build: a frame whose
// algorithm byte does not name the cipher of its epoch is refused. Every failed
// decryption returns the same ErrDecryptionFailed, so the frame is one the
// barrier sealed itself and that opens unchanged. The byte is outside the
// associated data, so with only the byte changed the frame would still
// authenticate, and the comparison of the byte is what refuses it. The second
// part is special to a FIPS build: no barrier gets an epoch of ChaCha20-Poly1305,
// neither from its configuration nor from a sealed root key.
func TestChaChaFrameRefusedByBarrier(t *testing.T) {
	t.Cleanup(seal.AllowWeakKDFParams())
	cfg := testBarrierConfig(1)
	barrier, err := seal.NewBarrier(cfg)
	if err != nil {
		t.Fatalf("NewBarrier: %v", err)
	}
	strategy, err := newTestSealStrategy([]byte("chacha-refusal"))
	if err != nil {
		t.Fatalf("newTestSealStrategy: %v", err)
	}
	t.Cleanup(func() { strategy.Close() })
	if err := barrier.Initialize(context.Background(), strategy, seal.Credentials{}); err != nil {
		t.Fatalf("barrier.Initialize: %v", err)
	}

	plaintext, callerContext := []byte("one sealed frame"), []byte("position")
	sealed, err := barrier.EncryptWithContext(nil, plaintext, callerContext)
	if err != nil {
		t.Fatalf("EncryptWithContext: %v", err)
	}
	const algorithmOffset = 8 // the epoch comes first
	if got := seal.SymmetricAlgorithm(sealed[algorithmOffset]); got != seal.AlgAES256GCM {
		t.Fatalf("the sealed frame names %v, want %v", got, seal.AlgAES256GCM)
	}
	openAs := func(alg seal.SymmetricAlgorithm) ([]byte, error) {
		frame := bytes.Clone(sealed)
		frame[algorithmOffset] = byte(alg)
		return barrier.DecryptWithContext(nil, frame, callerContext)
	}
	if got, err := openAs(seal.AlgAES256GCM); err != nil || !bytes.Equal(got, plaintext) {
		t.Fatalf("the unchanged frame opened as %q, %v; want %q", got, err, plaintext)
	}
	for _, alg := range []seal.SymmetricAlgorithm{seal.AlgAES128GCM, seal.AlgChaCha20Poly1305} {
		if got, err := openAs(alg); !errors.Is(err, seal.ErrDecryptionFailed) {
			t.Errorf("the frame with algorithm byte %#x opened as %q, %v; want %v", byte(alg), got, err, seal.ErrDecryptionFailed)
		}
	}

	cfg.Algorithm = seal.AlgChaCha20Poly1305
	if _, err := seal.NewBarrier(cfg); !errors.Is(err, seal.ErrUnsupportedAlgorithm) {
		t.Errorf("NewBarrier with ChaCha20-Poly1305 = %v, want %v", err, seal.ErrUnsupportedAlgorithm)
	}

	// A barrier with no configured algorithm follows the sealed root key. The
	// unchanged one loads, so only the cipher it names is left to refuse.
	cfg.Algorithm = 0
	load := func(change func(*seal.SealedRootKey)) error {
		t.Helper()
		follower, err := seal.NewBarrier(cfg)
		if err != nil {
			t.Fatalf("NewBarrier with no algorithm: %v", err)
		}
		rootKey := barrier.SealedRootKeyData()
		change(rootKey)
		return follower.SetSealedRootKey(rootKey)
	}
	if err := load(func(*seal.SealedRootKey) {}); err != nil {
		t.Fatalf("SetSealedRootKey with the unchanged sealed root key: %v", err)
	}
	err = load(func(k *seal.SealedRootKey) {
		k.Algorithm = seal.AlgChaCha20Poly1305
		k.Parameters.Epochs[0].AEAD = "ChaCha20-Poly1305"
	})
	want := seal.UnsupportedParameterError{Kind: "aead", Name: "ChaCha20-Poly1305"}
	var unsupported *seal.UnsupportedParameterError
	if !errors.As(err, &unsupported) || *unsupported != want {
		t.Errorf("SetSealedRootKey with a ChaCha20-Poly1305 epoch = %v, want %v", err, &want)
	}
	// The earlier form has no record and names one cipher for all its epochs.
	err = load(func(k *seal.SealedRootKey) {
		k.HKDFVersion = seal.HKDFV2
		k.Parameters = nil
		k.Algorithm = seal.AlgChaCha20Poly1305
	})
	if !errors.Is(err, seal.ErrUnsupportedAlgorithm) {
		t.Errorf("SetSealedRootKey with ChaCha20-Poly1305 and no record = %v, want %v", err, seal.ErrUnsupportedAlgorithm)
	}
}
