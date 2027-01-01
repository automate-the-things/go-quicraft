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

package engine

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

// TestChaChaFrameRefusedByBarrier hands a barrier of this build a well-formed
// frame that names ChaCha20-Poly1305. Every failed decryption returns the same
// ErrDecryptionFailed, so the error alone does not separate a refused algorithm
// from a failed authentication. The frame is therefore one the barrier sealed
// itself, with only the algorithm byte changed: AES-256-GCM has the same nonce
// and tag lengths, and the byte is not authenticated, which the AES-128-GCM case
// shows. Nothing but the algorithm is left to refuse.
func TestChaChaFrameRefusedByBarrier(t *testing.T) {
	t.Cleanup(seal.AllowWeakKDFParams())
	cfg := seal.DefaultBarrierConfig(1)
	cfg.StatePersister = func(*seal.SealedRootKey) error { return nil }
	barrier, err := seal.NewBarrier(cfg)
	if err != nil {
		t.Fatalf("NewBarrier: %v", err)
	}
	strategy, err := seal.NewSoftwareStrategyFIPS(context.Background(), []byte("chacha-refusal"), 1000)
	if err != nil {
		t.Fatalf("NewSoftwareStrategyFIPS: %v", err)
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
	for _, alg := range []seal.SymmetricAlgorithm{seal.AlgAES256GCM, seal.AlgAES128GCM} {
		if got, err := openAs(alg); err != nil || !bytes.Equal(got, plaintext) {
			t.Fatalf("the frame that names %v opened as %q, %v; want %q", alg, got, err, plaintext)
		}
	}
	if got, err := openAs(seal.AlgChaCha20Poly1305); !errors.Is(err, seal.ErrDecryptionFailed) {
		t.Fatalf("the frame that names ChaCha20-Poly1305 opened as %q, %v; want %v", got, err, seal.ErrDecryptionFailed)
	}

	// Where the cipher is configured, the refusal has an error of its own.
	cfg.Algorithm = seal.AlgChaCha20Poly1305
	if _, err := seal.NewBarrier(cfg); !errors.Is(err, seal.ErrUnsupportedAlgorithm) {
		t.Fatalf("NewBarrier with ChaCha20-Poly1305 = %v, want %v", err, seal.ErrUnsupportedAlgorithm)
	}
}
