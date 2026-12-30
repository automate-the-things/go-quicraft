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
	"testing"
)

// sealedUnder returns the sealed root key of a new barrier configured for alg,
// the strategy that opens it, and a ciphertext written under it.
func sealedUnder(t *testing.T, alg SymmetricAlgorithm, plaintext []byte) (*SealedRootKey, *SoftwareStrategy, []byte) {
	t.Helper()
	cfg := testBarrierConfig(1)
	cfg.Algorithm = alg
	b := MustNewBarrier(cfg)
	s := testStrategy(t)
	if err := b.Initialize(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	ct, _ := mustRoundTrip(t, b, plaintext)
	return b.SealedRootKeyData(), s, ct
}

// checkHeaderAlgorithm checks the algorithm a ciphertext names in its header.
func checkHeaderAlgorithm(t *testing.T, ct []byte, want SymmetricAlgorithm) {
	t.Helper()
	if got := SymmetricAlgorithm(ct[epochSize]); got != want {
		t.Fatalf("ciphertext names %s, want %s", got, want)
	}
}

// TestUnsetAlgorithm_NewBarrierUsesAES256GCM checks that a new barrier with no
// configured algorithm records and uses AES-256-GCM.
func TestUnsetAlgorithm_NewBarrierUsesAES256GCM(t *testing.T) {
	ctx := context.Background()
	var cfg BarrierConfig
	cfg.DeploymentID = 1
	cfg.StatePersister = func(*SealedRootKey) error { return nil }
	b, err := NewBarrier(cfg)
	if err != nil {
		t.Fatalf("NewBarrier without an algorithm: %v", err)
	}
	s := testStrategy(t)
	if err := b.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	plaintext := []byte("written with default settings")
	ct, _ := mustRoundTrip(t, b, plaintext)
	checkHeaderAlgorithm(t, ct, AlgAES256GCM)
	blob := b.SealedRootKeyData()
	if blob.Algorithm != AlgAES256GCM {
		t.Fatalf("sealed root key names %s, want %s", blob.Algorithm, AlgAES256GCM)
	}

	// A barrier that names AES-256-GCM reads the same data.
	cfg.Algorithm = AlgAES256GCM
	named := MustNewBarrier(cfg)
	if err := named.SetSealedRootKey(blob); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}
	if err := named.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	mustDecrypt(t, named, ct, plaintext)
}

// TestUnsetAlgorithm_FollowsTheSealedRootKey checks, for every algorithm of
// the build, that a barrier with no configured algorithm reads the data of the
// sealed root key it loads and goes on writing with the same algorithm.
func TestUnsetAlgorithm_FollowsTheSealedRootKey(t *testing.T) {
	ctx := context.Background()
	for _, tc := range knownAlgorithms {
		t.Run(tc.name, func(t *testing.T) {
			named := BarrierConfig{Algorithm: tc.alg, DeploymentID: 1}
			if err := named.Validate(); err != nil {
				t.Skipf("%s cannot be used in this mode: %v", tc.name, err)
			}
			plaintext := []byte("written before the restart")
			blob, s, ct := sealedUnder(t, tc.alg, plaintext)

			var persisted *SealedRootKey
			cfg := DefaultBarrierConfig(1)
			cfg.StatePersister = func(k *SealedRootKey) error { persisted = k; return nil }
			b := MustNewBarrier(cfg)
			if err := b.SetSealedRootKey(blob); err != nil {
				t.Fatalf("SetSealedRootKey: %v", err)
			}
			if err := b.Unseal(ctx, s, Credentials{}); err != nil {
				t.Fatalf("Unseal: %v", err)
			}
			mustDecrypt(t, b, ct, plaintext)
			if b.maxPlaintext != tc.maxPlaintext {
				t.Errorf("plaintext limit = %d, want %d", b.maxPlaintext, tc.maxPlaintext)
			}

			after, _ := mustRoundTrip(t, b, []byte("written after the restart"))
			checkHeaderAlgorithm(t, after, tc.alg)
			if _, err := b.Rotate(ctx); err != nil {
				t.Fatalf("Rotate: %v", err)
			}
			rotated, _ := mustRoundTrip(t, b, []byte("written after the rotation"))
			checkHeaderAlgorithm(t, rotated, tc.alg)
			mustDecrypt(t, b, ct, plaintext)
			if persisted == nil || persisted.Algorithm != tc.alg {
				t.Fatalf("persisted sealed root key = %+v, want one that names %s", persisted, tc.alg)
			}
		})
	}
}

// TestUnsetAlgorithm_UnrecordedIsRefused checks that a sealed root key that
// names no algorithm is refused when none is configured either, and that the
// refusal leaves the barrier able to load another one.
func TestUnsetAlgorithm_UnrecordedIsRefused(t *testing.T) {
	plaintext := []byte("written before the algorithm was recorded")
	blob, s, ct := sealedUnder(t, AlgAES256GCM, plaintext)
	unrecorded := cloneSealedRootKey(blob)
	unrecorded.Algorithm = 0

	b := MustNewBarrier(testBarrierConfig(1))
	if err := b.SetSealedRootKey(unrecorded); !errors.Is(err, ErrUnsupportedAlgorithm) {
		t.Fatalf("SetSealedRootKey without an algorithm = %v, want ErrUnsupportedAlgorithm", err)
	}
	if err := b.SetSealedRootKey(blob); err != nil {
		t.Fatalf("SetSealedRootKey after the refusal: %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	mustDecrypt(t, b, ct, plaintext)
}

// TestUnsetAlgorithm_UnusableRecordIsRefused checks that a sealed root key is
// refused at load, with the error a configuration gets, when it names an
// algorithm that this build or mode does not allow.
func TestUnsetAlgorithm_UnusableRecordIsRefused(t *testing.T) {
	blob, _, _ := sealedUnder(t, AlgAES256GCM, []byte("data"))
	for _, alg := range []SymmetricAlgorithm{unknownAlg, AlgChaCha20Poly1305, AlgXChaCha20Poly1305} {
		named := BarrierConfig{Algorithm: alg, DeploymentID: 1}
		want := named.Validate()
		if want == nil {
			continue // usable here: TestUnsetAlgorithm_FollowsTheSealedRootKey
		}
		changed := cloneSealedRootKey(blob)
		changed.Algorithm = alg
		err := MustNewBarrier(testBarrierConfig(1)).SetSealedRootKey(changed)
		if !errors.Is(err, want) {
			t.Errorf("SetSealedRootKey naming %#x = %v, want %v", byte(alg), err, want)
		}
	}
}

// TestUnsetAlgorithm_LiveReloadKeepsTheAlgorithm checks that an unsealed
// barrier refuses a sealed root key that names another algorithm, even one its
// root key authenticates: its active cipher is not derived for that algorithm.
func TestUnsetAlgorithm_LiveReloadKeepsTheAlgorithm(t *testing.T) {
	b, _ := testInitializedBarrier(t)
	changed := b.SealedRootKeyData()
	changed.Algorithm = AlgAES128GCM
	if err := b.StampSealedStateMAC(context.Background(), changed); err != nil {
		t.Fatalf("StampSealedStateMAC: %v", err)
	}
	if err := b.SetSealedRootKey(changed); !errors.Is(err, ErrLiveReloadKeyChange) {
		t.Fatalf("SetSealedRootKey on an unsealed barrier = %v, want ErrLiveReloadKeyChange", err)
	}
	ct, _ := mustRoundTrip(t, b, []byte("after the refusal"))
	checkHeaderAlgorithm(t, ct, AlgAES256GCM)
}
