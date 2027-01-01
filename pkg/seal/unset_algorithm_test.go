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

// refusedInFIPSMode reports whether Validate refuses alg in the mode this test
// runs in. Only the ChaCha20 family in FIPS mode may be refused, and only with
// ErrAlgorithmNotFIPSApproved; anything else fails the test.
func refusedInFIPSMode(t *testing.T, alg SymmetricAlgorithm) bool {
	t.Helper()
	named := BarrierConfig{Algorithm: alg, DeploymentID: 1}
	err := named.Validate()
	if !FIPSEnabled() || (alg != AlgChaCha20Poly1305 && alg != AlgXChaCha20Poly1305) {
		if err != nil {
			t.Fatalf("Validate refuses %s, which this mode allows: %v", alg, err)
		}
		return false
	}
	if !errors.Is(err, ErrAlgorithmNotFIPSApproved) {
		t.Fatalf("Validate with %s in FIPS mode = %v, want ErrAlgorithmNotFIPSApproved", alg, err)
	}
	return true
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
			if refusedInFIPSMode(t, tc.alg) {
				return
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

// TestUnsetAlgorithm_LiveReloadOfANoneMarkerKeepsTheAlgorithm checks that an
// unsealed barrier refuses an authenticated blob that names the strategy none
// and no algorithm: adopting the default would relabel its active cipher.
func TestUnsetAlgorithm_LiveReloadOfANoneMarkerKeepsTheAlgorithm(t *testing.T) {
	ctx := context.Background()
	plaintext := []byte("written under AES-128-GCM")
	blob, s, ct := sealedUnder(t, AlgAES128GCM, plaintext)
	b := MustNewBarrier(testBarrierConfig(1))
	if err := b.SetSealedRootKey(blob); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}
	if err := b.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	changed := b.SealedRootKeyData()
	changed.Strategy = StrategyNone
	changed.Algorithm = 0
	if err := b.StampSealedStateMAC(ctx, changed); err != nil {
		t.Fatalf("StampSealedStateMAC: %v", err)
	}
	if err := b.SetSealedRootKey(changed); !errors.Is(err, ErrLiveReloadKeyChange) {
		t.Fatalf("SetSealedRootKey on an unsealed barrier = %v, want ErrLiveReloadKeyChange", err)
	}
	if got := b.Algorithm(); got != AlgAES128GCM {
		t.Fatalf("Algorithm after the refusal = %s, want %s", got, AlgAES128GCM)
	}
	mustDecrypt(t, b, ct, plaintext)
}

// TestUnsetAlgorithm_NoneMarkerLoads checks that the marker of the strategy
// none, which names no algorithm, loads with none configured and leaves the
// barrier with the default, also after another sealed root key was loaded.
func TestUnsetAlgorithm_NoneMarkerLoads(t *testing.T) {
	ctx := context.Background()
	marker, err := NewNoneStrategy().SealRootKey(ctx, nil, Credentials{})
	if err != nil {
		t.Fatalf("SealRootKey: %v", err)
	}
	if marker.Algorithm != 0 {
		t.Fatalf("the marker names %s, want no algorithm", marker.Algorithm)
	}
	other, _, _ := sealedUnder(t, AlgAES128GCM, []byte("data"))

	for _, tc := range []struct {
		name  string
		first *SealedRootKey
	}{
		{"new barrier", nil},
		{"after another sealed root key", other},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := MustNewBarrier(DefaultBarrierConfig(1))
			if tc.first != nil {
				if err := b.SetSealedRootKey(tc.first); err != nil {
					t.Fatalf("first SetSealedRootKey: %v", err)
				}
			}
			if err := b.SetSealedRootKey(marker); err != nil {
				t.Fatalf("SetSealedRootKey: %v", err)
			}
			if got := b.Algorithm(); got != AlgAES256GCM {
				t.Fatalf("Algorithm = %s, want %s", got, AlgAES256GCM)
			}
			if err := b.Unseal(ctx, NewNoneStrategy(), Credentials{}); err != nil {
				t.Fatalf("Unseal: %v", err)
			}
			if !b.IsPlaintextMode() {
				t.Fatal("the strategy none did not open in no-encryption mode")
			}
			mustRoundTrip(t, b, []byte("stored without encryption"))
		})
	}
}

// fieldBlindStrategy opens a sealed root key whatever its Strategy field says.
type fieldBlindStrategy struct{ *SoftwareStrategy }

func (f fieldBlindStrategy) UnsealRootKey(ctx context.Context, sealed *SealedRootKey, creds Credentials) ([]byte, error) {
	restored := cloneSealedRootKey(sealed)
	restored.Strategy = f.ID()
	return f.SoftwareStrategy.UnsealRootKey(ctx, restored, creds)
}

// TestUnsetAlgorithm_StrategyChangedToNoneStaysSealed checks that a sealed root
// key of another strategy whose Strategy field was changed to none, and whose
// algorithm was removed, loads and opens nothing: the strategy refuses it, and
// where one does not look at the field, the StateMAC does. The earlier form has
// no record; one with a record is refused at load, because its last entry does
// not name the missing algorithm.
func TestUnsetAlgorithm_StrategyChangedToNoneStaysSealed(t *testing.T) {
	blob, s, ct := sealedUnder(t, AlgAES256GCM, []byte("data"))
	recorded := cloneSealedRootKey(blob)
	recorded.Strategy = StrategyNone
	recorded.Algorithm = 0
	if err := MustNewBarrier(testBarrierConfig(1)).SetSealedRootKey(recorded); !errors.Is(err, ErrInvalidSealedParameters) {
		t.Fatalf("SetSealedRootKey with a record = %v, want ErrInvalidSealedParameters", err)
	}
	changed := earlierForm(t, s, 1, blob)
	changed.Strategy = StrategyNone
	changed.Algorithm = 0

	for _, tc := range []struct {
		name     string
		strategy SealingStrategy
		want     error
	}{
		{"the strategy checks the field", s, ErrStrategyMismatch},
		{"the strategy ignores the field", fieldBlindStrategy{s}, ErrSealedStateUnauthenticated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := MustNewBarrier(testBarrierConfig(1))
			if err := b.SetSealedRootKey(changed); err != nil {
				t.Fatalf("SetSealedRootKey: %v", err)
			}
			if err := b.Unseal(context.Background(), tc.strategy, Credentials{}); !errors.Is(err, tc.want) {
				t.Fatalf("Unseal = %v, want %v", err, tc.want)
			}
			if !b.IsSealed() || b.IsPlaintextMode() {
				t.Fatalf("after the refusal: sealed = %t, plaintext mode = %t, want true, false",
					b.IsSealed(), b.IsPlaintextMode())
			}
			if _, err := b.Encrypt(nil, []byte("x")); !errors.Is(err, ErrBarrierSealed) {
				t.Fatalf("Encrypt = %v, want ErrBarrierSealed", err)
			}
			if _, err := b.Decrypt(nil, ct); !errors.Is(err, ErrBarrierSealed) {
				t.Fatalf("Decrypt = %v, want ErrBarrierSealed", err)
			}
		})
	}
}

// checkAlgorithm checks the AEAD a barrier reports as in force.
func checkAlgorithm(t *testing.T, b *Barrier, when string, want SymmetricAlgorithm) {
	t.Helper()
	if got := b.Algorithm(); got != want {
		t.Fatalf("Algorithm %s = %s, want %s", when, got, want)
	}
}

// TestBarrier_Algorithm_IsTheAEADInForce checks Algorithm before a barrier has
// a root key, after Initialize, after a load and across Seal and Unseal, for
// every algorithm of the build.
func TestBarrier_Algorithm_IsTheAEADInForce(t *testing.T) {
	ctx := context.Background()
	for _, tc := range knownAlgorithms {
		t.Run(tc.name, func(t *testing.T) {
			if refusedInFIPSMode(t, tc.alg) {
				return
			}
			cfg := testBarrierConfig(1)
			cfg.Algorithm = tc.alg
			named := MustNewBarrier(cfg)
			checkAlgorithm(t, named, "of a new barrier that names it", tc.alg)
			s := testStrategy(t)
			if err := named.Initialize(ctx, s, Credentials{}); err != nil {
				t.Fatalf("Initialize: %v", err)
			}
			checkAlgorithm(t, named, "after Initialize", tc.alg)

			b := MustNewBarrier(testBarrierConfig(1))
			checkAlgorithm(t, b, "of a new barrier that names none", AlgAES256GCM)
			if err := b.SetSealedRootKey(named.SealedRootKeyData()); err != nil {
				t.Fatalf("SetSealedRootKey: %v", err)
			}
			checkAlgorithm(t, b, "after a load", tc.alg)
			if err := b.Unseal(ctx, s, Credentials{}); err != nil {
				t.Fatalf("Unseal: %v", err)
			}
			checkAlgorithm(t, b, "after Unseal", tc.alg)
			ct, _ := mustRoundTrip(t, b, []byte("data"))
			checkHeaderAlgorithm(t, ct, b.Algorithm())
			if err := b.Seal(); err != nil {
				t.Fatalf("Seal: %v", err)
			}
			checkAlgorithm(t, b, "after Seal", tc.alg)
		})
	}
}

// TestBarrier_Config_FillsNothingIn checks that an unset algorithm reads as
// unset before and after Initialize and a load, that a set one reads as set, and
// that a barrier made from the returned configuration follows the data too.
func TestBarrier_Config_FillsNothingIn(t *testing.T) {
	ctx := context.Background()
	fresh, _ := testInitializedBarrier(t)
	if got := fresh.Config().Algorithm; got != 0 {
		t.Fatalf("Config().Algorithm after Initialize = %s, want unset", got)
	}

	plaintext := []byte("written under AES-128-GCM")
	blob, s, ct := sealedUnder(t, AlgAES128GCM, plaintext)
	b := MustNewBarrier(testBarrierConfig(1))
	if got := b.Config().Algorithm; got != 0 {
		t.Fatalf("Config().Algorithm of a new barrier = %s, want unset", got)
	}
	if err := b.SetSealedRootKey(blob); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}
	if got := b.Config().Algorithm; got != 0 {
		t.Fatalf("Config().Algorithm after a load = %s, want unset", got)
	}

	again := MustNewBarrier(b.Config())
	if err := again.SetSealedRootKey(blob); err != nil {
		t.Fatalf("SetSealedRootKey on a barrier with the returned configuration: %v", err)
	}
	if err := again.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	mustDecrypt(t, again, ct, plaintext)

	cfg := testBarrierConfig(1)
	cfg.Algorithm = AlgAES192GCM
	if got := MustNewBarrier(cfg).Config().Algorithm; got != AlgAES192GCM {
		t.Fatalf("Config().Algorithm of a barrier that names one = %s, want %s", got, AlgAES192GCM)
	}
}
