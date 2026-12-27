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
	"errors"
	"testing"
)

// kdfContractFloorsOn turns the work-factor floors on for one test.
func kdfContractFloorsOn(t *testing.T) {
	t.Helper()
	prev := allowWeakKDFParams.Swap(false)
	t.Cleanup(func() { allowWeakKDFParams.Store(prev) })
}

// kdfContractArgon2Refusal returns the error DeriveKey gives for Argon2id
// whatever its parameters are, or nil when this build and mode derive with it.
func kdfContractArgon2Refusal() error {
	if defaultStandardKDFVersion() != KDFArgon2id {
		return ErrKDFUnsupportedVersion // built with -tags fips
	}
	if FIPSEnabled() {
		return ErrKDFNotFIPSApproved
	}
	return nil
}

// TestDeriveKeyExactFloors pins each work-factor floor from both sides: the
// value one below is refused and the floor itself derives a key.
func TestDeriveKeyExactFloors(t *testing.T) {
	kdfContractFloorsOn(t)
	pass, salt := []byte("floor-passphrase"), make([]byte, 32)

	pbkdf2 := func(iterations int, keyLen uint32) KDFParams {
		return KDFParams{Iterations: iterations, KeyLen: keyLen}
	}
	argon2 := func(time, memory uint32, threads uint8, keyLen uint32) KDFParams {
		return KDFParams{Time: time, Memory: memory, Threads: threads, KeyLen: keyLen}
	}
	for _, tc := range []struct {
		name    string
		version KDFVersion
		params  KDFParams
		weak    bool
	}{
		{"pbkdf2 iterations 99999", KDFPbkdf2SHA256, pbkdf2(99_999, 32), true},
		{"pbkdf2 iterations 100000", KDFPbkdf2SHA256, pbkdf2(100_000, 32), false},
		{"pbkdf2 key length 15", KDFPbkdf2SHA256, pbkdf2(100_000, 15), true},
		{"pbkdf2 key length 16", KDFPbkdf2SHA256, pbkdf2(100_000, 16), false},
		{"argon2id time 1", KDFArgon2id, argon2(1, 32768, 1, 32), true},
		{"argon2id memory 32767", KDFArgon2id, argon2(2, 32767, 1, 32), true},
		{"argon2id threads 0", KDFArgon2id, argon2(2, 32768, 0, 32), true},
		{"argon2id key length 15", KDFArgon2id, argon2(2, 32768, 1, 15), true},
		{"argon2id at every floor", KDFArgon2id, argon2(2, 32768, 1, 16), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var want error
			if tc.weak {
				want = ErrKDFWeakParams
			}
			if tc.version == KDFArgon2id {
				if refusal := kdfContractArgon2Refusal(); refusal != nil {
					want = refusal
				}
			}
			key, err := DeriveKey(pass, salt, tc.version, tc.params)
			if !errors.Is(err, want) {
				t.Fatalf("DeriveKey(%+v) = %v, want %v", tc.params, err, want)
			}
			wantLen := int(tc.params.KeyLen)
			if want != nil {
				wantLen = 0
			}
			if len(key) != wantLen {
				t.Fatalf("DeriveKey(%+v) returned %d key bytes, want %d", tc.params, len(key), wantLen)
			}
		})
	}
}

// TestDeriveKeyRejectsWeakArgon2Params pins that DeriveKey itself consults the
// Argon2id floor, and not only the predicate behind it.
func TestDeriveKeyRejectsWeakArgon2Params(t *testing.T) {
	kdfContractFloorsOn(t)
	want := kdfContractArgon2Refusal()
	if want == nil {
		want = ErrKDFWeakParams
	}
	key, err := DeriveKey([]byte("passphrase"), make([]byte, 32), KDFArgon2id,
		KDFParams{Time: 1, Memory: 1, Threads: 1, KeyLen: 32})
	if !errors.Is(err, want) {
		t.Fatalf("DeriveKey with trivial Argon2id parameters = %v, want %v", err, want)
	}
	if key != nil {
		t.Fatalf("a refused DeriveKey returned %d key bytes", len(key))
	}
}
