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
	"fmt"
	"strings"
	"testing"
)

// The records of cheap costs that are not the defaults, as they are stored
// behind the version byte.
const (
	argon2Record = `{"aead":"AES-256-GCM","algorithm":"Argon2id","time":1,"memory_kib":16384,"threads":2,"key_length":32}`
	pbkdf2Record = `{"aead":"AES-256-GCM","algorithm":"PBKDF2","iterations":1234,"hash":"SHA-256","key_length":32}`
)

var (
	argon2RecordCosts = KDFParams{Time: 1, Memory: 16384, Threads: 2, KeyLen: 32, SaltLen: 32}
	pbkdf2RecordCosts = KDFParams{Iterations: 1234, KeyLen: 32, SaltLen: 32}
)

// recordMetadata is Metadata with a record behind the version byte.
func recordMetadata(version KDFVersion, record string) []byte {
	return append([]byte{byte(version)}, record...)
}

// passphraseRefusal is the error this build and mode give for a record that
// names version whatever its costs are, or nil when they derive with it.
func passphraseRefusal(version KDFVersion) error {
	if version != KDFArgon2id {
		return nil
	}
	if FIPSEnabled() {
		return ErrKDFNotFIPSApproved
	}
	return kdfContractArgon2Refusal()
}

// passphraseSealer returns a deferred strategy with the given costs.
func passphraseSealer(t *testing.T, version KDFVersion, params KDFParams) *SoftwareStrategy {
	t.Helper()
	s, err := NewDeferredSoftwareStrategyWithParams(version, params)
	if err != nil {
		t.Fatalf("NewDeferredSoftwareStrategyWithParams: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func sealPassphrase(t *testing.T, s *SoftwareStrategy, creds Credentials) *SealedRootKey {
	t.Helper()
	sealed, err := s.SealRootKey(context.Background(), goldenRootKey, creds)
	if err != nil {
		t.Fatalf("SealRootKey: %v", err)
	}
	return sealed
}

// unsealBothWays unseals sealed through both methods, which must agree, and
// checks the root key when it opens.
func unsealBothWays(t *testing.T, s *SoftwareStrategy, sealed *SealedRootKey, creds Credentials) error {
	t.Helper()
	got, err := s.UnsealRootKey(context.Background(), sealed, creds)
	if err == nil && !bytes.Equal(got, goldenRootKey) {
		t.Fatal("UnsealRootKey returned another root key")
	}
	if err != nil && got != nil {
		t.Fatal("a refused UnsealRootKey returned a root key")
	}
	protected, perr := s.UnsealRootKeyProtected(context.Background(), sealed, creds)
	if perr == nil {
		defer protected.Destroy()
		assertEnclaveHolds(t, protected, goldenRootKey)
	}
	if fmt.Sprint(err) != fmt.Sprint(perr) {
		t.Fatalf("UnsealRootKey = %v, UnsealRootKeyProtected = %v", err, perr)
	}
	return err
}

// earlierPassphraseForm returns goldenRootKey as v1.0.0-rc.2 sealed it: one byte
// of Metadata, and the strategy's name alone as the associated data.
func earlierPassphraseForm(t *testing.T, passphrase string, version KDFVersion, params KDFParams) *SealedRootKey {
	t.Helper()
	salt := bytes.Repeat([]byte{0x77}, 32)
	key, err := DeriveKey([]byte(passphrase), salt, version, params)
	if err != nil {
		t.Fatalf("DeriveKey: %v", err)
	}
	aead, err := newAESGCM(key)
	if err != nil {
		t.Fatalf("newAESGCM: %v", err)
	}
	return &SealedRootKey{
		Strategy:   StrategyPassphrase,
		Ciphertext: aead.Seal(salt, nil, goldenRootKey, []byte("passphrase")),
		Metadata:   []byte{byte(version)},
	}
}

// countDerivations replaces the derivers of this build with ones that only
// count, so that a test of the bounds never pays for what it asks.
func countDerivations(t *testing.T) *int {
	t.Helper()
	calls := new(int)
	for version, deriver := range kdfDispatchers {
		t.Cleanup(func() { kdfDispatchers[version] = deriver })
		kdfDispatchers[version] = func(_, _ []byte, params KDFParams) ([]byte, error) {
			*calls++
			return make([]byte, params.KeyLen), nil
		}
	}
	return calls
}

// TestPassphrase_NonDefaultCostsReadBackWithDefaults seals at costs that are not
// the defaults and unseals with a strategy that has the defaults.
func TestPassphrase_NonDefaultCostsReadBackWithDefaults(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		version KDFVersion
		costs   KDFParams
		record  string
		want    PassphraseParameters
	}{
		{"Argon2id", KDFArgon2id, argon2RecordCosts, argon2Record, PassphraseParameters{
			AEAD: "AES-256-GCM", Algorithm: "Argon2id", Time: 1, MemoryKiB: 16384, Threads: 2, KeyLength: 32,
		}},
		{"PBKDF2", KDFPbkdf2SHA256, pbkdf2RecordCosts, pbkdf2Record, PassphraseParameters{
			AEAD: "AES-256-GCM", Algorithm: "PBKDF2", Iterations: 1234, Hash: "SHA-256", KeyLength: 32,
		}},
		{"PBKDF2 with a 16-byte key", KDFPbkdf2SHA256, KDFParams{Iterations: 7, KeyLen: 16},
			`{"aead":"AES-128-GCM","algorithm":"PBKDF2","iterations":7,"hash":"SHA-256","key_length":16}`,
			PassphraseParameters{AEAD: "AES-128-GCM", Algorithm: "PBKDF2", Iterations: 7, Hash: "SHA-256", KeyLength: 16}},
		{"PBKDF2 with a 24-byte key", KDFPbkdf2SHA256, KDFParams{Iterations: 7, KeyLen: 24},
			`{"aead":"AES-192-GCM","algorithm":"PBKDF2","iterations":7,"hash":"SHA-256","key_length":24}`,
			PassphraseParameters{AEAD: "AES-192-GCM", Algorithm: "PBKDF2", Iterations: 7, Hash: "SHA-256", KeyLength: 24}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if refusal := passphraseRefusal(tc.version); refusal != nil {
				_, err := NewDeferredSoftwareStrategyWithParams(tc.version, tc.costs)
				if want := kdfContractArgon2Refusal(); !errors.Is(err, want) {
					t.Fatalf("NewDeferredSoftwareStrategyWithParams = %v, want %v", err, want)
				}
				return
			}
			creds := mustCreds(t, "non-default-costs")
			sealer, defaults := passphraseSealer(t, tc.version, tc.costs), NewDeferredSoftwareStrategy()
			if defaults.KDFVersion() == tc.version && defaults.KDFParams() == tc.costs {
				t.Fatal("the costs are the defaults, so they prove nothing")
			}

			rootKey := mustFromBytes(t, bytes.Clone(goldenRootKey))
			destroyOnCleanup(t, rootKey)
			protected, err := sealer.SealRootKeyProtected(ctx, rootKey, creds)
			if err != nil {
				t.Fatalf("SealRootKeyProtected: %v", err)
			}
			for _, sealed := range []*SealedRootKey{sealPassphrase(t, sealer, creds), protected} {
				if want := recordMetadata(tc.version, tc.record); !bytes.Equal(sealed.Metadata, want) {
					t.Fatalf("Metadata = %q, want %q", sealed.Metadata, want)
				}
				if got, err := sealed.PassphraseParameters(); err != nil || got != tc.want {
					t.Fatalf("PassphraseParameters = %+v, %v, want %+v", got, err, tc.want)
				}
				if err := unsealBothWays(t, defaults, sealed, creds); err != nil {
					t.Fatalf("a strategy with the default costs: %v", err)
				}
			}

			// The same through a barrier: the host that restarts has the defaults.
			b := MustNewBarrier(testBarrierConfig(1))
			if err := b.Initialize(ctx, sealer, creds); err != nil {
				t.Fatalf("Initialize: %v", err)
			}
			restarted := MustNewBarrier(testBarrierConfig(1))
			if err := restarted.SetSealedRootKey(b.SealedRootKeyData()); err != nil {
				t.Fatalf("SetSealedRootKey: %v", err)
			}
			if err := restarted.Unseal(ctx, defaults, creds); err != nil {
				t.Fatalf("Unseal with the default costs: %v", err)
			}
		})
	}
}

// TestPassphrase_ChangedRecordIsRefused changes the record of a sealed root key.
// One that is still a record is refused by the wrap, and any other before a
// derivation runs.
func TestPassphrase_ChangedRecordIsRefused(t *testing.T) {
	creds := mustCreds(t, "changed-record")
	s := passphraseSealer(t, KDFPbkdf2SHA256, pbkdf2RecordCosts)
	genuine := sealPassphrase(t, s, creds)
	if err := unsealBothWays(t, s, genuine, creds); err != nil {
		t.Fatalf("the unchanged record: %v", err)
	}
	unsealWith := func(t *testing.T, metadata []byte) error {
		t.Helper()
		changed := *genuine
		changed.Metadata = metadata
		err := unsealBothWays(t, s, &changed, creds)
		if unsealErr := (*UnsealError)(nil); err != nil && !errors.As(err, &unsealErr) {
			t.Fatalf("the refusal is a %T: %v", err, err)
		}
		return err
	}

	t.Run("every byte", func(t *testing.T) {
		for i := range genuine.Metadata {
			metadata := bytes.Clone(genuine.Metadata)
			metadata[i] ^= 1
			if err := unsealWith(t, metadata); err == nil {
				t.Fatalf("a sealed root key opened with the metadata %q", metadata)
			}
		}
	})

	t.Run("another valid record", func(t *testing.T) {
		for _, change := range [][2]string{
			{`"iterations":1234`, `"iterations":1235`},
			{`"aead":"AES-256-GCM"`, `"aead":"AES-128-GCM"`},
		} {
			record := strings.Replace(pbkdf2Record, change[0], change[1], 1)
			if strings.Contains(record, "AES-128") {
				record = strings.Replace(record, `"key_length":32`, `"key_length":16`, 1)
			}
			if err := unsealWith(t, recordMetadata(KDFPbkdf2SHA256, record)); !errors.Is(err, ErrDecryptionFailed) {
				t.Errorf("%s: %v, want ErrDecryptionFailed", record, err)
			}
		}
	})

	// The strategy has the costs of the record, so the key is the right one and
	// only the associated data refuses the cut.
	t.Run("record cut off", func(t *testing.T) {
		if err := unsealWith(t, genuine.Metadata[:1]); !errors.Is(err, ErrDecryptionFailed) {
			t.Fatalf("UnsealRootKey = %v, want ErrDecryptionFailed", err)
		}
	})

	calls := countDerivations(t)
	t.Run("not a record", func(t *testing.T) {
		replaced := func(old, new string) string {
			if !strings.Contains(pbkdf2Record, old) {
				t.Fatalf("the record has no %q", old)
			}
			return strings.Replace(pbkdf2Record, old, new, 1)
		}
		for _, tc := range []struct {
			name    string
			version KDFVersion
			record  string
		}{
			{"no JSON", KDFPbkdf2SHA256, "x"},
			{"cut short", KDFPbkdf2SHA256, pbkdf2Record[:len(pbkdf2Record)-1]},
			{"trailing space", KDFPbkdf2SHA256, pbkdf2Record + " "},
			{"a second record", KDFPbkdf2SHA256, pbkdf2Record + pbkdf2Record},
			{"another order", KDFPbkdf2SHA256, `{"algorithm":"PBKDF2","aead":"AES-256-GCM","iterations":1234,"hash":"SHA-256","key_length":32}`},
			{"unknown field", KDFPbkdf2SHA256, replaced(`"hash"`, `"salt":1,"hash"`)},
			{"repeated field", KDFPbkdf2SHA256, replaced(`"hash"`, `"iterations":1234,"hash"`)},
			{"repeated field with another value", KDFPbkdf2SHA256, replaced(`"hash"`, `"iterations":9999,"hash"`)},
			{"field in capitals", KDFPbkdf2SHA256, replaced(`"iterations"`, `"Iterations"`)},
			{"no iterations", KDFPbkdf2SHA256, replaced(`"iterations":1234,`, "")},
			{"zero iterations", KDFPbkdf2SHA256, replaced("1234", "0")},
			{"negative iterations", KDFPbkdf2SHA256, replaced("1234", "-1")},
			{"no hash", KDFPbkdf2SHA256, replaced(`"hash":"SHA-256",`, "")},
			{"no key length", KDFPbkdf2SHA256, replaced(`,"key_length":32`, "")},
			{"a field of Argon2id", KDFPbkdf2SHA256, replaced(`"iterations"`, `"time":4,"iterations"`)},
			{"a zero field of Argon2id", KDFPbkdf2SHA256, replaced(`"iterations"`, `"time":0,"iterations"`)},
			{"key length of another AEAD", KDFPbkdf2SHA256, replaced("32", "16")},
			{"key length of no AEAD", KDFPbkdf2SHA256, replaced("32", "33")},
			{"iterations as text", KDFPbkdf2SHA256, replaced("1234", `"1234"`)},
			{"iterations as a fraction", KDFPbkdf2SHA256, replaced("1234", "1234.5")},
			{"iterations that do not fit", KDFPbkdf2SHA256, replaced("1234", "9223372036854775808")},
			{"key length that does not fit", KDFPbkdf2SHA256, replaced("32}", "4294967328}")},
			{"the version of Argon2id", KDFArgon2id, pbkdf2Record},
			{"the version of PBKDF2", KDFPbkdf2SHA256, argon2Record},
			{"Argon2id with a field of PBKDF2", KDFArgon2id, strings.Replace(argon2Record, `"key_length"`, `"iterations":1234,"key_length"`, 1)},
			{"Argon2id with a hash", KDFArgon2id, strings.Replace(argon2Record, `"key_length"`, `"hash":"SHA-256","key_length"`, 1)},
			{"Argon2id without threads", KDFArgon2id, strings.Replace(argon2Record, `"threads":2,`, "", 1)},
			{"Argon2id without memory", KDFArgon2id, strings.Replace(argon2Record, `"memory_kib":16384,`, "", 1)},
			{"Argon2id without time", KDFArgon2id, strings.Replace(argon2Record, `"time":1,`, "", 1)},
			{"time that does not fit", KDFArgon2id, strings.Replace(argon2Record, `"time":1`, `"time":4294967297`, 1)},
			{"memory that does not fit", KDFArgon2id, strings.Replace(argon2Record, "16384", "4294983680", 1)},
			{"threads that do not fit", KDFArgon2id, strings.Replace(argon2Record, `"threads":2`, `"threads":258`, 1)},
		} {
			if err := unsealWith(t, recordMetadata(tc.version, tc.record)); !errors.Is(err, ErrInvalidSealedParameters) {
				t.Errorf("%s: %v, want ErrInvalidSealedParameters", tc.name, err)
			}
		}
	})

	t.Run("a name this build does not have", func(t *testing.T) {
		for _, tc := range []struct{ old, new, kind, name string }{
			{"PBKDF2", "scrypt", "kdf", "scrypt"},
			{"PBKDF2", "pbkdf2", "kdf", "pbkdf2"},
			{"AES-256-GCM", "ChaCha20-Poly1305", "aead", "ChaCha20-Poly1305"},
			{"AES-256-GCM", "", "aead", ""},
			{pbkdf2Record, "{}", "kdf", ""},
			{pbkdf2Record, "null", "kdf", ""},
			{"SHA-256", "SHA-512", "hash", "SHA-512"},
		} {
			err := unsealWith(t, recordMetadata(KDFPbkdf2SHA256, strings.Replace(pbkdf2Record, tc.old, tc.new, 1)))
			var unsupported *UnsupportedParameterError
			if !errors.As(err, &unsupported) || unsupported.Kind != tc.kind || unsupported.Name != tc.name {
				t.Errorf("%s as %q: %v", tc.old, tc.new, err)
			}
		}
	})
	if *calls != 0 {
		t.Fatalf("%d derivations ran for records that are refused", *calls)
	}
}

// TestPassphrase_CostsOutsideTheBoundsRunNoDerivation pins the floor and the
// ceiling from both sides, when sealing and when unsealing. The derivers only
// count: nothing here derives at a ceiling.
func TestPassphrase_CostsOutsideTheBoundsRunNoDerivation(t *testing.T) {
	argon2 := func(time, memory uint32, threads uint8) KDFParams {
		return KDFParams{Time: time, Memory: memory, Threads: threads, KeyLen: 32}
	}
	pbkdf2 := func(iterations int) KDFParams { return KDFParams{Iterations: iterations, KeyLen: 32} }
	const gib4 = 4 << 20 // in KiB
	creds := mustCreds(t, "costs-outside-the-bounds")

	for _, tc := range []struct {
		name    string
		version KDFVersion
		costs   KDFParams
		want    error
	}{
		{"PBKDF2 below the floor", KDFPbkdf2SHA256, pbkdf2(99_999), ErrKDFWeakParams},
		{"PBKDF2 at the floor", KDFPbkdf2SHA256, pbkdf2(100_000), nil},
		{"PBKDF2 at the ceiling", KDFPbkdf2SHA256, pbkdf2(100_000_000), nil},
		{"PBKDF2 above the ceiling", KDFPbkdf2SHA256, pbkdf2(100_000_001), ErrKDFExcessiveParams},
		{"Argon2id time below the floor", KDFArgon2id, argon2(1, 32768, 1), ErrKDFWeakParams},
		{"Argon2id memory below the floor", KDFArgon2id, argon2(2, 32767, 1), ErrKDFWeakParams},
		{"Argon2id at the floor", KDFArgon2id, argon2(2, 32768, 1), nil},
		{"Argon2id at the ceiling", KDFArgon2id, argon2(100, gib4, 255), nil},
		{"Argon2id time above the ceiling", KDFArgon2id, argon2(101, 32768, 1), ErrKDFExcessiveParams},
		{"Argon2id memory above the ceiling", KDFArgon2id, argon2(2, gib4+1, 1), ErrKDFExcessiveParams},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kdfContractFloorsOn(t)
			calls := countDerivations(t)
			// check runs do, which must derive once when the costs of tc are
			// allowed and not at all when they are refused.
			check := func(what string, refusal error, do func() error) {
				t.Helper()
				want := tc.want
				if refusal != nil {
					want = refusal
				}
				*calls = 0
				err := do()
				if want == nil {
					if *calls != 1 || errors.Is(err, ErrKDFWeakParams) || errors.Is(err, ErrKDFExcessiveParams) {
						t.Errorf("%s: %v after %d derivations, want one derivation", what, err, *calls)
					}
					return
				}
				if !errors.Is(err, want) || *calls != 0 {
					t.Errorf("%s: %v after %d derivations, want %v after none", what, err, *calls, want)
				}
			}

			record, err := newPassphraseParameters(tc.version, tc.costs)
			if err != nil {
				t.Fatalf("newPassphraseParameters: %v", err)
			}
			metadata, err := record.metadata(tc.version)
			if err != nil {
				t.Fatalf("metadata: %v", err)
			}
			blob := &SealedRootKey{Strategy: StrategyPassphrase, Ciphertext: make([]byte, 92), Metadata: metadata}
			defaults := NewDeferredSoftwareStrategy()
			bounds := func(suffix string) {
				check("DeriveKey"+suffix, kdfContractArgon2RefusalOf(tc.version), func() error {
					_, err := DeriveKey([]byte("passphrase"), make([]byte, 32), tc.version, tc.costs)
					return err
				})
				check("UnsealRootKey"+suffix, passphraseRefusal(tc.version), func() error {
					_, err := defaults.UnsealRootKey(context.Background(), blob, creds)
					return err
				})
				check("UnsealRootKeyProtected"+suffix, passphraseRefusal(tc.version), func() error {
					_, err := defaults.UnsealRootKeyProtected(context.Background(), blob, creds)
					return err
				})
				if kdfContractArgon2RefusalOf(tc.version) != nil {
					return // no strategy can seal with it
				}
				sealer := passphraseSealer(t, tc.version, tc.costs)
				check("SealRootKey"+suffix, nil, func() error {
					_, err := sealer.SealRootKey(context.Background(), goldenRootKey, creds)
					return err
				})
				check("SealRootKeyProtected"+suffix, nil, func() error {
					rootKey, _ := protectedRootKey(t)
					_, err := sealer.SealRootKeyProtected(context.Background(), rootKey, creds)
					return err
				})
				earlier := *blob
				earlier.Metadata = []byte{byte(tc.version)}
				check("UnsealRootKey of the earlier form"+suffix, nil, func() error {
					_, err := sealer.UnsealRootKey(context.Background(), &earlier, creds)
					return err
				})
			}
			bounds("")
			if errors.Is(tc.want, ErrKDFExcessiveParams) {
				// What tests may do below the floor does not lift the ceiling.
				allowWeakKDFParams.Store(true)
				bounds(" without floors")
			}
		})
	}

	t.Run("a key length no AEAD has", func(t *testing.T) {
		calls := countDerivations(t)
		_, err := passphraseSealer(t, KDFPbkdf2SHA256, KDFParams{Iterations: 1000, KeyLen: 33}).
			SealRootKey(context.Background(), goldenRootKey, creds)
		var cipherErr *CipherError
		if !errors.As(err, &cipherErr) || *calls != 0 {
			t.Fatalf("SealRootKey = %v after %d derivations, want a *CipherError after none", err, *calls)
		}
	})

	t.Run("a key length below the floor", func(t *testing.T) {
		kdfContractFloorsOn(t)
		calls := countDerivations(t)
		_, err := passphraseSealer(t, KDFPbkdf2SHA256, KDFParams{Iterations: 100_000, KeyLen: 8}).
			SealRootKey(context.Background(), goldenRootKey, creds)
		if !errors.Is(err, ErrKDFWeakParams) || *calls != 0 {
			t.Fatalf("SealRootKey = %v after %d derivations, want ErrKDFWeakParams after none", err, *calls)
		}
	})

	t.Run("a cost of zero without floors", func(t *testing.T) {
		calls := countDerivations(t)
		_, err := passphraseSealer(t, KDFPbkdf2SHA256, KDFParams{KeyLen: 32}).
			SealRootKey(context.Background(), goldenRootKey, creds)
		if !errors.Is(err, ErrKDFWeakParams) || *calls != 0 {
			t.Fatalf("SealRootKey = %v after %d derivations, want ErrKDFWeakParams after none", err, *calls)
		}
	})
}

// kdfContractArgon2RefusalOf is kdfContractArgon2Refusal for Argon2id, and nil
// for another version.
func kdfContractArgon2RefusalOf(version KDFVersion) error {
	if version != KDFArgon2id {
		return nil
	}
	return kdfContractArgon2Refusal()
}

// TestPassphrase_EarlierFormOpensWithTheStrategysCosts opens one-byte Metadata,
// which names no costs: a strategy with the same costs opens it and one with
// other costs does not. Sealing the root key again writes the record.
func TestPassphrase_EarlierFormOpensWithTheStrategysCosts(t *testing.T) {
	const passphrase = "earlier-form"
	creds := mustCreds(t, passphrase)
	for _, tc := range []struct {
		name    string
		version KDFVersion
		costs   KDFParams
		other   KDFParams
	}{
		{"Argon2id", KDFArgon2id, argon2RecordCosts, KDFParams{Time: 2, Memory: 16384, Threads: 2, KeyLen: 32, SaltLen: 32}},
		{"PBKDF2", KDFPbkdf2SHA256, pbkdf2RecordCosts, KDFParams{Iterations: 1235, KeyLen: 32, SaltLen: 32}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if refusal := kdfContractArgon2RefusalOf(tc.version); refusal != nil {
				_, err := NewDeferredSoftwareStrategy().UnsealRootKey(context.Background(), &SealedRootKey{
					Strategy: StrategyPassphrase, Ciphertext: make([]byte, 92), Metadata: []byte{byte(tc.version)},
				}, creds)
				if !errors.Is(err, refusal) {
					t.Fatalf("UnsealRootKey = %v, want %v", err, refusal)
				}
				return
			}
			earlier := earlierPassphraseForm(t, passphrase, tc.version, tc.costs)
			same := passphraseSealer(t, tc.version, tc.costs)
			if err := unsealBothWays(t, same, earlier, creds); err != nil {
				t.Fatalf("a strategy with the same costs: %v", err)
			}
			if err := unsealBothWays(t, passphraseSealer(t, tc.version, tc.other), earlier, creds); !errors.Is(err, ErrDecryptionFailed) {
				t.Fatalf("a strategy with other costs: %v, want ErrDecryptionFailed", err)
			}
			if _, err := earlier.PassphraseParameters(); !errors.Is(err, ErrInvalidSealedParameters) {
				t.Fatalf("PassphraseParameters = %v, want ErrInvalidSealedParameters", err)
			}
			if _, err := sealPassphrase(t, same, creds).PassphraseParameters(); err != nil {
				t.Fatalf("PassphraseParameters after sealing again: %v", err)
			}
		})
	}
}

// TestPassphrase_ParametersComposeWithANewStrategy keeps the costs across a
// change of the passphrase, and refuses parameters that are no record.
func TestPassphrase_ParametersComposeWithANewStrategy(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version KDFVersion
		costs   KDFParams
	}{
		{"Argon2id", KDFArgon2id, argon2RecordCosts},
		{"PBKDF2", KDFPbkdf2SHA256, pbkdf2RecordCosts},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if refusal := passphraseRefusal(tc.version); refusal != nil {
				p, err := newPassphraseParameters(tc.version, tc.costs)
				if err != nil {
					t.Fatalf("newPassphraseParameters: %v", err)
				}
				if _, err := NewDeferredSoftwareStrategyFromParameters(p); !errors.Is(err, refusal) {
					t.Fatalf("NewDeferredSoftwareStrategyFromParameters = %v, want %v", err, refusal)
				}
				return
			}
			before, after := mustCreds(t, "the-passphrase-before"), mustCreds(t, "the-passphrase-after")
			old := sealPassphrase(t, passphraseSealer(t, tc.version, tc.costs), before)
			p, err := old.PassphraseParameters()
			if err != nil {
				t.Fatalf("PassphraseParameters: %v", err)
			}
			replacement, err := NewDeferredSoftwareStrategyFromParameters(p)
			if err != nil {
				t.Fatalf("NewDeferredSoftwareStrategyFromParameters: %v", err)
			}
			if !replacement.DeferredPassphrase() || replacement.KDFVersion() != tc.version || replacement.KDFParams() != tc.costs {
				t.Fatalf("the replacement has version %d with %+v, deferred %t",
					replacement.KDFVersion(), replacement.KDFParams(), replacement.DeferredPassphrase())
			}
			if err := unsealBothWays(t, replacement, old, before); err != nil {
				t.Fatalf("the old sealed root key: %v", err)
			}
			changed := sealPassphrase(t, replacement, after)
			if got, err := changed.PassphraseParameters(); err != nil || got != p {
				t.Fatalf("the new record = %+v, %v, want %+v", got, err, p)
			}
			if err := unsealBothWays(t, NewDeferredSoftwareStrategy(), changed, after); err != nil {
				t.Fatalf("the new passphrase: %v", err)
			}
			if err := unsealBothWays(t, NewDeferredSoftwareStrategy(), changed, before); !errors.Is(err, ErrDecryptionFailed) {
				t.Fatalf("the old passphrase: %v, want ErrDecryptionFailed", err)
			}
		})
	}

	t.Run("parameters that are no record", func(t *testing.T) {
		if _, err := NewDeferredSoftwareStrategyFromParameters(PassphraseParameters{}); !errors.Is(err, ErrUnsupportedAlgorithm) {
			t.Errorf("no parameters: %v, want ErrUnsupportedAlgorithm", err)
		}
		mixed := PassphraseParameters{AEAD: "AES-256-GCM", Algorithm: "PBKDF2", Iterations: 1234, Hash: "SHA-256", KeyLength: 32, Time: 4}
		if _, err := NewDeferredSoftwareStrategyFromParameters(mixed); !errors.Is(err, ErrInvalidSealedParameters) {
			t.Errorf("a field of Argon2id: %v, want ErrInvalidSealedParameters", err)
		}
	})

	t.Run("sealed root keys without a record", func(t *testing.T) {
		genuine := recordMetadata(KDFPbkdf2SHA256, pbkdf2Record)
		for _, tc := range []struct {
			name   string
			sealed *SealedRootKey
			want   error
		}{
			{"nil", nil, ErrBarrierNotInit},
			{"another strategy", &SealedRootKey{Strategy: StrategyNone, Metadata: genuine}, ErrStrategyMismatch},
			{"no strategy", &SealedRootKey{Metadata: genuine}, ErrStrategyMismatch},
			{"no metadata", &SealedRootKey{Strategy: StrategyPassphrase}, ErrKDFUnsupportedVersion},
			{"unknown version", &SealedRootKey{Strategy: StrategyPassphrase, Metadata: recordMetadata(3, pbkdf2Record)}, ErrKDFUnsupportedVersion},
			{"malformed", &SealedRootKey{Strategy: StrategyPassphrase, Metadata: genuine[:20]}, ErrInvalidSealedParameters},
		} {
			if p, err := tc.sealed.PassphraseParameters(); !errors.Is(err, tc.want) || p != (PassphraseParameters{}) {
				t.Errorf("%s: %+v, %v, want %v", tc.name, p, err, tc.want)
			}
		}
	})
}

// TestPassphrase_Argon2idRecordIsRefusedInFIPSMode pins one error in every
// build, also in one without the Argon2id deriver. The record can still be read.
func TestPassphrase_Argon2idRecordIsRefusedInFIPSMode(t *testing.T) {
	t.Setenv(envGOFIPS140, "1")
	sealed := &SealedRootKey{
		Strategy: StrategyPassphrase, Ciphertext: make([]byte, 92),
		Metadata: recordMetadata(KDFArgon2id, argon2Record),
	}
	err := unsealBothWays(t, NewDeferredSoftwareStrategy(), sealed, mustCreds(t, "argon2id-in-fips-mode"))
	if !errors.Is(err, ErrKDFNotFIPSApproved) {
		t.Fatalf("UnsealRootKey = %v, want ErrKDFNotFIPSApproved", err)
	}
	p, err := sealed.PassphraseParameters()
	if err != nil {
		t.Fatalf("PassphraseParameters: %v", err)
	}
	if _, err := NewDeferredSoftwareStrategyFromParameters(p); !errors.Is(err, ErrKDFNotFIPSApproved) {
		t.Fatalf("NewDeferredSoftwareStrategyFromParameters = %v, want ErrKDFNotFIPSApproved", err)
	}
}

// barrierWithWrites returns a barrier and the sealed root keys it persists, or
// one without a StatePersister.
func barrierWithWrites(persists bool) (*Barrier, *[]*SealedRootKey) {
	writes := new([]*SealedRootKey)
	cfg := DefaultBarrierConfig(1)
	cfg.Algorithm = AlgAES256GCM
	if persists {
		cfg.StatePersister = func(k *SealedRootKey) error {
			*writes = append(*writes, cloneSealedRootKey(k))
			return nil
		}
	}
	return MustNewBarrier(cfg), writes
}

// TestPassphrase_RecordStaysBesideTheEarlierForm takes a sealed root key that
// stays HKDFV2, because it records no algorithm, through Unseal, Rotate and
// PurgeEpochsBefore. The record of the costs is in Metadata and not in
// Parameters, so every write keeps it and a strategy with other costs opens it.
func TestPassphrase_RecordStaysBesideTheEarlierForm(t *testing.T) {
	ctx := context.Background()
	passphrase := []byte("record-beside-the-earlier-form")
	strategy := func(iterations int) *SoftwareStrategy {
		s, err := NewSoftwareStrategyFIPS(ctx, passphrase, iterations)
		if err != nil {
			t.Fatalf("NewSoftwareStrategyFIPS: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	sealer, other := strategy(pbkdf2RecordCosts.Iterations), strategy(pbkdf2RecordCosts.Iterations+1)
	first, _ := barrierWithWrites(false)
	if err := first.Initialize(ctx, sealer, Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	unrecorded := first.SealedRootKeyData()
	unrecorded.Algorithm = 0
	unrecorded = earlierForm(t, sealer, 1, unrecorded)

	want := recordMetadata(KDFPbkdf2SHA256, pbkdf2Record)
	check := func(what string, k *SealedRootKey) {
		t.Helper()
		checkEarlierForm(t, what, k, 0)
		if !bytes.Equal(k.Metadata, want) {
			t.Errorf("%s: Metadata = %q, want %q", what, k.Metadata, want)
		}
	}
	load := func(k *SealedRootKey, persists bool) (*Barrier, *[]*SealedRootKey) {
		t.Helper()
		b, writes := barrierWithWrites(persists)
		if err := b.SetSealedRootKey(k); err != nil {
			t.Fatalf("SetSealedRootKey: %v", err)
		}
		if err := b.Unseal(ctx, other, Credentials{}); err != nil {
			t.Fatalf("Unseal by a strategy with other costs: %v", err)
		}
		return b, writes
	}

	unpersisted, _ := load(unrecorded, false)
	check("unsealed without a StatePersister", unpersisted.SealedRootKeyData())

	b, writes := load(unrecorded, true)
	if len(*writes) == 0 {
		t.Fatal("the unseal wrote nothing")
	}
	check("unsealed", b.SealedRootKeyData())
	// step runs do, which must write.
	step := func(what string, do func() error) {
		t.Helper()
		before := len(*writes)
		if err := do(); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if len(*writes) == before {
			t.Fatalf("%s wrote nothing", what)
		}
		check(what, b.SealedRootKeyData())
	}
	step("Rotate", func() error {
		_, err := b.Rotate(ctx)
		return err
	})
	step("PurgeEpochsBefore", func() error {
		_, err := b.PurgeEpochsBefore(ctx, b.CurrentEpoch())
		return err
	})
	for i, k := range *writes {
		check(fmt.Sprintf("write %d", i), k)
	}

	restarted, _ := load((*writes)[len(*writes)-1], true)
	check("unsealed after a restart", restarted.SealedRootKeyData())
}

// TestPassphrase_LastCandidateOpensInABarrier opens a sealed root key as
// v1.0.0-rc.2 wrote it. Only a StatePersister moves it to HKDFV3, and neither
// way gives it a record of the costs: that is part of the wrap.
func TestPassphrase_LastCandidateOpensInABarrier(t *testing.T) {
	ctx := context.Background()
	const passphrase = "last-candidate-in-a-barrier"
	creds := mustCreds(t, passphrase)
	earlier := earlierPassphraseForm(t, passphrase, KDFPbkdf2SHA256, pbkdf2RecordCosts)
	earlier.Epoch, earlier.KnownEpochs = 1, []uint64{1}
	earlier.Salt = bytes.Repeat([]byte{0x55}, 32)
	earlier.Algorithm, earlier.HKDFVersion = AlgAES256GCM, HKDFV2
	if err := StampSealedStateMACWithRootKey(goldenRootKey, 1, earlier); err != nil {
		t.Fatalf("StampSealedStateMACWithRootKey: %v", err)
	}
	s := passphraseSealer(t, KDFPbkdf2SHA256, pbkdf2RecordCosts)
	for _, tc := range []struct {
		name     string
		persists bool
		want     HKDFVersion
	}{
		{"with a StatePersister", true, HKDFV3},
		{"without a StatePersister", false, HKDFV2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sealed := earlier
			for _, start := range []string{"first", "second"} {
				b, _ := barrierWithWrites(tc.persists)
				if err := b.SetSealedRootKey(sealed); err != nil {
					t.Fatalf("SetSealedRootKey at the %s start: %v", start, err)
				}
				if err := b.Unseal(ctx, s, creds); err != nil {
					t.Fatalf("Unseal at the %s start: %v", start, err)
				}
				sealed = b.SealedRootKeyData()
				if sealed.HKDFVersion != tc.want || !bytes.Equal(sealed.Metadata, earlier.Metadata) {
					t.Fatalf("after the %s start: version %d with Metadata %q, want version %d with %q",
						start, sealed.HKDFVersion, sealed.Metadata, tc.want, earlier.Metadata)
				}
			}
		})
	}
}
