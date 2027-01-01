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
	"crypto/sha256"
	"crypto/sha512"
	"errors"
	"hash"
	"io"
	"testing"

	"golang.org/x/crypto/hkdf"
)

// kdfEpoch is an entry for AES-256-GCM with the key derivation kdf.
func kdfEpoch(from uint64, kdf string) EpochParameters {
	return EpochParameters{From: from, AEAD: "AES-256-GCM", KDF: kdf}
}

// namedRecord is a record whose state MAC has the names mac and kdf.
func namedRecord(mac, kdf string, epochs ...EpochParameters) *SealParameters {
	return &SealParameters{Epochs: epochs, StateMAC: MACParameters{MAC: mac, KDF: kdf}}
}

// namedConfig is a configuration with the names kdf and mac and a persister.
func namedConfig(kdf, mac string) (BarrierConfig, *recordingPersister) {
	p := &recordingPersister{}
	cfg := DefaultBarrierConfig(1)
	cfg.KDF, cfg.MAC, cfg.StatePersister = kdf, mac, p.persist
	return cfg, p
}

// openedWith returns a barrier that loaded sealed under cfg and was unsealed.
func openedWith(t *testing.T, cfg BarrierConfig, s SealingStrategy, sealed *SealedRootKey) *Barrier {
	t.Helper()
	b := MustNewBarrier(cfg)
	if err := b.SetSealedRootKey(sealed); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	return b
}

// initializedWith returns an initialized barrier under cfg and its strategy.
func initializedWith(t *testing.T, cfg BarrierConfig) (*Barrier, *SoftwareStrategy) {
	t.Helper()
	b, s := MustNewBarrier(cfg), testStrategy(t)
	if err := b.Initialize(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	return b, s
}

// mustRotate rotates b.
func mustRotate(t *testing.T, b *Barrier) {
	t.Helper()
	if _, err := b.Rotate(context.Background()); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
}

// setErr makes every later write fail with err, or succeed for nil.
func (p *recordingPersister) setErr(err error) {
	p.mu.Lock()
	p.err = err
	p.mu.Unlock()
}

// independentKey is HKDF computed here, without the package's derivations.
func independentKey(t *testing.T, h func() hash.Hash, rootKey, salt, info []byte, size int) []byte {
	t.Helper()
	key := make([]byte, size)
	if _, err := io.ReadFull(hkdf.New(h, rootKey, salt, info), key); err != nil {
		t.Fatalf("HKDF: %v", err)
	}
	return key
}

// TestKDFAndMAC_NonDefaultReadsBackWithDefaults writes a directory with every
// pair of names and reads it under default settings, which keep the names.
func TestKDFAndMAC_NonDefaultReadsBackWithDefaults(t *testing.T) {
	for _, kdf := range []string{"HKDF-SHA-256", "HKDF-SHA-384", "HKDF-SHA-512"} {
		for mac, size := range map[string]int{"HMAC-SHA-256": 32, "HMAC-SHA-384": 48, "HMAC-SHA-512": 64} {
			t.Run(kdf+" "+mac, func(t *testing.T) {
				plaintext := []byte("written with the configured names")
				cfg, _ := namedConfig(kdf, mac)
				b, s := initializedWith(t, cfg)
				ct, _ := mustRoundTrip(t, b, plaintext)
				want := namedRecord(mac, kdf, kdfEpoch(1, kdf))
				written := b.SealedRootKeyData()
				checkRecord(t, "after Initialize", written, want)
				if len(written.StateMAC) != size {
					t.Fatalf("the state MAC has %d bytes, want %d", len(written.StateMAC), size)
				}

				defaults, p := namedConfig("", "")
				again := openedWith(t, defaults, s, written)
				mustDecrypt(t, again, ct, plaintext)
				mustRotate(t, again)
				later, _ := mustRoundTrip(t, again, plaintext)
				persisted, _ := p.snapshot()
				checkRecord(t, "after a rotation with default settings", persisted, want)

				// Nor does naming other algorithms refuse the start.
				other, _ := namedConfig("HKDF-SHA-256", "HMAC-SHA-256")
				third := openedWith(t, other, s, persisted)
				mustDecrypt(t, third, ct, plaintext)
				mustDecrypt(t, third, later, plaintext)
			})
		}
	}
}

// TestKDF_AppliesFromTheNextEpoch checks that a changed KDF leaves the keys of
// existing epochs alone and is used and recorded from the next epoch on.
func TestKDF_AppliesFromTheNextEpoch(t *testing.T) {
	old, current := []byte("written in epoch 1"), []byte("written in epoch 2")
	sealed, s, first := sealedUnder(t, AlgAES256GCM, old)

	cfg, p := namedConfig("HKDF-SHA-512", "")
	cfg.InvocationLimit = -1 // keeps Unseal from rotating
	b := openedWith(t, cfg, s, sealed)
	mustDecrypt(t, b, first, old)
	persisted, _ := p.snapshot()
	checkRecord(t, "after Unseal", persisted, defaultRecord(defaultEpoch(1, AlgAES256GCM)))

	// A rotation that is not persisted changes nothing.
	refuse := errors.New("test: disk full")
	p.setErr(refuse)
	if _, err := b.Rotate(context.Background()); !errors.Is(err, refuse) {
		t.Fatalf("Rotate with a failing persister = %v, want its error", err)
	}
	p.setErr(nil)
	checkRecord(t, "after the failed rotation", b.SealedRootKeyData(), defaultRecord(defaultEpoch(1, AlgAES256GCM)))
	if _, epoch := mustRoundTrip(t, b, old); epoch != 1 {
		t.Fatalf("the failed rotation left epoch %d, want 1", epoch)
	}

	mustRotate(t, b)
	second, _ := mustRoundTrip(t, b, current)
	mustDecrypt(t, b, first, old)
	want := namedRecord("HMAC-SHA-256", "HKDF-SHA-512", kdfEpoch(1, "HKDF-SHA-256"), kdfEpoch(2, "HKDF-SHA-512"))
	persisted, _ = p.snapshot()
	checkRecord(t, "after the rotation", persisted, want)
	mustRotate(t, b)
	persisted, _ = p.snapshot()
	checkRecord(t, "after a second rotation", persisted, want)

	// Each epoch has the key its entry names, computed here from the root key.
	rootKey, err := s.UnsealRootKey(context.Background(), persisted, Credentials{})
	if err != nil {
		t.Fatalf("UnsealRootKey: %v", err)
	}
	recorded, err := resolveParameters(persisted.Parameters)
	if err != nil {
		t.Fatalf("resolveParameters: %v", err)
	}
	for epoch, h := range map[uint64]func() hash.Hash{1: sha256.New, 2: sha512.New, 3: sha512.New} {
		info := append([]byte("quicraft/barrier/v1/"), 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, byte(epoch), 3, 32)
		e, ok := recorded.at(epoch)
		if !ok {
			t.Fatalf("no entry holds for epoch %d", epoch)
		}
		key, err := e.deriveKey(rootKey, persisted.Salt, 1, epoch, e.alg, HKDFV3)
		if err != nil {
			t.Fatalf("derive the key of epoch %d: %v", epoch, err)
		}
		if want := independentKey(t, h, rootKey, persisted.Salt, info, 32); !bytes.Equal(key, want) {
			t.Errorf("the key of epoch %d is %x, want %x", epoch, key, want)
		}
	}

	// The record alone decides, and a purge of epoch 1 drops its entry.
	defaults, dp := namedConfig("", "")
	again := openedWith(t, defaults, s, persisted)
	mustDecrypt(t, again, first, old)
	mustDecrypt(t, again, second, current)
	if _, err := again.PurgeEpochsBefore(context.Background(), 2); err != nil {
		t.Fatalf("PurgeEpochsBefore: %v", err)
	}
	persisted, _ = dp.snapshot()
	checkRecord(t, "after the purge", persisted, namedRecord("HMAC-SHA-256", "HKDF-SHA-512", kdfEpoch(2, "HKDF-SHA-512")))
	mustDecrypt(t, again, second, current)
}

// TestMAC_AppliesAtTheNextWrite checks that a changed MAC is used by the next
// write of the sealed root key, whichever it is, and not without one.
func TestMAC_AppliesAtTheNextWrite(t *testing.T) {
	ctx := context.Background()
	plaintext := []byte("data")
	sealed, s, ct := sealedUnder(t, AlgAES256GCM, plaintext)
	before := defaultRecord(defaultEpoch(1, AlgAES256GCM))
	after := namedRecord("HMAC-SHA-512", "HKDF-SHA-256", kdfEpoch(1, "HKDF-SHA-256"))
	check := func(t *testing.T, when string, k *SealedRootKey) {
		t.Helper()
		checkRecord(t, when, k, after)
		if len(k.StateMAC) != sha512.Size {
			t.Fatalf("%s: the state MAC has %d bytes, want %d", when, len(k.StateMAC), sha512.Size)
		}
		defaults, _ := namedConfig("", "")
		mustDecrypt(t, openedWith(t, defaults, s, k), ct, plaintext)
	}

	t.Run("the claim of an unseal", func(t *testing.T) {
		cfg, p := namedConfig("", "HMAC-SHA-512")
		cfg.InvocationLimit = -1
		b := MustNewBarrier(cfg)
		if err := b.SetSealedRootKey(sealed); err != nil {
			t.Fatalf("SetSealedRootKey: %v", err)
		}
		checkRecord(t, "after the load", b.SealedRootKeyData(), before)
		refuse := errors.New("test: disk full")
		p.setErr(refuse)
		if err := b.Unseal(ctx, s, Credentials{}); !errors.Is(err, refuse) {
			t.Fatalf("Unseal with a failing persister = %v, want its error", err)
		}
		checkRecord(t, "after the failed claim", b.SealedRootKeyData(), before)

		p.setErr(nil)
		if err := b.SetSealedRootKey(sealed); err != nil {
			t.Fatalf("SetSealedRootKey: %v", err)
		}
		if err := b.Unseal(ctx, s, Credentials{}); err != nil {
			t.Fatalf("Unseal: %v", err)
		}
		persisted, _ := p.snapshot()
		check(t, "after the claim", persisted)
		own := b.SealedRootKeyData()
		own.Parameters = nil
		if err := b.StampSealedStateMAC(ctx, own); err != nil {
			t.Fatalf("StampSealedStateMAC: %v", err)
		}
		check(t, "after the stamp", own)
	})

	t.Run("a rotation and a purge", func(t *testing.T) {
		cfg, p := namedConfig("", "")
		cfg.InvocationLimit = -1
		b := openedWith(t, cfg, s, sealed)
		b.config.MAC = "HMAC-SHA-512"
		mustRotate(t, b)
		persisted, _ := p.snapshot()
		check(t, "after the rotation", persisted)
		b.config.MAC = "HMAC-SHA-384"
		if _, err := b.PurgeEpochsBefore(ctx, 2); err != nil {
			t.Fatalf("PurgeEpochsBefore: %v", err)
		}
		persisted, _ = p.snapshot()
		checkRecord(t, "after the purge", persisted, namedRecord("HMAC-SHA-384", "HKDF-SHA-256", kdfEpoch(1, "HKDF-SHA-256")))
	})

	t.Run("a live reload below the claim", func(t *testing.T) {
		cfg, p := namedConfig("", "HMAC-SHA-512")
		cfg.InvocationLimit = -1
		b := openedWith(t, cfg, s, sealed)
		if err := b.SetSealedRootKey(sealed); err != nil {
			t.Fatalf("SetSealedRootKey: %v", err)
		}
		persisted, _ := p.snapshot()
		check(t, "after the reload", persisted)
		check(t, "held after the reload", b.SealedRootKeyData())
		// The names held are the ones written, so the stamp accepts them.
		if err := b.StampSealedStateMAC(ctx, b.SealedRootKeyData()); err != nil {
			t.Fatalf("StampSealedStateMAC: %v", err)
		}
	})

	t.Run("no persister, no write", func(t *testing.T) {
		cfg, _ := namedConfig("HKDF-SHA-512", "HMAC-SHA-512")
		cfg.StatePersister = nil
		b := openedWith(t, cfg, s, sealed)
		mustDecrypt(t, b, ct, plaintext)
		checkRecord(t, "without a persister", b.SealedRootKeyData(), before)
	})
}

// TestMAC_FailedUnsealKeepsTheClaim checks that the backoff counters of a failed
// unseal are written with this barrier's claim when that claim changed the MAC.
func TestMAC_FailedUnsealKeepsTheClaim(t *testing.T) {
	ctx := context.Background()
	sealed, s, _ := sealedUnder(t, AlgAES256GCM, []byte("data"))
	wrong, err := newTestStrategy([]byte("another passphrase"))
	if err != nil {
		t.Fatalf("newTestStrategy: %v", err)
	}
	for name, loaded := range map[string]*SealedRootKey{"HKDFV3": sealed, "HKDFV2": earlierForm(t, s, 1, sealed)} {
		t.Run(name, func(t *testing.T) {
			cfg, p := namedConfig("", "HMAC-SHA-512")
			cfg.InvocationLimit = -1
			b := openedWith(t, cfg, s, loaded)
			claimed := b.SealedRootKeyData()
			if err := b.Seal(); err != nil {
				t.Fatalf("Seal: %v", err)
			}
			if err := b.SetSealedRootKey(loaded); err != nil {
				t.Fatalf("SetSealedRootKey: %v", err)
			}
			if err := b.Unseal(ctx, wrong, Credentials{}); err == nil {
				t.Fatal("Unseal with another passphrase succeeded")
			}
			persisted, _ := p.snapshot()
			if persisted.LoadGeneration != claimed.LoadGeneration || persisted.FailedAttempts != 1 {
				t.Fatalf("load generation %d with %d failed attempts, want %d with 1",
					persisted.LoadGeneration, persisted.FailedAttempts, claimed.LoadGeneration)
			}
			if !bytes.Equal(persisted.StateMAC, claimed.StateMAC) {
				t.Fatal("the write does not have the state MAC of the claim")
			}
		})
	}
}

// TestKDFAndMAC_UnknownNameIsRefused checks that the configuration refuses a
// name the build does not have, and that no barrier is made with it.
func TestKDFAndMAC_UnknownNameIsRefused(t *testing.T) {
	for _, tc := range []struct {
		kdf, mac string
		want     UnsupportedParameterError
	}{
		{"HKDF-MD5", "", UnsupportedParameterError{"kdf", "HKDF-MD5"}},
		{"hkdf-sha-512", "", UnsupportedParameterError{"kdf", "hkdf-sha-512"}},
		{"HMAC-SHA-512", "", UnsupportedParameterError{"kdf", "HMAC-SHA-512"}},
		{"", "HMAC-MD5", UnsupportedParameterError{"mac", "HMAC-MD5"}},
		{"HKDF-SHA-512", "HMAC-SHA-512 ", UnsupportedParameterError{"mac", "HMAC-SHA-512 "}},
		{"", "HKDF-SHA-512", UnsupportedParameterError{"mac", "HKDF-SHA-512"}},
	} {
		cfg, _ := namedConfig(tc.kdf, tc.mac)
		_, newErr := NewBarrier(cfg)
		for what, err := range map[string]error{"Validate": cfg.Validate(), "NewBarrier": newErr} {
			var unknown *UnsupportedParameterError
			if !errors.As(err, &unknown) || *unknown != tc.want || !errors.Is(err, ErrUnsupportedAlgorithm) {
				t.Errorf("%s with KDF %q and MAC %q = %v, want %+v", what, tc.kdf, tc.mac, err, tc.want)
			}
		}
	}
	for _, name := range []string{"", "256", "384", "512"} {
		cfg := DefaultBarrierConfig(1)
		if name != "" {
			cfg.KDF, cfg.MAC = "HKDF-SHA-"+name, "HMAC-SHA-"+name
		}
		if err := cfg.Validate(); err != nil {
			t.Errorf("Validate with KDF %q and MAC %q = %v", cfg.KDF, cfg.MAC, err)
		}
	}
}

// TestStateMACKey_DiffersByMACName checks the MAC's key against HKDF computed
// here: it is as long as the output of the MAC's hash, its derivation names the
// MAC, and no two MACs share a part of it.
func TestStateMACKey_DiffersByMACName(t *testing.T) {
	rootKey := bytes.Repeat([]byte{7}, rootKeySize)
	kdfs := map[string]func() hash.Hash{"HKDF-SHA-256": sha256.New, "HKDF-SHA-384": sha512.New384, "HKDF-SHA-512": sha512.New}
	starts := map[string]string{}
	for mac, size := range map[string]int{"HMAC-SHA-256": 32, "HMAC-SHA-384": 48, "HMAC-SHA-512": 64} {
		for kdf, h := range kdfs {
			name := mac + " with " + kdf
			_, key, err := stateMACKey(sealedStateMACVersion, rootKey, namedRecord(mac, kdf))
			if err != nil {
				t.Fatalf("%s: stateMACKey: %v", name, err)
			}
			want := independentKey(t, h, rootKey, nil, []byte("quicraft/barrier/state-mac/v3/"+mac), size)
			if !bytes.Equal(key, want) {
				t.Errorf("%s: the key is %x, want %x", name, key, want)
			}
			start := string(key[:16])
			if other, ok := starts[start]; ok {
				t.Errorf("%s has the key of %s", name, other)
			}
			starts[start] = name
		}
	}
}
