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
	"maps"
	"testing"

	"golang.org/x/crypto/hkdf"
)

// kdfEpoch is an entry for AES-256-GCM with the key derivation kdf.
func kdfEpoch(from uint64, kdf string) EpochParameters {
	return EpochParameters{From: from, AEAD: "AES-256-GCM", KDF: kdf}
}

// namedRecord is a record whose state MAC has the names mac and kdf.
func namedRecord(mac, kdf string, epochs ...EpochParameters) *Parameters {
	return &Parameters{Epochs: epochs, StateMAC: MACParameters{MAC: mac, KDF: kdf}}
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

// checkNamesAgree checks that b derives, reads and stamps with the algorithms its
// sealed root key names. An HKDFV2 one means the default names.
func checkNamesAgree(t *testing.T, when string, b *Barrier) {
	t.Helper()
	sealed := b.SealedRootKeyData()
	b.mu.RLock()
	defer b.mu.RUnlock()
	named, err := resolveParameters(defaultParameters(b.algorithm, 1).record())
	if sealed.Parameters != nil {
		named, err = resolveParameters(sealed.Parameters)
	}
	if err != nil {
		t.Fatalf("%s: resolveParameters: %v", when, err)
	}
	if b.params.stateMAC != named.stateMAC {
		t.Errorf("%s: the barrier has the state MAC %+v, its sealed root key names %+v", when, b.params.stateMAC, named.stateMAC)
	}
	if b.hkdfVersion != sealed.HKDFVersion {
		t.Errorf("%s: the barrier has version %d, its sealed root key %d", when, b.hkdfVersion, sealed.HKDFVersion)
	}
	for _, epoch := range sealed.KnownEpochs {
		if !b.params.sameAt(epoch, named) {
			t.Errorf("%s: the barrier has other algorithms for epoch %d than its sealed root key", when, epoch)
		}
		if _, held := b.ciphers[epoch]; held && !b.cipherParams.sameAt(epoch, named) {
			t.Errorf("%s: the cipher of epoch %d is recorded with other algorithms than the sealed root key names", when, epoch)
		}
	}
}

// writeFrame encrypts the text of b's current epoch and keeps the frame.
func writeFrame(t *testing.T, b *Barrier, frames map[uint64][]byte) {
	t.Helper()
	epoch := b.CurrentEpoch()
	frames[epoch], _ = mustRoundTrip(t, b, frameText(epoch))
}

// readFrames checks that b opens the frame of every epoch.
func readFrames(t *testing.T, b *Barrier, frames map[uint64][]byte) {
	t.Helper()
	for epoch, frame := range frames {
		mustDecrypt(t, b, frame, frameText(epoch))
	}
}

// TestKDF_LiveReloadAfterARotation checks that a barrier whose rotation opened an
// epoch under a newly configured KDF adopts its own state live and keeps reading
// every epoch, also when a further reload names fewer of them.
func TestKDF_LiveReloadAfterARotation(t *testing.T) {
	sealed, s, first := sealedUnder(t, AlgAES256GCM, frameText(1))
	frames := map[uint64][]byte{1: first}
	cfg, _ := namedConfig("HKDF-SHA-512", "HMAC-SHA-384")
	cfg.InvocationLimit = -1 // keeps Unseal from rotating
	b := openedWith(t, cfg, s, sealed)
	reload := func(when string, k *SealedRootKey) {
		t.Helper()
		if err := b.SetSealedRootKey(k); err != nil {
			t.Fatalf("SetSealedRootKey %s: %v", when, err)
		}
		checkNamesAgree(t, when, b)
		readFrames(t, b, frames)
	}
	for range 2 {
		mustRotate(t, b)
		writeFrame(t, b, frames)
	}
	every := b.SealedRootKeyData()
	checkRecord(t, "after the rotations", every, namedRecord("HMAC-SHA-384", "HKDF-SHA-512",
		kdfEpoch(1, "HKDF-SHA-256"), kdfEpoch(2, "HKDF-SHA-512")))
	reload("with its own state", every)

	for _, known := range [][]uint64{{2, 3}, {3}} {
		fewer := cloneSealedRootKey(every)
		fewer.KnownEpochs = known
		fewer.Parameters.Epochs = []EpochParameters{kdfEpoch(known[0], "HKDF-SHA-512")}
		restamp(t, s, 1, fewer)
		reload("with fewer epochs", fewer)
	}

	// The stamp names the KDF of every cipher the barrier keeps.
	blob := cloneSealedRootKey(every)
	blob.Parameters, blob.StateMAC = nil, nil
	if err := b.StampSealedStateMAC(context.Background(), blob); err != nil {
		t.Fatalf("StampSealedStateMAC: %v", err)
	}
	checkRecord(t, "after the stamp", blob, every.Parameters)
	readFrames(t, openedWith(t, DefaultBarrierConfig(1), s, blob), frames)

	// A later rotation continues after the epochs the last reload left out.
	b.config.KDF = "HKDF-SHA-384"
	mustRotate(t, b)
	writeFrame(t, b, frames)
	reload("after a later rotation", b.SealedRootKeyData())
}

// TestKDFAndMAC_EarlierFormKeepsTheDefaultNames checks that a sealed root key
// that stays HKDFV2 never has an epoch or a state MAC with a configured name,
// which it has no place for.
func TestKDFAndMAC_EarlierFormKeepsTheDefaultNames(t *testing.T) {
	ctx := context.Background()
	current, s, first := sealedUnder(t, AlgAES256GCM, frameText(1))
	source, _ := namedConfig("", "")
	source.InvocationLimit = -1
	writer := openedWith(t, source, s, current)
	mustRotate(t, writer)
	frames := map[uint64][]byte{1: first}
	writeFrame(t, writer, frames)
	earlier := earlierForm(t, s, 1, writer.SealedRootKeyData())
	unrecorded := cloneSealedRootKey(earlier)
	unrecorded.Algorithm = 0
	restamp(t, s, 1, unrecorded)

	for _, tc := range []struct {
		name      string
		loaded    *SealedRootKey
		persisted bool
	}{
		{"without a persister", earlier, false},
		{"without an algorithm", unrecorded, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frames := maps.Clone(frames)
			alg := tc.loaded.Algorithm
			cfg, _ := namedConfig("HKDF-SHA-512", "HMAC-SHA-512")
			cfg.InvocationLimit = -1
			defaults := DefaultBarrierConfig(1)
			defaults.InvocationLimit = -1
			if alg == 0 {
				cfg.Algorithm, defaults.Algorithm = AlgAES256GCM, AlgAES256GCM
			}
			var refused error
			if !tc.persisted {
				cfg.StatePersister, refused = nil, ErrNoStatePersister
			}
			b := openedWith(t, cfg, s, tc.loaded)
			check := func(when string) {
				t.Helper()
				checkEarlierForm(t, when, b.SealedRootKeyData(), alg)
				checkNamesAgree(t, when, b)
				readFrames(t, b, frames)
				readFrames(t, openedWith(t, defaults, s, b.SealedRootKeyData()), frames)
			}
			check("after Unseal")
			if _, err := b.Rotate(ctx); !errors.Is(err, refused) {
				t.Fatalf("Rotate = %v, want %v", err, refused)
			}
			writeFrame(t, b, frames)
			check("after Rotate")
			if err := b.SetSealedRootKey(b.SealedRootKeyData()); err != nil {
				t.Fatalf("SetSealedRootKey: %v", err)
			}
			check("after a live reload")
			if _, err := b.PurgeEpochsBefore(ctx, 2); !errors.Is(err, refused) {
				t.Fatalf("PurgeEpochsBefore = %v, want %v", err, refused)
			}
			if tc.persisted {
				delete(frames, 1)
			}
			check("after PurgeEpochsBefore")
		})
	}
}

// TestKDFAndMAC_RecordingTheAlgorithmLetsThemApply checks the way out of the
// HKDFV2 form for a sealed root key without an algorithm: once the algorithm that
// reads the data is stamped into it, the next unseal writes HKDFV3 with the
// configured MAC and the next rotation takes the configured KDF.
func TestKDFAndMAC_RecordingTheAlgorithmLetsThemApply(t *testing.T) {
	ctx := context.Background()
	sealed, s, first := sealedUnder(t, AlgAES256GCM, frameText(1))
	frames := map[uint64][]byte{1: first}
	unrecorded := earlierForm(t, s, 1, sealed)
	unrecorded.Algorithm = 0
	restamp(t, s, 1, unrecorded)
	cfg, p := namedConfig("HKDF-SHA-512", "HMAC-SHA-512")
	cfg.InvocationLimit = -1
	cfg.Algorithm = AlgAES256GCM
	b := openedWith(t, cfg, s, unrecorded)
	readFrames(t, b, frames)

	blob := b.SealedRootKeyData()
	blob.Algorithm = b.Algorithm()
	if err := b.StampSealedStateMAC(ctx, blob); err != nil {
		t.Fatalf("StampSealedStateMAC: %v", err)
	}
	checkEarlierForm(t, "the stamped blob", blob, AlgAES256GCM)
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if err := b.SetSealedRootKey(blob); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}
	if err := b.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	persisted, _ := p.snapshot()
	checkRecord(t, "written by the unseal", persisted,
		namedRecord("HMAC-SHA-512", "HKDF-SHA-256", kdfEpoch(1, "HKDF-SHA-256")))
	mustRotate(t, b)
	writeFrame(t, b, frames)
	persisted, _ = p.snapshot()
	checkRecord(t, "written by the rotation", persisted,
		namedRecord("HMAC-SHA-512", "HKDF-SHA-512", kdfEpoch(1, "HKDF-SHA-256"), kdfEpoch(2, "HKDF-SHA-512")))
	readFrames(t, openedWith(t, DefaultBarrierConfig(1), s, persisted), frames)
}

// TestKDFAndMAC_InitializeHoldsWhatItRecords checks that a new barrier whose
// strategy gives it no software epoch key holds the names its sealed root key
// has: none of the configured ones in the marker of StrategyNone.
func TestKDFAndMAC_InitializeHoldsWhatItRecords(t *testing.T) {
	ctx := context.Background()
	cfg, _ := namedConfig("HKDF-SHA-512", "HMAC-SHA-512")
	for name, s := range map[string]SealingStrategy{
		"none":                      NewNoneStrategy(),
		"none without an encryptor": noEncryptorNoneStrategy{NewNoneStrategy()},
		"delegated":                 &hwStrategy{hwEnc: &mockHWEncryptor{prefix: []byte("HW:")}},
	} {
		t.Run(name, func(t *testing.T) {
			b := MustNewBarrier(cfg)
			if err := b.Initialize(ctx, s, Credentials{}); err != nil {
				t.Fatalf("Initialize: %v", err)
			}
			checkNamesAgree(t, "after Initialize", b)
			own := b.SealedRootKeyData()
			if s.ID() == StrategyNone {
				checkEarlierForm(t, "the marker", own, AlgAES256GCM)
			} else {
				checkRecord(t, "the sealed root key", own, namedRecord("HMAC-SHA-512", "HKDF-SHA-512", kdfEpoch(1, "HKDF-SHA-512")))
			}
			if _, bare := s.(noEncryptorNoneStrategy); bare {
				return // Unseal refuses it
			}
			checkNamesAgree(t, "loaded again", openedWith(t, DefaultBarrierConfig(1), s, own))
		})
	}
}

// TestMAC_LiveReloadBelowTheClaimSealsAndUnseals checks that a live reload of a
// lower generation persists the configured MAC, and that the barrier seals and
// unseals with what it then holds.
func TestMAC_LiveReloadBelowTheClaimSealsAndUnseals(t *testing.T) {
	ctx := context.Background()
	sealed, s, first := sealedUnder(t, AlgAES256GCM, frameText(1))
	frames := map[uint64][]byte{1: first}
	want := namedRecord("HMAC-SHA-512", "HKDF-SHA-256", kdfEpoch(1, "HKDF-SHA-256"))
	for name, lower := range map[string]*SealedRootKey{"HKDFV3": sealed, "HKDFV2": earlierForm(t, s, 1, sealed)} {
		t.Run(name, func(t *testing.T) {
			cfg, p := namedConfig("", "HMAC-SHA-512")
			cfg.InvocationLimit = -1
			b := openedWith(t, cfg, s, lower)
			claim := b.LoadGeneration()
			_, before := p.snapshot()
			if err := b.SetSealedRootKey(lower); err != nil {
				t.Fatalf("SetSealedRootKey: %v", err)
			}
			persisted, calls := p.snapshot()
			if calls != before+1 || persisted.LoadGeneration != claim {
				t.Fatalf("%d writes, the last with load generation %d, want one with %d", calls-before, persisted.LoadGeneration, claim)
			}
			checkRecord(t, "persisted by the reload", persisted, want)
			checkNamesAgree(t, "after the reload", b)

			if err := b.Seal(); err != nil {
				t.Fatalf("Seal: %v", err)
			}
			if err := b.Unseal(ctx, s, Credentials{}); err != nil {
				t.Fatalf("Unseal: %v", err)
			}
			checkRecord(t, "after the next unseal", b.SealedRootKeyData(), want)
			readFrames(t, b, frames)
			readFrames(t, openedWith(t, DefaultBarrierConfig(1), s, persisted), frames)
		})
	}
}

// TestMAC_FailedUnsealWritesAnotherKeyDerivationAsLoaded checks that only the
// MAC's name may differ between a loaded state and the claim written in its
// place: the claim of an unseal changes no key derivation.
func TestMAC_FailedUnsealWritesAnotherKeyDerivationAsLoaded(t *testing.T) {
	ctx := context.Background()
	sealed, s, _ := sealedUnder(t, AlgAES256GCM, []byte("data"))
	cfg, p := namedConfig("", "HMAC-SHA-512")
	cfg.InvocationLimit = -1
	b := openedWith(t, cfg, s, sealed)
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	loaded := cloneSealedRootKey(sealed)
	loaded.Parameters.StateMAC.KDF = "HKDF-SHA-384"
	restamp(t, s, 1, loaded)
	if err := b.SetSealedRootKey(loaded); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}
	if err := b.Unseal(ctx, refusingStrategy{s}, Credentials{}); err == nil {
		t.Fatal("the refusing strategy opened the barrier")
	}
	persisted, _ := p.snapshot()
	checkRecord(t, "the write of the failed unseal", persisted, loaded.Parameters)
	if persisted.FailedAttempts != 1 {
		t.Errorf("the write has %d failed attempts, want 1", persisted.FailedAttempts)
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
