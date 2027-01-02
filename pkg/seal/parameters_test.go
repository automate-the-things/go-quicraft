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
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"testing"
)

// defaultEpoch is an entry with the default key derivation.
func defaultEpoch(from uint64, alg SymmetricAlgorithm) EpochParameters {
	return EpochParameters{From: from, AEAD: alg.String(), KDF: "HKDF-SHA-256"}
}

// defaultRecord is a record of epochs with the default MAC.
func defaultRecord(epochs ...EpochParameters) *Parameters {
	return &Parameters{Epochs: epochs, StateMAC: MACParameters{MAC: "HMAC-SHA-256", KDF: "HKDF-SHA-256"}}
}

// checkRecord checks that sealed has the current form with the record want.
func checkRecord(t *testing.T, when string, sealed *SealedRootKey, want *Parameters) {
	t.Helper()
	if sealed.HKDFVersion != HKDFV3 || !reflect.DeepEqual(sealed.Parameters, want) {
		t.Fatalf("%s: version %d with record %+v, want version %d with %+v",
			when, sealed.HKDFVersion, sealed.Parameters, HKDFV3, want)
	}
}

// restamp gives sealed a genuine state MAC under the root key s opens it with.
func restamp(t *testing.T, s SealingStrategy, deploymentID uint64, sealed *SealedRootKey) {
	t.Helper()
	rootKey, err := s.UnsealRootKey(context.Background(), sealed, Credentials{})
	if err != nil {
		t.Fatalf("UnsealRootKey: %v", err)
	}
	if err := StampSealedStateMACWithRootKey(rootKey, deploymentID, sealed); err != nil {
		t.Fatalf("StampSealedStateMACWithRootKey: %v", err)
	}
}

// restampUnchecked is restamp for a blob that a load and a stamp refuse: it
// computes the state MAC alone.
func restampUnchecked(t *testing.T, s SealingStrategy, deploymentID uint64, sealed *SealedRootKey) {
	t.Helper()
	opened := cloneSealedRootKey(sealed)
	opened.Strategy = s.ID()
	rootKey, err := s.UnsealRootKey(context.Background(), opened, Credentials{})
	if err != nil {
		t.Fatalf("UnsealRootKey: %v", err)
	}
	if sealed.StateMAC, err = sealedStateMAC(rootKey, deploymentID, sealed); err != nil {
		t.Fatalf("sealedStateMAC: %v", err)
	}
}

// earlierForm returns sealed as the last candidate wrote it: HKDFV2 without a
// record, under a genuine version-2 state MAC.
func earlierForm(t *testing.T, s SealingStrategy, deploymentID uint64, sealed *SealedRootKey) *SealedRootKey {
	t.Helper()
	earlier := cloneSealedRootKey(sealed)
	earlier.HKDFVersion, earlier.Parameters = HKDFV2, nil
	restamp(t, s, deploymentID, earlier)
	return earlier
}

// countingStrategy counts how often a root key was asked for.
type countingStrategy struct {
	SealingStrategy
	opened int
}

func (c *countingStrategy) UnsealRootKey(ctx context.Context, sealed *SealedRootKey, creds Credentials) ([]byte, error) {
	c.opened++
	return c.SealingStrategy.UnsealRootKey(ctx, sealed, creds)
}

// TestParameters_InitializeRecordsEveryName checks the record Initialize writes
// for every AEAD of the build, and that a rotation and a purge keep it.
func TestParameters_InitializeRecordsEveryName(t *testing.T) {
	ctx := context.Background()
	for id := range 256 {
		alg := SymmetricAlgorithm(id)
		if !alg.Valid() {
			continue // not in this build
		}
		t.Run(alg.String(), func(t *testing.T) {
			if refusedInFIPSMode(t, alg) {
				return
			}
			p := &recordingPersister{}
			cfg := DefaultBarrierConfig(1)
			cfg.Algorithm = alg
			cfg.StatePersister = p.persist
			b := MustNewBarrier(cfg)
			if err := b.Initialize(ctx, testStrategy(t), Credentials{}); err != nil {
				t.Fatalf("Initialize: %v", err)
			}
			want := defaultRecord(defaultEpoch(1, alg))
			checkRecord(t, "after Initialize", b.SealedRootKeyData(), want)
			for range 2 {
				if _, err := b.Rotate(ctx); err != nil {
					t.Fatalf("Rotate: %v", err)
				}
			}
			persisted, _ := p.snapshot()
			checkRecord(t, "after two rotations", persisted, want)
			if _, err := b.PurgeEpochsBefore(ctx, 3); err != nil {
				t.Fatalf("PurgeEpochsBefore: %v", err)
			}
			persisted, _ = p.snapshot()
			checkRecord(t, "after the purge", persisted, want)
		})
	}
}

// mixedBarrier returns an unsealed barrier that knows epoch 1 under AES-128-GCM
// and epoch 2 under AES-256-GCM, its persister, its strategy and a ciphertext
// of epoch 1.
func mixedBarrier(t *testing.T, provider AEADProvider, plaintext []byte) (*Barrier, *recordingPersister, *SoftwareStrategy, []byte) {
	t.Helper()
	sealed, s, ct := sealedUnder(t, AlgAES128GCM, plaintext)
	sealed.Epoch, sealed.KnownEpochs, sealed.Algorithm = 2, []uint64{1, 2}, AlgAES256GCM
	sealed.Parameters = defaultRecord(defaultEpoch(1, AlgAES128GCM), defaultEpoch(2, AlgAES256GCM))
	restamp(t, s, 1, sealed)

	p := &recordingPersister{}
	cfg := DefaultBarrierConfig(1)
	cfg.StatePersister = p.persist
	cfg.AEADProvider = provider
	b := MustNewBarrier(cfg)
	if err := b.SetSealedRootKey(sealed); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	return b, p, s, ct
}

// TestParameters_EachEpochHasItsOwn checks that an epoch is read with the AEAD
// its entry names, that a rotation continues the last entry, and that a purge
// removes an entry only when no known epoch uses it any more.
func TestParameters_EachEpochHasItsOwn(t *testing.T) {
	ctx := context.Background()
	old := []byte("written in epoch 1")
	b, p, s, ct := mixedBarrier(t, nil, old)
	mustDecrypt(t, b, ct, old)
	second, _ := mustRoundTrip(t, b, []byte("written in epoch 2"))
	checkHeaderAlgorithm(t, second, AlgAES256GCM)

	both := defaultRecord(defaultEpoch(1, AlgAES128GCM), defaultEpoch(2, AlgAES256GCM))
	if _, err := b.Rotate(ctx); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	persisted, _ := p.snapshot()
	checkRecord(t, "after the rotation", persisted, both)
	mustDecrypt(t, b, ct, old)

	if _, err := b.PurgeEpochsBefore(ctx, 2); err != nil {
		t.Fatalf("PurgeEpochsBefore: %v", err)
	}
	persisted, _ = p.snapshot()
	checkRecord(t, "after the purge of epoch 1", persisted, defaultRecord(defaultEpoch(2, AlgAES256GCM)))
	mustDecrypt(t, b, second, []byte("written in epoch 2"))

	// A barrier that only knows the one entry reads what the mixed one wrote, so
	// epoch 2 had the key and the cipher its own entry names.
	reopened := MustNewBarrier(testBarrierConfig(1))
	if err := reopened.SetSealedRootKey(persisted); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}
	if err := reopened.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	mustDecrypt(t, reopened, second, []byte("written in epoch 2"))
}

// TestParameters_PurgeKeepsWhatAnEpochUses checks the entries that stay for
// every set of known epochs a purge can leave.
func TestParameters_PurgeKeepsWhatAnEpochUses(t *testing.T) {
	a, err := resolveParameters(defaultRecord(
		defaultEpoch(1, AlgAES128GCM), defaultEpoch(3, AlgAES192GCM), defaultEpoch(4, AlgAES128GCM), defaultEpoch(6, AlgAES256GCM)))
	if err != nil {
		t.Fatalf("resolveParameters: %v", err)
	}
	for _, tc := range []struct {
		known []uint64
		want  []EpochParameters
	}{
		{[]uint64{1, 2, 3, 4, 5, 6}, a.record().Epochs},
		{[]uint64{2, 3, 5, 6}, a.record().Epochs},
		{[]uint64{6, 5, 3}, []EpochParameters{defaultEpoch(3, AlgAES192GCM), defaultEpoch(4, AlgAES128GCM), defaultEpoch(6, AlgAES256GCM)}},
		{[]uint64{2, 5, 7}, []EpochParameters{defaultEpoch(1, AlgAES128GCM), defaultEpoch(6, AlgAES256GCM)}},
		{[]uint64{9}, []EpochParameters{defaultEpoch(6, AlgAES256GCM)}},
	} {
		kept := a.forEpochs(tc.known)
		if got := kept.record().Epochs; !reflect.DeepEqual(got, tc.want) {
			t.Errorf("entries for epochs %v = %+v, want %+v", tc.known, got, tc.want)
		}
		for _, epoch := range tc.known {
			before, _ := a.at(epoch)
			after, ok := kept.at(epoch)
			if !ok || after.alg != before.alg {
				t.Errorf("epochs %v: epoch %d has %s after the purge, want %s", tc.known, epoch, after.alg, before.alg)
			}
		}
	}
}

// TestParameters_LiveReloadComparesEveryRetainedEpoch checks that an unsealed
// barrier refuses an authenticated sealed root key that names other algorithms
// for an earlier epoch whose cipher it holds, and is unchanged by it.
func TestParameters_LiveReloadComparesEveryRetainedEpoch(t *testing.T) {
	old := []byte("written in epoch 1")
	b, p, s, ct := mixedBarrier(t, nil, old)
	own := b.SealedRootKeyData()
	params, ciphers := b.params, maps.Clone(b.ciphers)
	stored, writes := p.snapshot()

	another := cloneSealedRootKey(own)
	another.Parameters.Epochs[0].AEAD = AlgAES192GCM.String()
	single := cloneSealedRootKey(own)
	single.Parameters = defaultRecord(defaultEpoch(1, AlgAES256GCM))
	for name, changed := range map[string]*SealedRootKey{
		"another aead":     another,
		"the current aead": single,
		"the earlier form": earlierForm(t, s, 1, own),
	} {
		// Below the claim, a reload that is adopted writes the stored state too.
		changed.LoadGeneration--
		restamp(t, s, 1, changed)
		if err := b.SetSealedRootKey(changed); !errors.Is(err, ErrLiveReloadKeyChange) {
			t.Errorf("%s: SetSealedRootKey = %v, want ErrLiveReloadKeyChange", name, err)
		}
		if b.params != params || !maps.Equal(b.ciphers, ciphers) || !reflect.DeepEqual(b.SealedRootKeyData(), own) {
			t.Errorf("%s: the refused reload changed the barrier", name)
		}
		if now, n := p.snapshot(); n != writes || !reflect.DeepEqual(now, stored) {
			t.Errorf("%s: the refused reload wrote the stored state", name)
		}
	}
	mustDecrypt(t, b, ct, old)
}

// TestParameters_LiveReloadOfTheSameAlgorithms checks the reloads that change no
// key: fewer epochs, those epochs again, and the other version.
func TestParameters_LiveReloadOfTheSameAlgorithms(t *testing.T) {
	b, _, s, ct := mixedBarrier(t, nil, []byte("written in epoch 1"))
	second, _ := mustRoundTrip(t, b, []byte("written in epoch 2"))
	both := b.SealedRootKeyData()
	fewer := cloneSealedRootKey(both)
	fewer.KnownEpochs, fewer.Parameters = []uint64{2, 3}, defaultRecord(defaultEpoch(2, AlgAES256GCM))
	restamp(t, s, 1, fewer)
	reload := func(what string, k *SealedRootKey) {
		t.Helper()
		if err := b.SetSealedRootKey(k); err != nil {
			t.Fatalf("SetSealedRootKey of %s: %v", what, err)
		}
		if got := b.SealedRootKeyData(); !reflect.DeepEqual(got.Parameters, k.Parameters) || got.HKDFVersion != k.HKDFVersion {
			t.Fatalf("after the reload of %s: version %d with record %+v", what, got.HKDFVersion, got.Parameters)
		}
		mustDecrypt(t, b, second, []byte("written in epoch 2"))
	}
	reload("fewer epochs", fewer)

	// The barrier still holds the cipher of epoch 1, so the epoch is compared
	// with what that cipher was made from although no record names it now.
	changed := cloneSealedRootKey(both)
	changed.Parameters = defaultRecord(defaultEpoch(1, AlgAES256GCM))
	restamp(t, s, 1, changed)
	if err := b.SetSealedRootKey(changed); !errors.Is(err, ErrLiveReloadKeyChange) {
		t.Fatalf("SetSealedRootKey of epoch 1 with another AEAD = %v, want ErrLiveReloadKeyChange", err)
	}
	reload("both epochs", both)
	mustDecrypt(t, b, ct, []byte("written in epoch 1"))

	current, s, ct := sealedUnder(t, AlgAES128GCM, []byte("one AEAD"))
	current.Epoch, current.KnownEpochs = 2, []uint64{1, 2}
	restamp(t, s, 1, current)
	cfg := DefaultBarrierConfig(1)
	cfg.InvocationLimit = -1 // without a persister only an uncounted epoch encrypts
	b = MustNewBarrier(cfg)
	if err := b.SetSealedRootKey(current); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	second, _ = mustRoundTrip(t, b, []byte("written in epoch 2"))
	reload("the earlier form", earlierForm(t, s, 1, current))
	reload("the current form", current)
	mustDecrypt(t, b, ct, []byte("one AEAD"))
}

// TestParameters_LiveReloadKeepsEveryHeldEpochReadable checks that an epoch is
// read with the algorithms its cipher was derived with, also when the sealed
// root key of a live reload no longer names it, and so is an epoch opened after.
func TestParameters_LiveReloadKeepsEveryHeldEpochReadable(t *testing.T) {
	ctx := context.Background()
	b, _, s, first := mixedBarrier(t, nil, []byte("written in epoch 1"))
	frames := map[string][]byte{"written in epoch 1": first}
	write := func(plaintext string) {
		t.Helper()
		ct, _ := mustRoundTrip(t, b, []byte(plaintext))
		checkHeaderAlgorithm(t, ct, AlgAES256GCM)
		frames[plaintext] = ct
	}
	readAll := func() {
		t.Helper()
		for plaintext, ct := range frames {
			mustDecrypt(t, b, ct, []byte(plaintext))
		}
	}
	write("written before the rotation")
	if _, err := b.Rotate(ctx); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	write("written after the rotation")
	readAll()

	fewer := b.SealedRootKeyData()
	fewer.KnownEpochs = fewer.KnownEpochs[1:]
	fewer.Parameters = defaultRecord(defaultEpoch(2, AlgAES256GCM))
	restamp(t, s, 1, fewer)
	if err := b.SetSealedRootKey(fewer); err != nil {
		t.Fatalf("SetSealedRootKey without epoch 1: %v", err)
	}
	checkRecord(t, "after the reload", b.SealedRootKeyData(), fewer.Parameters)
	readAll()

	if _, err := b.Rotate(ctx); err != nil {
		t.Fatalf("Rotate after the reload: %v", err)
	}
	write("written after the reload")
	readAll()
}

// TestParameters_ChangedNameIsRefused changes every field of the record of a
// genuine sealed root key. A change the load cannot see is refused by the state
// MAC, before a cipher is made.
func TestParameters_ChangedNameIsRefused(t *testing.T) {
	ctx := context.Background()
	b, _, s, _ := mixedBarrier(t, nil, []byte("data"))
	if _, err := b.Rotate(ctx); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	genuine := b.SealedRootKeyData() // epochs 1, 2 and 3
	for _, tc := range []struct {
		name   string
		change func(*SealedRootKey)
		want   error
	}{
		{"from", func(k *SealedRootKey) { k.Parameters.Epochs[1].From = 3 }, ErrSealedStateUnauthenticated},
		{"from of the first entry", func(k *SealedRootKey) { k.Parameters.Epochs[0].From = 0 }, ErrSealedStateUnauthenticated},
		{"aead of an earlier epoch", func(k *SealedRootKey) { k.Parameters.Epochs[0].AEAD = "AES-192-GCM" }, ErrSealedStateUnauthenticated},
		{"aead of the current epoch", func(k *SealedRootKey) {
			k.Parameters.Epochs[1].AEAD, k.Algorithm = "AES-192-GCM", AlgAES192GCM
		}, ErrSealedStateUnauthenticated},
		{"entry removed", func(k *SealedRootKey) { k.Parameters.Epochs = k.Parameters.Epochs[:1]; k.Algorithm = AlgAES128GCM }, ErrSealedStateUnauthenticated},
		{"entry added", func(k *SealedRootKey) {
			k.Parameters.Epochs = append(k.Parameters.Epochs, defaultEpoch(3, AlgAES192GCM))
			k.Algorithm = AlgAES192GCM
		}, ErrSealedStateUnauthenticated},
		{"kdf of an epoch", func(k *SealedRootKey) { k.Parameters.Epochs[0].KDF = "HKDF-SHA-512" }, ErrUnsupportedAlgorithm},
		{"mac", func(k *SealedRootKey) { k.Parameters.StateMAC.MAC = "HMAC-SHA-512" }, ErrUnsupportedAlgorithm},
		{"kdf of the mac", func(k *SealedRootKey) { k.Parameters.StateMAC.KDF = "HKDF-SHA-512" }, ErrUnsupportedAlgorithm},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := cloneSealedRootKey(genuine)
			tc.change(changed)
			provider := &recordingAEADProvider{}
			cfg := testBarrierConfig(1)
			cfg.AEADProvider = provider
			b := MustNewBarrier(cfg)
			err := b.SetSealedRootKey(changed)
			if err == nil {
				err = b.Unseal(ctx, s, Credentials{})
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("the changed record gives %v, want %v", err, tc.want)
			}
			if !b.IsSealed() || provider.callCount() != 0 {
				t.Fatalf("sealed = %t after %d ciphers were made, want true after none", b.IsSealed(), provider.callCount())
			}
		})
	}
}

// TestParameters_StateMACCoversEveryName checks the encoding directly, for the
// names the load refuses before the MAC could.
func TestParameters_StateMACCoversEveryName(t *testing.T) {
	rootKey := bytes.Repeat([]byte{7}, rootKeySize)
	tag := func(change func(*SealedRootKey)) string {
		k := goldenSealedState()
		k.HKDFVersion = HKDFV3
		k.Parameters = defaultRecord(defaultEpoch(7, AlgAES128GCM), defaultEpoch(9, AlgAES256GCM))
		change(k)
		mac, err := sealedStateMAC(rootKey, 1, k)
		if err != nil {
			t.Fatalf("sealedStateMAC: %v", err)
		}
		return string(mac)
	}
	seen := map[string]string{tag(func(*SealedRootKey) {}): "the genuine record"}
	for name, change := range map[string]func(*SealedRootKey){
		"from":         func(k *SealedRootKey) { k.Parameters.Epochs[1].From = 8 },
		"aead":         func(k *SealedRootKey) { k.Parameters.Epochs[0].AEAD = "AES-192-GCM" },
		"kdf":          func(k *SealedRootKey) { k.Parameters.Epochs[0].KDF = "HKDF-SHA-512" },
		"order":        func(k *SealedRootKey) { e := k.Parameters.Epochs; e[0], e[1] = e[1], e[0] },
		"fewer":        func(k *SealedRootKey) { k.Parameters.Epochs = k.Parameters.Epochs[:1] },
		"moved length": func(k *SealedRootKey) { e := &k.Parameters.Epochs[0]; e.AEAD, e.KDF = e.AEAD+e.KDF[:1], e.KDF[1:] },
	} {
		got := tag(change)
		if other, ok := seen[got]; ok {
			t.Errorf("the change %q has the tag of %s", name, other)
		}
		seen[got] = name
	}
}

// TestParameters_RemovedRecordIsRefused checks that the version and the record
// belong together in both directions, and that neither form passes as the
// other.
func TestParameters_RemovedRecordIsRefused(t *testing.T) {
	ctx := context.Background()
	genuine, s, _ := sealedUnder(t, AlgAES256GCM, []byte("data"))
	earlier := earlierForm(t, s, 1, genuine)

	for name, change := range map[string]func(*SealedRootKey){
		"HKDFV3 without a record": func(k *SealedRootKey) { k.Parameters = nil },
		"HKDFV2 with a record":    func(k *SealedRootKey) { k.HKDFVersion = HKDFV2 },
	} {
		for _, sealed := range []bool{true, false} {
			base := genuine
			b := MustNewBarrier(testBarrierConfig(1))
			if !sealed {
				if err := b.SetSealedRootKey(genuine); err != nil {
					t.Fatalf("SetSealedRootKey: %v", err)
				}
				if err := b.Unseal(ctx, s, Credentials{}); err != nil {
					t.Fatalf("Unseal: %v", err)
				}
				base = b.SealedRootKeyData()
			}
			changed := cloneSealedRootKey(base)
			change(changed)
			if err := b.SetSealedRootKey(changed); !errors.Is(err, ErrInvalidSealedParameters) {
				t.Errorf("%s, sealed = %t: SetSealedRootKey = %v, want ErrInvalidSealedParameters", name, sealed, err)
			}
		}
	}

	asEarlier := cloneSealedRootKey(genuine)
	asEarlier.HKDFVersion, asEarlier.Parameters = HKDFV2, nil
	asCurrent := cloneSealedRootKey(earlier)
	asCurrent.HKDFVersion, asCurrent.Parameters = HKDFV3, genuine.Parameters.clone()
	for name, changed := range map[string]*SealedRootKey{"HKDFV3 made HKDFV2": asEarlier, "HKDFV2 made HKDFV3": asCurrent} {
		b := MustNewBarrier(testBarrierConfig(1))
		if err := b.SetSealedRootKey(changed); err != nil {
			t.Fatalf("%s: SetSealedRootKey: %v", name, err)
		}
		if err := b.Unseal(ctx, s, Credentials{}); !errors.Is(err, ErrSealedStateUnauthenticated) {
			t.Errorf("%s: Unseal = %v, want ErrSealedStateUnauthenticated", name, err)
		}
	}
}

// TestParameters_UnknownNameUsesNoKey checks that a name this build does not
// have, for any use and for any epoch, is refused before the strategy or the
// AEAD provider is called, and that the error says which name it is.
func TestParameters_UnknownNameUsesNoKey(t *testing.T) {
	ctx := context.Background()
	b, _, s, _ := mixedBarrier(t, nil, []byte("data"))
	genuine := b.SealedRootKeyData()
	for _, tc := range []struct {
		name   string
		change func(*Parameters)
		want   UnsupportedParameterError
	}{
		{"aead of an earlier epoch", func(p *Parameters) { p.Epochs[0].AEAD = "AEGIS-256" }, UnsupportedParameterError{"aead", "AEGIS-256"}},
		{"aead in lower case", func(p *Parameters) { p.Epochs[1].AEAD = "aes-256-gcm" }, UnsupportedParameterError{"aead", "aes-256-gcm"}},
		{"no aead", func(p *Parameters) { p.Epochs[1].AEAD = "" }, UnsupportedParameterError{"aead", ""}},
		{"kdf of an earlier epoch", func(p *Parameters) { p.Epochs[0].KDF = "HKDF-MD5" }, UnsupportedParameterError{"kdf", "HKDF-MD5"}},
		{"mac", func(p *Parameters) { p.StateMAC.MAC = "HMAC-MD5" }, UnsupportedParameterError{"mac", "HMAC-MD5"}},
		{"kdf of the mac", func(p *Parameters) { p.StateMAC.KDF = "" }, UnsupportedParameterError{"kdf", ""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := cloneSealedRootKey(genuine)
			tc.change(changed.Parameters)
			provider := &recordingAEADProvider{}
			cfg := testBarrierConfig(1)
			cfg.AEADProvider = provider
			b := MustNewBarrier(cfg)
			strategy := &countingStrategy{SealingStrategy: s}

			check := func(what string, err error) {
				t.Helper()
				var unknown *UnsupportedParameterError
				if !errors.As(err, &unknown) || *unknown != tc.want || !errors.Is(err, ErrUnsupportedAlgorithm) {
					t.Fatalf("%s = %v, want %+v matching ErrUnsupportedAlgorithm", what, err, tc.want)
				}
			}
			check("SetSealedRootKey", b.SetSealedRootKey(changed))
			if err := b.Unseal(ctx, strategy, Credentials{}); err == nil {
				t.Fatal("Unseal opened a barrier that refused its sealed root key")
			}
			if strategy.opened != 0 || provider.callCount() != 0 {
				t.Fatalf("strategy called %d times and provider %d times, want neither", strategy.opened, provider.callCount())
			}
			tag := bytes.Clone(changed.StateMAC)
			check("StampSealedStateMACWithRootKey", StampSealedStateMACWithRootKey(make([]byte, rootKeySize), 1, changed))
			if !bytes.Equal(changed.StateMAC, tag) {
				t.Fatal("the refused stamp changed the state MAC")
			}
		})
	}
}

// TestParameters_RecordIsCheckedBeforeTheAlgorithm checks that the record
// decides a refusal before the number in Algorithm and the configuration are
// compared with it: a name this build does not have is reported by that name.
func TestParameters_RecordIsCheckedBeforeTheAlgorithm(t *testing.T) {
	genuine, s, _ := sealedUnder(t, AlgAES256GCM, []byte("data"))
	unnamed := cloneSealedRootKey(genuine)
	unnamed.Parameters.Epochs[0].AEAD = "AEGIS-256"
	want := UnsupportedParameterError{"aead", "AEGIS-256"}
	live := MustNewBarrier(testBarrierConfig(1))
	if err := live.SetSealedRootKey(genuine); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}
	if err := live.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	unnamedLive := live.SealedRootKeyData()
	unnamedLive.Parameters.Epochs[0].AEAD = "AEGIS-256"

	for _, configured := range []SymmetricAlgorithm{0, AlgAES256GCM, AlgAES128GCM} {
		cfg := testBarrierConfig(1)
		cfg.Algorithm = configured
		for _, alg := range []SymmetricAlgorithm{AlgAES256GCM, AlgAES192GCM, unknownAlg, 0} {
			unnamed.Algorithm, unnamedLive.Algorithm = alg, alg
			err := MustNewBarrier(cfg).SetSealedRootKey(unnamed)
			var unknown *UnsupportedParameterError
			if !errors.As(err, &unknown) || *unknown != want || !errors.Is(err, ErrUnsupportedAlgorithm) {
				t.Errorf("algorithm %#x with %#x configured: SetSealedRootKey = %v, want %+v", byte(alg), byte(configured), err, want)
			}
			unknown = nil
			err = live.SetSealedRootKey(unnamedLive)
			if !errors.As(err, &unknown) || *unknown != want || errors.Is(err, ErrLiveReloadKeyChange) != (alg != AlgAES256GCM) {
				t.Errorf("algorithm %#x on an unsealed barrier: SetSealedRootKey = %v, want %+v", byte(alg), err, want)
			}
		}

		for _, alg := range []SymmetricAlgorithm{0, unknownAlg, AlgAES192GCM} {
			other := cloneSealedRootKey(genuine)
			other.Algorithm = alg
			if err := MustNewBarrier(cfg).SetSealedRootKey(other); !errors.Is(err, ErrInvalidSealedParameters) {
				t.Errorf("algorithm %#x beside another name with %#x configured: SetSealedRootKey = %v, want ErrInvalidSealedParameters",
					byte(alg), byte(configured), err)
			}
		}
	}

	cfg := testBarrierConfig(1)
	cfg.Algorithm = AlgAES128GCM
	var mismatch *AlgorithmMismatchError
	err := MustNewBarrier(cfg).SetSealedRootKey(genuine)
	if !errors.As(err, &mismatch) || mismatch.Sealed != AlgAES256GCM || mismatch.Configured != AlgAES128GCM {
		t.Errorf("another algorithm configured: SetSealedRootKey = %v, want *AlgorithmMismatchError", err)
	}
}

// TestParameters_ShapeIsRefused checks that the entries must describe exactly
// the known epochs, and that what does is accepted.
func TestParameters_ShapeIsRefused(t *testing.T) {
	genuine, _, _ := sealedUnder(t, AlgAES256GCM, []byte("data"))
	a, b := AlgAES128GCM, AlgAES256GCM
	for _, tc := range []struct {
		name   string
		epochs []EpochParameters
		valid  bool
	}{
		{"one entry", []EpochParameters{defaultEpoch(2, b)}, true},
		{"first entry below the lowest epoch", []EpochParameters{defaultEpoch(1, a), defaultEpoch(3, b)}, true},
		{"an entry from an epoch that is gone", []EpochParameters{defaultEpoch(2, a), defaultEpoch(4, b)}, true},
		{"no entry", nil, false},
		{"first entry above the lowest epoch", []EpochParameters{defaultEpoch(3, b)}, false},
		{"descending", []EpochParameters{defaultEpoch(2, a), defaultEpoch(1, b)}, false},
		{"one epoch twice", []EpochParameters{defaultEpoch(2, a), defaultEpoch(2, b)}, false},
		{"equal neighbours", []EpochParameters{defaultEpoch(2, b), defaultEpoch(3, b)}, false},
		{"last entry above the current epoch", []EpochParameters{defaultEpoch(2, a), defaultEpoch(6, b)}, false},
		{"first entry covers no known epoch", []EpochParameters{defaultEpoch(1, a), defaultEpoch(2, b)}, false},
		{"middle entry covers no known epoch", []EpochParameters{defaultEpoch(2, b), defaultEpoch(4, a), defaultEpoch(5, b)}, false},
		{"last entry is not the algorithm", []EpochParameters{defaultEpoch(2, b), defaultEpoch(5, a)}, false},
		{"more entries than epochs", []EpochParameters{defaultEpoch(1, b), defaultEpoch(2, a), defaultEpoch(3, b), defaultEpoch(5, b)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := cloneSealedRootKey(genuine)
			changed.Epoch, changed.KnownEpochs = 5, []uint64{5, 2, 3}
			changed.Parameters.Epochs = tc.epochs
			err := MustNewBarrier(testBarrierConfig(1)).SetSealedRootKey(changed)
			if tc.valid && err != nil {
				t.Fatalf("SetSealedRootKey = %v, want it accepted", err)
			}
			if !tc.valid && !errors.Is(err, ErrInvalidSealedParameters) {
				t.Fatalf("SetSealedRootKey = %v, want ErrInvalidSealedParameters", err)
			}
		})
	}
}

// TestParameters_ChaChaNameFollowsTheMode checks that an earlier epoch under a
// ChaCha20 name is refused with the error of a configuration in FIPS mode and by
// a build without the cipher, and loads otherwise.
func TestParameters_ChaChaNameFollowsTheMode(t *testing.T) {
	sealed, _, _ := sealedUnder(t, AlgAES256GCM, []byte("data"))
	sealed.Epoch, sealed.KnownEpochs = 2, []uint64{1, 2}
	sealed.Parameters = defaultRecord(
		EpochParameters{From: 1, AEAD: "ChaCha20-Poly1305", KDF: "HKDF-SHA-256"}, defaultEpoch(2, AlgAES256GCM))
	named := BarrierConfig{Algorithm: AlgChaCha20Poly1305, DeploymentID: 1}
	want := named.Validate()
	if err := MustNewBarrier(testBarrierConfig(1)).SetSealedRootKey(sealed); !errors.Is(err, want) {
		t.Fatalf("SetSealedRootKey = %v, want %v", err, want)
	}
}

// TestParameters_NoneStrategyHasNoRecord checks that the strategy none, which
// uses no algorithm, keeps HKDFV2 without a record, also after a restart.
func TestParameters_NoneStrategyHasNoRecord(t *testing.T) {
	ctx := context.Background()
	p := &recordingPersister{}
	cfg := DefaultBarrierConfig(1)
	cfg.StatePersister = p.persist
	b := MustNewBarrier(cfg)
	if err := b.Initialize(ctx, NewNoneStrategy(), Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	marker, err := NewNoneStrategy().SealRootKey(ctx, nil, Credentials{})
	if err != nil {
		t.Fatalf("SealRootKey: %v", err)
	}
	check := func(when string, k *SealedRootKey) {
		t.Helper()
		if k.HKDFVersion != HKDFV2 || k.Parameters != nil {
			t.Fatalf("%s: version %d with record %+v, want version %d without one", when, k.HKDFVersion, k.Parameters, HKDFV2)
		}
	}
	check("marker", marker)
	check("Initialize", b.SealedRootKeyData())
	for _, k := range []*SealedRootKey{marker, b.SealedRootKeyData()} {
		b := MustNewBarrier(cfg)
		if err := b.SetSealedRootKey(k); err != nil {
			t.Fatalf("SetSealedRootKey: %v", err)
		}
		if err := b.Unseal(ctx, NewNoneStrategy(), Credentials{}); err != nil {
			t.Fatalf("Unseal: %v", err)
		}
		check("after Unseal", b.SealedRootKeyData())
	}
	if persisted, _ := p.snapshot(); persisted != nil {
		check("persisted", persisted)
	}
}

// TestParameters_NoneStrategyWithARecordIsRefused checks that a record beside
// the strategy none is refused at load, on a sealed barrier and a live one, and
// that no key is used.
func TestParameters_NoneStrategyWithARecordIsRefused(t *testing.T) {
	ctx := context.Background()
	plaintext := []byte("data")
	genuine, s, ct := sealedUnder(t, AlgAES256GCM, plaintext)
	changed := cloneSealedRootKey(genuine)
	changed.Strategy = StrategyNone

	b := MustNewBarrier(testBarrierConfig(1))
	if err := b.SetSealedRootKey(changed); !errors.Is(err, ErrInvalidSealedParameters) {
		t.Fatalf("SetSealedRootKey = %v, want ErrInvalidSealedParameters", err)
	}
	strategy := &countingStrategy{SealingStrategy: s}
	if err := b.Unseal(ctx, strategy, Credentials{}); err == nil || strategy.opened != 0 {
		t.Fatalf("Unseal after the refusal = %v with %d strategy calls, want an error and none", err, strategy.opened)
	}

	if err := b.SetSealedRootKey(genuine); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}
	if err := b.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	live := b.SealedRootKeyData()
	live.Strategy = StrategyNone
	restampUnchecked(t, s, 1, live)
	if err := b.SetSealedRootKey(live); !errors.Is(err, ErrInvalidSealedParameters) {
		t.Fatalf("SetSealedRootKey on an unsealed barrier = %v, want ErrInvalidSealedParameters", err)
	}
	mustDecrypt(t, b, ct, plaintext)
}

// TestParameters_StampFillsTheBarriersRecord covers an embedder that seals the
// root key again and copies only the fields it knows.
func TestParameters_StampFillsTheBarriersRecord(t *testing.T) {
	ctx := context.Background()
	old := []byte("written in epoch 1")
	b, _, s, ct := mixedBarrier(t, nil, old)
	own := b.SealedRootKeyData()

	resealed := cloneSealedRootKey(own)
	resealed.Parameters = nil
	if err := b.StampSealedStateMAC(ctx, resealed); err != nil {
		t.Fatalf("StampSealedStateMAC without a record: %v", err)
	}
	checkRecord(t, "after the stamp", resealed, own.Parameters)
	next := MustNewBarrier(testBarrierConfig(1))
	if err := next.SetSealedRootKey(resealed); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}
	if err := next.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	mustDecrypt(t, next, ct, old)

	// Only the epochs the blob names are described.
	fewer := cloneSealedRootKey(own)
	fewer.Parameters, fewer.KnownEpochs = nil, []uint64{2}
	if err := b.StampSealedStateMAC(ctx, fewer); err != nil {
		t.Fatalf("StampSealedStateMAC for one epoch: %v", err)
	}
	checkRecord(t, "for one epoch", fewer, defaultRecord(defaultEpoch(2, AlgAES256GCM)))

	for name, change := range map[string]func(*SealedRootKey){
		"another aead":   func(k *SealedRootKey) { k.Parameters.Epochs[0].AEAD = "AES-192-GCM" },
		"another from":   func(k *SealedRootKey) { k.Parameters.Epochs[0].From = 0 },
		"one entry less": func(k *SealedRootKey) { k.Parameters.Epochs = k.Parameters.Epochs[1:] },
		"HKDFV2":         func(k *SealedRootKey) { k.HKDFVersion = HKDFV2 },
	} {
		changed := cloneSealedRootKey(own)
		change(changed)
		before := cloneSealedRootKey(changed)
		if err := b.StampSealedStateMAC(ctx, changed); !errors.Is(err, ErrInvalidSealedParameters) {
			t.Errorf("%s: StampSealedStateMAC = %v, want ErrInvalidSealedParameters", name, err)
		}
		if !reflect.DeepEqual(changed, before) {
			t.Errorf("%s: the refused stamp changed the sealed root key", name)
		}
	}
}

// unsealedWith returns a barrier that holds the key of sealed and stays in the
// epoch sealed names.
func unsealedWith(t *testing.T, s SealingStrategy, sealed *SealedRootKey) *Barrier {
	t.Helper()
	cfg := DefaultBarrierConfig(1)
	cfg.InvocationLimit = -1 // an uncounted epoch encrypts without a rotation
	b := MustNewBarrier(cfg)
	if err := b.SetSealedRootKey(sealed); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	return b
}

// reloadedWithoutEpoch returns an unsealed barrier that holds the ciphers of
// epoch 1 under AES-128-GCM, 2 under AES-256-GCM and 3 under AES-128-GCM, after
// a live reload that left out the epoch dropped. It also returns the strategy,
// the sealed root key from before the reload, and a frame of every epoch, whose
// plaintext is frameText of it.
func reloadedWithoutEpoch(t *testing.T, dropped uint64) (*Barrier, *SoftwareStrategy, *SealedRootKey, map[uint64][]byte) {
	t.Helper()
	sealed, s, first := sealedUnder(t, AlgAES128GCM, frameText(1))
	frames := map[uint64][]byte{1: first}
	var b *Barrier
	for _, next := range []EpochParameters{defaultEpoch(2, AlgAES256GCM), defaultEpoch(3, AlgAES128GCM)} {
		alg, err := SymmetricAlgorithmByName(next.AEAD)
		if err != nil {
			t.Fatalf("SymmetricAlgorithmByName: %v", err)
		}
		sealed.Epoch, sealed.Algorithm = next.From, alg
		sealed.KnownEpochs = append(sealed.KnownEpochs, next.From)
		sealed.Parameters.Epochs = append(sealed.Parameters.Epochs, next)
		restamp(t, s, 1, sealed)
		b = unsealedWith(t, s, sealed)
		frames[next.From], _ = mustRoundTrip(t, b, frameText(next.From))
	}

	// The entry of epoch 1 reaches over the gap an epoch 2 leaves, and an entry
	// from epoch 1 on over the gap an epoch 1 leaves.
	fewer := cloneSealedRootKey(sealed)
	fewer.KnownEpochs = slices.DeleteFunc(fewer.KnownEpochs, func(epoch uint64) bool { return epoch == dropped })
	switch dropped {
	case 1:
		fewer.Parameters = defaultRecord(defaultEpoch(1, AlgAES256GCM), defaultEpoch(3, AlgAES128GCM))
	case 2:
		fewer.Parameters = defaultRecord(defaultEpoch(1, AlgAES128GCM))
	}
	restamp(t, s, 1, fewer)
	if err := b.SetSealedRootKey(fewer); err != nil {
		t.Fatalf("SetSealedRootKey without epoch %d: %v", dropped, err)
	}
	return b, s, sealed, frames
}

// frameText is the plaintext of the frame reloadedWithoutEpoch writes in epoch.
func frameText(epoch uint64) []byte {
	return fmt.Appendf(nil, "written in epoch %d", epoch)
}

// checkStampRefused checks that b refuses to stamp sealed and leaves it as it is.
func checkStampRefused(t *testing.T, b *Barrier, what string, sealed *SealedRootKey) {
	t.Helper()
	before := cloneSealedRootKey(sealed)
	if err := b.StampSealedStateMAC(context.Background(), sealed); !errors.Is(err, ErrInvalidSealedParameters) {
		t.Errorf("%s: StampSealedStateMAC = %v, want ErrInvalidSealedParameters", what, err)
	}
	if !reflect.DeepEqual(sealed, before) {
		t.Errorf("%s: the refused stamp changed the sealed root key", what)
	}
}

// TestParameters_StampDescribesTheKeptCiphers checks that a stamp describes an
// epoch the loaded record no longer names by the cipher the barrier keeps for
// it, so every frame opens after the stamped blob is loaded elsewhere.
func TestParameters_StampDescribesTheKeptCiphers(t *testing.T) {
	for _, dropped := range []uint64{1, 2} {
		t.Run(fmt.Sprintf("without epoch %d", dropped), func(t *testing.T) {
			b, s, every, frames := reloadedWithoutEpoch(t, dropped)

			blob := cloneSealedRootKey(every)
			blob.Parameters, blob.StateMAC = nil, nil
			if err := b.StampSealedStateMAC(context.Background(), blob); err != nil {
				t.Fatalf("StampSealedStateMAC without a record: %v", err)
			}
			checkRecord(t, "after the stamp", blob, every.Parameters)
			fresh := unsealedWith(t, s, blob)
			for epoch, frame := range frames {
				mustDecrypt(t, fresh, frame, frameText(epoch))
			}

			given := cloneSealedRootKey(every)
			given.StateMAC = nil
			if err := b.StampSealedStateMAC(context.Background(), given); err != nil {
				t.Fatalf("StampSealedStateMAC with the record of the kept ciphers: %v", err)
			}

			// What the barrier itself holds is stamped as it is.
			own := b.SealedRootKeyData()
			own.StateMAC = nil
			if err := b.StampSealedStateMAC(context.Background(), own); err != nil {
				t.Fatalf("StampSealedStateMAC of the loaded blob: %v", err)
			}
			checkRecord(t, "of the loaded blob", own, b.SealedRootKeyData().Parameters)
		})
	}
}

// TestParameters_StampRefusesAnotherAEADForAKeptCipher checks that the loaded
// record, whose entries cover the epoch it no longer names, is refused for a
// blob that names this epoch: the barrier keeps a cipher of another AEAD for it.
func TestParameters_StampRefusesAnotherAEADForAKeptCipher(t *testing.T) {
	for _, dropped := range []uint64{1, 2} {
		b, _, every, _ := reloadedWithoutEpoch(t, dropped)
		blob := cloneSealedRootKey(every)
		blob.Parameters = b.SealedRootKeyData().Parameters
		checkStampRefused(t, b, fmt.Sprintf("epoch %d", dropped), blob)
	}
}

// TestParameters_StampGuessesNoEpoch checks that an epoch the barrier neither
// keeps a cipher for nor finds in the loaded blob is refused, although an entry
// of the record reaches over it. An epoch above the current one is described as
// a rotation would describe it.
func TestParameters_StampGuessesNoEpoch(t *testing.T) {
	ctx := context.Background()
	_, s, every, _ := reloadedWithoutEpoch(t, 2)
	gap := cloneSealedRootKey(every)
	gap.KnownEpochs, gap.Parameters = []uint64{1, 3}, defaultRecord(defaultEpoch(1, AlgAES128GCM))
	restamp(t, s, 1, gap)
	b := unsealedWith(t, s, gap)

	blob := cloneSealedRootKey(gap)
	blob.KnownEpochs = []uint64{1, 2, 3}
	checkStampRefused(t, b, "with a record", blob)
	blob.Parameters = nil
	checkStampRefused(t, b, "without a record", blob)

	blob.Epoch, blob.KnownEpochs = 5, []uint64{1, 3, 5}
	if err := b.StampSealedStateMAC(ctx, blob); err != nil {
		t.Fatalf("StampSealedStateMAC for a later epoch: %v", err)
	}
	checkRecord(t, "for a later epoch", blob, gap.Parameters)
}

// TestParameters_StampRefusesWhatALoadRefuses checks that both stamps judge an
// HKDFV3 blob as a load does, and leave a refused one unchanged.
func TestParameters_StampRefusesWhatALoadRefuses(t *testing.T) {
	ctx := context.Background()
	b, _, s, _ := mixedBarrier(t, nil, []byte("data"))
	own := b.SealedRootKeyData()
	rootKey, err := s.UnsealRootKey(ctx, own, Credentials{})
	if err != nil {
		t.Fatalf("UnsealRootKey: %v", err)
	}
	for name, change := range map[string]func(*SealedRootKey){
		"the algorithm of an earlier epoch": func(k *SealedRootKey) { k.Algorithm = AlgAES128GCM },
		"an unknown algorithm":              func(k *SealedRootKey) { k.Algorithm = unknownAlg },
		"no algorithm":                      func(k *SealedRootKey) { k.Algorithm = 0 },
		"the strategy none":                 func(k *SealedRootKey) { k.Strategy = StrategyNone },
	} {
		for _, recorded := range []bool{true, false} {
			changed := cloneSealedRootKey(own)
			change(changed)
			if !recorded {
				changed.Parameters = nil // the barrier fills in its own
			}
			before := cloneSealedRootKey(changed)
			if err := MustNewBarrier(testBarrierConfig(1)).SetSealedRootKey(changed); !errors.Is(err, ErrInvalidSealedParameters) {
				t.Errorf("%s, record %t: SetSealedRootKey = %v, want ErrInvalidSealedParameters", name, recorded, err)
			}
			if err := b.StampSealedStateMAC(ctx, changed); !errors.Is(err, ErrInvalidSealedParameters) {
				t.Errorf("%s, record %t: StampSealedStateMAC = %v, want ErrInvalidSealedParameters", name, recorded, err)
			}
			if !reflect.DeepEqual(changed, before) {
				t.Errorf("%s, record %t: the refused stamp changed the sealed root key", name, recorded)
				changed = cloneSealedRootKey(before)
			}
			if err := StampSealedStateMACWithRootKey(rootKey, 1, changed); !errors.Is(err, ErrInvalidSealedParameters) {
				t.Errorf("%s, record %t: StampSealedStateMACWithRootKey = %v, want ErrInvalidSealedParameters", name, recorded, err)
			}
			if !reflect.DeepEqual(changed, before) {
				t.Errorf("%s, record %t: the refused stamp with the root key changed the sealed root key", name, recorded)
			}
		}
	}
}

// TestParameters_StampOfTheEarlierForm checks that the earlier form, which means
// one algorithm for every epoch it names, is stamped only when each of those
// epochs has that algorithm in the barrier.
func TestParameters_StampOfTheEarlierForm(t *testing.T) {
	ctx := context.Background()
	b, _, _, _ := mixedBarrier(t, nil, []byte("data"))
	own := b.SealedRootKeyData()
	own.HKDFVersion, own.Parameters = HKDFV2, nil
	for _, tc := range []struct {
		name  string
		alg   SymmetricAlgorithm
		epoch uint64
		known []uint64
		valid bool
	}{
		{"every epoch", AlgAES256GCM, 3, []uint64{1, 2, 3}, false},
		{"the algorithm of the earliest epoch", AlgAES128GCM, 3, []uint64{1, 2, 3}, false},
		{"another algorithm for one epoch", AlgAES192GCM, 3, []uint64{3}, false},
		{"an unknown algorithm", unknownAlg, 3, []uint64{3}, false},
		{"an epoch below the barrier's first", AlgAES256GCM, 3, []uint64{0, 3}, false},
		{"the epochs of the current algorithm", AlgAES256GCM, 3, []uint64{3, 2}, true},
		{"the earliest epoch alone", AlgAES128GCM, 1, []uint64{1}, true},
		{"no algorithm, which means the barrier's", 0, 3, []uint64{2, 3}, true},
		{"no algorithm for an epoch of another", 0, 3, []uint64{1, 3}, false},
	} {
		blob := cloneSealedRootKey(own)
		blob.Algorithm, blob.Epoch, blob.KnownEpochs, blob.StateMAC = tc.alg, tc.epoch, tc.known, nil
		before := cloneSealedRootKey(blob)
		err := b.StampSealedStateMAC(ctx, blob)
		if tc.valid {
			if err != nil || len(blob.StateMAC) == 0 || blob.Parameters != nil {
				t.Errorf("%s: StampSealedStateMAC = %v with MAC %x and record %+v, want a MAC and no record",
					tc.name, err, blob.StateMAC, blob.Parameters)
			}
			continue
		}
		if !errors.Is(err, ErrInvalidSealedParameters) {
			t.Errorf("%s: StampSealedStateMAC = %v, want ErrInvalidSealedParameters", tc.name, err)
		}
		if !reflect.DeepEqual(blob, before) {
			t.Errorf("%s: the refused stamp changed the sealed root key", tc.name)
		}
	}
}

// TestParameters_StampOfTheEarlierFormAsksTheKeptCiphers checks that the earlier
// form is refused when one of its epochs has a kept cipher of another AEAD, also
// after a live reload whose record covers that epoch without naming it, and when
// the barrier has nothing for one of them.
func TestParameters_StampOfTheEarlierFormAsksTheKeptCiphers(t *testing.T) {
	b, s, every, _ := reloadedWithoutEpoch(t, 2)
	blob := cloneSealedRootKey(every)
	blob.HKDFVersion, blob.Parameters = HKDFV2, nil
	checkStampRefused(t, b, "a kept cipher of another aead", blob)

	// The kept cipher of an epoch the record does not name decides for it alone.
	blob.Epoch, blob.KnownEpochs, blob.Algorithm = 2, []uint64{2}, AlgAES256GCM
	if err := b.StampSealedStateMAC(context.Background(), blob); err != nil {
		t.Errorf("StampSealedStateMAC for the epoch of the kept cipher: %v", err)
	}

	without := b.SealedRootKeyData()
	blob = cloneSealedRootKey(every)
	blob.HKDFVersion, blob.Parameters = HKDFV2, nil
	checkStampRefused(t, unsealedWith(t, s, without), "an epoch the barrier does not have", blob)
}

// TestParameters_StampedEarlierFormLoads checks that a fresh barrier with the
// same configuration loads and unseals every HKDFV2 blob the barrier stamps, also
// one that recorded no algorithm, and that a refused one still records none.
func TestParameters_StampedEarlierFormLoads(t *testing.T) {
	ctx := context.Background()
	for _, configured := range []SymmetricAlgorithm{0, AlgAES128GCM} {
		t.Run(fmt.Sprintf("configured %d", configured), func(t *testing.T) {
			sealed, s, frame := sealedUnder(t, AlgAES128GCM, frameText(1))
			cfg := testBarrierConfig(1)
			cfg.Algorithm = configured
			load := func(blob *SealedRootKey) *Barrier {
				t.Helper()
				b := MustNewBarrier(cfg)
				if err := b.SetSealedRootKey(blob); err != nil {
					t.Fatalf("SetSealedRootKey: %v", err)
				}
				if err := b.Unseal(ctx, s, Credentials{}); err != nil {
					t.Fatalf("Unseal: %v", err)
				}
				return b
			}
			b := load(sealed)
			for _, recorded := range []SymmetricAlgorithm{0, AlgAES128GCM} {
				blob := cloneSealedRootKey(sealed)
				blob.HKDFVersion, blob.Parameters = HKDFV2, nil
				blob.Algorithm, blob.StateMAC = recorded, nil
				if err := b.StampSealedStateMAC(ctx, blob); err != nil {
					t.Fatalf("StampSealedStateMAC with algorithm %d: %v", recorded, err)
				}
				if blob.Algorithm != AlgAES128GCM {
					t.Errorf("the stamped blob records algorithm %d, want %d", blob.Algorithm, AlgAES128GCM)
				}
				mustDecrypt(t, load(blob), frame, frameText(1))
			}

			refused := cloneSealedRootKey(sealed)
			refused.HKDFVersion, refused.Parameters, refused.Algorithm = HKDFV2, nil, 0
			refused.KnownEpochs = []uint64{0, 1}
			checkStampRefused(t, b, "no algorithm and an epoch 0", refused)
		})
	}
}

// TestParameters_StampWithRootKeyNeedsTheRecord checks the stamp that has no
// barrier to ask for a missing record.
func TestParameters_StampWithRootKeyNeedsTheRecord(t *testing.T) {
	genuine, s, _ := sealedUnder(t, AlgAES256GCM, []byte("data"))
	rootKey, err := s.UnsealRootKey(context.Background(), genuine, Credentials{})
	if err != nil {
		t.Fatalf("UnsealRootKey: %v", err)
	}
	complete := cloneSealedRootKey(genuine)
	complete.StateMAC = nil
	if err := StampSealedStateMACWithRootKey(rootKey, 1, complete); err != nil {
		t.Fatalf("StampSealedStateMACWithRootKey: %v", err)
	}
	if !bytes.Equal(complete.StateMAC, genuine.StateMAC) {
		t.Fatal("the stamp is not the one Initialize wrote")
	}
	for name, change := range map[string]func(*SealedRootKey){
		"HKDFV3 without a record": func(k *SealedRootKey) { k.Parameters = nil },
		"HKDFV2 with a record":    func(k *SealedRootKey) { k.HKDFVersion = HKDFV2 },
	} {
		changed := cloneSealedRootKey(genuine)
		change(changed)
		if err := StampSealedStateMACWithRootKey(rootKey, 1, changed); !errors.Is(err, ErrInvalidSealedParameters) {
			t.Errorf("%s: StampSealedStateMACWithRootKey = %v, want ErrInvalidSealedParameters", name, err)
		}
	}
}

// TestParameters_StampRefusesEpochZero checks that no stamp makes a sealed root
// key whose epoch 0 the load then refuses.
func TestParameters_StampRefusesEpochZero(t *testing.T) {
	b, _, s, _ := mixedBarrier(t, nil, []byte("data"))
	own := b.SealedRootKeyData()
	rootKey, err := s.UnsealRootKey(context.Background(), own, Credentials{})
	if err != nil {
		t.Fatalf("UnsealRootKey: %v", err)
	}
	for _, tc := range []struct {
		name   string
		change func(*SealedRootKey)
	}{
		{"HKDFV3", func(*SealedRootKey) {}},
		{"HKDFV3 without a record", func(k *SealedRootKey) { k.Parameters = nil }},
		{"HKDFV2", func(k *SealedRootKey) {
			k.HKDFVersion, k.Parameters, k.KnownEpochs = HKDFV2, nil, []uint64{k.Epoch}
		}},
	} {
		blob := cloneSealedRootKey(own)
		tc.change(blob)
		blob.KnownEpochs = append([]uint64{0}, blob.KnownEpochs...)
		checkStampRefused(t, b, tc.name, blob)
		before := cloneSealedRootKey(blob)
		if err := StampSealedStateMACWithRootKey(rootKey, 1, blob); !errors.Is(err, ErrInvalidSealedParameters) {
			t.Errorf("%s: StampSealedStateMACWithRootKey = %v, want ErrInvalidSealedParameters", tc.name, err)
		}
		if !reflect.DeepEqual(blob, before) {
			t.Errorf("%s: the refused stamp with the root key changed the sealed root key", tc.name)
		}
	}
}

// TestParameters_StampJudgesEachNamedEpoch checks that the stamp compares what a
// record says for the epochs a sealed root key names, and not where its entries
// start: an entry can start at an epoch that was purged since.
func TestParameters_StampJudgesEachNamedEpoch(t *testing.T) {
	ctx := context.Background()
	sealed, s, ct := sealedUnder(t, AlgAES128GCM, []byte("data"))
	sealed.Epoch, sealed.KnownEpochs = 4, []uint64{1, 2, 4}
	sealed.Parameters = defaultRecord(defaultEpoch(1, AlgAES128GCM), defaultEpoch(2, AlgAES256GCM), defaultEpoch(3, AlgAES128GCM))
	restamp(t, s, 1, sealed)
	b := unsealedWith(t, s, sealed)

	fewer := cloneSealedRootKey(sealed)
	fewer.KnownEpochs, fewer.Parameters = []uint64{1, 4}, defaultRecord(defaultEpoch(1, AlgAES128GCM))
	restamp(t, s, 1, fewer)
	if err := b.SetSealedRootKey(fewer); err != nil {
		t.Fatalf("SetSealedRootKey without epoch 2: %v", err)
	}

	stamped := cloneSealedRootKey(sealed)
	stamped.StateMAC = nil
	if err := b.StampSealedStateMAC(ctx, stamped); err != nil {
		t.Fatalf("StampSealedStateMAC of the original: %v", err)
	}
	if !reflect.DeepEqual(stamped, sealed) {
		t.Errorf("the stamp made %+v of the original %+v", stamped, sealed)
	}
	mustDecrypt(t, unsealedWith(t, s, stamped), ct, []byte("data"))

	for name, record := range map[string]*Parameters{
		"another algorithm for epoch 2": defaultRecord(defaultEpoch(1, AlgAES128GCM)),
		"another algorithm for epoch 1": defaultRecord(defaultEpoch(1, AlgAES256GCM), defaultEpoch(3, AlgAES128GCM)),
		"a third algorithm for epoch 2": defaultRecord(defaultEpoch(1, AlgAES128GCM), defaultEpoch(2, AlgAES192GCM), defaultEpoch(3, AlgAES128GCM)),
		"an entry for no named epoch": defaultRecord(defaultEpoch(1, AlgAES128GCM), defaultEpoch(2, AlgAES256GCM),
			defaultEpoch(3, AlgAES192GCM), defaultEpoch(4, AlgAES128GCM)),
	} {
		wrong := cloneSealedRootKey(sealed)
		wrong.Parameters, wrong.StateMAC = record, nil
		checkStampRefused(t, b, name, wrong)
	}
}

// TestDecrypt_HeaderAlgorithmMustBeTheEpochs checks that the algorithm byte of
// a frame is compared with its epoch's AEAD and selects nothing.
func TestDecrypt_HeaderAlgorithmMustBeTheEpochs(t *testing.T) {
	provider := &recordingAEADProvider{}
	old, current := []byte("written in epoch 1"), []byte("written in epoch 2")
	b, _, _, first := mixedBarrier(t, provider, old)
	second, _ := mustRoundTrip(t, b, current)
	mustDecrypt(t, b, first, old)
	made := provider.callCount()
	for _, tc := range []struct {
		name string
		ct   []byte
		alg  SymmetricAlgorithm
	}{{"epoch 1", first, AlgAES128GCM}, {"epoch 2", second, AlgAES256GCM}} {
		for id := range 256 {
			if SymmetricAlgorithm(id) == tc.alg {
				continue
			}
			changed := bytes.Clone(tc.ct)
			changed[epochSize] = byte(id)
			if pt, err := b.Decrypt(nil, changed); !errors.Is(err, ErrDecryptionFailed) || pt != nil {
				t.Fatalf("%s with algorithm byte %#x: Decrypt = %q, %v, want ErrDecryptionFailed", tc.name, id, pt, err)
			}
		}
	}
	if got := provider.callCount(); got != made {
		t.Fatalf("Decrypt made %d ciphers", got-made)
	}
}

// TestParameters_KeyOfAnEpochIsUnchanged checks epoch keys against values
// computed outside this package, for both versions.
func TestParameters_KeyOfAnEpochIsUnchanged(t *testing.T) {
	salt := bytes.Repeat([]byte{0x11}, hkdfSaltSize)
	for alg, want := range map[SymmetricAlgorithm]string{
		AlgAES128GCM: "c698e9dae6e26a9f083ea308e7dcbddb",
		AlgAES256GCM: "a7f7904b2d750f582ae1372cb916320198e89bc5cbb5c3942d0f876d1fd92db0",
	} {
		for _, version := range []HKDFVersion{HKDFV2, HKDFV3} {
			p, ok := defaultParameters(alg, 1).at(goldenEpoch)
			if !ok {
				t.Fatal("the default parameters do not cover the epoch")
			}
			dek, err := p.deriveKey(goldenRootKey, salt, goldenDeploymentID, goldenEpoch, p.alg, version)
			if err != nil {
				t.Fatalf("derive the key of %s: %v", alg, err)
			}
			if got := hex.EncodeToString(dek); got != want {
				t.Errorf("version %d key of %s = %s, want %s", version, alg, got, want)
			}
		}
	}
}

// TestEarlierForm_OpensAndIsWrittenAnew checks the first unseal of a sealed root
// key the last candidate wrote: its data is readable, and the one persister call
// that claims it also writes the record.
func TestEarlierForm_OpensAndIsWrittenAnew(t *testing.T) {
	ctx := context.Background()
	for _, alg := range []SymmetricAlgorithm{AlgAES128GCM, AlgAES256GCM} {
		t.Run(alg.String(), func(t *testing.T) {
			plaintext := []byte("written by the last candidate")
			current, s, ct := sealedUnder(t, alg, plaintext)
			earlier := earlierForm(t, s, 1, current)

			refuse := errors.New("test: disk full")
			failing := DefaultBarrierConfig(1)
			failing.StatePersister = func(*SealedRootKey) error { return refuse }
			failed := MustNewBarrier(failing)
			if err := failed.SetSealedRootKey(earlier); err != nil {
				t.Fatalf("SetSealedRootKey: %v", err)
			}
			if err := failed.Unseal(ctx, s, Credentials{}); !errors.Is(err, refuse) {
				t.Fatalf("Unseal with a failing persister = %v, want its error", err)
			}
			if kept := failed.SealedRootKeyData(); kept.HKDFVersion != HKDFV2 || kept.Parameters != nil {
				t.Fatalf("the failed write left version %d with record %+v", kept.HKDFVersion, kept.Parameters)
			}

			store := &fenceStore{}
			store.save(t, earlier)
			var writes []*SealedRootKey
			cfg := DefaultBarrierConfig(1)
			cfg.StatePersister = func(k *SealedRootKey) error {
				writes = append(writes, cloneSealedRootKey(k))
				store.save(t, k)
				return nil
			}
			b := MustNewBarrier(cfg)
			if err := b.SetSealedRootKey(store.read(t)); err != nil {
				t.Fatalf("SetSealedRootKey: %v", err)
			}
			if err := b.Unseal(ctx, s, Credentials{}); err != nil {
				t.Fatalf("Unseal: %v", err)
			}
			mustDecrypt(t, b, ct, plaintext)
			if len(writes) == 0 {
				t.Fatal("Unseal wrote nothing")
			}
			// The first write is the claim; no write has one without the other.
			for i, k := range writes {
				checkRecord(t, fmt.Sprintf("write %d", i), k, defaultRecord(defaultEpoch(1, alg)))
				if k.LoadGeneration != earlier.LoadGeneration+1 || k.Algorithm != alg {
					t.Fatalf("write %d has load generation %d and %s, want %d and %s",
						i, k.LoadGeneration, k.Algorithm, earlier.LoadGeneration+1, alg)
				}
			}
			written := store.read(t)

			// A backup of the earlier form loaded over the claim does not bring
			// the earlier form back.
			backup := b.SealedRootKeyData()
			backup.LoadGeneration--
			backup = earlierForm(t, s, 1, backup)
			if err := b.SetSealedRootKey(backup); err != nil {
				t.Fatalf("SetSealedRootKey of the earlier form on the unsealed barrier: %v", err)
			}
			checkRecord(t, "after the reload", store.read(t), written.Parameters)
			mustDecrypt(t, b, ct, plaintext)

			again := fenceBarrier(t, 1, store)
			if err := again.Unseal(ctx, s, Credentials{}); err != nil {
				t.Fatalf("second Unseal: %v", err)
			}
			mustDecrypt(t, again, ct, plaintext)
		})
	}
}

// TestEarlierForm_StaysWithoutAPersister checks that a barrier that cannot
// write keeps the form it read.
func TestEarlierForm_StaysWithoutAPersister(t *testing.T) {
	ctx := context.Background()
	plaintext := []byte("written by the last candidate")
	current, s, ct := sealedUnder(t, AlgAES256GCM, plaintext)
	earlier := earlierForm(t, s, 1, current)
	b := MustNewBarrier(DefaultBarrierConfig(1))
	if err := b.SetSealedRootKey(earlier); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}
	if err := b.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	mustDecrypt(t, b, ct, plaintext)
	kept := b.SealedRootKeyData()
	if kept.HKDFVersion != HKDFV2 || kept.Parameters != nil {
		t.Fatalf("version %d with record %+v, want version %d without one", kept.HKDFVersion, kept.Parameters, HKDFV2)
	}
	if err := b.StampSealedStateMAC(ctx, kept); err != nil {
		t.Fatalf("StampSealedStateMAC: %v", err)
	}
	if kept.Parameters != nil || MustNewBarrier(DefaultBarrierConfig(1)).SetSealedRootKey(kept) != nil {
		t.Fatalf("the stamped earlier form does not load: %+v", kept)
	}
}

// checkEarlierForm reports a sealed root key that is not an HKDFV2 one which
// records alg and has no record of algorithms.
func checkEarlierForm(t *testing.T, what string, k *SealedRootKey, alg SymmetricAlgorithm) {
	t.Helper()
	if k.HKDFVersion != HKDFV2 || k.Parameters != nil || k.Algorithm != alg {
		t.Errorf("%s: version %d, algorithm %d and record %+v, want version %d, algorithm %d and no record",
			what, k.HKDFVersion, k.Algorithm, k.Parameters, HKDFV2, alg)
	}
}

// TestEarlierForm_WithoutAnAlgorithmKeepsItsForm checks that a cipher nothing
// has proven is never written down: the right setting opens the data after an
// unseal with the wrong one.
func TestEarlierForm_WithoutAnAlgorithmKeepsItsForm(t *testing.T) {
	ctx := context.Background()
	plaintext := []byte("written under AES-128-GCM")
	current, s, ct := sealedUnder(t, AlgAES128GCM, plaintext)
	current.Algorithm = 0
	unrecorded := earlierForm(t, s, 1, current)

	var writes []*SealedRootKey
	load := func(alg SymmetricAlgorithm, k *SealedRootKey) *Barrier {
		cfg := DefaultBarrierConfig(1)
		cfg.Algorithm = alg
		cfg.StatePersister = func(k *SealedRootKey) error {
			writes = append(writes, cloneSealedRootKey(k))
			return nil
		}
		b := MustNewBarrier(cfg)
		if err := b.SetSealedRootKey(k); err != nil {
			t.Fatalf("SetSealedRootKey with %s configured: %v", alg, err)
		}
		if err := b.Unseal(ctx, s, Credentials{}); err != nil {
			t.Fatalf("Unseal with %s configured: %v", alg, err)
		}
		return b
	}

	wrong := load(AlgAES256GCM, unrecorded) // claims, then rotates
	claimed := wrong.SealedRootKeyData()
	lower := cloneSealedRootKey(claimed)
	lower.LoadGeneration--
	restampUnchecked(t, s, 1, lower)
	if err := wrong.SetSealedRootKey(lower); err != nil {
		t.Fatalf("SetSealedRootKey below the claim: %v", err)
	}
	stamped := cloneSealedRootKey(claimed)
	stamped.StateMAC = nil
	if err := wrong.StampSealedStateMAC(ctx, stamped); err != nil {
		t.Fatalf("StampSealedStateMAC: %v", err)
	}
	checkEarlierForm(t, "the stamped blob", stamped, 0)
	if len(writes) != 3 {
		t.Fatalf("%d writes, want the claim, the rotation and the carried claim", len(writes))
	}

	right := load(AlgAES128GCM, writes[len(writes)-1])
	mustDecrypt(t, right, ct, plaintext)
	if n, err := right.PurgeEpochsBefore(ctx, right.CurrentEpoch()); err != nil || n == 0 {
		t.Fatalf("PurgeEpochsBefore = %d, %v, want epochs purged", n, err)
	}
	for i, k := range writes {
		checkEarlierForm(t, fmt.Sprintf("write %d", i), k, 0)
	}
	for _, b := range []*Barrier{wrong, right} {
		if b.hkdfVersion != b.sealed.HKDFVersion {
			t.Errorf("the barrier derives with version %d and holds a version %d key", b.hkdfVersion, b.sealed.HKDFVersion)
		}
	}
}

// TestEarlierForm_ReloadOfTheClaimedGenerationKeepsTheForm checks that the
// earlier form of the claimed generation, which an older build that claimed the
// same number writes, does not come back in place of the claimed one.
func TestEarlierForm_ReloadOfTheClaimedGenerationKeepsTheForm(t *testing.T) {
	ctx := context.Background()
	plaintext := []byte("data")
	current, s, ct := sealedUnder(t, AlgAES128GCM, plaintext)
	other, err := newTestStrategy([]byte("another passphrase"))
	if err != nil {
		t.Fatalf("newTestStrategy: %v", err)
	}
	claimed := func(t *testing.T) (*Barrier, *recordingPersister, *SealedRootKey) {
		t.Helper()
		p := &recordingPersister{}
		cfg := DefaultBarrierConfig(1)
		cfg.StatePersister = p.persist
		cfg.InvocationLimit = -1 // an uncounted epoch encrypts without a rotation
		b := MustNewBarrier(cfg)
		if err := b.SetSealedRootKey(current); err != nil {
			t.Fatalf("SetSealedRootKey: %v", err)
		}
		if err := b.Unseal(ctx, s, Credentials{}); err != nil {
			t.Fatalf("Unseal: %v", err)
		}
		return b, p, b.SealedRootKeyData()
	}
	want := defaultRecord(defaultEpoch(1, AlgAES128GCM))
	checkFailedUnseal := func(t *testing.T, b *Barrier, p *recordingPersister) {
		t.Helper()
		_, before := p.snapshot()
		if err := b.Unseal(ctx, refusingStrategy{s}, Credentials{}); err == nil {
			t.Fatal("the refusing strategy opened the barrier")
		}
		last, calls := p.snapshot()
		if calls != before+1 {
			t.Fatalf("the failed unseal made %d writes, want 1", calls-before)
		}
		checkRecord(t, "the write of the failed unseal", last, want)
		if last.FailedAttempts != 1 {
			t.Errorf("the write has %d failed attempts, want 1", last.FailedAttempts)
		}
	}

	// rewrapped is k with its root key wrapped anew for the other passphrase.
	rewrapped := func(t *testing.T, k *SealedRootKey) *SealedRootKey {
		t.Helper()
		rootKey, err := s.UnsealRootKey(ctx, k, Credentials{})
		if err != nil {
			t.Fatalf("UnsealRootKey: %v", err)
		}
		fresh, err := other.SealRootKey(ctx, rootKey, Credentials{})
		if err != nil {
			t.Fatalf("SealRootKey: %v", err)
		}
		fresh.Epoch, fresh.KnownEpochs, fresh.Salt = k.Epoch, k.KnownEpochs, k.Salt
		fresh.Algorithm, fresh.LoadGeneration = k.Algorithm, k.LoadGeneration
		return fresh
	}
	for _, tc := range []struct {
		name   string
		opens  SealingStrategy
		change func(*testing.T, *SealedRootKey) *SealedRootKey
	}{
		{"the same state", s, func(_ *testing.T, k *SealedRootKey) *SealedRootKey { return k }},
		{"wrapped anew", other, rewrapped},
	} {
		t.Run("unsealed, "+tc.name, func(t *testing.T) {
			b, p, own := claimed(t)
			_, before := p.snapshot()
			same := earlierForm(t, tc.opens, 1, tc.change(t, own))
			if err := b.SetSealedRootKey(same); err != nil {
				t.Fatalf("SetSealedRootKey: %v", err)
			}
			held := b.SealedRootKeyData()
			checkRecord(t, "after the reload", held, want)
			if held.LoadGeneration != own.LoadGeneration || b.hkdfVersion != held.HKDFVersion {
				t.Errorf("generation %d and version %d in force, want %d and %d",
					held.LoadGeneration, b.hkdfVersion, own.LoadGeneration, held.HKDFVersion)
			}
			// What the reload persisted opens with the credential of the blob.
			written, calls := p.snapshot()
			if calls != before+1 {
				t.Fatalf("the reload made %d writes, want 1", calls-before)
			}
			checkRecord(t, "the write of the reload", written, want)
			if !bytes.Equal(written.Ciphertext, same.Ciphertext) || !bytes.Equal(held.Ciphertext, same.Ciphertext) {
				t.Error("the reload did not keep the wrapped root key it was given")
			}
			mustDecrypt(t, unsealedWith(t, tc.opens, written), ct, plaintext)
			if err := b.Seal(); err != nil {
				t.Fatalf("Seal: %v", err)
			}
			if err := b.SetSealedRootKey(same); err != nil {
				t.Fatalf("SetSealedRootKey on the sealed barrier: %v", err)
			}
			checkFailedUnseal(t, b, p)
			if last, _ := p.snapshot(); !bytes.Equal(last.Ciphertext, same.Ciphertext) {
				t.Error("the write of the failed unseal has another wrapped root key")
			}
		})
	}
	t.Run("sealed", func(t *testing.T) {
		b, p, own := claimed(t)
		if err := b.Seal(); err != nil {
			t.Fatalf("Seal: %v", err)
		}
		if err := b.SetSealedRootKey(earlierForm(t, s, 1, own)); err != nil {
			t.Fatalf("SetSealedRootKey: %v", err)
		}
		checkFailedUnseal(t, b, p)
	})
	t.Run("superseded", func(t *testing.T) {
		b, p, own := claimed(t)
		b.superseded.Store(true)
		_, before := p.snapshot()
		if err := b.SetSealedRootKey(earlierForm(t, s, 1, own)); !errors.Is(err, ErrBarrierSuperseded) {
			t.Errorf("SetSealedRootKey = %v, want ErrBarrierSuperseded", err)
		}
		if _, calls := p.snapshot(); calls != before {
			t.Errorf("a superseded barrier made %d writes", calls-before)
		}
		checkRecord(t, "after the refused reload", b.SealedRootKeyData(), want)
	})
	t.Run("without a persister", func(t *testing.T) {
		earlier := earlierForm(t, s, 1, current)
		b := unsealedWith(t, s, earlier)
		if err := b.SetSealedRootKey(earlier); err != nil {
			t.Fatalf("SetSealedRootKey: %v", err)
		}
		checkEarlierForm(t, "after the reload", b.SealedRootKeyData(), AlgAES128GCM)
	})
}

// TestEarlierForm_DelegatedBarrierKeepsIt checks that a barrier whose strategy
// encrypts for it writes the earlier form back as it was, with its claim.
// TestEarlierForm_FailedUnsealAfterARotationOrPurge checks that the write of a
// failed unseal has the form and the epochs of the last durable rotation or purge
// when the earlier form of that state was loaded.
func TestEarlierForm_FailedUnsealAfterARotationOrPurge(t *testing.T) {
	ctx := context.Background()
	current, s, _ := sealedUnder(t, AlgAES128GCM, []byte("data"))
	refuse := errors.New("test: disk full")
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, b *Barrier, p *recordingPersister)
		known  []uint64
	}{
		{"a rotation", func(*testing.T, *Barrier, *recordingPersister) {}, []uint64{1, 2}}, // Unseal rotates
		{"a purge", func(t *testing.T, b *Barrier, _ *recordingPersister) {
			if n, err := b.PurgeEpochsBefore(ctx, 2); n != 1 || err != nil {
				t.Fatalf("PurgeEpochsBefore = %d, %v, want 1 epoch purged", n, err)
			}
		}, []uint64{2}},
		{"a rotation not written", func(t *testing.T, b *Barrier, p *recordingPersister) {
			p.err = refuse
			if _, err := b.Rotate(ctx); !errors.Is(err, refuse) {
				t.Fatalf("Rotate = %v, want the error of the persister", err)
			}
		}, []uint64{1, 2}},
		{"a purge not written", func(t *testing.T, b *Barrier, p *recordingPersister) {
			p.err = refuse
			if _, err := b.PurgeEpochsBefore(ctx, 2); !errors.Is(err, refuse) {
				t.Fatalf("PurgeEpochsBefore = %v, want the error of the persister", err)
			}
		}, []uint64{1, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &recordingPersister{}
			cfg := DefaultBarrierConfig(1)
			cfg.StatePersister = p.persist
			b := MustNewBarrier(cfg)
			if err := b.SetSealedRootKey(current); err != nil {
				t.Fatalf("SetSealedRootKey: %v", err)
			}
			if err := b.Unseal(ctx, s, Credentials{}); err != nil {
				t.Fatalf("Unseal: %v", err)
			}
			tc.change(t, b, p)
			p.err = nil
			held := b.SealedRootKeyData()
			if err := b.Seal(); err != nil {
				t.Fatalf("Seal: %v", err)
			}
			if err := b.SetSealedRootKey(earlierForm(t, s, 1, held)); err != nil {
				t.Fatalf("SetSealedRootKey: %v", err)
			}
			if err := b.Unseal(ctx, refusingStrategy{s}, Credentials{}); !errors.Is(err, ErrDecryptionFailed) {
				t.Fatalf("Unseal with a refusing strategy = %v, want ErrDecryptionFailed", err)
			}
			last, _ := p.snapshot()
			checkRecord(t, "the write of the failed unseal", last, held.Parameters)
			if last.FailedAttempts != 1 || last.Epoch != 2 || !slices.Equal(last.KnownEpochs, tc.known) ||
				last.LoadGeneration != held.LoadGeneration {
				t.Errorf("the write has %d failed attempts, epoch %d of %v and load generation %d, want 1, 2 of %v and %d",
					last.FailedAttempts, last.Epoch, last.KnownEpochs, last.LoadGeneration, tc.known, held.LoadGeneration)
			}
			// The write opens with the key it names.
			again := MustNewBarrier(DefaultBarrierConfig(1))
			if err := again.SetSealedRootKey(last); err != nil {
				t.Fatalf("SetSealedRootKey of the write: %v", err)
			}
			if err := again.Unseal(ctx, s, Credentials{}); err != nil {
				t.Errorf("Unseal of the write: %v", err)
			}
		})
	}
}

func TestEarlierForm_DelegatedBarrierKeepsIt(t *testing.T) {
	ctx := context.Background()
	s := &hwStrategy{hwEnc: &mockHWEncryptor{prefix: []byte("HW:")}}
	src := MustNewBarrier(DefaultBarrierConfig(1))
	if err := src.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	state := src.SealedRootKeyData()
	state.LoadGeneration = 3
	loaded := earlierForm(t, s, 1, state)
	state.LoadGeneration = 2
	backup := earlierForm(t, s, 1, state)

	p := &recordingPersister{}
	cfg := DefaultBarrierConfig(1)
	cfg.StatePersister = p.persist
	b := MustNewBarrier(cfg)
	if err := b.SetSealedRootKey(loaded); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}
	if err := b.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	if err := b.SetSealedRootKey(backup); err != nil {
		t.Fatalf("SetSealedRootKey below the claim: %v", err)
	}
	last, calls := p.snapshot()
	if calls != 1 || last.LoadGeneration != 3 {
		t.Fatalf("%d writes, the last %+v, want one with load generation 3", calls, last)
	}
	checkEarlierForm(t, "the carried claim", last, loaded.Algorithm)
	checkEarlierForm(t, "the barrier's own", b.SealedRootKeyData(), loaded.Algorithm)
}

// TestParameters_JSON checks the stored names of the fields, and that a sealed
// root key without a record stores no field for it.
func TestParameters_JSON(t *testing.T) {
	got, err := json.Marshal(defaultRecord(defaultEpoch(3, AlgAES256GCM)))
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	const want = `{"epochs":[{"from":3,"aead":"AES-256-GCM","kdf":"HKDF-SHA-256"}],"state_mac":{"mac":"HMAC-SHA-256","kdf":"HKDF-SHA-256"}}`
	if string(got) != want {
		t.Fatalf("record = %s\nwant     %s", got, want)
	}
	without, err := json.Marshal(&SealedRootKey{HKDFVersion: HKDFV2})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if bytes.Contains(without, []byte("parameters")) {
		t.Fatalf("a sealed root key without a record stores %s", without)
	}
}
