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
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
)

// usableAlgorithms returns the AEADs of this build that the mode of this test
// run allows, in the order of knownAlgorithms.
func usableAlgorithms(t *testing.T) []algorithmCase {
	t.Helper()
	var usable []algorithmCase
	for _, tc := range knownAlgorithms {
		if !refusedInFIPSMode(t, tc.alg) {
			usable = append(usable, tc)
		}
	}
	if len(usable) < 3 {
		t.Fatalf("%d usable AEADs, want the three of AES-GCM at least", len(usable))
	}
	return usable
}

// rotateToBarrier returns an unsealed barrier whose current epoch has the AEAD
// alg, its persister and its strategy. named tells whether its configuration
// names alg or leaves the algorithm unset. change, if any, adjusts the
// configuration.
func rotateToBarrier(t *testing.T, alg SymmetricAlgorithm, named bool, change func(*BarrierConfig)) (*Barrier, *recordingPersister, *SoftwareStrategy) {
	t.Helper()
	sealed, s, _ := sealedUnder(t, alg, []byte("before the load"))
	p := &recordingPersister{}
	cfg := DefaultBarrierConfig(1)
	cfg.StatePersister = p.persist
	if named {
		cfg.Algorithm = alg
	}
	if change != nil {
		change(&cfg)
	}
	return restartBudgetRestore(context.Background(), t, cfg, sealed, s), p, s
}

// mustRotateTo opens the next epoch under alg and checks that it is the next.
func mustRotateTo(t *testing.T, b *Barrier, alg SymmetricAlgorithm) uint64 {
	t.Helper()
	before := b.CurrentEpoch()
	epoch, err := b.RotateTo(context.Background(), alg.String())
	if err != nil {
		t.Fatalf("RotateTo(%s): %v", alg, err)
	}
	if epoch != before+1 || b.CurrentEpoch() != epoch {
		t.Fatalf("RotateTo(%s) = epoch %d with current epoch %d, want %d", alg, epoch, b.CurrentEpoch(), before+1)
	}
	return epoch
}

// checkConfigured checks the algorithm Config returns; 0 is unset.
func checkConfigured(t *testing.T, b *Barrier, when string, want SymmetricAlgorithm) {
	t.Helper()
	if got := b.Config().Algorithm; got != want {
		t.Fatalf("Config().Algorithm %s = %d, want %d", when, got, want)
	}
}

// mustJSON returns the durable form of sealed.
func mustJSON(t *testing.T, sealed *SealedRootKey) string {
	t.Helper()
	data, err := json.Marshal(sealed)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	return string(data)
}

// firstEpoch is the epoch the record of a barrier starts with.
func firstEpoch(b *Barrier) uint64 { return b.SealedRootKeyData().Parameters.Epochs[0].From }

// TestRotateTo_ReadsBothWritesOnlyTheNew checks that the epoch before RotateTo
// stays readable, that everything written after it has the new AEAD, and that the
// persisted state opens both after a restart that names no algorithm.
func TestRotateTo_ReadsBothWritesOnlyTheNew(t *testing.T) {
	ctx := context.Background()
	b, p, s := rotateToBarrier(t, AlgAES256GCM, false, nil)
	first := firstEpoch(b)
	old, _ := mustRoundTrip(t, b, []byte("old"))
	checkHeaderAlgorithm(t, old, AlgAES256GCM)

	epoch := mustRotateTo(t, b, AlgAES128GCM)
	checkAlgorithm(t, b, "after RotateTo", AlgAES128GCM)
	persisted, _ := p.snapshot()
	want := defaultRecord(defaultEpoch(first, AlgAES256GCM), defaultEpoch(epoch, AlgAES128GCM))
	checkRecord(t, "after RotateTo", persisted, want)
	if persisted.Algorithm != AlgAES128GCM {
		t.Fatalf("the persisted state names %s as the current AEAD, want %s", persisted.Algorithm, AlgAES128GCM)
	}
	if !reflect.DeepEqual(persisted, b.SealedRootKeyData()) {
		t.Fatal("the persisted state is not the one the barrier holds")
	}

	mustDecrypt(t, b, old, []byte("old"))
	recent, writtenIn := mustRoundTrip(t, b, []byte("new"))
	if writtenIn != epoch {
		t.Fatalf("written in epoch %d, want %d", writtenIn, epoch)
	}
	checkHeaderAlgorithm(t, recent, AlgAES128GCM)

	restarted := restartBudgetRestore(ctx, t, testBarrierConfig(1), persisted, s)
	checkAlgorithm(t, restarted, "after a restart", AlgAES128GCM)
	mustDecrypt(t, restarted, old, []byte("old"))
	mustDecrypt(t, restarted, recent, []byte("new"))
	again, _ := mustRoundTrip(t, restarted, []byte("again"))
	checkHeaderAlgorithm(t, again, AlgAES128GCM)
}

// TestRotateTo_PurgeLeavesNoRecordOfTheOld checks that the purge of the epochs
// of the old AEAD removes its name from the durable state.
func TestRotateTo_PurgeLeavesNoRecordOfTheOld(t *testing.T) {
	ctx := context.Background()
	b, p, s := rotateToBarrier(t, AlgAES256GCM, false, nil)
	old, oldEpoch := mustRoundTrip(t, b, []byte("old"))
	epoch := mustRotateTo(t, b, AlgAES192GCM)
	recent, _ := mustRoundTrip(t, b, []byte("new"))

	persisted, _ := p.snapshot()
	if state := mustJSON(t, persisted); !strings.Contains(state, AlgAES256GCM.String()) {
		t.Fatalf("before the purge the state does not name %s, which epoch %d still uses: %s", AlgAES256GCM, oldEpoch, state)
	}
	if _, err := b.PurgeEpochsBefore(ctx, epoch); err != nil {
		t.Fatalf("PurgeEpochsBefore: %v", err)
	}
	persisted, _ = p.snapshot()
	checkRecord(t, "after the purge", persisted, defaultRecord(defaultEpoch(epoch, AlgAES192GCM)))
	if state := mustJSON(t, persisted); strings.Contains(state, AlgAES256GCM.String()) {
		t.Fatalf("after the purge the state still names %s: %s", AlgAES256GCM, state)
	}

	restarted := restartBudgetRestore(ctx, t, testBarrierConfig(1), persisted, s)
	for when, b := range map[string]*Barrier{"the purged barrier": b, "a restarted one": restarted} {
		mustDecrypt(t, b, recent, []byte("new"))
		if _, err := b.Decrypt(nil, old); err == nil {
			t.Fatalf("%s reads a frame of the purged epoch %d", when, oldEpoch)
		}
	}
}

// TestRotateTo_UnknownNameOpensNoEpoch checks every name a caller may not use:
// one no build has, and the AEADs this build or this mode does not allow.
func TestRotateTo_UnknownNameOpensNoEpoch(t *testing.T) {
	ctx := context.Background()
	refused := map[string]error{
		"":             ErrUnsupportedAlgorithm,
		"AES-512-GCM":  ErrUnsupportedAlgorithm,
		"aes-128-gcm":  ErrUnsupportedAlgorithm,
		"AES-128-GCM ": ErrUnsupportedAlgorithm,
	}
	for name, alg := range map[string]SymmetricAlgorithm{
		"ChaCha20-Poly1305": AlgChaCha20Poly1305, "XChaCha20-Poly1305": AlgXChaCha20Poly1305,
	} {
		if !alg.Valid() {
			refused[name] = ErrUnsupportedAlgorithm
		} else if refusedInFIPSMode(t, alg) {
			refused[name] = ErrAlgorithmNotFIPSApproved
		}
	}
	for name, want := range refused {
		t.Run("name "+name, func(t *testing.T) {
			provider := &recordingAEADProvider{}
			b, p, _ := rotateToBarrier(t, AlgAES256GCM, true, func(cfg *BarrierConfig) { cfg.AEADProvider = provider })
			ct, before := mustRoundTrip(t, b, []byte("data"))
			state := mustJSON(t, b.SealedRootKeyData())
			_, persists := p.snapshot()
			ciphers := provider.callCount()

			if epoch, err := b.RotateTo(ctx, name); epoch != 0 || !errors.Is(err, want) {
				t.Fatalf("RotateTo(%q) = %d, %v, want 0 and %v", name, epoch, err, want)
			}
			if b.CurrentEpoch() != before || mustJSON(t, b.SealedRootKeyData()) != state {
				t.Fatalf("RotateTo(%q) changed the state of epoch %d", name, before)
			}
			if _, n := p.snapshot(); n != persists || provider.callCount() != ciphers {
				t.Fatalf("RotateTo(%q) persisted %d times and made %d ciphers, want none of both",
					name, n-persists, provider.callCount()-ciphers)
			}
			checkAlgorithm(t, b, "after the refusal", AlgAES256GCM)
			checkConfigured(t, b, "after the refusal", AlgAES256GCM)
			mustDecrypt(t, b, ct, []byte("data"))

			// The name is checked before the state of the barrier.
			if err := b.Seal(); err != nil {
				t.Fatalf("Seal: %v", err)
			}
			if _, err := b.RotateTo(ctx, name); !errors.Is(err, want) {
				t.Fatalf("RotateTo(%q) on a sealed barrier = %v, want %v", name, err, want)
			}
			if _, err := b.RotateTo(ctx, "AES-128-GCM"); !errors.Is(err, ErrBarrierSealed) {
				t.Fatalf("RotateTo with a known name on a sealed barrier = %v, want ErrBarrierSealed", err)
			}
		})
	}
}

// TestRotateTo_PersistFailureKeepsTheCurrentAEAD checks that a persister that
// fails leaves the epoch, its AEAD, the record and the configuration as they
// were, that none of them has changed while the persister runs, and that the
// barrier rotates on from there.
func TestRotateTo_PersistFailureKeepsTheCurrentAEAD(t *testing.T) {
	ctx := context.Background()
	persistErr := errors.New("the store is full")
	usable := usableAlgorithms(t)
	next := usable[len(usable)-1]
	for name, named := range map[string]bool{"named": true, "unset": false} {
		t.Run(name, func(t *testing.T) {
			p := &recordingPersister{}
			var b *Barrier
			var during []SymmetricAlgorithm
			b, _, _ = rotateToBarrier(t, AlgAES192GCM, named, func(cfg *BarrierConfig) {
				cfg.StatePersister = func(sealed *SealedRootKey) error {
					if b != nil {
						// The persister runs under the barrier's lock, so the fields
						// may be read; Config is the one call it may make.
						during = append(during, b.algorithm, b.Config().Algorithm)
					}
					return p.persist(sealed)
				}
			})
			configured := b.Config().Algorithm
			first := firstEpoch(b)
			old, before := mustRoundTrip(t, b, []byte("old"))
			state, count := mustJSON(t, b.SealedRootKeyData()), b.InvocationCounter().Count()
			maxPlaintext := b.maxPlaintext

			p.err = persistErr
			epoch, err := b.RotateTo(ctx, next.name)
			var failed *StatePersistError
			if epoch != 0 || !errors.As(err, &failed) || !errors.Is(err, persistErr) {
				t.Fatalf("RotateTo = %d, %v, want 0 and a *StatePersistError of the persister's error", epoch, err)
			}
			if want := []SymmetricAlgorithm{AlgAES192GCM, configured}; !reflect.DeepEqual(during, want) {
				t.Fatalf("while the persister ran the barrier had %v, want %v", during, want)
			}
			if b.CurrentEpoch() != before || mustJSON(t, b.SealedRootKeyData()) != state {
				t.Fatalf("the failed RotateTo changed the state of epoch %d", before)
			}
			checkAlgorithm(t, b, "after the failure", AlgAES192GCM)
			checkConfigured(t, b, "after the failure", configured)
			if got := b.InvocationCounter().Count(); got != count || b.maxPlaintext != maxPlaintext {
				t.Fatalf("after the failure %d invocations and a limit of %d bytes, want %d and %d",
					got, b.maxPlaintext, count, maxPlaintext)
			}
			mustDecrypt(t, b, old, []byte("old"))
			ct, writtenIn := mustRoundTrip(t, b, []byte("still the old"))
			checkHeaderAlgorithm(t, ct, AlgAES192GCM)
			if writtenIn != before {
				t.Fatalf("written in epoch %d, want %d", writtenIn, before)
			}

			p.err = nil
			if _, err := b.Rotate(ctx); err != nil {
				t.Fatalf("Rotate: %v", err)
			}
			persisted, _ := p.snapshot()
			checkRecord(t, "after Rotate", persisted, defaultRecord(defaultEpoch(first, AlgAES192GCM)))
			epoch = mustRotateTo(t, b, next.alg)
			persisted, _ = p.snapshot()
			checkRecord(t, "after the second RotateTo", persisted,
				defaultRecord(defaultEpoch(first, AlgAES192GCM), defaultEpoch(epoch, next.alg)))
			mustDecrypt(t, b, old, []byte("old"))
		})
	}
}

// TestRotateTo_SealAndUnsealInOneProcess checks that the barrier loads its own
// state again after RotateTo, whether its configuration names an algorithm or
// not, and what Config returns in both cases.
func TestRotateTo_SealAndUnsealInOneProcess(t *testing.T) {
	ctx := context.Background()
	for name, named := range map[string]bool{"named": true, "unset": false} {
		t.Run(name, func(t *testing.T) {
			b, p, s := rotateToBarrier(t, AlgAES256GCM, named, nil)
			var configured SymmetricAlgorithm
			if named {
				configured = AlgAES128GCM
			}
			old, _ := mustRoundTrip(t, b, []byte("old"))
			mustRotateTo(t, b, AlgAES128GCM)
			recent, _ := mustRoundTrip(t, b, []byte("new"))
			check := func(when string) {
				t.Helper()
				checkAlgorithm(t, b, when, AlgAES128GCM)
				checkConfigured(t, b, when, configured)
				mustDecrypt(t, b, old, []byte("old"))
				mustDecrypt(t, b, recent, []byte("new"))
				ct, _ := mustRoundTrip(t, b, []byte("written now"))
				checkHeaderAlgorithm(t, ct, AlgAES128GCM)
			}
			check("after RotateTo")

			if err := b.Seal(); err != nil {
				t.Fatalf("Seal: %v", err)
			}
			if err := b.Unseal(ctx, s, Credentials{}); err != nil {
				t.Fatalf("Unseal: %v", err)
			}
			check("after Seal and Unseal")

			if err := b.Seal(); err != nil {
				t.Fatalf("Seal: %v", err)
			}
			persisted, _ := p.snapshot()
			if err := b.SetSealedRootKey(persisted); err != nil {
				t.Fatalf("SetSealedRootKey: %v", err)
			}
			if err := b.Unseal(ctx, s, Credentials{}); err != nil {
				t.Fatalf("Unseal: %v", err)
			}
			check("after Seal, SetSealedRootKey and Unseal")

			// A barrier made from the returned configuration behaves as this one.
			persisted, _ = p.snapshot()
			again := restartBudgetRestore(ctx, t, b.Config(), persisted, s)
			mustDecrypt(t, again, old, []byte("old"))
			mustDecrypt(t, again, recent, []byte("new"))
		})
	}
}

// TestRotate_KeepsTheCurrentAEAD checks that a rotation that names no AEAD keeps
// that of the current epoch, which is neither the default nor the first: Rotate,
// and the rotation Unseal makes when the invocation count is not known.
func TestRotate_KeepsTheCurrentAEAD(t *testing.T) {
	ctx := context.Background()
	b, p, s := rotateToBarrier(t, AlgAES128GCM, false, nil)
	first := firstEpoch(b)
	since := mustRotateTo(t, b, AlgAES192GCM)
	want := defaultRecord(defaultEpoch(first, AlgAES128GCM), defaultEpoch(since, AlgAES192GCM))
	for range 2 {
		if _, err := b.Rotate(ctx); err != nil {
			t.Fatalf("Rotate: %v", err)
		}
		checkAlgorithm(t, b, "after Rotate", AlgAES192GCM)
		ct, _ := mustRoundTrip(t, b, []byte("data"))
		checkHeaderAlgorithm(t, ct, AlgAES192GCM)
		persisted, _ := p.snapshot()
		checkRecord(t, "after Rotate", persisted, want)
	}

	persisted, _ := p.snapshot()
	store := &recordingPersister{}
	cfg := DefaultBarrierConfig(1)
	cfg.StatePersister = store.persist
	cfg.InvocationLimit = 1000
	restarted := restartBudgetRestore(ctx, t, cfg, persisted, s)
	if got := restarted.CurrentEpoch(); got != persisted.Epoch+1 {
		t.Fatalf("Unseal left epoch %d, want it to open epoch %d", got, persisted.Epoch+1)
	}
	checkAlgorithm(t, restarted, "after the rotation of Unseal", AlgAES192GCM)
	ct, _ := mustRoundTrip(t, restarted, []byte("data"))
	checkHeaderAlgorithm(t, ct, AlgAES192GCM)
	persisted, _ = store.snapshot()
	checkRecord(t, "after the rotation of Unseal", persisted, want)
}

// TestRotateTo_CurrentNameIsRotate checks that the name of the current AEAD
// opens an epoch and adds nothing to the record.
func TestRotateTo_CurrentNameIsRotate(t *testing.T) {
	for name, named := range map[string]bool{"named": true, "unset": false} {
		t.Run(name, func(t *testing.T) {
			b, p, _ := rotateToBarrier(t, AlgAES192GCM, named, nil)
			configured, first := b.Config().Algorithm, firstEpoch(b)
			old, _ := mustRoundTrip(t, b, []byte("old"))
			mustRotateTo(t, b, AlgAES192GCM)
			persisted, _ := p.snapshot()
			checkRecord(t, "after RotateTo", persisted, defaultRecord(defaultEpoch(first, AlgAES192GCM)))
			checkAlgorithm(t, b, "after RotateTo", AlgAES192GCM)
			checkConfigured(t, b, "after RotateTo", configured)
			mustDecrypt(t, b, old, []byte("old"))
		})
	}
}

// TestRotateTo_RestartWithTheOldSettingIsRefused checks that a stored setting
// that still names the old AEAD is refused with both names, before and after the
// purge, and that the new name and no name load.
func TestRotateTo_RestartWithTheOldSettingIsRefused(t *testing.T) {
	ctx := context.Background()
	b, p, s := rotateToBarrier(t, AlgAES256GCM, true, nil)
	epoch := mustRotateTo(t, b, AlgAES128GCM)
	ct, _ := mustRoundTrip(t, b, []byte("new"))
	check := func(when string) {
		t.Helper()
		persisted, _ := p.snapshot()
		cfg := testBarrierConfig(1)
		cfg.Algorithm = AlgAES256GCM
		err := MustNewBarrier(cfg).SetSealedRootKey(persisted)
		var mismatch *AlgorithmMismatchError
		if !errors.As(err, &mismatch) || mismatch.Sealed != AlgAES128GCM || mismatch.Configured != AlgAES256GCM {
			t.Fatalf("%s a restart with the old setting gives %v, want an *AlgorithmMismatchError", when, err)
		}
		if text := err.Error(); !strings.Contains(text, "AES-128-GCM") || !strings.Contains(text, "AES-256-GCM") {
			t.Fatalf("%s the refusal does not name both AEADs: %s", when, text)
		}
		for _, setting := range []SymmetricAlgorithm{AlgAES128GCM, 0} {
			cfg.Algorithm = setting
			mustDecrypt(t, restartBudgetRestore(ctx, t, cfg, persisted, s), ct, []byte("new"))
		}
	}
	check("before the purge")
	if _, err := b.PurgeEpochsBefore(ctx, epoch); err != nil {
		t.Fatalf("PurgeEpochsBefore: %v", err)
	}
	check("after the purge")
}

// nonceWidths is a nonce tracker that keeps the width of every nonce recorded
// since the last Clear.
type nonceWidths struct {
	mockNonceTracker
	widths []int
}

func (n *nonceWidths) CheckAndRecordNonce(nonce []byte) error {
	n.widths = append(n.widths, len(nonce))
	return nil
}

func (n *nonceWidths) Clear() error {
	n.widths = nil
	return nil
}

// TestRotateTo_EveryPairOfAEADs moves from every AEAD of the build to every
// other and back. Each frame has the layout of its own epoch's AEAD, whose nonce
// is 12 or 24 bytes, and the nonce accounting, the invocation count and the
// plaintext limit of an epoch are those of its AEAD.
func TestRotateTo_EveryPairOfAEADs(t *testing.T) {
	ctx := context.Background()
	usable := usableAlgorithms(t)
	for _, from := range usable {
		for _, to := range usable {
			if from.alg == to.alg {
				continue // TestRotateTo_CurrentNameIsRotate
			}
			t.Run(from.name+" to "+to.name, func(t *testing.T) {
				tracker := &nonceWidths{}
				b, p, s := rotateToBarrier(t, from.alg, false, func(cfg *BarrierConfig) { cfg.NonceTrackerProvider = tracker })
				first := firstEpoch(b)
				frames := make(map[string][]byte)
				write := func(text string, tc algorithmCase) {
					t.Helper()
					tracker.widths = nil
					count := b.InvocationCounter().Count()
					// dst has the room a frame of the other AEAD would need, or more.
					ct, err := b.Encrypt(make([]byte, 0, 256), []byte(text))
					if err != nil {
						t.Fatalf("Encrypt: %v", err)
					}
					checkHeaderAlgorithm(t, ct, tc.alg)
					if got, want := len(ct), epochSize+algIDSize+tc.nonceSize+len(text)+16; got != want {
						t.Fatalf("a %s frame of %d bytes has %d, want %d", tc.name, len(text), got, want)
					}
					if want := []int{tc.nonceSize}; !reflect.DeepEqual(tracker.widths, want) {
						t.Fatalf("the nonces recorded for a %s frame have widths %v, want %v", tc.name, tracker.widths, want)
					}
					if got := b.InvocationCounter().Count(); got != count+1 {
						t.Fatalf("invocation count = %d after one frame, want %d", got, count+1)
					}
					if b.maxPlaintext != tc.maxPlaintext {
						t.Fatalf("the plaintext limit under %s is %d, want %d", tc.name, b.maxPlaintext, tc.maxPlaintext)
					}
					frames[text] = ct
				}
				readAll := func(b *Barrier) {
					t.Helper()
					for text, ct := range frames {
						mustDecrypt(t, b, ct, []byte(text))
					}
				}
				rotate := func(alg SymmetricAlgorithm) uint64 {
					t.Helper()
					epoch := mustRotateTo(t, b, alg)
					if got := b.InvocationCounter().Count(); got != 0 || len(tracker.widths) != 0 {
						t.Fatalf("the new epoch starts with %d invocations and nonces of widths %v, want none", got, tracker.widths)
					}
					return epoch
				}

				write("", from)
				write("the first", from)
				second := rotate(to.alg)
				write("the second", to)
				readAll(b)
				third := rotate(from.alg)
				write("the third, as the first", from)
				readAll(b)

				persisted, _ := p.snapshot()
				checkRecord(t, "after the way back", persisted, defaultRecord(
					defaultEpoch(first, from.alg), defaultEpoch(second, to.alg), defaultEpoch(third, from.alg)))
				restarted := restartBudgetRestore(ctx, t, testBarrierConfig(1), persisted, s)
				readAll(restarted)
			})
		}
	}
}

// checkOwnState checks that the sealed root key the persister was given last is
// the barrier's own, and that the barrier works by what it says.
func checkOwnState(t *testing.T, b *Barrier, p *recordingPersister, when string) {
	t.Helper()
	persisted, _ := p.snapshot()
	own := b.SealedRootKeyData()
	if !reflect.DeepEqual(persisted, own) {
		t.Fatalf("%s: the persister has %s, the barrier %s", when, mustJSON(t, persisted), mustJSON(t, own))
	}
	if b.hkdfVersion != own.HKDFVersion {
		t.Fatalf("%s: the barrier derives with version %d and holds a version %d key", when, b.hkdfVersion, own.HKDFVersion)
	}
	if own.HKDFVersion == HKDFV3 {
		checkRecord(t, when, own, b.params.record())
	}
	if own.Algorithm != 0 {
		checkAlgorithm(t, b, when, own.Algorithm)
	}
	for _, params := range []*sealAlgorithms{b.params, b.cipherParams} {
		if e, ok := params.at(own.Epoch); !ok || e.alg != b.algorithm {
			t.Fatalf("%s: epoch %d is recorded with %s, want %s", when, own.Epoch, e.alg, b.algorithm)
		}
	}
}

// A live reload compares the blob with the AEADs the held ciphers were made
// with, so the barrier has to remember that of the epoch RotateTo opened too.
func TestRotateTo_LiveReloadOfTheOwnState(t *testing.T) {
	for name, unnamed := range map[string]bool{
		"every held epoch is named": false,
		"a held epoch is not named": true,
	} {
		t.Run(name, func(t *testing.T) {
			b, p, _ := rotateToBarrier(t, AlgAES128GCM, false, nil)
			frames := make(map[uint64][]byte)
			if unnamed {
				b, _, _, frames = reloadedWithoutEpoch(t, 1)
				b.config.StatePersister = p.persist
			}
			write := func(want SymmetricAlgorithm) {
				t.Helper()
				epoch := b.CurrentEpoch()
				frames[epoch], _ = mustRoundTrip(t, b, frameText(epoch))
				checkHeaderAlgorithm(t, frames[epoch], want)
			}
			readAll := func() {
				t.Helper()
				for epoch, ct := range frames {
					mustDecrypt(t, b, ct, frameText(epoch))
				}
			}
			write(AlgAES128GCM)
			for _, alg := range []SymmetricAlgorithm{AlgAES256GCM, AlgAES192GCM, AlgAES128GCM} {
				epoch := mustRotateTo(t, b, alg)
				write(alg)
				readAll()
				checkOwnState(t, b, p, "after RotateTo")

				own := b.SealedRootKeyData()
				if err := b.SetSealedRootKey(own); err != nil {
					t.Fatalf("SetSealedRootKey with the state of epoch %d: %v", epoch, err)
				}
				checkRecord(t, "after the reload", b.SealedRootKeyData(), own.Parameters)
				checkAlgorithm(t, b, "after the reload", alg)
				readAll()
				write(alg)
			}
		})
	}
}

// A sealed root key that records no algorithm stays HKDFV2, which means one AEAD
// for every epoch. RotateTo with another one is refused before it changes
// anything, until the algorithm is recorded; the rotations that keep the AEAD go
// on.
func TestRotateTo_UnrecordedAlgorithmIsRefused(t *testing.T) {
	ctx := context.Background()
	current, s, first := sealedUnder(t, AlgAES128GCM, []byte("the first"))
	current.Algorithm = 0
	p, provider := &recordingPersister{}, &recordingAEADProvider{}
	cfg := DefaultBarrierConfig(1)
	cfg.Algorithm = AlgAES128GCM
	cfg.StatePersister = p.persist
	cfg.AEADProvider = provider
	b := restartBudgetRestore(ctx, t, cfg, earlierForm(t, s, 1, current), s)
	frames := map[string][]byte{"the first": first}
	write := func(text string, want SymmetricAlgorithm) {
		t.Helper()
		frames[text], _ = mustRoundTrip(t, b, []byte(text))
		checkHeaderAlgorithm(t, frames[text], want)
	}
	readAll := func(b *Barrier) {
		t.Helper()
		for text, ct := range frames {
			mustDecrypt(t, b, ct, []byte(text))
		}
	}
	checkRefused := func(when string) {
		t.Helper()
		epoch, state := b.CurrentEpoch(), mustJSON(t, b.SealedRootKeyData())
		_, persists := p.snapshot()
		derived, count := provider.callCount(), b.InvocationCounter().Count()
		for _, tc := range usableAlgorithms(t) {
			if tc.alg == AlgAES128GCM {
				continue
			}
			if got, err := b.RotateTo(ctx, tc.name); got != 0 || !errors.Is(err, ErrInvalidSealedParameters) {
				t.Fatalf("RotateTo(%s) %s = %d, %v, want 0 and ErrInvalidSealedParameters", tc.name, when, got, err)
			}
		}
		if got := provider.callCount(); got != derived {
			t.Fatalf("the refused RotateTo %s derived %d keys", when, got-derived)
		}
		if _, got := p.snapshot(); got != persists {
			t.Fatalf("the refused RotateTo %s persisted %d states", when, got-persists)
		}
		if b.CurrentEpoch() != epoch || mustJSON(t, b.SealedRootKeyData()) != state {
			t.Fatalf("the refused RotateTo %s changed the state of epoch %d", when, epoch)
		}
		if got := b.InvocationCounter().Count(); got != count {
			t.Fatalf("%d invocations after the refused RotateTo %s, want %d", got, when, count)
		}
		checkAlgorithm(t, b, when, AlgAES128GCM)
		checkConfigured(t, b, when, AlgAES128GCM)
		readAll(b)
	}

	// The rotation Unseal makes was not refused: it opened this epoch.
	if got := b.CurrentEpoch(); got != current.Epoch+1 {
		t.Fatalf("Unseal left epoch %d, want it to open epoch %d", got, current.Epoch+1)
	}
	write("before the refusal", AlgAES128GCM)
	checkRefused("after Unseal")
	write("after the refusal", AlgAES128GCM)

	if _, err := b.Rotate(ctx); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	checkOwnState(t, b, p, "after Rotate")
	checkEarlierForm(t, "after Rotate", b.SealedRootKeyData(), 0)
	mustRotateTo(t, b, AlgAES128GCM)
	checkOwnState(t, b, p, "after RotateTo with the current name")
	checkEarlierForm(t, "after RotateTo with the current name", b.SealedRootKeyData(), 0)
	write("after the rotations", AlgAES128GCM)
	checkRefused("after the rotations")

	// The frame written before this barrier was made is readable, so the
	// configured algorithm is the right one and may be recorded.
	recorded := b.SealedRootKeyData()
	recorded.Algorithm = b.Algorithm()
	if err := b.StampSealedStateMAC(ctx, recorded); err != nil {
		t.Fatalf("StampSealedStateMAC: %v", err)
	}
	if err := b.SetSealedRootKey(recorded); err != nil {
		t.Fatalf("SetSealedRootKey with the algorithm recorded: %v", err)
	}
	checkEarlierForm(t, "the recorded state", b.SealedRootKeyData(), AlgAES128GCM)
	epoch := mustRotateTo(t, b, AlgAES256GCM)
	checkOwnState(t, b, p, "after RotateTo")
	persisted, _ := p.snapshot()
	checkRecord(t, "after RotateTo", persisted, defaultRecord(defaultEpoch(1, AlgAES128GCM), defaultEpoch(epoch, AlgAES256GCM)))
	checkConfigured(t, b, "after RotateTo", AlgAES256GCM)
	write("under the new one", AlgAES256GCM)
	readAll(b)
	readAll(restartBudgetRestore(ctx, t, testBarrierConfig(1), persisted, s))
}

// Every rotation hands the persister the state the barrier then works by, also
// the one that gives an HKDFV2 sealed root key the current form and keeps the
// AEAD.
func TestRotateTo_PersistsTheOwnState(t *testing.T) {
	ctx := context.Background()
	sealed, s, _ := sealedUnder(t, AlgAES128GCM, []byte("data"))
	for name, earlier := range map[string]bool{"HKDFV3": false, "HKDFV2": true} {
		t.Run(name, func(t *testing.T) {
			b, p, _ := rotateToBarrier(t, AlgAES128GCM, true, nil)
			if earlier {
				// Without a persister the unseal leaves the form to the rotation.
				b = unsealedWith(t, s, earlierForm(t, s, 1, sealed))
				checkEarlierForm(t, "after Unseal", b.SealedRootKeyData(), AlgAES128GCM)
				b.config.StatePersister = p.persist
			} else {
				checkOwnState(t, b, p, "after the rotation of Unseal")
			}
			want := defaultRecord(defaultEpoch(sealed.Epoch, AlgAES128GCM))
			rotate := func(when string) {
				t.Helper()
				if _, err := b.Rotate(ctx); err != nil {
					t.Fatalf("Rotate: %v", err)
				}
				checkOwnState(t, b, p, when)
				checkRecord(t, when, b.SealedRootKeyData(), want)
			}
			rotate("after Rotate")
			since := mustRotateTo(t, b, AlgAES256GCM)
			want.Epochs = append(want.Epochs, defaultEpoch(since, AlgAES256GCM))
			checkOwnState(t, b, p, "after RotateTo")
			checkRecord(t, "after RotateTo", b.SealedRootKeyData(), want)
			mustRotateTo(t, b, AlgAES256GCM)
			checkOwnState(t, b, p, "after RotateTo with the current name")
			checkRecord(t, "after RotateTo with the current name", b.SealedRootKeyData(), want)
			rotate("after the last Rotate")
		})
	}
}

// TestRotateTo_HookErrorKeepsTheNewEpoch checks that the error of the verified
// epoch hook comes with the new epoch, which stands with its AEAD.
func TestRotateTo_HookErrorKeepsTheNewEpoch(t *testing.T) {
	hookErr := errors.New("the record of the epoch was not written")
	var fail error
	var heard []uint64
	b, _, _ := rotateToBarrier(t, AlgAES256GCM, true, func(cfg *BarrierConfig) {
		cfg.VerifiedEpochHook = func(epoch uint64) error {
			heard = append(heard, epoch)
			return fail
		}
	})
	before := b.CurrentEpoch()
	fail, heard = hookErr, nil
	epoch, err := b.RotateTo(context.Background(), "AES-128-GCM")
	if epoch != before+1 || !errors.Is(err, hookErr) {
		t.Fatalf("RotateTo = %d, %v, want epoch %d with the hook's error", epoch, err, before+1)
	}
	if want := []uint64{epoch}; !reflect.DeepEqual(heard, want) {
		t.Fatalf("the hook heard %v, want %v", heard, want)
	}
	checkAlgorithm(t, b, "after the hook failed", AlgAES128GCM)
	checkConfigured(t, b, "after the hook failed", AlgAES128GCM)
	ct, _ := mustRoundTrip(t, b, []byte("data"))
	checkHeaderAlgorithm(t, ct, AlgAES128GCM)
}

// rotateToFrame is what one Encrypt beside RotateTo returned.
type rotateToFrame struct {
	worker int
	ct     []byte
	epoch  uint64
	err    error
}

// TestRotateTo_ConcurrentUseTakesOneEpoch runs Encrypt, Decrypt, Config and
// Algorithm beside a row of RotateTo calls between two AEADs with different
// frames. Every frame has the epoch, the name and the length of one epoch's
// AEAD and reads back. Each RotateTo waits until every worker has written in the
// epoch before it, so each of them has callers at work.
func TestRotateTo_ConcurrentUseTakesOneEpoch(t *testing.T) {
	const workers, rotations = 4, 8
	usable := usableAlgorithms(t)
	pair := [2]algorithmCase{usable[0], usable[len(usable)-1]}
	b, _, _ := rotateToBarrier(t, pair[0].alg, true, nil)
	first := b.CurrentEpoch()
	old, _ := mustRoundTrip(t, b, []byte("old"))

	frames, stop := make(chan rotateToFrame), make(chan struct{})
	var wg sync.WaitGroup
	// Deferred in this order, so a failure releases the workers before the wait.
	defer wg.Wait()
	defer close(stop)
	for worker := range workers {
		wg.Go(func() {
			for {
				frame := rotateToFrame{worker: worker}
				frame.ct, frame.epoch, frame.err = b.EncryptWithEpoch(nil, []byte("data"))
				if frame.err == nil {
					_, frame.err = b.Decrypt(nil, old)
				}
				_, _ = b.Config(), b.Algorithm()
				select {
				case frames <- frame:
				case <-stop:
					return
				}
			}
		})
	}

	check := func(frame rotateToFrame) {
		t.Helper()
		if frame.err != nil {
			t.Fatalf("worker %d: %v", frame.worker, frame.err)
		}
		want := pair[(frame.epoch-first)%2]
		checkHeaderAlgorithm(t, frame.ct, want.alg)
		if got, size := len(frame.ct), epochSize+algIDSize+want.nonceSize+len("data")+16; got != size {
			t.Fatalf("a frame of epoch %d under %s has %d bytes, want %d", frame.epoch, want.name, got, size)
		}
		mustDecrypt(t, b, frame.ct, []byte("data"))
	}
	for i := range rotations + 1 {
		epoch := first + uint64(i)
		for seen := make(map[int]bool); len(seen) < workers; {
			frame := <-frames
			check(frame)
			if frame.epoch == epoch {
				seen[frame.worker] = true
			}
		}
		if i == rotations {
			break
		}
		rotated := make(chan error, 1)
		go func() {
			_, err := b.RotateTo(context.Background(), pair[(i+1)%2].name)
			rotated <- err
		}()
		for done := false; !done; {
			select {
			case frame := <-frames:
				check(frame)
			case err := <-rotated:
				if err != nil {
					t.Fatalf("RotateTo: %v", err)
				}
				done = true
			}
		}
	}
	checkConfigured(t, b, "after the last RotateTo", pair[rotations%2].alg)
}

// TestRotateTo_CallersWaitForTheCommit holds RotateTo in its persister and
// starts writers and readers there. They finish only after the commit, and each
// of them then uses the new epoch or, for an old frame, the old one, whole.
func TestRotateTo_CallersWaitForTheCommit(t *testing.T) {
	const callers = 4
	usable := usableAlgorithms(t)
	from, to := usable[0], usable[len(usable)-1]
	entered, release := make(chan struct{}), make(chan struct{})
	hold := false
	b, _, _ := rotateToBarrier(t, from.alg, true, func(cfg *BarrierConfig) {
		cfg.StatePersister = func(*SealedRootKey) error {
			if hold {
				close(entered)
				<-release
			}
			return nil
		}
	})
	old, before := mustRoundTrip(t, b, []byte("old"))
	hold = true

	rotated := make(chan error, 1)
	go func() {
		_, err := b.RotateTo(context.Background(), to.name)
		rotated <- err
	}()
	<-entered
	checkConfigured(t, b, "while the persister runs", from.alg)

	started := make(chan struct{})
	written, read := make(chan rotateToFrame, callers), make(chan error, callers)
	for worker := range callers {
		go func() {
			started <- struct{}{}
			ct, epoch, err := b.EncryptWithEpoch(nil, []byte("data"))
			written <- rotateToFrame{worker: worker, ct: ct, epoch: epoch, err: err}
		}()
		go func() {
			started <- struct{}{}
			_, err := b.Decrypt(nil, old)
			read <- err
		}()
	}
	for range 2 * callers {
		<-started
	}
	if len(written) != 0 || len(read) != 0 {
		t.Error("a caller finished while RotateTo held the barrier")
	}
	close(release)
	if err := <-rotated; err != nil {
		t.Fatalf("RotateTo: %v", err)
	}
	for range callers {
		if err := <-read; err != nil {
			t.Errorf("Decrypt of an old frame: %v", err)
		}
		frame := <-written
		if frame.err != nil || frame.epoch != before+1 {
			t.Fatalf("worker %d wrote in epoch %d with %v, want epoch %d", frame.worker, frame.epoch, frame.err, before+1)
		}
		checkHeaderAlgorithm(t, frame.ct, to.alg)
		mustDecrypt(t, b, frame.ct, []byte("data"))
	}
}
