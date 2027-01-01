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
	"log"
	"log/slog"
	"maps"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-enclave"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/supervise"
)

// reloadStore is the persisted sealed state of one deployment. It keeps its
// own copy of what it is handed and then wipes the argument's tag, so a barrier
// that adopted the persister's argument instead of a private copy is noticed.
type reloadStore struct {
	stored *SealedRootKey
	writes int
	err    error
}

func (r *reloadStore) persist(s *SealedRootKey) error {
	r.writes++
	if r.err != nil {
		return r.err
	}
	r.stored = cloneSealedRootKey(s)
	clear(s.StateMAC)
	return nil
}

// config persists into r and counts no invocations, so an Unseal claims a
// generation without rotating to another epoch.
func (r *reloadStore) config() BarrierConfig {
	cfg := DefaultBarrierConfig(1)
	cfg.InvocationLimit = -1
	cfg.StatePersister = r.persist
	return cfg
}

// twoClaims returns an unsealed barrier writing to r, and two authentic blobs
// of it that share an epoch: older from before its latest claim, newer the
// state that carries the claim.
func (r *reloadStore) twoClaims(t *testing.T, s SealingStrategy) (b *Barrier, older, newer *SealedRootKey) {
	t.Helper()
	ctx := context.Background()
	b = MustNewBarrier(r.config())
	if err := b.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	older = cloneSealedRootKey(b.SealedRootKeyData())
	if err := b.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	newer = cloneSealedRootKey(b.SealedRootKeyData())
	if newer.Epoch != older.Epoch || newer.LoadGeneration <= older.LoadGeneration {
		t.Fatalf("fixture: epoch %d generation %d, then epoch %d generation %d; want one epoch and a higher generation",
			older.Epoch, older.LoadGeneration, newer.Epoch, newer.LoadGeneration)
	}
	return b, older, newer
}

// reloadView is the part of a barrier's state a refused reload must not touch.
type reloadView struct {
	Sealed         *SealedRootKey
	Epoch          uint64
	Generation     uint64
	Floor          uint64
	Known          map[uint64]struct{}
	FailedAttempts int64
	Authoritative  bool
	IsSealed       bool
	Superseded     bool
}

func viewForReload(b *Barrier) reloadView {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return reloadView{
		Sealed:         cloneSealedRootKey(b.sealed),
		Epoch:          b.epoch,
		Generation:     b.loadGeneration,
		Floor:          b.verifiedEpochFloor,
		Known:          maps.Clone(b.knownEpochs),
		FailedAttempts: b.failedAttempts,
		Authoritative:  b.invocationsAuthoritative,
		IsSealed:       b.state != barrierUnsealed,
		Superseded:     b.superseded.Load(),
	}
}

// TestLiveReloadPersistsTheCarriedClaim pins that a live reload of a blob below
// the barrier's claim writes the claimed generation back before it returns: a
// barrier that starts from the persisted state claims above this one, and this
// one notices it.
func TestLiveReloadPersistsTheCarriedClaim(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	store := &reloadStore{}
	b, older, newer := store.twoClaims(t, s)

	// The persisted state is the older one again.
	store.stored = cloneSealedRootKey(older)
	if err := b.SetSealedRootKey(cloneSealedRootKey(older)); err != nil {
		t.Fatalf("SetSealedRootKey(older): %v", err)
	}
	if got := store.stored.LoadGeneration; got != newer.LoadGeneration {
		t.Fatalf("persisted generation after the reload = %d, want the claimed %d", got, newer.LoadGeneration)
	}
	if got := b.SealedRootKeyData(); !reflect.DeepEqual(got, store.stored) {
		t.Fatalf("retained state %+v differs from the persisted state %+v", got, store.stored)
	}

	otherStore := &reloadStore{}
	other := MustNewBarrier(otherStore.config())
	if err := other.SetSealedRootKey(cloneSealedRootKey(store.stored)); err != nil {
		t.Fatalf("second barrier SetSealedRootKey: %v", err)
	}
	if err := other.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("second barrier Unseal: %v", err)
	}
	if got, want := other.LoadGeneration(), newer.LoadGeneration+1; got != want {
		t.Fatalf("second barrier claimed generation %d, want %d", got, want)
	}
	if err := b.SetSealedRootKey(cloneSealedRootKey(otherStore.stored)); !errors.Is(err, ErrBarrierSuperseded) {
		t.Fatalf("SetSealedRootKey(second barrier's claim) = %v, want ErrBarrierSuperseded", err)
	}

	// A reload that carries nothing writes nothing.
	writes := otherStore.writes
	if err := other.SetSealedRootKey(cloneSealedRootKey(otherStore.stored)); err != nil {
		t.Fatalf("SetSealedRootKey(own claim): %v", err)
	}
	if otherStore.writes != writes {
		t.Fatalf("a reload of the claimed generation persisted %d time(s), want none", otherStore.writes-writes)
	}
}

// TestLiveReloadRefusedWhenTheClaimIsNotPersisted pins that a reload whose
// carried claim cannot be persisted returns the persister's error and changes
// nothing in the barrier.
func TestLiveReloadRefusedWhenTheClaimIsNotPersisted(t *testing.T) {
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	store := &reloadStore{}
	b, older, _ := store.twoClaims(t, s)
	// Outside the StateMAC, so the blob stays authentic; it makes an adopted
	// blob visible in the barrier's counters.
	older.FailedAttempts = 3
	before := viewForReload(b)

	store.err = errors.New("disk full")
	writes := store.writes
	err := b.SetSealedRootKey(older)
	var persistErr *StatePersistError
	if !errors.Is(err, store.err) || !errors.As(err, &persistErr) {
		t.Fatalf("SetSealedRootKey with a failing persister = %v, want *StatePersistError wrapping %v", err, store.err)
	}
	if persistErr.Op != "claim" || persistErr.Epoch != older.Epoch {
		t.Fatalf("StatePersistError = {Op: %q, Epoch: %d}, want {claim, %d}", persistErr.Op, persistErr.Epoch, older.Epoch)
	}
	if got := store.writes - writes; got != 1 {
		t.Fatalf("the persister ran %d time(s), want 1", got)
	}
	if after := viewForReload(b); !reflect.DeepEqual(after, before) {
		t.Fatalf("a refused reload changed the barrier:\nbefore %+v\nafter  %+v", before, after)
	}
	if _, err := b.Encrypt(nil, []byte("still usable")); err != nil {
		t.Fatalf("Encrypt after the refused reload: %v", err)
	}

	store.err = nil
	if err := b.SetSealedRootKey(older); err != nil {
		t.Fatalf("SetSealedRootKey once the persister works again: %v", err)
	}
}

// TestLiveReloadCarriesTheClaimWithoutAPersister pins that a barrier without a
// StatePersister accepts the reload and keeps the claim in memory.
func TestLiveReloadCarriesTheClaimWithoutAPersister(t *testing.T) {
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	_, older, newer := (&reloadStore{}).twoClaims(t, s)

	cfg := (&reloadStore{}).config()
	cfg.StatePersister = nil
	b := MustNewBarrier(cfg)
	if err := b.SetSealedRootKey(newer); err != nil {
		t.Fatalf("SetSealedRootKey(newer): %v", err)
	}
	if err := b.Unseal(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	if err := b.SetSealedRootKey(older); err != nil {
		t.Fatalf("SetSealedRootKey(older) without a persister: %v", err)
	}
	if got := b.SealedRootKeyData().LoadGeneration; got != newer.LoadGeneration {
		t.Fatalf("retained generation = %d, want %d", got, newer.LoadGeneration)
	}
}

// TestSupersededBarrierPersistsNoClaim pins that a barrier another loader has
// replaced refuses a live reload that would carry its own claim: the shared
// store keeps the other loader's state and the barrier is unchanged, with and
// without a StatePersister.
func TestSupersededBarrierPersistsNoClaim(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	store := &reloadStore{}
	first, older, newer := store.twoClaims(t, s)

	second := MustNewBarrier(store.config())
	if err := second.SetSealedRootKey(cloneSealedRootKey(store.stored)); err != nil {
		t.Fatalf("second barrier SetSealedRootKey: %v", err)
	}
	if err := second.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("second barrier Unseal: %v", err)
	}
	held := cloneSealedRootKey(store.stored)
	if held.LoadGeneration <= newer.LoadGeneration {
		t.Fatalf("fixture: second claim %d is not above the first %d", held.LoadGeneration, newer.LoadGeneration)
	}

	for _, persists := range []bool{true, false} {
		if !persists {
			first.config.StatePersister = nil
		}
		// A blob above the claim supersedes the barrier, each time it is loaded.
		if err := first.SetSealedRootKey(cloneSealedRootKey(held)); !errors.Is(err, ErrBarrierSuperseded) {
			t.Fatalf("persister=%v: SetSealedRootKey(second barrier's claim) = %v, want ErrBarrierSuperseded", persists, err)
		}
		before, writes := viewForReload(first), store.writes

		err := first.SetSealedRootKey(cloneSealedRootKey(older))
		var superseded *SupersededError
		if !errors.Is(err, ErrBarrierSuperseded) || !errors.As(err, &superseded) {
			t.Fatalf("persister=%v: SetSealedRootKey(older) on a superseded barrier = %v, want *SupersededError", persists, err)
		}
		if superseded.Observed != held.LoadGeneration || superseded.Claimed != newer.LoadGeneration {
			t.Fatalf("persister=%v: SupersededError = %+v, want observed %d and claimed %d",
				persists, *superseded, held.LoadGeneration, newer.LoadGeneration)
		}
		if store.writes != writes || !reflect.DeepEqual(store.stored, held) {
			t.Fatalf("persister=%v: the superseded barrier wrote %d time(s); stored %+v, want %+v",
				persists, store.writes-writes, store.stored, held)
		}
		if after := viewForReload(first); !reflect.DeepEqual(after, before) {
			t.Fatalf("persister=%v: a refused reload changed the barrier:\nbefore %+v\nafter  %+v", persists, before, after)
		}
	}
}

// TestUnsealClaimsAboveTheHighestGenerationSeen pins that an Unseal after a
// sealed reload of an older blob claims above the generation this barrier
// already held, not only above the one the blob names.
func TestUnsealClaimsAboveTheHighestGenerationSeen(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	store := &reloadStore{}
	b, older, newer := store.twoClaims(t, s)

	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if err := b.SetSealedRootKey(older); err != nil {
		t.Fatalf("SetSealedRootKey(older) on a sealed barrier: %v", err)
	}
	if err := b.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	want := newer.LoadGeneration + 1
	if got := b.LoadGeneration(); got != want {
		t.Fatalf("claimed generation = %d, want %d", got, want)
	}
	if got := store.stored.LoadGeneration; got != want {
		t.Fatalf("persisted generation = %d, want %d", got, want)
	}

	// A blob above both generations is claimed above itself.
	fresh := MustNewBarrier((&reloadStore{}).config())
	if err := fresh.SetSealedRootKey(cloneSealedRootKey(store.stored)); err != nil {
		t.Fatalf("SetSealedRootKey on a fresh barrier: %v", err)
	}
	if err := fresh.Unseal(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Unseal of the persisted claim: %v", err)
	}
	if got := fresh.LoadGeneration(); got != want+1 {
		t.Fatalf("fresh barrier claimed generation %d, want %d", got, want+1)
	}
}

// panickingCounter and panickingTracker stand in for a caller's tracker that
// panics when a rotation resets it.
type panickingCounter struct{ InvocationCounter }

func (panickingCounter) Reset() error { panic("counter reset") }

type panickingTracker struct{ NonceTrackerProvider }

func (panickingTracker) Clear() error { panic("tracker clear") }

// TestRotateRaisesTheFloorWithTheEpoch pins that the rollback floor rises
// together with the active epoch: when a tracker panics during the reset that
// follows, the barrier already refuses a blob from before the rotation.
func TestRotateRaisesTheFloorWithTheEpoch(t *testing.T) {
	for name, arm := range map[string]func(*Barrier){
		"invocation counter": func(b *Barrier) { b.invocations = panickingCounter{b.invocations} },
		"nonce tracker":      func(b *Barrier) { b.nonceTracker = panickingTracker{b.nonceTracker} },
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			s := testStrategy(t)
			t.Cleanup(func() { _ = s.Close() })
			store := &reloadStore{}
			b, _, before := store.twoClaims(t, s)
			arm(b)

			func() {
				defer func() {
					if recover() == nil {
						t.Error("fixture: Rotate did not reach the panicking tracker")
					}
				}()
				_, _ = b.Rotate(ctx)
			}()
			if got, want := b.CurrentEpoch(), before.Epoch+1; got != want {
				t.Fatalf("epoch after the interrupted Rotate = %d, want %d", got, want)
			}
			if err := b.Seal(); err != nil {
				t.Fatalf("Seal: %v", err)
			}
			if err := b.SetSealedRootKey(before); !errors.Is(err, ErrSealedEpochRollback) {
				t.Fatalf("SetSealedRootKey(epoch %d) after epoch %d = %v, want ErrSealedEpochRollback",
					before.Epoch, before.Epoch+1, err)
			}
		})
	}
}

// levelHandler is a slog handler that runs onRecord for every record of level.
type levelHandler struct {
	slog.Handler
	level    slog.Level
	onRecord func(slog.Record)
}

func (levelHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h levelHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Level == h.level {
		h.onRecord(r)
	}
	return nil
}

// rotateOutcome is how a Rotate call ended for its caller. text is err's text,
// which the caller asks for as soon as it has err.
type rotateOutcome struct {
	epoch    uint64
	err      error
	text     string
	panicked any
}

// rotateWithHandler calls b.Rotate with onRecord as the process's handler of
// the records of level and returns how the call ended, once every contained
// diagnostic it submitted has been handled. It fails the test when either does
// not end.
func rotateWithHandler(t *testing.T, b *Barrier, level slog.Level, onRecord func(slog.Record)) rotateOutcome {
	t.Helper()
	h := levelHandler{Handler: slog.Default().Handler(), level: level, onRecord: onRecord}
	return callWithHandler(t, h, func() (uint64, error) { return b.Rotate(context.Background()) })
}

// rotateWithLogs calls b.Rotate and returns how the call ended and the text of
// every record that was logged meanwhile.
func rotateWithLogs(t *testing.T, b *Barrier) (rotateOutcome, string) {
	t.Helper()
	var logs bytes.Buffer
	h := slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})
	out := callWithHandler(t, h, func() (uint64, error) { return b.Rotate(context.Background()) })
	return out, logs.String()
}

// callWithHandler runs call on its own goroutine with h as the process's log
// handler. It returns as rotateWithHandler does.
func callWithHandler(t *testing.T, h slog.Handler, call func() (uint64, error)) rotateOutcome {
	t.Helper()
	return callWithHandlerAt(t, h, call, func() {})
}

// callWithHandlerAt is callWithHandler that runs atReturn, on the goroutine of
// call, at the moment call returns: before the text of its error is asked for and
// before the contained diagnostics are waited for.
func callWithHandlerAt(t *testing.T, h slog.Handler, call func() (uint64, error), atReturn func()) rotateOutcome {
	t.Helper()
	// A Rotate or Reset that prepared the barrier writes its records on another
	// goroutine; h must not get them.
	drainContained(t)
	prev := slog.Default()
	// SetDefault also points the log package at the new handler, and setting the
	// previous logger again does not undo that.
	output, flags := log.Writer(), log.Flags()
	defer func() {
		log.SetOutput(output)
		log.SetFlags(flags)
	}()
	slog.SetDefault(slog.New(h))
	defer slog.SetDefault(prev)

	ended := make(chan rotateOutcome, 1)
	go func() {
		var out rotateOutcome
		defer func() {
			out.panicked = recover()
			ended <- out
		}()
		out.epoch, out.err = call()
		atReturn()
		if out.err != nil {
			out.text = out.err.Error()
		}
	}()
	var out rotateOutcome
	select {
	case out = <-ended:
	case <-time.After(10 * time.Second):
		t.Fatal("the call did not end while the log handler ran")
	}
	drainContained(t)
	return out
}

// drainContained returns once every record queued so far is written.
func drainContained(t *testing.T) {
	t.Helper()
	drained := make(chan struct{})
	supervise.LogContained(func() { close(drained) })
	select {
	case <-drained:
	case <-time.After(10 * time.Second):
		t.Fatal("the contained diagnostics were not handled")
	}
}

// TestLogHandlerCannotChangeHowARotationEnds pins that the diagnostic of a
// failed verified epoch hook reaches the log handler without its panic, or its
// use of the barrier, reaching the caller of Rotate: after a tracker panic the
// caller gets that panic, otherwise the new epoch with the hook's error, and the
// barrier is usable in both cases.
func TestLogHandlerCannotChangeHowARotationEnds(t *testing.T) {
	errHook := errors.New("epoch record is not writable")
	hooks := map[string]func(uint64) error{
		"hook fails":  func(uint64) error { return errHook },
		"hook panics": func(uint64) error { panic("hook panic") },
	}
	for _, c := range []struct {
		hook         string
		trackerPanic bool
	}{{"hook fails", true}, {"hook panics", true}, {"hook fails", false}} {
		for _, handler := range []string{"panics", "reads the epoch"} {
			name := c.hook + "/handler " + handler
			if c.trackerPanic {
				name = "tracker panics/" + name
			}
			t.Run(name, func(t *testing.T) {
				s := testStrategy(t)
				t.Cleanup(func() { _ = s.Close() })
				cfg := (&reloadStore{}).config()
				cfg.VerifiedEpochHook = hooks[c.hook]
				b := MustNewBarrier(cfg)
				if err := b.Initialize(context.Background(), s, Credentials{}); err != nil {
					t.Fatalf("Initialize: %v", err)
				}
				if c.trackerPanic {
					b.invocations = panickingCounter{b.invocations}
				}

				// Buffered past the one record each case logs.
				epochs := make(chan uint64, 4)
				out := rotateWithHandler(t, b, slog.LevelError, func(slog.Record) {
					if handler == "panics" {
						epochs <- 0
						panic("log handler")
					}
					epochs <- b.CurrentEpoch()
				})
				if c.trackerPanic {
					if out.panicked != "counter reset" {
						t.Fatalf("Rotate panicked with %v, want the tracker's panic", out.panicked)
					}
				} else if out.panicked != nil || out.epoch != 2 || !errors.Is(out.err, errHook) {
					t.Fatalf("Rotate = %+v, want epoch 2 with the hook's error", out)
				}
				if len(epochs) != 1 {
					t.Fatalf("the log handler saw %d ERROR record(s), want 1", len(epochs))
				}
				if got := <-epochs; handler != "panics" && got != 2 {
					t.Fatalf("the log handler read epoch %d, want 2", got)
				}

				ct, err := b.Encrypt(nil, []byte("usable"))
				if err != nil {
					t.Fatalf("Encrypt after the rotation: %v", err)
				}
				if pt, err := b.Decrypt(nil, ct); err != nil || string(pt) != "usable" {
					t.Fatalf("Decrypt after the rotation = %q, %v", pt, err)
				}
				if err := b.Seal(); err != nil {
					t.Fatalf("Seal after the rotation: %v", err)
				}
			})
		}
	}
}

// TestLogHandlerCannotBlockOrFailARotation pins that the records Rotate itself
// logs run without the barrier's lock and off the caller's goroutine: a handler
// that reads the barrier does not block the rotation, and one that panics does
// not replace its result. The verified epoch hook hears a finished rotation once
// and an aborted one never.
func TestLogHandlerCannotBlockOrFailARotation(t *testing.T) {
	errTracker := errors.New("tracker unavailable")
	errPersist := errors.New("disk full")
	for _, c := range []struct {
		name  string
		level slog.Level
		arm   func(*Barrier)
		err   error
	}{
		{"key rotated", slog.LevelInfo, func(*Barrier) {}, nil},
		{"counter reset failed", slog.LevelWarn, func(b *Barrier) {
			b.invocations = &mockInvocationCounter{resetErr: errTracker}
		}, nil},
		{"tracker clear failed", slog.LevelWarn, func(b *Barrier) {
			b.nonceTracker = &mockNonceTracker{clearErr: errTracker}
		}, nil},
		{"state not persisted", slog.LevelError, func(b *Barrier) {
			b.config.StatePersister = func(*SealedRootKey) error { return errPersist }
		}, errPersist},
	} {
		for _, handler := range []string{"panics", "reads the epoch"} {
			t.Run(c.name+"/handler "+handler, func(t *testing.T) {
				s := testStrategy(t)
				t.Cleanup(func() { _ = s.Close() })
				var hooked []uint64
				cfg := (&reloadStore{}).config()
				cfg.VerifiedEpochHook = func(epoch uint64) error {
					hooked = append(hooked, epoch)
					return nil
				}
				b := MustNewBarrier(cfg)
				if err := b.Initialize(context.Background(), s, Credentials{}); err != nil {
					t.Fatalf("Initialize: %v", err)
				}
				c.arm(b)
				wantEpoch, wantCurrent, wantHooked := uint64(2), uint64(2), []uint64{2}
				if c.err != nil {
					wantEpoch, wantCurrent, wantHooked = 0, 1, nil
				}

				// Buffered past the one record each case logs at its level.
				epochs := make(chan uint64, 4)
				out := rotateWithHandler(t, b, c.level, func(slog.Record) {
					if handler == "panics" {
						epochs <- 0
						panic("log handler")
					}
					epochs <- b.CurrentEpoch()
				})
				if out.panicked != nil || out.epoch != wantEpoch || !errors.Is(out.err, c.err) {
					t.Fatalf("Rotate = %+v, want epoch %d with error %v", out, wantEpoch, c.err)
				}
				if !reflect.DeepEqual(hooked, wantHooked) {
					t.Fatalf("the verified epoch hook heard %v, want %v", hooked, wantHooked)
				}
				if len(epochs) != 1 {
					t.Fatalf("the log handler saw %d %v record(s), want 1", len(epochs), c.level)
				}
				if got := <-epochs; handler != "panics" && got != wantCurrent {
					t.Fatalf("the log handler read epoch %d, want %d", got, wantCurrent)
				}
			})
		}
	}
}

// lazyError builds its text when it is asked for it and counts how often. With
// b set it also notes a call that comes from outside b.Rotate, and one that
// comes while b's lock is held.
type lazyError struct {
	b               *Barrier
	text            string
	calls           int
	outside, locked bool
}

func (e *lazyError) Error() string {
	e.calls++
	if e.b != nil {
		stack := make([]byte, 64<<10)
		stack = stack[:runtime.Stack(stack, false)]
		e.outside = e.outside || !bytes.Contains(stack, []byte("seal.(*Barrier).Rotate("))
		if e.b.mu.TryRLock() {
			e.b.mu.RUnlock()
		} else {
			e.locked = true
		}
	}
	e.text = "epoch record is not writable"
	return e.text
}

// TestHookFailureIsFormattedByTheCaller pins that the error, or the contained
// panic value, of the verified epoch hook is turned into text once. The caller
// of Rotate gets the error, so Rotate asks for its text on the caller's
// goroutine, after it released the lock, and the log handler gets its type as a
// string. Nobody else gets the panic value, so the log handler gets the value
// itself.
func TestHookFailureIsFormattedByTheCaller(t *testing.T) {
	for _, hookPanics := range []bool{false, true} {
		name, key := "hook fails", "error_type"
		want := struct {
			kind slog.Kind
			text string
		}{slog.KindString, "*seal.lazyError"}
		if hookPanics {
			name, key = "tracker and hook panic", "panic"
			want.kind, want.text = slog.KindAny, "epoch record is not writable"
		}
		t.Run(name, func(t *testing.T) {
			s := testStrategy(t)
			t.Cleanup(func() { _ = s.Close() })
			errHook := &lazyError{}
			cfg := (&reloadStore{}).config()
			cfg.VerifiedEpochHook = func(uint64) error {
				if hookPanics {
					panic(errHook)
				}
				return errHook
			}
			b := MustNewBarrier(cfg)
			if err := b.Initialize(context.Background(), s, Credentials{}); err != nil {
				t.Fatalf("Initialize: %v", err)
			}
			if hookPanics {
				b.invocations = panickingCounter{b.invocations}
			} else {
				errHook.b = b
			}

			type logged struct {
				kind slog.Kind
				text string
			}
			// Buffered past the one record each case logs.
			records := make(chan logged, 4)
			out := rotateWithHandler(t, b, slog.LevelError, func(r slog.Record) {
				r.Attrs(func(a slog.Attr) bool {
					if a.Key == key {
						records <- logged{a.Value.Kind(), a.Value.String()}
					}
					return true
				})
			})
			if hookPanics {
				if out.panicked != "counter reset" {
					t.Fatalf("Rotate panicked with %v, want the tracker's panic", out.panicked)
				}
			} else if out.panicked != nil || out.epoch != 2 || !errors.Is(out.err, errHook) {
				t.Fatalf("Rotate = %+v, want epoch 2 with the hook's error", out)
			}
			if len(records) != 1 {
				t.Fatalf("the log handler saw %d record(s) with %q, want 1", len(records), key)
			}
			if got := <-records; got.kind != want.kind || got.text != want.text {
				t.Fatalf("logged %q = %+v, want %+v", key, got, want)
			}
			if out.err != nil && out.err.Error() != out.text {
				t.Fatalf("the error's text is %q, then %q", out.text, out.err.Error())
			}
			if errHook.calls != 1 {
				t.Fatalf("the hook's value was formatted %d time(s), want 1", errHook.calls)
			}
			if errHook.outside || errHook.locked {
				t.Fatalf("the hook's error was formatted outside Rotate: %v, under the lock: %v; want neither",
					errHook.outside, errHook.locked)
			}
		})
	}
}

// rotateWithHookError returns how Rotate ends on a new barrier whose verified
// epoch hook returns errHook, and that barrier.
func rotateWithHookError(t *testing.T, errHook error, atReturn func()) (*Barrier, rotateOutcome) {
	t.Helper()
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	cfg := (&reloadStore{}).config()
	cfg.VerifiedEpochHook = func(uint64) error { return errHook }
	b := MustNewBarrier(cfg)
	if err := b.Initialize(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	out := callWithHandlerAt(t, slog.DiscardHandler, func() (uint64, error) {
		return b.Rotate(context.Background())
	}, atReturn)
	return b, out
}

// TestHookErrorIsReadByManyGoroutines pins that goroutines may read one error of
// Rotate at the same time although the text method of the hook's error writes to
// that error.
func TestHookErrorIsReadByManyGoroutines(t *testing.T) {
	errHook := &lazyError{}
	formatted := 0
	_, out := rotateWithHookError(t, errHook, func() { formatted = errHook.calls })
	if formatted != 1 {
		t.Fatalf("the hook's error was formatted %d time(s) when Rotate returned, want 1", formatted)
	}
	if out.panicked != nil || out.epoch != 2 || !errors.Is(out.err, errHook) {
		t.Fatalf("Rotate = %+v, want epoch 2 with the hook's error", out)
	}

	const want = "quicraft/seal: rotated to epoch 2, but the verified epoch hook failed: epoch record is not writable"
	start := make(chan struct{})
	var readers sync.WaitGroup
	for range 8 {
		readers.Go(func() {
			<-start
			if got := out.err.Error(); got != want {
				t.Errorf("the error's text is %q, want %q", got, want)
			}
		})
	}
	close(start)
	readers.Wait()
	if errHook.calls != 1 {
		t.Fatalf("the hook's error was formatted %d time(s), want 1", errHook.calls)
	}
}

// panickingError panics with value when it is asked for its text.
type panickingError struct{ value any }

func (e *panickingError) Error() string { panic(e.value) }

// TestHookErrorThatPanicsKeepsTheRotation pins that a hook error whose text
// method panics changes nothing about the rotation: the caller gets the new
// epoch and an error that wraps the hook's, also when the panic's value panics
// as well when it is formatted.
func TestHookErrorThatPanicsKeepsTheRotation(t *testing.T) {
	const failed = "quicraft/seal: rotated to epoch 2, but the verified epoch hook failed: "
	for _, c := range []struct {
		name  string
		value any
		want  string
	}{
		{"plain value", "no text", failed + "%!v(PANIC=Error method: no text)"},
		{"value that panics", &panickingError{"no text"}, failed + "*seal.panickingError"},
	} {
		t.Run(c.name, func(t *testing.T) {
			errHook := &panickingError{c.value}
			b, out := rotateWithHookError(t, errHook, func() {})
			var got *panickingError
			if out.panicked != nil || out.epoch != 2 || !errors.As(out.err, &got) || got != errHook {
				t.Fatalf("Rotate ended with epoch %d and panic %v, want epoch 2 with the hook's error", out.epoch, out.panicked)
			}
			if out.text != c.want {
				t.Fatalf("the error's text is %q, want %q", out.text, c.want)
			}
			if _, err := b.Encrypt(nil, []byte("usable")); err != nil {
				t.Fatalf("Encrypt after the rotation: %v", err)
			}
		})
	}
}

// rotationFailures are the ways a value of the embedder's code reaches a log
// record of Rotate. arm makes the barrier meet value there.
var rotationFailures = []struct {
	name    string
	message string
	arm     func(b *Barrier, value error)
	// shared reports that the caller of Rotate gets the value too.
	shared bool
	// epoch is what Rotate returns; panics that it passes a tracker's panic on.
	epoch  uint64
	panics bool
}{
	{
		name: "counter reset fails", message: "invocation counter reset failed", epoch: 2,
		arm: func(b *Barrier, value error) { b.invocations = &mockInvocationCounter{resetErr: value} },
	},
	{
		name: "tracker clear fails", message: "nonce tracker clear failed", epoch: 2,
		arm: func(b *Barrier, value error) { b.nonceTracker = &mockNonceTracker{clearErr: value} },
	},
	{
		name: "state not persisted", message: "sealed state not persisted", shared: true,
		arm: func(b *Barrier, value error) {
			b.config.StatePersister = func(*SealedRootKey) error { return value }
		},
	},
	{
		name: "hook fails", message: "verified epoch hook failed", shared: true, epoch: 2,
		arm: func(b *Barrier, value error) {
			b.config.VerifiedEpochHook = func(uint64) error { return value }
		},
	},
	{
		name: "tracker panics and hook fails", message: "verified epoch hook failed", panics: true,
		arm: func(b *Barrier, value error) {
			b.invocations = panickingCounter{b.invocations}
			b.config.VerifiedEpochHook = func(uint64) error { return value }
		},
	},
	{
		name: "tracker and hook panic", message: "verified epoch hook panicked", panics: true,
		arm: func(b *Barrier, value error) {
			b.invocations = panickingCounter{b.invocations}
			b.config.VerifiedEpochHook = func(uint64) error { panic(value) }
		},
	},
}

// recordWith returns the one line of logs that contains message.
func recordWith(t *testing.T, logs, message string) string {
	t.Helper()
	var found []string
	for line := range strings.Lines(logs) {
		if strings.Contains(line, message) {
			found = append(found, line)
		}
	}
	if len(found) != 1 {
		t.Fatalf("%d record(s) say %q, want 1; logs:\n%s", len(found), message, logs)
	}
	return found[0]
}

// epochReadingError reads the barrier when it is asked for its text.
type epochReadingError struct{ b *Barrier }

func (e *epochReadingError) Error() string {
	return fmt.Sprintf("failed at epoch %d", e.b.CurrentEpoch())
}

// TestRotateFormatsNoValueUnderTheLock pins that Rotate asks no error and no
// panic value of the embedder's code for its text while it holds the barrier's
// lock: a text method that reads the barrier would wait for ever. The caller
// still finds the error it is due, with the text it always had.
func TestRotateFormatsNoValueUnderTheLock(t *testing.T) {
	for _, c := range rotationFailures {
		t.Run(c.name, func(t *testing.T) {
			s := testStrategy(t)
			t.Cleanup(func() { _ = s.Close() })
			b := MustNewBarrier((&reloadStore{}).config())
			if err := b.Initialize(context.Background(), s, Credentials{}); err != nil {
				t.Fatalf("Initialize: %v", err)
			}
			value := &epochReadingError{b}
			c.arm(b, value)

			out, logs := rotateWithLogs(t, b)
			if c.panics != (out.panicked == "counter reset") || (!c.panics && out.panicked != nil) || out.epoch != c.epoch {
				t.Fatalf("Rotate = %+v, want epoch %d and the tracker's panic: %v", out, c.epoch, c.panics)
			}
			var got *epochReadingError
			if c.shared != (errors.Is(out.err, value) && errors.As(out.err, &got)) || (!c.shared && out.err != nil) {
				t.Fatalf("Rotate returned error %v, want the embedder's error in it: %v", out.err, c.shared)
			}
			want := ""
			switch {
			case c.shared && c.epoch == 0:
				want = "quicraft/seal: rotate aborted, sealed state for epoch 2 not persisted: failed at epoch 1"
			case c.shared:
				want = "quicraft/seal: rotated to epoch 2, but the verified epoch hook failed: failed at epoch 2"
			}
			if out.text != want {
				t.Fatalf("the error's text is %q, want %q", out.text, want)
			}
			recordWith(t, logs, c.message)
		})
	}
}

// redactedError keeps its text out of a log that resolves slog.LogValuer.
type redactedError struct{}

func (*redactedError) Error() string        { return "the sealed text" }
func (*redactedError) LogValue() slog.Value { return slog.StringValue("the text for logs") }

// TestRotateLogsTheLoggedValue pins what the records of Rotate say about a value
// of the embedder's code. An error of a tracker, the persister or the hook is
// named by its type alone: the embedder may use it elsewhere, and two goroutines
// must not format it at once. While a tracker's panic is passed on, the hook's
// error or panic value is logged as itself, so the form it asks for in LogValue
// is kept.
func TestRotateLogsTheLoggedValue(t *testing.T) {
	for _, c := range rotationFailures {
		t.Run(c.name, func(t *testing.T) {
			s := testStrategy(t)
			t.Cleanup(func() { _ = s.Close() })
			b := MustNewBarrier((&reloadStore{}).config())
			if err := b.Initialize(context.Background(), s, Credentials{}); err != nil {
				t.Fatalf("Initialize: %v", err)
			}
			value := &redactedError{}
			c.arm(b, value)

			_, logs := rotateWithLogs(t, b)
			if strings.Contains(logs, value.Error()) {
				t.Fatalf("the text the value keeps out of logs was logged:\n%s", logs)
			}
			want := "error_type=*seal.redactedError"
			if c.panics {
				want = "the text for logs"
			}
			if line := recordWith(t, logs, c.message); !strings.Contains(line, want) {
				t.Fatalf("record %q does not contain %q", line, want)
			}
		})
	}
}

// TestUnsealAndResetFormatNoValueUnderTheLock pins the same for the records of
// an Unseal whose restart rotation fails and of a Reset whose trackers fail:
// each names the error by its type, so an error whose text method reads the
// barrier cannot block the call.
func TestUnsealAndResetFormatNoValueUnderTheLock(t *testing.T) {
	for _, c := range []struct {
		name string
		// arm makes the sealed barrier b meet value in the call it returns.
		arm     func(b *Barrier, s SealingStrategy, value error) func() error
		message string
		want    string
	}{
		{
			name: "restart rotation fails",
			arm: func(b *Barrier, s SealingStrategy, value error) func() error {
				b.invocationsAuthoritative = false
				b.config.StatePersister = func(blob *SealedRootKey) error {
					if blob.Epoch > 1 {
						return value
					}
					return nil
				}
				return func() error { return b.Unseal(context.Background(), s, Credentials{}) }
			},
			message: "would restore a provable budget failed",
			want:    "epoch=1 error_type=*seal.StatePersistError",
		},
		{
			name: "counter reset fails",
			arm: func(b *Barrier, _ SealingStrategy, value error) func() error {
				b.invocations = &mockInvocationCounter{resetErr: value}
				return b.Reset
			},
			message: "invocation counter reset failed",
			want:    "tracker=invocation op=reset error_type=*seal.epochReadingError",
		},
		{
			name: "tracker clear fails",
			arm: func(b *Barrier, _ SealingStrategy, value error) func() error {
				b.nonceTracker = &mockNonceTracker{clearErr: value}
				return b.Reset
			},
			message: "nonce tracker clear failed",
			want:    "tracker=nonce op=clear error_type=*seal.epochReadingError",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := testStrategy(t)
			t.Cleanup(func() { _ = s.Close() })
			cfg := DefaultBarrierConfig(1)
			cfg.StatePersister = (&reloadStore{}).persist
			b := MustNewBarrier(cfg)
			if err := b.Initialize(context.Background(), s, Credentials{}); err != nil {
				t.Fatalf("Initialize: %v", err)
			}
			if err := b.Seal(); err != nil {
				t.Fatalf("Seal: %v", err)
			}
			call := c.arm(b, s, &epochReadingError{b})

			var logs bytes.Buffer
			out := callWithHandler(t, slog.NewTextHandler(&logs, nil), func() (uint64, error) { return 0, call() })
			if out != (rotateOutcome{}) {
				t.Fatalf("the call ended with %+v, want a plain return", out)
			}
			if line := recordWith(t, logs.String(), c.message); !strings.Contains(line, c.want) {
				t.Fatalf("record %q does not contain %q", line, c.want)
			}
		})
	}
}

// refusingSealed is a sealed key whose releases fail after they are done: its
// own, and that of every buffer it is opened into.
type refusingSealed struct{ enclave.Sealed }

var errReleaseRefused = errors.New("release refused")

func (r refusingSealed) Open(ctx context.Context) (enclave.ByteAccess, error) {
	buf, err := r.Sealed.Open(ctx)
	if err != nil {
		return nil, err
	}
	return refusingBuffer{buf}, nil
}

func (r refusingSealed) Destroy() error {
	return errors.Join(errReleaseRefused, r.Sealed.Destroy())
}

type refusingBuffer struct{ enclave.ByteAccess }

func (r refusingBuffer) Destroy() error {
	return errors.Join(errReleaseRefused, r.ByteAccess.Destroy())
}

// TestReleaseWarningCannotChangeHowARotationEnds pins that the warning about a
// refused release of the root key reaches the log handler without the barrier's
// lock and off the caller's goroutine: a handler that reads the barrier does not
// block Rotate, and one that panics does not replace the panic of a tracker.
func TestReleaseWarningCannotChangeHowARotationEnds(t *testing.T) {
	for _, handler := range []string{"panics", "reads the epoch"} {
		t.Run("handler "+handler, func(t *testing.T) {
			s := testStrategy(t)
			t.Cleanup(func() { _ = s.Close() })
			b := MustNewBarrier((&reloadStore{}).config())
			if err := b.Initialize(context.Background(), s, Credentials{}); err != nil {
				t.Fatalf("Initialize: %v", err)
			}
			b.rootKey = refusingSealed{b.rootKey}
			want := rotateOutcome{epoch: 2}
			if handler == "panics" {
				b.invocations = panickingCounter{b.invocations}
				want = rotateOutcome{panicked: "counter reset"}
			}

			// Buffered past the one record each case logs.
			epochs := make(chan uint64, 4)
			out := rotateWithHandler(t, b, slog.LevelWarn, func(slog.Record) {
				if handler == "panics" {
					epochs <- 0
					panic("log handler")
				}
				epochs <- b.CurrentEpoch()
			})
			if out != want {
				t.Fatalf("Rotate = %+v, want %+v", out, want)
			}
			if len(epochs) != 1 {
				t.Fatalf("the log handler saw %d WARN record(s), want 1", len(epochs))
			}
			if got := <-epochs; handler != "panics" && got != 2 {
				t.Fatalf("the log handler read epoch %d, want 2", got)
			}
		})
	}
}

// TestReleaseSealedWarnsOffTheCaller pins the same for a sealed key, which an
// aborted rotation releases under the lock: the call returns, with the release
// done, while the log handler still blocks, and the handler's panic stays out of
// it.
func TestReleaseSealedWarnsOffTheCaller(t *testing.T) {
	sealed, err := enclave.NewSealed(context.Background(), []byte("a data key of thirty-two bytes!!"))
	if err != nil {
		t.Fatalf("NewSealed: %v", err)
	}
	// Buffered past the one record the release logs.
	entered, warned := make(chan struct{}, 4), make(chan string, 4)
	unblocked := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(unblocked) })
	defer unblock()
	h := levelHandler{Handler: slog.Default().Handler(), level: slog.LevelWarn, onRecord: func(r slog.Record) {
		entered <- struct{}{}
		<-unblocked
		warned <- r.Message
		panic("log handler")
	}}
	out := callWithHandler(t, h, func() (uint64, error) {
		// A release that waits for the handler does not get past this line.
		releaseSealed(refusingSealed{sealed}, "test key")
		if sealed.IsAlive() {
			return 0, errors.New("the key is alive after its release")
		}
		<-entered
		if len(warned) != 0 {
			return 0, errors.New("the log handler was not blocked when the release returned")
		}
		unblock()
		return 0, nil
	})
	if out != (rotateOutcome{}) {
		t.Fatalf("releaseSealed ended with %+v, want a plain return", out)
	}
	if len(warned) != 1 {
		t.Fatalf("the log handler saw %d WARN record(s), want 1", len(warned))
	}
	if got := <-warned; got != "quicraft/seal: sealed key release failed" {
		t.Fatalf("logged %q, want the failed release", got)
	}
}

// failingOpenSealed is a root key that cannot be opened; it counts the tries.
type failingOpenSealed struct {
	enclave.Sealed
	opens *int
	err   error
}

func (f failingOpenSealed) Open(context.Context) (enclave.ByteAccess, error) {
	*f.opens++
	return nil, f.err
}

// TestLiveReloadJudgesAMissingTagWithoutTheRootKey pins that a blob without a
// StateMAC, or with one of another length than the MAC has, is refused before
// the root key is opened and leaves the barrier as it was, whatever generation
// it names, while a tagged blob naming a higher generation still supersedes a
// barrier that cannot open its key.
func TestLiveReloadJudgesAMissingTagWithoutTheRootKey(t *testing.T) {
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	b, _, current := (&reloadStore{}).twoClaims(t, s)
	before := viewForReload(b)

	opens := 0
	openErr := errors.New("provider unavailable")
	root := b.rootKey
	b.rootKey = failingOpenSealed{Sealed: root, opens: &opens, err: openErr}
	t.Cleanup(func() { b.rootKey = root })

	higher := cloneSealedRootKey(current)
	higher.LoadGeneration++
	for name, blob := range map[string]*SealedRootKey{"same generation": current, "higher generation": higher} {
		for tag, mac := range map[string][]byte{
			"nil":     nil,
			"empty":   {},
			"1-byte":  blob.StateMAC[:1],
			"31-byte": blob.StateMAC[:31],
			"33-byte": append(bytes.Clone(blob.StateMAC), 0),
		} {
			untagged := cloneSealedRootKey(blob)
			untagged.StateMAC = mac
			err := b.SetSealedRootKey(untagged)
			if !errors.Is(err, ErrLiveReloadKeyChange) || !errors.Is(err, ErrSealedStateUnauthenticated) {
				t.Fatalf("%s, %s tag: SetSealedRootKey = %v, want ErrLiveReloadKeyChange and ErrSealedStateUnauthenticated", name, tag, err)
			}
			if errors.Is(err, openErr) || errors.Is(err, ErrBarrierSuperseded) {
				t.Fatalf("%s, %s tag: SetSealedRootKey = %v, want the refused tag alone", name, tag, err)
			}
			if after := viewForReload(b); !reflect.DeepEqual(after, before) {
				t.Fatalf("%s, %s tag: a refused reload changed the barrier:\nbefore %+v\nafter  %+v", name, tag, before, after)
			}
		}
	}
	if opens != 0 {
		t.Fatalf("the root key was opened %d time(s) for a blob without a usable tag, want 0", opens)
	}

	if err := b.SetSealedRootKey(higher); !errors.Is(err, ErrBarrierSuperseded) || !errors.Is(err, openErr) {
		t.Fatalf("SetSealedRootKey(tagged, higher generation) = %v, want ErrBarrierSuperseded and the open error", err)
	}
	if !b.IsSuperseded() {
		t.Fatal("a tagged higher generation did not supersede a barrier that cannot open its root key")
	}
}

// TestUnsealRefusesATagOfAnotherLength pins that Unseal refuses a blob whose
// StateMAC is missing or of another length than the MAC has, and logs the
// length it found.
func TestUnsealRefusesATagOfAnotherLength(t *testing.T) {
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	_, _, current := (&reloadStore{}).twoClaims(t, s)

	for _, size := range []int{0, 1, 31, 33} {
		store := &reloadStore{}
		b := MustNewBarrier(store.config())
		blob := cloneSealedRootKey(current)
		blob.StateMAC = append(blob.StateMAC, 0)[:size]
		if err := b.SetSealedRootKey(blob); err != nil {
			t.Fatalf("%d-byte tag: SetSealedRootKey on a sealed barrier: %v", size, err)
		}
		h := captureLogs(t)
		if err := b.Unseal(context.Background(), s, Credentials{}); !errors.Is(err, ErrSealedStateUnauthenticated) {
			t.Fatalf("%d-byte tag: Unseal = %v, want ErrSealedStateUnauthenticated", size, err)
		}
		if !b.IsSealed() || store.writes != 0 {
			t.Fatalf("%d-byte tag: sealed = %v after %d write(s), want a sealed barrier and none", size, b.IsSealed(), store.writes)
		}
		logged := int64(-1)
		h.mu.Lock()
		for _, r := range h.records {
			r.Attrs(func(a slog.Attr) bool {
				if a.Key == "mac_length" {
					logged = a.Value.Int64()
				}
				return true
			})
		}
		h.mu.Unlock()
		if logged != int64(size) {
			t.Fatalf("%d-byte tag: the refusal logged mac_length %d", size, logged)
		}
	}
}

// TestReloadOfAnotherHKDFVersionNamesTheKeyChange pins the error of a reload
// that names another HKDF version: on an unsealed, encrypting barrier it
// matches ErrLiveReloadKeyChange too; on a sealed one, and in no-encryption
// mode, it is ErrUnsupportedHKDFVersion alone.
func TestReloadOfAnotherHKDFVersionNamesTheKeyChange(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	b, _, current := (&reloadStore{}).twoClaims(t, s)
	plain := MustNewBarrier(DefaultBarrierConfig(1))
	if err := plain.Initialize(ctx, NewNoneStrategy(), Credentials{}); err != nil {
		t.Fatalf("Initialize(none): %v", err)
	}

	reload := func(b *Barrier, blob *SealedRootKey, wantKeyChange bool) {
		t.Helper()
		for _, v := range []HKDFVersion{0, 1, sealedRootKeyVersion + 1} {
			before := viewForReload(b)
			changed := cloneSealedRootKey(blob)
			changed.HKDFVersion = v
			err := b.SetSealedRootKey(changed)
			if !errors.Is(err, ErrUnsupportedHKDFVersion) {
				t.Fatalf("SetSealedRootKey(HKDFVersion %d) = %v, want ErrUnsupportedHKDFVersion", v, err)
			}
			if got := errors.Is(err, ErrLiveReloadKeyChange); got != wantKeyChange {
				t.Fatalf("SetSealedRootKey(HKDFVersion %d) = %v; matches ErrLiveReloadKeyChange = %v, want %v", v, err, got, wantKeyChange)
			}
			if after := viewForReload(b); !reflect.DeepEqual(after, before) {
				t.Fatalf("SetSealedRootKey(HKDFVersion %d) changed the barrier:\nbefore %+v\nafter  %+v", v, before, after)
			}
		}
	}
	reload(b, current, true)
	reload(plain, plain.SealedRootKeyData(), false)
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	reload(b, current, false)
}
