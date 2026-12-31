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
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// heldError is an error whose text method waits for release and then writes to
// the error. Each call announces itself on entered.
type heldError struct {
	entered chan struct{}
	release chan struct{}
	calls   int
}

func (e *heldError) Error() string {
	e.entered <- struct{}{}
	<-e.release
	e.calls++
	return "epoch record is not writable"
}

// TestRotateBuildsOneHookErrorTextAtATime pins that two rotations whose hook
// returns the same error do not run its text method at once, and that the lock is
// free while the text is built. Under -race the write in heldError.Error reports
// two calls that overlap.
func TestRotateBuildsOneHookErrorTextAtATime(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	errHook := &heldError{entered: make(chan struct{}, 2), release: make(chan struct{})}
	hooked := make(chan uint64, 2)
	cfg := (&reloadStore{}).config()
	cfg.VerifiedEpochHook = func(epoch uint64) error {
		hooked <- epoch
		return errHook
	}
	b := MustNewBarrier(cfg)
	if err := b.Initialize(ctx, s, Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	texts := make(chan string, 2)
	rotate := func() {
		epoch, err := b.Rotate(ctx)
		if err == nil || !errors.Is(err, errHook) {
			texts <- fmt.Sprintf("Rotate = (%d, %v)", epoch, err)
			return
		}
		texts <- err.Error()
	}
	go rotate()
	receive(t, hooked, "the first rotation did not reach the hook")
	receive(t, errHook.entered, "the text of the first error was not asked for")
	// The first text is not finished, and the second rotation still commits.
	go rotate()
	receive(t, hooked, "the second rotation did not reach the hook")
	close(errHook.release)

	got := []string{
		receive(t, texts, "a rotation did not end"),
		receive(t, texts, "a rotation did not end"),
	}
	slices.Sort(got)
	for i, text := range got {
		want := fmt.Sprintf("quicraft/seal: rotated to epoch %d, but the verified epoch hook failed: epoch record is not writable", i+2)
		if text != want {
			t.Errorf("text %d is %q, want %q", i, text, want)
		}
	}
	if errHook.calls != 2 {
		t.Errorf("the hook's error was formatted %d time(s), want one for each rotation", errHook.calls)
	}
}

// receive returns the next value of ch. It fails the test with message when none
// comes.
func receive[T any](t *testing.T, ch <-chan T, message string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(10 * time.Second):
		t.Fatal(message)
		panic("unreachable")
	}
}

// rotatingError rotates the barrier when it is asked for its text.
type rotatingError struct {
	b     *Barrier
	calls int
}

func (e *rotatingError) Error() string {
	e.calls++
	_, err := e.b.Rotate(context.Background())
	return fmt.Sprintf("nested: %v", err)
}

// TestRotateEndsWhenTheHookErrorRotates pins that a hook error whose text method
// rotates the same barrier, and gets itself back from the hook, does not block:
// the inner rotation names the error by its type.
func TestRotateEndsWhenTheHookErrorRotates(t *testing.T) {
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	errHook := &rotatingError{}
	cfg := (&reloadStore{}).config()
	cfg.VerifiedEpochHook = func(uint64) error { return errHook }
	b := MustNewBarrier(cfg)
	errHook.b = b
	if err := b.Initialize(context.Background(), s, Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	out, _ := rotateWithLogs(t, b)
	if out.panicked != nil || out.epoch != 2 || !errors.Is(out.err, errHook) {
		t.Fatalf("Rotate = %+v, want epoch 2 with the hook's error", out)
	}
	const want = "quicraft/seal: rotated to epoch 2, but the verified epoch hook failed: nested: " +
		"quicraft/seal: rotated to epoch 3, but the verified epoch hook failed: *seal.rotatingError"
	if out.text != want {
		t.Fatalf("the error's text is %q, want %q", out.text, want)
	}
	if errHook.calls != 1 {
		t.Fatalf("the hook's error was formatted %d time(s), want 1", errHook.calls)
	}
}

// persistFailures are the calls that return a *StatePersistError.
var persistFailures = []struct {
	name string
	// op and epoch are the fields of the error, message is in its log record.
	op      string
	epoch   uint64
	message string
	// prepare runs while the persister works, call when it fails. older is an
	// authentic blob from before the barrier's claim.
	prepare func(b *Barrier) error
	call    func(b *Barrier, s SealingStrategy, older *SealedRootKey) error
}{
	{
		name: "rotate", op: "rotate", epoch: 2, message: "key rotation aborted",
		prepare: func(*Barrier) error { return nil },
		call: func(b *Barrier, _ SealingStrategy, _ *SealedRootKey) error {
			_, err := b.Rotate(context.Background())
			return err
		},
	},
	{
		name: "purge", op: "purge", epoch: 2, message: "epoch purge aborted",
		prepare: func(b *Barrier) error {
			_, err := b.Rotate(context.Background())
			return err
		},
		call: func(b *Barrier, _ SealingStrategy, _ *SealedRootKey) error {
			_, err := b.PurgeEpochsBefore(context.Background(), 2)
			return err
		},
	},
	{
		name: "claim of an unseal", op: "claim", epoch: 1, message: "unseal aborted; the load-generation claim was not persisted",
		prepare: (*Barrier).Seal,
		call: func(b *Barrier, s SealingStrategy, _ *SealedRootKey) error {
			return b.Unseal(context.Background(), s, Credentials{})
		},
	},
	{
		name: "claim of a live reload", op: "claim", epoch: 1, message: "live reload refused; the load-generation claim was not persisted",
		prepare: func(*Barrier) error { return nil },
		call: func(b *Barrier, _ SealingStrategy, older *SealedRootKey) error {
			return b.SetSealedRootKey(older)
		},
	},
}

// failPersist runs case i of persistFailures with a persister that returns
// cause(b). It returns how the call ended, its log records, and that error.
func failPersist(t *testing.T, i int, cause func(b *Barrier) error) (rotateOutcome, string, error) {
	t.Helper()
	c := persistFailures[i]
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	store := &reloadStore{}
	b, older, _ := store.twoClaims(t, s)
	if err := c.prepare(b); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	store.err = cause(b)
	var logs bytes.Buffer
	out := callWithHandler(t, slog.NewTextHandler(&logs, nil), func() (uint64, error) {
		return 0, c.call(b, s, older)
	})
	return out, logs.String(), store.err
}

// persistText is the text of the error of case i whose cause reads as cause.
func persistText(i int, cause string) string {
	c := persistFailures[i]
	return (&StatePersistError{Op: c.op, Epoch: c.epoch, Err: errors.New(cause)}).Error()
}

// TestStatePersistErrorIsReadByManyGoroutines pins that goroutines may read one
// returned *StatePersistError at the same time although the text method of its
// cause writes to that cause, and that the error still unwraps to it.
func TestStatePersistErrorIsReadByManyGoroutines(t *testing.T) {
	for i, c := range persistFailures {
		t.Run(c.name, func(t *testing.T) {
			lazy := &lazyError{}
			out, _, _ := failPersist(t, i, func(*Barrier) error { return lazy })
			var persistErr *StatePersistError
			if out.panicked != nil || !errors.As(out.err, &persistErr) || !errors.Is(out.err, lazy) {
				t.Fatalf("the call ended with %+v, want a *StatePersistError that wraps the persister's", out)
			}
			if persistErr.Op != c.op || persistErr.Epoch != c.epoch || persistErr.Err != error(lazy) || persistErr.Unwrap() != error(lazy) {
				t.Fatalf("StatePersistError = {Op: %q, Epoch: %d}, want {%q, %d} with the persister's error",
					persistErr.Op, persistErr.Epoch, c.op, c.epoch)
			}

			want := persistText(i, "epoch record is not writable")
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
			if lazy.calls != 1 {
				t.Fatalf("the persister's error was formatted %d time(s), want 1", lazy.calls)
			}
		})
	}
}

// TestStatePersistErrorCauseMayUseTheBarrier pins that the text of the
// persister's error is built when the lock is released, and that the log record
// names that error by its type.
func TestStatePersistErrorCauseMayUseTheBarrier(t *testing.T) {
	for i, c := range persistFailures {
		t.Run(c.name, func(t *testing.T) {
			out, logs, cause := failPersist(t, i, func(b *Barrier) error { return &epochReadingError{b} })
			if out.panicked != nil || !errors.Is(out.err, cause) {
				t.Fatalf("the call ended with %+v, want the persister's error", out)
			}
			if want := persistText(i, cause.Error()); out.text != want {
				t.Fatalf("the error's text is %q, want %q", out.text, want)
			}
			line := recordWith(t, logs, c.message)
			if !strings.Contains(line, "error_type=*seal.epochReadingError") || strings.Contains(line, " error=") {
				t.Fatalf("record %q does not name the error by its type alone", line)
			}
		})
	}
}

// TestStatePersistErrorWhoseCausePanics pins that a persister error whose text
// method panics changes nothing about how the call ends, also when the panic's
// value panics as well when it is formatted.
func TestStatePersistErrorWhoseCausePanics(t *testing.T) {
	for _, p := range []struct {
		name  string
		value any
		want  string
	}{
		{"plain value", "no text", "%!v(PANIC=Error method: no text)"},
		{"value that panics", &panickingError{"no text"}, "*seal.panickingError"},
	} {
		for i, c := range persistFailures {
			t.Run(p.name+"/"+c.name, func(t *testing.T) {
				out, _, cause := failPersist(t, i, func(*Barrier) error { return &panickingError{p.value} })
				if out.panicked != nil || !errors.Is(out.err, cause) {
					t.Fatalf("the call panicked with %v or lost the persister's error", out.panicked)
				}
				if want := persistText(i, p.want); out.text != want {
					t.Fatalf("the error's text is %q, want %q", out.text, want)
				}
			})
		}
	}
}

// TestStatePersistErrorOfACallerIsFormattedEachTime pins that a value built
// outside the barrier formats its cause at every call.
func TestStatePersistErrorOfACallerIsFormattedEachTime(t *testing.T) {
	lazy := &lazyError{}
	err := &StatePersistError{Op: "rotate", Epoch: 2, Err: lazy}
	for want := 1; want <= 2; want++ {
		if got := err.Error(); got != persistText(0, "epoch record is not writable") {
			t.Fatalf("the error's text is %q", got)
		}
		if lazy.calls != want {
			t.Fatalf("the cause was formatted %d time(s), want %d", lazy.calls, want)
		}
	}
}

// refusingStrategy refuses every unseal.
type refusingStrategy struct{ SealingStrategy }

func (refusingStrategy) UnsealRootKey(context.Context, *SealedRootKey, Credentials) ([]byte, error) {
	return nil, ErrDecryptionFailed
}

// TestStatePersistFailureIsLoggedWithItsText pins the two records that hold the
// text of an error: it is built when the lock is released, and an error with a
// logged form of its own is logged as that.
func TestStatePersistFailureIsLoggedWithItsText(t *testing.T) {
	for _, c := range []struct {
		name, message, key string
		// call makes the unsealed barrier b meet value.
		call func(b *Barrier, s SealingStrategy, store *reloadStore, newer *SealedRootKey, value error) error
		want error
	}{
		{
			name: "backoff", message: "unseal backoff state was not persisted", key: "error", want: ErrDecryptionFailed,
			call: func(b *Barrier, s SealingStrategy, store *reloadStore, _ *SealedRootKey, value error) error {
				if err := b.Seal(); err != nil {
					return err
				}
				store.err = value
				return b.Unseal(context.Background(), refusingStrategy{s}, Credentials{})
			},
		},
		{
			name: "superseded", message: "claimed by another loader", key: "open_error", want: ErrBarrierSuperseded,
			call: func(b *Barrier, _ SealingStrategy, _ *reloadStore, newer *SealedRootKey, value error) error {
				opens := 0
				b.rootKey = failingOpenSealed{Sealed: b.rootKey, opens: &opens, err: value}
				newer.LoadGeneration++
				return b.SetSealedRootKey(newer)
			},
		},
	} {
		for _, v := range []struct {
			name  string
			value func(b *Barrier) error
			want  string
		}{
			{"reads the barrier", func(b *Barrier) error { return &epochReadingError{b} }, "failed at epoch 1"},
			{"logged form", func(*Barrier) error { return &redactedError{} }, "the text for logs"},
		} {
			t.Run(c.name+"/"+v.name, func(t *testing.T) {
				s := testStrategy(t)
				t.Cleanup(func() { _ = s.Close() })
				store := &reloadStore{}
				b, _, newer := store.twoClaims(t, s)
				var logs bytes.Buffer
				out := callWithHandler(t, slog.NewTextHandler(&logs, nil), func() (uint64, error) {
					return 0, c.call(b, s, store, newer, v.value(b))
				})
				if out.panicked != nil || !errors.Is(out.err, c.want) {
					t.Fatalf("the call ended with %+v, want %v", out, c.want)
				}
				want := fmt.Sprintf(" %s=%q", c.key, v.want)
				if line := recordWith(t, logs.String(), c.message); !strings.Contains(line, want) {
					t.Fatalf("record %q does not contain %q", line, want)
				}
			})
		}
	}
}

// serialHandler serves one record at a time and reads the barrier for each. It
// keeps the messages in the order they came.
type serialHandler struct {
	b        *Barrier
	mu       sync.Mutex
	messages []string
}

func (*serialHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *serialHandler) WithAttrs([]slog.Attr) slog.Handler     { return h }
func (h *serialHandler) WithGroup(string) slog.Handler          { return h }

func (h *serialHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	_ = h.b.CurrentEpoch()
	h.messages = append(h.messages, r.Message)
	return nil
}

// TestLogHandlerMayReadTheBarrier pins that no record of these calls reaches the
// log handler while the lock is held, and that the records of one call keep
// their order.
func TestLogHandlerMayReadTheBarrier(t *testing.T) {
	ctx := context.Background()
	errPersist := errors.New("disk full")
	for _, c := range []struct {
		name string
		call func(b *Barrier, s SealingStrategy, store *reloadStore, older *SealedRootKey) (call func() error, want error)
		// messages are the starts of the records, in order.
		messages []string
	}{
		{
			name: "reset with failing trackers",
			call: func(b *Barrier, _ SealingStrategy, _ *reloadStore, _ *SealedRootKey) (func() error, error) {
				b.invocations = &mockInvocationCounter{resetErr: errPersist}
				b.nonceTracker = &mockNonceTracker{clearErr: errPersist}
				return b.Reset, b.Seal()
			},
			messages: []string{
				"barrier reset but invocation counter reset failed",
				"barrier reset but nonce tracker clear failed",
				"barrier reset to uninitialized",
			},
		},
		{
			name: "unseal with a refused restart rotation",
			call: func(b *Barrier, s SealingStrategy, _ *reloadStore, _ *SealedRootKey) (func() error, error) {
				b.invocations = NewInvocationCounter(true, 1<<20, 0.9)
				b.invocationsAuthoritative = false
				b.config.StatePersister = func(blob *SealedRootKey) error {
					if blob.Epoch > 1 {
						return errPersist
					}
					return nil
				}
				return func() error { return b.Unseal(ctx, s, Credentials{}) }, b.Seal()
			},
			messages: []string{
				"key rotation aborted",
				"AEAD invocation count for the loaded epoch is unrecoverable and the rotation",
				"AEAD invocation budget for the current epoch is unrecoverable",
				"barrier unsealed",
			},
		},
		{
			name: "purge",
			call: func(b *Barrier, _ SealingStrategy, _ *reloadStore, _ *SealedRootKey) (func() error, error) {
				_, err := b.Rotate(ctx)
				return func() error {
					_, err := b.PurgeEpochsBefore(ctx, 2)
					return err
				}, err
			},
			messages: []string{"old DEK purged"},
		},
		{
			name: "live reload of an older blob",
			call: func(b *Barrier, _ SealingStrategy, _ *reloadStore, older *SealedRootKey) (func() error, error) {
				return func() error { return b.SetSealedRootKey(older) }, nil
			},
			messages: []string{"quicraft/seal: sealed root key load generation went BACKWARDS"},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := testStrategy(t)
			t.Cleanup(func() { _ = s.Close() })
			store := &reloadStore{}
			b, older, _ := store.twoClaims(t, s)
			call, err := c.call(b, s, store, older)
			if err != nil {
				t.Fatalf("prepare: %v", err)
			}
			h := &serialHandler{b: b}
			// The records of the preparation come before the ones of the call.
			callWithHandler(t, slog.DiscardHandler, func() (uint64, error) { return 0, nil })
			if out := callWithHandler(t, h, func() (uint64, error) { return 0, call() }); out != (rotateOutcome{}) {
				t.Fatalf("the call ended with %+v, want a plain return", out)
			}
			if !slices.EqualFunc(h.messages, c.messages, strings.HasPrefix) {
				t.Fatalf("the records are\n%s\nwant\n%s", strings.Join(h.messages, "\n"), strings.Join(c.messages, "\n"))
			}
		})
	}
}

// TestLogHandlerPanicLeavesAnUnsealAsItWas pins that a log handler that panics
// does not change what Unseal returns.
func TestLogHandlerPanicLeavesAnUnsealAsItWas(t *testing.T) {
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	b, _, _ := (&reloadStore{}).twoClaims(t, s)
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	records := 0
	h := levelHandler{Handler: slog.Default().Handler(), level: slog.LevelInfo, onRecord: func(slog.Record) {
		records++
		panic("log handler")
	}}
	out := callWithHandler(t, h, func() (uint64, error) {
		return 0, b.Unseal(context.Background(), s, Credentials{})
	})
	if out != (rotateOutcome{}) || records != 1 {
		t.Fatalf("Unseal ended with %+v after %d record(s), want a plain return after 1", out, records)
	}
	if _, err := b.Encrypt(nil, []byte("usable")); err != nil {
		t.Fatalf("Encrypt after the unseal: %v", err)
	}
}

// TestLogHandlerCannotReplaceAPanicOfAnOperation pins that the panic of an
// operation reaches the caller with the lock released, and that the records made
// before it are still logged.
func TestLogHandlerCannotReplaceAPanicOfAnOperation(t *testing.T) {
	b := MustNewBarrier(DefaultBarrierConfig(1))
	var seen []string
	h := levelHandler{Handler: slog.Default().Handler(), level: slog.LevelInfo, onRecord: func(r slog.Record) {
		seen = append(seen, r.Message)
		panic("log handler")
	}}
	out := callWithHandler(t, h, func() (uint64, error) {
		return 0, b.runLocked(func() error {
			b.recordLocked(func() { slog.Info("made before the panic") })
			panic("operation")
		})
	})
	if out.panicked != "operation" {
		t.Fatalf("the caller got the panic %v, want the operation's", out.panicked)
	}
	if !slices.Equal(seen, []string{"made before the panic"}) {
		t.Fatalf("the records are %q, want the one made before the panic", seen)
	}
	if !b.mu.TryLock() {
		t.Fatal("the lock is held after the panic")
	}
	b.mu.Unlock()
}

// TestRotateRefusedAtARestartNamesTheKnownEpochs pins that the record of a
// restart rotation that the barrier refuses for a full set of known epochs holds
// their number, and that the record of another failure does not.
func TestRotateRefusedAtARestartNamesTheKnownEpochs(t *testing.T) {
	for _, full := range []bool{true, false} {
		t.Run(fmt.Sprintf("full=%t", full), func(t *testing.T) {
			ctx := context.Background()
			s := testStrategy(t)
			t.Cleanup(func() { _ = s.Close() })
			store := &reloadStore{}
			cfg := DefaultBarrierConfig(1)
			cfg.StatePersister = store.persist
			b := MustNewBarrier(cfg)
			if err := b.Initialize(ctx, s, Credentials{}); err != nil {
				t.Fatalf("Initialize: %v", err)
			}
			store.err = errors.New("disk full")
			if full {
				fillKnownEpochsToBound(t, b)
			}
			var logs bytes.Buffer
			callWithHandler(t, slog.NewTextHandler(&logs, nil), func() (uint64, error) {
				return 0, b.runLocked(func() error {
					b.invocationsAuthoritative = false
					b.resolveInvocationBudget(ctx)
					return nil
				})
			})
			line := recordWith(t, logs.String(), "would restore a provable budget failed")
			if got := strings.Contains(line, fmt.Sprintf(" known_epochs=%d", MaxKnownEpochs)); got != full {
				t.Fatalf("record %q holds the number of known epochs: %t, want %t", line, got, full)
			}
			if !full && strings.Contains(line, "known_epochs") {
				t.Fatalf("record %q holds known_epochs", line)
			}
		})
	}
}
