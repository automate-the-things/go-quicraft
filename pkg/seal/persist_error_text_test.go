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
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-enclave"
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
// cause(b), and atReturn at the moment the call returns. It returns how the call
// ended, its log records, and that error. It fails the test when a record of a
// call other than Rotate comes after the return.
func failPersist(t *testing.T, i int, cause func(b *Barrier) error, atReturn func()) (rotateOutcome, string, error) {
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
	var written string
	out := callWithHandlerAt(t, slog.NewTextHandler(&logs, nil), func() (uint64, error) {
		return 0, c.call(b, s, older)
	}, func() {
		atReturn()
		// The records of Rotate are written on another goroutine.
		if c.op != "rotate" {
			written = logs.String()
		}
	})
	if c.op != "rotate" && (written == "" || written != logs.String()) {
		t.Errorf("the records at the return are\n%s\nand later\n%s", written, logs.String())
	}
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
			formatted := 0
			out, _, _ := failPersist(t, i, func(*Barrier) error { return lazy }, func() { formatted = lazy.calls })
			if formatted != 1 {
				t.Fatalf("the persister's error was formatted %d time(s) when the call returned, want 1", formatted)
			}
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
			out, logs, cause := failPersist(t, i, func(b *Barrier) error { return &epochReadingError{b} }, func() {})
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
				out, _, cause := failPersist(t, i, func(*Barrier) error { return &panickingError{p.value} }, func() {})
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

// valueRecords are the calls whose record holds an error of the embedder's code
// itself, under key.
var valueRecords = []struct {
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
	{
		name: "release", message: "sealed key release failed", key: "error",
		call: func(b *Barrier, _ SealingStrategy, _ *reloadStore, _ *SealedRootKey, value error) error {
			b.rootKey = refusingSealedWith{b.rootKey, value}
			return b.Seal()
		},
	},
}

// refusingSealedWith is a sealed key whose release fails with err after it is
// done.
type refusingSealedWith struct {
	enclave.Sealed
	err error
}

func (r refusingSealedWith) Destroy() error {
	if err := r.Sealed.Destroy(); err != nil {
		return err
	}
	return r.err
}

// callForValue runs case i of valueRecords with h as the log handler, and atReturn at the moment the
// call returns. value makes the error it meets.
func callForValue(t *testing.T, i int, h slog.Handler, value func(b *Barrier) error, atReturn func()) {
	t.Helper()
	c := valueRecords[i]
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	store := &reloadStore{}
	b, _, newer := store.twoClaims(t, s)
	out := callWithHandlerAt(t, h, func() (uint64, error) {
		return 0, c.call(b, s, store, newer, value(b))
	}, atReturn)
	if out.panicked != nil || !errors.Is(out.err, c.want) {
		t.Fatalf("the call ended with %+v, want %v", out, c.want)
	}
}

// TestRecordHoldsTheErrorItself pins the records that hold an error of the
// embedder's code: it is formatted when the lock is released and before the call
// returns, and an error with a logged form of its own is logged as that.
func TestRecordHoldsTheErrorItself(t *testing.T) {
	for i, c := range valueRecords {
		for _, v := range []struct {
			name  string
			value func(b *Barrier) error
			want  string
		}{
			{"reads the barrier", func(b *Barrier) error { return &epochReadingError{b} }, "failed at epoch 1"},
			{"logged form", func(*Barrier) error { return &redactedError{} }, "the text for logs"},
		} {
			t.Run(c.name+"/"+v.name, func(t *testing.T) {
				var logs bytes.Buffer
				var written string
				callForValue(t, i, slog.NewTextHandler(&logs, nil), v.value, func() { written = logs.String() })
				want := fmt.Sprintf(" %s=%q", c.key, v.want)
				if line := recordWith(t, written, c.message); !strings.Contains(line, want) {
					t.Fatalf("record %q does not contain %q", line, want)
				}
			})
		}
	}
}

// typedError is an error a log handler recognises by its type. It counts the
// calls of its text method.
type typedError struct{ calls int }

func (e *typedError) Error() string {
	e.calls++
	return "the sealed text"
}

// TestReplaceAttrRecognisesTheErrorByType pins that the log handler gets the
// error with its type: a ReplaceAttr that replaces it leaves its text method
// uncalled.
func TestReplaceAttrRecognisesTheErrorByType(t *testing.T) {
	for i, c := range valueRecords {
		t.Run(c.name, func(t *testing.T) {
			value := &typedError{}
			var logs bytes.Buffer
			h := slog.NewTextHandler(&logs, &slog.HandlerOptions{ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
				if err, ok := a.Value.Any().(*typedError); ok && err == value {
					a.Value = slog.StringValue("recognised")
				}
				return a
			}})
			callForValue(t, i, h, func(*Barrier) error { return value }, func() {
				if value.calls != 0 {
					t.Errorf("the replaced error was formatted %d time(s), want none", value.calls)
				}
			})
			if line := recordWith(t, logs.String(), c.message); !strings.Contains(line, " "+c.key+"=recognised") {
				t.Fatalf("record %q does not hold the replaced error", line)
			}
		})
	}
}

// loggedTypedError is a typedError with a logged form, whose calls it counts too.
type loggedTypedError struct{ typedError }

func (e *loggedTypedError) LogValue() slog.Value {
	e.calls++
	return slog.StringValue("the text for logs")
}

// TestDisabledLevelCallsNoMethodOfTheError pins that a record of a level that is
// not enabled calls neither the text method nor the LogValue method of its error
// and does not take the turn for them.
func TestDisabledLevelCallsNoMethodOfTheError(t *testing.T) {
	for i, c := range valueRecords {
		t.Run(c.name, func(t *testing.T) {
			plain, logged := &typedError{}, &loggedTypedError{}
			for _, value := range []error{plain, logged} {
				callForValue(t, i, slog.DiscardHandler, func(*Barrier) error { return value }, func() {
					if plain.calls != 0 && value == error(plain) || logged.calls != 0 {
						t.Errorf("the methods of the errors were called %d and %d time(s), want none", plain.calls, logged.calls)
					}
				})
			}
		})
	}
	b := MustNewBarrier(DefaultBarrierConfig(1))
	callWithHandler(t, slog.DiscardHandler, func() (uint64, error) {
		b.writeValueRecord(slog.LevelError, &typedError{}, func(logFunc, any) { t.Error("a record of a disabled level was written") })
		return 0, nil
	})
}

// firstAskedHandler admits a record of level only at the first question for that
// level, and keeps the records of the level it is given. Other levels are off.
// Before it admits the record it makes a laterHandler the process's one.
type firstAskedHandler struct {
	level slog.Level

	mu      sync.Mutex
	asked   int
	records []slog.Record
	// elsewhere counts the records of level that reach the laterHandler, and
	// askedElsewhere the questions for level it gets.
	elsewhere      int
	askedElsewhere int
}

// laterHandler is the handler that first installs. It admits every record and
// counts in first.
type laterHandler struct{ first *firstAskedHandler }

func (h laterHandler) Enabled(_ context.Context, level slog.Level) bool {
	if level == h.first.level {
		h.first.mu.Lock()
		defer h.first.mu.Unlock()
		h.first.askedElsewhere++
	}
	return true
}

func (h laterHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Level == h.first.level {
		h.first.mu.Lock()
		defer h.first.mu.Unlock()
		h.first.elsewhere++
	}
	return nil
}

func (h laterHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h laterHandler) WithGroup(string) slog.Handler      { return h }

func (h *firstAskedHandler) Enabled(_ context.Context, level slog.Level) bool {
	if level != h.level {
		return false
	}
	h.mu.Lock()
	h.asked++
	first := h.asked == 1
	h.mu.Unlock()
	if first {
		// callWithHandler sets the handler of before the call again.
		slog.SetDefault(slog.New(laterHandler{h}))
	}
	return first
}

func (h *firstAskedHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *firstAskedHandler) WithGroup(string) slog.Handler      { return h }

func (h *firstAskedHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, r)
	return nil
}

// wantOne checks that h was asked once and got one record, that the handler
// installed meanwhile was not asked and got none, that the record has the level of h and message,
// and that source, a function of this package, is its source position.
func (h *firstAskedHandler) wantOne(t *testing.T, message, source string) {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.asked != 1 || len(h.records) != 1 {
		t.Fatalf("the handler was asked %d time(s) and got %d record(s), want 1 and 1", h.asked, len(h.records))
	}
	if h.askedElsewhere != 0 || h.elsewhere != 0 {
		t.Errorf("the handler installed after the question was asked %d time(s) and got %d record(s), want neither",
			h.askedElsewhere, h.elsewhere)
	}
	r := h.records[0]
	if r.Level != h.level || !strings.Contains(r.Message, message) || r.Time.IsZero() {
		t.Errorf("the record is %q of level %v at %v, want %q of level %v with a time", r.Message, r.Level, r.Time, message, h.level)
	}
	frame, _ := runtime.CallersFrames([]uintptr{r.PC}).Next()
	if !strings.Contains(frame.Function, "/pkg/seal."+source) {
		t.Errorf("the source of the record is %s, want %s", frame.Function, source)
	}
}

// TestHandlerIsAskedOncePerRecord pins that a record that holds an error value
// reaches a handler that admits only the first question for its level, also when
// another handler is installed meanwhile, and that its source position is the
// function that logs.
func TestHandlerIsAskedOncePerRecord(t *testing.T) {
	wants := map[string]struct {
		level  slog.Level
		source string
	}{
		"backoff":    {slog.LevelWarn, "(*Barrier).persistBackoffState.func"},
		"superseded": {slog.LevelError, "(*Barrier).supersedeLocked.func"},
		"release":    {slog.LevelWarn, "warnSealedRelease"},
	}
	for i, c := range valueRecords {
		t.Run(c.name, func(t *testing.T) {
			want, ok := wants[c.name]
			if !ok {
				t.Fatal("no level and source for this record")
			}
			h := &firstAskedHandler{level: want.level}
			callForValue(t, i, h, func(*Barrier) error { return errReleaseRefused }, func() {})
			h.wantOne(t, c.message, want.source)
		})
	}
}

// openingSealed is a sealed key whose opened buffers fail their release with err
// after it is done.
type openingSealed struct {
	enclave.Sealed
	err error
}

func (o openingSealed) Open(ctx context.Context) (enclave.ByteAccess, error) {
	buf, err := o.Sealed.Open(ctx)
	if err != nil {
		return nil, err
	}
	return refusingBufferWith{buf, o.err}, nil
}

type refusingBufferWith struct {
	enclave.ByteAccess
	err error
}

func (r refusingBufferWith) Destroy() error {
	if err := r.ByteAccess.Destroy(); err != nil {
		return err
	}
	return r.err
}

// TestRootKeyReleaseWarningTakesTheTurn pins that a RootKey and a
// PurgeEpochsBefore whose opened root key was refused its release with the same
// error do not run the LogValue method of that error at once, whichever of them
// logs first, and that RootKey does not wait for the log handler. When late is
// set the first call is held until the second record is at the log handler, which
// gets the type of the error only. Under -race the write in heldValue.LogValue
// reports two calls that overlap.
func TestRootKeyReleaseWarningTakesTheTurn(t *testing.T) {
	ctx := context.Background()
	const message = "quicraft/seal: locked memory release was refused or ran without a wipe"
	for _, c := range []struct{ rootKeyFirst, late bool }{{true, false}, {false, false}, {true, true}, {false, true}} {
		t.Run(fmt.Sprintf("root key first=%t/late=%t", c.rootKeyFirst, c.late), func(t *testing.T) {
			s := testStrategy(t)
			t.Cleanup(func() { _ = s.Close() })
			b, _, _ := (&reloadStore{}).twoClaims(t, s)
			if _, err := b.Rotate(ctx); err != nil {
				t.Fatalf("Rotate: %v", err)
			}
			value := &heldValue{entered: make(chan struct{}, 2), release: make(chan struct{})}
			release := sync.OnceFunc(func() { close(value.release) })
			defer release()
			b.rootKey = openingSealed{b.rootKey, value}
			persisted := make(chan struct{}, 1)
			b.config.StatePersister = func(*SealedRootKey) error {
				persisted <- struct{}{}
				return nil
			}

			var logs bytes.Buffer
			h := announcingHandler{Handler: slog.NewTextHandler(&logs, nil), message: message, reached: make(chan slog.Value, 2)}
			out := callWithHandler(t, h, func() (uint64, error) {
				// A failed step must not leave the log handler held.
				defer release()
				wait := func(ch <-chan struct{}, what string) error {
					select {
					case <-ch:
						return nil
					case <-time.After(5 * time.Second):
						return errors.New(what)
					}
				}
				entered := func() error { return wait(value.entered, "the first record did not ask for the logged form") }
				// rootKey returns while the log handler is held.
				rootKey := func() error {
					ended := make(chan struct{})
					var err error
					go func() {
						defer close(ended)
						_, err = b.RootKey(ctx)
					}()
					if werr := wait(ended, "RootKey waited for the log handler"); werr != nil {
						return werr
					}
					return err
				}
				purged := make(chan error, 1)
				purge := func() error {
					go func() {
						_, err := b.PurgeEpochsBefore(ctx, 2)
						purged <- err
					}()
					return wait(persisted, "PurgeEpochsBefore did not persist its state")
				}

				steps := []func() error{rootKey, entered, purge}
				if !c.rootKeyFirst {
					steps = []func() error{purge, entered, rootKey}
				}
				for _, step := range steps {
					if err := step(); err != nil {
						return 0, err
					}
				}
				<-h.reached // the first record, whose logged form was asked for
				if c.late {
					select {
					case <-value.entered:
						return 0, errors.New("two records asked for the logged form at once")
					case got := <-h.reached:
						if got.Kind() != slog.KindString || got.String() != "*seal.heldValue" {
							return 0, fmt.Errorf("the second record holds %v while the first is written, want the type of the error", got.Kind())
						}
					case <-time.After(5 * time.Second):
						return 0, errors.New("the second record did not reach the log handler")
					}
				} else {
					select {
					case <-value.entered:
						return 0, errors.New("two records asked for the logged form at once")
					case <-time.After(50 * time.Millisecond):
					}
				}
				release()
				select {
				case err := <-purged:
					return 0, err
				case <-time.After(5 * time.Second):
					return 0, errors.New("PurgeEpochsBefore did not end")
				}
			})
			if out != (rotateOutcome{}) {
				t.Fatalf("the calls ended with %+v, want a plain return", out)
			}
			forms, types := 2, 0
			if c.late {
				forms, types = 1, 1
			}
			record := fmt.Sprintf(`msg=%q enclave="root key" error=`, message)
			if got := strings.Count(logs.String(), record+`"the text for logs"`); got != forms {
				t.Errorf("%d record(s) hold the logged form, want %d; logs:\n%s", got, forms, logs.String())
			}
			if got := strings.Count(logs.String(), record+"*seal.heldValue\n"); got != types {
				t.Errorf("%d record(s) hold the type of the error, want %d; logs:\n%s", got, types, logs.String())
			}
			if value.calls != forms {
				t.Errorf("LogValue ran %d time(s), want %d", value.calls, forms)
			}
		})
	}
}

// TestRootKeyReleaseWarningAsksOnce pins level, source and the single question
// to the handler for the warning of RootKey.
func TestRootKeyReleaseWarningAsksOnce(t *testing.T) {
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	b, _, _ := (&reloadStore{}).twoClaims(t, s)
	b.rootKey = openingSealed{b.rootKey, errReleaseRefused}
	h := &firstAskedHandler{level: slog.LevelWarn}
	out := callWithHandler(t, h, func() (uint64, error) {
		_, err := b.RootKey(context.Background())
		return 0, err
	})
	if out != (rotateOutcome{}) {
		t.Fatalf("RootKey ended with %+v, want a plain return", out)
	}
	h.wantOne(t, "locked memory release was refused", "warnEnclaveRelease")
}

// heldValue is an error whose LogValue method announces itself on entered, waits
// for release and then writes to the error.
type heldValue struct {
	entered chan struct{}
	release chan struct{}
	calls   int
}

func (*heldValue) Error() string { return "the sealed text" }

func (e *heldValue) LogValue() slog.Value {
	e.entered <- struct{}{}
	<-e.release
	e.calls++
	return slog.StringValue("the text for logs")
}

// announcingHandler sends the error attribute of each record with message on
// reached before it passes the record on.
type announcingHandler struct {
	slog.Handler
	message string
	reached chan slog.Value
}

func (h announcingHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == h.message {
		r.Attrs(func(a slog.Attr) bool {
			if a.Key == "error" {
				h.reached <- a.Value
			}
			return true
		})
	}
	return h.Handler.Handle(ctx, r)
}

// TestFailedUnsealsLogOneErrorAtATime pins that two failed Unseal calls whose
// persister returned the same error do not run its LogValue method at once, and
// that the second call writes its record with the type of the error when the
// first does not finish in time. Under -race the write in heldValue.LogValue
// reports two calls that overlap.
func TestFailedUnsealsLogOneErrorAtATime(t *testing.T) {
	for _, late := range []bool{false, true} {
		t.Run(fmt.Sprintf("late=%t", late), func(t *testing.T) {
			s := testStrategy(t)
			t.Cleanup(func() { _ = s.Close() })
			value := &heldValue{entered: make(chan struct{}, 2), release: make(chan struct{})}
			release := sync.OnceFunc(func() { close(value.release) })
			defer release()
			b, _, _ := (&reloadStore{}).twoClaims(t, s)
			if err := b.Seal(); err != nil {
				t.Fatalf("Seal: %v", err)
			}
			persists := make(chan struct{}, 2)
			b.config.StatePersister = func(*SealedRootKey) error {
				persists <- struct{}{}
				return value
			}

			var logs bytes.Buffer
			callWithHandler(t, slog.NewTextHandler(&logs, nil), func() (uint64, error) {
				ended := make(chan error, 2)
				unseal := func() { ended <- b.Unseal(context.Background(), refusingStrategy{s}, Credentials{}) }
				// wait reports whether ch gave a value.
				wait := func(ch <-chan struct{}, what string) {
					select {
					case <-ch:
					case <-time.After(5 * time.Second):
						t.Error(what)
					}
				}
				go unseal()
				wait(persists, "the first Unseal did not persist its failure")
				wait(value.entered, "the first record did not ask for the logged form")
				go unseal()
				wait(persists, "the second Unseal did not persist its failure")
				first := 0
				if late {
					// The first call is still in LogValue, so this is the second.
					if err := <-ended; !errors.Is(err, ErrDecryptionFailed) {
						t.Errorf("Unseal = %v, want ErrDecryptionFailed", err)
					}
					first = 1
				} else {
					select {
					case <-value.entered:
						t.Error("two records asked for the logged form at once")
					case <-time.After(50 * time.Millisecond):
					}
				}
				release()
				for range 2 - first {
					if err := <-ended; !errors.Is(err, ErrDecryptionFailed) {
						t.Errorf("Unseal = %v, want ErrDecryptionFailed", err)
					}
				}
				return 0, nil
			})

			second, calls := `failed_attempts=2 error="the text for logs"`, 2
			if late {
				second, calls = "failed_attempts=2 error=*seal.heldValue", 1
			}
			for _, want := range []string{`failed_attempts=1 error="the text for logs"`, second} {
				if !strings.Contains(logs.String(), want) {
					t.Errorf("the records do not contain %q:\n%s", want, logs.String())
				}
			}
			if value.calls != calls {
				t.Errorf("LogValue ran %d time(s), want %d", value.calls, calls)
			}
		})
	}
}

// TestNilStatePersistErrorIsReturnedUnchanged pins that a nil *StatePersistError
// a provider returns as its error reaches the caller as it is.
func TestNilStatePersistErrorIsReturnedUnchanged(t *testing.T) {
	ctx := context.Background()
	for name, call := range map[string]func(b *Barrier) error{
		"rotate": func(b *Barrier) error {
			_, err := b.Rotate(ctx)
			return err
		},
		"purge": func(b *Barrier) error {
			_, err := b.PurgeEpochsBefore(ctx, 2)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := testStrategy(t)
			t.Cleanup(func() { _ = s.Close() })
			b, _, _ := (&reloadStore{}).twoClaims(t, s)
			if _, err := b.Rotate(ctx); err != nil {
				t.Fatalf("Rotate: %v", err)
			}
			opens := 0
			var none *StatePersistError
			b.rootKey = failingOpenSealed{Sealed: b.rootKey, opens: &opens, err: none}
			err := call(b)
			if err != error(none) || opens != 1 {
				t.Fatalf("the call returned a %T after %d open(s), want the nil *StatePersistError of the provider after 1", err, opens)
			}
		})
	}
}

// messageHandler calls onRecord for every record, and holds no lock meanwhile.
type messageHandler struct {
	onRecord func(r slog.Record)
}

func (messageHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h messageHandler) WithAttrs([]slog.Attr) slog.Handler     { return h }
func (h messageHandler) WithGroup(string) slog.Handler          { return h }

func (h messageHandler) Handle(_ context.Context, r slog.Record) error {
	h.onRecord(r)
	return nil
}

// TestLogHandlerMayCallAMethodThatWritesRecords pins the nested call: the records
// of a PurgeEpochsBefore that the handler of an Unseal record makes reach the
// handler before that purge returns.
func TestLogHandlerMayCallAMethodThatWritesRecords(t *testing.T) {
	ctx := context.Background()
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	b, _, _ := (&reloadStore{}).twoClaims(t, s)
	if _, err := b.Rotate(ctx); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	want := []string{"barrier unsealed", "old DEK purged"}
	var messages, nested []string
	h := messageHandler{onRecord: func(r slog.Record) {
		messages = append(messages, r.Message)
		if r.Message != want[0] {
			return
		}
		if purged, err := b.PurgeEpochsBefore(ctx, 2); purged != 1 || err != nil {
			t.Errorf("PurgeEpochsBefore in the handler = (%d, %v), want (1, nil)", purged, err)
		}
		nested = slices.Clone(messages)
	}}
	out := callWithHandler(t, h, func() (uint64, error) { return 0, b.Unseal(ctx, s, Credentials{}) })
	if out != (rotateOutcome{}) {
		t.Fatalf("Unseal ended with %+v, want a plain return", out)
	}
	if !slices.Equal(nested, want) || !slices.Equal(messages, want) {
		t.Fatalf("the records are %q when the purge returned and %q at the end, want %q", nested, messages, want)
	}
}

// TestLogHandlerOfAnErrorMayMeetTheSameError pins that a handler that makes a
// second record with the same error, while it handles the first, does not block:
// the inner record names the error by its type.
func TestLogHandlerOfAnErrorMayMeetTheSameError(t *testing.T) {
	s := testStrategy(t)
	t.Cleanup(func() { _ = s.Close() })
	store := &reloadStore{}
	b, _, _ := store.twoClaims(t, s)
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	store.err = &lazyError{}
	unseal := func() error { return b.Unseal(context.Background(), refusingStrategy{s}, Credentials{}) }
	var logs bytes.Buffer
	text := slog.NewTextHandler(&logs, nil)
	h := messageHandler{onRecord: func(r slog.Record) {
		if logs.Len() == 0 {
			// The record of the outer call, written first to end the nesting.
			_ = text.Handle(context.Background(), r)
			if err := unseal(); !errors.Is(err, ErrDecryptionFailed) {
				t.Errorf("Unseal in the handler = %v, want ErrDecryptionFailed", err)
			}
			return
		}
		_ = text.Handle(context.Background(), r)
	}}
	out := callWithHandler(t, h, func() (uint64, error) { return 0, unseal() })
	if out.panicked != nil || !errors.Is(out.err, ErrDecryptionFailed) {
		t.Fatalf("Unseal ended with %+v, want ErrDecryptionFailed", out)
	}
	for _, want := range []string{
		`failed_attempts=1 error="epoch record is not writable"`,
		"failed_attempts=2 error=*seal.lazyError",
	} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("the records do not contain %q:\n%s", want, logs.String())
		}
	}
}

// TestCallsWaitForTheLogHandler pins which calls return after the log handler has
// finished with their records: Reset does not, as its records are written on
// another goroutine.
func TestCallsWaitForTheLogHandler(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name string
		// prepare makes the unsealed barrier b ready for call.
		prepare func(b *Barrier) error
		call    func(b *Barrier, s SealingStrategy, older *SealedRootKey) error
		waits   bool
	}{
		{
			name: "unseal", prepare: (*Barrier).Seal, waits: true,
			call: func(b *Barrier, s SealingStrategy, _ *SealedRootKey) error { return b.Unseal(ctx, s, Credentials{}) },
		},
		{
			name: "purge", waits: true,
			prepare: func(b *Barrier) error {
				_, err := b.Rotate(ctx)
				return err
			},
			call: func(b *Barrier, _ SealingStrategy, _ *SealedRootKey) error {
				_, err := b.PurgeEpochsBefore(ctx, 2)
				return err
			},
		},
		{
			name: "live reload", prepare: func(*Barrier) error { return nil }, waits: true,
			call: func(b *Barrier, _ SealingStrategy, older *SealedRootKey) error { return b.SetSealedRootKey(older) },
		},
		{
			name: "reset", prepare: (*Barrier).Seal,
			call: func(b *Barrier, _ SealingStrategy, _ *SealedRootKey) error { return b.Reset() },
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := testStrategy(t)
			t.Cleanup(func() { _ = s.Close() })
			b, older, _ := (&reloadStore{}).twoClaims(t, s)
			if err := c.prepare(b); err != nil {
				t.Fatalf("prepare: %v", err)
			}
			// A call that waits cannot return while its handler does.
			limit := 5 * time.Second
			if c.waits {
				limit = 50 * time.Millisecond
			}
			returned := make(chan struct{})
			var handled atomic.Int64
			var returnedFirst atomic.Bool
			h := messageHandler{onRecord: func(slog.Record) {
				select {
				case <-returned:
					returnedFirst.Store(true)
				case <-time.After(limit):
				}
				handled.Add(1)
			}}
			var atReturn int64
			out := callWithHandlerAt(t, h, func() (uint64, error) { return 0, c.call(b, s, older) }, func() {
				atReturn = handled.Load()
				close(returned)
			})
			if out != (rotateOutcome{}) {
				t.Fatalf("the call ended with %+v, want a plain return", out)
			}
			if handled.Load() == 0 {
				t.Fatal("the call wrote no record")
			}
			if waited := atReturn == handled.Load() && !returnedFirst.Load(); waited != c.waits {
				t.Fatalf("the call returned after %d of %d record(s), waited = %t, want %t", atReturn, handled.Load(), waited, c.waits)
			}
		})
	}
}

// TestReleaseWarningDuringAPanicLeavesThePanic pins that the warning of a
// deferred release that runs while an operation panics is written on another
// goroutine, and that the panic reaches the caller.
func TestReleaseWarningDuringAPanicLeavesThePanic(t *testing.T) {
	sealed, err := enclave.NewSealed(context.Background(), []byte("a data key of thirty-two bytes!!"))
	if err != nil {
		t.Fatalf("NewSealed: %v", err)
	}
	b := MustNewBarrier(DefaultBarrierConfig(1))
	var messages []string
	onCaller := false
	h := messageHandler{onRecord: func(r slog.Record) {
		messages = append(messages, r.Message)
		onCaller = onCaller || strings.Contains(string(debug.Stack()), "seal.callWithHandler")
		_ = b.CurrentEpoch()
		panic("log handler")
	}}
	out := callWithHandler(t, h, func() (uint64, error) {
		return 0, b.runLocked(func() error {
			defer b.releaseSealedLocked(refusingSealed{sealed}, "test key")
			panic("operation")
		})
	})
	if out.panicked != "operation" {
		t.Fatalf("the caller got the panic %v, want the operation's", out.panicked)
	}
	if !slices.Equal(messages, []string{"quicraft/seal: sealed key release failed"}) || onCaller {
		t.Fatalf("the records are %q, on the caller's goroutine: %t; want the warning on another", messages, onCaller)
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
		// later is set when the records are written on another goroutine; the
		// other calls return after all of them.
		later bool
	}{
		{
			name: "reset with failing trackers", later: true,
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
			name: "purge with refused releases",
			call: func(b *Barrier, _ SealingStrategy, _ *reloadStore, _ *SealedRootKey) (func() error, error) {
				_, err := b.Rotate(ctx)
				b.rootKey, b.deks[1] = refusingSealed{b.rootKey}, refusingSealed{b.deks[1]}
				return func() error {
					_, err := b.PurgeEpochsBefore(ctx, 2)
					return err
				}, err
			},
			messages: []string{
				"quicraft/seal: locked memory release was refused",
				"quicraft/seal: sealed key release failed",
				"old DEK purged",
			},
		},
		{
			name: "seal with a refused release",
			call: func(b *Barrier, _ SealingStrategy, _ *reloadStore, _ *SealedRootKey) (func() error, error) {
				b.rootKey = refusingSealed{b.rootKey}
				return b.Seal, nil
			},
			messages: []string{"quicraft/seal: sealed key release failed", "barrier sealed"},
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
			var atReturn []string
			out := callWithHandlerAt(t, h, func() (uint64, error) { return 0, call() }, func() {
				h.mu.Lock()
				defer h.mu.Unlock()
				atReturn = slices.Clone(h.messages)
			})
			if out != (rotateOutcome{}) {
				t.Fatalf("the call ended with %+v, want a plain return", out)
			}
			if !c.later && !slices.Equal(atReturn, h.messages) {
				t.Errorf("the records at the return are %q, and later %q", atReturn, h.messages)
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
	atReturn := 0
	out := callWithHandlerAt(t, h, func() (uint64, error) {
		return 0, b.Unseal(context.Background(), s, Credentials{})
	}, func() { atReturn = records })
	if out != (rotateOutcome{}) || atReturn != 1 || records != 1 {
		t.Fatalf("Unseal ended with %+v after %d of %d record(s), want a plain return after 1 of 1", out, atReturn, records)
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
