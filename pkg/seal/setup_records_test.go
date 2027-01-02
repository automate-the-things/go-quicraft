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
	"log/slog"
	"math"
	"os"
	"os/exec"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// setupHandler reads the barrier for each record and keeps the record's text,
// the binding it read, and whether the caller's goroutine wrote it. With panics
// set it then panics.
type setupHandler struct {
	b      *Barrier
	panics bool

	mu        sync.Mutex
	records   []string
	bindings  []ContextBinding
	elsewhere int
}

func (*setupHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *setupHandler) WithAttrs([]slog.Attr) slog.Handler     { return h }
func (h *setupHandler) WithGroup(string) slog.Handler          { return h }

func (h *setupHandler) Handle(_ context.Context, r slog.Record) error {
	binding := h.b.ContextBinding()
	text := recordText(r)
	// callWithHandler starts the goroutine of the call.
	onCaller := strings.Contains(string(debug.Stack()), "seal.callWithHandler")
	h.mu.Lock()
	h.records = append(h.records, text)
	h.bindings = append(h.bindings, binding)
	if !onCaller {
		h.elsewhere++
	}
	h.mu.Unlock()
	if h.panics {
		panic("log handler")
	}
	return nil
}

// recordText is the level, the message and the fields of r.
func recordText(r slog.Record) string {
	var out bytes.Buffer
	r.Time = time.Time{}
	if err := slog.NewTextHandler(&out, nil).Handle(context.Background(), r); err != nil {
		return err.Error()
	}
	return strings.TrimSpace(out.String())
}

// wantRecord is recordText of the record that slog makes of its arguments.
func wantRecord(level slog.Level, message string, args ...any) string {
	r := slog.NewRecord(time.Time{}, level, message, 0)
	r.Add(args...)
	return recordText(r)
}

const probeRecordMessage = "quicraft/seal: delegated encryptor declares seal.AADSymmetricEncrypter but does not " +
	"authenticate the AAD; treating it as incapable of positional binding"

func probeRecord(errText string) string {
	return wantRecord(slog.LevelError, probeRecordMessage,
		"error", errText,
		"consequence", "caller context is refused with ErrHardwareMode instead of being silently dropped; "+
			"RequireContextAAD will refuse this barrier")
}

func refusalRecord(binding ContextBinding) string {
	return wantRecord(slog.LevelError,
		"quicraft/seal: barrier setup refused; RequireContextAAD is set but the barrier cannot authenticate caller context",
		"binding", binding.String(),
		"deployment_id", uint64(1),
		"remedy", "supply an encryptor implementing seal.AADSymmetricEncrypter, select a software sealing strategy, or clear RequireContextAAD")
}

func delegatedRecord(phase string, binding ContextBinding) string {
	return wantRecord(slog.LevelWarn,
		"quicraft/seal: barrier sealing is delegated to an external encryptor; barrier-side AEAD safeguards are bypassed",
		"phase", phase,
		"binding", binding.String(),
		"delegated", "epoch DEK derivation, epoch ciphertext header, nonce-reuse tracking, NIST SP 800-38D invocation counting",
		"context_binding_available", binding.Binds(),
		"strategy", "test-hw",
		"hardware_backed", true,
		"epoch", uint64(1))
}

// TestSetupRecords pins the records of Initialize, of the seal step and of the
// check of a delegated encryptor's AAD support: the caller's goroutine writes
// them when the lock is released and the state is final, in order and with their
// level and fields, and a log handler that panics changes neither the result nor
// the records after it.
func TestSetupRecords(t *testing.T) {
	ctx := context.Background()
	software := func(t *testing.T) SealingStrategy { return testStrategy(t) }
	none := func(*testing.T) SealingStrategy { return NewNoneStrategy() }
	honest := func(t *testing.T) SealingStrategy { return &hwStrategy{hwEnc: newHonestAADEncryptor(t)} }
	lying := func(t *testing.T) SealingStrategy { return &hwStrategy{hwEnc: newLyingAADEncryptor(t)} }

	initialize := func(b *Barrier, s SealingStrategy) error { return b.Initialize(ctx, s, Credentials{}) }
	unseal := func(b *Barrier, s SealingStrategy) error { return b.Unseal(ctx, s, Credentials{}) }
	sealStep := func(b *Barrier, _ SealingStrategy) error { return b.Seal() }

	initializeOnly := func(t *testing.T, b *Barrier, s SealingStrategy) {
		if err := b.Initialize(ctx, s, Credentials{}); err != nil {
			t.Fatalf("Initialize: %v", err)
		}
	}
	// sealedThenLying leaves b sealed and makes s return an encryptor that drops
	// the AAD from then on.
	sealedThenLying := func(t *testing.T, b *Barrier, s SealingStrategy) {
		initializeOnly(t, b, s)
		if err := b.Seal(); err != nil {
			t.Fatalf("Seal: %v", err)
		}
		s.(*hwStrategy).hwEnc = newLyingAADEncryptor(t)
	}

	// DefaultBarrierConfig leaves the algorithm unset; the record names the one in use.
	algorithm := AlgAES256GCM.String()
	probe := probeRecord((&AADBindingProbeError{Stage: "decrypt-wrong-aad", Err: ErrAADProbeNotBound}).Error())
	hardware := func(message string, binding ContextBinding) string {
		return wantRecord(slog.LevelInfo, message, "epoch", uint64(1), "context_binding", binding.String())
	}

	for _, c := range []struct {
		name       string
		strategy   func(t *testing.T) SealingStrategy
		requireAAD bool
		// prepare, when set, runs before call without the handler.
		prepare func(t *testing.T, b *Barrier, s SealingStrategy)
		call    func(b *Barrier, s SealingStrategy) error
		want    error
		state   barrierState
		// binding is what the handler reads.
		binding ContextBinding
		records []string
	}{
		{
			name: "initialize, software", strategy: software, call: initialize,
			state: barrierUnsealed, binding: ContextBindingBarrier,
			records: []string{wantRecord(slog.LevelInfo, "barrier initialized", "epoch", uint64(1), "algorithm", algorithm)},
		},
		{
			name: "initialize, delegated", strategy: honest, call: initialize,
			state: barrierUnsealed, binding: ContextBindingDelegated,
			records: []string{
				delegatedRecord("initialize", ContextBindingDelegated),
				hardware("barrier initialized (hardware mode)", ContextBindingDelegated),
			},
		},
		{
			name: "initialize, no encryption", strategy: none, call: initialize,
			state: barrierUnsealed, binding: ContextBindingPlaintext,
			records: []string{
				wantRecord(slog.LevelWarn, "quicraft/seal: barrier performs NO encryption; at-rest data is stored in plaintext",
					"phase", "initialize", "binding", "plaintext", "strategy", "none", "epoch", uint64(1)),
				hardware("barrier initialized (hardware mode)", ContextBindingPlaintext),
			},
		},
		{
			name: "seal, software", strategy: software, prepare: initializeOnly, call: sealStep,
			state: barrierSealed, binding: ContextBindingUnresolved,
			records: []string{wantRecord(slog.LevelInfo, "barrier sealed")},
		},
		{
			name: "seal, delegated", strategy: honest, prepare: initializeOnly, call: sealStep,
			state: barrierSealed, binding: ContextBindingUnresolved,
			records: []string{wantRecord(slog.LevelInfo, "barrier sealed")},
		},
		{
			name: "initialize, failed probe", strategy: lying, call: initialize,
			state: barrierUnsealed, binding: ContextBindingUnsupported,
			records: []string{
				probe,
				delegatedRecord("initialize", ContextBindingUnsupported),
				hardware("barrier initialized (hardware mode)", ContextBindingUnsupported),
			},
		},
		{
			name: "initialize, refused", strategy: lying, requireAAD: true, call: initialize,
			want: ErrContextAADUnsupported, state: barrierUninitialized, binding: ContextBindingUnresolved,
			records: []string{probe, refusalRecord(ContextBindingUnsupported)},
		},
		{
			name: "initialize, no encryption refused", strategy: none, requireAAD: true, call: initialize,
			want: ErrContextAADUnsupported, state: barrierUninitialized, binding: ContextBindingUnresolved,
			records: []string{refusalRecord(ContextBindingPlaintext)},
		},
		{
			name: "unseal, failed probe", strategy: honest, prepare: sealedThenLying, call: unseal,
			state: barrierUnsealed, binding: ContextBindingUnsupported,
			records: []string{
				probe,
				delegatedRecord("unseal", ContextBindingUnsupported),
				hardware("barrier unsealed (hardware mode)", ContextBindingUnsupported),
			},
		},
		{
			name: "unseal, refused", strategy: honest, requireAAD: true, prepare: sealedThenLying, call: unseal,
			want: ErrContextAADUnsupported, state: barrierSealed, binding: ContextBindingUnresolved,
			records: []string{probe, refusalRecord(ContextBindingUnsupported)},
		},
	} {
		for _, handler := range []string{"reads the barrier", "panics"} {
			t.Run(c.name+"/handler "+handler, func(t *testing.T) {
				s := c.strategy(t)
				t.Cleanup(func() { _ = s.Close() })
				cfg := DefaultBarrierConfig(1)
				cfg.RequireContextAAD = c.requireAAD
				b := MustNewBarrier(cfg)
				if c.prepare != nil {
					c.prepare(t, b, s)
				}

				h := &setupHandler{b: b, panics: handler == "panics"}
				atReturn := 0
				out := callWithHandlerAt(t, h, func() (uint64, error) { return 0, c.call(b, s) }, func() {
					h.mu.Lock()
					defer h.mu.Unlock()
					atReturn = len(h.records)
				})
				if atReturn != len(c.records) {
					t.Errorf("%d record(s) were written when the call returned, want %d", atReturn, len(c.records))
				}
				if out.panicked != nil || !errors.Is(out.err, c.want) {
					t.Fatalf("the call ended with %+v, want error %v", out, c.want)
				}
				if b.state != c.state {
					t.Errorf("the barrier is in state %v, want %v", b.state, c.state)
				}
				if !slices.Equal(h.records, c.records) {
					t.Errorf("the records are\n%s\nwant\n%s", strings.Join(h.records, "\n"), strings.Join(c.records, "\n"))
				}
				if h.elsewhere != 0 {
					t.Errorf("%d record(s) came from another goroutine than the caller's", h.elsewhere)
				}
				for i, got := range h.bindings {
					if got != c.binding {
						t.Errorf("the handler of record %d read the binding %v, want %v", i, got, c.binding)
					}
				}
			})
		}
	}
}

// groupedError is an error whose logged form is a group with a member that has a
// logged form of its own, one level down or, when nested, two and three.
type groupedError struct{ nested bool }

func (*groupedError) Error() string { return "the sealed text" }

func (e *groupedError) LogValue() slog.Value {
	cause := slog.Any("cause", &redactedError{})
	if !e.nested {
		return slog.GroupValue(slog.Int("code", 7), cause)
	}
	return slog.GroupValue(slog.Int("code", 7), slog.Group("inner", cause, slog.Group("again", cause)))
}

// TestLoggedCauseLeavesTheGroup pins that the text of a cause is made without a
// change to the group its LogValue method returned.
func TestLoggedCauseLeavesTheGroup(t *testing.T) {
	member := slog.Any("cause", &redactedError{})
	group := slog.GroupValue(member)
	cause := newLoggedCause(&formError{last: 1, form: func(*formError) slog.Value { return group }})
	if got := cause.Error(); got != "[cause=the text for logs]" {
		t.Fatalf("the resolved group is %q", got)
	}
	if kind := group.Group()[0].Value.Kind(); kind != slog.KindLogValuer {
		t.Fatalf("the member of the group is now of kind %v, want it unresolved", kind)
	}
}

// TestLoggedCauseWritesAsSlog pins that the text of a cause is the text slog
// gives its logged form for a value of every kind, and that a member whose form
// is an empty group is left out, as slog.GroupValue leaves it out.
func TestLoggedCauseWritesAsSlog(t *testing.T) {
	text := func(v slog.Value) string {
		return newLoggedCause(&formError{last: 1, form: func(*formError) slog.Value { return v }}).Error()
	}
	plain := []slog.Attr{
		slog.String("string", "two words"), slog.Int("int", -7), slog.Uint64("uint", 7), slog.Float64("float", 1e21),
		slog.Bool("bool", true), slog.Duration("duration", time.Second), slog.Time("time", time.Unix(7, 7).UTC()),
		slog.Any("nil", nil), slog.Any("slice", []any{1, "a", nil}), slog.Any("error", errors.New("text")),
		slog.Any("nil pointer", (*epochReadingError)(nil)), slog.Any("panics", &panickingError{"no text"}),
		slog.Group("group", slog.String("", "no key"), slog.Group("inner", slog.Int("a b", 1), slog.Int("c", 2)),
			slog.Any("panics twice", &panickingError{&panickingError{"no text"}})),
	}
	for _, a := range append(plain, slog.Attr{Key: "all", Value: slog.GroupValue(plain...)}) {
		if got, want := text(a.Value), a.Value.String(); got != want {
			t.Errorf("the text of %q alone is %q, want %q", a.Key, got, want)
		}
		if got, want := text(slog.GroupValue(a)), slog.GroupValue(a).String(); got != want {
			t.Errorf("the text of %q in a group is %q, want %q", a.Key, got, want)
		}
	}

	empty := func(key string) slog.Attr {
		return slog.Any(key, &formError{last: 1, form: func(*formError) slog.Value { return slog.GroupValue() }})
	}
	for _, c := range []struct {
		name  string
		group slog.Value
		want  string
	}{
		{"alone", slog.GroupValue(), "[]"},
		{"only member", slog.GroupValue(empty("a")), "[]"},
		{"first", slog.GroupValue(empty("a"), slog.Int("b", 1)), "[b=1]"},
		{"between", slog.GroupValue(slog.Int("a", 1), empty("b"), slog.Int("c", 2)), "[a=1 c=2]"},
		{"last, in a group", slog.GroupValue(slog.Int("a", 1), slog.Group("b", empty("c"), empty("d"))), "[a=1]"},
	} {
		if got := text(c.group); got != c.want {
			t.Errorf("%s: the text with an empty group is %q, want %q", c.name, got, c.want)
		}
	}
}

// TestProbeRecordAsksTheHandlerOnce pins that the record of a failed probe
// reaches a handler that admits only the first question for its level.
func TestProbeRecordAsksTheHandlerOnce(t *testing.T) {
	b := MustNewBarrier(DefaultBarrierConfig(1))
	h := &firstAskedHandler{level: slog.LevelError}
	out := callWithHandler(t, h, func() (uint64, error) {
		return 0, b.Initialize(context.Background(), &hwStrategy{hwEnc: newLyingAADEncryptor(t)}, Credentials{})
	})
	if out != (rotateOutcome{}) {
		t.Fatalf("Initialize ended with %+v, want a plain return", out)
	}
	h.wantOne(t, probeRecordMessage, "(*Barrier).contextBindingFor.func")
}

// TestSetupRecordsHoldTheProbeError pins how the record of a failed probe holds
// an error of the encryptor: it is formatted when the lock is released, the
// logged form of an error that has one stands for its text, and a text method
// that panics loses no record.
func TestSetupRecordsHoldTheProbeError(t *testing.T) {
	for _, c := range []struct {
		name  string
		cause func(b *Barrier) error
		want  string
	}{
		{"reads the barrier", func(b *Barrier) error { return &epochReadingError{b} }, "failed at epoch 1"},
		{"logged form", func(*Barrier) error { return &redactedError{} }, "the text for logs"},
		{"group", func(*Barrier) error { return &groupedError{} }, "[code=7 cause=the text for logs]"},
		{"nested group", func(*Barrier) error { return &groupedError{nested: true} }, "[code=7 inner=[cause=the text for logs again=[cause=the text for logs]]]"},
		{"panics", func(*Barrier) error { return &panickingError{"no text"} }, "%!v(PANIC=Error method: no text)"},
	} {
		t.Run(c.name, func(t *testing.T) {
			b := MustNewBarrier(DefaultBarrierConfig(1))
			enc := newFaultyAADEncryptor(context.Background(), t)
			enc.encryptErr = c.cause(b)
			h := &setupHandler{b: b}
			out := callWithHandler(t, h, func() (uint64, error) {
				return 0, b.Initialize(context.Background(), &hwStrategy{hwEnc: enc}, Credentials{})
			})
			if out != (rotateOutcome{}) {
				t.Fatalf("Initialize ended with %+v, want a plain return", out)
			}
			want := probeRecord((&AADBindingProbeError{Stage: "encrypt", Err: errors.New(c.want)}).Error())
			if len(h.records) != 3 || h.records[0] != want {
				t.Fatalf("the records are\n%s\nwant 3, the first being\n%s", strings.Join(h.records, "\n"), want)
			}
		})
	}
}

// notResolvedFurther stands in a record for a member that is not resolved.
const notResolvedFurther = "(logged form not resolved further)"

// logValueLimit is the number of LogValue calls along one path, and
// logValuesAfterCut the number of all calls after the first member that is not
// resolved. They are numbers here so that a change of a limit fails a test.
const (
	logValueLimit     = 100
	logValuesAfterCut = 1000
)

// formError is an error whose logged form is what form returns. It counts the
// calls and ends by itself at the call after the last one it allows, so that a
// test of a form without an end reports its failure.
type formError struct {
	form  func(e *formError) slog.Value
	last  int
	calls int
}

func (*formError) Error() string { return "the sealed text" }

func (e *formError) LogValue() slog.Value {
	e.calls++
	if e.calls > e.last {
		return slog.StringValue("the form was asked for too often")
	}
	return e.form(e)
}

// newValueError is an error whose logged form is a group of width members, each
// a new error of the same kind. All of them count in calls and end by themselves
// as a formError does.
type newValueError struct {
	id    int
	width int
	last  int
	calls *int
}

func (*newValueError) Error() string { return "the sealed text" }

func (e *newValueError) LogValue() slog.Value {
	*e.calls++
	if *e.calls > e.last {
		return slog.StringValue("the form was asked for too often")
	}
	members := make([]slog.Attr, e.width)
	for i := range members {
		members[i] = slog.Any("next", &newValueError{id: *e.calls, width: e.width, last: e.last, calls: e.calls})
	}
	return slog.GroupValue(members...)
}

// sliceError is an error of a type that cannot be compared. Its logged form
// holds the error itself. It counts and ends by itself as a formError does.
type sliceError []*int

func (sliceError) Error() string { return "the sealed text" }

func (e sliceError) LogValue() slog.Value {
	*e[0]++
	if *e[0] > 3*logValueLimit {
		return slog.StringValue("the form was asked for too often")
	}
	return slog.GroupValue(slog.Any("self", e))
}

// wrappedSliceError is an error of a type that can be compared, with a value
// that cannot. Its logged form holds the error itself.
type wrappedSliceError struct{ inner any }

func (wrappedSliceError) Error() string { return "the sealed text" }

func (e wrappedSliceError) LogValue() slog.Value {
	calls := e.inner.([]*int)[0]
	*calls++
	if *calls > 3*logValueLimit {
		return slog.StringValue("the form was asked for too often")
	}
	return slog.GroupValue(slog.Any("self", e))
}

// zeroError is an error whose two zeros are equal and have different logged
// forms: that of the positive one is the negative one.
type zeroError float64

func (zeroError) Error() string { return "the sealed text" }

func (e zeroError) LogValue() slog.Value {
	if math.Signbit(float64(e)) {
		return slog.StringValue("the last text")
	}
	return slog.AnyValue(zeroError(math.Copysign(0, -1)))
}

// sizelessError is an error of a type without a size: pointers to two of them may
// be equal. The logged form is another one until sizelessForms is used up.
type sizelessError struct{}

var sizelessForms int

func (*sizelessError) Error() string { return "the sealed text" }

func (*sizelessError) LogValue() slog.Value {
	if sizelessForms == 0 {
		return slog.StringValue("the last text")
	}
	sizelessForms--
	return slog.AnyValue(&sizelessError{})
}

// channelError is an error whose logged form holds the error itself.
type channelError chan int

func (channelError) Error() string { return "the sealed text" }

func (e channelError) LogValue() slog.Value { return slog.GroupValue(slog.Any("self", e)) }

// shorten keeps the message of a failed test readable.
func shorten(text string) string {
	if len(text) <= 400 {
		return text
	}
	return text[:200] + " ... " + text[len(text)-200:]
}

// initializeWithCause initializes b with h as the log handler. The probe of the
// encryptor fails with cause.
func initializeWithCause(t *testing.T, b *Barrier, cause error, h slog.Handler) {
	t.Helper()
	enc := newFaultyAADEncryptor(context.Background(), t)
	enc.encryptErr = cause
	out := callWithHandler(t, h, func() (uint64, error) {
		return 0, b.Initialize(context.Background(), &hwStrategy{hwEnc: enc}, Credentials{})
	})
	if out != (rotateOutcome{}) {
		t.Fatalf("Initialize ended with %+v, want a plain return", out)
	}
}

// probeRecords returns the records of an Initialize whose probe fails with
// cause.
func probeRecords(t *testing.T, cause error) []string {
	t.Helper()
	b := MustNewBarrier(DefaultBarrierConfig(1))
	h := &setupHandler{b: b}
	initializeWithCause(t, b, cause, h)
	return h.records
}

// TestProbeRecordOfAFormWithoutEnd pins that the record of a probe error whose
// logged form leads back to itself is written once and holds a fixed text in
// place of the member that does.
func TestProbeRecordOfAFormWithoutEnd(t *testing.T) {
	self := &formError{last: 3 * logValueLimit, form: func(e *formError) slog.Value {
		return slog.GroupValue(slog.Int("code", 7), slog.Any("self", e))
	}}
	direct := &formError{last: 3 * logValueLimit, form: func(e *formError) slog.Value { return slog.AnyValue(e) }}
	second := &formError{last: 3 * logValueLimit}
	first := &formError{last: 3 * logValueLimit, form: func(*formError) slog.Value {
		return slog.GroupValue(slog.Any("second", second))
	}}
	second.form = func(*formError) slog.Value { return slog.GroupValue(slog.Any("first", first), slog.Int("code", 7)) }

	for _, c := range []struct {
		name  string
		cause error
		want  string
	}{
		{"member", self, "[code=7 self=" + notResolvedFurther + "]"},
		{"itself", direct, notResolvedFurther},
		{"channel", make(channelError), "[self=" + notResolvedFurther + "]"},
		{"through another error", first, "[second=[first=" + notResolvedFurther + " code=7]]"},
	} {
		t.Run(c.name, func(t *testing.T) {
			wantProbeText(t, c.cause, c.want)
		})
	}
}

// ownProcess is the environment variable that marks a process inOwnProcess
// starts.
const ownProcess = "QUICRAFT_SEAL_TEST_OWN_PROCESS"

// inOwnProcess runs the calling test in a process of its own with a small limit
// on the stack, and fails it when that process fails. It returns true in that
// process, where the test makes its check. A check that uses up the stack ends
// its process, which no test can recover from.
func inOwnProcess(t *testing.T) bool {
	t.Helper()
	if os.Getenv(ownProcess) != "" {
		debug.SetMaxStack(16 << 20)
		return true
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("Executable: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.v", "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), ownProcess+"=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("the process ended with %v:\n%s", err, shorten(string(out)))
	}
	if !strings.Contains(string(out), "--- PASS: "+t.Name()) {
		t.Fatalf("the process did not run the test:\n%s", shorten(string(out)))
	}
	return false
}

// TestProbeRecordOfAGroupInItself pins the record of a probe error whose logged
// form is a group that is a member of itself. The group has no method that counts
// and ends by itself, so the check runs in a process of its own.
func TestProbeRecordOfAGroupInItself(t *testing.T) {
	if !inOwnProcess(t) {
		return
	}
	// GroupValue keeps the array of its members, so this group holds itself.
	group := make([]slog.Attr, 2)
	group[1] = slog.Int("code", 7)
	group[0] = slog.Attr{Key: "group", Value: slog.GroupValue(group...)}
	wantProbeText(t, &formError{last: 1, form: func(*formError) slog.Value { return slog.GroupValue(group...) }},
		"[group="+notResolvedFurther+" code=7]")
}

// TestProbeRecordOfVeryDeepGroups pins that the record of a probe error whose
// logged form is a plain group nested very deep is written once, with the
// innermost member, and needs no stack for the depth.
func TestProbeRecordOfVeryDeepGroups(t *testing.T) {
	if !inOwnProcess(t) {
		return
	}
	const depth = 200_000
	wantProbeText(t, &formError{last: 1, form: func(*formError) slog.Value { return nestedGroups(depth) }},
		strings.Repeat("[in=", depth)+"the text for logs"+strings.Repeat("]", depth))
}

// nestedGroups returns a redactedError inside depth groups.
func nestedGroups(depth int) slog.Value {
	v := slog.AnyValue(&redactedError{})
	for range depth {
		v = slog.GroupValue(slog.Attr{Key: "in", Value: v})
	}
	return v
}

// wantProbeText checks that an Initialize whose probe fails with cause writes its
// three records, the first with text as the logged form of cause.
func wantProbeText(t *testing.T, cause error, text string) {
	t.Helper()
	records := probeRecords(t, cause)
	want := probeRecord((&AADBindingProbeError{Stage: "encrypt", Err: errors.New(text)}).Error())
	if len(records) != 3 || records[0] != want {
		t.Fatalf("%d records, want 3; the first is\n%s\nwant\n%s", len(records), shorten(records[0]), shorten(want))
	}
}

// TestProbeRecordLimitsLogValueCalls pins that a path of LogValue calls ends
// after logValueLimit calls when no value on it can be recognised, and that the
// comparison of values that cannot be compared does not panic.
func TestProbeRecordLimitsLogValueCalls(t *testing.T) {
	for _, c := range []struct {
		name  string
		cause func(calls *int) error
	}{
		{"new value each time", func(calls *int) error { return &newValueError{width: 1, last: 3 * logValueLimit, calls: calls} }},
		{"type without comparison", func(calls *int) error { return sliceError{calls} }},
		{"value without comparison", func(calls *int) error { return wrappedSliceError{[]*int{calls}} }},
	} {
		t.Run(c.name, func(t *testing.T) {
			calls := 0
			records := probeRecords(t, c.cause(&calls))
			if len(records) != 3 || strings.Count(records[0], notResolvedFurther) != 1 {
				t.Errorf("%d records, want 3, the first with %q once:\n%s", len(records), notResolvedFurther, shorten(records[0]))
			}
			if calls != logValueLimit {
				t.Errorf("LogValue ran %d times, want %d", calls, logValueLimit)
			}
		})
	}
}

// TestProbeRecordEndsForABranchingForm pins that a logged form whose every group
// holds two new errors ends after the calls of the first path and those allowed
// after it, that the last member of the outermost group is not resolved then, and
// that a member beside one without an end is still resolved.
func TestProbeRecordEndsForABranchingForm(t *testing.T) {
	const want = logValueLimit + logValuesAfterCut
	calls := 0
	records := probeRecords(t, &newValueError{width: 2, last: 2 * want, calls: &calls})
	if len(records) != 3 || !strings.Contains(records[0], "] next="+notResolvedFurther+`]" consequence=`) {
		t.Errorf("%d records, want 3, the first with %q as the last member of the outermost group:\n%s",
			len(records), notResolvedFurther, shorten(records[0]))
	}
	if calls != want {
		t.Errorf("LogValue ran %d times, want %d", calls, want)
	}

	calls = 0
	beside := &formError{last: 1, form: func(*formError) slog.Value {
		return slog.GroupValue(
			slog.Any("endless", &newValueError{width: 1, last: 3 * logValueLimit, calls: &calls}),
			slog.Any("cause", &redactedError{}))
	}}
	records = probeRecords(t, beside)
	if !strings.Contains(records[0], notResolvedFurther) || !strings.Contains(records[0], "cause=the text for logs]") {
		t.Errorf("the record does not hold both members:\n%s", shorten(records[0]))
	}
}

// TestProbeRecordKeepsAFiniteForm pins that every member of a finite logged form
// is resolved: the same error twice side by side, more members than the LogValue
// calls allowed after one that is not resolved, and the innermost member of more
// nested groups than the limit on LogValue calls.
func TestProbeRecordKeepsAFiniteForm(t *testing.T) {
	shared := &formError{last: 2, form: func(*formError) slog.Value {
		return slog.GroupValue(slog.Any("cause", &redactedError{}))
	}}
	twice := &formError{last: 1, form: func(*formError) slog.Value {
		return slog.GroupValue(slog.Any("a", shared), slog.Any("b", shared))
	}}
	const members = 2 * logValuesAfterCut
	wide := &formError{last: 1, form: func(*formError) slog.Value {
		group := make([]slog.Attr, members)
		for i := range group {
			group[i] = slog.Any("m", &redactedError{})
		}
		return slog.GroupValue(group...)
	}}
	const depth = 3 * logValueLimit
	deep := &formError{last: 1, form: func(*formError) slog.Value { return nestedGroups(depth) }}
	for _, c := range []struct {
		name  string
		cause error
		want  string
	}{
		{"side by side", twice, "[a=[cause=the text for logs] b=[cause=the text for logs]]"},
		{"many members", wide, "[" + strings.Repeat("m=the text for logs ", members-1) + "m=the text for logs]"},
		{"deep groups", deep, strings.Repeat("[in=", depth) + "the text for logs" + strings.Repeat("]", depth)},
	} {
		t.Run(c.name, func(t *testing.T) {
			wantProbeText(t, c.cause, c.want)
		})
	}
}

// TestProbeRecordFollowsEqualValues pins that a value is not taken for another
// one that is equal to it: a finite chain of such values ends with the text of the
// last one.
func TestProbeRecordFollowsEqualValues(t *testing.T) {
	sizelessForms = 1
	for _, c := range []struct {
		name  string
		cause error
	}{
		{"equal numbers", zeroError(0)},
		{"pointers to values without a size", &sizelessError{}},
	} {
		t.Run(c.name, func(t *testing.T) { wantProbeText(t, c.cause, "the last text") })
	}
}

// TestProbeRecordKeepsTheMembersBesideAPanic pins that a LogValue method that
// panics is named in place of its own member only.
func TestProbeRecordKeepsTheMembersBesideAPanic(t *testing.T) {
	panics := &formError{last: 1, form: func(*formError) slog.Value { panic("no form") }}
	records := probeRecords(t, &formError{last: 1, form: func(*formError) slog.Value {
		return slog.GroupValue(slog.Any("bad", panics), slog.Any("cause", &redactedError{}))
	}})
	if len(records) != 3 || !strings.Contains(records[0], "[bad=LogValue panicked") || !strings.Contains(records[0], " cause=the text for logs]") {
		t.Fatalf("%d records, want 3, the first with both members:\n%s", len(records), records[0])
	}
}

// TestReplaceAttrRecognisesTheProbeError pins that the log handler gets the
// error of a failed probe with its type and finds the encryptor's error in it by
// type, also when that one has a logged form of its own. No method of the
// encryptor's error runs when the handler replaces the attribute.
func TestReplaceAttrRecognisesTheProbeError(t *testing.T) {
	plain, logged := &typedError{}, &loggedTypedError{}
	for _, c := range []struct {
		name  string
		cause error
		// found reports whether err holds cause, looked up by type.
		found func(err error) bool
		calls *int
	}{
		{"plain", plain, func(err error) bool {
			var e *typedError
			return errors.As(err, &e) && e == plain
		}, &plain.calls},
		{"logged form", logged, func(err error) bool {
			var e *loggedTypedError
			return errors.As(err, &e) && e == logged
		}, &logged.calls},
	} {
		t.Run(c.name, func(t *testing.T) {
			b := MustNewBarrier(DefaultBarrierConfig(1))
			enc := newFaultyAADEncryptor(context.Background(), t)
			enc.encryptErr = c.cause
			var logs bytes.Buffer
			h := slog.NewTextHandler(&logs, &slog.HandlerOptions{ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
				if err, ok := a.Value.Any().(*AADBindingProbeError); ok && err.Stage == "encrypt" && c.found(err) {
					a.Value = slog.StringValue("recognised")
				}
				return a
			}})
			out := callWithHandler(t, h, func() (uint64, error) {
				return 0, b.Initialize(context.Background(), &hwStrategy{hwEnc: enc}, Credentials{})
			})
			if out != (rotateOutcome{}) {
				t.Fatalf("Initialize ended with %+v, want a plain return", out)
			}
			if line := recordWith(t, logs.String(), "does not authenticate the AAD"); !strings.Contains(line, " error=recognised") {
				t.Fatalf("record %q does not hold the replaced error", line)
			}
			if *c.calls != 0 {
				t.Fatalf("a method of the encryptor's error ran %d time(s), want none", *c.calls)
			}
		})
	}
}

// probeLines returns the lines of the record of a failed probe in two outputs
// that one log handler writes, for an Initialize whose probe fails with cause.
func probeLines(t *testing.T, cause error) [2]string {
	t.Helper()
	var logs [2]bytes.Buffer
	h := slog.NewMultiHandler(slog.NewTextHandler(&logs[0], nil), slog.NewTextHandler(&logs[1], nil))
	initializeWithCause(t, MustNewBarrier(DefaultBarrierConfig(1)), cause, h)
	return [2]string{recordWith(t, logs[0].String(), probeRecordMessage), recordWith(t, logs[1].String(), probeRecordMessage)}
}

// TestProbeRecordMakesTheTextOnce pins that a probe record that goes to two
// outputs asks for the logged form of the cause once, and that both hold the
// same text, also when a method of the cause panics.
func TestProbeRecordMakesTheTextOnce(t *testing.T) {
	for _, c := range []struct {
		name string
		form slog.Value
		want string
	}{
		{"text", slog.StringValue("the text for logs"), "the text for logs"},
		{"text method that panics", slog.AnyValue(&panickingError{"no text"}), "%!v(PANIC=Error method: no text)"},
		{"panic whose value panics", slog.AnyValue(&panickingError{&panickingError{"no text"}}), "%!v(PANIC=Error method: no text)"},
	} {
		t.Run(c.name, func(t *testing.T) {
			cause := &formError{last: 1, form: func(*formError) slog.Value { return c.form }}
			lines := probeLines(t, cause)
			if !strings.Contains(lines[0], "failed at encrypt: "+c.want+`"`) {
				t.Errorf("the first output does not hold %q:\n%s", c.want, lines[0])
			}
			if _, first, _ := strings.Cut(lines[0], " error="); !strings.HasSuffix(lines[1], " error="+first) {
				t.Errorf("the second output differs from the first:\n%s\n%s", lines[1], lines[0])
			}
			if cause.calls != 1 {
				t.Errorf("LogValue ran %d times, want once", cause.calls)
			}
		})
	}
}

// changingError is an error without a logged form whose text is another one at
// each call.
type changingError struct{ calls int }

func (e *changingError) Error() string {
	e.calls++
	return "text " + strconv.Itoa(e.calls)
}

// TestProbeRecordMakesThePlainTextOnce pins that the text of a cause without a
// logged form is made once for a probe record that goes to two outputs, that the
// error of the record still leads to the cause, and that no text is made for a
// handler that discards the record.
func TestProbeRecordMakesThePlainTextOnce(t *testing.T) {
	cause := &changingError{}
	lines := probeLines(t, cause)
	for i, line := range lines {
		if !strings.Contains(line, `failed at encrypt: text 1"`) {
			t.Errorf("output %d does not hold the first text:\n%s", i, line)
		}
	}
	if cause.calls != 1 {
		t.Errorf("Error ran %d times for two outputs, want once", cause.calls)
	}

	err := loggedProbeError(&AADBindingProbeError{Stage: "encrypt", Err: cause})
	var found *changingError
	if !errors.Is(err, cause) || !errors.As(err, &found) || found != cause {
		t.Errorf("the logged error does not lead to its cause: %#v", err)
	}

	discarded := &changingError{}
	initializeWithCause(t, MustNewBarrier(DefaultBarrierConfig(1)), discarded, slog.DiscardHandler)
	if discarded.calls != 0 {
		t.Errorf("Error ran %d times for a discarded record, want none", discarded.calls)
	}
}

// TestProbeErrorIsFormattedOnceByTwoGoroutines pins that two goroutines that
// format the error of one probe record get the same text from one LogValue call.
func TestProbeErrorIsFormattedOnceByTwoGoroutines(t *testing.T) {
	cause := &formError{last: 1, form: func(*formError) slog.Value { return slog.StringValue("the text for logs") }}
	err := loggedProbeError(&AADBindingProbeError{Stage: "encrypt", Err: cause})
	var texts [2]string
	var wg sync.WaitGroup
	for i := range texts {
		wg.Go(func() { texts[i] = err.Error() })
	}
	wg.Wait()
	want := (&AADBindingProbeError{Stage: "encrypt", Err: errors.New("the text for logs")}).Error()
	if texts != [2]string{want, want} || cause.calls != 1 {
		t.Fatalf("the texts are %q after %d LogValue call(s), want %q twice after one", texts, cause.calls, want)
	}
}

// TestDiscardedProbeErrorIsNotFormatted pins that no method of the encryptor's
// error runs when a ReplaceAttr discards the error of the probe record.
func TestDiscardedProbeErrorIsNotFormatted(t *testing.T) {
	cause := &loggedTypedError{}
	var logs bytes.Buffer
	initializeWithCause(t, MustNewBarrier(DefaultBarrierConfig(1)), cause, slog.NewTextHandler(&logs, &slog.HandlerOptions{ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
		if a.Key == "error" {
			return slog.Attr{}
		}
		return a
	}}))
	if line := recordWith(t, logs.String(), probeRecordMessage); strings.Contains(line, " error=") {
		t.Errorf("record %q holds the discarded error", line)
	}
	if cause.calls != 0 {
		t.Errorf("a method of the discarded error ran %d time(s), want none", cause.calls)
	}
}
