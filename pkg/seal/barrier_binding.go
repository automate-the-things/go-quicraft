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
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"sync"

	"github.com/jeremyhahn/go-enclave"
)

// ContextBinding reports how a barrier treats the OPTIONAL caller-supplied
// context that the *Context methods fold into the AEAD AAD (a snapshot frame's
// shard/replica/index/ordinal, a WAL record's shard/segment/ordinal).
//
// It exists because "the barrier cannot bind a context" is not one condition but
// several with different meanings, and IsHardwareMode cannot tell them apart: the
// no-encryption strategy also installs a barrier encryptor, so IsHardwareMode is
// true for it even though nothing is encrypted. A caller or operator seeing only
// "no positional binding" cannot otherwise distinguish "there is nothing to bind
// because nothing is encrypted" from "the encryptor that IS protecting this data
// cannot authenticate where the data belongs" from "the encryptor does not exist
// yet, so the question has no answer".
type ContextBinding uint8

const (
	// ContextBindingUnresolved means the barrier is not unsealed, so the
	// capability does not exist yet: no encryptor is installed and nothing has
	// chosen a strategy. It is NOT an answer of "no" — it is the absence of an
	// answer, and it is the zero value so that an unset ContextBinding can
	// never be mistaken for a barrier that binds.
	//
	// A barrier legitimately spends time here: a node may start sealed and be
	// unsealed later (the Vault-style start-then-unseal flow), so every
	// consumer that caches the capability MUST treat this state as "ask again
	// after Unseal" rather than latching it. Binds() is false for it, which
	// keeps the fail-safe direction for callers that only ask the predicate,
	// but a consumer whose own correctness depends on the answer being STABLE
	// (see Barrier.ContextBinding) must distinguish it explicitly.
	ContextBindingUnresolved ContextBinding = iota

	// ContextBindingBarrier means the barrier encrypts with its own epoch AEAD
	// and folds the caller's context into the AAD itself. This is the software
	// path.
	ContextBindingBarrier

	// ContextBindingDelegated means a delegated (hardware/KMS) encryptor owns
	// the sealing, implements AADSymmetricEncrypter AND passed the setup probe
	// (see verifyAADBinding), so the caller's context
	// is authenticated end to end by that encryptor.
	ContextBindingDelegated

	// ContextBindingUnsupported means a delegated encryptor owns the sealing but
	// implements only SymmetricEncrypter, which carries no AAD, or implements
	// AADSymmetricEncrypter and failed the setup probe. The data IS
	// encrypted, but nothing binds a frame to its position: same-epoch frames
	// can be reordered or spliced undetected by an at-rest attacker with write
	// access. The *Context methods refuse a non-empty context with
	// ErrHardwareMode rather than silently dropping it.
	ContextBindingUnsupported

	// ContextBindingPlaintext means StrategyNone is in force: nothing is
	// encrypted, so there is no AEAD, no tag, and no position to authenticate.
	// The absence of a binding is inherent to the mode, not a limitation of an
	// encryptor that is otherwise protecting the data.
	ContextBindingPlaintext
)

// String returns the binding's name for logs and operator-facing messages.
func (c ContextBinding) String() string {
	switch c {
	case ContextBindingUnresolved:
		return "unresolved"
	case ContextBindingBarrier:
		return "barrier"
	case ContextBindingDelegated:
		return "delegated"
	case ContextBindingUnsupported:
		return "unsupported"
	case ContextBindingPlaintext:
		return "plaintext"
	default:
		return "unknown"
	}
}

// Binds reports whether a caller-supplied context is actually authenticated
// under this binding. It is false for ContextBindingUnresolved: a capability
// that does not exist yet cannot be relied on to authenticate anything.
func (c ContextBinding) Binds() bool {
	return c == ContextBindingBarrier || c == ContextBindingDelegated
}

// Resolved reports whether this binding is an ANSWER rather than the absence of
// one. It is false only for ContextBindingUnresolved.
//
// Callers that CACHE the capability must gate on Resolved before caching:
// !Binds() collapses "the barrier cannot bind" and "the barrier cannot say yet"
// into one bit, and caching the latter as the former is exactly how a
// deployment ends up permanently writing unbound records against a barrier that
// would have bound them.
func (c ContextBinding) Resolved() bool {
	return c != ContextBindingUnresolved
}

// contextBindingFor classifies the barrier's context capability from the
// encryptor a strategy just produced. enc is nil for the software path.
// plaintext reports that the strategy in force is StrategyNone, whose encryptor
// is an identity pass-through rather than a real cipher.
//
// A delegated encryptor that implements AADSymmetricEncrypter is not taken at
// its word: the Go method set is a CLAIM, and the implementations live in other
// repositories (go-xkms), where the interface's own "do not implement this if
// you drop the aad" warning is the only thing standing between a typo and a
// deployment that believes it has splice protection it does not have.
// verifyAADBinding turns the claim into a measurement — see there for what is
// proved and what it costs.
//
// It never returns ContextBindingUnresolved: it is called from Initialize and
// Unseal with the encryptor in hand, at which point the capability is known by
// construction. Whether the barrier has REACHED that point is state, not
// encryptor shape, and is decided by Barrier.ContextBinding.
//
// The caller must hold b.mu (write lock): a failed probe is logged through
// recordLocked.
func (b *Barrier) contextBindingFor(enc SymmetricEncrypter, plaintext bool) ContextBinding {
	if enc == nil {
		return ContextBindingBarrier
	}
	if plaintext {
		return ContextBindingPlaintext
	}
	aadEnc, ok := enc.(AADSymmetricEncrypter)
	if !ok {
		return ContextBindingUnsupported
	}
	if err := verifyAADBinding(aadEnc, b.randReader); err != nil {
		b.recordValueLocked(slog.LevelError, loggedProbeError(err), func(log logFunc, logged any) {
			log("quicraft/seal: delegated encryptor declares seal.AADSymmetricEncrypter but does not "+
				"authenticate the AAD; treating it as incapable of positional binding",
				"error", logged,
				"consequence", "caller context is refused with ErrHardwareMode instead of being silently dropped; "+
					"RequireContextAAD will refuse this barrier",
			)
		})
		return ContextBindingUnsupported
	}
	return ContextBindingDelegated
}

// loggedProbeError returns what a log record holds for err, the result of
// verifyAADBinding: err itself, or, when its cause has a logged form of its own
// (slog.LogValuer), the same *AADBindingProbeError with the cause in a
// loggedCause. It calls no method of the cause.
func loggedProbeError(err error) error {
	if e, ok := err.(*AADBindingProbeError); ok && e != nil {
		if _, ok := e.Err.(slog.LogValuer); ok {
			return &AADBindingProbeError{Stage: e.Stage, Err: newLoggedCause(e.Err)}
		}
	}
	return err
}

// loggedCause is a cause inside an error that a log record holds. slog resolves
// the LogValue method of the outermost value only, so the text of a loggedCause
// is that form of err, with the members of a group resolved too. It unwraps to
// err, so errors.As finds err by its type. One log record holds a loggedCause, and
// every output of the record gets the same text.
type loggedCause struct {
	err error
	// text makes the text at its first call and keeps it. A panic is kept too:
	// every call panics with the same value.
	text func() string
}

// newLoggedCause returns a loggedCause of err without a call to err.
func newLoggedCause(err error) *loggedCause {
	return &loggedCause{err: err, text: sync.OnceValue(func() string {
		return loggedText(slog.AnyValue(err))
	})}
}

// Error returns the logged form of the cause.
func (e *loggedCause) Error() string {
	return e.text()
}

// maxLogValues is how many LogValue methods loggedText calls along one path into
// a value, as many as slog calls for one value.
const maxLogValues = 100

// maxLogValuesAfterCut is how many LogValue methods loggedText calls in all after
// the first member it did not resolve further. Without it a form whose groups
// branch would have too many paths to follow each to its limit.
const maxLogValuesAfterCut = 1000

// unresolvedText stands for a member that loggedText does not resolve further.
const unresolvedText = "(logged form not resolved further)"

// loggedText returns the text of v as slog.Value.String writes it, with v and,
// when that is a group, its members resolved as the handlers of slog do. Groups
// may be nested to any depth: the open groups are on a stack of their own, not on
// that of the goroutine. unresolvedText stands in place of a member that leads
// back to a value or group it is part of (see enter), that more than maxLogValues
// LogValue calls lead to, or that is left when maxLogValuesAfterCut is used up.
func loggedText(v slog.Value) string {
	w := formWriter{path: make(map[any]struct{}), left: maxLogValuesAfterCut}
	v, calls := w.resolve(v, 0)
	if v.Kind() != slog.KindGroup {
		return v.String()
	}
	w.open(openGroup{members: v.Group(), calls: calls})
	for len(w.groups) > 0 {
		group := &w.groups[len(w.groups)-1]
		if len(group.members) == 0 {
			w.closeGroup()
			continue
		}
		member := group.members[0]
		group.members = group.members[1:]
		start, entered := len(w.text), len(w.entered)
		if group.written > 0 {
			w.text = append(w.text, ' ')
		}
		group.written++

		v, calls := w.resolve(member.Value, group.calls)
		if v.Kind() == slog.KindGroup {
			w.text = append(append(w.text, member.Key...), '=')
			w.open(openGroup{members: v.Group(), calls: calls, start: start, entered: entered})
			continue
		}
		w.text = fmt.Append(w.text, slog.Attr{Key: member.Key, Value: v})
		w.leave(entered)
	}
	return string(w.text)
}

// formWriter is the state of one loggedText call.
type formWriter struct {
	text []byte
	// groups holds the groups that are being written, the innermost last.
	groups []openGroup
	// path holds the identity of each value and group that is being resolved,
	// and entered the same in the order they were met.
	path    map[any]struct{}
	entered []any
	// cut is set once a member was not resolved further; left is how many
	// LogValue calls may follow.
	cut  bool
	left int
}

// openGroup is a group that is being written.
type openGroup struct {
	members []slog.Attr // those still to write
	written int         // how many members the text holds
	calls   int         // how many LogValue calls led to the group
	// start and entered are the lengths of the text and of the path before the
	// member that is this group.
	start, entered int
}

// open starts the text of group.
func (w *formWriter) open(group openGroup) {
	w.groups = append(w.groups, group)
	w.text = append(w.text, '[')
}

// closeGroup ends the text of the innermost group. A member that is an empty
// group is left out of the group around it, as slog.GroupValue does.
func (w *formWriter) closeGroup() {
	outer := len(w.groups) - 1
	group := w.groups[outer]
	w.groups = w.groups[:outer]
	w.leave(group.entered)
	if group.written == 0 && outer > 0 {
		w.text = w.text[:group.start]
		w.groups[outer-1].written--
		return
	}
	w.text = append(w.text, ']')
}

// resolve calls the LogValue method of v, which calls LogValue calls led to, and
// that of each result that has one. It returns the last result and the number of
// calls that led to it. Each value it met is on the path then.
func (w *formWriter) resolve(v slog.Value, calls int) (slog.Value, int) {
	for v.Kind() == slog.KindLogValuer {
		if !w.enter(v.Any()) || calls == maxLogValues || w.cut && w.left == 0 {
			return w.unresolved(), calls
		}
		if w.cut {
			w.left--
		}
		v = callLogValue(v.LogValuer())
		calls++
	}
	if v.Kind() == slog.KindGroup {
		if group := v.Group(); len(group) > 0 && !w.enter(groupIdentity{first: &group[0], size: len(group)}) {
			return w.unresolved(), calls
		}
	}
	return v, calls
}

// groupIdentity identifies a group by the array that holds its members. Two
// groups of one array with the same length have the same members.
type groupIdentity struct {
	first *slog.Attr
	size  int
}

// enter puts identity on the path. It reports false when it is there already. Only
// a pointer, a channel and a groupIdentity tell one value from every other one. Two
// values of another type may be equal and differ in their logged form, as 0.0 and
// -0.0 do, and so may pointers to two variables of a type without a size. These
// have the limit on calls only.
func (w *formWriter) enter(identity any) bool {
	if _, ok := identity.(groupIdentity); !ok {
		switch t := reflect.TypeOf(identity); t.Kind() {
		case reflect.Chan:
		case reflect.Pointer:
			if t.Elem().Size() == 0 {
				return true
			}
		default:
			return true
		}
	}
	if _, ok := w.path[identity]; ok {
		return false
	}
	w.path[identity] = struct{}{}
	w.entered = append(w.entered, identity)
	return true
}

// leave takes what was entered after the first kept identities off the path.
func (w *formWriter) leave(kept int) {
	for _, identity := range w.entered[kept:] {
		delete(w.path, identity)
	}
	w.entered = w.entered[:kept]
}

// unresolved returns what stands for a member that is not resolved further.
func (w *formWriter) unresolved() slog.Value {
	w.cut = true
	return slog.StringValue(unresolvedText)
}

// callLogValue calls the LogValue method of v once. A panic of the method gives
// the error that slog makes of it.
func callLogValue(v slog.LogValuer) slog.Value {
	result := slog.AnyValue(singleLogValue{v}).Resolve()
	if single, ok := result.Any().(singleResult); ok {
		return single.value
	}
	return result
}

// singleLogValue is a slog.LogValuer that hides the result of another one in a
// singleResult, so that slog does not resolve it further.
type singleLogValue struct{ of slog.LogValuer }

// LogValue returns the result of the other LogValue method in a singleResult.
func (s singleLogValue) LogValue() slog.Value {
	return slog.AnyValue(singleResult{s.of.LogValue()})
}

// singleResult holds the result of one LogValue call.
type singleResult struct{ value slog.Value }

// Unwrap returns the cause.
func (e *loggedCause) Unwrap() error {
	return e.err
}

// aadProbeSize is the byte length of the plaintext and of each AAD value used
// by verifyAADBinding. 32 bytes is a full AES/ChaCha key's worth of entropy —
// far more than the probe needs, and small enough that the round trip is
// negligible even against a network KMS.
const aadProbeSize = 32

// verifyAADBinding measures, once per barrier setup, whether a delegated
// encryptor ACTUALLY authenticates the AAD it accepts.
//
// The test is the definition of the property: seal a probe under aadA, require
// that it opens under aadA and returns the same bytes, and require that it
// FAILS under a different aadB. An encryptor that accepts the aad argument and
// drops it passes the first two and fails the third — which is precisely the
// case AADSymmetricEncrypter's doc comment asks implementers not to create,
// and which nothing else can detect. A structural type assertion cannot
// distinguish the two, because both have identical method sets.
//
// Both AAD values are random, so an encryptor cannot special-case a known probe
// without also breaking real traffic, and aadB is an independent draw rather
// than a mutation of aadA so a length- or prefix-sensitive implementation
// cannot accidentally pass.
//
// Cost: one encrypt and two decrypts against the delegated encryptor, at
// Initialize/Unseal only — never on the data path. That is worth paying at
// setup: the alternative is discovering the missing binding from the ciphertext
// after it is at rest, at which point nothing can retroactively bind it.
func verifyAADBinding(enc AADSymmetricEncrypter, rand io.Reader) error {
	probe := make([]byte, aadProbeSize)
	aadA := make([]byte, aadProbeSize)
	aadB := make([]byte, aadProbeSize)
	defer enclave.Wipe(probe)
	if _, err := io.ReadFull(rand, probe); err != nil {
		return &AADBindingProbeError{Stage: "probe-entropy", Err: err}
	}
	if _, err := io.ReadFull(rand, aadA); err != nil {
		return &AADBindingProbeError{Stage: "probe-entropy", Err: err}
	}
	if _, err := io.ReadFull(rand, aadB); err != nil {
		return &AADBindingProbeError{Stage: "probe-entropy", Err: err}
	}

	ct, err := enc.EncryptWithAAD(probe, aadA)
	if err != nil {
		return &AADBindingProbeError{Stage: "encrypt", Err: err}
	}

	got, err := enc.DecryptWithAAD(ct, aadA)
	if err != nil {
		return &AADBindingProbeError{Stage: "decrypt-matching-aad", Err: err}
	}
	if !bytes.Equal(got, probe) {
		return &AADBindingProbeError{Stage: "decrypt-matching-aad", Err: ErrAADProbeRoundTrip}
	}

	if _, err := enc.DecryptWithAAD(ct, aadB); err == nil {
		return &AADBindingProbeError{Stage: "decrypt-wrong-aad", Err: ErrAADProbeNotBound}
	}
	return nil
}

// ContextBinding reports how this barrier treats a caller-supplied context.
//
// The answer is a property of the INSTALLED ENCRYPTOR, and the encryptor is
// installed by Initialize or Unseal. Before that — uninitialized, or sealed,
// including after a seal/unseal cycle that is between the two — there is no
// encryptor and therefore no capability, and this returns
// ContextBindingUnresolved. It is NOT ContextBindingBarrier: reporting the
// software capability for a barrier that has not yet chosen a strategy claims a
// binding no encryptor has promised, and a consumer that cached it would keep
// calling the *Context methods against a delegated encryptor that fails every
// one of them with ErrHardwareMode.
//
// The capability is therefore VALID ONLY WHILE THE BARRIER STAYS UNSEALED, and
// it can legitimately change across a seal/unseal cycle: the same barrier may
// be unsealed under a software strategy (ContextBindingBarrier) and, later,
// under a delegated encryptor without AAD (ContextBindingUnsupported). A
// consumer that resolves this once and caches it — a WAL that decides at open
// whether its records carry positional binding, say — MUST refuse to cache an
// unresolved answer, and must re-resolve (or fail closed) if the barrier is
// sealed and unsealed underneath it. See ContextBinding.Resolved.
//
// SupportsContextAAD is the predicate most callers want, and IsPlaintextMode
// separates "nothing to bind" from "binding unavailable".
// The value is RESOLVED ONCE, by the Initialize or Unseal that installed the
// encryptor, and read back from b.binding here. Re-deriving it per call would
// re-run verifyAADBinding — a real encrypt/decrypt round trip against a
// possibly remote encryptor — on every query, on a predicate callers are
// invited to ask freely.
func (b *Barrier) ContextBinding() ContextBinding {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.state != barrierUnsealed {
		return ContextBindingUnresolved
	}
	return b.binding
}

// SupportsContextAAD reports whether this barrier can ACTUALLY bind a
// caller-supplied context into the authentication of its ciphertext.
//
// It is true for the software path (the barrier's own AEAD folds the context
// into the AAD) and for a delegated encryptor that implements
// AADSymmetricEncrypter and passed the setup probe. It is false for any other
// delegated encryptor,
// false in no-encryption mode where there is no AEAD at all, and false for a
// barrier that is not unsealed — where the capability does not exist yet.
//
// That last case is the reason this predicate is safe to ASK at any time but
// unsafe to REMEMBER: false means either "cannot bind" or "cannot say yet", and
// the two demand opposite handling. A caller that suppresses its context per
// operation may use this directly; a caller that latches the answer must use
// ContextBinding and check ContextBinding.Resolved, or it will pin the
// capability of a barrier that had none at the time it asked.
//
// Callers that build a positional context should suppress it when this returns
// false — passing one to a barrier that cannot carry it fails with
// ErrHardwareMode, which is deliberate: the context is never silently dropped.
func (b *Barrier) SupportsContextAAD() bool {
	return b.ContextBinding().Binds()
}

// ContextBindingResolved reports whether SupportsContextAAD currently returns a
// real answer — that is, whether the barrier is unsealed and an encryptor is
// installed. It exists for consumers that cache the capability and cannot
// import this package's ContextBinding type (the WAL asserts its barrier
// structurally); it is exactly ContextBinding().Resolved().
//
// A consumer that caches must treat false as "not answerable yet" and refuse to
// record a capability, NOT as "does not support context AAD".
func (b *Barrier) ContextBindingResolved() bool {
	return b.ContextBinding().Resolved()
}

// IsPlaintextMode reports whether the barrier performs no encryption at all
// (StrategyNone). It distinguishes the two ways SupportsContextAAD can be
// false on an unsealed barrier: in plaintext mode no binding is MEANINGFUL, while in
// ContextBindingUnsupported mode the data is encrypted and a binding is
// MISSING. Operators need that difference; IsHardwareMode is true for both.
func (b *Barrier) IsPlaintextMode() bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.plaintextMode
}

// checkContextAADPolicy enforces BarrierConfig.RequireContextAAD at barrier
// setup. It returns ErrContextAADUnsupported when the deployment demands
// authenticated positional binding and the encryptor about to be installed
// cannot provide it — including no-encryption mode, where the demand is
// unsatisfiable by construction (see BarrierConfig.RequireContextAAD). The
// caller must hold b.mu (write lock): a refusal is logged through recordLocked.
func (b *Barrier) checkContextAADPolicy(binding ContextBinding) error {
	if !b.config.RequireContextAAD || binding.Binds() {
		return nil
	}
	b.recordLocked(func() {
		slog.Error("quicraft/seal: barrier setup refused; RequireContextAAD is set but the barrier cannot authenticate caller context",
			"binding", binding.String(),
			"deployment_id", b.config.DeploymentID,
			"remedy", "supply an encryptor implementing seal.AADSymmetricEncrypter, select a software sealing strategy, or clear RequireContextAAD",
		)
	})
	return ErrContextAADUnsupported
}

// delegatedEncrypt seals plaintext through the installed delegated encryptor,
// carrying the caller's context when — and ONLY when — the resolved binding is
// ContextBindingDelegated (see aadEncryptorLocked). Caller must hold
// at least b.mu.RLock() and must have checked b.hwEncryptor != nil.
//
// The aad bytes are built with aadForEpoch, the SAME helper the software path
// uses, so the two constructions cannot drift: a delegated frame is bound to
// [epoch][context] exactly as a software frame is.
//
// An EMPTY context takes the plain Encrypt path unchanged. That is deliberate,
// not an oversight: in delegated mode Encrypt itself has no AAD to offer, and
// the documented equivalence "EncryptWithContext with no context == Encrypt"
// must keep holding, or ciphertext written through one method would stop
// opening through the other. Nothing is downgraded — a caller that supplies no
// context asked for no binding.
//
// A non-empty context on an encryptor without the capability returns
// ErrHardwareMode. It is never dropped.
func (b *Barrier) delegatedEncrypt(plaintext, contextAAD []byte) ([]byte, error) {
	if len(contextAAD) == 0 {
		return b.hwEncryptor.Encrypt(plaintext)
	}
	aadEnc, ok := b.aadEncryptorLocked()
	if !ok {
		return nil, ErrHardwareMode
	}
	return aadEnc.EncryptWithAAD(plaintext, aadForEpoch(b.epoch, contextAAD))
}

// aadEncryptorLocked returns the delegated encryptor as an AADSymmetricEncrypter
// only if the barrier's RESOLVED binding says it genuinely authenticates AAD.
// The caller must hold at least b.mu.RLock().
//
// It gates on b.binding rather than repeating the type assertion, and that is
// the whole point: the assertion is what the behavioural probe exists to
// distrust. Re-deriving the capability here would hand the caller's context to
// an encryptor the probe already caught dropping it — reporting
// SupportsContextAAD false to whoever asks while still writing unbound frames
// for whoever does not, which is worse than either answer alone.
func (b *Barrier) aadEncryptorLocked() (AADSymmetricEncrypter, bool) {
	if b.binding != ContextBindingDelegated {
		return nil, false
	}
	aadEnc, ok := b.hwEncryptor.(AADSymmetricEncrypter)
	return aadEnc, ok
}

// delegatedDecrypt opens a ciphertext sealed by delegatedEncrypt under the same
// context. epoch is the epoch whose AAD the frame was sealed with: the current
// epoch for the header-implicit methods, or the caller's explicitly named epoch
// for DecryptForEpochContext. Delegated mode cannot rotate (Rotate returns
// ErrHardwareMode), so the current epoch is stable while the barrier stays unsealed
// and the implicit form matches what the encrypt side used.
//
// Mirrors delegatedEncrypt exactly: an empty context takes the plain Decrypt
// path, and a non-empty context on an encryptor without the capability fails
// closed with ErrHardwareMode rather than opening the frame unbound. Caller
// must hold at least b.mu.RLock() and must have checked b.hwEncryptor != nil.
func (b *Barrier) delegatedDecrypt(ciphertext, contextAAD []byte, epoch uint64) ([]byte, error) {
	if len(contextAAD) == 0 {
		return b.hwEncryptor.Decrypt(ciphertext)
	}
	aadEnc, ok := b.aadEncryptorLocked()
	if !ok {
		return nil, ErrHardwareMode
	}
	return aadEnc.DecryptWithAAD(ciphertext, aadForEpoch(epoch, contextAAD))
}

// logDelegatedMode records, once per barrier setup, exactly what the barrier
// hands to a delegated encryptor. The early return in every encrypt/decrypt
// path (see Barrier.hwEncryptor) means delegated mode is not "the same barrier
// with a different cipher": epoch DEK derivation, the epoch ciphertext header,
// the nonce-reuse tracker, and the NIST SP 800-38D invocation counter are ALL
// bypassed, because the delegated encryptor owns its own nonce and key
// management. That is intended, but it is invisible from the config alone, so
// it is stated at WARN where an operator will see it.
func (b *Barrier) logDelegatedMode(phase string, binding ContextBinding) {
	if binding == ContextBindingPlaintext {
		// Not a delegation of encryption but the absence of it. Saying
		// "safeguards bypassed" here would understate a mode in which there is
		// no ciphertext at all.
		slog.Warn("quicraft/seal: barrier performs NO encryption; at-rest data is stored in plaintext",
			"phase", phase,
			"binding", binding.String(),
			"strategy", string(b.strategyID),
			"epoch", b.epoch,
		)
		return
	}
	slog.Warn("quicraft/seal: barrier sealing is delegated to an external encryptor; barrier-side AEAD safeguards are bypassed",
		"phase", phase,
		"binding", binding.String(),
		"delegated", "epoch DEK derivation, epoch ciphertext header, nonce-reuse tracking, NIST SP 800-38D invocation counting",
		"context_binding_available", binding.Binds(),
		"strategy", string(b.strategyID),
		"hardware_backed", b.strategyHardwareBacked,
		"epoch", b.epoch,
	)
}
