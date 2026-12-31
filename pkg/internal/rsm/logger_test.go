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

package rsm

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/supervise"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// policyLogs is a slog.Handler that keeps every record it is handed, so a test
// can assert that a diagnostic reached the logger given through WithLogger.
type policyLogs struct {
	mu      sync.Mutex
	records []slog.Record
}

func (c *policyLogs) Enabled(context.Context, slog.Level) bool { return true }

func (c *policyLogs) Handle(_ context.Context, r slog.Record) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.records = append(c.records, r.Clone())
	return nil
}

func (c *policyLogs) WithAttrs([]slog.Attr) slog.Handler { return c }

func (c *policyLogs) WithGroup(string) slog.Handler { return c }

// matching returns every record with message msg.
func (c *policyLogs) matching(msg string) []slog.Record {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []slog.Record
	for _, r := range c.records {
		if r.Message == msg {
			out = append(out, r)
		}
	}
	return out
}

// settled waits until every contained diagnostic submitted so far has been
// handed to its logger, and returns the records with message msg. The worker
// runs records in submission order (supervise.LogContained), so once a record
// submitted now has run, all earlier ones have.
func (c *policyLogs) settled(t *testing.T, msg string) []slog.Record {
	t.Helper()
	reached := make(chan struct{})
	supervise.LogContained(func() { close(reached) })
	select {
	case <-reached:
	case <-time.After(10 * time.Second):
		t.Fatal("the contained diagnostics did not run within 10s")
	}
	return c.matching(msg)
}

const policyDisagreementMsg = "rsm: refusing the shard: this node's session settings disagree " +
	"with the shard's committed session policy"

// wantPolicyAttrs asserts the refusal record's level, its shard and replica,
// and that its error names the disagreeing setting.
func wantPolicyAttrs(t *testing.T, r slog.Record, setting string) {
	t.Helper()
	if r.Level != slog.LevelError {
		t.Errorf("record level = %v, want ERROR", r.Level)
	}
	got := map[string]slog.Value{}
	r.Attrs(func(a slog.Attr) bool {
		got[a.Key] = a.Value
		return true
	})
	if v := got["shardID"]; v.Uint64() != 1 {
		t.Errorf("shardID = %v, want 1", v)
	}
	if v := got["replicaID"]; v.Uint64() != 2 {
		t.Errorf("replicaID = %v, want 2", v)
	}
	if v, ok := got["error"]; !ok || !strings.Contains(v.String(), setting) {
		t.Errorf("error attribute = %v, want one naming %s", v, setting)
	}
}

// TestLogPolicyDisagreement_ReachesWithLogger pins that the ERROR refusing a
// shard whose replicated session policy differs from this node's configuration
// reaches the logger given through WithLogger: at construction, for a policy
// the shard already knows, and on the apply path, when a joiner learns it.
func TestLogPolicyDisagreement_ReachesWithLogger(t *testing.T) {
	createFn := sm.NewCreateFunc(func(shardID, replicaID uint64) sm.StateMachine {
		return newTestKV()
	})
	local := proto.SessionPolicy{ExpiryEntries: 700, MaxTotalSessions: 11, MaxResponsesPerSession: 7}

	// Construction: a restart, where the shard's policy is already known.
	logs := &policyLogs{}
	replicated := proto.SessionPolicy{ExpiryEntries: 800, MaxTotalSessions: 11, MaxResponsesPerSession: 7}
	if _, err := NewStateMachine(1, 2, createFn, t.TempDir(), local,
		func() proto.SessionPolicy { return replicated }, false,
		WithLogger(slog.New(logs))); !errors.Is(err, ErrSessionPolicyMismatch) {
		t.Fatalf("NewStateMachine = %v, want ErrSessionPolicyMismatch", err)
	}
	got := logs.settled(t, policyDisagreementMsg)
	if len(got) != 1 {
		t.Fatalf("%d refusal records at construction, want 1", len(got))
	}
	wantPolicyAttrs(t, got[0], "SessionExpiryEntries")

	// Apply: a joiner, which learns the shard's policy after construction.
	logs = &policyLogs{}
	replicated = proto.SessionPolicy{}
	s, err := NewStateMachine(1, 2, createFn, t.TempDir(), local,
		func() proto.SessionPolicy { return replicated }, false, WithLogger(slog.New(logs)))
	if err != nil {
		t.Fatalf("NewStateMachine = %v", err)
	}
	defer s.Close()
	replicated = proto.SessionPolicy{ExpiryEntries: 700, MaxTotalSessions: 22, MaxResponsesPerSession: 7}
	results := make([]sm.Result, 1)
	if err := s.Apply([]proto.Entry{{Index: 1, Cmd: makeCmd("k", "v")}}, results); !errors.Is(err, ErrSessionPolicyMismatch) {
		t.Fatalf("Apply = %v, want ErrSessionPolicyMismatch", err)
	}
	got = logs.settled(t, policyDisagreementMsg)
	if len(got) != 1 {
		t.Fatalf("%d refusal records after the shard published a disagreeing policy, want 1", len(got))
	}
	wantPolicyAttrs(t, got[0], "MaxTotalSessions")
}

// TestLogPolicyDisagreement_AgreementIsSilent pins that a replicated policy
// equal to the local one reports nothing.
func TestLogPolicyDisagreement_AgreementIsSilent(t *testing.T) {
	createFn := sm.NewCreateFunc(func(shardID, replicaID uint64) sm.StateMachine {
		return newTestKV()
	})
	local := proto.SessionPolicy{ExpiryEntries: 700, MaxTotalSessions: 11, MaxResponsesPerSession: 7}
	logs := &policyLogs{}
	s, err := NewStateMachine(1, 2, createFn, t.TempDir(), local,
		func() proto.SessionPolicy { return local }, false, WithLogger(slog.New(logs)))
	if err != nil {
		t.Fatalf("NewStateMachine = %v", err)
	}
	defer s.Close()
	if got := logs.settled(t, policyDisagreementMsg); len(got) != 0 {
		t.Fatalf("%d disagreement records for an agreeing policy, want 0", len(got))
	}
}

// faultyLogger reports the record whose message is message on seen and then
// panics or, when release is not nil, blocks until release closes. Every other
// record is dropped at once.
type faultyLogger struct {
	message string
	seen    chan struct{}
	release chan struct{}
}

func (h *faultyLogger) Enabled(context.Context, slog.Level) bool { return true }

func (h *faultyLogger) Handle(_ context.Context, r slog.Record) error {
	if r.Message != h.message {
		return nil
	}
	select {
	case h.seen <- struct{}{}:
	default:
	}
	if h.release == nil {
		panic("rsm test: logger panics")
	}
	<-h.release
	return nil
}

func (h *faultyLogger) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *faultyLogger) WithGroup(string) slog.Handler { return h }

// TestSessionPolicyRefusal_FailedCloseDoesNotWaitForTheLogger: a refused
// construction closes the user state machine and logs a Close that fails. The
// logger is user code: the refusal is returned whether the handler panics on
// that line or does not return from it, and the line is still emitted.
func TestSessionPolicyRefusal_FailedCloseDoesNotWaitForTheLogger(t *testing.T) {
	local := proto.SessionPolicy{ExpiryEntries: 700, MaxTotalSessions: 11, MaxResponsesPerSession: 7}
	replicated := proto.SessionPolicy{ExpiryEntries: 800, MaxTotalSessions: 11, MaxResponsesPerSession: 7}
	createFn := sm.NewCreateFunc(func(shardID, replicaID uint64) sm.StateMachine {
		return &testCloseErrorKV{testKV: *newTestKV()}
	})
	for _, tc := range []struct {
		name   string
		blocks bool
	}{
		{name: "the logger panics"},
		{name: "the logger does not return", blocks: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := &faultyLogger{
				message: "state machine close failed after a session policy mismatch",
				seen:    make(chan struct{}, 1),
			}
			unblock := func() {}
			if tc.blocks {
				handler.release = make(chan struct{})
				unblock = sync.OnceFunc(func() { close(handler.release) })
			}
			// The diagnostics queue is shared by the whole process: a handler
			// left blocked would hold the diagnostics of every later test.
			t.Cleanup(unblock)

			type outcome struct {
				err       error
				recovered any
			}
			done := make(chan outcome, 1)
			dir := t.TempDir()
			go func() {
				var o outcome
				defer func() {
					o.recovered = recover()
					done <- o
				}()
				_, o.err = NewStateMachine(1, 2, createFn, dir, local,
					func() proto.SessionPolicy { return replicated }, false,
					WithLogger(slog.New(handler)))
			}()
			select {
			case o := <-done:
				if o.recovered != nil {
					t.Fatalf("the logger's panic reached the caller: %v", o.recovered)
				}
				if !errors.Is(o.err, ErrSessionPolicyMismatch) {
					t.Fatalf("NewStateMachine = %v, want ErrSessionPolicyMismatch", o.err)
				}
			case <-time.After(10 * time.Second):
				unblock()
				<-done
				t.Fatal("NewStateMachine did not return within 10s while the logger was blocked")
			}
			select {
			case <-handler.seen:
			case <-time.After(10 * time.Second):
				t.Fatalf("%q was not emitted within 10s", handler.message)
			}
		})
	}
}

// TestApplyMessages_FollowWithLogger pins that the apply path's messages go
// to the logger given through WithLogger and, without one, to the process
// slog default: the session-expired warning and the committed-entry-gap
// error, each on both paths.
func TestApplyMessages_FollowWithLogger(t *testing.T) {
	const (
		sessionMsg = "rsm: session error, returning SESSION_EXPIRED"
		gapMsg     = "rsm: committed entry gap before apply"
	)
	createFn := sm.NewCreateFunc(func(shardID, replicaID uint64) sm.StateMachine {
		return newTestKV()
	})
	drive := func(t *testing.T, opts ...Option) {
		t.Helper()
		s, err := NewStateMachine(1, 2, createFn, t.TempDir(), testPolicy(100, 100, 0), nil, false, opts...)
		if err != nil {
			t.Fatalf("NewStateMachine: %v", err)
		}
		defer s.Close()
		// A session-managed entry for a client never registered.
		results := make([]sm.Result, 1)
		if err := s.Apply([]proto.Entry{{Index: 1, ClientID: 99, SeriesID: 5, Cmd: makeCmd("k", "v")}}, results); err != nil {
			t.Fatalf("Apply: %v", err)
		}
		// A batch that skips index 2.
		_ = s.Apply([]proto.Entry{{Index: 3, Cmd: makeCmd("k", "v")}}, results)
	}
	want := func(t *testing.T, logs *policyLogs) {
		t.Helper()
		for _, msg := range []string{sessionMsg, gapMsg} {
			if got := logs.settled(t, msg); len(got) != 1 {
				t.Errorf("%d %q records, want 1", len(got), msg)
			}
		}
	}

	t.Run("WithLogger", func(t *testing.T) {
		given, def := &policyLogs{}, &policyLogs{}
		prev := slog.Default()
		slog.SetDefault(slog.New(def))
		defer slog.SetDefault(prev)
		drive(t, WithLogger(slog.New(given)))
		want(t, given)
		for _, msg := range []string{sessionMsg, gapMsg} {
			if got := def.matching(msg); len(got) != 0 {
				t.Errorf("%d %q records reached the default logger, want 0", len(got), msg)
			}
		}
	})
	t.Run("default", func(t *testing.T) {
		def := &policyLogs{}
		prev := slog.Default()
		slog.SetDefault(slog.New(def))
		defer slog.SetDefault(prev)
		drive(t)
		want(t, def)
	})
}

// TestApplyMessages_DoNotWaitForTheLogger: the logger is user code, so Apply
// returns while the handler is blocked on any of the apply path's messages,
// and the message is still emitted.
func TestApplyMessages_DoNotWaitForTheLogger(t *testing.T) {
	const wait = 10 * time.Second
	createFn := sm.NewCreateFunc(func(shardID, replicaID uint64) sm.StateMachine {
		return newTestKV()
	})
	register := proto.Entry{Index: 1, ClientID: 7, SeriesID: proto.SessionSeriesIDForRegister}
	managed := func(index, clientID, seriesID uint64) proto.Entry {
		return proto.Entry{Index: index, ClientID: clientID, SeriesID: seriesID, Cmd: makeCmd("k", "v")}
	}
	apply := func(entries ...proto.Entry) func(*StateMachine) error {
		return func(s *StateMachine) error { return s.Apply(entries, make([]sm.Result, len(entries))) }
	}
	// The shard's policy is unknown at construction and disagrees with the
	// local one before Apply.
	var replicated proto.SessionPolicy
	for _, tc := range []struct {
		message string
		policy  func() proto.SessionPolicy
		drive   func(*StateMachine) error
		want    error
	}{
		{
			message: policyDisagreementMsg,
			policy:  func() proto.SessionPolicy { return replicated },
			drive: func(s *StateMachine) error {
				replicated = testPolicy(200, 1, 0)
				return apply(proto.Entry{Index: 1, Cmd: makeCmd("k", "v")})(s)
			},
			want: ErrSessionPolicyMismatch,
		},
		{
			message: "rsm: committed entry gap before apply",
			drive:   apply(proto.Entry{Index: 3, Cmd: makeCmd("k", "v")}),
			want:    ErrApplyGap,
		},
		{
			message: "rsm: session error, returning SESSION_EXPIRED",
			drive:   apply(managed(1, 99, 5)),
		},
		{
			// The policy caches one response, and the client never
			// acknowledges the first.
			message: "rsm: session response cache full, returning SESSION_EXPIRED",
			drive:   apply(register, managed(2, 7, 1), managed(3, 7, 2)),
		},
		{
			// Apply admits no entry of a session it does not hold, so the
			// flush is driven directly.
			message: "rsm: session removed within apply batch, response not cached",
			drive: func(s *StateMachine) error {
				entry := managed(1, 99, 5)
				return s.flushSubBatch([]proto.Entry{entry}, make([]sm.Result, 1),
					[]sm.Entry{{Index: entry.Index, Cmd: entry.Cmd}}, make([]sm.Result, 1), []int{0})
			},
		},
	} {
		t.Run(tc.message, func(t *testing.T) {
			handler := &faultyLogger{
				message: tc.message,
				seen:    make(chan struct{}, 1),
				release: make(chan struct{}),
			}
			unblock := sync.OnceFunc(func() { close(handler.release) })
			// The diagnostics queue is shared by the whole process: a handler
			// left blocked would hold the diagnostics of every later test.
			t.Cleanup(unblock)
			s, err := NewStateMachine(1, 2, createFn, t.TempDir(), testPolicy(100, 1, 0), tc.policy, false,
				WithLogger(slog.New(handler)))
			if err != nil {
				t.Fatalf("NewStateMachine: %v", err)
			}
			defer s.Close()

			done := make(chan error, 1)
			go func() { done <- tc.drive(s) }()
			select {
			case err := <-done:
				if !errors.Is(err, tc.want) {
					t.Fatalf("apply = %v, want %v", err, tc.want)
				}
			case <-time.After(wait):
				unblock()
				<-done
				t.Fatalf("the apply did not return within %v while the logger was blocked", wait)
			}
			select {
			case <-handler.seen:
			case <-time.After(wait):
				t.Fatalf("%q was not emitted within %v", tc.message, wait)
			}
		})
	}
}
