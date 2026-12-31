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

package quicraft

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// passedDeadlineCtx is a context whose deadline has passed while its Err is
// still nil, as it is until a deadline context's timer has fired.
type passedDeadlineCtx struct {
	context.Context
	deadline time.Time
}

func (c passedDeadlineCtx) Deadline() (time.Time, bool) { return c.deadline, true }

// TestForwardToLeader_ExpiredDeadlineSendsNothing: an attempt whose context
// has ended, or has no time left, is not sent. A budget of 0 on the wire means
// "none given", which the leader reads as its default of five minutes.
func TestForwardToLeader_ExpiredDeadlineSendsNothing(t *testing.T) {
	past := time.Now().Add(-time.Second)
	expired, cancelExpired := context.WithDeadline(context.Background(), past)
	defer cancelExpired()
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	open, cancelOpen := context.WithCancel(context.Background())
	defer cancelOpen()

	for _, tc := range []struct {
		name string
		ctx  context.Context
		want error
	}{
		{"deadline expired", expired, ErrTimeout},
		{"deadline passed before its timer fired", passedDeadlineCtx{open, past}, ErrTimeout},
		{"canceled without a deadline", canceled, ErrCanceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newExecCluster(t)
			c.serve(nil)
			c.elect(1, 5, 1, 2, 3)

			h, ns := c.hosts[2], c.nodes[2]
			done := make(chan error, 1)
			go func() {
				_, _, err := h.forwardToLeader(tc.ctx, ns, 1, 5, []byte("late"), ns.leaderChanged())
				done <- err
			}()
			select {
			case err := <-done:
				if !errors.Is(err, tc.want) {
					t.Errorf("forwardToLeader = %v, want %v", err, tc.want)
				}
			case m := <-c.msgs:
				t.Fatalf("sent %s with budget %d for a context with no time left",
					proto.MessageTypeName(m.Type), m.LogIndex)
			case <-time.After(10 * time.Second):
				t.Fatal("forwardToLeader did not return for a context with no time left")
			}
			c.quiet()
			c.wantRuns(map[uint64][]uint64{})
		})
	}
}

// TestServeLeaderExec_HandlerContextCarriesCallerBudget: the handler of a
// forwarded request runs under the remaining time the caller sent.
func TestServeLeaderExec_HandlerContextCarriesCallerBudget(t *testing.T) {
	const budget = 50 * time.Millisecond
	type seen struct {
		left time.Duration
		ok   bool
	}
	c := newExecCluster(t)
	got := make(chan seen, 1)
	err := c.hosts[1].RegisterLeaderHandler(execShard, func(ctx context.Context, _ uint64, _ []byte) ([]byte, error) {
		deadline, ok := ctx.Deadline()
		got <- seen{time.Until(deadline), ok}
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	c.elect(1, 5, 1, 2, 3)

	c.hosts[1].serveLeaderExec(&proto.Message{Type: proto.LeaderExec, ShardID: execShard, From: 2, To: 1,
		Term: 5, Hint: 3, LogIndex: uint64(budget), Entries: []proto.Entry{{Cmd: []byte("req")}}})

	select {
	case s := <-got:
		if !s.ok || s.left > budget {
			t.Fatalf("handler deadline set %v, %v away; want one at most %v away", s.ok, s.left, budget)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the handler never ran")
	}
	c.expect(proto.LeaderExecResp, 1, 2, 5)
}

// TestServeLeaderExec_BudgetEndsWhileUnready: a leader that does not become
// ready within the caller's budget refuses the request without running it.
func TestServeLeaderExec_BudgetEndsWhileUnready(t *testing.T) {
	c := newExecCluster(t)
	c.serve(nil)
	c.view(1, 1, 5)

	c.hosts[1].serveLeaderExec(&proto.Message{Type: proto.LeaderExec, ShardID: execShard, From: 2, To: 1,
		Term: 5, Hint: 3, LogIndex: uint64(20 * time.Millisecond), Entries: []proto.Entry{{Cmd: []byte("req")}}})

	m := c.expect(proto.LeaderExecResp, 1, 2, 5)
	if !m.Reject || m.LogIndex != leaderExecNotLeader || m.Hint != 3 {
		t.Fatalf("answer Reject %v status %d Hint %d, want a refusal with status %d and Hint 3",
			m.Reject, m.LogIndex, m.Hint, leaderExecNotLeader)
	}
	// close waits for the execution, so nothing can be sent or run after it.
	c.hosts[1].leaderExec.close()
	c.quiet()
	c.wantRuns(map[uint64][]uint64{})
}

// TestExecuteOnLeader_LocalAfterRouterCloseIsErrStopped: once the request
// router has closed, a call on the leader itself starts no execution, though
// the host does not yet report itself closed.
func TestExecuteOnLeader_LocalAfterRouterCloseIsErrStopped(t *testing.T) {
	c := newExecCluster(t)
	c.serve(nil)
	c.elect(1, 5, 1, 2, 3)
	c.hosts[1].leaderExec.close()

	r := c.result(c.execute(context.Background(), 1, "late"))
	if !errors.Is(r.err, ErrStopped) || r.reply != nil {
		t.Fatalf("ExecuteOnLeader = (%q, %v), want ErrStopped", r.reply, r.err)
	}
	c.wantRuns(map[uint64][]uint64{})
	c.quiet()
}

// TestExecuteOnLeader_ExactLimitPasses: the payload limit is inclusive for the
// request and for the reply, on the leader and forwarded to it.
func TestExecuteOnLeader_ExactLimitPasses(t *testing.T) {
	const limit = 1024 // newExecCluster's MaxEntrySize
	request := strings.Repeat("q", limit)
	reply := bytes.Repeat([]byte("r"), limit)

	for _, tc := range []struct {
		name   string
		caller uint64
	}{
		{"on the leader", 1},
		{"forwarded", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newExecCluster(t)
			err := c.hosts[1].RegisterLeaderHandler(execShard, func(_ context.Context, _ uint64, req []byte) ([]byte, error) {
				if string(req) != request {
					return nil, errors.New("the handler got another request")
				}
				return reply, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			c.elect(1, 5, 1, 2, 3)

			res := c.execute(context.Background(), tc.caller, request)
			if tc.caller != 1 {
				c.deliver(c.expect(proto.LeaderExec, tc.caller, 1, 5))
				c.deliver(c.expect(proto.LeaderExecResp, 1, tc.caller, 5))
			}
			if r := c.result(res); r.err != nil || !bytes.Equal(r.reply, reply) {
				t.Fatalf("ExecuteOnLeader = (%d bytes, %v), want the %d-byte reply", len(r.reply), r.err, limit)
			}
			c.quiet()
		})
	}
}
