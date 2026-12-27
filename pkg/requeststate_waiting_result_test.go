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
	"context"
	"errors"
	"testing"
	"time"
)

// waitingResultRounds is how many rounds each case runs. A wait that chose
// at random between a waiting result and an ended deadline would lose about
// half of them.
const waitingResultRounds = 200

// waitingResultCases are the two delivered outcomes a wait must report: a
// success and a refusal.
var waitingResultCases = []struct {
	name   string
	result RequestResult
}{
	{"success", RequestResult{Value: 42}},
	{"refusal", RequestResult{Err: ErrRejected}},
}

// checkWaitingResult fails t unless got/err is the delivered want.
func checkWaitingResult(t *testing.T, round int, want RequestResult, got RequestResult, err error) {
	t.Helper()
	if want.Err == nil {
		if err != nil || got.Value != want.Value {
			t.Fatalf("round %d: got (%+v, %v), want the delivered value %d", round, got, err, want.Value)
		}
		return
	}
	if !errors.Is(err, want.Err) {
		t.Fatalf("round %d: err = %v, want the delivered refusal %v", round, err, want.Err)
	}
}

// TestRequestStateResult_WaitingResultBeatsExpiredDeadline: Result reports a
// result already delivered even when the request's deadline has passed.
func TestRequestStateResult_WaitingResultBeatsExpiredDeadline(t *testing.T) {
	pool := NewRequestStatePool()
	for _, tc := range waitingResultCases {
		t.Run(tc.name, func(t *testing.T) {
			for i := 0; i < waitingResultRounds; i++ {
				rs := newRequestState(pool, uint64(i+1), time.Now().Add(-time.Second), false)
				rs.complete(tc.result)
				got, err := rs.Result()
				checkWaitingResult(t, i, tc.result, got, err)
				rs.Release()
			}
		})
	}
}

// TestRequestStateWait_WaitingResultBeatsEndedContext: Wait (awaitResult)
// reports a result already delivered when the caller's context has already
// passed its deadline or been cancelled.
func TestRequestStateWait_WaitingResultBeatsEndedContext(t *testing.T) {
	pool := NewRequestStatePool()
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, ctxCase := range []struct {
		name string
		ctx  context.Context
	}{{"expired", expired}, {"cancelled", cancelled}} {
		for _, tc := range waitingResultCases {
			t.Run(ctxCase.name+"/"+tc.name, func(t *testing.T) {
				for i := 0; i < waitingResultRounds; i++ {
					rs := newRequestState(pool, uint64(i+1), time.Time{}, false)
					rs.complete(tc.result)
					got, err := rs.Wait(ctxCase.ctx)
					checkWaitingResult(t, i, tc.result, got, err)
					rs.Release()

					rs = newRequestState(pool, uint64(i+1), time.Time{}, false)
					rs.complete(tc.result)
					checkWaitingResult(t, i, RequestResult{Value: tc.result.Value, Err: tc.result.Err},
						RequestResult{Value: tc.result.Value}, awaitRead(ctxCase.ctx, rs))
					rs.Release()
				}
			})
		}
	}
}

// TestAwaitSnapshot_WaitingResultBeatsEndedContext: the wait of
// SyncRequestSnapshot reports a snapshot index or a failure already delivered
// when the caller's context has ended, and the context's error only when no
// result waits.
func TestAwaitSnapshot_WaitingResultBeatsEndedContext(t *testing.T) {
	pool := NewRequestStatePool()
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, ctxCase := range []struct {
		name   string
		ctx    context.Context
		mapped error
	}{{"expired", expired, ErrTimeout}, {"cancelled", cancelled, ErrCanceled}} {
		for _, tc := range waitingResultCases {
			t.Run(ctxCase.name+"/"+tc.name, func(t *testing.T) {
				for i := 0; i < waitingResultRounds; i++ {
					rs := newRequestState(pool, uint64(i+1), time.Time{}, false)
					rs.complete(tc.result)
					index, err := awaitSnapshot(ctxCase.ctx, rs)
					checkWaitingResult(t, i, tc.result, RequestResult{Value: index}, err)
					if tc.result.Err != nil && index != 0 {
						t.Fatalf("round %d: index = %d with a failure, want 0", i, index)
					}
					rs.Release()
				}
			})
		}
		t.Run(ctxCase.name+"/no result", func(t *testing.T) {
			for i := 0; i < waitingResultRounds; i++ {
				rs := newRequestState(pool, uint64(i+1), time.Time{}, false)
				index, err := awaitSnapshot(ctxCase.ctx, rs)
				if index != 0 || !errors.Is(err, ctxCase.mapped) || !errors.Is(err, ctxCase.ctx.Err()) {
					t.Fatalf("round %d: got (%d, %v), want index 0 and %v", i, index, err, ctxCase.mapped)
				}
				rs.Release()
			}
		})
	}
}
