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
	"bytes"
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// abortSM is a faultSM whose Update panics, or calls runtime.Goexit, when it
// holds the entry at abortAt, after which it behaves normally.
type abortSM struct {
	*faultSM
	abortAt uint64
	goexit  bool
}

func (a *abortSM) Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error {
	for _, e := range entries {
		if a.abortAt != 0 && e.Index == a.abortAt {
			a.abortAt = 0
			if a.goexit {
				runtime.Goexit()
			}
			panic("injected update panic")
		}
	}
	return a.faultSM.Update(ctx, entries, results)
}

// termBoundaryLog is a log whose term changes inside the batch: entries 1-2
// are term 1, entries 3-4 term 2. Entry 4 repeats entry 3's client, so the
// batch is flushed after entry 3 and Update runs again for entry 4 alone.
func termBoundaryLog() []proto.Entry {
	log := []proto.Entry{
		registerEntry(1, 10),
		{Index: 2, Type: proto.EntryNormal, Cmd: makeCmd("plain", "2")},
		sessionEntry(3, 10, 1, 0),
		sessionEntry(4, 10, 2, 1),
	}
	for i := range log {
		log[i].Term = 1
		if log[i].Index >= 3 {
			log[i].Term = 2
		}
	}
	return log
}

func newAbortRSM(t *testing.T, a *abortSM) *StateMachine {
	t.Helper()
	r, err := NewStateMachine(1, 1, func(_, _ uint64) interface{} {
		return a
	}, t.TempDir(), testPolicy(0, 0, 0), nil, false)
	if err != nil {
		t.Fatalf("NewStateMachine = %v", err)
	}
	return r
}

// applyAborting applies the whole log in one call on its own goroutine and
// reports whether Apply exited abnormally, as the engine's apply worker sees
// a panic or Goexit out of the user state machine.
func applyAborting(r *StateMachine, log []proto.Entry) (aborted bool) {
	var wg sync.WaitGroup
	wg.Add(1)
	aborted = true
	go func() {
		defer wg.Done()
		defer func() { _ = recover() }()
		_ = r.Apply(log, make([]sm.Result, len(log)))
		aborted = false
	}()
	wg.Wait()
	return aborted
}

// TestApplyAborted_SnapshotRefusedAcrossTermBoundary covers #1494: when an
// Update panics (or Goexits) after an earlier sub-batch of the same Apply
// was flushed, LastApplied names a term-2 entry while the engine's applied
// index and term still name the previous, term-1 batch. No snapshot may be
// captured until a recovery replaces the state.
func TestApplyAborted_SnapshotRefusedAcrossTermBoundary(t *testing.T) {
	for _, tc := range []struct {
		name   string
		goexit bool
	}{{"panic", false}, {"goexit", true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			log := termBoundaryLog()

			// A replica that applied the term-1 prefix normally: the
			// trustworthy state the engine still believes in.
			healthy := newAbortRSM(t, &abortSM{faultSM: newFaultSM(0)})
			defer healthy.Close()
			if err := healthy.Apply(log[:2], make([]sm.Result, 2)); err != nil {
				t.Fatalf("healthy Apply = %v", err)
			}
			var good bytes.Buffer
			if err := healthy.SaveSnapshot(ctx, &good, nil); err != nil {
				t.Fatalf("healthy SaveSnapshot = %v", err)
			}

			r := newAbortRSM(t, &abortSM{faultSM: newFaultSM(0), abortAt: 4, goexit: tc.goexit})
			defer r.Close()
			if !applyAborting(r, log) {
				t.Fatal("Apply returned; want an abnormal exit at entry 4")
			}
			// The flushed sub-batch crossed into term 2.
			if got := r.LastApplied(); got != 3 || log[got-1].Term != 2 {
				t.Fatalf("LastApplied = %d, want 3 (a term-2 entry)", got)
			}

			var snap bytes.Buffer
			if err := r.SaveSnapshot(ctx, &snap, nil); !errors.Is(err, ErrApplyAborted) {
				t.Fatalf("SaveSnapshot after aborted Apply = %v, want ErrApplyAborted", err)
			}
			called := false
			err := r.SaveSnapshotGated(ctx, &snap, nil, func() { called = true })
			if !errors.Is(err, ErrApplyAborted) {
				t.Fatalf("SaveSnapshotGated after aborted Apply = %v, want ErrApplyAborted", err)
			}
			if called {
				t.Error("afterCapture ran for a refused capture")
			}
			if snap.Len() != 0 {
				t.Errorf("refused capture wrote %d bytes", snap.Len())
			}

			// A recovery establishes a trustworthy state; captures resume.
			if err := r.RecoverFromSnapshot(ctx, &good, nil); err != nil {
				t.Fatalf("RecoverFromSnapshot = %v", err)
			}
			r.SetLastApplied(2)
			if err := r.SaveSnapshot(ctx, &snap, nil); err != nil {
				t.Fatalf("SaveSnapshot after recovery = %v", err)
			}
		})
	}
}

// TestApplyAborted_FailedRecoveryKeepsRefusal: a recovery that fails leaves
// the aborted state in place, so captures stay refused.
func TestApplyAborted_FailedRecoveryKeepsRefusal(t *testing.T) {
	ctx := context.Background()
	r := newAbortRSM(t, &abortSM{faultSM: newFaultSM(0), abortAt: 4})
	defer r.Close()
	if !applyAborting(r, termBoundaryLog()) {
		t.Fatal("Apply returned; want a panic at entry 4")
	}
	if err := r.RecoverFromSnapshot(ctx, bytes.NewReader([]byte{0xff}), nil); err == nil {
		t.Fatal("RecoverFromSnapshot of garbage = nil, want an error")
	}
	var snap bytes.Buffer
	if err := r.SaveSnapshot(ctx, &snap, nil); !errors.Is(err, ErrApplyAborted) {
		t.Fatalf("SaveSnapshot after failed recovery = %v, want ErrApplyAborted", err)
	}
}

// TestApplyAborted_ErrorReturnDoesNotRefuse: an Update error is a normal
// return the engine settles from LastApplied, so it does not block captures.
func TestApplyAborted_ErrorReturnDoesNotRefuse(t *testing.T) {
	r := newAbortRSM(t, &abortSM{faultSM: newFaultSM(4)})
	defer r.Close()
	log := termBoundaryLog()
	if err := r.Apply(log, make([]sm.Result, len(log))); !errors.Is(err, errInjectedUpdate) {
		t.Fatalf("Apply = %v, want errInjectedUpdate", err)
	}
	var snap bytes.Buffer
	if err := r.SaveSnapshot(context.Background(), &snap, nil); err != nil {
		t.Fatalf("SaveSnapshot after an Update error = %v", err)
	}
}
