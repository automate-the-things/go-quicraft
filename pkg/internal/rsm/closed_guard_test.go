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
	"io"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// callCountingKV is a testKV that counts the calls that a closed state machine
// must not make.
type callCountingKV struct {
	*testKV
	calls atomic.Int32
}

func (kv *callCountingKV) Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error {
	kv.calls.Add(1)
	return kv.testKV.Update(ctx, entries, results)
}

func (kv *callCountingKV) SaveSnapshot(ctx context.Context, w io.Writer, stopper <-chan struct{}) error {
	kv.calls.Add(1)
	return kv.testKV.SaveSnapshot(ctx, w, stopper)
}

func (kv *callCountingKV) RecoverFromSnapshot(ctx context.Context, r io.Reader, stopper <-chan struct{}) error {
	kv.calls.Add(1)
	return kv.testKV.RecoverFromSnapshot(ctx, r, stopper)
}

// newCallCountingMachine returns an open basic-tier state machine and the user
// state machine that counts its calls.
func newCallCountingMachine(t *testing.T) (*StateMachine, *callCountingKV) {
	t.Helper()
	kv := &callCountingKV{testKV: newTestKV()}
	createFn := func(_, _ uint64) interface{} { return kv }
	machine, err := NewStateMachine(1, 1, createFn, t.TempDir(), testPolicy(100, 100, 0), nil, false)
	if err != nil {
		t.Fatalf("NewStateMachine failed: %v", err)
	}
	return machine, kv
}

// TestStateMachine_ClosedGuard verifies the defence-in-depth guard on the
// basic tier: Apply, SaveSnapshot and RecoverFromSnapshot on a closed state
// machine return ErrClosed without running user code. Each call is also made
// on an open state machine, where it must reach the user code: a call that
// fails before that would leave the counter at 0 without the guard too.
func TestStateMachine_ClosedGuard(t *testing.T) {
	source, _ := newCallCountingMachine(t)
	var snapshot bytes.Buffer
	if err := source.SaveSnapshot(context.Background(), &snapshot, make(chan struct{})); err != nil {
		t.Fatalf("SaveSnapshot of the source failed: %v", err)
	}
	if err := source.Close(); err != nil {
		t.Fatalf("Close of the source failed: %v", err)
	}

	cases := []struct {
		name string
		call func(*StateMachine) error
	}{
		{"Apply", func(m *StateMachine) error {
			entries := []proto.Entry{{Index: 1, Term: 1, Cmd: []byte{1, 'k', 'v'}}}
			return m.Apply(entries, make([]sm.Result, 1))
		}},
		{"SaveSnapshot", func(m *StateMachine) error {
			var buf bytes.Buffer
			return m.SaveSnapshot(context.Background(), &buf, make(chan struct{}))
		}},
		{"RecoverFromSnapshot", func(m *StateMachine) error {
			return m.RecoverFromSnapshot(context.Background(), bytes.NewReader(snapshot.Bytes()), make(chan struct{}))
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			open, openKV := newCallCountingMachine(t)
			if err := c.call(open); err != nil {
				t.Fatalf("%s on open SM failed: %v", c.name, err)
			}
			if n := openKV.calls.Load(); n != 1 {
				t.Fatalf("%s on open SM called the user state machine %d times, want 1", c.name, n)
			}
			if err := open.Close(); err != nil {
				t.Fatalf("Close of the open SM failed: %v", err)
			}

			machine, kv := newCallCountingMachine(t)
			if err := machine.Close(); err != nil {
				t.Fatalf("Close failed: %v", err)
			}
			err := c.call(machine)
			if n := kv.calls.Load(); n != 0 {
				t.Fatalf("%s on closed SM called the user state machine %d times, want 0", c.name, n)
			}
			if !errors.Is(err, ErrClosed) {
				t.Fatalf("%s on closed SM returned %v, want ErrClosed", c.name, err)
			}
		})
	}
}
