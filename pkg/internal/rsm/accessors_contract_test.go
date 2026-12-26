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
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// sampledKV is a testKV whose Update waits for sampled, so that every entry is
// still being applied while each reader reads the accessors.
type sampledKV struct {
	*testKV
	sampled func() error
}

func (kv *sampledKV) Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error {
	if err := kv.sampled(); err != nil {
		return err
	}
	return kv.testKV.Update(ctx, entries, results)
}

// TestStateMachine_AccessorsDuringApply: readers call the accessors while
// entries are applied, each at least once during every entry. Each reader sees
// LastApplied never go down and reach the last entry, and the accessors of
// fixed properties never change their answer.
func TestStateMachine_AccessorsDuringApply(t *testing.T) {
	const readers, lastIndex = 4, uint64(100)
	deadline := time.Now().Add(30 * time.Second)
	var samples [readers]atomic.Uint64
	var stopped atomic.Bool // a reader or Apply has failed
	// sampled waits until each reader has begun and ended a sample. The first
	// sample to end may have begun before the call, the second has not.
	sampled := func() error {
		for i := range samples {
			for want := samples[i].Load() + 2; samples[i].Load() < want; runtime.Gosched() {
				if stopped.Load() {
					return errors.New("a reader has failed")
				}
				if time.Now().After(deadline) {
					return errors.New("a reader did not read the accessors within 30s")
				}
			}
		}
		return nil
	}

	createFn := sm.NewCreateFunc(func(shardID, replicaID uint64) sm.StateMachine {
		return &sampledKV{testKV: newTestKV(), sampled: sampled}
	})
	rsm, err := NewStateMachine(1, 1, createFn, t.TempDir(), testPolicy(100, 100, 0), nil, false)
	if err != nil {
		t.Fatalf("NewStateMachine = %v", err)
	}
	defer rsm.Close()
	smType, onDisk, sessions := rsm.SMType(), rsm.IsOnDisk(), rsm.Sessions()

	var wg sync.WaitGroup
	for i := range readers {
		wg.Go(func() {
			prev := uint64(0)
			for prev < lastIndex && !stopped.Load() {
				got := rsm.LastApplied()
				switch {
				case got < prev:
					t.Errorf("LastApplied() went down from %d to %d", prev, got)
					stopped.Store(true)
				case got > lastIndex:
					t.Errorf("LastApplied() = %d, above the last entry %d", got, lastIndex)
					stopped.Store(true)
				case rsm.SMType() != smType || rsm.IsOnDisk() != onDisk || rsm.Sessions() != sessions:
					t.Error("SMType, IsOnDisk or Sessions changed while entries were applied")
					stopped.Store(true)
				case got < lastIndex && time.Now().After(deadline):
					t.Errorf("LastApplied() is still %d after 30s, want it to reach %d", got, lastIndex)
					stopped.Store(true)
				}
				prev = got
				samples[i].Add(1)
				runtime.Gosched()
			}
		})
	}

	for i := uint64(1); i <= lastIndex; i++ {
		entries := []proto.Entry{{Index: i, Cmd: makeCmd("k", "v")}}
		if err := rsm.Apply(entries, make([]sm.Result, 1)); err != nil {
			t.Errorf("Apply(%d) = %v", i, err)
			stopped.Store(true)
			break
		}
	}
	wg.Wait()
	if got := rsm.LastApplied(); got != lastIndex {
		t.Errorf("LastApplied() = %d after the last Apply, want %d", got, lastIndex)
	}
}
