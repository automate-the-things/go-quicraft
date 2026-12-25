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
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// TestStateMachine_AccessorsDuringApply: readers call the accessors while
// entries are applied. Each reader sees LastApplied never go down and reach the
// last entry, and the accessors of fixed properties never change their answer.
func TestStateMachine_AccessorsDuringApply(t *testing.T) {
	const readers, lastIndex = 4, uint64(100)
	createFn := sm.NewCreateFunc(func(shardID, replicaID uint64) sm.StateMachine {
		return newTestKV()
	})
	rsm, err := NewStateMachine(1, 1, createFn, t.TempDir(), testPolicy(100, 100, 0), nil, false)
	if err != nil {
		t.Fatalf("NewStateMachine = %v", err)
	}
	defer rsm.Close()
	smType, onDisk, sessions := rsm.SMType(), rsm.IsOnDisk(), rsm.Sessions()

	var started, done sync.WaitGroup
	started.Add(readers)
	deadline := time.Now().Add(30 * time.Second)
	for range readers {
		done.Go(func() {
			prev := rsm.LastApplied()
			started.Done()
			for prev < lastIndex {
				if time.Now().After(deadline) {
					t.Errorf("LastApplied() is still %d after 30s, want it to reach %d", prev, lastIndex)
					return
				}
				got := rsm.LastApplied()
				if got < prev {
					t.Errorf("LastApplied() went down from %d to %d", prev, got)
					return
				}
				prev = got
				if rsm.SMType() != smType || rsm.IsOnDisk() != onDisk || rsm.Sessions() != sessions {
					t.Error("SMType, IsOnDisk or Sessions changed while entries were applied")
					return
				}
				runtime.Gosched()
			}
			if prev != lastIndex {
				t.Errorf("LastApplied() = %d, above the last entry %d", prev, lastIndex)
			}
		})
	}
	started.Wait()

	for i := uint64(1); i <= lastIndex; i++ {
		entries := []proto.Entry{{Index: i, Cmd: makeCmd("k", "v")}}
		if err := rsm.Apply(entries, make([]sm.Result, 1)); err != nil {
			t.Errorf("Apply(%d) = %v", i, err)
			break
		}
	}
	done.Wait()
	if got := rsm.LastApplied(); got != lastIndex {
		t.Errorf("LastApplied() = %d after the last Apply, want %d", got, lastIndex)
	}
}
