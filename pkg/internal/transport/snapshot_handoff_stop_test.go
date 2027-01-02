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

package transport

import "testing"

// TestHandoffToSnapSem_TransportStopping checks that the hand-off to the
// snapshot budget refuses while the transport stops, on a connection that is
// still live: a free slot stays free, and a full budget counts no drop.
func TestHandoffToSnapSem_TransportStopping(t *testing.T) {
	_, conn := liveConn(t)
	// A transport of its own, never started: closing stopC of the one that
	// holds conn would break its Stop.
	stopping := &QUICTransport{stopC: make(chan struct{})}
	close(stopping.stopC)

	for _, tc := range []struct {
		name string
		used int
	}{
		{"free slot", 0},
		{"budget full", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			streamSem := make(chan struct{}, 1)
			snapSem := make(chan struct{}, 1)
			for range tc.used {
				snapSem <- struct{}{}
			}
			// Repeated, so that a random choice between the stop and a free
			// slot is seen.
			for i := range 200 {
				streamSem <- struct{}{}
				held := true
				if stopping.handoffToSnapSem(streamSem, snapSem, conn, &held) {
					t.Fatalf("call %d: the hand-off took a slot while the transport stops", i)
				}
				if held || len(streamSem) != 0 {
					t.Fatalf("call %d: held = %v with %d data-stream slots taken, want the slot given back", i, held, len(streamSem))
				}
			}
			if len(snapSem) != tc.used {
				t.Errorf("snapshot budget holds %d slots, want %d", len(snapSem), tc.used)
			}
			if got := stopping.snapshotStreamDrops.Load(); got != 0 {
				t.Errorf("snapshot drops = %d, want 0: a stop is not a drop at the limit", got)
			}
			if err := conn.Context().Err(); err != nil {
				t.Fatalf("the connection ended (%v), so it may have refused and not the stop", err)
			}
		})
	}
}
