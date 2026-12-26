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

package supervise

import (
	"testing"
	"time"
)

// TestDiagnosticWorker_NoStrandedRecord: a record submitted while the worker
// is giving itself up still runs, with no later submission to start the worker
// again. In each round record A starts the goroutine that submits record B, so
// that B arrives at about the time the worker finds its queue empty. Each round
// waits at most boundedWait for B; a B that has run by the time the timer is
// seen to fire passes the round. A short run makes fewer rounds.
func TestDiagnosticWorker_NoStrandedRecord(t *testing.T) {
	rounds := 10_000
	if testing.Short() {
		rounds = 1_000
	}
	w := newDiagnosticWorker(2)
	timer := time.NewTimer(boundedWait)
	defer timer.Stop()
	for i := range rounds {
		ran := make(chan struct{})
		w.submit(func() {
			go w.submit(func() { close(ran) })
		})
		timer.Reset(boundedWait)
		select {
		case <-ran:
		case <-timer.C:
			// Both channels may have been ready; ran decides.
			select {
			case <-ran:
			default:
				t.Fatalf("round %d: the record submitted while the worker was ending did not run within %v (worker running %v, %d queued, %d dropped)",
					i, boundedWait, w.running.Load(), len(w.queue), w.dropped.Load())
			}
		}
	}
	if d := w.dropped.Load(); d != 0 {
		t.Fatalf("dropped = %d, want 0", d)
	}
}
