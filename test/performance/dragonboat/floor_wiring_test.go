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

package dragonboat_perf

import (
	"testing"

	"github.com/jeremyhahn/go-quicraft/test/performance/benchutil"
)

// TestEveryTolerantLoopIsFloored gates every tolerant loop on the floor.
//
// A benchmark loop that tolerates errors -- `errored++` or `errCount.Add(1)`
// followed by `continue` -- MUST hand its counts to benchutil.RequireFloor, or a run in
// which every operation failed reports zero samples and passes clean. The
// benchutil tests over the verdict prove the floor's arithmetic; nothing
// proved that each loop actually calls it, and the easy miss is a loop that is
// counted, logged, and never checked.
//
// The gate parses this file rather than running it, so it costs nothing and
// needs no cluster. For every function that increments an error counter, it
// requires both a RequireFloor call and a tolerable classification in the
// same function body -- the floor bounds HOW MANY errors, tolerable bounds
// WHICH, and a loop with only one of them is wrong in the other direction.
// It also requires a RecordError call beside each counter, so the result's
// error count includes every tolerated failure.
func TestEveryTolerantLoopIsFloored(t *testing.T) {
	loops, err := benchutil.TolerantLoops("dragonboat_bench.go")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	for _, loop := range loops {
		if !loop.Recorded {
			t.Errorf("%s counts a failed operation without calling RecordError beside it: "+
				"the result's error count would miss that failure", loop.Func)
		}
		if !loop.Floored {
			t.Errorf("%s counts tolerated errors but never calls benchutil.RequireFloor: "+
				"a run in which every operation failed would report no samples and pass "+
				"clean", loop.Func)
		}
		if !loop.Calls["tolerable"] {
			t.Errorf("%s counts tolerated errors without classifying them through "+
				"tolerable: a PERMANENT error would be counted as weather and the run "+
				"published at up to 20%% failures", loop.Func)
		}
	}
	// The gate must be looking at something, or a rename of the counters
	// would make it pass by checking an empty set.
	if len(loops) < 7 {
		t.Fatalf("found only %d tolerant loop(s); there are seven, so the scan is "+
			"no longer recognising them and this gate is verifying nothing", len(loops))
	}
}
