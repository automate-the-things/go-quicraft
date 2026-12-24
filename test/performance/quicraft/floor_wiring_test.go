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

package quicraft_perf

import (
	"testing"

	"github.com/jeremyhahn/go-quicraft/test/performance/benchutil"
)

// TestEveryTolerantLoopIsFloored gates every loop in bench.go that counts a
// failed operation and carries on: it must hand its counts to
// benchutil.RequireFloor, or a run in which every operation failed reports no
// samples and passes clean. Each counter must also have a RecordError call
// beside it. The scan parses the file, so it needs no cluster.
func TestEveryTolerantLoopIsFloored(t *testing.T) {
	loops, err := benchutil.TolerantLoops("bench.go")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	for _, loop := range loops {
		if !loop.Recorded {
			t.Errorf("%s counts a failed operation without calling RecordError beside it: "+
				"the result's error count would miss that failure", loop.Func)
		}
		if !loop.Floored {
			t.Errorf("%s counts failed operations but never calls benchutil.RequireFloor: "+
				"a run in which every operation failed would report no samples and pass "+
				"clean", loop.Func)
		}
	}
	// Five cluster loops and the single-node concurrent loop. Fewer means the
	// scan no longer recognises them and this gate verifies nothing.
	if len(loops) < 6 {
		t.Fatalf("found only %d tolerant loop(s); there are six", len(loops))
	}
}
