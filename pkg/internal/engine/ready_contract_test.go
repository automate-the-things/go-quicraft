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

package engine

import (
	"runtime"
	"sync"
	"testing"
)

// TestReadyMap_SetDuringSwapNeverLost: every shard set while the owner swaps
// is returned by one of the swaps.
func TestReadyMap_SetDuringSwapNeverLost(t *testing.T) {
	const writers, perWriter = 8, 2000
	r := NewReadyMap()
	seen := make(map[uint64]struct{}, writers*perWriter)
	collect := func() {
		for id := range r.Swap() {
			seen[id] = struct{}{}
		}
	}

	var wg sync.WaitGroup
	for w := range uint64(writers) {
		wg.Go(func() {
			for i := range uint64(perWriter) {
				r.Set(w*perWriter + i)
				if i%16 == 0 {
					runtime.Gosched()
				}
			}
		})
	}
	written := make(chan struct{})
	go func() {
		wg.Wait()
		close(written)
	}()
	for writing := true; writing; {
		select {
		case <-written:
			writing = false
		default:
			collect()
		}
	}
	collect()

	if len(seen) != writers*perWriter {
		t.Fatalf("the swaps returned %d of %d shards set", len(seen), writers*perWriter)
	}
}
