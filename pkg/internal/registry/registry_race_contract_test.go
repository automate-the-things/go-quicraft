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

package registry

import (
	"sync"
	"testing"
)

// TestCompareAndRemoveRacesRegister: rolling back a speculative address never
// undoes the committed address registered at the same moment, whichever of the
// two runs first, and the member count stays exact.
func TestCompareAndRemoveRacesRegister(t *testing.T) {
	const (
		rounds    = 10_000
		spec      = "spec"
		committed = "committed"
	)
	tests := map[string]func(*Registry){
		"CompareAndRemove":   func(r *Registry) { r.CompareAndRemove(1, 2, spec) },
		"CompareAndRegister": func(r *Registry) { r.CompareAndRegister(1, 2, spec, "prior") },
	}
	for name, rollback := range tests {
		t.Run(name, func(t *testing.T) {
			r := NewRegistry()
			for round := range rounds {
				r.Register(1, 2, spec)
				start := make(chan struct{})
				var wg sync.WaitGroup
				wg.Go(func() {
					<-start
					rollback(r)
				})
				wg.Go(func() {
					<-start
					r.Register(1, 2, committed)
				})
				close(start)
				wg.Wait()

				got, err := r.Resolve(1, 2)
				if err != nil {
					t.Fatalf("round %d: Resolve = %v, want the committed address", round, err)
				}
				if got != committed {
					t.Fatalf("round %d: Resolve = %q, want %q", round, got, committed)
				}
				if n := r.Count(); n != 1 {
					t.Fatalf("round %d: Count = %d, want 1", round, n)
				}
			}
		})
	}
}
