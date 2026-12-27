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

//go:build quicraft_fuzz

package rsm

import "testing"

// FuzzSessionBatchShape checks that client-session entries get the same
// results in any batch shape, for random logs built from the fuzzed seed.
func FuzzSessionBatchShape(f *testing.F) {
	for _, seed := range []int64{0, 1, 42, 1471, -7} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, seed int64) {
		checkRandomSessionLog(t, seed)
	})
}
