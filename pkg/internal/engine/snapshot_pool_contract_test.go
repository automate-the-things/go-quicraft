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
	"testing"
	"time"
)

// TestByteRetryDelay_DoublesAndCaps: the retry delay is the base for the first
// failure, doubles with each further one and never exceeds the maximum, also
// when the maximum is below the base.
func TestByteRetryDelay_DoublesAndCaps(t *testing.T) {
	for _, tc := range []struct {
		base, maxDelay time.Duration
		failures       uint32
		want           time.Duration
	}{
		{time.Second, time.Minute, 0, time.Second},
		{time.Second, time.Minute, 1, time.Second},
		{time.Second, time.Minute, 2, 2 * time.Second},
		{time.Second, time.Minute, 3, 4 * time.Second},
		{time.Second, time.Minute, 7, time.Minute},
		{time.Second, time.Minute, 100, time.Minute},
		{time.Minute, time.Second, 0, time.Second},
		{time.Minute, time.Second, 3, time.Second},
	} {
		if got := byteRetryDelay(tc.base, tc.maxDelay, tc.failures); got != tc.want {
			t.Errorf("byteRetryDelay(%v, %v, %d) = %v, want %v", tc.base, tc.maxDelay, tc.failures, got, tc.want)
		}
	}
}
