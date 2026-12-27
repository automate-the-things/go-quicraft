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

package leaderwait

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

// answer is one LeaderID result.
type answer struct {
	id    uint64
	known bool
	err   error
}

// scriptedHost gives its answers in turn and then repeats the last one.
type scriptedHost struct {
	answers []answer
	calls   int
}

func (h *scriptedHost) LeaderID(uint64) (uint64, bool, error) {
	a := h.answers[min(h.calls, len(h.answers)-1)]
	h.calls++
	return a.id, a.known, a.err
}

// recorder keeps the Fatalf message instead of ending the test.
type recorder struct {
	testing.TB
	fatal string
}

func (r *recorder) Helper() {}

func (r *recorder) Fatalf(format string, args ...any) { r.fatal = fmt.Sprintf(format, args...) }

func TestForLeaderWaitsForAKnownLeader(t *testing.T) {
	h := &scriptedHost{answers: []answer{
		{err: errors.New("shard not found")},
		{id: 2},
		{known: true},
		{id: 2, known: true},
	}}
	ForLeader(t, h, 7, 30*time.Second)
	if h.calls != len(h.answers) {
		t.Fatalf("returned after %d answers, want %d: only a known, non-zero leader ends the wait", h.calls, len(h.answers))
	}
}

func TestForLeaderFailsAtTheTimeout(t *testing.T) {
	r := &recorder{TB: t}
	ForLeader(r, &scriptedHost{answers: []answer{{}}}, 7, 20*time.Millisecond)
	if want := "timed out after 20ms waiting for leader on shard 7"; r.fatal != want {
		t.Fatalf("Fatalf message = %q, want %q", r.fatal, want)
	}
}
