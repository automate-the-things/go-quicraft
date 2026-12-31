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

// Package applyorder fails a test when one of its state machines saw a
// duplicate, backward or replayed apply, and encodes the put command those
// state machines read. The host, e2e and raft integration suites share it
// instead of each holding a copy.
package applyorder

import (
	"encoding/binary"
	"fmt"
	"strings"
	"sync"
	"testing"
)

// maxShown is how many violations a failure message lists; the message always
// gives the total.
const maxShown = 20

// violations collects the breaches seen by any state machine in the test
// binary. The state machines are driven by engine goroutines that have no
// *testing.T, so a breach is parked here and surfaced by the cleanup that
// Assert installs. The suites that use this package never run tests in
// parallel, so one sink for each test binary is unambiguous.
var violations struct {
	mu      sync.Mutex
	list    []string
	armedBy testing.TB
}

// Record parks an apply-order breach for the running test.
func Record(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	violations.mu.Lock()
	violations.list = append(violations.list, msg)
	violations.mu.Unlock()
}

// Assert arms the sink for t and installs a cleanup that fails t if any state
// machine recorded a breach while the test was running. It is idempotent:
// arming the same test twice must not discard breaches already recorded for
// it. Arming another test discards what was recorded before.
func Assert(t testing.TB) {
	t.Helper()

	violations.mu.Lock()
	if violations.armedBy == t {
		violations.mu.Unlock()
		return
	}
	violations.armedBy = t
	violations.list = nil
	violations.mu.Unlock()

	t.Cleanup(func() {
		violations.mu.Lock()
		found := violations.list
		violations.list = nil
		violations.armedBy = nil
		violations.mu.Unlock()
		if len(found) == 0 {
			return
		}
		shown := found[:min(len(found), maxShown)]
		t.Errorf("state machine apply-order violations (%d total):\n  %s",
			len(found), strings.Join(shown, "\n  "))
	})
}

// OpPut is the operation byte of a put command.
const OpPut byte = 1

// EncodeKVPut encodes a put command for the suites' key/value state machines:
// [op:1][keyLen:2 BigEndian][key][value].
func EncodeKVPut(key, value string) []byte {
	buf := make([]byte, 1+2+len(key)+len(value))
	buf[0] = OpPut
	binary.BigEndian.PutUint16(buf[1:3], uint16(len(key)))
	copy(buf[3:], key)
	copy(buf[3+len(key):], value)
	return buf
}
