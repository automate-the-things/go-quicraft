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

package applyorder

import (
	"bytes"
	"fmt"
	"strings"
	"sync"
	"testing"
)

// recorder stands in for a test: it keeps the failures and runs the cleanups
// when told to.
type recorder struct {
	testing.TB
	cleanups []func()
	errors   []string
}

func (r *recorder) Helper() {}

func (r *recorder) Cleanup(f func()) { r.cleanups = append(r.cleanups, f) }

func (r *recorder) Errorf(format string, args ...any) {
	r.errors = append(r.errors, fmt.Sprintf(format, args...))
}

// finish runs the cleanups last first, as the testing package does.
func (r *recorder) finish() {
	for i := len(r.cleanups) - 1; i >= 0; i-- {
		r.cleanups[i]()
	}
}

func TestAssertPassesWithoutViolations(t *testing.T) {
	r := &recorder{TB: t}
	Assert(r)
	r.finish()
	if len(r.errors) != 0 {
		t.Fatalf("failures = %q, want none", r.errors)
	}
}

func TestAssertFailsTheTestThatObservedTheBreach(t *testing.T) {
	first, second := &recorder{TB: t}, &recorder{TB: t}

	Assert(first)
	Record("index %d after %d", 4, 7)
	first.finish()
	Assert(second)
	second.finish()

	want := "state machine apply-order violations (1 total):\n  index 4 after 7"
	if len(first.errors) != 1 || first.errors[0] != want {
		t.Fatalf("failures = %q, want exactly %q", first.errors, want)
	}
	if len(second.errors) != 0 {
		t.Fatalf("the next test failed with %q, want none", second.errors)
	}
}

func TestAssertTwiceKeepsWhatWasRecorded(t *testing.T) {
	r := &recorder{TB: t}
	Assert(r)
	Record("breach")
	Assert(r)
	if len(r.cleanups) != 1 {
		t.Fatalf("%d cleanups installed, want 1", len(r.cleanups))
	}
	r.finish()
	if len(r.errors) != 1 {
		t.Fatalf("failures = %q, want one", r.errors)
	}
}

func TestAssertByAnotherTestStartsEmpty(t *testing.T) {
	first, second := &recorder{TB: t}, &recorder{TB: t}
	Assert(first)
	Record("seen by the first")
	Assert(second)
	Record("seen by the second")
	second.finish()
	first.finish()

	if len(second.errors) != 1 || strings.Contains(second.errors[0], "first") {
		t.Fatalf("second failures = %q, want only its own breach", second.errors)
	}
	if len(first.errors) != 0 {
		t.Fatalf("first failures = %q, want none", first.errors)
	}
}

func TestFailureListsAtMostTwentyAndGivesTheTotal(t *testing.T) {
	r := &recorder{TB: t}
	Assert(r)
	var wg sync.WaitGroup
	for range maxShown + 5 {
		wg.Go(func() { Record("breach") })
	}
	wg.Wait()
	r.finish()
	if len(r.errors) != 1 {
		t.Fatalf("failures = %q, want one", r.errors)
	}
	if !strings.Contains(r.errors[0], "(25 total)") {
		t.Errorf("message %q does not give the total of 25", r.errors[0])
	}
	if got := strings.Count(r.errors[0], "\n  breach"); got != 20 {
		t.Errorf("%d breaches listed, want 20", got)
	}
}

func TestEncodeKVPut(t *testing.T) {
	long := strings.Repeat("k", 0x0102)
	for _, tc := range []struct {
		name, key, value string
		want             []byte
	}{
		{"key and value", "ab", "xyz", []byte("\x01\x00\x02abxyz")},
		{"empty value", "ab", "", []byte("\x01\x00\x02ab")},
		{"both empty", "", "", []byte("\x01\x00\x00")},
		{"two-byte key length", long, "v", []byte("\x01\x01\x02" + long + "v")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := EncodeKVPut(tc.key, tc.value); !bytes.Equal(got, tc.want) {
				t.Fatalf("EncodeKVPut = %q, want %q", got, tc.want)
			}
		})
	}
}
