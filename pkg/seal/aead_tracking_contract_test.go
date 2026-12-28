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

package seal

import (
	"errors"
	"sync"
	"testing"
	"time"
)

// contractRunTimeout bounds every wait of the contract tests.
const contractRunTimeout = 60 * time.Second

// contractRunTogether runs fn(0) to fn(n-1) on n goroutines released at the
// same moment, and fails the test when they do not all return in time.
func contractRunTogether(t *testing.T, what string, n int, fn func(i int)) {
	t.Helper()
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			fn(i)
		}()
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	close(start)
	timer := time.NewTimer(contractRunTimeout)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		t.Fatalf("%s: the %d goroutines did not all return within %v", what, n, contractRunTimeout)
	}
}

// TestInvocationCounter_ConcurrentAtLimit pins that the limit is exact under
// contention: refused increments neither consume budget nor stay counted.
func TestInvocationCounter_ConcurrentAtLimit(t *testing.T) {
	const (
		limit   = 100
		callers = 1000
	)
	ic := NewInvocationCounter(true, limit, 0)
	errs := make([]error, callers)
	contractRunTogether(t, "Increment", callers, func(i int) { errs[i] = ic.Increment() })

	var accepted, refused int
	for i, err := range errs {
		switch {
		case err == nil:
			accepted++
		case errors.Is(err, ErrInvocationLimitExceeded):
			refused++
		default:
			t.Fatalf("Increment by caller %d = %v, want nil or ErrInvocationLimitExceeded", i, err)
		}
	}
	if accepted != limit || refused != callers-limit {
		t.Fatalf("accepted %d and refused %d increments, want %d and %d", accepted, refused, limit, callers-limit)
	}
	if got := ic.Count(); got != limit {
		t.Fatalf("Count() = %d after the refusals, want %d", got, limit)
	}
}

// TestInvocationCounter_ThresholdBoundary pins that a threshold of 100 percent
// asks for a rotation at the limit and not one invocation earlier, and that a
// threshold below one percent is kept rather than replaced by the default.
func TestInvocationCounter_ThresholdBoundary(t *testing.T) {
	const limit = 1000

	full := NewInvocationCounter(true, limit, 100)
	if got := full.GetRotationThreshold(); got != 100 {
		t.Fatalf("GetRotationThreshold() = %v, want 100", got)
	}
	full.Seed(limit - 1)
	if full.ShouldRotate() {
		t.Fatalf("ShouldRotate() = true at %d of %d with a threshold of 100", limit-1, limit)
	}
	if err := full.Increment(); err != nil {
		t.Fatalf("Increment to the limit: %v", err)
	}
	if !full.ShouldRotate() {
		t.Fatalf("ShouldRotate() = false at %d of %d with a threshold of 100", limit, limit)
	}

	if got := NewInvocationCounter(true, limit, 0.5).GetRotationThreshold(); got != 0.5 {
		t.Fatalf("GetRotationThreshold() = %v, want the configured 0.5", got)
	}
}

// TestNonceTracker_ConcurrentCrossCeiling pins that goroutines crossing the
// ceiling together leave exactly the ceiling retained, and that each retained
// nonce is still refused on a repeat.
func TestNonceTracker_ConcurrentCrossCeiling(t *testing.T) {
	const (
		ceiling = 10
		callers = 200
	)
	nt := NewNonceTracker(true)
	nt.SetMaxTrackedNonces(ceiling)
	errs := make([]error, callers)
	contractRunTogether(t, "CheckAndRecordNonce", callers, func(i int) {
		errs[i] = nt.CheckAndRecordNonce(nonceN(uint64(i)))
	})
	for i, err := range errs {
		if err != nil {
			t.Fatalf("CheckAndRecordNonce of distinct nonce %d = %v, want nil", i, err)
		}
	}

	if got := nt.Count(); got != ceiling {
		t.Fatalf("Count() = %d, want the ceiling %d", got, ceiling)
	}
	if !nt.Saturated() {
		t.Fatal("Saturated() = false after the ceiling was crossed")
	}
	retained := 0
	for i := range callers {
		nonce := nonceN(uint64(i))
		if !nt.Contains(nonce) {
			continue
		}
		retained++
		if err := nt.CheckAndRecordNonce(nonce); !errors.Is(err, ErrNonceReuse) {
			t.Fatalf("repeat of retained nonce %d = %v, want ErrNonceReuse", i, err)
		}
	}
	if retained != ceiling {
		t.Fatalf("%d nonces are retained, want %d", retained, ceiling)
	}
}

// TestNonceTracking_SaturatedStillRejectsRetained pins that saturation stops
// admission only: what the tracker holds is still checked, and the nonce that
// crossed the ceiling is accepted again because it was never recorded.
func TestNonceTracking_SaturatedStillRejectsRetained(t *testing.T) {
	const ceiling = 2
	nt := NewNonceTracker(true)
	nt.SetMaxTrackedNonces(ceiling)
	for n := range uint64(ceiling + 1) {
		if err := nt.CheckAndRecordNonce(nonceN(n)); err != nil {
			t.Fatalf("first use of nonce %d = %v, want nil", n, err)
		}
	}
	if !nt.Saturated() {
		t.Fatal("Saturated() = false after the ceiling was crossed")
	}
	for n, want := range []error{ErrNonceReuse, ErrNonceReuse, nil} {
		if err := nt.CheckAndRecordNonce(nonceN(uint64(n))); !errors.Is(err, want) {
			t.Fatalf("second use of nonce %d = %v, want %v", n, err, want)
		}
	}
	if got := nt.Count(); got != ceiling {
		t.Fatalf("Count() = %d, want %d", got, ceiling)
	}
}
