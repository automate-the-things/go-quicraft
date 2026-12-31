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

package supervise

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// superviseWaited returns a channel closed once wg.Wait returns.
func superviseWaited(wg *sync.WaitGroup) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	return done
}

// TestSupervise_WaitGroupCoversPendingRestart: the wait group counts a worker
// whose goroutine a Goexit ended for the whole restart wait and for the run
// after it, so a shutdown that waits on the group cannot overtake a restart.
func TestSupervise_WaitGroupCoversPendingRestart(t *testing.T) {
	var (
		wg      sync.WaitGroup
		runs    atomic.Int32
		stopC   = make(chan struct{})
		exiting = make(chan struct{})
		second  = make(chan struct{})
		release = make(chan struct{})
	)
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(func() {
		close(stopC)
		releaseOnce()
	})
	Supervise(&wg, stopC, func() {
		if runs.Add(1) == 1 {
			close(exiting)
			runtime.Goexit()
		}
		close(second)
		<-release
	}, nil)

	await(t, exiting, "the first run never started")
	waited := superviseWaited(&wg)
	select {
	case <-waited:
		t.Fatal("the wait group was released while the restart was pending")
	case <-time.After(RestartDelay + 50*time.Millisecond):
	}
	await(t, second, "the loop was not restarted after its Goexit")
	select {
	case <-waited:
		t.Fatal("the wait group was released while the restarted loop was running")
	default:
	}
	releaseOnce()
	await(t, waited, "the wait group was not released after the restarted loop returned")
}

// TestSupervise_StoppedNotCalledOnNormalReturn: stopped stands in for a
// restart that a stop prevented. A loop that returns normally has signaled its
// own completion, so stopped is not called for it, whether or not stopC is
// closed by then.
func TestSupervise_StoppedNotCalledOnNormalReturn(t *testing.T) {
	for name, stopFirst := range map[string]bool{"running": false, "stopping": true} {
		t.Run(name, func(t *testing.T) {
			var (
				wg            sync.WaitGroup
				runs, stopped atomic.Int32
				stopC         = make(chan struct{})
			)
			if stopFirst {
				close(stopC)
			} else {
				t.Cleanup(func() { close(stopC) })
			}
			Supervise(&wg, stopC, func() { runs.Add(1) }, func() { stopped.Add(1) })
			await(t, superviseWaited(&wg), "the wait group was not released after a normal return")
			if n := runs.Load(); n != 1 {
				t.Errorf("the loop ran %d times, want 1", n)
			}
			if n := stopped.Load(); n != 0 {
				t.Errorf("stopped was called %d times after a normal return, want 0", n)
			}
		})
	}
}
