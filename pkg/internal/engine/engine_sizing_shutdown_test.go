package engine

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
)

// TestEngineSizing_ApplyQueueCapacity checks the documented apply queue size:
// max(CommitCBufferSize*4, 256), with 0 taken as 64.
func TestEngineSizing_ApplyQueueCapacity(t *testing.T) {
	for _, tc := range []struct{ size, want int }{
		{0, 256}, {16, 256}, {64, 256}, {65, 260}, {1000, 4000},
	} {
		t.Run(fmt.Sprint(tc.size), func(t *testing.T) {
			cfg := newTestHostConfig()
			cfg.NumWorkers = 3
			cfg.CommitCBufferSize = tc.size
			e := NewEngine(cfg, newTestLogDB(), newTestSender(), nil, nil, nil)
			if len(e.applyCs) != 3 {
				t.Fatalf("len(applyCs) = %d, want 3", len(e.applyCs))
			}
			for i, c := range e.applyCs {
				if cap(c) != tc.want {
					t.Fatalf("CommitCBufferSize %d: cap(applyCs[%d]) = %d, want %d",
						tc.size, i, cap(c), tc.want)
				}
			}
		})
	}
}

// TestEngineSizing_SnapshotPoolWorkers checks the documented snapshot pool
// size: max(NumWorkers/2, 2).
func TestEngineSizing_SnapshotPoolWorkers(t *testing.T) {
	for _, tc := range []struct {
		workers uint64
		want    int
	}{
		{1, 2}, {4, 2}, {6, 3}, {16, 8},
	} {
		t.Run(fmt.Sprint(tc.workers), func(t *testing.T) {
			cfg := newTestHostConfig()
			cfg.NumWorkers = tc.workers
			e := NewEngine(cfg, newTestLogDB(), newTestSender(), nil, nil, nil)
			if got := int(e.snapshots.workers); got != tc.want {
				t.Fatalf("NumWorkers %d: snapshot workers = %d, want %d", tc.workers, got, tc.want)
			}
		})
	}
}

func chanClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

func waitClosed(t *testing.T, name string, c <-chan struct{}) {
	t.Helper()
	select {
	case <-c:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not close", name)
	}
}

// TestEngineShutdownOrder_StopRunsItsStepsInOrder holds one extra count on
// each tier's wait group and releases them one at a time: each tier's stop
// channel closes only after the tier before it has finished, the listener
// dispatcher stops last, and Stop returns only after the listener tier exits.
func TestEngineShutdownOrder_StopRunsItsStepsInOrder(t *testing.T) {
	cfg := newTestHostConfig()
	e := NewEngine(cfg, newTestLogDB(), newTestSender(), nil, nil, nil)
	e.Start()
	node := NewNode(nil, nil, nil, config.Config{ShardID: 1, ReplicaID: 1}, nil, "", nil)
	e.LoadNode(node)

	type tier struct {
		name  string
		wg    *sync.WaitGroup
		stopC <-chan struct{}
		once  sync.Once
	}
	tiers := []*tier{
		{name: "step", wg: &e.stepWg, stopC: e.stepStopC},
		{name: "commit", wg: &e.commitWg, stopC: e.commitStopC},
		{name: "apply", wg: &e.applyWg, stopC: e.applyStopC},
		{name: "snapshot", wg: &e.snapshotWg, stopC: e.snapshotStopC},
		{name: "listener", wg: &e.listenerWg, stopC: e.listeners.stopC},
	}
	for _, tr := range tiers {
		tr.wg.Add(1)
	}
	release := func(tr *tier) { tr.once.Do(tr.wg.Done) }
	done := make(chan struct{})
	t.Cleanup(func() {
		for _, tr := range tiers {
			release(tr)
		}
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("Stop did not return after every count was released")
		}
	})

	go func() {
		e.Stop()
		close(done)
	}()

	// Every later tier, and Stop itself, must still be waiting.
	checkOpen := func(held int) {
		t.Helper()
		time.Sleep(20 * time.Millisecond)
		for _, later := range tiers[held+1:] {
			if chanClosed(later.stopC) {
				t.Fatalf("%s stop channel closed while the %s count is held",
					later.name, tiers[held].name)
			}
		}
		if chanClosed(done) {
			t.Fatalf("Stop returned while the %s count is held", tiers[held].name)
		}
	}

	waitClosed(t, "step stop channel", e.stepStopC)
	if !node.IsStopped() {
		t.Fatal("step workers were stopped before the loaded node")
	}
	for i, tr := range tiers {
		if i > 0 {
			waitClosed(t, tr.name+" stop channel", tr.stopC)
		}
		checkOpen(i)
		release(tr)
	}
	waitClosed(t, "Stop", done)
}
