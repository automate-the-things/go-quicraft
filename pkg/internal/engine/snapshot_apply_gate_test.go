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
	"context"
	"errors"
	"io"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/rsm"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// The tests in this file pin the apply rule of docs/state-machines
// (engineering.md, "Concurrency" and, under "The RSM adapter", "Snapshots"):
// through the snapshot pool's real
// saveSnapshot path, no entry reaches Update while the consistent point is
// captured (a regular state machine's whole SaveSnapshot, a concurrent or
// on-disk state machine's PrepareSnapshot), and on the concurrent and on-disk
// tiers applies resume while SaveSnapshot streams.
//
// Two mechanisms hold applies during the capture: the engine's saving gate,
// which parks the apply worker before it calls into the adapter, and the
// adapter's apply lock, which the capture holds and every Apply takes. The
// apply worker's path meets both, so a held entry alone does not prove the
// gate: the worker test also observes the worker parked in the gate's wait.
// A direct Apply that bypasses the gate probes the lock on its own.

const (
	// applyGateDeadline bounds every wait for something that must happen.
	applyGateDeadline = 10 * time.Second
	// applyGateQuiet is how long an entry is watched for NOT reaching Update
	// while the capture is held.
	applyGateQuiet = 150 * time.Millisecond
)

const (
	gateStepPrepare = "prepare"
	gateStepSave    = "save"
)

// snapshotGateSM is the user state shared by the three tiers below. It
// reports every index Update applies and blocks once in the named snapshot
// step until released.
type snapshotGateSM struct {
	blockIn string
	applied chan uint64
	entered chan struct{}
	release chan struct{}

	enterOnce   sync.Once
	releaseOnce sync.Once
}

func newSnapshotGateSM(blockIn string) *snapshotGateSM {
	return &snapshotGateSM{
		blockIn: blockIn,
		applied: make(chan uint64, 64),
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (g *snapshotGateSM) block(step string) error {
	if step != g.blockIn {
		return nil
	}
	g.enterOnce.Do(func() { close(g.entered) })
	select {
	case <-g.release:
		return nil
	case <-time.After(applyGateDeadline):
		return errors.New("snapshot step was never released")
	}
}

func (g *snapshotGateSM) unblock() { g.releaseOnce.Do(func() { close(g.release) }) }

func (g *snapshotGateSM) update(entries []sm.Entry, results []sm.Result) error {
	for i, e := range entries {
		results[i] = sm.Result{Value: e.Index}
		g.applied <- e.Index
	}
	return nil
}

func (g *snapshotGateSM) write(w io.Writer) error {
	_, err := w.Write([]byte{1})
	return err
}

// gateRegularSM is the tier 0 form: its SaveSnapshot is the capture.
type gateRegularSM struct{ g *snapshotGateSM }

func (s *gateRegularSM) Update(_ context.Context, e []sm.Entry, r []sm.Result) error {
	return s.g.update(e, r)
}

func (s *gateRegularSM) Lookup(context.Context, interface{}) (interface{}, error) { return nil, nil }

func (s *gateRegularSM) SaveSnapshot(_ context.Context, w io.Writer, _ <-chan struct{}) error {
	if err := s.g.block(gateStepSave); err != nil {
		return err
	}
	return s.g.write(w)
}

func (s *gateRegularSM) RecoverFromSnapshot(_ context.Context, r io.Reader, _ <-chan struct{}) error {
	_, err := io.Copy(io.Discard, r)
	return err
}

func (s *gateRegularSM) Close(context.Context) error { return nil }

// gateConcurrentSM is the tier 1 form: PrepareSnapshot is the capture.
type gateConcurrentSM struct{ g *snapshotGateSM }

func (s *gateConcurrentSM) Update(_ context.Context, e []sm.Entry, r []sm.Result) error {
	return s.g.update(e, r)
}

func (s *gateConcurrentSM) Lookup(context.Context, interface{}) (interface{}, error) {
	return nil, nil
}

func (s *gateConcurrentSM) PrepareSnapshot() (interface{}, error) {
	return nil, s.g.block(gateStepPrepare)
}

func (s *gateConcurrentSM) SaveSnapshot(_ context.Context, _ interface{}, w io.Writer, _ <-chan struct{}) error {
	if err := s.g.block(gateStepSave); err != nil {
		return err
	}
	return s.g.write(w)
}

func (s *gateConcurrentSM) RecoverFromSnapshot(_ context.Context, r io.Reader, _ <-chan struct{}) error {
	_, err := io.Copy(io.Discard, r)
	return err
}

func (s *gateConcurrentSM) Close(context.Context) error { return nil }

// gateDiskSM is the tier 2 form: Sync and PrepareSnapshot are the capture.
type gateDiskSM struct{ gateConcurrentSM }

func (s *gateDiskSM) Open(context.Context, string, <-chan struct{}) (uint64, error) { return 0, nil }

func (s *gateDiskSM) Sync() error { return nil }

// applyGateHarness runs one shard's adapter behind a real apply worker and a
// real snapshot pool.
type applyGateHarness struct {
	t       *testing.T
	user    *snapshotGateSM
	adapter *rsm.StateMachine
	node    *Node
	pool    *snapshotPool
	applyC  chan *applyItem
	items   *sync.Pool
}

func newApplyGateHarness(t *testing.T, tier string, user *snapshotGateSM) *applyGateHarness {
	t.Helper()
	var createFn sm.CreateFunc
	switch tier {
	case "regular":
		createFn = sm.NewCreateFunc(func(uint64, uint64) sm.StateMachine { return &gateRegularSM{g: user} })
	case "concurrent":
		createFn = sm.NewConcurrentCreateFunc(func(uint64, uint64) sm.ConcurrentStateMachine {
			return &gateConcurrentSM{g: user}
		})
	case "disk":
		createFn = sm.NewDiskCreateFunc(func(uint64, uint64) sm.DiskStateMachine {
			return &gateDiskSM{gateConcurrentSM{g: user}}
		})
	default:
		t.Fatalf("unknown tier %q", tier)
	}
	adapter, err := rsm.NewStateMachine(1, 1, createFn, t.TempDir(),
		proto.SessionPolicy{MaxTotalSessions: 16, MaxResponsesPerSession: 16}, nil, false)
	if err != nil {
		t.Fatalf("NewStateMachine = %v", err)
	}
	stopC := make(chan struct{})
	if adapter.IsOnDisk() {
		if _, err := adapter.Open(stopC); err != nil {
			t.Fatalf("Open = %v", err)
		}
	}
	cfg := config.Config{ShardID: 1, ReplicaID: 1}
	cfg.SetDefaults()
	node := NewNode(nil, adapter, nil, cfg, adapter, t.TempDir(), nil)

	applyC := make(chan *applyItem, 16)
	items := &sync.Pool{New: func() interface{} { return &applyItem{} }}
	var wg sync.WaitGroup
	aw := newApplyWorker(0, applyC, items, 4, &wg, nil, nil, NewWorkSignal(1), stopC, nil)
	runDone := make(chan struct{})
	go func() {
		aw.run()
		close(runDone)
	}()
	t.Cleanup(func() {
		user.unblock()
		close(stopC)
		<-runDone
		wg.Wait()
		_ = adapter.Close()
	})
	return &applyGateHarness{
		t:       t,
		user:    user,
		adapter: adapter,
		node:    node,
		pool:    newSnapshotPool(1, newSnapshotTestLogDB(), nil, nil, nil, stopC, nil),
		applyC:  applyC,
		items:   items,
	}
}

// feed hands entry idx to the apply worker, as the commit path does.
func (h *applyGateHarness) feed(idx uint64) {
	h.node.commitPending.Store(true)
	item := h.items.Get().(*applyItem)
	item.update = proto.Update{
		ShardID:          1,
		CommittedEntries: []proto.Entry{{Term: 1, Index: idx, Cmd: []byte("c")}},
	}
	item.node = h.node
	h.applyC <- item
}

// applyDirect applies entry idx through the adapter, bypassing the engine
// gate, and returns once the applying goroutine runs: it returns that
// goroutine's id, and the error arrives on the returned channel.
func (h *applyGateHarness) applyDirect(idx uint64) (string, <-chan error) {
	idC := make(chan string, 1)
	errC := make(chan error, 1)
	go func() {
		idC <- goroutineID()
		errC <- h.adapter.Apply([]proto.Entry{{Term: 1, Index: idx, Cmd: []byte("c")}}, make([]sm.Result, 1))
	}()
	return <-idC, errC
}

// applyWaitsOnGuard reports whether goroutine id is parked on a sync lock
// taken inside the adapter's lockApply: applyMu (sync.Mutex) on the
// concurrent and on-disk tiers, readGuard (sync.RWMutex) on the regular
// tier. Both the parked state and the lockApply frame are required, so a
// goroutine that has not reached Apply yet does not count.
func applyWaitsOnGuard(id string) bool {
	stack := goroutineStack(id)
	if len(stack) == 0 || !strings.HasPrefix(stack[0], "goroutine "+id+" [sync.") {
		return false
	}
	for _, line := range stack[1:] {
		if strings.Contains(line, "(*StateMachine).lockApply") {
			return true
		}
	}
	return false
}

func (h *applyGateHarness) awaitApplied(idx uint64, what string) {
	h.t.Helper()
	select {
	case got := <-h.user.applied:
		if got != idx {
			h.t.Fatalf("%s: Update applied index %d, want %d", what, got, idx)
		}
	case <-time.After(applyGateDeadline):
		h.t.Fatalf("%s: entry %d did not reach Update within %v", what, idx, applyGateDeadline)
	}
}

func (h *applyGateHarness) expectNotApplied(what string) {
	h.t.Helper()
	select {
	case got := <-h.user.applied:
		h.t.Fatalf("%s: entry %d reached Update while the snapshot capture was held", what, got)
	case <-time.After(applyGateQuiet):
	}
}

// applyFirst applies entry 1 and waits for the adapter's applied index, which
// saveSnapshot reads before it sets the gate.
func (h *applyGateHarness) applyFirst() {
	h.t.Helper()
	h.feed(1)
	h.awaitApplied(1, "first entry")
	waitFor(h.t, applyGateDeadline, time.Millisecond, "adapter applied index reaches 1",
		func() bool { return h.adapter.LastApplied() == 1 })
}

// startSave runs saveSnapshot and waits until the user state machine is
// blocked in its snapshot step.
func (h *applyGateHarness) startSave() <-chan error {
	h.t.Helper()
	errC := make(chan error, 1)
	go func() {
		index, err := h.pool.saveSnapshot(snapshotRequest{shardID: 1, replicaID: 1, node: h.node, save: true})
		if err == nil && index != 1 {
			err = errors.New("snapshot index is not the applied index 1")
		}
		errC <- err
	}()
	select {
	case <-h.user.entered:
	case err := <-errC:
		h.t.Fatalf("saveSnapshot returned %v before the %s step was reached", err, h.user.blockIn)
	case <-time.After(applyGateDeadline):
		h.t.Fatalf("saveSnapshot did not reach the %s step within %v", h.user.blockIn, applyGateDeadline)
	}
	return errC
}

func (h *applyGateHarness) awaitSave(errC <-chan error) {
	h.t.Helper()
	select {
	case err := <-errC:
		if err != nil {
			h.t.Fatalf("saveSnapshot = %v", err)
		}
	case <-time.After(applyGateDeadline):
		h.t.Fatalf("saveSnapshot did not return within %v of the release", applyGateDeadline)
	}
}

// captureStep is the step each tier's capture blocks in.
var captureStep = map[string]string{
	"regular":    gateStepSave,
	"concurrent": gateStepPrepare,
	"disk":       gateStepPrepare,
}

// applySleepers returns the ids of the goroutines asleep in the gate wait of
// runShardApply, its only time.Sleep.
func applySleepers() map[string]bool {
	buf := make([]byte, 1<<16)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	ids := map[string]bool{}
	for _, g := range strings.Split(string(buf), "\n\n") {
		id := strings.Fields(g)[1]
		if goroutineSleepingIn(id, "runShardApply") {
			ids[id] = true
		}
	}
	return ids
}

// TestApplyGate_CaptureHoldsWorkerApplies: an entry the apply worker receives
// while the capture is held reaches Update only after the release, and the
// engine's saving gate holds it: the worker is parked in the gate's wait in
// runShardApply, not blocked on the adapter's apply lock, which the capture
// also holds and which alone would keep the entry from Update.
func TestApplyGate_CaptureHoldsWorkerApplies(t *testing.T) {
	for _, tier := range []string{"regular", "concurrent", "disk"} {
		t.Run(tier, func(t *testing.T) {
			user := newSnapshotGateSM(captureStep[tier])
			h := newApplyGateHarness(t, tier, user)
			h.applyFirst()

			saveC := h.startSave()
			if !h.node.IsSaving() {
				t.Fatal("the apply gate is not set while the snapshot capture runs")
			}
			// Sleepers left by earlier tests are not this harness's worker.
			before := applySleepers()
			h.feed(2)
			waitFor(t, applyGateDeadline, time.Millisecond,
				"the apply worker did not park in the saving gate's wait while the capture was held",
				func() bool {
					for id := range applySleepers() {
						if !before[id] {
							return true
						}
					}
					return false
				})
			h.expectNotApplied("apply worker")

			user.unblock()
			h.awaitApplied(2, "apply worker after the release")
			h.awaitSave(saveC)
		})
	}
}

// TestApplyGate_CaptureHoldsDirectApplies: an Apply that does not pass the
// engine gate is held by the adapter's own apply lock until the capture ends.
func TestApplyGate_CaptureHoldsDirectApplies(t *testing.T) {
	for _, tier := range []string{"regular", "concurrent", "disk"} {
		t.Run(tier, func(t *testing.T) {
			user := newSnapshotGateSM(captureStep[tier])
			h := newApplyGateHarness(t, tier, user)
			h.applyFirst()

			saveC := h.startSave()
			id, applyC := h.applyDirect(2)
			waitFor(t, applyGateDeadline, time.Millisecond, "the direct Apply did not wait on the adapter's apply guards while the capture was held", func() bool { return applyWaitsOnGuard(id) })
			h.expectNotApplied("direct Apply")

			user.unblock()
			h.awaitApplied(2, "direct Apply after the release")
			select {
			case err := <-applyC:
				if err != nil {
					t.Fatalf("Apply = %v", err)
				}
			case <-time.After(applyGateDeadline):
				t.Fatalf("Apply did not return within %v", applyGateDeadline)
			}
			h.awaitSave(saveC)
		})
	}
}

// TestApplyGate_StreamDoesNotHoldApplies: on the concurrent and on-disk tiers
// a SaveSnapshot blocked after its prepare step does not hold applies, as the
// documents state (applies resume while SaveSnapshot streams).
func TestApplyGate_StreamDoesNotHoldApplies(t *testing.T) {
	for _, tier := range []string{"concurrent", "disk"} {
		t.Run(tier, func(t *testing.T) {
			user := newSnapshotGateSM(gateStepSave)
			h := newApplyGateHarness(t, tier, user)
			h.applyFirst()

			saveC := h.startSave()
			if h.node.IsSaving() {
				t.Fatal("the apply gate is still set while SaveSnapshot streams")
			}
			h.feed(2)
			h.awaitApplied(2, "apply worker while SaveSnapshot streams")

			user.unblock()
			h.awaitSave(saveC)
		})
	}
}
