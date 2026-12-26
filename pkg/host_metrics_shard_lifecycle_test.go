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

package quicraft

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// lifecycleCall is one collector call recorded by lifecycleCollector.
type lifecycleCall struct {
	method  string
	shardID uint64
}

// lifecycleCollector records, in order, the shard lifecycle calls and the
// per-shard latency samples a Host makes on its MetricsCollector. Every
// other method is the embedded no-op.
type lifecycleCollector struct {
	NoOpMetricsCollector
	mu    sync.Mutex
	calls []lifecycleCall
}

func (c *lifecycleCollector) record(method string, shardID uint64) {
	c.mu.Lock()
	c.calls = append(c.calls, lifecycleCall{method: method, shardID: shardID})
	c.mu.Unlock()
}

func (c *lifecycleCollector) RegisterShard(shardID uint64) {
	c.record("RegisterShard", shardID)
}

func (c *lifecycleCollector) UnregisterShard(shardID uint64) {
	c.record("UnregisterShard", shardID)
}

func (c *lifecycleCollector) ObserveProposalLatency(shardID uint64, _ time.Duration) {
	c.record("ObserveProposalLatency", shardID)
}

func (c *lifecycleCollector) ObserveCommitLatency(shardID uint64, _ time.Duration) {
	c.record("ObserveCommitLatency", shardID)
}

func (c *lifecycleCollector) ObserveApplyLatency(shardID uint64, _ time.Duration) {
	c.record("ObserveApplyLatency", shardID)
}

func (c *lifecycleCollector) snapshot() []lifecycleCall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]lifecycleCall(nil), c.calls...)
}

// indices returns the positions of every call to method for shardID.
func lifecycleIndices(calls []lifecycleCall, method string, shardID uint64) []int {
	var out []int
	for i, c := range calls {
		if c.method == method && c.shardID == shardID {
			out = append(out, i)
		}
	}
	return out
}

func isLatencySample(method string) bool {
	switch method {
	case "ObserveProposalLatency", "ObserveCommitLatency", "ObserveApplyLatency":
		return true
	}
	return false
}

func newMetricsLifecycleHost(t *testing.T, c MetricsCollector) *Host {
	t.Helper()
	h, err := NewHost(testHostConfig(t), WithMemoryLogDB(), WithoutTransport(), WithoutEncryption(), WithMetrics(c))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { h.Close() })
	return h
}

func startLifecycleShard(t *testing.T, h *Host, shardID uint64) {
	t.Helper()
	members := map[uint64]string{1: "127.0.0.1:5000"}
	if err := h.StartShard(members, false, testCreateFunc, testShardConfig(shardID, 1)); err != nil {
		t.Fatalf("StartShard(%d): %v", shardID, err)
	}
	waitForLeader(t, h, shardID)
}

// waitForLifecycleCall polls rc's snapshot until it holds a call to method
// for shardID, and returns that snapshot. It fails the test when ctx ends
// first.
func waitForLifecycleCall(ctx context.Context, t *testing.T, rc *lifecycleCollector, method string, shardID uint64) []lifecycleCall {
	t.Helper()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		calls := rc.snapshot()
		if len(lifecycleIndices(calls, method, shardID)) > 0 {
			return calls
		}
		select {
		case <-ctx.Done():
			t.Fatalf("no %s(%d) recorded before deadline: %v", method, shardID, ctx.Err())
			return nil
		case <-tick.C:
		}
	}
}

// TestStartShard_StopShardBeforeRegister_NoLeak checks that a StopShard which
// claims teardown after StartShard's TOCTOU check but before its member address
// registration leaves no per-shard metric series and no member address behind, that StartShard reports ErrClosed, and that a restart of the
// same shard then works.
func TestStartShard_StopShardBeforeRegister_NoLeak(t *testing.T) {
	rc := &lifecycleCollector{}
	h := newMetricsLifecycleHost(t, rc)
	const shardID = 77
	members := map[uint64]string{1: "127.0.0.1:5000"}

	var stopErr error
	testHookStartShardBeforeRegister = func(id uint64) {
		testHookStartShardBeforeRegister = nil
		stopErr = h.StopShard(id)
	}
	t.Cleanup(func() { testHookStartShardBeforeRegister = nil })

	err := h.StartShard(members, false, testCreateFunc, testShardConfig(shardID, 1))
	if stopErr != nil {
		t.Fatalf("StopShard from hook: %v", stopErr)
	}
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("StartShard = %v, want ErrClosed", err)
	}

	calls := rc.snapshot()
	regs := lifecycleIndices(calls, "RegisterShard", shardID)
	unregs := lifecycleIndices(calls, "UnregisterShard", shardID)
	if len(regs) > 0 && (len(unregs) == 0 || regs[len(regs)-1] > unregs[len(unregs)-1]) {
		t.Fatalf("RegisterShard(%d) left after the last UnregisterShard: %v", shardID, calls)
	}
	for replicaID := range members {
		if addr, rerr := h.registry.Resolve(shardID, replicaID); rerr == nil {
			t.Fatalf("replica %d still resolves to %q after StopShard", replicaID, addr)
		}
	}
	if _, ok := h.nodes.Load(uint64(shardID)); ok {
		t.Fatalf("h.nodes still holds shard %d", shardID)
	}

	startLifecycleShard(t, h, shardID)
	for replicaID, want := range members {
		addr, rerr := h.registry.Resolve(shardID, replicaID)
		if rerr != nil || addr != want {
			t.Fatalf("restart: Resolve(%d, %d) = %q, %v; want %q", shardID, replicaID, addr, rerr, want)
		}
	}
}

// shardInfoCollector calls back into the host from RegisterShard, as an
// embedder's collector may to label its series.
type shardInfoCollector struct {
	NoOpMetricsCollector
	host  atomic.Pointer[Host]
	calls atomic.Int32
}

func (c *shardInfoCollector) RegisterShard(shardID uint64) {
	if h := c.host.Load(); h != nil {
		_, _ = h.ShardInfo(shardID)
		c.calls.Add(1)
	}
}

// TestStartShard_CollectorCallsShardInfo_NoDeadlock verifies StartShard does
// not hold a nodeState lock that ShardInfo needs while it runs the embedder's
// RegisterShard.
func TestStartShard_CollectorCallsShardInfo_NoDeadlock(t *testing.T) {
	c := &shardInfoCollector{}
	h := newMetricsLifecycleHost(t, c)
	c.host.Store(h)
	const shardID = 78
	members := map[uint64]string{1: "127.0.0.1:5000"}

	done := make(chan error, 1)
	go func() {
		done <- h.StartShard(members, false, testCreateFunc, testShardConfig(shardID, 1))
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("StartShard: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("StartShard did not return within 10s: RegisterShard calling ShardInfo deadlocked")
	}
	if c.calls.Load() == 0 {
		t.Fatal("collector RegisterShard was not called")
	}
}

// pausingCollector records lifecycle calls like lifecycleCollector, and its
// first RegisterShard for shardID signals entered and then blocks until
// release is closed. leave, if not nil, is the last thing every RegisterShard
// for shardID calls.
type pausingCollector struct {
	lifecycleCollector
	shardID uint64
	once    sync.Once
	entered chan struct{}
	release chan struct{}
	leave   func()
}

func (c *pausingCollector) RegisterShard(shardID uint64) {
	if shardID == c.shardID {
		c.once.Do(func() {
			close(c.entered)
			<-c.release
		})
	}
	c.lifecycleCollector.RegisterShard(shardID)
	if shardID == c.shardID && c.leave != nil {
		c.leave()
	}
}

// countEngineLoads counts the times StartShard is about to load a shard into
// the engine, and calls then, if not nil, at that point.
func countEngineLoads(t *testing.T, then func()) *atomic.Int32 {
	t.Helper()
	var loads atomic.Int32
	testHookStartShardBeforeLoad = func(uint64) {
		loads.Add(1)
		if then != nil {
			then()
		}
	}
	t.Cleanup(func() { testHookStartShardBeforeLoad = nil })
	return &loads
}

// TestStartShard_StopShardWaitsForInFlightRegister checks that a StopShard
// which claims teardown while StartShard is inside the collector's
// RegisterShard waits on teardownShard's lifecycleMu barrier until that
// registration completes, that it then unregisters the shard once, and that the
// start reports ErrClosed, never loads the shard into the engine and leaves no
// member address.
func TestStartShard_StopShardWaitsForInFlightRegister(t *testing.T) {
	const shardID = 79
	pc := &pausingCollector{
		shardID: shardID,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	h := newMetricsLifecycleHost(t, pc)
	loads := countEngineLoads(t, nil)
	members := map[uint64]string{1: "127.0.0.1:5000"}
	var releaseOnce sync.Once
	releaseRegister := func() { releaseOnce.Do(func() { close(pc.release) }) }
	t.Cleanup(releaseRegister)

	startDone := make(chan error, 1)
	go func() {
		startDone <- h.StartShard(members, false, testCreateFunc, testShardConfig(shardID, 1))
	}()
	select {
	case <-pc.entered:
	case err := <-startDone:
		t.Fatalf("StartShard returned %v before RegisterShard(%d) was called", err, shardID)
	case <-time.After(10 * time.Second):
		t.Fatalf("RegisterShard(%d) not called within 10s", shardID)
	}
	v, ok := h.nodes.Load(uint64(shardID))
	if !ok {
		t.Fatalf("h.nodes does not hold shard %d while RegisterShard runs", shardID)
	}
	ns := v.(*nodeState)

	stopDone := make(chan error, 1)
	go func() { stopDone <- h.StopShard(shardID) }()

	// Wait until StopShard has claimed teardown, so it is past its stopped
	// CAS and heading for the barrier, then give it time to (wrongly) finish.
	deadline := time.Now().Add(10 * time.Second)
	for !ns.stopped.Load() {
		if time.Now().After(deadline) {
			t.Fatal("StopShard did not claim teardown within 10s")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case err := <-stopDone:
		t.Fatalf("StopShard returned %v while RegisterShard(%d) was in flight; teardown must wait on lifecycleMu", err, shardID)
	case <-time.After(200 * time.Millisecond):
	}

	releaseRegister()
	select {
	case err := <-startDone:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("StartShard = %v, want ErrClosed: StopShard claimed the shard during RegisterShard", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("StartShard did not return within 10s after RegisterShard was released")
	}
	select {
	case err := <-stopDone:
		if err != nil {
			t.Fatalf("StopShard: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("StopShard did not return within 10s after RegisterShard was released")
	}

	calls := pc.snapshot()
	regs := lifecycleIndices(calls, "RegisterShard", shardID)
	unregs := lifecycleIndices(calls, "UnregisterShard", shardID)
	if len(regs) != 1 {
		t.Fatalf("RegisterShard(%d) calls = %d, want 1: %v", shardID, len(regs), calls)
	}
	if len(unregs) != 1 || regs[0] > unregs[0] {
		t.Fatalf("want one UnregisterShard(%d), after RegisterShard: %v", shardID, calls)
	}
	if n := loads.Load(); n != 0 {
		t.Fatalf("StartShard loaded shard %d into the engine %d times, want 0: StopShard claimed it during RegisterShard", shardID, n)
	}
	if h.engine.GetNode(shardID) != nil {
		t.Fatalf("engine still holds shard %d after StopShard", shardID)
	}
	for replicaID := range members {
		if addr, rerr := h.registry.Resolve(shardID, replicaID); rerr == nil {
			t.Fatalf("replica %d still resolves to %q after StopShard", replicaID, addr)
		}
	}
	if _, ok := h.nodes.Load(uint64(shardID)); ok {
		t.Fatalf("h.nodes still holds shard %d", shardID)
	}
}

// goexitCollector ends the calling goroutine with runtime.Goexit inside
// RegisterShard for one shard. recover cannot stop a Goexit, so the
// safeMetricsCollector guard lets it through.
type goexitCollector struct {
	lifecycleCollector
	shardID uint64
	entered chan struct{}
}

func (c *goexitCollector) RegisterShard(shardID uint64) {
	if shardID == c.shardID {
		close(c.entered)
		runtime.Goexit()
	}
	c.lifecycleCollector.RegisterShard(shardID)
}

// startUntilCollectorGoexit runs StartShard on a goroutine that gc ends inside
// RegisterShard, and returns once that goroutine is gone. closes counts the
// Close calls of the shard's state machine.
func startUntilCollectorGoexit(t *testing.T, h *Host, gc *goexitCollector, closes *atomic.Int32) {
	t.Helper()
	create := func(_, _ uint64) interface{} { return &closeCountingStateMachine{closes: closes} }
	members := map[uint64]string{1: "127.0.0.1:5000"}
	startExited := make(chan struct{})
	go func() {
		defer close(startExited)
		_ = h.StartShard(members, false, create, testShardConfig(gc.shardID, 1))
	}()
	select {
	case <-startExited:
	case <-time.After(10 * time.Second):
		t.Fatalf("StartShard goroutine did not exit within 10s")
	}
	select {
	case <-gc.entered:
	default:
		t.Fatalf("RegisterShard(%d) was not called", gc.shardID)
	}
	if n := closes.Load(); n != 0 {
		t.Fatalf("state machine closed %d times by the exited start, want 0: the shard is still in h.nodes", n)
	}
	if n := len(lifecycleIndices(gc.snapshot(), "UnregisterShard", gc.shardID)); n != 0 {
		t.Fatalf("UnregisterShard(%d) calls = %d by the exited start, want 0: no StopShard or Close has claimed the shard", gc.shardID, n)
	}
}

// TestStartShard_CollectorGoexit_StopShardCompletes checks that StartShard
// releases ns.lifecycleMu when the embedder's RegisterShard ends the goroutine
// with runtime.Goexit, so a later StopShard passes teardownShard's
// lifecycleMu barrier instead of blocking forever, and that the state machine
// is closed and the shard unregistered exactly once.
func TestStartShard_CollectorGoexit_StopShardCompletes(t *testing.T) {
	const shardID = 83
	gc := &goexitCollector{shardID: shardID, entered: make(chan struct{})}
	h := newMetricsLifecycleHost(t, gc)
	var closes atomic.Int32
	startUntilCollectorGoexit(t, h, gc, &closes)

	stopDone := make(chan error, 1)
	go func() { stopDone <- h.StopShard(shardID) }()
	select {
	case err := <-stopDone:
		if err != nil {
			t.Fatalf("StopShard: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("StopShard blocked for 10s: StartShard left ns.lifecycleMu locked after the collector's Goexit")
	}
	if _, ok := h.nodes.Load(uint64(shardID)); ok {
		t.Fatalf("h.nodes still holds shard %d", shardID)
	}
	if n := closes.Load(); n != 1 {
		t.Fatalf("state machine closed %d times after StopShard, want 1", n)
	}
	if n := len(lifecycleIndices(gc.snapshot(), "UnregisterShard", shardID)); n != 1 {
		t.Fatalf("UnregisterShard(%d) calls = %d, want 1", shardID, n)
	}
}

// TestStartShard_CollectorGoexit_CloseCompletes checks that Host.Close
// completes, and closes the state machine exactly once, after the embedder's
// RegisterShard ended a StartShard with runtime.Goexit.
func TestStartShard_CollectorGoexit_CloseCompletes(t *testing.T) {
	gc := &goexitCollector{shardID: 84, entered: make(chan struct{})}
	h := newMetricsLifecycleHost(t, gc)
	var closes atomic.Int32
	startUntilCollectorGoexit(t, h, gc, &closes)

	closeDone := make(chan error, 1)
	go func() { closeDone <- h.Close() }()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Close did not return within 30s after the collector's Goexit")
	}
	if n := closes.Load(); n != 1 {
		t.Fatalf("state machine closed %d times after Close, want 1", n)
	}
	if n := len(lifecycleIndices(gc.snapshot(), "UnregisterShard", gc.shardID)); n != 1 {
		t.Fatalf("UnregisterShard(%d) calls = %d after Close, want 1", gc.shardID, n)
	}
}

// TestStartShard_RegistersMetricsBeforeEngineLoad checks that no sample of a
// shard can come before its registration: while the collector's RegisterShard
// has not returned, the engine does not hold the shard, so no worker can run
// it.
func TestStartShard_RegistersMetricsBeforeEngineLoad(t *testing.T) {
	const shardID = 85
	pc := &pausingCollector{
		shardID: shardID,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	h := newMetricsLifecycleHost(t, pc)
	var releaseOnce sync.Once
	releaseRegister := func() { releaseOnce.Do(func() { close(pc.release) }) }
	t.Cleanup(releaseRegister)

	startDone := make(chan error, 1)
	go func() {
		startDone <- h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, testCreateFunc, testShardConfig(shardID, 1))
	}()
	select {
	case <-pc.entered:
	case err := <-startDone:
		t.Fatalf("StartShard returned %v before RegisterShard(%d) was called", err, shardID)
	case <-time.After(10 * time.Second):
		t.Fatalf("RegisterShard(%d) not called within 10s", shardID)
	}
	if h.engine.GetNode(shardID) != nil {
		t.Fatalf("engine holds shard %d while RegisterShard(%d) is running: a sample can precede the registration", shardID, shardID)
	}

	releaseRegister()
	select {
	case err := <-startDone:
		if err != nil {
			t.Fatalf("StartShard: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("StartShard did not return within 10s after RegisterShard was released")
	}
	if h.engine.GetNode(shardID) == nil {
		t.Fatalf("engine does not hold shard %d after StartShard", shardID)
	}
}

// closingCollector records lifecycle calls and closes its host from inside
// RegisterShard.
type closingCollector struct {
	lifecycleCollector
	host atomic.Pointer[Host]
}

func (c *closingCollector) RegisterShard(shardID uint64) {
	c.lifecycleCollector.RegisterShard(shardID)
	if h := c.host.Load(); h != nil {
		_ = h.Close()
	}
}

// TestStartShard_CloseAfterMetricsRegistration_Unregisters checks that a start
// whose shard Host.Close claims during or after the metrics registration
// reports ErrClosed and unregisters the shard exactly once, that a claim during
// RegisterShard keeps the shard out of the engine, and that a claim directly
// before the engine load has the load undone.
func TestStartShard_CloseAfterMetricsRegistration_Unregisters(t *testing.T) {
	for _, tc := range []struct {
		name      string
		wantLoads int32
		wantNode  bool
	}{
		{name: "during RegisterShard", wantLoads: 0},
		{name: "before engine load", wantLoads: 1},
		{name: "after engine load", wantLoads: 1, wantNode: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const shardID = 86
			cc := &closingCollector{}
			h := newMetricsLifecycleHost(t, cc)
			closeHost := func() { _ = h.Close() }
			var beforeLoad func()
			switch tc.name {
			case "during RegisterShard":
				cc.host.Store(h)
			case "before engine load":
				beforeLoad = closeHost
			default:
				testHookStartShardBeforeRegister = func(uint64) { closeHost() }
				t.Cleanup(func() { testHookStartShardBeforeRegister = nil })
			}
			loads := countEngineLoads(t, beforeLoad)

			startDone := make(chan error, 1)
			go func() {
				startDone <- h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, testCreateFunc, testShardConfig(shardID, 1))
			}()
			select {
			case err := <-startDone:
				if !errors.Is(err, ErrClosed) {
					t.Fatalf("StartShard = %v, want ErrClosed", err)
				}
			case <-time.After(30 * time.Second):
				t.Fatal("StartShard did not return within 30s of Close")
			}

			calls := cc.snapshot()
			regs := lifecycleIndices(calls, "RegisterShard", shardID)
			unregs := lifecycleIndices(calls, "UnregisterShard", shardID)
			if len(regs) != 1 || len(unregs) != 1 || regs[0] > unregs[0] {
				t.Fatalf("want RegisterShard(%d) once and then UnregisterShard once: %v", shardID, calls)
			}
			if n := loads.Load(); n != tc.wantLoads {
				t.Fatalf("StartShard loaded shard %d into the engine %d times, want %d", shardID, n, tc.wantLoads)
			}
			if !tc.wantNode && h.engine.GetNode(shardID) != nil {
				t.Fatalf("engine still holds shard %d after the aborted start", shardID)
			}
		})
	}
}

// TestHostClose_DuringRegisterShard_UnregistersOnce checks that a Close on
// another goroutine returns while the collector's RegisterShard is still
// running, and that the start then unregisters the shard exactly once, also
// when RegisterShard ends the start's goroutine instead of returning.
func TestHostClose_DuringRegisterShard_UnregistersOnce(t *testing.T) {
	for _, tc := range []struct {
		name  string
		leave func()
	}{
		{name: "RegisterShard returns"},
		{name: "RegisterShard ends the goroutine", leave: runtime.Goexit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const shardID = 88
			pc := &pausingCollector{
				shardID: shardID,
				entered: make(chan struct{}),
				release: make(chan struct{}),
				leave:   tc.leave,
			}
			h := newMetricsLifecycleHost(t, pc)
			var releaseOnce sync.Once
			releaseRegister := func() { releaseOnce.Do(func() { close(pc.release) }) }
			t.Cleanup(releaseRegister)

			// startDone is closed without a value when the goroutine ends
			// inside StartShard.
			startDone := make(chan error, 1)
			go func() {
				defer close(startDone)
				startDone <- h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, testCreateFunc, testShardConfig(shardID, 1))
			}()
			select {
			case <-pc.entered:
			case err := <-startDone:
				t.Fatalf("StartShard returned %v before RegisterShard(%d) was called", err, shardID)
			case <-time.After(10 * time.Second):
				t.Fatalf("RegisterShard(%d) not called within 10s", shardID)
			}

			closeDone := make(chan error, 1)
			go func() { closeDone <- h.Close() }()
			select {
			case err := <-closeDone:
				if err != nil {
					t.Fatalf("Close: %v", err)
				}
			case <-time.After(30 * time.Second):
				t.Fatal("Close did not return within 30s while RegisterShard was running")
			}
			if calls := pc.snapshot(); len(calls) != 0 {
				t.Fatalf("collector calls recorded before RegisterShard was released: %v", calls)
			}

			releaseRegister()
			select {
			case err, returned := <-startDone:
				if returned != (tc.leave == nil) {
					t.Fatalf("StartShard returned = %v (error %v), want %v", returned, err, tc.leave == nil)
				}
				if returned && !errors.Is(err, ErrClosed) {
					t.Fatalf("StartShard = %v, want ErrClosed", err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("StartShard did not end within 10s after RegisterShard was released")
			}
			calls := pc.snapshot()
			regs := lifecycleIndices(calls, "RegisterShard", shardID)
			unregs := lifecycleIndices(calls, "UnregisterShard", shardID)
			if len(regs) != 1 || len(unregs) != 1 || regs[0] > unregs[0] {
				t.Fatalf("want RegisterShard(%d) once and then UnregisterShard once: %v", shardID, calls)
			}
		})
	}
}

// TestStartShard_StoppedBeforeMetricsRegistration_NoCollectorCall checks that
// a start whose shard is stopped before the metrics registration makes no
// collector call for the shard, not even UnregisterShard, and never loads it
// into the engine.
func TestStartShard_StoppedBeforeMetricsRegistration_NoCollectorCall(t *testing.T) {
	const shardID = 87
	rc := &lifecycleCollector{}
	db := &bootstrapGateLogDB{
		LogDB:   memdb.New(),
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	h, err := NewHost(testHostConfig(t), WithLogDB(db), WithoutTransport(), WithoutEncryption(), WithMetrics(rc))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { h.Close() })
	var releaseOnce sync.Once
	releaseSave := func() { releaseOnce.Do(func() { close(db.release) }) }
	t.Cleanup(releaseSave)

	startDone := make(chan error, 1)
	go func() {
		startDone <- h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, testCreateFunc, testShardConfig(shardID, 1))
	}()
	select {
	case <-db.entered:
	case err := <-startDone:
		t.Fatalf("StartShard returned %v before SaveBootstrap", err)
	case <-time.After(10 * time.Second):
		t.Fatal("StartShard did not reach SaveBootstrap within 10s")
	}
	if err := h.StopShard(shardID); err != nil {
		t.Fatalf("StopShard: %v", err)
	}
	releaseSave()
	select {
	case err := <-startDone:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("StartShard = %v, want ErrClosed", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("StartShard did not return within 10s after SaveBootstrap was released")
	}
	if calls := rc.snapshot(); len(calls) != 0 {
		t.Fatalf("collector calls for a shard that never registered: %v", calls)
	}
	if h.engine.GetNode(shardID) != nil {
		t.Fatalf("engine holds shard %d after the aborted start", shardID)
	}
}

// TestHostMetricsShardLifecycle_RecordingCollector checks that a Host calls
// RegisterShard on StartShard before any per-shard sample, UnregisterShard on
// StopShard for that shard only, and RegisterShard again on a restart.
func TestHostMetricsShardLifecycle_RecordingCollector(t *testing.T) {
	rc := &lifecycleCollector{}
	h := newMetricsLifecycleHost(t, rc)

	// (a) RegisterShard(1) once, with no per-shard sample for shard 1 before it.
	startLifecycleShard(t, h, 1)
	calls := rc.snapshot()
	regs := lifecycleIndices(calls, "RegisterShard", 1)
	if len(regs) != 1 {
		t.Fatalf("(a) RegisterShard(1) calls = %d, want 1", len(regs))
	}
	for i := 0; i < regs[0]; i++ {
		if isLatencySample(calls[i].method) && calls[i].shardID == 1 {
			t.Fatalf("(a) %s(1) at %d recorded before RegisterShard(1) at %d", calls[i].method, i, regs[0])
		}
	}

	// (b) A SyncPropose yields an ObserveProposalLatency(1) after RegisterShard(1).
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := h.SyncPropose(ctx, 1, []byte("lifecycle")); err != nil {
		t.Fatalf("SyncPropose: %v", err)
	}
	// SyncPropose returns once the result is delivered; the apply goroutine
	// records the latency sample after that, so wait for it.
	calls = waitForLifecycleCall(ctx, t, rc, "ObserveProposalLatency", 1)
	props := lifecycleIndices(calls, "ObserveProposalLatency", 1)
	if len(props) == 0 {
		t.Fatal("(b) no ObserveProposalLatency(1) after SyncPropose")
	}
	if props[0] < regs[0] {
		t.Fatalf("(b) ObserveProposalLatency(1) at %d precedes RegisterShard(1) at %d", props[0], regs[0])
	}

	// (c) StopShard(1) gives one UnregisterShard(1); shard 2 is untouched.
	startLifecycleShard(t, h, 2)
	if err := h.StopShard(1); err != nil {
		t.Fatalf("StopShard(1): %v", err)
	}
	calls = rc.snapshot()
	if n := len(lifecycleIndices(calls, "UnregisterShard", 1)); n != 1 {
		t.Fatalf("(c) UnregisterShard(1) calls = %d, want 1", n)
	}
	if n := len(lifecycleIndices(calls, "UnregisterShard", 2)); n != 0 {
		t.Fatalf("(c) UnregisterShard(2) calls = %d, want 0", n)
	}
	if n := len(lifecycleIndices(calls, "RegisterShard", 2)); n != 1 {
		t.Fatalf("(c) RegisterShard(2) calls = %d, want 1", n)
	}

	// (d) Restarting shard 1 gives a second RegisterShard(1).
	startLifecycleShard(t, h, 1)
	calls = rc.snapshot()
	regs = lifecycleIndices(calls, "RegisterShard", 1)
	if len(regs) != 2 {
		t.Fatalf("(d) RegisterShard(1) calls after restart = %d, want 2", len(regs))
	}
	unregs := lifecycleIndices(calls, "UnregisterShard", 1)
	if regs[1] < unregs[0] {
		t.Fatalf("(d) second RegisterShard(1) at %d precedes UnregisterShard(1) at %d", regs[1], unregs[0])
	}
}

// TestHostClose_UnregistersEachShardOnce: Host.Close unregisters every shard
// it stops from the metrics collector exactly once, and a shard stopped
// before Close, already unregistered by its own teardown, is not
// unregistered again.
func TestHostClose_UnregistersEachShardOnce(t *testing.T) {
	rc := &lifecycleCollector{}
	h, err := NewHost(testHostConfig(t), WithMemoryLogDB(), WithoutTransport(), WithoutEncryption(), WithMetrics(rc))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	for _, id := range []uint64{1, 2, 3} {
		startLifecycleShard(t, h, id)
	}
	if err := h.StopShard(3); err != nil {
		t.Fatalf("StopShard(3): %v", err)
	}
	if err := h.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	calls := rc.snapshot()
	for _, id := range []uint64{1, 2, 3} {
		if n := len(lifecycleIndices(calls, "UnregisterShard", id)); n != 1 {
			t.Errorf("UnregisterShard(%d) calls after Close = %d, want 1", id, n)
		}
	}
}

// abortUnregisterCollector records every lifecycle call and runs abort, which
// does not return, in UnregisterShard for one shard.
type abortUnregisterCollector struct {
	lifecycleCollector
	shardID uint64
	abort   func()
}

func (c *abortUnregisterCollector) UnregisterShard(shardID uint64) {
	c.lifecycleCollector.UnregisterShard(shardID)
	if shardID == c.shardID {
		c.abort()
	}
}

// TestHostClose_AbortedUnregisterStillUnregistersOthers: a collector whose
// UnregisterShard panics or calls runtime.Goexit for one shard during Close
// ends only that call; the other shards are still unregistered and Close
// returns. The host's collector wrapper contains a panic by itself; Goexit is
// the case only unregisterStoppedShardMetrics contains.
func TestHostClose_AbortedUnregisterStillUnregistersOthers(t *testing.T) {
	for name, abort := range map[string]func(){
		"panic":  func() { panic("collector UnregisterShard panics") },
		"Goexit": runtime.Goexit,
	} {
		t.Run(name, func(t *testing.T) { checkAbortedUnregister(t, abort) })
	}
}

// checkAbortedUnregister closes a host of three shards whose collector ends
// shard 2's UnregisterShard with abort, and checks that Close returns and
// each shard was unregistered once.
func checkAbortedUnregister(t *testing.T, abort func()) {
	t.Helper()
	pc := &abortUnregisterCollector{shardID: 2, abort: abort}
	h, err := NewHost(testHostConfig(t), WithMemoryLogDB(), WithoutTransport(), WithoutEncryption(), WithMetrics(pc))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	for _, id := range []uint64{1, 2, 3} {
		startLifecycleShard(t, h, id)
	}
	closed := make(chan error, 1)
	go func() {
		defer close(closed)
		closed <- h.Close()
	}()
	select {
	case err, returned := <-closed:
		if !returned {
			t.Fatal("the collector ended the goroutine that called Close")
		}
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Close did not return after a collector call was aborted in UnregisterShard")
	}
	calls := pc.snapshot()
	for _, id := range []uint64{1, 2, 3} {
		if n := len(lifecycleIndices(calls, "UnregisterShard", id)); n != 1 {
			t.Errorf("UnregisterShard(%d) calls after Close = %d, want 1", id, n)
		}
	}
}

// droppedCountCollector counts IncProposalDropped per shard.
type droppedCountCollector struct {
	NoOpMetricsCollector
	dropped atomic.Int64
}

func (c *droppedCountCollector) IncProposalDropped(uint64) { c.dropped.Add(1) }

// TestConfigChange_FullQueueCountsDroppedProposal: a config change a full
// proposal queue refuses returns ErrSystemBusy and is counted once as a
// dropped proposal.
func TestConfigChange_FullQueueCountsDroppedProposal(t *testing.T) {
	dc := &droppedCountCollector{}
	h := newMetricsLifecycleHost(t, dc)
	startLifecycleShard(t, h, 1)
	engNode := h.engine.GetNode(1)
	if engNode == nil {
		t.Fatal("engine node should not be nil")
	}
	// Park the step worker off this shard so the queue stays full.
	engNode.SetRecovering(true)
	defer engNode.SetRecovering(false)
	filled := 0
	for i := 0; i < 1<<20; i++ {
		if !engNode.DeliverProposal([]proto.Entry{{Cmd: []byte("fill")}}) {
			break
		}
		filled++
	}
	if filled == 0 {
		t.Fatal("proposal queue accepted nothing; cannot exercise the full-queue path")
	}
	before := dc.dropped.Load()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rs, err := h.RequestAddObserver(ctx, 1, 2, "127.0.0.1:5001", 0)
	if !errors.Is(err, ErrSystemBusy) {
		if rs != nil {
			rs.Release()
		}
		t.Fatalf("RequestAddObserver on a full queue: err = %v, want ErrSystemBusy", err)
	}
	if got := dc.dropped.Load() - before; got != 1 {
		t.Errorf("IncProposalDropped calls for the refused config change = %d, want 1", got)
	}
}

// TestHostMetricsShardLifecycle_PrometheusDropsSeries checks that a per-shard
// Prometheus collector passed to a Host carries the shard's series while it
// runs and drops them when the Host stops the shard.
func TestHostMetricsShardLifecycle_PrometheusDropsSeries(t *testing.T) {
	const name = "quicraft_raft_elections_total"
	pc := NewPrometheusMetricsCollectorWithConfig(config.MetricsConfig{PerShardMetrics: true})
	h := newMetricsLifecycleHost(t, pc)

	startLifecycleShard(t, h, 1)
	if !shardSeriesExists(t, pc.Registry, name, "1") {
		t.Fatalf("(e) %s{shard_id=\"1\"} missing after StartShard", name)
	}
	if err := h.StopShard(1); err != nil {
		t.Fatalf("StopShard(1): %v", err)
	}
	if shardSeriesExists(t, pc.Registry, name, "1") {
		t.Fatalf("(e) %s{shard_id=\"1\"} still present after StopShard", name)
	}
}
