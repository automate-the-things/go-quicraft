// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
)

// TestStartShard_StartDuringClose_NotLoaded checks that a start whose metrics
// registration returns while Host.Close is still in OnNodeHostShuttingDown,
// so before Close claims any shard, returns ErrClosed, never loads the shard
// into the engine and leaves nothing of it behind.
func TestStartShard_StartDuringClose_NotLoaded(t *testing.T) {
	const (
		wait    = 20 * time.Second
		shardID = uint64(88)
	)
	closing, finishEvent := make(chan struct{}), make(chan struct{})
	releaseEvent := sync.OnceFunc(func() { close(finishEvent) })
	pc := &pausingCollector{
		shardID: shardID,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	releaseRegister := sync.OnceFunc(func() { close(pc.release) })

	cfg := testHostConfig(t)
	cfg.EventListener = &config.EventListener{
		OnNodeHostShuttingDown: func() {
			close(closing)
			<-finishEvent
		},
	}
	h, err := NewHost(cfg, WithMemoryLogDB(), WithoutTransport(), WithoutEncryption(), WithMetrics(pc))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() {
		releaseRegister()
		releaseEvent()
		_ = h.Close()
	})
	loads := countEngineLoads(t, nil)

	startDone := make(chan error, 1)
	go func() {
		startDone <- h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, testCreateFunc, testShardConfig(shardID, 1))
	}()
	select {
	case <-pc.entered:
	case err := <-startDone:
		t.Fatalf("StartShard returned %v before RegisterShard(%d) was called", err, shardID)
	case <-time.After(wait):
		t.Fatalf("RegisterShard(%d) was not called within %v", shardID, wait)
	}

	closeDone := make(chan error, 1)
	go func() { closeDone <- h.Close() }()
	select {
	case <-closing:
	case <-time.After(wait):
		t.Fatalf("Close did not call OnNodeHostShuttingDown within %v", wait)
	}

	releaseRegister()
	select {
	case err := <-startDone:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("StartShard = %v, want ErrClosed", err)
		}
	case <-time.After(wait):
		t.Fatalf("StartShard did not return within %v of the registration, with Close still in its event", wait)
	}
	if n := loads.Load(); n != 0 {
		t.Fatalf("StartShard loaded shard %d into the engine %d times on a closing host, want 0", shardID, n)
	}
	if h.engine.GetNode(shardID) != nil {
		t.Fatalf("the engine holds shard %d after the aborted start", shardID)
	}
	if _, ok := h.nodes.Load(shardID); ok {
		t.Fatalf("the host still holds shard %d after the aborted start", shardID)
	}
	if n := h.activeNodes.Load(); n != 0 {
		t.Fatalf("the host counts %d active shards after the aborted start, want 0", n)
	}
	calls := pc.snapshot()
	regs := lifecycleIndices(calls, "RegisterShard", shardID)
	unregs := lifecycleIndices(calls, "UnregisterShard", shardID)
	if len(regs) != 1 || len(unregs) != 1 || regs[0] > unregs[0] {
		t.Fatalf("want RegisterShard(%d) once and then UnregisterShard once: %v", shardID, calls)
	}

	releaseEvent()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(wait):
		t.Fatalf("Close did not return within %v of its event", wait)
	}
}
