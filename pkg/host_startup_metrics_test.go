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
	"net"
	"runtime"
	"strings"
	"testing"
	"time"
)

// goexitAttachCollector calls runtime.Goexit when the host installs its
// log-memory source, so the install callback never returns normally.
type goexitAttachCollector struct {
	NoOpMetricsCollector
}

func (goexitAttachCollector) SetLogMemorySource(src func() uint64) {
	if src != nil {
		runtime.Goexit()
	}
}

// engineGoroutines counts the goroutines running code of the engine package.
func engineGoroutines() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	count := 0
	for _, g := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(g, "/pkg/internal/engine.") {
			count++
		}
	}
	return count
}

// TestNewHost_LogMemoryAttachGoexitLeavesNothingRunning: a collector whose
// install callback calls runtime.Goexit ends NewHost's goroutine. No host is
// returned, so nothing can close what NewHost started: the source must be
// installed before the engine and the QUIC listener start, leaving no bound
// listener and no engine workers behind.
func TestNewHost_LogMemoryAttachGoexitLeavesNothingRunning(t *testing.T) {
	cfg := testTransportHostConfig(t)
	probe, err := (&net.ListenConfig{}).ListenPacket(t.Context(), "udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenPacket: %v", err)
	}
	addr := probe.LocalAddr().String()
	if err := probe.Close(); err != nil {
		t.Fatalf("Close probe: %v", err)
	}
	cfg.ListenAddress = addr
	cfg.RaftAddress = addr

	before := engineGoroutines()
	done := make(chan bool, 1)
	go func() {
		returned := false
		defer func() { done <- returned }()
		h, err := NewHost(cfg, WithMemoryLogDB(), WithoutEncryption(), WithMetrics(goexitAttachCollector{}))
		if err == nil {
			h.Close()
		}
		returned = true
	}()
	select {
	case returned := <-done:
		if returned {
			t.Fatal("NewHost returned although the install callback called runtime.Goexit")
		}
	case <-time.After(30 * time.Second):
		t.Fatal("NewHost did not finish")
	}

	// No listener is left bound: the same address can be listened on again.
	pc, err := (&net.ListenConfig{}).ListenPacket(t.Context(), "udp", addr)
	if err != nil {
		t.Fatalf("the QUIC listener stayed bound after the failed NewHost: %v", err)
	}
	if err := pc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// No engine is running: give exiting goroutines a moment, then require
	// no more engine goroutines than before the call.
	deadline := time.Now().Add(5 * time.Second)
	for engineGoroutines() > before {
		if time.Now().After(deadline) {
			t.Fatalf("engine goroutines = %d after the failed NewHost, %d before", engineGoroutines(), before)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// The host directory lock was released too: a new host opens on it.
	h2, err := NewHost(cfg, WithMemoryLogDB(), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost on the failed host's directory: %v", err)
	}
	if err := h2.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
