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

package transport

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
)

// acceptErrorCounter is a slog handler that counts the accept loop's
// "transport accept error" records: one per failed Accept call.
type acceptErrorCounter struct{ n *atomic.Int64 }

func (acceptErrorCounter) Enabled(context.Context, slog.Level) bool { return true }

func (c acceptErrorCounter) Handle(_ context.Context, r slog.Record) error {
	if r.Message == "transport accept error" {
		c.n.Add(1)
	}
	return nil
}

func (c acceptErrorCounter) WithAttrs([]slog.Attr) slog.Handler { return c }
func (c acceptErrorCounter) WithGroup(string) slog.Handler      { return c }

// TestAcceptLoop_AcceptErrorBacksOff closes the listener of a running
// transport without stopping it. Accept then fails on every call; the accept
// loop must wait between attempts rather than spin, and Stop must still
// return promptly.
func TestAcceptLoop_AcceptErrorBacksOff(t *testing.T) {
	var attempts atomic.Int64
	prev := slog.Default()
	slog.SetDefault(slog.New(acceptErrorCounter{n: &attempts}))
	t.Cleanup(func() { slog.SetDefault(prev) })

	tr, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}, newTestHandler(), registry.NewRegistry())
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	stopped := false
	defer func() {
		if !stopped {
			tr.Stop()
		}
	}()

	if err := tr.listener.Close(); err != nil {
		t.Fatalf("listener close failed: %v", err)
	}
	// The bounded window this test measures over.
	time.Sleep(500 * time.Millisecond)
	if n := attempts.Load(); n == 0 || n > 9 {
		t.Fatalf("%d accept attempts in 500ms after the listener closed, want between 1 and 9", n)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		tr.Stop()
	}()
	select {
	case <-done:
		stopped = true
	case <-time.After(5 * time.Second):
		stopped = true // a second Stop would wait on the same hang
		t.Fatal("Stop did not return after the listener failed")
	}
}
