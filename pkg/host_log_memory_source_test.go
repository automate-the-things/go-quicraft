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
	"bytes"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
)

// faultingLogMemoryCollector holds the log-memory source the host installs.
// A fault set with failNextInstall runs at the next install, before the
// source is stored; onSet runs on every call, before anything else.
type faultingLogMemoryCollector struct {
	NoOpMetricsCollector
	mu       sync.Mutex
	src      func() uint64
	fault    func()
	onSet    func(src func() uint64)
	installs int
}

func (c *faultingLogMemoryCollector) SetLogMemorySource(src func() uint64) {
	c.mu.Lock()
	hook := c.onSet
	var fault func()
	if src != nil {
		fault, c.fault = c.fault, nil
		c.installs++
	}
	c.mu.Unlock()
	if hook != nil {
		hook(src)
	}
	if fault != nil {
		fault()
	}
	c.mu.Lock()
	c.src = src
	c.mu.Unlock()
}

func (c *faultingLogMemoryCollector) failNextInstall(fault func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fault = fault
}

// installCount returns how many times a host handed the collector a source.
func (c *faultingLogMemoryCollector) installCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.installs
}

// read returns the bytes the held source reports and whether one is held.
func (c *faultingLogMemoryCollector) read() (uint64, bool) {
	c.mu.Lock()
	src := c.src
	c.mu.Unlock()
	if src == nil {
		return 0, false
	}
	return src(), true
}

// openLogMemoryHost opens a host over a store reporting total bytes.
func openLogMemoryHost(t *testing.T, m MetricsCollector, total uint64) *Host {
	t.Helper()
	h, err := NewHost(testHostConfig(t), WithLogDB(&fixedLogMemoryStore{LogDB: memdb.New(), total: total}),
		WithoutTransport(), WithoutEncryption(), WithMetrics(m))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	return h
}

// within runs fn in a goroutine and fails the test if it does not return in
// time.
func within(t *testing.T, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not return: deadlock", what)
	}
}

// TestLogMemorySource_CallbackClosingAnotherHostDoesNotDeadlock: no
// collector call runs under the ownership lock, so a collector whose install
// or clear closes another host does not deadlock.
func TestLogMemorySource_CallbackClosingAnotherHostDoesNotDeadlock(t *testing.T) {
	first := openLogMemoryHost(t, &faultingLogMemoryCollector{}, 1111)
	second := openLogMemoryHost(t, &faultingLogMemoryCollector{}, 2222)

	var once sync.Once
	closing := &faultingLogMemoryCollector{}
	closing.onSet = func(src func() uint64) {
		if src != nil {
			once.Do(func() {
				if err := first.Close(); err != nil {
					t.Errorf("Close from the install callback: %v", err)
				}
			})
		}
	}
	var h *Host
	within(t, "NewHost with an install callback that closes another host", func() {
		var err error
		h, err = NewHost(testHostConfig(t), WithLogDB(&fixedLogMemoryStore{LogDB: memdb.New(), total: 3333}),
			WithoutTransport(), WithoutEncryption(), WithMetrics(closing))
		if err != nil {
			t.Errorf("NewHost: %v", err)
		}
	})
	if h == nil {
		t.FailNow()
	}
	if got, held := closing.read(); !held || got != 3333 {
		t.Fatalf("gauge = %d (held %v), want 3333", got, held)
	}

	closing.mu.Lock()
	closing.onSet = func(src func() uint64) {
		if src == nil {
			if err := second.Close(); err != nil {
				t.Errorf("Close from the clear callback: %v", err)
			}
		}
	}
	closing.mu.Unlock()
	within(t, "Close with a clear callback that closes another host", func() {
		if err := h.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	if _, held := closing.read(); held {
		t.Fatal("the closed host's source is still held")
	}
}

// lockedBuffer is a bytes.Buffer safe for a logger shared by goroutines.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// noSourceWarning is the warning a host logs when another host on its
// collector owns the gauge.
const noSourceWarning = "host installs no log-memory source"

// TestLogMemorySource_FirstHostOwnsTheGauge: the first host on a collector
// owns the gauge until it closes; a later host installs nothing and logs that
// once; closing the owner clears the gauge.
func TestLogMemorySource_FirstHostOwnsTheGauge(t *testing.T) {
	c := &faultingLogMemoryCollector{}
	first := openLogMemoryHost(t, c, 1111)
	var logs lockedBuffer
	later, err := NewHost(testHostConfig(t), WithLogDB(&fixedLogMemoryStore{LogDB: memdb.New(), total: 2222}),
		WithoutTransport(), WithoutEncryption(), WithMetrics(c),
		WithLogger(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	if got, held := c.read(); !held || got != 1111 {
		t.Fatalf("gauge with two hosts = %d (held %v), want the first host's 1111", got, held)
	}
	if n := c.installCount(); n != 1 {
		t.Fatalf("installs = %d, want 1: the later host called the setter", n)
	}
	if n := strings.Count(logs.String(), noSourceWarning); n != 1 {
		t.Fatalf("the later host logged the warning %d times, want once", n)
	}
	if err := later.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got, held := c.read(); !held || got != 1111 {
		t.Fatalf("gauge after closing the later host = %d (held %v), want 1111", got, held)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got, _ := c.read(); got != 0 {
		t.Fatalf("gauge after closing the owner = %d, want 0", got)
	}
}

// TestLogMemorySource_NoHandOverWhenTheOwnerCloses: closing the owner clears
// the gauge, and a later host still open does not take it over.
func TestLogMemorySource_NoHandOverWhenTheOwnerCloses(t *testing.T) {
	c := &faultingLogMemoryCollector{}
	owner := openLogMemoryHost(t, c, 1111)
	later := openLogMemoryHost(t, c, 2222)
	if err := owner.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, held := c.read(); held {
		t.Fatal("after closing the owner the collector still holds a source")
	}
	if n := c.installCount(); n != 1 {
		t.Fatalf("installs = %d, want 1: the later host took the gauge over", n)
	}
	if err := later.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, held := c.read(); held {
		t.Fatal("after closing both hosts the collector holds a source")
	}
	if n := c.installCount(); n != 1 {
		t.Fatalf("installs = %d, want 1", n)
	}
}

// TestLogMemorySource_FailedInstallIsNotTheOwner: an install that panics or
// calls runtime.Goexit does not make the host the owner, so the next host on
// that collector installs and owns the gauge.
func TestLogMemorySource_FailedInstallIsNotTheOwner(t *testing.T) {
	t.Run("panic", func(t *testing.T) {
		c := &faultingLogMemoryCollector{}
		c.failNextInstall(func() { panic("install refused") })
		failed := openLogMemoryHost(t, c, 1111)
		next := openLogMemoryHost(t, c, 2222)
		if got, held := c.read(); !held || got != 2222 {
			t.Fatalf("gauge = %d (held %v), want the next host's 2222", got, held)
		}
		if err := failed.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if got, held := c.read(); !held || got != 2222 {
			t.Fatalf("gauge after closing the failed installer = %d (held %v), want 2222", got, held)
		}
		if err := next.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if _, held := c.read(); held {
			t.Fatal("after closing the owner the collector still holds a source")
		}
	})
	t.Run("goexit", func(t *testing.T) {
		c := &faultingLogMemoryCollector{}
		c.failNextInstall(runtime.Goexit)
		done := make(chan bool, 1)
		go func() {
			returned := false
			defer func() { done <- returned }()
			h, err := NewHost(testHostConfig(t), WithLogDB(&fixedLogMemoryStore{LogDB: memdb.New(), total: 1111}),
				WithoutTransport(), WithoutEncryption(), WithMetrics(c))
			if err == nil {
				h.Close()
			}
			returned = true
		}()
		select {
		case returned := <-done:
			if returned {
				t.Fatal("NewHost returned although the install called runtime.Goexit")
			}
		case <-time.After(30 * time.Second):
			t.Fatal("NewHost did not finish")
		}
		next := openLogMemoryHost(t, c, 2222)
		if got, held := c.read(); !held || got != 2222 {
			t.Fatalf("gauge = %d (held %v), want the next host's 2222", got, held)
		}
		if err := next.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if _, held := c.read(); held {
			t.Fatal("after closing the owner the collector still holds a source")
		}
	})
}
