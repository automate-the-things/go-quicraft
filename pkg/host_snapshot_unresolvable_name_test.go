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
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/transport"
)

// snapshotSendRecord is one log record of a snapshot send.
type snapshotSendRecord struct {
	level slog.Level
	msg   string
	attrs map[string]slog.Value
}

// snapshotSendRecords is a slog.Handler that keeps every record.
type snapshotSendRecords struct {
	mu      sync.Mutex
	records []snapshotSendRecord
}

func (h *snapshotSendRecords) Enabled(context.Context, slog.Level) bool { return true }
func (h *snapshotSendRecords) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h *snapshotSendRecords) WithGroup(string) slog.Handler            { return h }

func (h *snapshotSendRecords) Handle(_ context.Context, r slog.Record) error {
	rec := snapshotSendRecord{level: r.Level, msg: r.Message, attrs: make(map[string]slog.Value, r.NumAttrs())}
	r.Attrs(func(a slog.Attr) bool {
		rec.attrs[a.Key] = a.Value
		return true
	})
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, rec)
	return nil
}

// withMessage returns the records logged with the given message.
func (h *snapshotSendRecords) withMessage(msg string) []snapshotSendRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	var found []snapshotSendRecord
	for _, rec := range h.records {
		if rec.msg == msg {
			found = append(found, rec)
		}
	}
	return found
}

// TestDoSendSnapshot_UnresolvableHostNameWarnsAndRejects sends a snapshot to a
// replica that has an address whose host name does not resolve. The operator
// must get a warning that names the cause, and the leader a rejected transfer.
// No dial was made, so no connection event is reported.
func TestDoSendSnapshot_UnresolvableHostNameWarnsAndRejects(t *testing.T) {
	const transferSeq = 57

	// The empty label makes the name invalid, so the resolver refuses it
	// without asking a DNS server.
	reg := registry.NewRegistry()
	reg.Register(1, 2, "peer..invalid:4001")
	var failed, established atomic.Int64
	tr, err := transport.NewQUICTransport(transport.Config{
		ListenAddress:    "127.0.0.1:0",
		AdvertiseAddress: "127.0.0.1:0",
		DeploymentID:     1,
		MTLSConfig:       testMTLSConfig(t),
		EventListener: &config.EventListener{
			OnConnectionFailed:      func(config.ConnectionInfo) { failed.Add(1) },
			OnConnectionEstablished: func(config.ConnectionInfo) { established.Add(1) },
		},
	}, nil, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport: %v", err)
	}
	t.Cleanup(func() {
		if stopErr := tr.Stop(); stopErr != nil {
			t.Errorf("transport.Stop: %v", stopErr)
		}
	})

	dir := t.TempDir()
	path := filepath.Join(dir, "snapshot.dat")
	if err := os.WriteFile(path, []byte("state machine"), 0o600); err != nil {
		t.Fatalf("write snapshot.dat: %v", err)
	}
	stampSnapshotMeta(t, dir, 0)

	f := newSnapshotSendFixture(t, nil)
	logs := &snapshotSendRecords{}
	f.sender.transport = tr
	f.sender.logger = slog.New(logs)
	msg := testInstallSnapshotMsg(t, path, 0, transferSeq)
	msg.ReplicaID = 1

	f.sender.SendSnapshot(msg)
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.sender.Wait()
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the snapshot send to an unresolvable host name did not end within 10s")
	}

	if refused := logs.withMessage("snapshot send refused: the artifact could not be opened"); len(refused) != 0 {
		t.Errorf("the send ended at the artifact, before the transport: %v", refused)
	}
	warned := logs.withMessage("snapshot send failed")
	if len(warned) != 1 {
		t.Errorf("%d \"snapshot send failed\" records, want exactly 1", len(warned))
	}
	for _, rec := range warned {
		if rec.level != slog.LevelWarn {
			t.Errorf("the failed send was logged at %v, want WARN", rec.level)
		}
		if shard, to := rec.attrs["shard"].String(), rec.attrs["to"].String(); shard != "1" || to != "2" {
			t.Errorf("the warning names shard %s, to %s; want shard 1, to 2", shard, to)
		}
		sendErr, _ := rec.attrs["error"].Any().(error)
		if dnsErr, ok := errors.AsType[*net.DNSError](sendErr); !ok || !dnsErr.IsNotFound {
			t.Errorf("the warning carries error %v, want a *net.DNSError with IsNotFound", sendErr)
		}
	}
	if n := failed.Load(); n != 0 {
		t.Errorf("OnConnectionFailed ran %d times, want 0: no dial was made", n)
	}
	if n := established.Load(); n != 0 {
		t.Errorf("OnConnectionEstablished ran %d times, want 0: no dial was made", n)
	}
	f.expectSnapshotStatus(t, true, transferSeq)
}
