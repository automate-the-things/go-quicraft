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
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// heldBarrier holds every snapshot transfer of an encrypted snapshot open in
// its barrier check until release is called, and then reports itself sealed
// so the transfer ends rejected without touching the network. Only IsSealed
// is reached on that path; the embedded nil Barrier panics on anything else.
type heldBarrier struct {
	Barrier
	entered  chan struct{}
	released chan struct{}
	once     sync.Once
	calls    atomic.Int32
}

func newHeldBarrier() *heldBarrier {
	return &heldBarrier{entered: make(chan struct{}, 8), released: make(chan struct{})}
}

func (b *heldBarrier) IsSealed() bool {
	b.calls.Add(1)
	b.entered <- struct{}{}
	<-b.released
	return true
}

func (b *heldBarrier) release() { b.once.Do(func() { close(b.released) }) }

func (b *heldBarrier) waitEntered(t *testing.T, what string) {
	t.Helper()
	select {
	case <-b.entered:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s: the transfer did not start within 10s", what)
	}
}

// drainSnapshotStatuses returns the SnapshotStatus messages in the node's
// inbox as transfer seq -> rejected.
func drainSnapshotStatuses(t *testing.T, f *snapshotSendFixture) map[uint64]bool {
	t.Helper()
	got := map[uint64]bool{}
	for _, m := range f.node.DrainInbox(nil) {
		if m.Type != proto.SnapshotStatus {
			t.Fatalf("inbox holds %v, want only SnapshotStatus", m.Type)
		}
		if _, dup := got[m.Hint]; dup {
			t.Fatalf("two statuses for transfer seq %d", m.Hint)
		}
		got[m.Hint] = m.Reject
	}
	return got
}

// awaitSnapshotStatuses drains the node's inbox until it has seen want
// SnapshotStatus messages, and returns them as transfer seq -> rejected.
// Messages of other types are dropped.
func awaitSnapshotStatuses(t *testing.T, f *snapshotSendFixture, want int) map[uint64]bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	got := map[uint64]bool{}
	waitForApplyWorkersCondition(ctx, t, fmt.Sprintf("%d snapshot statuses", want), func() bool {
		for _, m := range f.node.DrainInbox(nil) {
			if m.Type != proto.SnapshotStatus {
				continue
			}
			if _, dup := got[m.Hint]; dup {
				t.Fatalf("two statuses for transfer seq %d", m.Hint)
			}
			got[m.Hint] = m.Reject
		}
		return len(got) >= want
	})
	return got
}

// snapshotStreamCount returns the number of transfers the sender holds a
// stream mark for.
func snapshotStreamCount(s *transportSender) int {
	s.streamsMu.Lock()
	defer s.streamsMu.Unlock()
	return len(s.streams)
}

// TestSendSnapshotResend_OneStreamPerReplica models a transfer held open past
// the leader's backstop (snapshotTransferTicks): the follower rejected the
// probe that followed, so the leader asks for the snapshot again while the
// first stream still runs. The second request must not open a second stream
// to the same replica; it is refused as rejected so the leader retries, and
// the retry after the running transfer ended starts a new one. Another
// replica of the shard is not held up by it.
func TestSendSnapshotResend_OneStreamPerReplica(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snapshot.dat")
	if err := os.WriteFile(path, []byte("payload"), 0o600); err != nil {
		t.Fatalf("write snapshot: %v", err)
	}
	b := newHeldBarrier()
	f := newSnapshotSendFixture(t, b)
	t.Cleanup(func() {
		b.release()
		f.sender.Wait()
	})

	f.sender.SendSnapshot(testInstallSnapshotMsg(t, path, 1, 44))
	b.waitEntered(t, "first transfer to replica 2")

	// The re-request is answered without a stream: its refusal arrives while
	// the first transfer still runs.
	f.sender.SendSnapshot(testInstallSnapshotMsg(t, path, 1, 45))
	if got := awaitSnapshotStatuses(t, f, 1); len(got) != 1 || !got[45] {
		t.Fatalf("statuses after the re-request = %v, want only seq 45 rejected", got)
	}

	other := testInstallSnapshotMsg(t, path, 1, 46)
	other.To = 3
	f.sender.SendSnapshot(other)
	b.waitEntered(t, "transfer to replica 3 while replica 2's runs")

	b.release()
	f.sender.Wait()
	if n := b.calls.Load(); n != 2 {
		t.Fatalf("%d transfers ran, want 2: the re-request to replica 2 opened a second stream", n)
	}
	if got := drainSnapshotStatuses(t, f); len(got) != 2 || !got[44] || !got[46] {
		t.Fatalf("statuses after the transfers ended = %v, want seq 44 and 46", got)
	}

	// The running transfer ended, so the leader's next request is served.
	f.sender.SendSnapshot(testInstallSnapshotMsg(t, path, 1, 47))
	f.sender.Wait()
	if n := b.calls.Load(); n != 3 {
		t.Fatalf("%d transfers ran, want 3: the request after the transfer ended was refused", n)
	}
	if got := drainSnapshotStatuses(t, f); len(got) != 1 || !got[47] {
		t.Fatalf("statuses after the last request = %v, want seq 47", got)
	}
}

// TestSendSnapshotResend_RefusalWithFullInbox: SendSnapshot runs on engine
// workers, so refusing a re-request must not wait for room in the shard's
// inbox. With the inbox full, the call returns before the refusal is
// delivered, and the refusal still arrives once the worker drains the inbox.
// A refusal reported on the calling goroutine retries against the full inbox
// until it gives up, and is lost.
func TestSendSnapshotResend_RefusalWithFullInbox(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snapshot.dat")
	if err := os.WriteFile(path, []byte("payload"), 0o600); err != nil {
		t.Fatalf("write snapshot: %v", err)
	}
	b := newHeldBarrier()
	f := newSnapshotSendFixture(t, b)
	t.Cleanup(func() {
		b.release()
		f.sender.Wait()
	})

	f.sender.SendSnapshot(testInstallSnapshotMsg(t, path, 1, 44))
	b.waitEntered(t, "first transfer to replica 2")

	filler := proto.Message{Type: proto.Heartbeat, ShardID: 1, From: 2, To: 1}
	for n := 0; f.node.Deliver(filler); n++ {
		if n > 1<<20 {
			t.Fatal("the inbox never filled")
		}
	}

	f.sender.SendSnapshot(testInstallSnapshotMsg(t, path, 1, 45))
	// The worker drains the inbox only now, after SendSnapshot returned.
	f.node.DrainInbox(nil)
	if got := awaitSnapshotStatuses(t, f, 1); len(got) != 1 || !got[45] {
		t.Fatalf("statuses after the re-request = %v, want only seq 45 rejected", got)
	}
}


// TestSendSnapshotResend_PausedRefusalWithFullInbox: the refusal of a send
// to a paused shard does not wait on the shard's inbox either. SendSnapshot
// returns with the inbox full, and the rejection arrives once the inbox is
// drained after it returned.
func TestSendSnapshotResend_PausedRefusalWithFullInbox(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snapshot.dat")
	if err := os.WriteFile(path, []byte("payload"), 0o600); err != nil {
		t.Fatalf("write snapshot: %v", err)
	}
	b := newHeldBarrier()
	b.release()
	// The engine's workers are not started: a step worker discards a paused
	// shard's inbox, so here only the test drains it.
	hcfg := config.HostConfig{
		WALDir:        t.TempDir(),
		NodeHostDir:   t.TempDir(),
		RaftAddress:   "127.0.0.1:5000",
		ListenAddress: "127.0.0.1:5000",
		DeploymentID:  1,
	}
	hcfg.SetDefaults()
	eng := engine.NewEngine(hcfg, nil, &noopSender{}, nil, nil, nil)
	node := newMinimalEngineNode(t, 1, 1)
	eng.LoadNode(node)
	t.Cleanup(func() { eng.UnloadNode(1) })
	f := &snapshotSendFixture{
		sender: &transportSender{
			transport: newTestTransport(t, &recordingTransportMetrics{}),
			engine:    eng,
			barrier:   b,
			logger:    slog.Default(),
		},
		node: node,
	}
	t.Cleanup(f.sender.Wait)
	eng.BeginPause(node)

	filler := proto.Message{Type: proto.Heartbeat, ShardID: 1, From: 2, To: 1}
	for n := 0; f.node.Deliver(filler); n++ {
		if n > 1<<20 {
			t.Fatal("the inbox never filled")
		}
	}

	f.sender.SendSnapshot(testInstallSnapshotMsg(t, path, 1, 44))
	// The worker drains the inbox only now, after SendSnapshot returned.
	f.node.DrainInbox(nil)
	if got := awaitSnapshotStatuses(t, f, 1); len(got) != 1 || !got[44] {
		t.Fatalf("statuses after the paused refusal = %v, want only seq 44 rejected", got)
	}
	if n := b.calls.Load(); n != 0 {
		t.Fatalf("%d transfers ran on a paused shard, want 0", n)
	}
}

// panicBarrier panics in the transfer's barrier check.
type panicBarrier struct {
	Barrier
	calls atomic.Int32
}

func (b *panicBarrier) IsSealed() bool {
	b.calls.Add(1)
	panic("barrier check failed")
}

// TestSendSnapshotResend_StreamReleasedAfterPanic: a transfer that panics
// reports itself rejected and releases its stream mark, so the leader's next
// request to the same replica starts a new transfer.
func TestSendSnapshotResend_StreamReleasedAfterPanic(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snapshot.dat")
	if err := os.WriteFile(path, []byte("payload"), 0o600); err != nil {
		t.Fatalf("write snapshot: %v", err)
	}
	b := &panicBarrier{}
	f := newSnapshotSendFixture(t, b)
	t.Cleanup(f.sender.Wait)

	f.sender.SendSnapshot(testInstallSnapshotMsg(t, path, 1, 44))
	f.sender.Wait()
	if got := drainSnapshotStatuses(t, f); len(got) != 1 || !got[44] {
		t.Fatalf("statuses after the panic = %v, want seq 44 rejected", got)
	}
	if n := snapshotStreamCount(f.sender); n != 0 {
		t.Fatalf("%d stream marks held after the panicking transfer, want 0", n)
	}

	f.sender.SendSnapshot(testInstallSnapshotMsg(t, path, 1, 45))
	f.sender.Wait()
	if n := b.calls.Load(); n != 2 {
		t.Fatalf("%d transfers ran, want 2: the request after the panic was refused", n)
	}
	if got := drainSnapshotStatuses(t, f); len(got) != 1 || !got[45] {
		t.Fatalf("statuses after the second request = %v, want seq 45 rejected", got)
	}
}

// TestSendSnapshotResend_StreamReleasedWhenPaused: a request for a paused
// shard is refused without a transfer, and leaves no stream mark
// behind, which would refuse every request after the resume.
func TestSendSnapshotResend_StreamReleasedWhenPaused(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snapshot.dat")
	if err := os.WriteFile(path, []byte("payload"), 0o600); err != nil {
		t.Fatalf("write snapshot: %v", err)
	}
	b := newHeldBarrier()
	b.release()
	f := newSnapshotSendFixture(t, b)
	t.Cleanup(f.sender.Wait)
	f.sender.engine.BeginPause(f.node)

	f.sender.SendSnapshot(testInstallSnapshotMsg(t, path, 1, 44))
	f.sender.Wait()
	if n := b.calls.Load(); n != 0 {
		t.Fatalf("%d transfers ran on a paused shard, want 0", n)
	}
	// The rejection goes to the paused shard's inbox, which the step worker
	// discards while the pause lasts, so it is not looked for here.
	if n := snapshotStreamCount(f.sender); n != 0 {
		t.Fatalf("%d stream marks held after the paused refusal, want 0", n)
	}
}
