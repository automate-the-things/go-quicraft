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
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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

	// The re-request is answered at once, before any stream starts.
	f.sender.SendSnapshot(testInstallSnapshotMsg(t, path, 1, 45))
	if got := drainSnapshotStatuses(t, f); len(got) != 1 || !got[45] {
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
