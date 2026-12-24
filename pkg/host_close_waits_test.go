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
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// Host.Close releases NodeHostDir and closes the LogDB last. A StopShard it
// did not claim, or an ImportSnapshot still writing, must therefore have
// ended first, or the caller restarts over a state machine still closing or a
// snapshot tree still being written.

// closeWaitsDeadline bounds every wait in these tests.
const closeWaitsDeadline = 30 * time.Second

// gatedCloseSM is a closeFailingSM whose Close signals entered, blocks until
// release is closed and then fails with errCloseSM.
type gatedCloseSM struct {
	closeFailingSM
	entered chan struct{}
	release <-chan struct{}
}

func (m *gatedCloseSM) Close(context.Context) error {
	close(m.entered)
	<-m.release
	return errCloseSM
}

// awaitSignal waits for c to be closed or to deliver, failing with what.
func awaitSignal(t *testing.T, c <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-c:
	case <-time.After(closeWaitsDeadline):
		t.Fatalf("%s within %v", what, closeWaitsDeadline)
	}
}

// awaitCloseResult waits for one error on c, failing with what.
func awaitCloseResult(t *testing.T, c <-chan error, what string) error {
	t.Helper()
	select {
	case err := <-c:
		return err
	case <-time.After(closeWaitsDeadline):
		t.Fatalf("%s did not return within %v", what, closeWaitsDeadline)
		return nil
	}
}

// TestHostClose_CloseWaitsForRunningStopShard: a Close that begins while a
// StopShard is still in its state machine's Close does not return before that
// Close has, and joins its error into its own result.
func TestHostClose_CloseWaitsForRunningStopShard(t *testing.T) {
	h := newTestHost(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	create := func(uint64, uint64) interface{} {
		return &gatedCloseSM{entered: entered, release: release}
	}
	if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, create, testShardConfig(1, 1)); err != nil {
		t.Fatalf("StartShard: %v", err)
	}

	stopErr := make(chan error, 1)
	go func() { stopErr <- h.StopShard(1) }()
	awaitSignal(t, entered, "StopShard did not reach the state machine's Close")

	closeErr := make(chan error, 1)
	go func() { closeErr <- h.Close() }()
	if err := waitForGoroutineIn(closeWaitsDeadline, "(*Host).awaitCloseWaiters"); err != nil {
		t.Fatalf("Close did not wait for the running StopShard: %v", err)
	}
	select {
	case err := <-closeErr:
		t.Fatalf("Close returned %v while StopShard was still closing the state machine", err)
	default:
	}

	releaseOnce.Do(func() { close(release) })
	if err := awaitCloseResult(t, stopErr, "StopShard"); !errors.Is(err, errCloseSM) {
		t.Fatalf("StopShard = %v, want the state machine's Close error", err)
	}
	if err := awaitCloseResult(t, closeErr, "Close"); !errors.Is(err, errCloseSM) {
		t.Fatalf("Close = %v, want it to join the state machine Close error of the "+
			"StopShard it waited for", err)
	}
}

// TestHostClose_StopShardFromListenerDuringCloseEnds: a StopShard called from a
// dispatched listener, whose state machine Close holds it until Close has
// begun, ends, and so does Close: neither waits for itself.
func TestHostClose_StopShardFromListenerDuringCloseEnds(t *testing.T) {
	cfg := testHostConfig(t)
	var h *Host
	entered := make(chan struct{})
	stopErr := make(chan error, 1)
	var once sync.Once
	cfg.EventListener = &config.EventListener{
		OnLeaderUpdated: func(info config.LeaderInfo) {
			if info.LeaderID != info.ReplicaID {
				return
			}
			once.Do(func() { stopErr <- h.StopShard(info.ShardID) })
		},
	}
	var err error
	h, err = NewHost(cfg, WithMemoryLogDB(), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { _ = h.Close() })
	create := func(uint64, uint64) interface{} {
		return &gatedCloseSM{entered: entered, release: h.closeStartC}
	}
	if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, create, testShardConfig(1, 1)); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	awaitSignal(t, entered, "the listener's StopShard did not reach the state machine's Close")

	closeErr := make(chan error, 1)
	go func() { closeErr <- h.Close() }()
	if err := awaitCloseResult(t, stopErr, "StopShard from the listener"); !errors.Is(err, errCloseSM) {
		t.Fatalf("StopShard from the listener = %v, want the state machine's Close error", err)
	}
	if err := awaitCloseResult(t, closeErr, "Close"); !errors.Is(err, errCloseSM) {
		t.Fatalf("Close = %v, want the listener's stop's Close error joined", err)
	}
}

// halfBlockingReader delivers the first half bytes of data, then signals
// reached and blocks in Read until release is closed, then delivers the rest.
type halfBlockingReader struct {
	data    []byte
	half    int
	offset  int
	blocked bool
	reached chan struct{}
	release <-chan struct{}
}

func (r *halfBlockingReader) Read(p []byte) (int, error) {
	if r.offset >= len(r.data) {
		return 0, io.EOF
	}
	limit := len(r.data)
	if !r.blocked {
		if r.offset >= r.half {
			r.blocked = true
			close(r.reached)
			<-r.release
		} else {
			limit = r.half
		}
	}
	n := copy(p, r.data[r.offset:limit])
	r.offset += n
	return n, nil
}

// treeState records every path under root with its size and modification time.
func treeState(t *testing.T, root string) map[string]string {
	t.Helper()
	state := make(map[string]string)
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		state[path] = fmt.Sprintf("%v %v %d", info.ModTime(), info.Mode(), info.Size())
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	return state
}

// TestHostClose_CloseWaitsForRunningImport: a Close that begins while an
// ImportSnapshot's reader is blocked half way returns only after the import
// has ended, so nothing under NodeHostDir changes after Close returned, and the
// import, cancelled by Close, returns ErrClosed.
func TestHostClose_CloseWaitsForRunningImport(t *testing.T) {
	f := newImportFixture(t)
	root := f.host.cfg.NodeHostDir

	payload := make([]byte, 4<<20)
	for i := range payload {
		payload[i] = byte(i)
	}
	artifact := buildSnapshotArtifact(t, 42, 1, 0, proto.Membership{}, payload)
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	r := &halfBlockingReader{
		data:    artifact,
		half:    len(artifact) - len(payload)/2,
		reached: make(chan struct{}),
		release: release,
	}

	importErr := make(chan error, 1)
	go func() {
		importErr <- f.host.ImportSnapshot(context.Background(), f.shardID, r, WithImportDataDir(""))
	}()
	awaitSignal(t, r.reached, "the import did not read half its payload")

	closeErr := make(chan error, 1)
	go func() { closeErr <- f.host.Close() }()
	if err := waitForGoroutineIn(closeWaitsDeadline, "(*Host).awaitCloseWaiters"); err != nil {
		t.Fatalf("Close did not wait for the running import: %v", err)
	}
	releaseOnce.Do(func() { close(release) })
	if err := awaitCloseResult(t, closeErr, "Close"); err != nil {
		t.Fatalf("Close = %v", err)
	}
	after := treeState(t, root)

	if err := awaitCloseResult(t, importErr, "ImportSnapshot"); !errors.Is(err, ErrClosed) {
		t.Fatalf("ImportSnapshot = %v, want ErrClosed", err)
	}
	final := treeState(t, root)
	for path, st := range final {
		if after[path] != st {
			t.Fatalf("%s changed after Close returned (%q, then %q): the import still "+
				"wrote under NodeHostDir", path, after[path], st)
		}
	}
	for path := range after {
		if _, ok := final[path]; !ok {
			t.Fatalf("%s was removed after Close returned: the import still "+
				"wrote under NodeHostDir", path)
		}
	}
}

// TestHostClose_WarnsOnHeldSnapshotSend: a Close that waits for a snapshot
// send held open past closeWaitWarnAfter logs one WARN naming the wait, and
// still waits for it.
func TestHostClose_WarnsOnHeldSnapshotSend(t *testing.T) {
	cfg := testHostConfig(t)
	logs := &lockedLogBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
	h, err := NewHost(cfg, WithMemoryLogDB(), WithoutTransport(), WithoutEncryption(), WithLogger(logger))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { _ = h.Close() })

	// A send held open: the transport sender's count of running sends.
	ts := &transportSender{}
	ts.snapshotWg.Add(1)
	h.sender = ts
	var doneOnce sync.Once
	t.Cleanup(func() { doneOnce.Do(ts.snapshotWg.Done) })

	closeErr := make(chan error, 1)
	go func() { closeErr <- h.Close() }()
	const want = "host close still waiting for snapshot sends"
	deadline := time.Now().Add(closeWaitsDeadline)
	for !strings.Contains(logs.String(), want) {
		if time.Now().After(deadline) {
			t.Fatalf("no WARN %q within %v of a Close held by a snapshot send; logs:\n%s",
				want, closeWaitsDeadline, logs.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case err := <-closeErr:
		t.Fatalf("Close returned %v while a snapshot send was still running", err)
	default:
	}
	doneOnce.Do(ts.snapshotWg.Done)
	if err := awaitCloseResult(t, closeErr, "Close"); err != nil {
		t.Fatalf("Close = %v", err)
	}
	if n := strings.Count(logs.String(), want); n != 1 {
		t.Fatalf("WARN logged %d times, want once", n)
	}
}
