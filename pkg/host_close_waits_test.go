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
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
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

// awaitLogged waits for logs to contain want.
func awaitLogged(t *testing.T, logs *lockedLogBuffer, want string) {
	t.Helper()
	deadline := time.Now().Add(closeWaitsDeadline)
	for !strings.Contains(logs.String(), want) {
		if time.Now().After(deadline) {
			t.Fatalf("no WARN %q within %v; logs:\n%s", want, closeWaitsDeadline, logs.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// importCloseWatcherFrame is the frame of the goroutine of ImportSnapshot that
// cancels the import once Close begins.
const importCloseWatcherFrame = ".(*Host).ImportSnapshot.func1("

// awaitImportsCancelledByClose waits until Close waits for the running imports
// and its cancel has reached each of them. Close begins before that cancel
// does, so an import released in between can still run to its end.
func awaitImportsCancelledByClose(t *testing.T) {
	t.Helper()
	if err := waitForGoroutineIn(closeWaitsDeadline, "(*Host).awaitCloseWaiters"); err != nil {
		t.Fatalf("Close did not wait for the running import: %v", err)
	}
	buf := make([]byte, 1<<20)
	if !waitUntil(closeWaitsDeadline, func() bool {
		n := runtime.Stack(buf, true)
		if n == len(buf) {
			buf = make([]byte, 2*len(buf)) // truncated: look again
			return false
		}
		return !strings.Contains(string(buf[:n]), importCloseWatcherFrame)
	}) {
		t.Fatalf("the cancel of Close did not reach the running import within %v", closeWaitsDeadline)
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
	awaitImportsCancelledByClose(t)
	releaseOnce.Do(func() { close(release) })
	if err := awaitCloseResult(t, closeErr, "Close"); err != nil {
		t.Fatalf("Close = %v", err)
	}
	after := treeState(t, root)

	if err := awaitCloseResult(t, importErr, "ImportSnapshot"); !errors.Is(err, ErrClosed) {
		t.Fatalf("ImportSnapshot = %v, want ErrClosed", err)
	}
	final := treeState(t, root)
	snapName := filepath.Base(engine.SnapshotSaveDir("", f.shardID, f.replicaID, 42))
	for path := range final {
		if name := filepath.Base(path); strings.HasPrefix(name, engine.ImportStageDirPrefix) || name == snapName {
			t.Fatalf("%s is left after the cancelled import: it did not roll back", path)
		}
	}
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
	awaitLogged(t, logs, want)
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

// TestHostClose_CloseWaitsForRunningStopReplica: a Close that begins while a
// StopReplica is still in its state machine's Close waits for it as it does
// for a StopShard, and joins its error into its own result.
func TestHostClose_CloseWaitsForRunningStopReplica(t *testing.T) {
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
	go func() { stopErr <- h.StopReplica(1, 1) }()
	awaitSignal(t, entered, "StopReplica did not reach the state machine's Close")

	closeErr := make(chan error, 1)
	go func() { closeErr <- h.Close() }()
	if err := waitForGoroutineIn(closeWaitsDeadline, "(*Host).awaitCloseWaiters"); err != nil {
		t.Fatalf("Close did not wait for the running StopReplica: %v", err)
	}
	select {
	case err := <-closeErr:
		t.Fatalf("Close returned %v while StopReplica was still closing the state machine", err)
	default:
	}

	releaseOnce.Do(func() { close(release) })
	if err := awaitCloseResult(t, stopErr, "StopReplica"); !errors.Is(err, errCloseSM) {
		t.Fatalf("StopReplica = %v, want the state machine's Close error", err)
	}
	if err := awaitCloseResult(t, closeErr, "Close"); !errors.Is(err, errCloseSM) {
		t.Fatalf("Close = %v, want it to join the state machine Close error of the "+
			"StopReplica it waited for", err)
	}
}

// closeGatedFloorDB fails RemoveEntriesTo once Close has begun: it signals
// entered, waits for begun to close and returns errImportTransient.
type closeGatedFloorDB struct {
	logdb.LogDB
	entered chan struct{}
	begun   <-chan struct{}
	// failSnapshotReads makes GetSnapshot return errImportTransient.
	failSnapshotReads atomic.Bool
}

func (d *closeGatedFloorDB) GetSnapshot(shardID, replicaID uint64) (logdb.Snapshot, error) {
	if d.failSnapshotReads.Load() {
		return logdb.Snapshot{}, errImportTransient
	}
	return d.LogDB.GetSnapshot(shardID, replicaID)
}

func (d *closeGatedFloorDB) RemoveEntriesTo(uint64, uint64, uint64) error {
	close(d.entered)
	select {
	case <-d.begun:
	case <-time.After(closeWaitsDeadline):
	}
	return errImportTransient
}

// TestHostClose_ImportErrorAfterCloseBeganIsKept: an import that recorded its
// snapshot and then failed to advance the log floor after Close began returns
// that failure joined with ErrClosed, not a bare ErrClosed that reads as
// "rolled back".
func TestHostClose_ImportErrorAfterCloseBeganIsKept(t *testing.T) {
	const shardID, replicaID uint64 = 7, 3
	cfg := testHostConfig(t)
	real := memdb.New()
	db := &closeGatedFloorDB{LogDB: real, entered: make(chan struct{})}
	h, err := NewHost(cfg, WithLogDB(db), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { _ = h.Close() })
	db.begun = h.closeStartC
	if err := real.SaveBootstrap(shardID, replicaID, logdb.Bootstrap{
		Addresses: map[uint64]string{replicaID: "127.0.0.1:5000"},
	}); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	artifact := buildSnapshotArtifact(t, 900, 5, 0, proto.Membership{},
		snapshotEnvelope([]byte("CLOSE-DURING-FLOOR")))

	importErr := make(chan error, 1)
	go func() {
		importErr <- h.ImportSnapshot(context.Background(), shardID, bytes.NewReader(artifact))
	}()
	awaitSignal(t, db.entered, "the import did not reach the log floor advance")

	closeErr := make(chan error, 1)
	go func() { closeErr <- h.Close() }()
	err = awaitCloseResult(t, importErr, "ImportSnapshot")
	if !errors.Is(err, ErrClosed) || !errors.Is(err, errImportTransient) {
		t.Fatalf("ImportSnapshot = %v, want both ErrClosed and the log store's error", err)
	}
	if err := awaitCloseResult(t, closeErr, "Close"); err != nil {
		t.Fatalf("Close = %v", err)
	}
}

// closeImportHost is a stopped shard on a host whose log store fails every log
// floor advance, so a complete import records its snapshot and then fails.
type closeImportHost struct {
	host    *Host
	db      *closeGatedFloorDB
	shardID uint64
	logs    *lockedLogBuffer
}

func newCloseImportHost(t *testing.T) *closeImportHost {
	t.Helper()
	const shardID, replicaID uint64 = 7, 3
	begun := make(chan struct{})
	close(begun)
	store := memdb.New()
	db := &closeGatedFloorDB{LogDB: store, entered: make(chan struct{}), begun: begun}
	logs := &lockedLogBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
	h, err := NewHost(testHostConfig(t), WithLogDB(db), WithoutTransport(), WithoutEncryption(), WithLogger(logger))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { _ = h.Close() })
	if err := store.SaveBootstrap(shardID, replicaID, logdb.Bootstrap{
		Addresses: map[uint64]string{replicaID: "127.0.0.1:5000"},
	}); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	return &closeImportHost{host: h, db: db, shardID: shardID, logs: logs}
}

// record imports artifact, which is recorded and fails at the log floor.
func (c *closeImportHost) record(t *testing.T, artifact []byte) {
	t.Helper()
	err := c.host.ImportSnapshot(context.Background(), c.shardID, bytes.NewReader(artifact))
	if !errors.Is(err, errImportTransient) {
		t.Fatalf("first ImportSnapshot = %v, want the log store's error", err)
	}
}

// startHeld imports artifact under ctx with a reader that blocks half way, and
// returns once it does: the import's result and the reader's release.
func (c *closeImportHost) startHeld(ctx context.Context, t *testing.T, artifact []byte) (<-chan error, func()) {
	t.Helper()
	return c.startHeldReader(ctx, t, artifact, func(r io.Reader) io.Reader { return r })
}

// startHeldReader is startHeld with the blocking reader passed through wrap.
func (c *closeImportHost) startHeldReader(ctx context.Context, t *testing.T, artifact []byte,
	wrap func(io.Reader) io.Reader) (<-chan error, func()) {
	t.Helper()
	releaseC := make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseC) })
	t.Cleanup(release)
	r := &halfBlockingReader{
		data:    artifact,
		half:    len(artifact) / 2,
		reached: make(chan struct{}),
		release: releaseC,
	}
	result := make(chan error, 1)
	go func() { result <- c.host.ImportSnapshot(ctx, c.shardID, wrap(r)) }()
	awaitSignal(t, r.reached, "the import did not read half its artifact")
	if err := waitForGoroutineIn(closeWaitsDeadline, importCloseWatcherFrame); err != nil {
		t.Fatalf("the held import does not watch for Close: %v", err)
	}
	return result, release
}

// closeWaitsArtifact is an artifact whose header is well within its first half.
func closeWaitsArtifact(t *testing.T) []byte {
	t.Helper()
	return buildSnapshotArtifact(t, 900, 5, 0, proto.Membership{},
		snapshotEnvelope(bytes.Repeat([]byte("CLOSE-WAITS"), 1<<15)))
}

// TestHostClose_WarnsOnHeldImport: a Close held by an import whose reader does
// not return logs one WARN naming the import, and returns once the reader has.
func TestHostClose_WarnsOnHeldImport(t *testing.T) {
	c := newCloseImportHost(t)
	importErr, release := c.startHeld(context.Background(), t, closeWaitsArtifact(t))

	closeErr := make(chan error, 1)
	go func() { closeErr <- c.host.Close() }()
	const want = "host close still waiting for running snapshot imports"
	awaitLogged(t, c.logs, want)
	select {
	case err := <-closeErr:
		t.Fatalf("Close returned %v while the import was still running", err)
	default:
	}
	release()
	if err := awaitCloseResult(t, closeErr, "Close"); err != nil {
		t.Fatalf("Close = %v", err)
	}
	if err := awaitCloseResult(t, importErr, "ImportSnapshot"); !errors.Is(err, ErrClosed) {
		t.Fatalf("ImportSnapshot = %v, want ErrClosed", err)
	}
	if n := strings.Count(c.logs.String(), "host close still waiting"); n != 1 {
		t.Fatalf("%d WARNs for held waits, want only the one for the import; logs:\n%s", n, c.logs.String())
	}
}

// TestHostClose_WarnsOnHeldRemovalAndStop: the waits for a running data
// removal and a running stop each log one WARN that names what is held.
func TestHostClose_WarnsOnHeldRemovalAndStop(t *testing.T) {
	for _, tc := range []struct {
		name string
		wg   func(*Host) *sync.WaitGroup
		want string
	}{
		{"removal", func(h *Host) *sync.WaitGroup { return &h.removeDataWG }, "running data removals"},
		{"stop", func(h *Host) *sync.WaitGroup { return &h.stopWG }, "running shard stops"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCloseImportHost(t)
			wg := tc.wg(c.host)
			if !c.host.admitCloseWaiter(wg) {
				t.Fatal("the held call was not admitted")
			}
			done := sync.OnceFunc(wg.Done)
			t.Cleanup(done)

			closeErr := make(chan error, 1)
			go func() { closeErr <- c.host.Close() }()
			awaitLogged(t, c.logs, "host close still waiting for "+tc.want)
			done()
			if err := awaitCloseResult(t, closeErr, "Close"); err != nil {
				t.Fatalf("Close = %v", err)
			}
			if n := strings.Count(c.logs.String(), "host close still waiting"); n != 1 {
				t.Fatalf("%d WARNs for held waits, want one; logs:\n%s", n, c.logs.String())
			}
		})
	}
}

// expiringContext is a context whose deadline passes when expired is closed.
type expiringContext struct {
	context.Context
	expired chan struct{}
}

func (c *expiringContext) Done() <-chan struct{} { return c.expired }

func (c *expiringContext) Err() error {
	select {
	case <-c.expired:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

// TestHostClose_InterruptedImportSaysWhoEndedIt: an import Close interrupts
// returns ErrClosed. The end of the caller's own context during Close stays
// visible beside it, and Close's own cancel is never reported as the caller's.
// The retry of a recorded import also says that it must be repeated.
func TestHostClose_InterruptedImportSaysWhoEndedIt(t *testing.T) {
	const repeat = "repeat the import with the same artifact"
	for _, recorded := range []bool{false, true} {
		for _, tc := range []struct {
			name         string
			callerCtx    func() (context.Context, func())
			want, refuse []error
		}{
			{
				"close only",
				func() (context.Context, func()) { return context.Background(), func() {} },
				nil,
				[]error{ErrCanceled, context.Canceled, ErrTimeout},
			},
			{
				"caller cancels",
				func() (context.Context, func()) { return context.WithCancel(context.Background()) },
				[]error{ErrCanceled, context.Canceled},
				[]error{ErrTimeout},
			},
			{
				"caller deadline passes",
				func() (context.Context, func()) {
					c := &expiringContext{Context: context.Background(), expired: make(chan struct{})}
					return c, sync.OnceFunc(func() { close(c.expired) })
				},
				[]error{ErrTimeout, context.DeadlineExceeded},
				[]error{ErrCanceled},
			},
		} {
			t.Run(fmt.Sprintf("%s/recorded=%v", tc.name, recorded), func(t *testing.T) {
				c := newCloseImportHost(t)
				artifact := closeWaitsArtifact(t)
				if recorded {
					c.record(t, artifact)
				}
				ctx, endCaller := tc.callerCtx()
				t.Cleanup(endCaller)
				importErr, release := c.startHeld(ctx, t, artifact)

				closeErr := make(chan error, 1)
				go func() { closeErr <- c.host.Close() }()
				awaitImportsCancelledByClose(t)
				endCaller()
				release()

				err := awaitCloseResult(t, importErr, "ImportSnapshot")
				for _, want := range append([]error{ErrClosed}, tc.want...) {
					if !errors.Is(err, want) {
						t.Errorf("ImportSnapshot = %v, want it to match %v", err, want)
					}
				}
				for _, refuse := range tc.refuse {
					if errors.Is(err, refuse) {
						t.Errorf("ImportSnapshot = %v, must not match %v", err, refuse)
					}
				}
				if got := strings.Contains(err.Error(), repeat); got != recorded {
					t.Errorf("ImportSnapshot = %q: says %q = %v, want %v", err, repeat, got, recorded)
				}
				if err := awaitCloseResult(t, closeErr, "Close"); err != nil {
					t.Fatalf("Close = %v", err)
				}
			})
		}
	}
}

// TestImportSnapshot_CancelledRetrySaysRepeat: a caller who cancels the retry
// of a recorded import, with no Close running, gets its own cancel and is told
// to repeat the import.
func TestImportSnapshot_CancelledRetrySaysRepeat(t *testing.T) {
	c := newCloseImportHost(t)
	artifact := closeWaitsArtifact(t)
	c.record(t, artifact)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	importErr, release := c.startHeld(ctx, t, artifact)
	cancel()
	release()
	err := awaitCloseResult(t, importErr, "ImportSnapshot")
	if !errors.Is(err, ErrCanceled) || !errors.Is(err, context.Canceled) || errors.Is(err, ErrClosed) {
		t.Fatalf("ImportSnapshot = %v, want the caller's cancel only", err)
	}
	if !strings.Contains(err.Error(), "repeat the import with the same artifact") {
		t.Fatalf("ImportSnapshot = %q, want it to say the import must be repeated", err)
	}
}

// contextErrReader returns ctx.Err() itself from a Read that ends after ctx
// has, as a reader over a request body does.
type contextErrReader struct {
	io.Reader
	ctx context.Context
}

func (r *contextErrReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if ctxErr := r.ctx.Err(); ctxErr != nil {
		return 0, ctxErr
	}
	return n, err
}

// TestImportSnapshot_ReaderReturnsCallerContextError: when the reader returns
// the raw error of the caller's ended context, the import's error matches the
// quicraft sentinel too, with and without a Close running, and the retry of a
// recorded import still says that it must be repeated.
func TestImportSnapshot_ReaderReturnsCallerContextError(t *testing.T) {
	const repeat = "repeat the import with the same artifact"
	for _, end := range []struct {
		name                  string
		cause, want, unwanted error
	}{
		{"cancel", context.Canceled, ErrCanceled, ErrTimeout},
		{"deadline", context.DeadlineExceeded, ErrTimeout, ErrCanceled},
	} {
		for _, closing := range []bool{false, true} {
			for _, recorded := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/closing=%v/recorded=%v", end.name, closing, recorded), func(t *testing.T) {
					c := newCloseImportHost(t)
					artifact := closeWaitsArtifact(t)
					if recorded {
						c.record(t, artifact)
					}
					ctx, endCaller := context.WithCancel(context.Background())
					if errors.Is(end.cause, context.DeadlineExceeded) {
						e := &expiringContext{Context: context.Background(), expired: make(chan struct{})}
						ctx, endCaller = e, sync.OnceFunc(func() { close(e.expired) })
					}
					t.Cleanup(endCaller)
					importErr, release := c.startHeldReader(ctx, t, artifact, func(r io.Reader) io.Reader {
						return &contextErrReader{Reader: r, ctx: ctx}
					})
					closeErr := make(chan error, 1)
					if closing {
						go func() { closeErr <- c.host.Close() }()
						awaitImportsCancelledByClose(t)
					}
					endCaller()
					release()

					err := awaitCloseResult(t, importErr, "ImportSnapshot")
					if !errors.Is(err, end.want) || !errors.Is(err, end.cause) || errors.Is(err, end.unwanted) {
						t.Errorf("ImportSnapshot = %v, want it to match %v and %v and not %v",
							err, end.want, end.cause, end.unwanted)
					}
					if got := errors.Is(err, ErrClosed); got != closing {
						t.Errorf("ImportSnapshot = %v: matches ErrClosed = %v, want %v", err, got, closing)
					}
					if got := err != nil && strings.Contains(err.Error(), repeat); got != recorded {
						t.Errorf("ImportSnapshot = %v: says %q = %v, want %v", err, repeat, got, recorded)
					}
					if closing {
						if err := awaitCloseResult(t, closeErr, "Close"); err != nil {
							t.Fatalf("Close = %v", err)
						}
					}
				})
			}
		}
	}
}

// TestHostClose_ImportWaitingForLockSaysRepeat: an import that ends while it
// waits for the shard's import lock says that it must be repeated when its
// snapshot is already recorded. When the record cannot be read, it says that
// this is not known and that the import must be repeated, and its error matches
// the read error too. One that is not recorded returns the plain error.
func TestHostClose_ImportWaitingForLockSaysRepeat(t *testing.T) {
	const (
		repeat   = "repeat the import with the same artifact"
		recorded = "the imported snapshot is already recorded but"
		unknown  = "it is not known whether the imported snapshot is already recorded"
	)
	for _, tc := range []struct {
		name                          string
		recorded, unreadable, closing bool
		// says lists which of the texts above the error must contain; it must
		// contain none of the others.
		says []string
	}{
		{name: "recorded, close", recorded: true, closing: true, says: []string{repeat, recorded}},
		{name: "recorded, caller cancels", recorded: true, says: []string{repeat, recorded}},
		{name: "not recorded, close", closing: true},
		{name: "not recorded, caller cancels"},
		{name: "record unreadable, close", recorded: true, unreadable: true, closing: true, says: []string{repeat, unknown}},
		{name: "record unreadable, caller cancels", recorded: true, unreadable: true, says: []string{repeat, unknown}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCloseImportHost(t)
			artifact := closeWaitsArtifact(t)
			if tc.recorded {
				c.record(t, artifact)
			}
			heldErr, release := c.startHeld(context.Background(), t, artifact)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			waitingErr := make(chan error, 1)
			go func() { waitingErr <- c.host.ImportSnapshot(ctx, c.shardID, bytes.NewReader(artifact)) }()
			waitForShardLockRefs(t, &c.host.importLocks, c.shardID, 2)
			c.db.failSnapshotReads.Store(tc.unreadable)

			want := ErrCanceled
			closeErr := make(chan error, 1)
			if tc.closing {
				want = ErrClosed
				go func() { closeErr <- c.host.Close() }()
			} else {
				cancel()
			}
			err := awaitCloseResult(t, waitingErr, "the waiting ImportSnapshot")
			if !errors.Is(err, want) || errors.Is(err, ErrCanceled) == tc.closing || errors.Is(err, ErrTimeout) {
				t.Errorf("the waiting ImportSnapshot = %v, want only %v", err, want)
			}
			if got := errors.Is(err, errImportTransient); got != tc.unreadable {
				t.Errorf("the waiting ImportSnapshot = %v: matches the read error = %v, want %v", err, got, tc.unreadable)
			}
			for _, text := range []string{repeat, recorded, unknown} {
				wantText := slices.Contains(tc.says, text)
				if got := err != nil && strings.Contains(err.Error(), text); got != wantText {
					t.Errorf("the waiting ImportSnapshot = %v: says %q = %v, want %v", err, text, got, wantText)
				}
			}

			if !tc.closing {
				go func() { closeErr <- c.host.Close() }()
			}
			awaitImportsCancelledByClose(t)
			release()
			if err := awaitCloseResult(t, heldErr, "the ImportSnapshot that holds the lock"); !errors.Is(err, ErrClosed) {
				t.Errorf("the ImportSnapshot that holds the lock = %v, want ErrClosed", err)
			}
			if err := awaitCloseResult(t, closeErr, "Close"); err != nil {
				t.Fatalf("Close = %v", err)
			}
		})
	}
}
