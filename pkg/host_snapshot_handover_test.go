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
	"crypto/x509"
	"errors"
	"fmt"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/transport"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

// sendStall holds the first caller that reaches it once it is armed, until it
// is released. Every later caller passes.
type sendStall struct {
	armed   atomic.Bool
	hit     chan struct{}
	release chan struct{}
	once    sync.Once
}

func newSendStall() *sendStall {
	return &sendStall{hit: make(chan struct{}), release: make(chan struct{})}
}

func (s *sendStall) wait() {
	if s.armed.CompareAndSwap(true, false) {
		close(s.hit)
		<-s.release
	}
}

func (s *sendStall) end() { s.once.Do(func() { close(s.release) }) }

// awaitHit waits until a caller is held.
func (s *sendStall) awaitHit(t *testing.T, what string) {
	t.Helper()
	select {
	case <-s.hit:
	case <-time.After(transferWait):
		t.Fatalf("%s was never reached", what)
	}
}

// stallingFS is the real filesystem with a stall in the open of a snapshot's
// data file and one in the read that starts at or after readAt.
type stallingFS struct {
	osSnapshotFS
	onOpen atomic.Pointer[func()]
	open   *sendStall
	read   *sendStall
	readAt atomic.Int64
}

func (f *stallingFS) Open(name string) (snapshotFile, error) {
	if filepath.Base(name) != "snapshot.dat" {
		return f.osSnapshotFS.Open(name)
	}
	if onOpen := f.onOpen.Load(); onOpen != nil {
		(*onOpen)()
	}
	f.open.wait()
	file, err := f.osSnapshotFS.Open(name)
	if err != nil {
		return nil, err
	}
	return &stallingFile{snapshotFile: file, fs: f}, nil
}

type stallingFile struct {
	snapshotFile
	fs   *stallingFS
	read int64
}

func (f *stallingFile) Read(p []byte) (int, error) {
	if f.read >= f.fs.readAt.Load() {
		f.fs.read.wait()
	}
	n, err := f.snapshotFile.Read(p)
	f.read += int64(n)
	return n, err
}

// stallingVerifier is a PeerVerifier that accepts every peer, held by gate
// until the message handlers are in place and by dial once that is armed.
type stallingVerifier struct {
	handlerGate
	dial *sendStall
}

func (v stallingVerifier) Verify(ctx context.Context, certs []*x509.Certificate, a, b []byte) error {
	if err := v.handlerGate.Verify(ctx, certs, a, b); err != nil {
		return err
	}
	v.dial.wait()
	return nil
}

// heartbeatCounter counts the heartbeats a host gets, by the replica that
// sent them.
type heartbeatCounter struct {
	engineDeliverer
	from [6]atomic.Uint64
}

func (d *heartbeatCounter) DeliverMessage(shardID uint64, msg proto.Message) bool {
	if msg.Type == proto.Heartbeat && shardID == transferShard && msg.From < uint64(len(d.from)) {
		d.from[msg.From].Add(1)
	}
	return d.engineDeliverer.DeliverMessage(shardID, msg)
}

// handoverHeartbeats is the number of heartbeats watched on each side of the
// handover, and while the transfer stands still.
const handoverHeartbeats = 10

// awaitMore waits until replica leader has sent handoverHeartbeats more
// heartbeats, and reports whether it did within timeout.
func (d *heartbeatCounter) awaitMore(leader uint64, timeout time.Duration) bool {
	want := d.from[leader].Load() + handoverHeartbeats
	return waitUntil(timeout, func() bool { return d.from[leader].Load() >= want })
}

// snapshotsReceivedMetrics counts the snapshots a host has received.
type snapshotsReceivedMetrics struct {
	NoOpMetricsCollector
	received atomic.Uint64
}

func (m *snapshotsReceivedMetrics) IncSnapshotsReceived(uint64, int64, time.Duration) {
	m.received.Add(1)
}

// handoverShape is what a handoverCluster is made of.
type handoverShape struct {
	hosts, behind int
	// rate is the MaxSnapshotSendRate of every host.
	rate int64
	// rttMillis is the RTTMillisecond of every host; zero is the default.
	rttMillis uint64
	shard     func(shardID, replicaID uint64) config.Config
	// listener hears the events of every host; nil hears none.
	listener *config.EventListener
}

// handoverCluster is hosts of one shard, of which some have been stopped for
// so long that the leader can bring them up only with a snapshot.
type handoverCluster struct {
	*transferCluster
	fs        []*stallingFS
	verifiers []stallingVerifier
	beats     []*heartbeatCounter
	received  []*snapshotsReceivedMetrics
	members   map[uint64]string
	configs   []config.Config

	// Replica IDs. lagging are all that were stopped, and behind is the first
	// of them.
	leader, behind, healthy uint64
	lagging                 []uint64
}

func (c *handoverCluster) sender() *transportSender {
	return c.hosts[c.leader-1].sender.(*transportSender)
}

// newHandoverCluster is three hosts, one of them behind. No election but the
// one it asks for takes place: the leader keeps its role however long a stall
// or a loaded machine holds it.
func newHandoverCluster(t *testing.T) *handoverCluster {
	t.Helper()
	return newHandoverClusterOf(t, handoverShape{
		hosts: 3, behind: 1, rate: 1 << 30, rttMillis: transferRTTMillis, shard: testSteadyShardConfig,
	})
}

// The state of a handoverCluster is five MiB, three chunks at a high rate.
const (
	handoverKeys     = 20
	handoverValueLen = 256 << 10
)

func handoverKey(i int) []byte { return fmt.Appendf(nil, "key-%d", i) }

func handoverValue(i int) []byte { return bytes.Repeat([]byte{byte(i)}, handoverValueLen) }

func newHandoverClusterOf(t *testing.T, shape handoverShape) *handoverCluster {
	t.Helper()
	leaves := testpki.NewCA(t).Leaves(t, shape.hosts)
	c := &handoverCluster{transferCluster: &transferCluster{t: t}, members: make(map[uint64]string, shape.hosts)}
	t.Cleanup(func() {
		// Stopped first: a host that closes hands its leadership over, and
		// with a long election timeout it would wait long for that.
		for _, h := range c.hosts {
			if err := h.StopShard(transferShard); err != nil {
				t.Errorf("StopShard: %v", err)
			}
		}
		for _, h := range c.hosts {
			h.Close()
		}
	})
	ids := make(map[uint64]string, shape.hosts)
	gate := make(handlerGate)
	for i := range shape.hosts {
		fs := &stallingFS{open: newSendStall(), read: newSendStall()}
		verifier := stallingVerifier{handlerGate: gate, dial: newSendStall()}
		received := &snapshotsReceivedMetrics{}
		t.Cleanup(fs.open.end)
		t.Cleanup(fs.read.end)
		t.Cleanup(verifier.dial.end)
		h, err := NewHost(config.HostConfig{
			WALDir:         t.TempDir(),
			NodeHostDir:    t.TempDir(),
			RaftAddress:    "127.0.0.1:0",
			ListenAddress:  "127.0.0.1:0",
			RTTMillisecond: shape.rttMillis,
			DeploymentID:   1,
			NoSyncWAL:      true,
			EventListener:  shape.listener,
			TransportConfig: config.TransportConfig{
				MTLSConfig:          leaves[i],
				MaxSnapshotSendRate: shape.rate,
			},
		}, WithoutEncryption(), WithPeerVerifier(verifier), withSnapshotFS(fs), WithMetrics(received))
		if err != nil {
			t.Fatalf("NewHost[%d]: %v", i, err)
		}
		c.hosts = append(c.hosts, h)
		c.members[uint64(i+1)] = h.RaftAddress()
		ids[uint64(i+1)] = h.NodeIdentity()
		// The gate is still shut, so no receive goroutine has read the
		// handler's engine.
		beats := &heartbeatCounter{engineDeliverer: h.msgHandler.engine}
		h.msgHandler.engine = beats
		c.fs = append(c.fs, fs)
		c.verifiers = append(c.verifiers, verifier)
		c.received = append(c.received, received)
		c.beats = append(c.beats, beats)
	}
	close(gate)
	for i := range c.hosts {
		cfg := shape.shard(transferShard, uint64(i+1))
		cfg.MemberIdentities = ids
		c.configs = append(c.configs, cfg)
		c.start(uint64(i + 1))
	}
	if !campaignUntilLeader(c.hosts[0], transferShard, transferWait) {
		t.Fatal("the first host was not elected")
	}
	c.leader, _ = c.agreedLeader(transferWait)
	after := func(replica uint64) uint64 { return replica%uint64(shape.hosts) + 1 }
	c.healthy = after(c.leader)
	for range shape.behind {
		c.lagging = append(c.lagging, c.healthy)
		if err := c.hosts[c.healthy-1].StopShard(transferShard); err != nil {
			t.Fatalf("StopShard: %v", err)
		}
		c.healthy = after(c.healthy)
	}
	c.behind = c.lagging[0]
	lead := c.hosts[c.leader-1]
	for i := range handoverKeys {
		cmd, err := kv.EncodePut(handoverKey(i), handoverValue(i))
		if err != nil {
			t.Fatalf("EncodePut: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), transferWait)
		_, err = lead.SyncPropose(ctx, transferShard, cmd)
		cancel()
		if err != nil {
			t.Fatalf("SyncPropose: %v", err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), transferWait)
	defer cancel()
	if _, err := lead.SyncRequestSnapshot(ctx, transferShard, SnapshotOption{OverrideCompactionOverhead: true}); err != nil {
		t.Fatalf("SyncRequestSnapshot: %v", err)
	}
	return c
}

func (c *handoverCluster) start(replica uint64) {
	c.t.Helper()
	i := replica - 1
	if err := c.hosts[i].StartShard(c.members, false, kv.NewMemoryCreateFunc(), c.configs[i]); err != nil {
		c.t.Fatalf("StartShard of replica %d: %v", replica, err)
	}
}

// recordBehindAPipe replaces the record of the leader's snapshot with a named
// pipe, so a reader of it stands still until the returned function has written
// the record into the pipe.
func (c *handoverCluster) recordBehindAPipe() func() {
	c.t.Helper()
	snap, err := c.hosts[c.leader-1].logdb.GetSnapshot(transferShard, c.leader)
	if err != nil {
		c.t.Fatalf("GetSnapshot: %v", err)
	}
	path := filepath.Join(snap.Filepath, "snapshot.meta")
	record, err := os.ReadFile(path)
	if err != nil {
		c.t.Fatalf("read the record: %v", err)
	}
	if err := os.Remove(path); err != nil {
		c.t.Fatalf("remove the record: %v", err)
	}
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		c.t.Fatalf("Mkfifo: %v", err)
	}
	return sync.OnceFunc(func() {
		// Opened for reading too, so the open waits for nobody.
		pipe, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			c.t.Errorf("open the pipe: %v", err)
			return
		}
		// The name is an ordinary record again for every later reader.
		if err := os.Remove(path); err != nil {
			c.t.Errorf("remove the pipe: %v", err)
		}
		if err := os.WriteFile(path, record, 0o600); err != nil {
			c.t.Errorf("write the record: %v", err)
		}
		if _, err := pipe.Write(record); err != nil {
			c.t.Errorf("write into the pipe: %v", err)
		}
		// The reader sees the end of the record once no writer is left. It has
		// the pipe open by now: recordBehindAPipe's caller has seen it there.
		if err := pipe.Close(); err != nil {
			c.t.Errorf("close the pipe: %v", err)
		}
	})
}

// takeEveryTurn starts as many transfers from the leader to the healthy host
// as may run at once. They hold their turns until the returned function ends
// them.
func (c *handoverCluster) takeEveryTurn() func() {
	c.t.Helper()
	var running, done sync.WaitGroup
	release := make(chan struct{})
	errEnded := errors.New("the turn is given back")
	for range config.MaxConcurrentSnapshotSends {
		running.Add(1)
		done.Go(func() {
			meta := transport.SnapshotHeader{
				ShardID: transferShard, ReplicaID: c.healthy, From: c.leader, Index: 1, Term: 1, ChunkCount: 1,
			}
			err := c.sender().transport.SendSnapshotStreaming(meta, func(func(proto.SnapshotChunk) error) error {
				running.Done()
				<-release
				return errEnded
			})
			if !errors.Is(err, errEnded) {
				c.t.Errorf("a transfer that holds a turn ended with %v", err)
			}
		})
	}
	running.Wait()
	return sync.OnceFunc(func() {
		close(release)
		done.Wait()
	})
}

// TestSnapshotSend_HeartbeatsAreNotDelayed: a snapshot transfer that stands
// still, wherever it does, keeps none of the leader's heartbeats back. They
// are counted at the third host before the handover, while the transfer stands
// still, and after the receiver has accepted the snapshot. The last case puts
// the stall on the engine's worker, where the same count comes to a stop.
func TestSnapshotSend_HeartbeatsAreNotDelayed(t *testing.T) {
	for _, tc := range []struct {
		name string
		// stall puts the stall in place. It returns a function that waits
		// until the transfer stands still and one that ends the stall.
		stall    func(t *testing.T, c *handoverCluster) (reached, end func())
		onWorker bool
	}{
		{name: "the open of the file", stall: func(t *testing.T, c *handoverCluster) (func(), func()) {
			s := c.fs[c.leader-1].open
			s.armed.Store(true)
			return func() { s.awaitHit(t, "the open of the file") }, s.end
		}},
		{name: "the read of its record", stall: func(t *testing.T, c *handoverCluster) (func(), func()) {
			end := c.recordBehindAPipe()
			return func() {
				if err := waitForGoroutineIn(transferWait, "openVerifiedSnapshotFile", "readBoundedSnapshotMeta"); err != nil {
					t.Fatal(err)
				}
			}, end
		}},
		{name: "the wait for a turn", stall: func(t *testing.T, c *handoverCluster) (func(), func()) {
			end := c.takeEveryTurn()
			return func() {
				if err := waitForGoroutineIn(transferWait, "doSendSnapshot", "beginSnapshotSend"); err != nil {
					t.Fatal(err)
				}
			}, end
		}},
		{name: "the dial", stall: func(t *testing.T, c *handoverCluster) (func(), func()) {
			s := c.verifiers[c.leader-1].dial
			_, port, err := net.SplitHostPort(c.members[c.behind])
			if err != nil {
				t.Fatalf("SplitHostPort: %v", err)
			}
			// The leader has a connection to the host. Another spelling of its
			// address makes the transfer dial. Every message of the host would
			// teach the leader the old spelling again, maybe before the
			// transfer reads the address: the lock such a write takes is held
			// until the stall ends.
			lead := c.hosts[c.leader-1]
			redial := sync.OnceFunc(func() {
				lead.peerAdmitMu.Lock()
				go func() {
					<-s.release
					lead.peerAdmitMu.Unlock()
				}()
				s.armed.Store(true)
				lead.registry.Register(transferShard, c.behind, net.JoinHostPort("localhost", port))
			})
			c.fs[c.leader-1].onOpen.Store(&redial)
			return func() {
				s.awaitHit(t, "the dial")
				// A heartbeat may have begun the dial; the transfer waits for it.
				if err := waitForGoroutineIn(transferWait, "SendSnapshotStreamingOf", "getConnection"); err != nil {
					t.Fatal(err)
				}
			}, s.end
		}},
		{name: "the first chunk", stall: func(t *testing.T, c *handoverCluster) (func(), func()) {
			s := c.fs[c.leader-1].read
			s.armed.Store(true)
			return func() { s.awaitHit(t, "the first chunk") }, s.end
		}},
		{name: "a later chunk", stall: func(t *testing.T, c *handoverCluster) (func(), func()) {
			c.fs[c.leader-1].readAt.Store(3 << 20)
			s := c.fs[c.leader-1].read
			s.armed.Store(true)
			return func() { s.awaitHit(t, "a later chunk") }, s.end
		}},
		{name: "the worker", onWorker: true, stall: func(t *testing.T, c *handoverCluster) (func(), func()) {
			s := c.sender()
			s.streamsMu.Lock()
			return func() {
				if err := waitForGoroutineBlockedOnMutex(transferWait, "beginSnapshotStream"); err != nil {
					t.Error(err)
				}
			}, sync.OnceFunc(s.streamsMu.Unlock)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newHandoverCluster(t)
			beats := c.beats[c.healthy-1]
			if !beats.awaitMore(c.leader, transferWait) {
				t.Fatal("the leader sends no heartbeats before the handover")
			}
			reached, end := tc.stall(t, c)
			t.Cleanup(end)
			c.start(c.behind)
			reached()

			if tc.onWorker {
				// Two seconds hold far more than ten heartbeats, and more than
				// the election timeout: nothing may be left on its way.
				if beats.awaitMore(c.leader, 2*time.Second) {
					t.Fatal("a stalled worker still sends heartbeats: the check proves nothing")
				}
				end()
				return
			}
			if !beats.awaitMore(c.leader, transferWait) {
				t.Fatalf("the leader's heartbeats stopped while the transfer stood still in %s", tc.name)
			}
			if n := c.received[c.behind-1].received.Load(); n != 0 {
				t.Fatalf("the receiver has accepted %d snapshots while the transfer stood still", n)
			}
			end()
			if !waitUntil(transferWait, func() bool { return c.received[c.behind-1].received.Load() > 0 }) {
				t.Fatal("the receiver never accepted the snapshot")
			}
			if !beats.awaitMore(c.leader, transferWait) {
				t.Fatal("the leader sends no heartbeats after the handover")
			}
		})
	}
}

// sendRecord is the snapshot transfers of a cluster as their senders report
// them: when each began and when it was done, by the replica it went to.
type sendRecord struct {
	mu            sync.Mutex
	started, sent map[uint64]time.Time
}

func newSendRecord() *sendRecord {
	return &sendRecord{started: make(map[uint64]time.Time), sent: make(map[uint64]time.Time)}
}

func (r *sendRecord) listener() *config.EventListener {
	// The first report of a replica stands: the transfers that are compared
	// are the first ones.
	note := func(at map[uint64]time.Time) func(config.SnapshotInfo) {
		return func(info config.SnapshotInfo) {
			r.mu.Lock()
			defer r.mu.Unlock()
			if _, ok := at[info.ReplicaID]; !ok {
				at[info.ReplicaID] = time.Now()
			}
		}
	}
	return &config.EventListener{
		OnSnapshotSendStarted: note(r.started),
		OnSnapshotSent:        note(r.sent),
	}
}

func (r *sendRecord) count() (started, sent int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.started), len(r.sent)
}

// span returns when the last transfer began, when the first one was done, and
// the time from the first beginning to the last end.
func (r *sendRecord) span() (lastStart, firstEnd time.Time, whole time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	starts := slices.SortedFunc(maps.Values(r.started), time.Time.Compare)
	ends := slices.SortedFunc(maps.Values(r.sent), time.Time.Compare)
	return starts[len(starts)-1], ends[0], ends[len(ends)-1].Sub(starts[0])
}

// TestSnapshotSend_TwoMembersCatchUpAtOnce: two members of five that are both
// behind take the snapshot of one leader at the same time, at a set rate that
// makes it last longer than an election timeout. Both transfers run together
// and share the rate, both members have the whole state after it, and the
// leader keeps its role and its term with the election timers of an ordinary
// shard.
func TestSnapshotSend_TwoMembersCatchUpAtOnce(t *testing.T) {
	const rate = 4 << 20
	sends := newSendRecord()
	c := newHandoverClusterOf(t, handoverShape{
		hosts: 5, behind: 2, rate: rate, shard: testShardConfig, listener: sends.listener(),
	})
	leader, term := c.transferCluster.leader(int(c.leader - 1))
	if leader != c.leader {
		t.Fatalf("replica %d leads before the transfers, want %d", leader, c.leader)
	}

	// Whichever transfer comes first stands still at its first read until the
	// other has begun, so the two overlap on a loaded machine too.
	first := c.fs[c.leader-1].read
	first.armed.Store(true)
	for _, replica := range c.lagging {
		c.start(replica)
	}
	first.awaitHit(t, "the first chunk")
	if !waitUntil(transferWait, func() bool { started, _ := sends.count(); return started == len(c.lagging) }) {
		t.Fatal("the second transfer did not begin while the first one ran")
	}
	first.end()

	if !waitUntil(transferWait, func() bool { _, sent := sends.count(); return sent == len(c.lagging) }) {
		t.Fatal("the two transfers were not both done")
	}
	lastStart, firstEnd, whole := sends.span()
	if !lastStart.Before(firstEnd) {
		t.Fatalf("the second transfer began %v after the first was done", lastStart.Sub(firstEnd))
	}
	// What has passed the budget is on the streams before the last transfer is
	// done. A fifth of the time is left to what the budget lets go at once.
	state := len(c.lagging) * handoverKeys * handoverValueLen
	if least := time.Duration(state) * time.Second / rate * 4 / 5; whole < least {
		t.Fatalf("%d bytes took %v at %d bytes a second, want %v at least", state, whole, rate, least)
	}
	for _, replica := range c.lagging {
		c.awaitState(replica)
		if n := c.received[replica-1].received.Load(); n == 0 {
			t.Errorf("replica %d has the state without a snapshot", replica)
		}
	}
	if after, afterTerm := c.agreedLeader(transferWait); after != leader || afterTerm != term {
		t.Errorf("replica %d leads in term %d after the transfers, want replica %d in term %d", after, afterTerm, leader, term)
	}
}

// awaitState waits until the replica holds every value the cluster was given.
func (c *handoverCluster) awaitState(replica uint64) {
	c.t.Helper()
	for i := range handoverKeys {
		var last any
		if !waitUntil(transferWait, func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), transferWait)
			defer cancel()
			v, err := c.hosts[replica-1].StaleRead(ctx, transferShard, handoverKey(i))
			if err != nil {
				last = err
				return false
			}
			value, ok := v.([]byte)
			last = len(value)
			return ok && bytes.Equal(value, handoverValue(i))
		}) {
			c.t.Fatalf("replica %d never had the value of %s: last read %v", replica, handoverKey(i), last)
		}
	}
}

// handoverFixture is a sender with a real engine and the directories of five
// snapshots, two more than the clean-up keeps.
type handoverFixture struct {
	*snapshotSendFixture
	host *Host
	fs   *stallingFS
	dirs []string
}

func newHandoverFixture(t *testing.T) *handoverFixture {
	t.Helper()
	f := &handoverFixture{
		snapshotSendFixture: newSnapshotSendFixture(t, nil),
		fs:                  &stallingFS{open: newSendStall(), read: newSendStall()},
	}
	t.Cleanup(f.fs.open.end)
	f.sender.fsys = f.fs
	h, err := NewHost(testHostConfig(t), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { h.Close() })
	own := h.engine
	h.engine = f.sender.engine
	t.Cleanup(func() { h.engine = own })
	f.host = h
	for i := uint64(1); i <= 5; i++ {
		dir := f.node.SnapshotSaveDir(i * 100)
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		if err := os.WriteFile(filepath.Join(dir, "snapshot.dat"), []byte("data"), 0o600); err != nil {
			t.Fatalf("write: %v", err)
		}
		f.dirs = append(f.dirs, dir)
	}
	return f
}

// cleanUp is the clean-up after a snapshot, which spares what spare lists and
// what is pinned when it comes to it.
func (f *handoverFixture) cleanUp(spare []string) {
	f.host.gcShardSnapshots(f.node.SnapshotDir(), f.node.ShardID(), f.node.ReplicaID(), spare...)
}

func (f *handoverFixture) spared() []string {
	f.node.LockSnapshotDir()
	defer f.node.UnlockSnapshotDir()
	return f.node.GCSparedSnapshotDirs()
}

func exists(t *testing.T, path string) bool {
	t.Helper()
	_, err := os.Stat(path)
	if err != nil && !os.IsNotExist(err) {
		t.Fatalf("stat: %v", err)
	}
	return err == nil
}

// TestSnapshotSend_PinnedUntilTheTransferHasOpened: the engine's worker hands
// a transfer over while a save holds the snapshot-directory lock, and the
// directory of the snapshot stays until the transfer has opened its file,
// whatever the clean-up had read before. However the transfer ends, the
// directory is free for the clean-up after it.
func TestSnapshotSend_PinnedUntilTheTransferHasOpened(t *testing.T) {
	for _, tc := range []struct {
		name string
		// arrange changes the sender before the handover.
		arrange func(t *testing.T, f *handoverFixture)
		gone    bool // the clean-up is run before the handover too
	}{
		{name: "opened"},
		{name: "the open panics", arrange: func(_ *testing.T, f *handoverFixture) {
			f.sender.fsys = panicOpenFS{f.fs}
		}},
		{name: "the host is closing", arrange: func(t *testing.T, f *handoverFixture) {
			if err := f.sender.transport.Stop(); err != nil {
				t.Fatalf("Stop: %v", err)
			}
		}},
		{name: "the clean-up was faster", gone: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newHandoverFixture(t)
			if tc.arrange != nil {
				tc.arrange(t, f)
			}
			before := f.spared()
			msg := testInstallSnapshotMsg(t, filepath.Join(f.dirs[0], "snapshot.dat"), 0, 7)
			if tc.gone {
				f.cleanUp(before)
				if exists(t, f.dirs[0]) {
					t.Fatal("the clean-up spared a directory nobody reads")
				}
			}
			f.fs.open.armed.Store(true)

			f.node.LockSnapshotDir() // a save is at work
			returned := make(chan struct{})
			go func() {
				defer close(returned)
				f.sender.SendSnapshot(msg)
			}()
			select {
			case <-returned:
			case <-time.After(transferWait):
				f.fs.open.end()
				f.node.UnlockSnapshotDir()
				t.Fatal("the handover waits for the disk or for the snapshot-directory lock")
			}
			f.node.UnlockSnapshotDir()
			f.fs.open.awaitHit(t, "the open of the file")

			if !tc.gone {
				// The clean-up read what to spare before the handover.
				f.cleanUp(before)
				if !exists(t, f.dirs[0]) {
					t.Fatal("the clean-up removed a directory whose snapshot is being opened")
				}
			}
			f.fs.open.end()
			f.sender.Wait()
			f.expectSnapshotStatus(t, true, 7) // no peer: every case ends in a refusal

			if left := f.spared(); len(left) != 0 {
				t.Fatalf("directories still held after the transfer: %v", left)
			}
			f.cleanUp(nil)
			if exists(t, f.dirs[0]) {
				t.Fatal("the clean-up spared the directory after the transfer")
			}
		})
	}
}

// panicOpenFS panics in the open of a file, once the stall before it has ended.
type panicOpenFS struct{ *stallingFS }

func (f panicOpenFS) Open(string) (snapshotFile, error) {
	f.open.wait()
	panic("injected: open")
}
