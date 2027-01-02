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

// Package logmemory measures the planned sizes of the log memory limits on
// running hosts (#1464). Each benchmark fills 1 GiB of log on a host, so
// `make bench-log-memory` runs them and no test target does. The one test checks
// how the benchmarks count snapshot saves.
package logmemory

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/test/leaderwait"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

const (
	mib = 1 << 20

	// The three planned sizes: HostConfig.MaxTotalInMemLogSize,
	// Config.MaxInMemLogSize and HostConfig.MaxSendQueueSize.
	hostLimit  = 1 << 30
	shardLimit = 256 * mib
	queueLimit = 64 * mib

	// valueSize is the size of every command written.
	valueSize = 64 << 10
	// entryBytes is what the log counts for one command.
	entryBytes = valueSize + 68
	// raftSlack is the room, per shard, for the entries Raft adds itself
	// (leader no-ops, membership), which no proposal accounts for.
	raftSlack = 4 << 10

	// proposeTimeout bounds one proposal attempt.
	proposeTimeout = time.Minute
	// stuckAfter ends a benchmark that makes no progress. Nothing is
	// measured against it.
	stuckAfter = 5 * time.Minute
	// pollInterval is the wait before a refused proposal is tried again.
	pollInterval = 10 * time.Millisecond
)

// limits are the three sizes a host and its shards are started with.
type limits struct {
	host, shard, queue uint64
}

var (
	plannedLimits = limits{host: hostLimit, shard: shardLimit, queue: queueLimit}
	noLimits      = limits{host: config.NoLimit, shard: config.NoLimit, queue: config.NoLimit}
)

// quiet keeps the output to the results: the library reports every connection
// and every failed save.
var quiet = config.LogConfig{Level: config.LogLevelError}

func TestMain(m *testing.M) {
	config.SetDefaultLogger(quiet)
	os.Exit(m.Run())
}

// errInjectedSave is what a SaveSnapshot returns while saves are failing.
var errInjectedSave = errors.New("logmemory benchmark: snapshot save failed on purpose")

// saveControl counts the snapshot saves on one host, in total and for each
// shard, and makes them fail while fail is set. All fields are read and changed
// under mu.
type saveControl struct {
	mu      sync.Mutex
	fail    bool
	calls   int
	byShard map[uint64]int // the part of calls that each shard began
	saved   int
}

// begin counts a save of shard and returns the error it has to end with, if any.
func (c *saveControl) begin(shard uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	if c.byShard == nil {
		c.byShard = make(map[uint64]int)
	}
	c.byShard[shard]++
	if c.fail {
		return errInjectedSave
	}
	return nil
}

// done counts a save that wrote its snapshot.
func (c *saveControl) done() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.saved++
}

// setFail sets the flag and returns the saves each shard began before that.
func (c *saveControl) setFail(fail bool) map[uint64]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fail = fail
	return maps.Clone(c.byShard)
}

// begunSince returns the saves begun after setFail returned before: the most
// that one shard began, and those of the whole host.
func (c *saveControl) begunSince(before map[uint64]int) (busiest, host int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for shard, calls := range c.byShard {
		n := calls - before[shard]
		busiest = max(busiest, n)
		host += n
	}
	return busiest, host
}

// counts returns the saves begun and those that wrote their snapshot.
func (c *saveControl) counts() (calls, saved int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls, c.saved
}

// TestSaveControl_CountsSavesOfEachShard checks the counts the follower-down
// benchmark judges: saves begun before the failure ended are left out, and the
// saves of several shards are not added up into one shard's.
func TestSaveControl_CountsSavesOfEachShard(t *testing.T) {
	c := &saveControl{}
	c.setFail(true)
	for _, shard := range []uint64{1, 1, 1, 2} {
		if err := c.begin(shard); !errors.Is(err, errInjectedSave) {
			t.Fatalf("begin(%d) while saves fail = %v, want %v", shard, err, errInjectedSave)
		}
	}
	before := c.setFail(false)
	if busiest, host := c.begunSince(before); busiest != 0 || host != 0 {
		t.Fatalf("begunSince with no new save = %d, %d, want 0, 0", busiest, host)
	}
	for _, shard := range []uint64{1, 2, 2, 3} {
		if err := c.begin(shard); err != nil {
			t.Fatalf("begin(%d) after saves stopped failing = %v", shard, err)
		}
	}
	if busiest, host := c.begunSince(before); busiest != 2 || host != 4 {
		t.Fatalf("begunSince = %d, %d, want 2 by one shard and 4 by the host", busiest, host)
	}
}

// lastValueSM is a state machine that holds the last command only, so the
// memory a host uses is its log, and a snapshot is one value.
type lastValueSM struct {
	shard uint64
	saves *saveControl
	last  []byte
}

var _ sm.StateMachine = (*lastValueSM)(nil)

func (s *lastValueSM) Update(_ context.Context, entries []sm.Entry, results []sm.Result) error {
	for i, e := range entries {
		results[i] = sm.Result{Value: e.Index}
	}
	if n := len(entries); n > 0 {
		s.last = append(s.last[:0], entries[n-1].Cmd...)
	}
	return nil
}

func (s *lastValueSM) Lookup(context.Context, interface{}) (interface{}, error) {
	return len(s.last), nil
}

func (s *lastValueSM) SaveSnapshot(_ context.Context, w io.Writer, _ <-chan struct{}) error {
	if err := s.saves.begin(s.shard); err != nil {
		return err
	}
	if _, err := w.Write(s.last); err != nil {
		return err
	}
	s.saves.done()
	return nil
}

func (s *lastValueSM) RecoverFromSnapshot(_ context.Context, r io.Reader, _ <-chan struct{}) error {
	state, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	s.last = state
	return nil
}

func (s *lastValueSM) Close(context.Context) error { return nil }

// logBytes is a metrics collector that reads the log bytes a host reports for
// all its shards, and keeps the largest value read.
type logBytes struct {
	quicraft.NoOpMetricsCollector

	source atomic.Pointer[func() uint64]
	peak   atomic.Uint64
}

var _ quicraft.LogMemoryMetrics = (*logBytes)(nil)

// SetLogMemorySource keeps the function that reads the host's total.
func (l *logBytes) SetLogMemorySource(total func() uint64) {
	if total == nil {
		l.source.Store(nil)
		return
	}
	l.source.Store(&total)
}

// read returns the host's total now, and counts it toward the peak.
func (l *logBytes) read() uint64 {
	source := l.source.Load()
	if source == nil {
		return 0
	}
	total := (*source)()
	for {
		peak := l.peak.Load()
		if total <= peak || l.peak.CompareAndSwap(peak, total) {
			return total
		}
	}
}

// benchHost is a running host with what the benchmark reads from it.
type benchHost struct {
	*quicraft.Host

	log   *logBytes
	saves *saveControl
	lim   limits
}

// openHost starts a host with the default tick and the real WAL sync, on
// directories of its own.
func openHost(b *testing.B, leaf *config.MTLSConfig, lim limits) *benchHost {
	b.Helper()
	log := &logBytes{}
	h, err := quicraft.NewHost(config.HostConfig{
		WALDir:               b.TempDir(),
		NodeHostDir:          b.TempDir(),
		RaftAddress:          "127.0.0.1:0",
		ListenAddress:        "127.0.0.1:0",
		RTTMillisecond:       config.DefaultRTTMillisecond,
		DeploymentID:         1,
		MaxTotalInMemLogSize: lim.host,
		MaxSendQueueSize:     lim.queue,
		TransportConfig:      config.TransportConfig{MTLSConfig: leaf},
		LogConfig:            quiet,
	}, quicraft.WithoutEncryption(), quicraft.WithMetrics(log))
	if err != nil {
		b.Fatalf("NewHost: %v", err)
	}
	if log.source.Load() == nil {
		closeHost(b, h)
		b.Fatal("the host gave its metrics collector no source for the log bytes")
	}
	return &benchHost{Host: h, log: log, saves: &saveControl{}, lim: lim}
}

func closeHost(b *testing.B, h *quicraft.Host) {
	b.Helper()
	if err := h.Close(); err != nil {
		b.Errorf("Close: %v", err)
	}
}

// startShard starts one replica on h with the shard limit under test and
// every other setting at its default.
func (h *benchHost) startShard(b *testing.B, shardID, replicaID uint64, members, identities map[uint64]string) {
	b.Helper()
	cfg := config.Config{
		ShardID:          shardID,
		ReplicaID:        replicaID,
		MaxInMemLogSize:  h.lim.shard,
		MemberIdentities: identities,
	}
	cfg.SetDefaults()
	create := func(shard, _ uint64) interface{} { return &lastValueSM{shard: shard, saves: h.saves} }
	if err := h.StartShard(members, false, create, cfg); err != nil {
		b.Fatalf("StartShard shard=%d replica=%d: %v", shardID, replicaID, err)
	}
}

// newCommand returns the i-th command in memory of its own, as a client's
// would be: the log may keep it.
func newCommand(i int64) []byte {
	cmd := bytes.Repeat([]byte{'x'}, valueSize)
	binary.BigEndian.PutUint64(cmd, uint64(i))
	return cmd
}

// propose makes one proposal on h and reads the log bytes after it.
func (h *benchHost) propose(shardID uint64, cmd []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), proposeTimeout)
	defer cancel()
	_, err := h.SyncPropose(ctx, shardID, cmd)
	h.log.read()
	return err
}

// refused reports whether err is a refusal by a limit: the host's
// (ErrSystemBusy) or the shard's (*BusyError, which is ErrBusy).
func refused(err error) bool {
	return errors.Is(err, quicraft.ErrSystemBusy) || errors.Is(err, quicraft.ErrBusy)
}

// rate is n bytes in d as MiB/s.
func rate(n int64, d time.Duration) float64 {
	return float64(n) / mib / d.Seconds()
}

const (
	thousandShards = 1000
	// thousandWriters is how many proposals are in flight at once. No shard
	// gets two of them, since the writers take the shards in turn.
	thousandWriters = 128
	// thousandWrites is three times the host limit.
	thousandWrites = 3 * hostLimit / valueSize
)

// refusals is what the writers saw of proposals that were refused.
type refusals struct {
	mu sync.Mutex
	// writes were refused at least once, attempts counts every refusal.
	writes, attempts int64
	// The first refusal: its error, when it came, the bytes written before
	// it and the log bytes the host held.
	first        error
	firstAfter   time.Duration
	firstWritten int64
	firstHeld    uint64
}

// BenchmarkLogMemory_ThousandShards writes three times the host limit in
// 64 KiB commands to 1,000 shards on one host, once with no limit and once
// with the three planned sizes. It fails when a proposal is refused, or when
// the log bytes the host reports pass the host limit by more than the
// proposals already admitted and Raft's own entries. A refused proposal is
// tried again until it is accepted, so a failed run still gives every number.
// The write rate against the run with no limit is reported, not judged.
func BenchmarkLogMemory_ThousandShards(b *testing.B) {
	var unlimited float64
	b.Run("NoLimit", func(b *testing.B) {
		for range b.N {
			unlimited = writeThousandShards(b, noLimits)
		}
	})
	b.Run("Limits", func(b *testing.B) {
		for range b.N {
			got := writeThousandShards(b, plannedLimits)
			if unlimited > 0 {
				loss := 100 * (unlimited - got) / unlimited
				b.ReportMetric(loss, "%-below-NoLimit")
				b.Logf("write rate %.1f%% below the run with no limit (%.1f against %.1f MiB/s)", loss, got, unlimited)
			}
		}
	})
}

// writeThousandShards makes one run and returns its write rate in MiB/s.
func writeThousandShards(b *testing.B, lim limits) float64 {
	b.StopTimer()
	// What an earlier run left on the heap must not slow this one.
	runtime.GC()
	h := openHost(b, testpki.NewCA(b).Leaf(b), lim)
	defer closeHost(b, h.Host)
	members := map[uint64]string{1: h.RaftAddress()}
	identities := map[uint64]string{1: h.NodeIdentity()}
	for shard := uint64(1); shard <= thousandShards; shard++ {
		h.startShard(b, shard, 1, members, identities)
	}
	for shard := uint64(1); shard <= thousandShards; shard++ {
		leaderwait.ForLeader(b, h, shard, stuckAfter)
	}

	var (
		next, written atomic.Int64
		seen          refusals
		wg            sync.WaitGroup
	)
	failed := make(chan error, thousandWriters)
	var stop atomic.Bool
	b.StartTimer()
	start := time.Now()
	for range thousandWriters {
		wg.Go(func() {
			for !stop.Load() {
				i := next.Add(1) - 1
				if i >= thousandWrites {
					return
				}
				if err := h.writeRetrying(i, start, &written, &seen, &stop); err != nil {
					stop.Store(true)
					failed <- err
					return
				}
			}
		})
	}
	wg.Wait()
	elapsed := time.Since(start)
	b.StopTimer()
	close(failed)
	for err := range failed {
		b.Errorf("%v", err)
	}

	got := rate(written.Load(), elapsed)
	peak := h.log.peak.Load()
	_, saved := h.saves.counts()
	b.ReportMetric(0, "ns/op")
	b.ReportMetric(got, "MiB/s")
	b.ReportMetric(float64(saved), "snapshots")
	b.ReportMetric(float64(peak)/mib, "peak-log-MiB")
	b.ReportMetric(float64(seen.writes), "refused-writes")
	b.Logf("%d shards, %d writers: %d MiB written in %.1fs, %.1f MiB/s, %d snapshots, peak of the log bytes %.1f MiB, %d writes refused",
		thousandShards, thousandWriters, written.Load()/mib, elapsed.Seconds(), got, saved, float64(peak)/mib, seen.writes)

	if seen.writes > 0 {
		b.Errorf("%d of %d writes were refused (%d refusals); the first after %.1fs and %d MiB written, with %.1f MiB of log held: %v",
			seen.writes, int64(thousandWrites), seen.attempts, seen.firstAfter.Seconds(), seen.firstWritten/mib,
			float64(seen.firstHeld)/mib, seen.first)
	}
	if lim.host != config.NoLimit {
		bound := lim.host + thousandWriters*entryBytes + thousandShards*raftSlack
		if peak > bound {
			b.Errorf("the host reported %d log bytes, over the bound %d (limit %d, %d proposals in flight of %d bytes, %d bytes for each of %d shards)",
				peak, bound, lim.host, thousandWriters, entryBytes, raftSlack, thousandShards)
		}
	}
	return got
}

// writeRetrying writes the i-th command to its shard and tries again while it
// is refused. Any other error ends the run: the result is not known, and with
// one replica for each shard nothing explains it.
func (h *benchHost) writeRetrying(i int64, start time.Time, written *atomic.Int64, seen *refusals, stop *atomic.Bool) error {
	shard := uint64(i%thousandShards) + 1
	cmd := newCommand(i)
	began := time.Now()
	for attempt := 0; !stop.Load(); attempt++ {
		err := h.propose(shard, cmd)
		if err == nil {
			written.Add(valueSize)
			return nil
		}
		if !refused(err) {
			return fmt.Errorf("write %d to shard %d: %w", i, shard, err)
		}
		seen.mu.Lock()
		seen.attempts++
		if attempt == 0 {
			seen.writes++
		}
		if seen.first == nil {
			seen.first, seen.firstAfter = err, time.Since(start)
			seen.firstWritten, seen.firstHeld = written.Load(), h.log.read()
		}
		seen.mu.Unlock()
		if time.Since(began) > stuckAfter {
			return fmt.Errorf("write %d to shard %d is still refused after %v: %w", i, shard, stuckAfter, err)
		}
		time.Sleep(pollInterval)
	}
	return nil
}

const (
	// downShards spreads the host limit over shards that each stay under
	// the shard limit and under its snapshot trigger, so that the host
	// limit is the one reached.
	downShards  = 16
	downWriters = 64
	// failedSaves is how many saves must fail on the full leader, with
	// writes still refused, before the cause ends.
	failedSaves = 3
	// maxResumeSaves is how many saves one shard may begin after the cause
	// ended before a write must be accepted. Each shard waits for its own next
	// retry, so the saves of the whole host are not limited.
	maxResumeSaves = 2
)

// downCluster is three hosts of which the last is stopped.
type downCluster struct {
	live []*benchHost
	// unresolved counts the proposals whose result is not known: they may be
	// in the log.
	unresolved atomic.Int64
}

// leader returns the live host that leads shard, or nil while none does.
func (c *downCluster) leader(shard uint64) *benchHost {
	for i, h := range c.live {
		if id, known, err := h.LeaderID(shard); err == nil && known && id == uint64(i+1) {
			return h
		}
	}
	return nil
}

// try makes one proposal on the shard's leader. It returns that host, nil
// when there is none, and whether the proposal was accepted or refused with
// ErrSystemBusy; a proposal that was neither may be tried again.
func (c *downCluster) try(shard uint64, cmd []byte) (h *benchHost, accepted, busy bool) {
	h = c.leader(shard)
	if h == nil {
		return nil, false, false
	}
	switch err := h.propose(shard, cmd); {
	case err == nil:
		return h, true, false
	case errors.Is(err, quicraft.ErrSystemBusy):
		return h, false, true
	case refused(err), errors.Is(err, quicraft.ErrNotLeader):
	default:
		c.unresolved.Add(1)
	}
	return h, false, false
}

// fill writes to every shard until a leader whose log bytes are over the host
// limit refuses a proposal. It returns the bytes acknowledged.
func (c *downCluster) fill(b *testing.B) int64 {
	b.Helper()
	var (
		next, written atomic.Int64
		full, stuck   atomic.Bool
		wg            sync.WaitGroup
	)
	for range downWriters {
		wg.Go(func() {
			for !full.Load() && !stuck.Load() && written.Load() < 2*hostLimit {
				i := next.Add(1) - 1
				shard, cmd := uint64(i%downShards)+1, newCommand(i)
				for began := time.Now(); !full.Load() && !stuck.Load(); time.Sleep(pollInterval) {
					h, accepted, busy := c.try(shard, cmd)
					if accepted {
						written.Add(valueSize)
						break
					}
					// A refusal below the limit counts an entry both as
					// stored and as not yet applied, and passes.
					if busy && h.log.read() > hostLimit {
						full.Store(true)
					}
					if time.Since(began) > stuckAfter {
						stuck.Store(true)
					}
				}
			}
		})
	}
	wg.Wait()
	if !full.Load() {
		b.Fatalf("no leader refused a proposal at the %d MiB host limit after %d MiB written (log bytes %d and %d)",
			hostLimit/mib, written.Load()/mib, c.live[0].log.read(), c.live[1].log.read())
	}
	return written.Load()
}

// BenchmarkLogMemory_FollowerDownSnapshotsFailing fills three hosts with the
// three planned sizes while one of them is stopped and every snapshot save
// fails. It fails unless the leader refuses proposals at the host limit and
// goes on refusing them while saves fail, no host passes the limit by more
// than the proposals already admitted and Raft's own entries, and a write is
// accepted before any shard of its host began more than two saves after the end
// of the failure.
func BenchmarkLogMemory_FollowerDownSnapshotsFailing(b *testing.B) {
	for range b.N {
		b.StopTimer()
		runFollowerDown(b)
	}
}

func runFollowerDown(b *testing.B) {
	runtime.GC()
	const probe = uint64(1) // the shard whose leader is watched once the hosts are full
	leaves := testpki.NewCA(b).Leaves(b, 3)
	hosts := make([]*benchHost, 0, len(leaves))
	defer func() {
		for _, h := range hosts {
			closeHost(b, h.Host)
		}
	}()
	members, identities := map[uint64]string{}, map[uint64]string{}
	for i, leaf := range leaves {
		h := openHost(b, leaf, plannedLimits)
		h.saves.setFail(true)
		hosts = append(hosts, h)
		members[uint64(i+1)], identities[uint64(i+1)] = h.RaftAddress(), h.NodeIdentity()
	}
	for i, h := range hosts {
		for shard := uint64(1); shard <= downShards; shard++ {
			h.startShard(b, shard, uint64(i+1), members, identities)
		}
	}
	for shard := uint64(1); shard <= downShards; shard++ {
		leaderwait.ForLeader(b, hosts[0], shard, stuckAfter)
	}
	down := hosts[2]
	hosts = hosts[:2]
	closeHost(b, down.Host)
	c := &downCluster{live: hosts}
	for shard := uint64(1); shard <= downShards; shard++ {
		waitFor(b, fmt.Sprintf("shard %d has a leader on a live host", shard), func() bool { return c.leader(shard) != nil })
	}

	b.StartTimer()
	start := time.Now()
	written := c.fill(b)
	filled := time.Since(start)

	// The probe's leader may be the host that was a few entries short.
	cmd := newCommand(-1)
	waitFor(b, "the leader of the probe shard refuses at the host limit", func() bool {
		h := c.leader(probe)
		if h == nil {
			return false
		}
		over := h.log.read() > hostLimit
		on, _, busy := c.try(probe, cmd)
		return over && busy && on == h
	})

	// Full for good: nothing but a snapshot frees the log, so the refusals
	// must last while saves go on failing.
	before := make(map[*benchHost]int, len(c.live))
	for _, h := range c.live {
		before[h], _ = h.saves.counts()
	}
	waitFor(b, fmt.Sprintf("%d saves fail on the full leader", failedSaves), func() bool {
		h := c.leader(probe)
		if h == nil || h.log.read() <= hostLimit {
			return false
		}
		calls, _ := h.saves.counts()
		if on, accepted, _ := c.try(probe, cmd); accepted && on == h {
			b.Fatalf("a proposal was accepted with %d log bytes held, over the %d byte host limit", h.log.read(), uint64(hostLimit))
		}
		return calls-before[h] >= failedSaves
	})
	for i, h := range c.live {
		if _, saved := h.saves.counts(); saved != 0 {
			b.Fatalf("host %d: %d saves wrote a snapshot while every save had to fail", i+1, saved)
		}
	}

	atEnd := make(map[*benchHost]map[uint64]int, len(c.live))
	for _, h := range c.live {
		atEnd[h] = h.saves.setFail(false)
	}
	ended := time.Now()
	var shardSaves, hostSaves int
	waitFor(b, "a write is accepted after saves stopped failing", func() bool {
		h := c.leader(probe)
		if h == nil {
			return false
		}
		busiest, total := h.saves.begunSince(atEnd[h])
		on, accepted, busy := c.try(probe, cmd)
		if on != h {
			return false
		}
		shardSaves, hostSaves = busiest, total
		if (accepted || busy) && shardSaves > maxResumeSaves {
			b.Fatalf("one shard began %d saves after saves stopped failing before a write was accepted, want at most %d (%d saves on the host in %.2fs, accepted now: %t, %d log bytes held)",
				shardSaves, maxResumeSaves, hostSaves, time.Since(ended).Seconds(), accepted, h.log.read())
		}
		return accepted
	})
	resumed := time.Since(ended)
	b.StopTimer()

	peak := max(c.live[0].log.peak.Load(), c.live[1].log.peak.Load())
	b.ReportMetric(0, "ns/op")
	b.ReportMetric(rate(written, filled), "MiB/s")
	b.ReportMetric(float64(peak)/mib, "peak-log-MiB")
	b.ReportMetric(resumed.Seconds(), "s-to-resume")
	b.ReportMetric(float64(shardSaves), "shard-saves-to-resume")
	b.ReportMetric(float64(hostSaves), "host-saves-to-resume")
	b.Logf("%d shards on 3 hosts, one stopped: refused after %d MiB in %.1fs (%.1f MiB/s), peak of the log bytes %.1f MiB, %d proposals with no known result; the first write was accepted %.2fs after saves stopped failing, with at most %d saves begun by one shard and %d by the host",
		downShards, written/mib, filled.Seconds(), rate(written, filled), float64(peak)/mib, c.unresolved.Load(), resumed.Seconds(), shardSaves, hostSaves)

	// A host counts the entries the other leader admitted too, but every
	// acknowledged entry is on both, so what one holds beyond the other is in
	// flight.
	bound := hostLimit + (downWriters+uint64(c.unresolved.Load()))*entryBytes + downShards*raftSlack
	if peak > bound {
		b.Errorf("a host reported %d log bytes, over the bound %d (limit %d, %d proposals in flight and %d with no known result of %d bytes, %d bytes for each of %d shards)",
			peak, bound, uint64(hostLimit), downWriters, c.unresolved.Load(), entryBytes, raftSlack, downShards)
	}
}

// waitFor polls cond until it holds, and fails b after stuckAfter.
func waitFor(b *testing.B, what string, cond func() bool) {
	b.Helper()
	for began := time.Now(); !cond(); time.Sleep(pollInterval) {
		if time.Since(began) > stuckAfter {
			b.Fatalf("stuck after %v: %s", stuckAfter, what)
		}
	}
}
