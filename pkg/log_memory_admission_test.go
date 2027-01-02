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
	"encoding/json"
	"errors"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/transport"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// newLogMemoryHost builds a memory-store host with the given host limit
// and logger.
func newLogMemoryHost(t *testing.T, hostLimit uint64, logger *slog.Logger) *Host {
	t.Helper()
	cfg := testHostConfig(t)
	cfg.MaxTotalInMemLogSize = hostLimit
	opts := []HostOption{WithMemoryLogDB(), WithoutTransport(), WithoutEncryption()}
	if logger != nil {
		opts = append(opts, WithLogger(logger))
	}
	h, err := NewHost(cfg, opts...)
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { h.Close() })
	return h
}

// startLimitedShard starts a single-replica shard with the given shard
// limit and waits for its leader.
func startLimitedShard(t *testing.T, h *Host, shardID, shardLimit uint64) {
	t.Helper()
	cfg := testShardConfig(shardID, 1)
	cfg.MaxInMemLogSize = shardLimit
	startShardWithConfig(t, h, cfg)
}

// startFullLogShard is startLimitedShard for a shard whose log must stay
// full: SnapshotLogBytes is config.NoLimit, which turns off both the shard's
// own byte trigger (otherwise half the shard limit) and the host limit's
// trigger (maybeSnapshotForHost skips such a shard), so no snapshot compacts
// the log the test fills.
func startFullLogShard(t *testing.T, h *Host, shardID, shardLimit uint64) {
	t.Helper()
	cfg := testShardConfig(shardID, 1)
	cfg.MaxInMemLogSize = shardLimit
	cfg.SnapshotLogBytes = config.NoLimit
	startShardWithConfig(t, h, cfg)
}

// startShardWithConfig starts the single-replica shard cfg names and waits
// for its leader.
func startShardWithConfig(t *testing.T, h *Host, cfg config.Config) {
	t.Helper()
	members := map[uint64]string{1: "127.0.0.1:5000"}
	if err := h.StartShard(members, false, testCreateFunc, cfg); err != nil {
		t.Fatalf("StartShard(%d): %v", cfg.ShardID, err)
	}
	waitForLeader(t, h, cfg.ShardID)
}

// proposeUntilAdmitted proposes cmd until one is admitted. It fails the
// test when none is admitted in time.
func proposeUntilAdmitted(t *testing.T, h *Host, shardID uint64, cmd []byte) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	var err error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err = h.SyncPropose(ctx, shardID, cmd)
		cancel()
		if err == nil {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("shard %d admitted no proposal before the deadline: %v", shardID, err)
}

// proposeUntilRefused proposes 4 KiB commands until one is refused and
// returns that error. It fails the test when none is refused in time.
func proposeUntilRefused(t *testing.T, h *Host, shardID uint64) error {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	cmd := make([]byte, 4096)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := h.SyncPropose(ctx, shardID, cmd)
		cancel()
		if err != nil {
			return err
		}
	}
	t.Fatal("no proposal was refused before the deadline")
	return nil
}

func TestPropose_RefusedWhenStoredLogIsFull(t *testing.T) {
	t.Run("shard", func(t *testing.T) {
		h := newLogMemoryHost(t, 0, nil)
		const shardID = 71
		startFullLogShard(t, h, shardID, 16*1024)
		err := proposeUntilRefused(t, h, shardID)
		var busy *BusyError
		if !errors.As(err, &busy) {
			t.Fatalf("refusal = %v, want *BusyError", err)
		}
		// The limiter leaves the limited state only below 70% of the
		// limit, so the size it reports may already be below the limit;
		// with snapshots off (startFullLogShard) the log only grows, so it
		// is never below 70%. Without that, a byte-triggered snapshot can
		// compact the log while the limiter still refuses for its ten
		// closing ticks. SyncPropose waits for apply, so without the
		// stored bytes the counted size would be near zero and nothing
		// refused.
		if busy.ShardID != shardID || busy.MaxSize != 16*1024 || busy.CurrentSize < busy.MaxSize*7/10 {
			t.Fatalf("BusyError = %+v, want shard %d, max 16 KiB, current at least 70%% of it", busy, shardID)
		}
	})
	t.Run("host", func(t *testing.T) {
		h := newLogMemoryHost(t, 16*1024, nil)
		const shardID = 72
		startFullLogShard(t, h, shardID, 0)
		if err := proposeUntilRefused(t, h, shardID); !errors.Is(err, ErrSystemBusy) {
			t.Fatalf("refusal = %v, want ErrSystemBusy", err)
		}
	})
}

func TestConfigChange_AdmittedWhenFull(t *testing.T) {
	h := newLogMemoryHost(t, 1, nil)
	const shardID = 73
	// The host trigger fires at half of the 1-byte limit, so with snapshots
	// on, a compaction could empty the log and admit the proposal.
	startFullLogShard(t, h, shardID, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := h.SyncPropose(ctx, shardID, []byte("x")); !errors.Is(err, ErrSystemBusy) {
		t.Fatalf("Propose on a full host = %v, want ErrSystemBusy", err)
	}
	if err := h.SyncRequestAddObserver(ctx, shardID, 2, "127.0.0.1:5002", 0); err != nil {
		t.Fatalf("add replica on a full host: %v", err)
	}
	if err := h.SyncRequestRemoveNode(ctx, shardID, 2, 0); err != nil {
		t.Fatalf("remove replica on a full host: %v", err)
	}
}

// TestLogMemory_HostHeldBytesBounded checks the total admission itself reads,
// the tracked unapplied bytes plus the stored ones: with one proposer and no
// snapshots it passes the host limit by at most the one entry already
// admitted, which may be counted both as unapplied and as stored.
func TestLogMemory_HostHeldBytesBounded(t *testing.T) {
	const (
		shardID = 77
		limit   = 1 << 20
		// raftSlack covers the entries Raft adds itself, which no proposal
		// accounts for.
		raftSlack = 4 << 10
		guard     = 30 * time.Second
	)
	h := newLogMemoryHost(t, limit, nil)
	startFullLogShard(t, h, shardID, 0)
	rl := h.engine.GlobalRateLimiter()

	cmd := make([]byte, 64<<10)
	entry := uint64((&proto.Entry{Cmd: cmd}).Size())
	most := limit + 2*entry + raftSlack

	// The sampler reads the total while proposals run. HeldBytes adds two
	// counters read one after the other, so a sample is checked only when no
	// proposal began and the tracked bytes did not change while it was read:
	// any other sum may be one the host never held.
	var (
		started atomic.Uint64
		checked atomic.Uint64
		peak    atomic.Uint64
		wg      sync.WaitGroup
	)
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			n, tracked := started.Load(), rl.Get()
			held := rl.HeldBytes()
			if n > 0 && rl.Get() == tracked && started.Load() == n {
				checked.Add(1)
				peak.Store(max(peak.Load(), held))
			}
			runtime.Gosched()
		}
	}()
	stopSampler := sync.OnceFunc(func() {
		close(stop)
		wg.Wait()
	})
	defer stopSampler()

	deadline := time.Now().Add(guard)
	var admitted, refusals uint64
	for {
		started.Add(1)
		ctx, cancel := context.WithTimeout(context.Background(), guard)
		_, err := h.SyncPropose(ctx, shardID, cmd)
		cancel()
		held, stored := rl.HeldBytes(), rl.Stored()
		if held > most {
			t.Fatalf("host holds %d bytes after proposal %d, over the bound %d (limit %d + 2 entries of %d bytes + %d)",
				held, started.Load(), most, uint64(limit), entry, uint64(raftSlack))
		}
		if err == nil {
			admitted++
			if admitted*entry > 2*limit {
				t.Fatalf("no lasting refusal after %d entries of %d bytes, twice the %d byte limit (held %d)",
					admitted, entry, uint64(limit), held)
			}
			continue
		}
		if !errors.Is(err, ErrSystemBusy) {
			t.Fatalf("proposal %d = %v, want admission or ErrSystemBusy", started.Load(), err)
		}
		refusals++
		// An entry still counted twice can refuse a proposal at the edge, and
		// that refusal passes once the entry is no longer tracked. The one
		// that lasts is the one the stored bytes alone cause.
		if stored > limit {
			if held <= limit {
				t.Fatalf("refused while the host holds %d bytes, want more than the %d byte limit", held, uint64(limit))
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("still refused after %v with %d bytes held and %d stored, under the %d byte limit",
				guard, held, stored, uint64(limit))
		}
		runtime.Gosched()
	}
	// The sampler may not have run yet on a loaded machine; the host is full
	// and idle now, so this ends as soon as it does.
	for checked.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("the sampler checked no sample within %v", guard)
		}
		runtime.Gosched()
	}
	stopSampler()
	if p := peak.Load(); p > most {
		t.Fatalf("host held %d bytes during the workload, over the bound %d (limit %d + 2 entries of %d bytes + %d)",
			p, most, uint64(limit), entry, uint64(raftSlack))
	}
	t.Logf("peak %d bytes over %d concurrent samples, bound %d; %d entries admitted, %d refusals",
		peak.Load(), checked.Load(), most, admitted, refusals)
}

// TestHostLimit_CountsUnappliedBytes checks that the host limit counts the
// unapplied bytes beside the stored ones. One entry is held in its apply: its
// stored bytes alone are under the limit, as are its unapplied bytes alone,
// and only their sum passes it. The next proposal is refused; once the entry
// is applied, its stored bytes no longer refuse one. Snapshots are off, so
// nothing but the apply frees any bytes.
func TestHostLimit_CountsUnappliedBytes(t *testing.T) {
	const (
		shardID = 78
		guard   = 30 * time.Second
	)
	cmd := make([]byte, 64<<10)
	entry := uint64((&proto.Entry{Cmd: cmd}).Size())
	limit := entry + entry/2

	h := newLogMemoryHost(t, limit, nil)
	machine := newHoldableSM()
	// Registered after the host's own cleanup, so it runs before Host.Close,
	// which joins the held apply.
	t.Cleanup(machine.release)
	cfg := testShardConfig(shardID, 1)
	cfg.SnapshotLogBytes = config.NoLimit
	create := func(_, _ uint64) interface{} { return machine }
	if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, create, cfg); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	waitForLeader(t, h, shardID)
	rl := h.engine.GlobalRateLimiter()

	ctx, cancel := context.WithTimeout(context.Background(), guard)
	defer cancel()
	machine.holdUpdate.Store(true)
	held, err := h.Propose(ctx, shardID, cmd)
	if err != nil {
		t.Fatalf("first proposal on an empty host: %v", err)
	}
	defer held.Release()
	select {
	case <-machine.updateIn:
	case <-ctx.Done():
		t.Fatalf("the first entry never reached its apply (tracked %d, stored %d)", rl.Get(), rl.Stored())
	}
	// The entry was stored before it was applied, and its apply is held, so
	// neither counter moves until the release.
	tracked, stored := rl.Get(), rl.Stored()
	if stored < entry || stored > limit || tracked > limit || tracked+stored <= limit {
		t.Fatalf("with one entry of %d bytes unapplied: tracked %d, stored %d; want each under the %d byte limit and their sum over it",
			entry, tracked, stored, limit)
	}

	refusedCtx, cancelRefused := context.WithTimeout(ctx, 5*time.Second)
	defer cancelRefused()
	if _, err := h.SyncPropose(refusedCtx, shardID, []byte("x")); !errors.Is(err, ErrSystemBusy) {
		t.Fatalf("proposal with %d unapplied and %d stored bytes = %v, want ErrSystemBusy at the %d byte limit",
			tracked, stored, err, limit)
	}

	machine.release()
	if _, err := held.Wait(ctx); err != nil {
		t.Fatalf("the held entry after its release: %v", err)
	}
	proposeUntilAdmitted(t, h, shardID, []byte("x"))
	if got := rl.Stored(); got < stored {
		t.Fatalf("stored bytes %d, were %d: something other than the apply freed them", got, stored)
	}
}

// startHeldSaveShard starts a single-replica shard with the given shard limit,
// waits for its leader, and then holds the shard's snapshot saves. The hold is
// not armed earlier: with a one-byte limit the first log entry already asks
// for a save, and while that is held nothing is applied and no leader is
// reported.
func startHeldSaveShard(t *testing.T, h *Host, shardID, shardLimit uint64) *holdableSM {
	t.Helper()
	machine := newHoldableSM()
	// Registered after the host's own cleanup, so it runs before Host.Close,
	// which joins the held save.
	t.Cleanup(machine.release)
	cfg := testShardConfig(shardID, 1)
	cfg.MaxInMemLogSize = shardLimit
	create := func(_, _ uint64) interface{} { return machine }
	if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, create, cfg); err != nil {
		t.Fatalf("StartShard(%d): %v", shardID, err)
	}
	waitForLeader(t, h, shardID)
	machine.holdSave.Store(true)
	return machine
}

// fillBehindHeldSave proposes commands of size bytes to a shard of
// startHeldSaveShard until one is refused while the save that is to free the
// log is held and the bytes the store holds are over limit by themselves. It
// returns those stored bytes. The shard must be the only one on its host, so
// that they are its own. refused reports whether an error is the refusal the
// test wants; any other error fails the test.
//
// An earlier refusal does not count. Before the save is held, an apply or an
// earlier save may still end it. While the stored bytes are within the limit,
// it is the unapplied copy of an entry that passes the limit, and the apply
// that releases the copy ends it with nothing compacted.
//
// The proposals' results are not waited for, because applies wait behind the
// held save. The shard then takes no further proposal from its queue either,
// so size must be over the limit: the one entry it is sure to take has to pass
// the limit in the store alone.
func fillBehindHeldSave(t *testing.T, h *Host, machine *holdableSM, shardID, limit uint64, size int, refused func(error) bool) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := make([]byte, size)
	for {
		held := false
		select {
		case <-machine.saveIn:
			held = true
		default:
		}
		// Read before the proposal: while the save is held nothing removes
		// stored bytes, so what is over the limit here still is when the
		// proposal is checked.
		stored := storedLogBytes(t, h)
		rs, err := h.Propose(ctx, shardID, cmd)
		switch {
		case err == nil:
			rs.Release()
		case ctx.Err() != nil:
			t.Fatalf("no proposal was refused for the stored bytes behind a held save before the deadline (save held: %t, stored %d, limit %d)",
				held, stored, limit)
		case !refused(err):
			t.Fatalf("refusal = %v (%T), not the one of the limit under test", err, err)
		case held && stored > limit:
			return stored
		}
		// Several ticks, so that the limiter sees the entry long before the
		// proposal queue could fill.
		time.Sleep(5 * time.Millisecond)
	}
}

// storedLogBytes returns the bytes the host's log store holds, the stored
// share the limiters count.
func storedLogBytes(t *testing.T, h *Host) uint64 {
	t.Helper()
	rep, ok := h.logdb.(logdb.LogMemoryReporter)
	if !ok {
		t.Fatalf("log store %T does not report its bytes", h.logdb)
	}
	return rep.TotalLogMemory()
}

// waitForStoredBelow waits until the host's log store holds fewer than before
// bytes. On a single-replica shard only a compaction removes stored bytes.
func waitForStoredBelow(t *testing.T, h *Host, before uint64) {
	t.Helper()
	const guard = 15 * time.Second
	if !waitUntil(guard, func() bool { return storedLogBytes(t, h) < before }) {
		t.Fatalf("the store holds %d bytes %v after the snapshot was released, had %d: compaction freed nothing",
			storedLogBytes(t, h), guard, before)
	}
}

// TestShardLimit_OneByteAdmitsAgainAfterSnapshot checks that a one-byte
// shard limit gets a byte trigger: the shard refuses while the snapshot is
// held, and once the snapshot compacts the log it admits again.
func TestShardLimit_OneByteAdmitsAgainAfterSnapshot(t *testing.T) {
	h := newLogMemoryHost(t, 0, nil)
	const (
		shardID = 74
		limit   = 1
	)
	machine := startHeldSaveShard(t, h, shardID, limit)
	stored := fillBehindHeldSave(t, h, machine, shardID, limit, 4096, func(err error) bool {
		var busy *BusyError
		return errors.As(err, &busy) && busy.ShardID == shardID && busy.MaxSize == limit
	})
	machine.release()
	waitForStoredBelow(t, h, stored)
	proposeUntilAdmitted(t, h, shardID, []byte("x"))
}

// TestHostLimit_AdmitsAgainAfterSnapshot checks that a host limit with no
// shard limit, reached with far fewer entries than the compaction overhead,
// is freed by the host-triggered snapshot: the stored bytes alone refuse a
// proposal while the snapshot is held, and they fall once it is released.
func TestHostLimit_AdmitsAgainAfterSnapshot(t *testing.T) {
	const (
		shardID = 75
		limit   = 64 * 1024
	)
	h := newLogMemoryHost(t, limit, nil)
	machine := startHeldSaveShard(t, h, shardID, 0)
	stored := fillBehindHeldSave(t, h, machine, shardID, limit, limit*5/4, func(err error) bool {
		return errors.Is(err, ErrSystemBusy)
	})
	machine.release()
	waitForStoredBelow(t, h, stored)
	proposeUntilAdmitted(t, h, shardID, []byte("x"))
}

// TestShardLimit_AdmitsAgainAfterOversizedEntry checks that one entry of
// twice the shard limit behind many small ones does not keep the shard
// refusing: the kept suffix is bounded by bytes, not by entry count.
func TestShardLimit_AdmitsAgainAfterOversizedEntry(t *testing.T) {
	h := newLogMemoryHost(t, 0, nil)
	const shardID = 76
	const limit = 64 * 1024
	startLimitedShard(t, h, shardID, limit)
	small := make([]byte, 64)
	for i := range 100 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := h.SyncPropose(ctx, shardID, small)
		cancel()
		if err != nil {
			t.Fatalf("small proposal %d: %v", i, err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, err := h.SyncPropose(ctx, shardID, make([]byte, 2*limit))
	cancel()
	if err != nil {
		t.Fatalf("oversized proposal: %v", err)
	}
	proposeUntilAdmitted(t, h, shardID, small)
}

// lines returns the buffer's log lines. lockedBuffer is declared in
// host_log_memory_source_test.go.
func (b *lockedBuffer) lines() [][]byte {
	return bytes.Split(bytes.TrimSpace([]byte(b.String())), []byte("\n"))
}

func TestShardLimit_LogsBelowTwoFrames(t *testing.T) {
	out := &lockedBuffer{}
	logger := slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: slog.LevelInfo}))
	h := newLogMemoryHost(t, 0, logger)
	twoFrames := uint64(2 * transport.MaxFrameSize)
	limits := map[uint64]uint64{
		81: 1 << 20,
		82: twoFrames,
		83: 0,
		84: config.NoLimit,
	}
	// StartShard hands the warning to the process-wide queue of contained
	// diagnostics. Two waits are needed. This one empties the queue: an
	// earlier test may have left it full, a full queue drops the warning,
	// and no later wait brings a dropped record back.
	awaitContainedDiagnostics(t)
	for shardID, limit := range limits {
		startLimitedShard(t, h, shardID, limit)
	}
	// This one lets the queue's worker write the warning, which it may not
	// have done yet when the last shard has its leader.
	awaitContainedDiagnostics(t)
	counts := make(map[uint64]int)
	for _, line := range out.lines() {
		var rec struct {
			Msg       string `json:"msg"`
			ShardID   uint64 `json:"shard"`
			ReplicaID uint64 `json:"replica"`
			Limit     uint64 `json:"limit"`
		}
		if json.Unmarshal(line, &rec) != nil || rec.Msg != shardLimitBelowTwoFramesMsg {
			continue
		}
		if rec.ReplicaID != 1 || rec.Limit != limits[rec.ShardID] {
			t.Fatalf("log line = %s, want replica 1 and limit %d", line, limits[rec.ShardID])
		}
		counts[rec.ShardID]++
	}
	want := map[uint64]int{81: 1}
	for shardID := range limits {
		if counts[shardID] != want[shardID] {
			t.Fatalf("shard %d (limit %d): %d log lines, want %d", shardID, limits[shardID], counts[shardID], want[shardID])
		}
	}
}
