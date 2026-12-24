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
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/transport"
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

// TestShardLimit_OneByteAdmitsAgainAfterSnapshot checks that a one-byte
// shard limit gets a byte trigger: the first entry is admitted, the next is
// refused, and once the snapshot compacts the log the shard admits again.
func TestShardLimit_OneByteAdmitsAgainAfterSnapshot(t *testing.T) {
	h := newLogMemoryHost(t, 0, nil)
	const shardID = 74
	startLimitedShard(t, h, shardID, 1)
	var busy *BusyError
	if err := proposeUntilRefused(t, h, shardID); !errors.As(err, &busy) {
		t.Fatalf("refusal = %v, want *BusyError", err)
	}
	proposeUntilAdmitted(t, h, shardID, []byte("x"))
}

// TestHostLimit_AdmitsAgainAfterSnapshot checks that a host limit with no
// shard limit, reached with far fewer entries than the compaction overhead,
// is freed by the host-triggered snapshot.
func TestHostLimit_AdmitsAgainAfterSnapshot(t *testing.T) {
	h := newLogMemoryHost(t, 64*1024, nil)
	const shardID = 75
	startLimitedShard(t, h, shardID, 0)
	if err := proposeUntilRefused(t, h, shardID); !errors.Is(err, ErrSystemBusy) {
		t.Fatalf("refusal = %v, want ErrSystemBusy", err)
	}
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
	for shardID, limit := range limits {
		startLimitedShard(t, h, shardID, limit)
	}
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
