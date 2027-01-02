package quicraft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

const (
	autoSnapShardID   uint64 = 1
	autoSnapReplicaID uint64 = 1
	autoSnapEntries   uint64 = 20
	autoSnapOverhead  uint64 = 5
)

// autoSnapWaitBound is how long the polling helpers wait for a condition, and
// how long one call to the host may take, at most. Each wait and each call
// gets the whole bound, whatever the ones before it used, unless the time
// limit of the test binary is near: then it ends autoSnapCloseMargin before
// that limit (see autoSnapDeadline). The first that reaches its end ends the
// test with a message that names it. The bound guards against a snapshot that never comes, or never completes,
// hanging the test, not against a slow one: a loaded host can hold a save in
// its persistence and compaction for many seconds, so the bound is far above
// that. A passing run does not pay for it, since the helpers return once the
// condition holds.
const autoSnapWaitBound = 2 * time.Minute

// autoSnapCloseMargin is the part of the test binary's time limit that the
// waits leave for the close of the host.
const autoSnapCloseMargin = 30 * time.Second

// autoSnapDeadline returns when a wait that starts at now ends: after
// autoSnapWaitBound, or autoSnapCloseMargin before binary if that is earlier.
// binary is the time limit of the test binary, which has one only if limited
// is true.
func autoSnapDeadline(now, binary time.Time, limited bool) time.Time {
	deadline := now.Add(autoSnapWaitBound)
	if last := binary.Add(-autoSnapCloseMargin); limited && last.Before(deadline) {
		return last
	}
	return deadline
}

// autoSnapWaitEnd returns when a wait of t that starts now ends.
func autoSnapWaitEnd(t *testing.T) time.Time {
	t.Helper()
	binary, limited := t.Deadline()
	return autoSnapDeadline(time.Now(), binary, limited)
}

// autoSnapSM is a key/value state machine that counts SaveSnapshot calls and
// records the applied index each one captured. Every command is "key=value".
type autoSnapSM struct {
	mu      sync.Mutex
	applied uint64
	kv      map[string]string
	saves   []uint64
}

func (s *autoSnapSM) Update(_ context.Context, entries []sm.Entry, results []sm.Result) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.kv == nil {
		s.kv = make(map[string]string)
	}
	for i := range entries {
		var k, v string
		if _, err := fmt.Sscanf(string(entries[i].Cmd), "%s %s", &k, &v); err == nil {
			s.kv[k] = v
		}
		s.applied = entries[i].Index
		results[i] = sm.Result{Value: entries[i].Index}
	}
	return nil
}

// Lookup returns a copy of the whole key/value map.
func (s *autoSnapSM) Lookup(_ context.Context, _ interface{}) (interface{}, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]string, len(s.kv))
	for k, v := range s.kv {
		out[k] = v
	}
	return out, nil
}

func (s *autoSnapSM) SaveSnapshot(_ context.Context, w io.Writer, _ <-chan struct{}) error {
	s.mu.Lock()
	data, err := json.Marshal(s.kv)
	s.saves = append(s.saves, s.applied)
	s.mu.Unlock()
	if err != nil {
		return err
	}
	_, err = w.Write(data)
	return err
}

func (s *autoSnapSM) RecoverFromSnapshot(_ context.Context, r io.Reader, _ <-chan struct{}) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	kv := make(map[string]string)
	if len(data) > 0 {
		if err := json.Unmarshal(data, &kv); err != nil {
			return err
		}
	}
	s.mu.Lock()
	s.kv = kv
	s.mu.Unlock()
	return nil
}

func (s *autoSnapSM) Close(_ context.Context) error { return nil }

// saveIndices returns the applied index of every SaveSnapshot so far.
func (s *autoSnapSM) saveIndices() []uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]uint64(nil), s.saves...)
}

func (s *autoSnapSM) lastApplied() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applied
}

// autoSnapShardConfig is the shard config every test here uses, with the
// given SnapshotEntries and CompactionOverhead 5.
func autoSnapShardConfig(snapshotEntries uint64) config.Config {
	c := testShardConfig(autoSnapShardID, autoSnapReplicaID)
	c.SnapshotEntries = snapshotEntries
	c.CompactionOverhead = autoSnapOverhead
	return c
}

// closeAutoSnapHostAtEnd closes h when the test ends, a t.Fatalf in a helper
// included: a host left running logs into the default logger that a later test
// replaces. A host the test has closed itself is not closed again.
func closeAutoSnapHostAtEnd(t *testing.T, h *Host) {
	t.Helper()
	t.Cleanup(func() {
		if !h.closed.Load() {
			mustCloseHost(t, h)
		}
	})
}

// startAutoSnapHost starts a Host with an on-disk WAL in walDir and nodeDir
// and one shard whose state machine is sm. The host is closed when the test
// ends, unless the test closes it first.
func startAutoSnapHost(t *testing.T, walDir, nodeDir string, s *autoSnapSM, snapshotEntries uint64) *Host {
	t.Helper()
	h, err := newDirLockTestHost(t, walDir, nodeDir, 1)
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	closeAutoSnapHostAtEnd(t, h)
	create := func(_, _ uint64) interface{} { return s }
	if err := h.StartShard(map[uint64]string{autoSnapReplicaID: "127.0.0.1:5000"}, false,
		create, autoSnapShardConfig(snapshotEntries)); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	waitForLeader(t, h, autoSnapShardID)
	return h
}

// proposeAutoSnapCmd proposes cmd, the test's proposal i, with a context of
// its own.
func proposeAutoSnapCmd(t *testing.T, h *Host, i int, cmd []byte) {
	t.Helper()
	ctx, cancel := context.WithDeadline(context.Background(), autoSnapWaitEnd(t))
	defer cancel()
	if _, err := h.SyncPropose(ctx, autoSnapShardID, cmd); err != nil {
		t.Fatalf("SyncPropose %d: %v", i, err)
	}
}

// proposeAutoSnap proposes the keys [from, to) one at a time.
func proposeAutoSnap(t *testing.T, h *Host, from, to int) {
	t.Helper()
	for i := from; i < to; i++ {
		proposeAutoSnapCmd(t, h, i, []byte(fmt.Sprintf("key-%04d value-%04d", i, i)))
	}
}

// autoSnapPollInterval is the pause between two looks at a condition.
const autoSnapPollInterval = 5 * time.Millisecond

// pollAutoSnap polls cond until it holds or deadline has come, and reports
// whether it held before the deadline. It does not look at cond from the
// deadline on, and a look that ends only then does not count.
func pollAutoSnap(deadline time.Time, cond func() bool) bool {
	for time.Now().Before(deadline) {
		holds := cond()
		left := time.Until(deadline)
		if holds {
			return left > 0
		}
		time.Sleep(min(autoSnapPollInterval, left))
	}
	return false
}

// waitAutoSnap polls cond until it holds or the wait ends (autoSnapWaitEnd).
func waitAutoSnap(t *testing.T, what string, cond func() bool) {
	t.Helper()
	if !pollAutoSnap(autoSnapWaitEnd(t), cond) {
		t.Fatalf("timed out waiting for %s", what)
	}
}

// settleAutoSnap waits until at least minSaves saves have been taken and the
// latest one has completed: the node's last snapshot index has reached the
// index the save captured, and the node's in-flight snapshotting flag has
// been released (the pool clears it only after persistence, compaction and
// the completion report). It returns every save so far, none still pending.
//
// SaveSnapshot records its index before the snapshot is persisted, and while
// the flag is held the apply path skips the automatic trigger, so a test that
// drives the next threshold, or compares a save with LogRange, before this
// returns can race the save still in flight.
//
// The flag is probed by claiming it and clearing it at once. Callers settle
// only while no proposal is in flight and the applied index is below the next
// threshold, so no automatic trigger can be refused during the probe.
func settleAutoSnap(t *testing.T, h *Host, s *autoSnapSM, minSaves int) []uint64 {
	t.Helper()
	node := h.engine.GetNode(autoSnapShardID)
	if node == nil {
		t.Fatalf("shard %d has no engine node", autoSnapShardID)
	}
	var saves []uint64
	if !pollAutoSnap(autoSnapWaitEnd(t), func() bool {
		saves = s.saveIndices()
		if len(saves) < minSaves ||
			(len(saves) > 0 && node.LastSnapshotIndex() < saves[len(saves)-1]) ||
			!node.TryStartSnapshot() {
			return false
		}
		node.ClearSnapshotting()
		return true
	}) {
		t.Fatalf("timed out waiting for %d completed snapshots: saves %v, last "+
			"snapshot index %d, applied %d", minSaves, s.saveIndices(),
			node.LastSnapshotIndex(), s.lastApplied())
	}
	return saves
}

// TestPollAutoSnap_NothingIsAcceptedAfterTheDeadline checks that a condition
// counts only if it holds before the deadline, and that the wait ends at the
// deadline and not one poll interval after it. It runs on synctest's clock,
// which moves only while the test waits, so the times are exact.
func TestPollAutoSnap_NothingIsAcceptedAfterTheDeadline(t *testing.T) {
	const wait = 2*autoSnapPollInterval + autoSnapPollInterval/2
	for _, tc := range []struct {
		name  string
		wait  time.Duration
		holds time.Duration // the condition holds from then on
		slow  bool          // each look at the condition lasts until the deadline
		want  bool
		ends  time.Duration
		looks int
	}{
		{"holds at once", wait, 0, false, true, 0, 1},
		{"holds at a later look", wait, autoSnapPollInterval, false, true, autoSnapPollInterval, 2},
		{"never holds", wait, time.Hour, false, false, wait, 3},
		{"holds from the deadline on", wait, wait, false, false, wait, 3},
		{"the look ends at the deadline", wait, 0, true, false, wait, 1},
		{"the wait is over at its start", 0, 0, false, false, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				deadline := start.Add(tc.wait)
				ctx, cancel := context.WithDeadline(t.Context(), deadline)
				defer cancel()
				looks := 0
				got := pollAutoSnap(deadline, func() bool {
					looks++
					if tc.slow {
						<-ctx.Done()
					}
					return time.Since(start) >= tc.holds
				})
				if took := time.Since(start); got != tc.want || took != tc.ends || looks != tc.looks {
					t.Errorf("pollAutoSnap = %v after %v and %d looks, want %v after %v and %d looks",
						got, took, looks, tc.want, tc.ends, tc.looks)
				}
			})
		})
	}
}

// TestAutoSnapshot_TriggersAtSnapshotEntries checks (a): fewer than
// SnapshotEntries applied entries take no snapshot; SnapshotEntries more take
// one on their own, with no RequestSnapshot call.
// TestAutoSnapDeadline_EndsBeforeTheTestBinary checks that a wait ends at its
// own bound or autoSnapCloseMargin before the limit of the test binary,
// whichever is first, so that a slow host ends the test with its own message
// and not with the stack dump of the binary's time limit.
func TestAutoSnapDeadline_EndsBeforeTheTestBinary(t *testing.T) {
	now := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name    string
		binary  time.Time
		limited bool
		want    time.Time
	}{
		{"no limit", time.Time{}, false, now.Add(autoSnapWaitBound)},
		{"limit an hour away", now.Add(time.Hour), true, now.Add(autoSnapWaitBound)},
		{"limit a minute away", now.Add(time.Minute), true, now.Add(time.Minute - autoSnapCloseMargin)},
		{"limit nearer than the margin", now.Add(autoSnapCloseMargin / 2), true, now.Add(-autoSnapCloseMargin / 2)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := autoSnapDeadline(now, tc.binary, tc.limited); !got.Equal(tc.want) {
				t.Errorf("the wait ends %v after its start, want %v", got.Sub(now), tc.want.Sub(now))
			}
		})
	}
}

func TestAutoSnapshot_TriggersAtSnapshotEntries(t *testing.T) {
	s := &autoSnapSM{}
	h := startAutoSnapHost(t, t.TempDir(), t.TempDir(), s, autoSnapEntries)

	// SnapshotEntries counts applied entries, and the bootstrap and leader
	// entries are applied entries too, so drive the applied index itself to
	// one short of SnapshotEntries.
	n := 0
	for s.lastApplied() < autoSnapEntries-1 {
		proposeAutoSnap(t, h, n, n+1)
		n++
	}
	if applied := s.lastApplied(); applied != autoSnapEntries-1 {
		t.Fatalf("applied index %d after %d proposals, want %d", applied, n, autoSnapEntries-1)
	}
	time.Sleep(100 * time.Millisecond)
	if saves := s.saveIndices(); len(saves) != 0 {
		t.Fatalf("applied index %d < SnapshotEntries %d after %d proposals, yet the "+
			"shard took %d snapshots %v; want none", autoSnapEntries-1, autoSnapEntries,
			n, len(saves), saves)
	}

	// One more applied entry reaches SnapshotEntries: a snapshot follows on
	// its own, with no RequestSnapshot call.
	proposeAutoSnap(t, h, n, n+1)
	n++
	// Wait for the save to complete and release the in-flight flag before
	// driving the next threshold: while it is held the apply path skips the
	// trigger, and no later batch would retry it.
	if saves := settleAutoSnap(t, h, s, 1); saves[0] != autoSnapEntries {
		t.Fatalf("first automatic snapshot at applied index %d, want SnapshotEntries %d",
			saves[0], autoSnapEntries)
	}

	// SnapshotEntries more applied entries take the next one.
	proposeAutoSnap(t, h, n, n+int(autoSnapEntries))
	saves := settleAutoSnap(t, h, s, 2)
	t.Logf("%d proposals reached applied index %d; automatic snapshots at %v",
		n-1, autoSnapEntries-1, saves)
	// The first save was settled before these proposals, so nothing defers
	// the trigger: the second save lands exactly SnapshotEntries later.
	if len(saves) != 2 || saves[1] != 2*autoSnapEntries {
		t.Fatalf("automatic snapshots at %v, want a second one at applied index %d",
			saves, 2*autoSnapEntries)
	}
}

// TestAutoSnapshot_CadenceCompactionAndRecovery checks (b) and (c): about 100
// proposals take one snapshot per SnapshotEntries applied entries, the log
// keeps CompactionOverhead entries below the latest snapshot and no more is
// required, and a restarted Host recovers every value.
func TestAutoSnapshot_CadenceCompactionAndRecovery(t *testing.T) {
	const proposals = 100
	walDir, nodeDir := t.TempDir(), t.TempDir()
	s := &autoSnapSM{}
	h := startAutoSnapHost(t, walDir, nodeDir, s, autoSnapEntries)

	// Propose one key at a time, and whenever an applied entry reaches the
	// next threshold, settle that save (persisted, compacted, in-flight flag
	// released) before driving the next one. A threshold reached while a save
	// is still in flight is skipped by the apply path and retried only by a
	// later batch, so without settling the cadence depends on save latency.
	node := h.engine.GetNode(autoSnapShardID)
	if node == nil {
		t.Fatalf("shard %d has no engine node", autoSnapShardID)
	}
	var saves []uint64
	for i := 0; i < proposals; i++ {
		proposeAutoSnap(t, h, i, i+1)
		if s.lastApplied()-node.LastSnapshotIndex() >= autoSnapEntries {
			saves = settleAutoSnap(t, h, s, len(saves)+1)
		}
	}
	// Settle every save before reading the indices: a save still in flight
	// has recorded its index but not yet compacted the log, and the latest
	// index below is compared with LogRange.
	saves = settleAutoSnap(t, h, s, len(saves))
	applied := s.lastApplied()
	want := int(applied / autoSnapEntries)
	if len(saves) != want {
		t.Fatalf("applied index %d with SnapshotEntries %d took %d snapshots %v, want %d",
			applied, autoSnapEntries, len(saves), saves, want)
	}
	for i := 1; i < len(saves); i++ {
		if saves[i]-saves[i-1] != autoSnapEntries {
			t.Fatalf("snapshots %v are %d applied entries apart, want SnapshotEntries %d",
				saves, saves[i]-saves[i-1], autoSnapEntries)
		}
	}

	latest := saves[len(saves)-1]
	compactTo := latest - autoSnapOverhead
	var lr LogRange
	waitAutoSnap(t, fmt.Sprintf("log compaction to %d", compactTo), func() bool {
		var err error
		lr, err = h.LogRange(autoSnapShardID)
		if err != nil {
			t.Fatalf("LogRange: %v", err)
		}
		return lr.FirstIndex >= compactTo
	})
	t.Logf("applied %d, snapshots %v, log range [%d, %d]", applied, saves,
		lr.FirstIndex, lr.LastIndex)
	if lr.FirstIndex > compactTo+1 {
		t.Fatalf("LogRange first index %d after a snapshot at %d: the log keeps fewer "+
			"than CompactionOverhead %d entries below the snapshot", lr.FirstIndex, latest,
			autoSnapOverhead)
	}
	// The restart opens the same directories, so the first host closes here.
	mustCloseHost(t, h)

	r := &autoSnapSM{}
	h = startAutoSnapHost(t, walDir, nodeDir, r, autoSnapEntries)
	ctx, cancel := context.WithDeadline(context.Background(), autoSnapWaitEnd(t))
	defer cancel()
	var got interface{}
	var err error
	for {
		got, err = h.SyncRead(ctx, autoSnapShardID, nil)
		if !errors.Is(err, ErrReadIndexNotReady) || ctx.Err() != nil {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("SyncRead after restart: %v", err)
	}
	kv, ok := got.(map[string]string)
	if !ok || len(kv) != proposals {
		t.Fatalf("restarted Host holds %d values, want %d", len(kv), proposals)
	}
	for i := 0; i < proposals; i++ {
		k, v := fmt.Sprintf("key-%04d", i), fmt.Sprintf("value-%04d", i)
		if kv[k] != v {
			t.Fatalf("restarted Host has %s = %q, want %q", k, kv[k], v)
		}
	}
}

// TestAutoSnapshot_DisabledNeverSnapshots checks (d): SnapshotsDisabled takes
// no snapshot on its own, and SyncRequestSnapshot still takes one.
func TestAutoSnapshot_DisabledNeverSnapshots(t *testing.T) {
	const proposals = 100
	s := &autoSnapSM{}
	h := startAutoSnapHost(t, t.TempDir(), t.TempDir(), s, config.SnapshotsDisabled)

	proposeAutoSnap(t, h, 0, proposals)
	time.Sleep(200 * time.Millisecond)
	if saves := s.saveIndices(); len(saves) != 0 {
		t.Fatalf("SnapshotsDisabled shard took %d snapshots %v on its own, want none",
			len(saves), saves)
	}
	ctx, cancel := context.WithDeadline(context.Background(), autoSnapWaitEnd(t))
	defer cancel()
	index, err := h.SyncRequestSnapshot(ctx, autoSnapShardID, SnapshotOption{})
	if err != nil {
		t.Fatalf("SyncRequestSnapshot with SnapshotsDisabled: %v", err)
	}
	if applied := s.lastApplied(); index != applied {
		t.Fatalf("SyncRequestSnapshot index %d, want the applied index %d", index, applied)
	}
	if saves := s.saveIndices(); len(saves) != 1 {
		t.Fatalf("after SyncRequestSnapshot the shard took %d snapshots %v, want 1",
			len(saves), saves)
	}
}

// startAutoSnapHostWithConfig is startAutoSnapHost with a caller-built shard
// config and directories of its own.
func startAutoSnapHostWithConfig(t *testing.T, s *autoSnapSM, cfg config.Config) *Host {
	t.Helper()
	h, err := newDirLockTestHost(t, t.TempDir(), t.TempDir(), 1)
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	closeAutoSnapHostAtEnd(t, h)
	create := func(_, _ uint64) interface{} { return s }
	if err := h.StartShard(map[uint64]string{autoSnapReplicaID: "127.0.0.1:5000"}, false,
		create, cfg); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	waitForLeader(t, h, autoSnapShardID)
	return h
}

// autoSnapLogBytesLimit is the MaxInMemLogSize of the byte-trigger tests: its
// default SnapshotLogBytes is half of it.
const autoSnapLogBytesLimit = 64 * 1024

// autoSnapLogBytesProposals commands of about 512 bytes pass the default
// byte trigger and stay below the limit itself.
const autoSnapLogBytesProposals = 80

// proposeAutoSnapLarge proposes one command of about 512 bytes, so the log
// passes the byte trigger after a few dozen entries.
func proposeAutoSnapLarge(t *testing.T, h *Host, i int) {
	t.Helper()
	proposeAutoSnapCmd(t, h, i, []byte(fmt.Sprintf("key-%04d %s", i, strings.Repeat("v", 512))))
}

// TestAutoSnapshot_DisabledStillSnapshotsByLogBytes pins what the
// SnapshotsDisabled comment says: it turns only the entry-count trigger off.
// With MaxInMemLogSize set, SnapshotLogBytes defaults to half of it and still
// requests a snapshot.
func TestAutoSnapshot_DisabledStillSnapshotsByLogBytes(t *testing.T) {
	s := &autoSnapSM{}
	cfg := autoSnapShardConfig(config.SnapshotsDisabled)
	cfg.MaxInMemLogSize = autoSnapLogBytesLimit
	h := startAutoSnapHostWithConfig(t, s, cfg)

	// The same proposals as the NoLimit test below, so that test's "none" is
	// past the byte trigger.
	for i := 0; i < autoSnapLogBytesProposals; i++ {
		proposeAutoSnapLarge(t, h, i)
	}
	waitAutoSnap(t, "a snapshot requested by SnapshotLogBytes", func() bool {
		return len(s.saveIndices()) > 0
	})
}

// TestAutoSnapshot_DisabledAndLogBytesNoLimitNeverSnapshots pins the
// manual-only setting: SnapshotsDisabled together with SnapshotLogBytes =
// NoLimit takes no snapshot on its own, even past the byte trigger the
// previous test reaches.
func TestAutoSnapshot_DisabledAndLogBytesNoLimitNeverSnapshots(t *testing.T) {
	s := &autoSnapSM{}
	cfg := autoSnapShardConfig(config.SnapshotsDisabled)
	cfg.MaxInMemLogSize = autoSnapLogBytesLimit
	cfg.SnapshotLogBytes = config.NoLimit
	h := startAutoSnapHostWithConfig(t, s, cfg)

	// About 1.3 times the default byte trigger of half the limit, and below
	// the limit itself, where the rate limiter would refuse proposals: no
	// snapshot frees this log.
	for i := 0; i < autoSnapLogBytesProposals; i++ {
		proposeAutoSnapLarge(t, h, i)
	}
	time.Sleep(200 * time.Millisecond)
	if saves := s.saveIndices(); len(saves) != 0 {
		t.Fatalf("SnapshotsDisabled with SnapshotLogBytes = NoLimit took %d snapshots %v "+
			"on its own, want none", len(saves), saves)
	}
}

// TestAutoSnapshot_MemoryLogDBStillWritesSnapshotFiles pins what
// WithMemoryLogDB keeps in memory: only the Raft log and vote. A snapshot
// taken on such a host is still written to disk as snapshot.dat.
func TestAutoSnapshot_MemoryLogDBStillWritesSnapshotFiles(t *testing.T) {
	nodeDir := t.TempDir()
	hc := testHostConfig(t)
	hc.WALDir, hc.NodeHostDir, hc.DeploymentID = t.TempDir(), nodeDir, 1
	h, err := NewHost(hc, WithoutTransport(), WithoutEncryption(), WithMemoryLogDB())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	closeAutoSnapHostAtEnd(t, h)
	s := &autoSnapSM{}
	create := func(_, _ uint64) interface{} { return s }
	if err := h.StartShard(map[uint64]string{autoSnapReplicaID: "127.0.0.1:5000"}, false,
		create, autoSnapShardConfig(20)); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	waitForLeader(t, h, autoSnapShardID)

	proposeAutoSnap(t, h, 0, 40)
	waitAutoSnap(t, "a snapshot.dat under NodeHostDir", func() bool {
		found := false
		_ = filepath.WalkDir(nodeDir, func(_ string, d fs.DirEntry, walkErr error) error {
			if walkErr == nil && !d.IsDir() && d.Name() == "snapshot.dat" {
				found = true
			}
			return nil
		})
		return found
	})
}
