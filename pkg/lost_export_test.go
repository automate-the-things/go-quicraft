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
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/golang/snappy"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/seal"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

const (
	lostTestShard   = uint64(1)
	lostTestReplica = uint64(3)
	lostTestTerm    = uint64(4)
)

var lostTestMembers = map[uint64]string{1: "10.0.0.1:1", 2: "10.0.0.2:1", 3: "10.0.0.3:1"}

// lostTestLog returns the entries [from, to]. Entry 1 founds the shard, every
// other one sets key-<index> with a command that cmd makes.
func lostTestLog(t *testing.T, from, to uint64, cmd func(key string) string) []logdb.Entry {
	t.Helper()
	var entries []logdb.Entry
	for i := from; i <= to; i++ {
		e := proto.Entry{Index: i, Term: lostTestTerm, Cmd: []byte(cmd(lostTestKey(i)))}
		if i == 1 {
			m := proto.Membership{Addresses: lostTestMembers}
			e.Type, e.Cmd = proto.EntryInitialMembership, make([]byte, m.Size())
			if _, err := m.MarshalTo(e.Cmd); err != nil {
				t.Fatalf("marshal the founding membership: %v", err)
			}
		}
		raft.CompressEntry(&e)
		entries = append(entries, logdb.Entry{Index: e.Index, Term: e.Term, Type: e.Type, Cmd: e.Cmd})
	}
	return entries
}

func lostTestKey(index uint64) string { return fmt.Sprintf("key-%d", index) }

// lostTestValue is long enough that its entry is stored compressed.
var lostTestValue = strings.Repeat("v", 200)

func spaceCmd(key string) string  { return key + " " + lostTestValue }
func equalsCmd(key string) string { return key + "=" + lostTestValue }

// lostTestState is the state after the entries (0, to].
func lostTestState(to uint64) map[string]string {
	state := map[string]string{}
	for i := uint64(2); i <= to; i++ {
		state[lostTestKey(i)] = lostTestValue
	}
	return state
}

// lostTestSnapshot writes the snapshot file of the state at index and returns
// its record.
func lostTestSnapshot(t *testing.T, index uint64) logdb.Snapshot {
	t.Helper()
	state, err := json.Marshal(lostTestState(index))
	if err != nil {
		t.Fatal(err)
	}
	data := snapshotEnvelope(state)
	dir := t.TempDir()
	writeRecordedSnapshot(t, dir, data)
	return logdb.Snapshot{
		Index: index, Term: lostTestTerm, Filepath: dir, FileSize: uint64(len(data)),
		Membership: logdb.Membership{Addresses: lostTestMembers},
	}
}

// writeLostStore fills a store with write and closes it.
func writeLostStore(t *testing.T, write func(db *waldb.DB) error, opts ...waldb.Option) string {
	t.Helper()
	dir := t.TempDir()
	changeLostStore(t, dir, write, opts...)
	return dir
}

func changeLostStore(t *testing.T, dir string, write func(db *waldb.DB) error, opts ...waldb.Option) {
	t.Helper()
	db, err := waldb.Open(dir, opts...)
	if err != nil {
		t.Fatalf("waldb.Open: %v", err)
	}
	err = errors.Join(write(db), db.Close())
	if err != nil {
		t.Fatalf("write the store: %v", err)
	}
}

// saveLost saves what is set for the lost replica.
func saveLost(db *waldb.DB, snap logdb.Snapshot, entries []logdb.Entry, commit uint64) error {
	if snap.Index != 0 {
		if err := db.SaveSnapshot(lostTestShard, lostTestReplica, snap); err != nil {
			return err
		}
	}
	if len(entries) != 0 {
		if err := db.SaveEntries(lostTestShard, lostTestReplica, entries); err != nil {
			return err
		}
	}
	if commit == 0 {
		return nil
	}
	return db.SaveNodeState(lostTestShard, lostTestReplica, logdb.State{Term: lostTestTerm, Commit: commit})
}

// commitAboveLogStore is a store of the log [1, 9] with commit index 12.
func commitAboveLogStore(t *testing.T, cmd func(string) string) string {
	t.Helper()
	return writeLostStore(t, func(db *waldb.DB) error {
		return saveLost(db, logdb.Snapshot{}, lostTestLog(t, 1, 9, cmd), 12)
	})
}

// lostTestConfig is a complete configuration for a run with an artifact.
func lostTestConfig(t *testing.T, walDir string) LostExportConfig {
	t.Helper()
	return LostExportConfig{
		WALDir: walDir, ShardID: lostTestShard, ReplicaID: lostTestReplica, DeploymentID: 7,
		Artifact:           filepath.Join(t.TempDir(), "lost.snap"),
		CreateStateMachine: func(uint64, uint64) interface{} { return &autoSnapSM{} },
		WorkDir:            filepath.Join(t.TempDir(), "work"),
		AdmittedBy:         "j.doe",
		Reason:             "all three disks failed",
	}
}

func mustExportLost(t *testing.T, cfg LostExportConfig) DataLossAdmission {
	t.Helper()
	rec, err := ExportLostReplica(context.Background(), cfg)
	if err != nil {
		t.Fatalf("ExportLostReplica: %v", err)
	}
	return rec
}

// readLostPayload checks the artifact's trailer and returns its header and
// its payload: the session table, then the state.
func readLostPayload(t *testing.T, path string) (snapshotArtifactHeader, []byte) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open the artifact: %v", err)
	}
	defer f.Close()
	hdr, raw, err := readSnapshotArtifactHeader(f)
	if err != nil {
		t.Fatalf("read the artifact header: %v", err)
	}
	payload, err := io.ReadAll(newArtifactPayloadReader(raw, f))
	if err != nil {
		t.Fatalf("read the artifact payload: %v", err)
	}
	return hdr, payload
}

// readLostArtifact returns the header of an artifact without sessions and the
// state in it.
func readLostArtifact(t *testing.T, path string) (snapshotArtifactHeader, map[string]string) {
	t.Helper()
	hdr, payload := readLostPayload(t, path)
	user, ok := bytes.CutPrefix(payload, snapshotEnvelope(nil))
	if !ok {
		t.Fatalf("the payload does not start with an empty session table: % x", payload[:4])
	}
	state := map[string]string{}
	if err := json.Unmarshal(user, &state); err != nil {
		t.Fatalf("decode the state: %v", err)
	}
	return hdr, state
}

func requireLostArtifact(t *testing.T, path string, index uint64) snapshotArtifactHeader {
	t.Helper()
	hdr, state := readLostArtifact(t, path)
	if hdr.Index != index || hdr.Term != lostTestTerm {
		t.Fatalf("the artifact is at index %d term %d, want %d and %d", hdr.Index, hdr.Term, index, lostTestTerm)
	}
	if want := lostTestState(index); !maps.Equal(state, want) {
		t.Fatalf("the artifact holds %d keys, want the %d up to index %d", len(state), len(want), index)
	}
	return hdr
}

// readTree returns the content of every file under dir.
func readTree(t *testing.T, dir string) map[string]string {
	t.Helper()
	files := map[string]string{}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(p)
		files[p] = string(data)
		return err
	})
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	return files
}

func damageAt(t *testing.T, path string, off int64) {
	t.Helper()
	flipSnapshotByte(t, path, off)
}

// The export holds the snapshot and every entry below the damage, also those
// above the saved commit index, and no entry above the damage. A repair does
// not change it.
func TestLostExport_SnapshotAndLogUpToTheProvenEnd(t *testing.T) {
	snap := lostTestSnapshot(t, 5)
	log := lostTestLog(t, 6, 12, spaceCmd)
	add := proto.ConfigChange{Type: proto.AddNonVoting, ReplicaID: 4, Address: "10.0.0.4:1"}
	log[2] = logdb.Entry{Index: 8, Term: lostTestTerm, Type: proto.EntryConfigChange, Cmd: make([]byte, add.Size())}
	if _, err := add.MarshalTo(log[2].Cmd); err != nil {
		t.Fatal(err)
	}
	var segment string
	var mark int64
	dir := t.TempDir()
	changeLostStore(t, dir, func(db *waldb.DB) error {
		if err := saveLost(db, snap, log[:4], 7); err != nil { // up to index 9
			return err
		}
		segment, mark = repairCompactedMark(t, dir)
		return errors.Join(saveLost(db, logdb.Snapshot{}, log[4:5], 0),
			saveLost(db, logdb.Snapshot{}, log[5:], 0))
	})
	damageAt(t, segment, mark+8)
	before := readTree(t, dir)

	check := func(cause DataLossCause) DataLossAdmission {
		t.Helper()
		cfg := lostTestConfig(t, dir)
		rec := mustExportLost(t, cfg)
		hdr, state := readLostArtifact(t, cfg.Artifact)
		want := lostTestState(9)
		delete(want, lostTestKey(8)) // the membership change
		if hdr.Index != 9 || hdr.Term != lostTestTerm || !maps.Equal(state, want) {
			t.Fatalf("the artifact is at index %d term %d with %d keys, want 9, %d and %d keys",
				hdr.Index, hdr.Term, len(state), lostTestTerm, len(want))
		}
		if !maps.Equal(hdr.Membership.Addresses, lostTestMembers) ||
			!maps.Equal(hdr.Membership.Observers, map[uint64]string{4: "10.0.0.4:1"}) {
			t.Fatalf("the artifact's membership is %+v", hdr.Membership)
		}
		if rec.Cause != cause || rec.Index != 9 || rec.Term != lostTestTerm ||
			rec.SnapshotIndex != 5 || rec.CommitIndex != 7 {
			t.Fatalf("record %+v", rec)
		}
		return rec
	}
	rec := check(DataLossAcknowledgedEntries)
	if rec.Damage == nil || rec.Damage.Reason == "" {
		t.Fatalf("the record places the damage at %+v", rec.Damage)
	}
	if !maps.Equal(readTree(t, dir), before) {
		t.Fatal("the export changed the store")
	}
	if left := readTree(t, snap.Filepath); len(left) != 2 {
		t.Fatalf("the snapshot directory holds %d files, want its 2", len(left))
	}

	_, openErr := waldb.Open(dir)
	var corrupt *waldb.SegmentCorruptionError
	if !errors.As(openErr, &corrupt) {
		t.Fatalf("waldb.Open = %v, want a *SegmentCorruptionError", openErr)
	}
	if d := rec.Damage; d.WALShard != corrupt.ShardIndex || d.SegmentID != corrupt.SegmentID ||
		d.Offset != corrupt.CleanEnd {
		t.Fatalf("the record places the damage at %+v, Open at %+v", d, corrupt)
	}
	if _, err := waldb.Repair(dir, waldb.RepairTarget{
		ShardIndex: rec.Damage.WALShard, SegmentID: rec.Damage.SegmentID, TruncateAt: rec.Damage.Offset,
	}); err != nil {
		t.Fatalf("Repair: %v", err)
	}
	changeLostStore(t, dir, func(db *waldb.DB) error {
		return db.SaveLogHold(lostTestShard, lostTestReplica,
			logdb.LogHold{Index: 13, Term: lostTestTerm, Cause: logdb.LogHoldCauseRepair})
	})
	if rec := check(DataLossRepair); rec.Damage != nil {
		t.Fatalf("the repaired store reports damage %+v", rec.Damage)
	}
}

func TestLostExport_LogAloneAndSnapshotAlone(t *testing.T) {
	t.Run("log", func(t *testing.T) {
		cfg := lostTestConfig(t, commitAboveLogStore(t, spaceCmd))
		rec := mustExportLost(t, cfg)
		if rec.Cause != DataLossCommitAboveLog || rec.Index != 9 || rec.SnapshotIndex != 0 || rec.CommitIndex != 12 {
			t.Fatalf("record %+v", rec)
		}
		hdr := requireLostArtifact(t, cfg.Artifact, 9)
		if !maps.Equal(hdr.Membership.Addresses, lostTestMembers) {
			t.Fatalf("the artifact's membership is %+v", hdr.Membership)
		}
	})
	t.Run("snapshot", func(t *testing.T) {
		snap := lostTestSnapshot(t, 5)
		cfg := lostTestConfig(t, writeLostStore(t, func(db *waldb.DB) error {
			return saveLost(db, snap, nil, 6)
		}))
		rec := mustExportLost(t, cfg)
		if rec.Cause != DataLossCommitAboveLog || rec.Index != 5 || rec.SnapshotIndex != 5 {
			t.Fatalf("record %+v", rec)
		}
		requireLostArtifact(t, cfg.Artifact, 5)
	})
	t.Run("compressed snapshot", func(t *testing.T) {
		snap := lostTestSnapshot(t, 5)
		plain, err := os.ReadFile(filepath.Join(snap.Filepath, "snapshot.dat"))
		if err != nil {
			t.Fatal(err)
		}
		var packed bytes.Buffer
		w := snappy.NewBufferedWriter(&packed)
		if _, err := w.Write(plain); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		writeRecordedSnapshot(t, snap.Filepath, packed.Bytes())
		snap.Compression, snap.FileSize = config.Snappy, uint64(packed.Len())
		cfg := lostTestConfig(t, writeLostStore(t, func(db *waldb.DB) error {
			return saveLost(db, snap, lostTestLog(t, 6, 9, spaceCmd), 12)
		}))
		mustExportLost(t, cfg)
		requireLostArtifact(t, cfg.Artifact, 9)
	})
}

// A hold names the cause even when the commit index shows no loss, and also
// when the log is damaged: it was recorded before the damage was found.
func TestLostExport_CauseOfTheHold(t *testing.T) {
	for cause, want := range map[uint64]DataLossCause{
		logdb.LogHoldCauseCommitAboveLog:   DataLossCommitAboveLog,
		logdb.LogHoldCauseLostAcknowledged: DataLossAcknowledgedEntries,
		logdb.LogHoldCauseRepair:           DataLossRepair,
		logdb.LogHoldCauseEmptyDirectory:   DataLossEmptyDirectory,
	} {
		t.Run(string(want), func(t *testing.T) {
			cfg := lostTestConfig(t, writeLostStore(t, func(db *waldb.DB) error {
				return errors.Join(saveLost(db, logdb.Snapshot{}, lostTestLog(t, 1, 9, spaceCmd), 9),
					db.SaveLogHold(lostTestShard, lostTestReplica,
						logdb.LogHold{Index: 20, Term: lostTestTerm, Cause: cause}))
			}))
			cfg.Artifact = ""
			if rec := mustExportLost(t, cfg); rec.Cause != want || rec.Index != 9 || rec.Damage != nil {
				t.Fatalf("record %+v, want the cause %q at index 9 and no damage", rec, want)
			}
		})
	}
	t.Run("with damage", func(t *testing.T) {
		log := lostTestLog(t, 1, 9, spaceCmd)
		var segment string
		var mark int64
		dir := t.TempDir()
		changeLostStore(t, dir, func(db *waldb.DB) error {
			if err := errors.Join(saveLost(db, logdb.Snapshot{}, log[:6], 6),
				db.SaveLogHold(lostTestShard, lostTestReplica, logdb.LogHold{
					Index: 20, Term: lostTestTerm, Cause: logdb.LogHoldCauseEmptyDirectory})); err != nil {
				return err
			}
			segment, mark = repairCompactedMark(t, dir)
			return errors.Join(saveLost(db, logdb.Snapshot{}, log[6:7], 0),
				saveLost(db, logdb.Snapshot{}, log[7:], 0))
		})
		damageAt(t, segment, mark+8)
		cfg := lostTestConfig(t, dir)
		cfg.Artifact = ""
		rec := mustExportLost(t, cfg)
		if rec.Cause != DataLossEmptyDirectory || rec.Index != 6 || rec.Damage == nil || rec.Damage.Reason == "" {
			t.Fatalf("record %+v (damage %+v), want the hold's cause and the damage above index 6", rec, rec.Damage)
		}
	})
}

// The store and the snapshot decrypt with their own barriers, and no plaintext
// file is left in the working directory.
func TestLostExport_Encrypted(t *testing.T) {
	snap := lostTestSnapshot(t, 5)
	wal, shard := createTestBarrier(t), createTestBarrier(t)
	path := filepath.Join(snap.Filepath, "snapshot.dat")
	plain, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var sealed bytes.Buffer
	epoch, _, err := encryptSnapshotFrames(shard, lostTestShard, lostTestReplica, snap.Index,
		bytes.NewReader(plain), &sealed)
	if err != nil {
		t.Fatalf("encrypt the snapshot: %v", err)
	}
	writeRecordedSnapshot(t, snap.Filepath, sealed.Bytes())
	snap.Epoch, snap.FileSize = epoch, uint64(sealed.Len())

	cfg := lostTestConfig(t, writeLostStore(t, func(db *waldb.DB) error {
		return saveLost(db, snap, lostTestLog(t, 6, 9, spaceCmd), 12)
	}, waldb.WithBarrier(wal)))
	cfg.Barrier, cfg.SnapshotBarrier = wal, shard
	mustExportLost(t, cfg)
	requireLostArtifact(t, cfg.Artifact, 9)
	if left := readTree(t, cfg.WorkDir); len(left) != 0 {
		t.Fatalf("the working directory holds %d files", len(left))
	}

	// The wrong key shows when the snapshot is decrypted.
	cfg = lostTestConfig(t, cfg.WALDir)
	cfg.Barrier = wal
	_, err = ExportLostReplica(context.Background(), cfg)
	var refused *LostExportError
	if !errors.As(err, &refused) || refused.Refusal != LostExportBarrier {
		t.Fatalf("the wrong barrier for the snapshot: %v, want the barrier refusal", err)
	}
	requireNoLostArtifact(t, cfg)

	cfg.WorkDir = filepath.Join(t.TempDir(), "work")
	cfg.SnapshotBarrier = shard
	if err := shard.Seal(); err != nil {
		t.Fatal(err)
	}
	requireLostRefusal(t, cfg, LostExportBarrier, ErrSnapshotEncryptedBarrierUnavailable)
}

// lostDiskSM records the directory Open gets.
type lostDiskSM struct {
	*openIndexDiskSM
	dir string
}

func (m *lostDiskSM) Open(ctx context.Context, dir string, stopper <-chan struct{}) (uint64, error) {
	m.dir = dir
	return m.openIndexDiskSM.Open(ctx, dir, stopper)
}

func TestLostExport_OnDiskStateMachine(t *testing.T) {
	snap := lostTestSnapshot(t, 5)
	dir := writeLostStore(t, func(db *waldb.DB) error {
		return saveLost(db, snap, lostTestLog(t, 6, 9, equalsCmd), 12)
	})
	cfg := lostTestConfig(t, dir)
	machine := &lostDiskSM{openIndexDiskSM: newOpenIndexDiskSM(0, nil)}
	cfg.CreateStateMachine = func(uint64, uint64) interface{} { return machine }
	mustExportLost(t, cfg)
	requireLostArtifact(t, cfg.Artifact, 9)
	if machine.dir != cfg.WorkDir {
		t.Fatalf("the state machine opened %q, want the working directory %q", machine.dir, cfg.WorkDir)
	}

	// A state machine that ignores the directory has the lost replica's own
	// data open.
	cfg = lostTestConfig(t, dir)
	cfg.CreateStateMachine = func(uint64, uint64) interface{} { return newOpenIndexDiskSM(7, nil) }
	if _, err := ExportLostReplica(context.Background(), cfg); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("existing data: %v, want ErrInvalidConfig", err)
	}
	requireNoLostArtifact(t, cfg)
}

func requireNoLostArtifact(t *testing.T, cfg LostExportConfig) {
	t.Helper()
	if left := readTree(t, filepath.Dir(cfg.Artifact)); len(left) != 0 {
		t.Fatalf("the failed export left %v", slices.Collect(maps.Keys(left)))
	}
}

// requireLostRefusal checks that cfg is refused, and refused again in a run
// for the facts only, unless what is missing is the admission.
func requireLostRefusal(t *testing.T, cfg LostExportConfig, want LostExportRefusal, wantErr error) {
	t.Helper()
	facts := cfg
	facts.Artifact = ""
	for _, c := range []LostExportConfig{cfg, facts} {
		rec, err := ExportLostReplica(context.Background(), c)
		if c.Artifact == "" && want == LostExportNotAdmitted {
			if err != nil {
				t.Fatalf("a run without an artifact needs no admission: %v", err)
			}
			continue
		}
		var refused *LostExportError
		if !errors.As(err, &refused) {
			t.Fatalf("ExportLostReplica = %v, want a *LostExportError", err)
		}
		if refused.Refusal != want || refused.ShardID != c.ShardID || refused.ReplicaID != c.ReplicaID {
			t.Fatalf("refused with %+v, want refusal %d (%s)", refused, want, want)
		}
		if wantErr != nil && !errors.Is(err, wantErr) {
			t.Fatalf("refused with %v, want an error matching %v", err, wantErr)
		}
		if !strings.Contains(err.Error(), want.String()) {
			t.Fatalf("the error %q does not say %q", err, want)
		}
		if rec != (DataLossAdmission{}) {
			t.Fatalf("the refused run returned the record %+v", rec)
		}
	}
	requireNoLostArtifact(t, cfg)
}

// Every row of the refusal table.
func TestLostExport_Refusals(t *testing.T) {
	log := func(from, to uint64) []logdb.Entry { return lostTestLog(t, from, to, spaceCmd) }
	store := func(snap logdb.Snapshot, entries []logdb.Entry, commit uint64) func(*testing.T, *LostExportConfig) {
		return func(t *testing.T, cfg *LostExportConfig) {
			cfg.WALDir = writeLostStore(t, func(db *waldb.DB) error { return saveLost(db, snap, entries, commit) })
		}
	}
	oldTerm := log(6, 9)
	for i := range oldTerm {
		oldTerm[i].Term = lostTestTerm - 1
	}
	encrypted := func(t *testing.T, cfg *LostExportConfig) *seal.Barrier {
		barrier := createTestBarrier(t)
		cfg.WALDir = writeLostStore(t, func(db *waldb.DB) error {
			return saveLost(db, logdb.Snapshot{}, log(1, 9), 12)
		}, waldb.WithBarrier(barrier))
		return barrier
	}
	for _, tc := range []struct {
		name    string
		setup   func(t *testing.T, cfg *LostExportConfig)
		want    LostExportRefusal
		wantErr error
	}{
		{name: "a host has the directory open", want: LostExportDirInUse, wantErr: ErrDirLocked,
			setup: func(t *testing.T, cfg *LostExportConfig) {
				cfg.WALDir = t.TempDir()
				h, err := newDirLockTestHost(t, cfg.WALDir, t.TempDir(), 1)
				if err != nil {
					t.Fatalf("NewHost: %v", err)
				}
				t.Cleanup(func() { mustCloseHost(t, h) })
			}},
		{name: "no loss", want: LostExportNoLoss, setup: store(logdb.Snapshot{}, log(1, 9), 9)},
		{name: "the hold of a new replica is no loss", want: LostExportNoLoss,
			setup: func(t *testing.T, cfg *LostExportConfig) {
				cfg.WALDir = writeLostStore(t, func(db *waldb.DB) error {
					return errors.Join(saveLost(db, logdb.Snapshot{}, log(1, 9), 9),
						db.SaveLogHold(lostTestShard, lostTestReplica,
							logdb.LogHold{Index: 20, Term: lostTestTerm, Cause: logdb.LogHoldCauseNewReplica}))
				})
			}},
		{name: "nothing of the replica", want: LostExportNothingStored,
			setup: func(t *testing.T, cfg *LostExportConfig) {
				store(logdb.Snapshot{}, log(1, 9), 12)(t, cfg)
				cfg.ReplicaID = 2
			}},
		{name: "only a hold", want: LostExportNothingStored,
			setup: func(t *testing.T, cfg *LostExportConfig) {
				cfg.WALDir = writeLostStore(t, func(db *waldb.DB) error {
					return db.SaveLogHold(lostTestShard, lostTestReplica,
						logdb.LogHold{Index: 20, Term: 1, Cause: logdb.LogHoldCauseEmptyDirectory})
				})
			}},
		{name: "gap above the snapshot", want: LostExportGap, setup: store(lostTestSnapshot(t, 5), log(7, 9), 12)},
		{name: "log without its start", want: LostExportGap, setup: store(logdb.Snapshot{}, log(3, 9), 12)},
		{name: "log older than the snapshot", want: LostExportGap, setup: store(lostTestSnapshot(t, 5), oldTerm, 12)},
		{name: "snapshot hash", want: LostExportSnapshotDamaged, wantErr: ErrSnapshotCorrupt,
			setup: func(t *testing.T, cfg *LostExportConfig) {
				snap := lostTestSnapshot(t, 5)
				damageAt(t, filepath.Join(snap.Filepath, "snapshot.dat"), 20)
				store(snap, log(6, 9), 12)(t, cfg)
			}},
		{name: "snapshot size", want: LostExportSnapshotDamaged, wantErr: ErrSnapshotSizeMismatch,
			setup: func(t *testing.T, cfg *LostExportConfig) {
				snap := lostTestSnapshot(t, 5)
				snap.FileSize++
				store(snap, log(6, 9), 12)(t, cfg)
			}},
		{name: "snapshot missing", want: LostExportSnapshotDamaged,
			setup: func(t *testing.T, cfg *LostExportConfig) {
				snap := lostTestSnapshot(t, 5)
				if err := os.Remove(filepath.Join(snap.Filepath, "snapshot.dat")); err != nil {
					t.Fatal(err)
				}
				store(snap, log(6, 9), 12)(t, cfg)
			}},
		{name: "sealed barrier", want: LostExportBarrier,
			setup: func(t *testing.T, cfg *LostExportConfig) {
				barrier := encrypted(t, cfg)
				if err := barrier.Seal(); err != nil {
					t.Fatal(err)
				}
				cfg.Barrier = barrier
			}},
		{name: "missing barrier", want: LostExportBarrier,
			setup: func(t *testing.T, cfg *LostExportConfig) { encrypted(t, cfg) }},
		{name: "barrier with another key", want: LostExportBarrier,
			setup: func(t *testing.T, cfg *LostExportConfig) {
				encrypted(t, cfg)
				cfg.Barrier = createTestBarrier(t)
			}},
		{name: "witness", want: LostExportWitness,
			setup: func(t *testing.T, cfg *LostExportConfig) {
				store(logdb.Snapshot{Index: 5, Term: lostTestTerm, Membership: logdb.Membership{
					Addresses: map[uint64]string{1: "10.0.0.1:1", 2: "10.0.0.2:1"},
					Witnesses: map[uint64]string{lostTestReplica: "10.0.0.3:1"},
				}}, nil, 12)(t, cfg)
			}},
		{name: "witness entries", want: LostExportWitness, setup: store(logdb.Snapshot{},
			append(log(1, 1), logdb.Entry{Index: 2, Term: lostTestTerm, Type: proto.EntryMetadata}), 12)},
		{name: "retired", want: LostExportRetired,
			setup: func(t *testing.T, cfg *LostExportConfig) {
				cfg.WALDir = writeLostStore(t, func(db *waldb.DB) error {
					return errors.Join(saveLost(db, logdb.Snapshot{}, log(1, 9), 12),
						db.RemoveNodeData(lostTestShard, lostTestReplica))
				})
			}},
		{name: "no name", want: LostExportNotAdmitted,
			setup: func(t *testing.T, cfg *LostExportConfig) {
				store(logdb.Snapshot{}, log(1, 9), 12)(t, cfg)
				cfg.AdmittedBy = " "
			}},
		{name: "no reason", want: LostExportNotAdmitted,
			setup: func(t *testing.T, cfg *LostExportConfig) {
				store(logdb.Snapshot{}, log(1, 9), 12)(t, cfg)
				cfg.Reason = ""
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := lostTestConfig(t, "")
			tc.setup(t, &cfg)
			requireLostRefusal(t, cfg, tc.want, tc.wantErr)
		})
	}
}

// What is not a refusal of the replica is still refused before anything of
// the caller's or of the store is touched.
func TestLostExport_RefusesAWrongConfiguration(t *testing.T) {
	dir := commitAboveLogStore(t, spaceCmd)
	for _, tc := range []struct {
		name string
		set  func(cfg *LostExportConfig)
		want error
	}{
		{"no factory", func(c *LostExportConfig) { c.CreateStateMachine = nil }, ErrInvalidConfig},
		{"no working directory", func(c *LostExportConfig) { c.WorkDir = "" }, ErrInvalidConfig},
		{"working directory with content", func(c *LostExportConfig) { c.WorkDir = filepath.Dir(dir) }, ErrInvalidConfig},
		{"working directory in the store", func(c *LostExportConfig) { c.WorkDir = filepath.Join(dir, "w") }, ErrInvalidConfig},
		{"artifact in the store", func(c *LostExportConfig) { c.Artifact = filepath.Join(dir, "a") }, ErrInvalidConfig},
		{"artifact exists", func(c *LostExportConfig) { c.Artifact = filepath.Join(dir, "..", "exists") }, fs.ErrExist},
		{"no state machine", func(c *LostExportConfig) {
			c.CreateStateMachine = func(uint64, uint64) interface{} { return 1 }
		}, ErrInvalidSMType},
		{"no store", func(c *LostExportConfig) { c.WALDir = c.WorkDir }, waldb.ErrNotWALDirectory},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := lostTestConfig(t, dir)
			own := filepath.Dir(cfg.Artifact)
			exists := filepath.Join(dir, "..", "exists")
			if err := os.WriteFile(exists, []byte("mine"), 0o600); err != nil {
				t.Fatal(err)
			}
			before := readTree(t, filepath.Dir(dir))
			tc.set(&cfg)
			if tc.name == "no store" {
				cfg.WALDir, cfg.WorkDir = t.TempDir(), filepath.Join(own, "w")
			}
			if _, err := ExportLostReplica(context.Background(), cfg); !errors.Is(err, tc.want) {
				t.Fatalf("ExportLostReplica = %v, want %v", err, tc.want)
			}
			if !maps.Equal(readTree(t, filepath.Dir(dir)), before) || len(readTree(t, own)) != 0 {
				t.Fatal("the refused run changed a file")
			}
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ExportLostReplica(ctx, lostTestConfig(t, dir)); !errors.Is(err, ErrCanceled) {
		t.Fatalf("cancelled: %v, want ErrCanceled", err)
	}
}

// failingLostSM fails its first Update.
type failingLostSM struct{ autoSnapSM }

var errLostUpdate = errors.New("update failed")

func (*failingLostSM) Update(context.Context, []sm.Entry, []sm.Result) error { return errLostUpdate }

func TestLostExport_FailedBuildLeavesNoArtifact(t *testing.T) {
	cfg := lostTestConfig(t, commitAboveLogStore(t, spaceCmd))
	cfg.CreateStateMachine = func(uint64, uint64) interface{} { return &failingLostSM{} }
	if _, err := ExportLostReplica(context.Background(), cfg); !errors.Is(err, errLostUpdate) {
		t.Fatalf("ExportLostReplica = %v, want the state machine's error", err)
	}
	requireNoLostArtifact(t, cfg)
}

// endingLostSM ends the export's context in its first Update.
type endingLostSM struct {
	autoSnapSM
	end     context.CancelFunc
	updates int
}

func (m *endingLostSM) Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error {
	m.updates++
	m.end()
	return m.autoSnapSM.Update(ctx, entries, results)
}

// lostEndedContext reports err once its context has ended, so a deadline
// passes at a known point of the build.
type lostEndedContext struct {
	context.Context
	err error
}

func (c lostEndedContext) Err() error {
	if c.Context.Err() == nil {
		return nil
	}
	return c.err
}

func TestLostExport_ContextEndsDuringTheBuild(t *testing.T) {
	const entries = 2 * lostExportApplyPart
	dir := writeLostStore(t, func(db *waldb.DB) error {
		return saveLost(db, logdb.Snapshot{}, lostTestLog(t, 1, entries, spaceCmd), entries+1)
	})
	for _, tc := range []struct {
		name      string
		err, want error
	}{
		{"cancelled", context.Canceled, ErrCanceled},
		{"deadline", context.DeadlineExceeded, ErrTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cfg := lostTestConfig(t, dir)
			machine := &endingLostSM{end: cancel}
			cfg.CreateStateMachine = func(uint64, uint64) interface{} { return machine }
			rec, err := ExportLostReplica(lostEndedContext{ctx, tc.err}, cfg)
			if !errors.Is(err, tc.want) || rec != (DataLossAdmission{}) {
				t.Fatalf("ExportLostReplica = %+v, %v, want no record and %v", rec, err, tc.want)
			}
			if machine.updates != 1 {
				t.Fatalf("%d updates, want none after the context ended in the first", machine.updates)
			}
			requireNoLostArtifact(t, cfg)
		})
	}
}

// lostFSEvent is a write, a sync or a directory sync of an export.
type lostFSEvent struct{ op, name string }

// lostExportFS records what an export does to the files in dir, and fails the
// event with the number failAt, counted from 1.
type lostExportFS struct {
	osSnapshotFS
	dir    string
	events []lostFSEvent
	failAt int
	// onEvent runs before each event.
	onEvent func(n int)
	// keep is the path of a file that cannot be removed.
	keep string
}

var (
	errLostFS     = errors.New("injected failure")
	errLostRemove = errors.New("injected failure to remove")
)

func (l *lostExportFS) Remove(name string) error {
	if name == l.keep {
		return errLostRemove
	}
	return l.osSnapshotFS.Remove(name)
}

func (l *lostExportFS) event(op, path string) error {
	name := "."
	if path != l.dir {
		name = filepath.Base(path)
	}
	l.events = append(l.events, lostFSEvent{op, name})
	if l.onEvent != nil {
		l.onEvent(len(l.events))
	}
	if len(l.events) == l.failAt {
		return errLostFS
	}
	return nil
}

func (l *lostExportFS) wrap(f snapshotFile, err error) (snapshotFile, error) {
	if err != nil || (f.Name() != l.dir && filepath.Dir(f.Name()) != l.dir) {
		return f, err
	}
	return &lostExportFile{snapshotFile: f, fsys: l}, nil
}

func (l *lostExportFS) OpenFile(name string, flag int, perm fs.FileMode) (snapshotFile, error) {
	return l.wrap(l.osSnapshotFS.OpenFile(name, flag, perm))
}

func (l *lostExportFS) Open(name string) (snapshotFile, error) {
	return l.wrap(l.osSnapshotFS.Open(name))
}

type lostExportFile struct {
	snapshotFile
	fsys *lostExportFS
}

func (f *lostExportFile) Write(p []byte) (int, error) {
	if err := f.fsys.event("write", f.Name()); err != nil {
		return 0, err
	}
	return f.snapshotFile.Write(p)
}

func (f *lostExportFile) Sync() error {
	if err := f.fsys.event("sync", f.Name()); err != nil {
		return err
	}
	return f.snapshotFile.Sync()
}

// No usable artifact exists without its record: the record and its name are
// durable before the trailer is written, and a failure at any step leaves
// neither file.
func TestLostExport_RecordIsDurableBeforeTheTrailer(t *testing.T) {
	dir := commitAboveLogStore(t, spaceCmd)
	cfg := lostTestConfig(t, dir)
	artifact := filepath.Base(cfg.Artifact)
	want := []lostFSEvent{
		{"write", artifact}, {"sync", artifact},
		{"write", DataLossAdmissionFile}, {"sync", DataLossAdmissionFile}, {"sync", "."},
		{"write", artifact}, {"sync", artifact}, {"sync", "."},
	}
	const trailerWrite = 6
	fsys := &lostExportFS{dir: filepath.Dir(cfg.Artifact)}
	fsys.onEvent = func(n int) {
		if n != trailerWrite {
			return
		}
		if rec := readLostRecord(t, cfg); rec.AdmittedBy != cfg.AdmittedBy {
			t.Errorf("before the trailer the record is %+v", rec)
		}
		f, err := os.Open(cfg.Artifact)
		if err != nil {
			t.Errorf("open the artifact: %v", err)
			return
		}
		defer f.Close()
		_, raw, err := readSnapshotArtifactHeader(f)
		if err != nil {
			t.Errorf("read the artifact header: %v", err)
			return
		}
		if _, err := io.Copy(io.Discard, newArtifactPayloadReader(raw, f)); err == nil {
			t.Error("the artifact is complete before its trailer is written")
		}
	}
	if _, err := exportLostReplica(context.Background(), cfg, fsys); err != nil {
		t.Fatalf("export: %v", err)
	}
	if !slices.Equal(fsys.events, want) {
		t.Fatalf("the export did\n%v, want\n%v", fsys.events, want)
	}
	requireLostArtifact(t, cfg.Artifact, 9)

	for i := range want {
		cfg := lostTestConfig(t, dir)
		fsys := &lostExportFS{dir: filepath.Dir(cfg.Artifact), failAt: i + 1}
		rec, err := exportLostReplica(context.Background(), cfg, fsys)
		if !errors.Is(err, errLostFS) || rec != (DataLossAdmission{}) {
			t.Fatalf("failure at %v: record %+v, error %v", want[i], rec, err)
		}
		requireNoLostArtifact(t, cfg)
	}

	// An artifact that is complete and cannot be removed keeps its record.
	cfg = lostTestConfig(t, dir)
	fsys = &lostExportFS{dir: filepath.Dir(cfg.Artifact), failAt: len(want), keep: cfg.Artifact}
	_, err := exportLostReplica(context.Background(), cfg, fsys)
	if !errors.Is(err, errLostFS) || !errors.Is(err, errLostRemove) {
		t.Fatalf("export = %v, want the failed sync and the failed removal", err)
	}
	requireLostArtifact(t, cfg.Artifact, 9)
	data, err := os.ReadFile(cfg.Artifact)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	if rec := readLostRecord(t, cfg); rec.AdmittedBy != cfg.AdmittedBy ||
		rec.ArtifactSHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("the artifact that is left has the record %+v", rec)
	}
}

func readLostRecord(t *testing.T, cfg LostExportConfig) DataLossAdmission {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(filepath.Dir(cfg.Artifact), DataLossAdmissionFile))
	if err != nil {
		t.Errorf("read the record: %v", err)
	}
	var rec DataLossAdmission
	if err := json.Unmarshal(data, &rec); err != nil {
		t.Errorf("decode the record %q: %v", data, err)
	}
	return rec
}

// The file, the returned record and the log say the same: who, why, which
// replica, what is in the export and which file it is.
func TestLostExport_RecordNamesWhoAndWhy(t *testing.T) {
	cfg := lostTestConfig(t, commitAboveLogStore(t, spaceCmd))
	records := make(chan slog.Record, 16)
	cfg.Logger = slog.New(recordingLogHandler{records: records})
	rec := mustExportLost(t, cfg)

	data, err := os.ReadFile(cfg.Artifact)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	want := DataLossAdmission{
		AdmittedBy: cfg.AdmittedBy, Reason: cfg.Reason, Time: rec.Time,
		DeploymentID: 7, ShardID: lostTestShard, ReplicaID: lostTestReplica,
		Cause: DataLossCommitAboveLog, Index: 9, Term: lostTestTerm, CommitIndex: 12,
		ArtifactSHA256: hex.EncodeToString(sum[:]),
	}
	if !reflect.DeepEqual(rec, want) {
		t.Fatalf("returned %+v, want %+v", rec, want)
	}
	if got := readLostRecord(t, cfg); !reflect.DeepEqual(got, want) {
		t.Fatalf("the file holds %+v, want %+v", got, want)
	}
	if len(records) != 1 {
		t.Fatalf("%d log records, want 1", len(records))
	}
	logged := <-records
	attrs := map[string]string{}
	logged.Attrs(func(a slog.Attr) bool { attrs[a.Key] = a.Value.String(); return true })
	if logged.Level != slog.LevelError || attrs["admitted_by"] != want.AdmittedBy ||
		attrs["reason"] != want.Reason || attrs["artifact_sha256"] != want.ArtifactSHA256 {
		t.Fatalf("logged at %v with %v", logged.Level, attrs)
	}

	// The record of one export is never replaced by another's.
	cfg.Artifact += "-2"
	cfg.WorkDir = filepath.Join(t.TempDir(), "work")
	if _, err := ExportLostReplica(context.Background(), cfg); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("a second export beside the record: %v, want fs.ErrExist", err)
	}
	if got := readLostRecord(t, cfg); !reflect.DeepEqual(got, want) {
		t.Fatalf("the second export changed the record to %+v", got)
	}
	if _, err := os.Stat(cfg.Artifact); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the second artifact: %v, want none", err)
	}
}

// An operator compares several lost stores by the facts alone.
func TestLostExport_FactsWithoutAnArtifact(t *testing.T) {
	dir := commitAboveLogStore(t, spaceCmd)
	before := readTree(t, dir)
	rec := mustExportLost(t, LostExportConfig{
		WALDir: dir, ShardID: lostTestShard, ReplicaID: lostTestReplica, DeploymentID: 7,
	})
	if age := time.Since(rec.Time); age < 0 || age > time.Minute || rec.Time.Location() != time.UTC {
		t.Fatalf("the record's time is %v", rec.Time)
	}
	rec.Time = time.Time{}
	want := DataLossAdmission{
		DeploymentID: 7, ShardID: lostTestShard, ReplicaID: lostTestReplica,
		Cause: DataLossCommitAboveLog, Index: 9, Term: lostTestTerm, CommitIndex: 12,
	}
	if !reflect.DeepEqual(rec, want) {
		t.Fatalf("facts %+v, want %+v", rec, want)
	}
	if !maps.Equal(readTree(t, dir), before) {
		t.Fatal("the run changed the store")
	}
}

// importLost imports the artifact of cfg on a new host, under a new replica ID
// as the only member, and starts the shard.
func importLost(ctx context.Context, t *testing.T, cfg LostExportConfig) *Host {
	t.Helper()
	newReplica := cfg.ReplicaID + 10
	alone := map[uint64]string{newReplica: "127.0.0.1:5000"}
	h, err := newDirLockTestHost(t, t.TempDir(), t.TempDir(), 1)
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { mustCloseHost(t, h) })
	start := func() {
		t.Helper()
		create := func(uint64, uint64) interface{} { return &autoSnapSM{} }
		if err := h.StartShard(alone, false, create, testShardConfig(cfg.ShardID, newReplica)); err != nil {
			t.Fatalf("StartShard: %v", err)
		}
		waitForLeader(t, h, cfg.ShardID)
	}
	start()
	if err := h.StopShard(cfg.ShardID); err != nil {
		t.Fatalf("StopShard: %v", err)
	}
	f, err := os.Open(cfg.Artifact)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := h.ImportSnapshot(ctx, cfg.ShardID, f, WithImportMembership(alone)); err != nil {
		t.Fatalf("ImportSnapshot: %v", err)
	}
	start()
	return h
}

// A client that repeats a proposal after the import gets the first answer: the
// export carries the shard's sessions and what each of them has done.
func TestLostExport_KeepsClientSessions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	const client, owner = uint64(42), uint64(77)
	log := append(lostTestLog(t, 1, 1, spaceCmd),
		logdb.Entry{Index: 2, Term: lostTestTerm, ClientID: client, OwnerID: owner, SeriesID: SeriesIDForRegister},
		logdb.Entry{Index: 3, Term: lostTestTerm, ClientID: client, SeriesID: 1, Cmd: []byte("a first")},
		logdb.Entry{Index: 4, Term: lostTestTerm, ClientID: client, SeriesID: 2, RespondedTo: 1, Cmd: []byte("b first")})
	cfg := lostTestConfig(t, writeLostStore(t, func(db *waldb.DB) error {
		return saveLost(db, logdb.Snapshot{}, log, 5)
	}))
	mustExportLost(t, cfg)

	// One session: client, owner, registered at 2, answered up to 1; one
	// response: series 2, value 4, no data; last active at 4.
	table := binary.LittleEndian.AppendUint32(nil, 1)
	for _, v := range []uint64{client, owner, 2, 1} {
		table = binary.LittleEndian.AppendUint64(table, v)
	}
	table = binary.LittleEndian.AppendUint32(table, 1)
	table = binary.LittleEndian.AppendUint64(table, 2)
	table = binary.LittleEndian.AppendUint64(table, 4)
	table = binary.LittleEndian.AppendUint32(table, 0)
	table = binary.LittleEndian.AppendUint64(table, 4)
	if _, payload := readLostPayload(t, cfg.Artifact); !bytes.HasPrefix(payload, table) {
		t.Fatalf("the payload starts with\n% x, want the session table\n% x",
			payload[:min(len(payload), len(table))], table)
	}

	h := importLost(ctx, t, cfg)
	session := NewSessionWithOwner(cfg.ShardID, client, owner)
	session.PrepareForPropose()
	session.ProposalCompleted() // series 1
	// The command differs only to show in the state if it were applied: the
	// series is what makes this the proposal at index 4.
	result, err := h.SyncProposeWithSession(ctx, session, []byte("b again"))
	if err != nil {
		t.Fatalf("repeat the proposal: %v", err)
	}
	if result.Value != 4 {
		t.Fatalf("the repeated proposal got the value %d, want the first answer 4", result.Value)
	}
	got, err := h.SyncRead(ctx, cfg.ShardID, nil)
	if err != nil {
		t.Fatalf("SyncRead: %v", err)
	}
	if want := map[string]string{"a": "first", "b": "first"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the restored shard holds %v, want %v", got, want)
	}
}

// The whole way back: a host's only replica is lost, its store is exported,
// and another host serves the data under a new replica ID and takes writes.
func TestLostExport_ImportsUnderANewReplicaID(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	walDir := t.TempDir()
	old := startAutoSnapHost(t, walDir, t.TempDir(), &autoSnapSM{}, 0)
	proposeAutoSnap(ctx, t, old, 0, 10)
	if _, err := old.SyncRequestSnapshot(ctx, autoSnapShardID, SnapshotOption{}); err != nil {
		t.Fatalf("SyncRequestSnapshot: %v", err)
	}
	proposeAutoSnap(ctx, t, old, 10, 20)
	mustCloseHost(t, old)
	changeLostStore(t, walDir, func(db *waldb.DB) error {
		return db.SaveLogHold(autoSnapShardID, autoSnapReplicaID,
			logdb.LogHold{Index: 1000, Term: 1, Cause: logdb.LogHoldCauseLostAcknowledged})
	})

	cfg := lostTestConfig(t, walDir)
	cfg.ShardID, cfg.ReplicaID = autoSnapShardID, autoSnapReplicaID
	rec := mustExportLost(t, cfg)
	if rec.SnapshotIndex == 0 || rec.Index <= rec.SnapshotIndex {
		t.Fatalf("record %+v: the export needs a snapshot and entries above it", rec)
	}

	h := importLost(ctx, t, cfg)
	proposeAutoSnap(ctx, t, h, 20, 21)
	got, err := h.SyncRead(ctx, autoSnapShardID, nil)
	if err != nil {
		t.Fatalf("SyncRead: %v", err)
	}
	want := map[string]string{}
	for i := range 21 {
		want[fmt.Sprintf("key-%04d", i)] = fmt.Sprintf("value-%04d", i)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the restored shard holds %v, want the 20 exported keys and the new one", got)
	}
}
