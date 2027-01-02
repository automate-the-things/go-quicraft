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
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/rsm"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// lostExportApplyPart is how many log entries are decompressed and applied at
// a time, so a compressed log is never held in memory in full.
const lostExportApplyPart = 64

// DataLossAdmissionFile is the name of the file beside the artifact that holds
// the DataLossAdmission as JSON.
const DataLossAdmissionFile = "data-loss-admission.json"

// LostExportConfig names the lost replica ExportLostReplica reads, where it
// builds the state and who admits the loss.
type LostExportConfig struct {
	// WALDir is the waldb directory of the stopped host (HostConfig.WALDir).
	WALDir string
	// ShardID is the shard of the lost replica.
	ShardID uint64
	// ReplicaID is the lost replica.
	ReplicaID uint64
	// DeploymentID is the host's HostConfig.DeploymentID. It is only copied
	// into the record: the store does not hold it.
	DeploymentID uint64

	// Barrier decrypts the store, nil for a store without encryption at rest.
	Barrier Barrier
	// SnapshotBarrier decrypts the replica's snapshot when the host had a
	// barrier of its own for the shard (WithShardBarriers). Nil means Barrier.
	SnapshotBarrier Barrier

	// Artifact is the file the export is written to. It must not exist, and
	// its directory must exist, lie outside WALDir and hold no
	// DataLossAdmissionFile, so each export has a directory of its own. Empty
	// means a run that writes nothing and returns the facts only; the fields
	// below are then not used.
	Artifact string
	// CreateStateMachine is the factory the application passes to StartShard.
	CreateStateMachine sm.CreateFunc
	// WorkDir is the directory the state is built in; an on-disk state
	// machine gets it as the directory to open. It is created when missing
	// and must otherwise be empty. The call leaves its content behind, which
	// is application data in plaintext: remove it afterwards.
	WorkDir string
	// AdmittedBy is the person who admits the loss. It is required with
	// Artifact. go-quicraft cannot check the name: pass the person the
	// application has authenticated.
	AdmittedBy string
	// Reason is why the loss is admitted. It is required with Artifact.
	Reason string

	// Logger gets the record at ERROR once the export is complete. Nil means
	// slog.Default().
	Logger *slog.Logger
}

// DataLossCause says how a lost replica's store shows its loss.
type DataLossCause string

// The causes a DataLossAdmission can carry.
const (
	// DataLossCommitAboveLog: the saved commit index is above the log.
	DataLossCommitAboveLog DataLossCause = "commit above the log"
	// DataLossAcknowledgedEntries: the replica lost entries it had
	// acknowledged, or its log holds damage that Open refuses.
	DataLossAcknowledgedEntries DataLossCause = "lost acknowledged entries"
	// DataLossRepair: the store was cut by a repair.
	DataLossRepair DataLossCause = "repair"
	// DataLossEmptyDirectory: the replica came back on an empty directory.
	DataLossEmptyDirectory DataLossCause = "empty directory"
)

// DataLossDamage is where the readable part of a lost replica's log ends.
type DataLossDamage struct {
	// WALShard is the index of the WAL shard directory.
	WALShard int `json:"wal_shard"`
	// SegmentID is the damaged segment.
	SegmentID uint64 `json:"segment_id"`
	// Offset is the byte offset the undamaged part of the segment ends at.
	Offset int64 `json:"offset"`
	// Reason is why recovery refuses the segment, empty for a last write that
	// a crash interrupted, which recovery cuts off by itself.
	Reason string `json:"reason,omitempty"`
}

// DataLossAdmission records what ExportLostReplica took from a lost replica
// and who admitted that the rest is lost.
type DataLossAdmission struct {
	// AdmittedBy is the caller's, empty in a run without an artifact.
	AdmittedBy string `json:"admitted_by,omitempty"`
	// Reason is the caller's, empty in a run without an artifact.
	Reason string `json:"reason,omitempty"`
	// Time is when the store was read, in UTC.
	Time time.Time `json:"time"`

	// DeploymentID is the deployment the caller named.
	DeploymentID uint64 `json:"deployment_id"`
	// ShardID is the shard of the lost replica.
	ShardID uint64 `json:"shard_id"`
	// ReplicaID is the lost replica.
	ReplicaID uint64 `json:"replica_id"`

	// Cause is how the store shows the loss.
	Cause DataLossCause `json:"cause"`
	// Index is the index of the last entry the store can prove. Of several
	// lost stores, the one with the highest Term, and among equal terms the
	// highest Index, holds the most.
	Index uint64 `json:"index"`
	// Term is the term of that entry.
	Term uint64 `json:"term"`
	// SnapshotIndex is the index of the replica's snapshot, 0 without one.
	SnapshotIndex uint64 `json:"snapshot_index"`
	// CommitIndex is the last saved commit index the store can still read.
	// Above Index, the entries between the two were committed and are not in
	// the export. Below Index, the entries between may never have been
	// committed. With Damage it can be lower than the one that was saved, or
	// 0: it then does not show that nothing committed was lost.
	CommitIndex uint64 `json:"commit_index"`
	// Damage is where the log's damage begins, nil when the log reads to its
	// end. It is also set for a last write that a crash interrupted; its
	// Reason is then empty, and that alone is no loss.
	Damage *DataLossDamage `json:"damage,omitempty"`

	// ArtifactSHA256 is the hash of the complete artifact file in hex, empty
	// in a run without an artifact.
	ArtifactSHA256 string `json:"artifact_sha256,omitempty"`
}

// ExportLostReplica reads the store of a stopped, lost replica and writes what
// it can still prove as an artifact that Host.ImportSnapshot takes. It is the
// last way back for a shard that has no healthy voter left. It needs no Host
// and starts no replica.
//
// The export goes from the replica's snapshot, entry by entry, to the last
// entry that is readable and has no missing index before it. That is where
// waldb.Repair would cut, so the export needs no repair. Run it before one: a
// repaired store may no longer show its loss, and is then refused. The
// replica's store and snapshot are only read. Entries above the saved commit
// index are included, because a leader elected with this log would commit them.
//
// The result can therefore lack writes the shard had acknowledged, which were
// behind the damage or only on other replicas, and it can hold a write that
// was never acknowledged. The caller admits both with AdmittedBy and Reason.
// The returned DataLossAdmission records the admission. It is also logged at
// ERROR and written to DataLossAdmissionFile beside the artifact, and that file
// is durable before the artifact is complete. Put the record in the
// application's own audit log too. A crash during the call can leave both files
// behind; ImportSnapshot refuses an artifact that is not complete. Remove both
// and run again.
//
// A run with an empty Artifact writes nothing and returns the facts of the
// record. With several lost stores, run it on each, then export the one with
// the highest Term and, among equal terms, the highest Index.
//
// Import the artifact with WithImportMembership, under a new replica ID as the
// only member, on exactly one host that holds no data for the shard. Nothing
// may return under an old replica ID. Keep every lost store until the restored
// data has been checked.
//
// A replica that must not be exported is refused with a *LostExportError and
// no artifact. Keep the host stopped until the call returns. A cancelled ctx
// ends the call with ErrCanceled or ErrTimeout.
func ExportLostReplica(ctx context.Context, cfg LostExportConfig) (DataLossAdmission, error) {
	return exportLostReplica(ctx, cfg, osSnapshotFS{})
}

func exportLostReplica(ctx context.Context, cfg LostExportConfig, fsys snapshotFS) (DataLossAdmission, error) {
	if err := ctx.Err(); err != nil {
		return DataLossAdmission{}, mapContextError(err)
	}
	if cfg.SnapshotBarrier == nil {
		cfg.SnapshotBarrier = cfg.Barrier
	}
	if cfg.Artifact != "" {
		if err := checkLostExportConfig(cfg); err != nil {
			return DataLossAdmission{}, err
		}
	}

	src, err := readLostReplica(cfg)
	if err != nil {
		return DataLossAdmission{}, err
	}
	rec := src.admission(cfg)
	if cfg.Artifact == "" {
		return rec, nil
	}

	rec.AdmittedBy, rec.Reason = cfg.AdmittedBy, cfg.Reason
	if err := writeLostExport(ctx, cfg, fsys, src, &rec); err != nil {
		return DataLossAdmission{}, mapContextError(err)
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	damage := slog.Group("damage")
	if d := rec.Damage; d != nil {
		damage = slog.Group("damage",
			"wal_shard", d.WALShard, "segment_id", d.SegmentID, "offset", d.Offset, "reason", d.Reason)
	}
	logger.Error("quicraft: DATA LOSS ADMITTED; a lost replica was exported and "+
		"every write not in the export is given up",
		"admitted_by", rec.AdmittedBy,
		"reason", rec.Reason,
		"time", rec.Time,
		"deployment_id", rec.DeploymentID,
		"shard_id", rec.ShardID,
		"replica_id", rec.ReplicaID,
		"cause", string(rec.Cause),
		"index", rec.Index,
		"term", rec.Term,
		"snapshot_index", rec.SnapshotIndex,
		"commit_index", rec.CommitIndex,
		damage,
		"artifact", cfg.Artifact,
		"artifact_sha256", rec.ArtifactSHA256,
	)
	return rec, nil
}

// checkLostExportConfig checks what only a run with an artifact needs.
func checkLostExportConfig(cfg LostExportConfig) error {
	if strings.TrimSpace(cfg.AdmittedBy) == "" || strings.TrimSpace(cfg.Reason) == "" {
		return &LostExportError{
			ShardID: cfg.ShardID, ReplicaID: cfg.ReplicaID, Refusal: LostExportNotAdmitted,
		}
	}
	if cfg.CreateStateMachine == nil {
		return fmt.Errorf("%w: LostExportConfig.CreateStateMachine is nil", ErrInvalidConfig)
	}
	if cfg.WorkDir == "" {
		return fmt.Errorf("%w: LostExportConfig.WorkDir is empty", ErrInvalidConfig)
	}
	walDir, err := filepath.Abs(cfg.WALDir)
	if err != nil {
		return fmt.Errorf("quicraft: resolve %s: %w", cfg.WALDir, err)
	}
	for _, path := range []string{cfg.WorkDir, cfg.Artifact} {
		abs, err := filepath.Abs(path)
		if err != nil {
			return fmt.Errorf("quicraft: resolve %s: %w", path, err)
		}
		if rel, err := filepath.Rel(walDir, abs); err == nil && filepath.IsLocal(rel) {
			return fmt.Errorf("%w: %s is inside the lost replica's store %s",
				ErrInvalidConfig, path, cfg.WALDir)
		}
	}
	return nil
}

// lostReplica is a lost replica's store, checked and ready to build from.
type lostReplica struct {
	waldb.ClosedReplica
	cause       DataLossCause
	index, term uint64 // of the last entry the store proves
	membership  proto.Membership
}

// readLostReplica reads the store and applies every refusal of
// LostExportError that depends on it.
func readLostReplica(cfg LostExportConfig) (lostReplica, error) {
	refuse := func(r LostExportRefusal, err error) (lostReplica, error) {
		return lostReplica{}, &LostExportError{
			ShardID: cfg.ShardID, ReplicaID: cfg.ReplicaID, Refusal: r, Err: err,
		}
	}

	var opts []waldb.Option
	if cfg.Barrier != nil {
		opts = append(opts, waldb.WithBarrier(cfg.Barrier))
	}
	closed, err := waldb.ReadClosedReplica(cfg.WALDir, cfg.ShardID, cfg.ReplicaID, opts...)
	var decryptErr *waldb.WALDecryptError
	switch {
	case errors.Is(err, ErrDirLocked):
		return refuse(LostExportDirInUse, err)
	case errors.Is(err, waldb.ErrBarrierContextUnresolved), errors.As(err, &decryptErr),
		cfg.Barrier == nil && errors.Is(err, waldb.ErrUnknownPayloadType):
		return refuse(LostExportBarrier, err)
	case err != nil:
		return lostReplica{}, fmt.Errorf("quicraft: shard %d replica %d: read the lost replica's store: %w",
			cfg.ShardID, cfg.ReplicaID, err)
	}

	src := lostReplica{ClosedReplica: closed}
	if src.Retired {
		return refuse(LostExportRetired, nil)
	}
	snap := src.Snapshot
	if !src.HasSnapshot && len(src.Entries) == 0 && src.FirstAboveGap == 0 {
		return refuse(LostExportNothingStored, nil)
	}
	src.index, src.term = snap.Index, snap.Term
	if n := len(src.Entries); n > 0 {
		src.index, src.term = src.Entries[n-1].Index, src.Entries[n-1].Term
	}
	if src.membership, err = lostMembership(src.ClosedReplica); err != nil {
		return lostReplica{}, fmt.Errorf("quicraft: shard %d replica %d: read the membership: %w",
			cfg.ShardID, cfg.ReplicaID, err)
	}
	if lostWitness(src, cfg.ReplicaID) {
		return refuse(LostExportWitness, nil)
	}
	if err := lostGap(src.ClosedReplica); err != nil {
		return refuse(LostExportGap, err)
	}
	if src.HasSnapshot {
		dataPath := filepath.Join(snap.Filepath, "snapshot.dat")
		err := engine.VerifySnapshotArtifact(snap.Filepath, dataPath)
		if err == nil {
			err = engine.VerifySnapshotFileSize(dataPath, snap.FileSize)
		}
		switch {
		case errors.Is(err, ErrSnapshotCorrupt), errors.Is(err, ErrSnapshotSizeMismatch),
			errors.Is(err, fs.ErrNotExist):
			return refuse(LostExportSnapshotDamaged, err)
		case err != nil:
			return lostReplica{}, fmt.Errorf("quicraft: shard %d replica %d: check snapshot %s: %w",
				cfg.ShardID, cfg.ReplicaID, dataPath, err)
		}
		if snap.Epoch > 0 && (cfg.SnapshotBarrier == nil || cfg.SnapshotBarrier.IsSealed()) {
			return refuse(LostExportBarrier, ErrSnapshotEncryptedBarrierUnavailable)
		}
	}
	if src.cause = lostCause(src); src.cause == "" {
		return refuse(LostExportNoLoss, nil)
	}
	return src, nil
}

// admission returns the facts of the record, without the caller's part.
func (l lostReplica) admission(cfg LostExportConfig) DataLossAdmission {
	rec := DataLossAdmission{
		Time:          time.Now().UTC(),
		DeploymentID:  cfg.DeploymentID,
		ShardID:       cfg.ShardID,
		ReplicaID:     cfg.ReplicaID,
		Cause:         l.cause,
		Index:         l.index,
		Term:          l.term,
		SnapshotIndex: l.Snapshot.Index,
		CommitIndex:   l.State.Commit,
	}
	if d := l.Damage; d != nil {
		rec.Damage = &DataLossDamage{WALShard: d.ShardIndex, SegmentID: d.SegmentID, Offset: d.CleanEnd}
		if d.Refusal != nil {
			rec.Damage.Reason = d.Refusal.Error()
		}
	}
	return rec
}

// lostCause returns how the store shows a loss, empty when it shows none. The
// hold of a new replica is no loss: that replica was only catching up.
func lostCause(l lostReplica) DataLossCause {
	if l.HasHold {
		switch l.Hold.Cause {
		case logdb.LogHoldCauseCommitAboveLog:
			return DataLossCommitAboveLog
		case logdb.LogHoldCauseLostAcknowledged:
			return DataLossAcknowledgedEntries
		case logdb.LogHoldCauseRepair:
			return DataLossRepair
		case logdb.LogHoldCauseEmptyDirectory:
			return DataLossEmptyDirectory
		}
	}
	if l.Damage != nil && l.Damage.Refusal != nil {
		return DataLossAcknowledgedEntries
	}
	if l.State.Commit > l.index {
		return DataLossCommitAboveLog
	}
	return ""
}

// lostWitness reports whether the replica is a witness, whose log has no
// commands. The entries say so too: the store may have lost the change that
// made the replica one.
func lostWitness(l lostReplica, replicaID uint64) bool {
	if _, ok := l.membership.Witnesses[replicaID]; ok {
		return true
	}
	for i := range l.Entries {
		if l.Entries[i].Type&proto.EntryTypeMask == proto.EntryMetadata {
			return true
		}
	}
	return false
}

// lostGap says why the log does not continue the snapshot, or does not start
// at the shard's first entry when there is no snapshot. A gap further up is no
// reason: the export ends below it.
func lostGap(c waldb.ClosedReplica) error {
	first := c.FirstAboveGap
	if len(c.Entries) > 0 {
		first = c.Entries[0].Index
	}
	want := c.Snapshot.Index + 1
	if first != 0 && first != want {
		return fmt.Errorf("the log starts at index %d instead of %d", first, want)
	}
	if len(c.Entries) > 0 && c.Entries[0].Term < c.Snapshot.Term {
		return fmt.Errorf("the entry at index %d has term %d, below the snapshot's term %d",
			first, c.Entries[0].Term, c.Snapshot.Term)
	}
	return nil
}

// lostMembership returns the membership at the last entry: the snapshot's, or
// that of the shard's founding entry, with every change after it.
func lostMembership(c waldb.ClosedReplica) (proto.Membership, error) {
	var changes []proto.Entry
	if c.HasSnapshot {
		m := logdbMembershipToProto(c.Snapshot.Membership)
		cmd := make([]byte, m.Size())
		if _, err := m.MarshalTo(cmd); err != nil {
			return proto.Membership{}, err
		}
		changes = append(changes, proto.Entry{
			Index: raft.BootstrapMembershipIndex, Type: proto.EntryInitialMembership, Cmd: cmd,
		})
	}
	for i := range c.Entries {
		switch c.Entries[i].Type & proto.EntryTypeMask {
		case proto.EntryInitialMembership, proto.EntryConfigChange:
			changes = append(changes, lostEntry(c.Entries[i]))
		}
	}
	if err := raft.DecompressEntries(changes, int(proto.MaxEntrySize)); err != nil {
		return proto.Membership{}, err
	}
	return raft.ReconstructMembership(changes)
}

func lostEntry(e logdb.Entry) proto.Entry {
	return proto.Entry{
		Term:        e.Term,
		Index:       e.Index,
		Type:        e.Type,
		Key:         e.Key,
		ClientID:    e.ClientID,
		SeriesID:    e.SeriesID,
		RespondedTo: e.RespondedTo,
		OwnerID:     e.OwnerID,
		Cmd:         e.Cmd,
	}
}

// writeLostExport builds the state and writes the artifact. It completes rec
// with the artifact's hash. When it fails, it removes the files it created.
func writeLostExport(ctx context.Context, cfg LostExportConfig, fsys snapshotFS,
	src lostReplica, rec *DataLossAdmission) (err error) {
	// Found here, a record of another export costs no build of the state.
	recordPath := filepath.Join(filepath.Dir(cfg.Artifact), DataLossAdmissionFile)
	if _, err := fsys.Stat(recordPath); err == nil {
		return fmt.Errorf("quicraft: %s belongs to another export: %w", recordPath, fs.ErrExist)
	}
	if err := prepareLostWorkDir(fsys, cfg.WorkDir); err != nil {
		return err
	}
	header, err := marshalSnapshotArtifactHeader(snapshotArtifactHeader{
		Index:       src.index,
		Term:        src.term,
		Compression: config.NoCompression,
		Membership:  src.membership,
	})
	if err != nil {
		return err
	}

	f, err := fsys.OpenFile(cfg.Artifact, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("quicraft: create the artifact: %w", err)
	}
	open, recorded := true, false
	defer func() {
		if open {
			err = errors.Join(err, f.Close())
		}
		if err == nil {
			return
		}
		// The record goes last: an artifact that cannot be removed keeps it.
		removeErr := fsys.Remove(cfg.Artifact)
		if removeErr == nil && recorded {
			removeErr = fsys.Remove(recordPath)
		}
		err = errors.Join(err, removeErr)
	}()

	digest := sha256.New()
	out := bufio.NewWriterSize(io.MultiWriter(f, digest), 1<<20)
	if _, err := out.Write(header); err != nil {
		return fmt.Errorf("quicraft: write the artifact: %w", err)
	}
	pw := newArtifactPayloadWriter(&ctxWriter{ctx: ctx, w: out}, header)
	if err := saveLostState(ctx, cfg, fsys, src, pw); err != nil {
		return err
	}
	if err := out.Flush(); err != nil {
		return fmt.Errorf("quicraft: write the artifact: %w", err)
	}

	// ImportSnapshot refuses an artifact without its trailer, so the trailer
	// is what makes the export usable. It is written last, after the record
	// is durable: no usable export exists without its admission.
	trailer := pw.trailer()
	digest.Write(trailer)
	rec.ArtifactSHA256 = hex.EncodeToString(digest.Sum(nil))
	if err := f.Sync(); err != nil {
		return fmt.Errorf("quicraft: sync the artifact: %w", err)
	}
	if err := writeDataLossAdmission(fsys, recordPath, *rec); err != nil {
		return fmt.Errorf("quicraft: write the record of the admission: %w", err)
	}
	recorded = true
	if _, err := f.Write(trailer); err != nil {
		return fmt.Errorf("quicraft: write the artifact: %w", err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("quicraft: sync the artifact: %w", err)
	}
	open = false
	if err := f.Close(); err != nil {
		return fmt.Errorf("quicraft: close the artifact: %w", err)
	}
	return syncDir(fsys, filepath.Dir(cfg.Artifact))
}

// writeDataLossAdmission writes rec to a new file at path. The file and its
// name are durable when it returns without an error, and it leaves no file
// when it returns one.
func writeDataLossAdmission(fsys snapshotFS, path string, rec DataLossAdmission) error {
	data, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	f, err := fsys.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(append(data, '\n'))
	if err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err == nil {
		err = syncDir(fsys, filepath.Dir(path))
	}
	if err != nil {
		return errors.Join(err, fsys.Remove(path))
	}
	return nil
}

// prepareLostWorkDir creates the working directory. One with content is
// refused: a state machine that opened the data in it would mix it with the
// export, and that data could be the lost replica's own.
func prepareLostWorkDir(fsys snapshotFS, dir string) error {
	if err := fsys.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("quicraft: create the working directory: %w", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("quicraft: read the working directory: %w", err)
	}
	if len(entries) > 0 {
		return fmt.Errorf("%w: LostExportConfig.WorkDir %s is not empty", ErrInvalidConfig, dir)
	}
	return nil
}

// saveLostState builds the state in the working directory, from the snapshot
// and then the log, and saves it to w in the form a snapshot has.
func saveLostState(ctx context.Context, cfg LostExportConfig, fsys snapshotFS,
	src lostReplica, w io.Writer) (err error) {
	// The shard's session limits are in its membership. A store that has none
	// there gets the defaults: no other replica is left to differ from.
	policy := src.membership.SessionPolicy()
	if !policy.IsSet() {
		var defaults config.Config
		defaults.SetDefaults()
		policy = configSessionPolicy(defaults)
	}
	machine, err := rsm.NewStateMachine(cfg.ShardID, cfg.ReplicaID, cfg.CreateStateMachine,
		cfg.WorkDir, policy, nil, false)
	if errors.Is(err, rsm.ErrInvalidSMType) {
		return ErrInvalidSMType
	}
	if err != nil {
		return fmt.Errorf("quicraft: create the state machine: %w", err)
	}
	defer func() {
		if closeErr := machine.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("quicraft: close the state machine: %w", closeErr))
		}
	}()

	applied, err := machine.Open(ctx.Done())
	if err != nil {
		return fmt.Errorf("quicraft: open the state machine: %w", err)
	}
	if applied != 0 {
		return fmt.Errorf("%w: the state machine opened existing data at index %d; "+
			"it must keep its data in the directory Open gets", ErrInvalidConfig, applied)
	}
	if src.HasSnapshot {
		if err := recoverLostSnapshot(ctx, cfg, fsys, src.Snapshot, machine); err != nil {
			return fmt.Errorf("quicraft: restore the snapshot at index %d: %w", src.Snapshot.Index, err)
		}
	}
	if err := applyLostEntries(ctx, machine, src.Entries); err != nil {
		return err
	}
	if err := machine.SaveSnapshot(ctx, w, ctx.Done()); err != nil {
		return fmt.Errorf("quicraft: save the state: %w", err)
	}
	return nil
}

// recoverLostSnapshot restores the replica's snapshot the way StartShard does.
// readLostReplica has checked the file and the barrier.
func recoverLostSnapshot(ctx context.Context, cfg LostExportConfig, fsys snapshotFS,
	snap logdb.Snapshot, machine *rsm.StateMachine) (err error) {
	dataPath := filepath.Join(snap.Filepath, "snapshot.dat")
	var f snapshotFile
	if snap.Epoch > 0 {
		f, err = decryptSnapshotToAnonymousScratch(fsys, cfg.WorkDir, dataPath,
			cfg.ShardID, cfg.ReplicaID, snap.Index, snap.Epoch, cfg.SnapshotBarrier)
		// The file has its recorded hash, so a frame that does not decrypt
		// was sealed with another key.
		var frameErr *engine.SnapshotEncryptError
		if errors.As(err, &frameErr) && frameErr.Op == "decrypt" {
			return &LostExportError{
				ShardID: cfg.ShardID, ReplicaID: cfg.ReplicaID, Refusal: LostExportBarrier, Err: err,
			}
		}
	} else {
		f, err = fsys.Open(dataPath)
	}
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()

	r, err := engine.DecompressingSnapshotReader(f, snap.Compression)
	if err != nil {
		return err
	}
	if err := machine.RecoverFromSnapshot(ctx, r, ctx.Done()); err != nil {
		return err
	}
	machine.SetLastApplied(snap.Index)
	return nil
}

func applyLostEntries(ctx context.Context, machine *rsm.StateMachine, entries []logdb.Entry) error {
	part := make([]proto.Entry, 0, lostExportApplyPart)
	results := make([]sm.Result, lostExportApplyPart)
	for len(entries) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := min(len(entries), lostExportApplyPart)
		part = part[:0]
		for _, e := range entries[:n] {
			part = append(part, lostEntry(e))
		}
		entries = entries[n:]
		last := part[n-1].Index
		if err := raft.DecompressEntries(part, int(proto.MaxEntrySize)); err != nil {
			return fmt.Errorf("quicraft: decompress the entries up to index %d: %w", last, err)
		}
		if err := machine.Apply(part, results[:n]); err != nil {
			return fmt.Errorf("quicraft: apply the entries up to index %d: %w", last, err)
		}
	}
	return nil
}
