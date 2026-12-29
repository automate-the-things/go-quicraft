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

package waldb

import (
	"encoding/binary"
	"fmt"
	"log/slog"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// Relocation encoding layout (payloadTypeRelocate):
// [ShardID:8][ReplicaID:8][SnapshotIndex:8][Flags:1]
// [DataDirLen:4][DataDir:N][SnapshotPathLen:4][SnapshotPath:N]
//
// SnapshotIndex is the index of the snapshot record whose Filepath the
// relocation replaces, 0 when the node had no snapshot record. Replay applies
// the record only to that snapshot, so a record can never move the path of a
// snapshot it was not written for. Flags bit 0 (relocateFlagBootstrap) is set
// when the node had a bootstrap record when the relocation was written: replay
// then requires that record (or a later one) and otherwise marks the
// relocation unresolved. Every other flag bit is zero. Both strings are always
// present, possibly zero-length: DataDir "" is a stated value, as in a
// bootstrap record.
const relocateRecordBaseSize = 8 + 8 + 8 + 1 + 4 + 4 // 33 bytes

// relocateFlagBootstrap is the relocation record's flag bit stating that the
// node had a bootstrap record whose DataDir the relocation replaces.
const relocateFlagBootstrap byte = 1

// maxRelocatePathLen bounds each of the two paths a relocation record may
// declare, so a corrupt length cannot drive a huge allocation. It is the
// bootstrap record's DataDir bound.
const maxRelocatePathLen = maxBootstrapDataDirLen

// RelocateError is returned by RelocateNode when it refuses a relocation. It
// names the node and wraps the reason, which errors.Is matches
// (logdb.ErrNoBootstrap, logdb.ErrRelocateSnapshotPath, ErrMembershipTooLarge).
// A closed or poisoned database and a retired replica are refused with their
// own errors, not wrapped in it. Open returns it, inside a DBOpenError, for
// ErrRelocateRecordUnresolved.
type RelocateError struct {
	// ShardID is the shard of the replica whose relocation failed.
	ShardID uint64
	// ReplicaID is the replica whose relocation failed.
	ReplicaID uint64
	// Err is the cause of the failure.
	Err error
}

// Error implements the error interface.
func (e *RelocateError) Error() string {
	return fmt.Sprintf("waldb: relocate shard %d replica %d: %v", e.ShardID, e.ReplicaID, e.Err)
}

// Unwrap returns the reason.
func (e *RelocateError) Unwrap() error {
	return e.Err
}

// RelocateNode records that a stopped node continues under dataDir and reads
// its snapshot from snapshotPath. It writes one relocation record and fsyncs
// it: after a crash, replay sees either the old DataDir and Filepath or the
// new ones. See logdb.LogDB.RelocateNode.
func (db *DB) RelocateNode(shardID, replicaID uint64, dataDir, snapshotPath string) error {
	if err := db.writeGate(); err != nil {
		return err
	}
	if len(dataDir) > maxRelocatePathLen || len(snapshotPath) > maxRelocatePathLen {
		return &RelocateError{ShardID: shardID, ReplicaID: replicaID, Err: ErrMembershipTooLarge}
	}

	shard := db.getShard(shardID)
	key := nodeKey{ShardID: shardID, ReplicaID: replicaID}

	shard.mu.Lock()
	defer shard.mu.Unlock()
	// Metrics are reported once the write is committed or rolled back.
	defer shard.observePendingMetrics()
	if err := db.writeGateLocked(); err != nil {
		return err
	}
	if err := db.refuseRetired(key); err != nil {
		return err
	}

	// Every writer of these maps holds s.mu, which is held here, so they
	// cannot change until the record is written.
	_, hasBoot := shard.bootstraps[key]
	snap, hasSnap := shard.snapshots[key]
	recordedPath := hasSnap && snap.Filepath != ""
	// A node with a snapshot path and no bootstrap record joined before
	// joins were recorded: its snapshot path relocates alone.
	if !hasBoot && !recordedPath {
		return &RelocateError{ShardID: shardID, ReplicaID: replicaID, Err: logdb.ErrNoBootstrap}
	}
	if recordedPath != (snapshotPath != "") {
		return &RelocateError{ShardID: shardID, ReplicaID: replicaID, Err: logdb.ErrRelocateSnapshotPath}
	}
	var snapIndex uint64
	if hasSnap {
		snapIndex = snap.Index
	}

	// Standalone write: roll the segment back on a failure, as saveBootstrap
	// does, so no partial record stays under the next write.
	var cp shardCheckpoint
	if err := captureShardCheckpoint(shard, &cp); err != nil {
		return err
	}
	if err := shard.writeRelocate(key, dataDir, snapshotPath, snapIndex, hasBoot); err != nil {
		return db.rollbackStandalone(shard, &cp, err)
	}
	return nil
}

// writeRelocate encodes and durably writes one relocation record, then
// applies it to the in-memory bootstrap and snapshot records. Like
// writeBootstrap it is a non-batch write: writeRecord fdatasyncs before it
// returns, so the in-memory update describes durable bytes. Caller must hold
// s.mu.
func (s *walShard) writeRelocate(key nodeKey, dataDir, snapshotPath string, snapIndex uint64, hasBoot bool) error {
	if s.batchMode {
		return &WriteBootstrapBatchModeError{}
	}
	totalSize := 1 + relocateRecordBaseSize + len(dataDir) + len(snapshotPath)
	buf := s.getMarshalBuf(totalSize)
	buf[0] = payloadTypeRelocate
	binary.LittleEndian.PutUint64(buf[1:], key.ShardID)
	binary.LittleEndian.PutUint64(buf[9:], key.ReplicaID)
	binary.LittleEndian.PutUint64(buf[17:], snapIndex)
	buf[25] = 0
	if hasBoot {
		buf[25] = relocateFlagBootstrap
	}
	pos := 26
	binary.LittleEndian.PutUint32(buf[pos:], uint32(len(dataDir)))
	pos += 4
	pos += copy(buf[pos:], dataDir)
	binary.LittleEndian.PutUint32(buf[pos:], uint32(len(snapshotPath)))
	pos += 4
	pos += copy(buf[pos:], snapshotPath)

	landing, err := s.writeRecord(buf[:pos])
	if err != nil {
		return err
	}
	// Commit point, as in writeBootstrap: publish both fields, pin the
	// record's segment, raise the commit high-water mark and lower the epoch
	// floor, atomically for readers under dataMu.
	s.dataMu.Lock()
	s.applyRelocateLocked(key, dataDir, snapshotPath)
	s.setRelocateSegment(key, landing.segID, hasBoot, snapIndex != 0, false, false)
	s.advanceCommittedHWM(landing.segID)
	s.applyEpochLocked(&landing)
	s.dataMu.Unlock()
	s.releaseSealPin(&landing)
	return nil
}

// applyRelocateLocked replaces the DataDir of key's bootstrap record and the
// Filepath of its snapshot record, if it has one. Caller holds s.dataMu for
// writing, except on the recover() path.
func (s *walShard) applyRelocateLocked(key nodeKey, dataDir, snapshotPath string) {
	if bs, ok := s.bootstraps[key]; ok {
		bs.DataDir = dataDir
		s.bootstraps[key] = bs
	}
	if snap, ok := s.snapshots[key]; ok {
		snap.Filepath = snapshotPath
		s.snapshots[key] = snap
	}
}

// replayRelocate applies a relocation record to the bootstrap and snapshot
// records replay rebuilt before it. A parse failure is corruption (the chunk
// CRC already passed) and returns ErrTruncatedRelocateRecord, which recovery
// treats as fatal.
//
// The DataDir applies to the node's bootstrap record when there is one, and
// the snapshot path to its snapshot record when that is the one the
// relocation was written for. A half that cannot apply is marked missing:
// that is the state of a removed node whose records garbage collection took
// in part, or of a node whose later bootstrap (or snapshot) record let
// compaction take the one this record changed, and only that later record
// clears the mark. Open refuses a node that still has one at the end of
// replay and is not retired (ErrRelocateRecordUnresolved). The bootstrap
// half is required only when the record's relocateFlagBootstrap says the
// node had a bootstrap record: a node that joined before joins were recorded
// has none, and RelocateNode moves its snapshot path alone.
func (s *walShard) replayRelocate(data []byte, segID uint64) error {
	if len(data) < relocateRecordBaseSize {
		slog.Error("waldb: truncated relocation record during replay",
			"segment_id", segID, "length", len(data), "minimum", relocateRecordBaseSize)
		return ErrTruncatedRelocateRecord
	}
	shardID := binary.LittleEndian.Uint64(data[0:])
	replicaID := binary.LittleEndian.Uint64(data[8:])
	snapIndex := binary.LittleEndian.Uint64(data[16:])
	flags := data[24]
	if flags&^relocateFlagBootstrap != 0 {
		slog.Error("waldb: relocation record has unknown flags during replay",
			"segment_id", segID, "flags", flags)
		return ErrTruncatedRelocateRecord
	}
	hadBoot := flags&relocateFlagBootstrap != 0
	pos := 25
	dataDir, pos, ok := readRelocateString(data, pos)
	if !ok {
		return ErrTruncatedRelocateRecord
	}
	snapshotPath, pos, ok := readRelocateString(data, pos)
	if !ok {
		return ErrTruncatedRelocateRecord
	}
	if pos != len(data) {
		slog.Error("waldb: relocation record has trailing bytes during replay",
			"segment_id", segID, "parsed", pos, "length", len(data))
		return ErrTruncatedRelocateRecord
	}
	// A record with no snapshot cannot carry a snapshot path, and a node with
	// neither a bootstrap nor a snapshot record cannot be relocated:
	// RelocateNode never writes either.
	if snapIndex == 0 && (snapshotPath != "" || !hadBoot) {
		return ErrTruncatedRelocateRecord
	}

	// Each half applies on its own: compaction may already have taken the
	// bootstrap (or the snapshot) this record changed once a later record of
	// the same kind replaced it. That later record, replayed after this one,
	// clears the half marked missing here; Open refuses a node for which it
	// never comes.
	key := nodeKey{ShardID: shardID, ReplicaID: replicaID}
	bs, hasBoot := s.bootstraps[key]
	if hasBoot {
		bs.DataDir = dataDir
		s.bootstraps[key] = bs
	}
	snap, hasSnap := s.snapshots[key]
	snapMatches := hasSnap == (snapIndex != 0) && (!hasSnap || snap.Index == snapIndex)
	if hasSnap && snapMatches {
		snap.Filepath = snapshotPath
		s.snapshots[key] = snap
	}
	s.setRelocateSegment(key, segID, hadBoot, snapIndex != 0, hadBoot && !hasBoot, snapIndex != 0 && !snapMatches)
	return nil
}

// readRelocateString reads one [Len:4][Bytes:N] field at pos and returns it
// with the position after it.
func readRelocateString(data []byte, pos int) (string, int, bool) {
	if len(data)-pos < 4 {
		return "", pos, false
	}
	n := binary.LittleEndian.Uint32(data[pos:])
	pos += 4
	// uint64 comparison: see unmarshalAddrMap for the 32-bit sign-truncation
	// hazard this avoids.
	if n > maxRelocatePathLen || uint64(len(data)-pos) < uint64(n) {
		return "", pos, false
	}
	return string(data[pos : pos+int(n)]), pos + int(n), true
}

// unresolvedRelocations returns every node whose relocation record replay
// could not apply and no later record of the missing kind replaced
// (relocateMissingBootstrap, relocateMissingSnapshot).
func (s *walShard) unresolvedRelocations() []nodeKey {
	var keys []nodeKey
	for key, m := range s.metaSegments {
		if m.relocate && (m.relocateMissingBootstrap || m.relocateMissingSnapshot) {
			keys = append(keys, key)
		}
	}
	return keys
}
