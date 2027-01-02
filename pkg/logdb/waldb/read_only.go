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
	"errors"
	"io/fs"
	"log/slog"
	"path/filepath"
	"slices"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// ClosedReplica is what the store of a stopped host holds for one replica, as
// ReadClosedReplica found it.
type ClosedReplica struct {
	// Retired says the replica was removed for good (RemoveNodeData). Its
	// records are not part of the store any more, so every other field is zero.
	Retired bool

	// HasSnapshot says the store holds a snapshot record.
	HasSnapshot bool
	// Snapshot is that record. It names the snapshot file; this read does not
	// open that file.
	Snapshot logdb.Snapshot

	// HasState says the store holds a hard state record.
	HasState bool
	// State is the state Open would return.
	State logdb.State

	// HasBootstrap says the store holds a bootstrap record.
	HasBootstrap bool
	// Bootstrap is that record.
	Bootstrap logdb.Bootstrap

	// HasHold says the store holds the record that holds the replica back
	// from voting and campaigning (logdb.LogHold).
	HasHold bool
	// Hold is that record.
	Hold logdb.LogHold

	// Entries is the run of log entries that starts right above the snapshot,
	// or at the first entry of the log when there is no snapshot. It has no
	// missing index: it ends at the last entry the store can prove.
	Entries []logdb.Entry

	// FirstAboveGap is the lowest index the log holds above a missing one,
	// zero when no index is missing. Entries from there on are in no field.
	FirstAboveGap uint64

	// Damage is where the readable part of the replica's WAL shard ends, nil
	// when every segment reads to its end. No record above it was read.
	Damage *ClosedReplicaDamage
}

// ClosedReplicaDamage locates the first damaged record of a WAL shard. It
// names what a RepairTarget names: Repair keeps the records below it.
type ClosedReplicaDamage struct {
	// ShardIndex is the WAL shard directory holding the segment.
	ShardIndex int
	// SegmentID is the damaged segment.
	SegmentID uint64
	// CleanEnd is the offset the undamaged prefix of the segment ends at.
	CleanEnd int64
	// Refusal is the reason Open refuses the segment:
	// ErrMidSegmentCorruption, ErrNonFinalSegmentCorruption,
	// ErrAcknowledgedDataLost or ErrRecordSequenceRegression. It is nil for a
	// write that a crash interrupted, which Open cuts off by itself and which
	// lost no record the store had acknowledged.
	Refusal error
}

// ReadClosedReplica reads what the store in dir holds for one replica and
// changes nothing in it: it cuts no segment, writes no record, deletes no file
// and purges no key. It is for a store whose host is stopped, also one that
// Open refuses because of damage.
//
// The read ends at the first damaged record, which is where Repair would cut:
// both use the same scan. So it returns the same entries before and after a
// Repair at the offset it reports.
//
// It takes the lock Open holds and refuses a directory that a host has open
// with a *DBOpenError wrapping fsutil.ErrDirLocked. The lock is on the LOCK
// file every store has; a copy of a store made without that file gets an empty
// one. A directory without a WAL format marker is refused with
// ErrNotWALDirectory and stays as it is.
//
// Of the options only the filesystem and the barrier are used. The block size
// is the one the directory records. A store with encryption at rest needs its
// unsealed barrier: a sealed one is refused with ErrBarrierContextUnresolved,
// a wrong key with a *WALDecryptError.
func ReadClosedReplica(dir string, shardID, replicaID uint64, opts ...Option) (ClosedReplica, error) {
	o := defaultDBOptions()
	for _, opt := range opts {
		opt(&o)
	}
	if dir == "" {
		return ClosedReplica{}, ErrEmptyWALDir
	}

	// Before the lock, which would leave a file in a directory that is no WAL.
	blockSize, err := closedWALBlockSize(o.fs, dir)
	if err != nil {
		return ClosedReplica{}, err
	}
	if locker, ok := o.fs.(DirLocker); ok {
		lock, lockErr := locker.LockDir(dir, walLockFilename)
		if lockErr != nil {
			return ClosedReplica{}, &DBOpenError{Dir: dir, Err: lockErr}
		}
		defer func() {
			if closeErr := lock.Close(); closeErr != nil {
				slog.Debug("waldb: releasing the directory lock after a read failed",
					"dir", dir, "error", closeErr)
			}
		}()
		// Again, now that no other process can replace the directory's store.
		if blockSize, err = closedWALBlockSize(o.fs, dir); err != nil {
			return ClosedReplica{}, err
		}
	}
	o.blockSize = blockSize

	if err := resolveBarrierContextBinding(dir, o.barrier); err != nil {
		return ClosedReplica{}, err
	}
	key := nodeKey{ShardID: shardID, ReplicaID: replicaID}
	retired, err := loadRetiredRegistry(o.fs, dir)
	if err != nil {
		return ClosedReplica{}, &DBOpenError{Dir: dir, Err: err}
	}
	if retired.contains(key) {
		return ClosedReplica{Retired: true}, nil
	}

	idx := int(shardID % DefaultShardCount)
	s, err := newWALShard(idx, filepath.Join(dir, shardDirName(idx)), o, o.barrier, nil)
	if err != nil {
		return ClosedReplica{}, err
	}
	damage, err := s.replayClosed()
	if err != nil {
		return ClosedReplica{}, err
	}
	if slices.Contains(s.unresolvedRelocations(), key) {
		return ClosedReplica{}, &DBOpenError{Dir: s.dir, Err: &RelocateError{
			ShardID: shardID, ReplicaID: replicaID, Err: ErrRelocateRecordUnresolved,
		}}
	}
	r := s.closedReplica(key)
	r.Damage = damage
	return r, nil
}

// closedWALBlockSize returns the block size the store in dir records.
func closedWALBlockSize(filesystem FS, dir string) (int, error) {
	blockSize, present, err := readWALFormat(filesystem, dir)
	if err != nil {
		return 0, &DBOpenError{Dir: dir, Err: err}
	}
	if !present {
		return 0, &DBOpenError{Dir: dir, Err: ErrNotWALDirectory}
	}
	return blockSize, nil
}

// replayClosed replays the shard's segments into memory as recover does, and
// stops at the first damaged record without repairing it. It returns where
// that is, nil when there is none.
func (s *walShard) replayClosed() (*ClosedReplicaDamage, error) {
	dirEntries, err := s.fs.ReadDir(s.dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil // the shard has never been written
	}
	if err != nil {
		return nil, &DBOpenError{Dir: s.dir, Err: err}
	}
	if s.durableFloors, err = loadCompactionFloors(s.fs, s.dir); err != nil {
		return nil, &DBOpenError{Dir: s.dir, Err: err}
	}
	var segIDs []uint64
	for _, de := range dirEntries {
		if id, ok := parseSegmentFilename(de.Name()); ok && !de.IsDir() {
			segIDs = append(segIDs, id)
		}
	}
	slices.Sort(segIDs)

	var damage *ClosedReplicaDamage
	for i, segID := range segIDs {
		cleanEnd, err := s.replaySegment(segID)
		if err == nil {
			continue
		}
		refusal := recoveryRefusal(err, i == len(segIDs)-1)
		if refusal == nil && !errors.Is(err, errRecoveryTruncated) {
			return nil, err
		}
		damage = &ClosedReplicaDamage{
			ShardIndex: int(s.shardIdx),
			SegmentID:  segID,
			CleanEnd:   cleanEnd,
			Refusal:    refusal,
		}
		break
	}
	return damage, s.reconcileCompactionFloors()
}

// closedReplica collects what the replayed shard holds for key. The shard is
// not used again, so nothing is copied.
func (s *walShard) closedReplica(key nodeKey) ClosedReplica {
	var r ClosedReplica
	r.Snapshot, r.HasSnapshot = s.snapshots[key]
	r.State, r.HasState = s.states[key]
	r.Bootstrap, r.HasBootstrap = s.bootstraps[key]
	r.Hold, r.HasHold = s.holds[key]

	idx, ok := s.indexes[key]
	if !ok {
		return r
	}
	first, last, count := idx.Bounds()
	if count == 0 {
		return r
	}
	next := first.Index
	if r.HasSnapshot {
		next = r.Snapshot.Index + 1
	}
	for _, ie := range idx.Range(next, last.Index+1) {
		e, found := s.entries[key][ie.Index]
		if !found || ie.Index != next {
			r.FirstAboveGap = ie.Index
			break
		}
		r.Entries = append(r.Entries, e)
		next++
	}
	return r
}
