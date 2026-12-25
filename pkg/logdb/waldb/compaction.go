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
	"path/filepath"
	"slices"
)

// compactor manages background removal of WAL segment files whose entries
// have all been compacted. A segment is safe to delete only when every
// (shardID, replicaID) that wrote to it has compacted past its last entry
// in that segment.
type compactor struct {
	// fs is the filesystem abstraction for directory and file operations.
	fs FS
	// dir is the WAL directory containing segment files.
	dir string
	// blockSize is the WAL block size used when opening segments for
	// verification during garbage collection.
	blockSize int
	// beforeRemove, when set, runs before each segment is deleted; an error
	// stops the collection with that segment kept.
	beforeRemove func(segID uint64) error
	// survivors, when non-nil, receives the ID of every segment file the
	// pass leaves on disk. It is complete only when GarbageCollect returns
	// no error.
	survivors map[uint64]bool
}

// newCompactor creates a compactor for the given WAL directory.
func newCompactor(fs FS, dir string, blockSize int) *compactor {
	return &compactor{
		fs:        fs,
		dir:       dir,
		blockSize: blockSize,
	}
}

// GarbageCollect removes segment files that are no longer referenced by
// any node index. It compares the set of segment files on disk against
// the set of segment IDs still referenced in the provided liveSegments
// map. A segment file is deleted only when all of the following hold:
//
//   - its ID is strictly less than maxLiveID (the active segment, which may
//     not yet appear in any index, is never deleted);
//   - its ID is less than or equal to maxCommittedID (the commit high-water
//     mark); and
//   - it is not present in liveSegments.
//
// The maxCommittedID guard keeps GC away from any segment whose records are
// not yet reflected in the in-memory index and meta pins. SaveState writes a
// record durably in its Phase 1 (possibly rotating to a new segment) but
// updates the index and pins only in its Phase 3. It holds shard.mu across
// both, so a concurrent same-shard Compact cannot run in between; the guard
// keeps GC correct independently of that locking, so a future change that
// released shard.mu between the phases would not reopen the race.
// maxCommittedID advances only
// at the Phase-3 commit point, the writeBootstrap commit and recovery, so a
// durably-written-but-not-yet-indexed segment has an ID above it and is
// preserved.
func (c *compactor) GarbageCollect(liveSegments map[uint64]bool, maxLiveID, maxCommittedID uint64) (int, error) {
	dirEntries, err := c.fs.ReadDir(c.dir)
	if err != nil {
		return 0, &CompactionReadDirError{Dir: c.dir, Err: err}
	}

	deleted := 0
	for _, de := range dirEntries {
		if de.IsDir() {
			continue
		}

		name := de.Name()
		segID, ok := parseSegmentFilename(name)
		if !ok {
			continue
		}

		// Never delete the active segment or any segment >= maxLiveID.
		// Never delete a segment that has not yet committed its in-memory
		// index/pins either: such a segment is durably written but invisible
		// to liveSegments, so deleting it would lose its records on recovery.
		// And keep a segment still referenced by a live index or pin.
		if segID >= maxLiveID || segID > maxCommittedID || liveSegments[segID] {
			if c.survivors != nil {
				c.survivors[segID] = true
			}
			continue
		}

		// Safe to delete, once the hook (the shard's acknowledged mark, see
		// acked.go) no longer names it.
		if c.beforeRemove != nil {
			if err := c.beforeRemove(segID); err != nil {
				return deleted, err
			}
		}
		path := filepath.Join(c.dir, name)
		if err := c.fs.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return deleted, &CompactionDeleteError{Path: path, Err: err}
		}
		deleted++
	}

	return deleted, nil
}

// suffixReplacement records that segment seg replaced a suffix of one
// replica's log while older segments still held the replaced entries.
// Replay reads segments in ID order, so the replaced entries stay replaced
// only while seg outlives every one of older: removed alone, seg would let
// a restart replay the older segments' entries with nothing after them to
// replace them. The note keeps seg live (addReplacementsToLive) until a pass
// has made the unlink of every older segment durable, or until the durable
// compaction floor covers every replaced index (settleReplacementsLocked).
// Nothing of it is on disk: replay rebuilds it from the records.
type suffixReplacement struct {
	// seg is the replacing segment.
	seg uint64
	// first is the lowest index the replacement wrote.
	first uint64
	// last is the highest index the replacement truncated.
	last uint64
	// older are the segments that must be gone before seg may go.
	older []uint64
}

// noteReplacedSuffix records, before idx takes an append of key's entries
// starting at first into segment seg, which segments hold the entries that
// append truncates. An append that truncates nothing costs no allocation.
// Caller holds s.mu, or runs in recovery.
func (s *walShard) noteReplacedSuffix(key nodeKey, idx *index, first, seg uint64) {
	var last uint64
	s.replacedScratch, last = idx.replacedSuffix(first, seg, s.replacedScratch[:0])
	if len(s.replacedScratch) == 0 {
		return
	}
	s.addReplacement(key, suffixReplacement{
		seg:   seg,
		first: first,
		last:  last,
		older: slices.Clone(s.replacedScratch),
	})
}

// addReplacement folds next into key's notes. A note of the same segment
// merges into it. A note whose replacement wrote no index below next.first
// is absorbed: next replaces everything that note's segment wrote, so that
// segment and the segments it had to outlive must now be gone before
// next.seg, and the absorbed segment itself no longer needs to stay. The
// remaining notes therefore have strictly increasing first indexes, which
// bounds them by the replica's log above its compaction floor.
func (s *walShard) addReplacement(key nodeKey, next suffixReplacement) {
	notes := s.replaced[key]
	kept := notes[:0]
	for _, n := range notes {
		if n.seg != next.seg && n.first < next.first {
			kept = append(kept, n)
			continue
		}
		if n.seg != next.seg {
			next.older = appendSegment(next.older, n.seg)
		}
		for _, o := range n.older {
			if o != next.seg {
				next.older = appendSegment(next.older, o)
			}
		}
		next.first = min(next.first, n.first)
		next.last = max(next.last, n.last)
	}
	clear(notes[len(kept):])
	if s.replaced == nil {
		s.replaced = make(map[nodeKey][]suffixReplacement)
	}
	s.replaced[key] = append(kept, next)
}

// appendSegment appends id to ids unless ids already holds it.
func appendSegment(ids []uint64, id uint64) []uint64 {
	if slices.Contains(ids, id) {
		return ids
	}
	return append(ids, id)
}

// addReplacementsToLive keeps every segment that replaced a log suffix
// while an older segment may still hold the replaced entries. Caller holds
// s.mu.
func (s *walShard) addReplacementsToLive(liveSegments map[uint64]bool) {
	for _, notes := range s.replaced {
		for _, n := range notes {
			liveSegments[n.seg] = true
		}
	}
}

// replacementSurvivors returns the map a garbage-collection pass fills with
// the segments it leaves on disk, or nil when no note needs it.
func (s *walShard) replacementSurvivors() map[uint64]bool {
	if len(s.replaced) == 0 {
		return nil
	}
	return make(map[uint64]bool)
}

// settleReplacementsLocked forgets what a garbage-collection pass made
// unnecessary. A note whose replaced indexes are all at or below the
// replica's durable compaction floor goes: the open drops those entries
// whatever segment replays them. When survivors is non-nil (the pass
// completed and its unlinks are durable), older segments no longer on disk
// leave their notes, and a note left with none goes, so the next pass may
// reclaim its segment. Caller holds s.mu.
func (s *walShard) settleReplacementsLocked(survivors map[uint64]bool) {
	for key, notes := range s.replaced {
		floor := s.durableFloors[key]
		kept := notes[:0]
		for _, n := range notes {
			if n.last <= floor {
				continue
			}
			if survivors != nil {
				n.older = slices.DeleteFunc(n.older, func(id uint64) bool {
					return !survivors[id]
				})
				if len(n.older) == 0 {
					continue
				}
			}
			kept = append(kept, n)
		}
		clear(notes[len(kept):])
		if len(kept) == 0 {
			delete(s.replaced, key)
			continue
		}
		s.replaced[key] = kept
	}
}

// durableSurvivors returns survivors when the pass that filled it completed
// and its unlinks are durable, and nil otherwise, so an unproven unlink
// never settles a note.
func durableSurvivors(survivors map[uint64]bool, durable bool) map[uint64]bool {
	if !durable {
		return nil
	}
	return survivors
}

// segmentFilenameDigits is the canonical zero-padded width of a segment
// filename's numeric part, as produced by segmentFilename ("%06d.log").
const segmentFilenameDigits = 6

// maxSegmentID is the largest representable segment ID.
const maxSegmentID = ^uint64(0)

// parseSegmentFilename extracts the segment ID from a filename in the exact
// form segmentFilename produces: six digits, or more than six digits with no
// leading zero. Returns the ID and true on success.
//
// Only the canonical form is accepted. A non-canonical digit string
// ("0000001.log", "00000000000000000001.log") is a foreign file that would
// otherwise alias a real segment ID — recovery would adopt it, or GC would
// delete it believing an unrelated segment was reclaimed — and an
// arbitrary-length string silently wrapped on uint64 overflow.
func parseSegmentFilename(name string) (uint64, bool) {
	// Must end with ".log".
	if len(name) <= 4 || name[len(name)-4:] != ".log" {
		return 0, false
	}
	numStr := name[:len(name)-4]
	if len(numStr) < segmentFilenameDigits {
		return 0, false
	}
	if len(numStr) > segmentFilenameDigits && numStr[0] == '0' {
		return 0, false
	}

	var id uint64
	for i := 0; i < len(numStr); i++ {
		ch := numStr[i]
		if ch < '0' || ch > '9' {
			return 0, false
		}
		d := uint64(ch - '0')
		// Reject rather than wrap: a wrapped ID names a different segment.
		if id > (maxSegmentID-d)/10 {
			return 0, false
		}
		id = id*10 + d
	}
	return id, true
}

// CompactionReadDirError is returned when the compactor fails to read
// the WAL directory during garbage collection.
type CompactionReadDirError struct {
	Dir string
	Err error
}

// Error implements the error interface.
func (e *CompactionReadDirError) Error() string {
	return "waldb: compaction failed to read directory " + e.Dir + ": " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *CompactionReadDirError) Unwrap() error {
	return e.Err
}

// CompactionDeleteError is returned when the compactor fails to delete
// an obsolete segment file.
type CompactionDeleteError struct {
	Path string
	Err  error
}

// Error implements the error interface.
func (e *CompactionDeleteError) Error() string {
	return "waldb: compaction failed to delete " + e.Path + ": " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *CompactionDeleteError) Unwrap() error {
	return e.Err
}
