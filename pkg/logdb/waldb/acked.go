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
	"errors"
	"hash/crc32"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// The acknowledged mark.
//
// Each WAL shard directory keeps one file, ACKED, that says how far the shard
// has acknowledged writes: a segment number and an offset in it. Every byte
// below the mark was flushed before a caller was told it was saved. Open
// compares the log with the mark: when the end of the last readable record
// lies before it, records this WAL acknowledged are gone, and every replica in
// the shard is held (logdb.LogHold) until it catches up from its peers.
//
// The mark only ever lags the log, never leads it:
//
//   - It moves after the flush, before the acknowledgement: in SaveState once
//     every shard of the batch is flushed, and after each standalone write's
//     flush. A failed mark write poisons the DB.
//   - It is not flushed per write: a lagging mark is safe. It is flushed when
//     a segment is closed and at most once a second.
//   - Anything that removes log bytes moves the mark below them first and
//     flushes it: a rollback, and garbage collection deleting a segment the
//     current or the last flushed mark names. Repair is the one exception, by design: it leaves the mark
//     ahead of the log so the next Open holds the shard.
//   - Open writes and flushes the holds before it moves the mark back, so a
//     crash in between repeats the holds. No new segment takes the ID of the
//     one the mark names, so the holds cannot make up for a lost segment.
//
// The file has two slots of ackedSlotSize bytes. Each carries a counter and a
// checksum; the valid slot with the higher counter is the mark. The slot of the
// flushed mark is not written again before a newer one is flushed, so a torn
// slot write leaves the flushed mark.
//
// The root file ACKMARKS says this WAL keeps marks. Without it (a directory an
// older build wrote) Open writes a mark for each shard directory that has
// segments, at the end it recovered, and publishes ACKMARKS last. With it, a
// shard directory that has segments and no readable mark lost its mark, and
// is held.

const (
	ackedFilename        = "ACKED"
	ackedTempFilename    = "ACKED.tmp"
	ackMarksFilename     = "ACKMARKS"
	ackMarksTempFilename = "ACKMARKS.tmp"

	// ackedSlotSize is one slot: magic[4] crc32c[4] counter[8] segment[8]
	// offset[4] flags[4], little endian. The checksum covers bytes 8 to 32.
	ackedSlotSize = 32
	ackedFileSize = 2 * ackedSlotSize

	// ackedSyncInterval bounds how often a moving mark is flushed.
	ackedSyncInterval = time.Second

	// ackedFlagRepaired marks a mark Repair left ahead of the log: the holds
	// Open writes for it name the repair as their cause.
	ackedFlagRepaired = 1
)

var (
	ackedMagic      = [4]byte{'Q', 'A', 'C', 'K'}
	ackMarksContent = []byte("quicraft waldb acknowledged marks v1\n")
	ackedCRCTable   = crc32.MakeTable(crc32.Castagnoli)
)

// ackedMark is a position in a shard's log: the segment and the offset in it.
type ackedMark struct {
	seg   uint64
	off   uint32
	flags uint32
}

// before reports whether m lies before o. Flags are not compared.
func (m ackedMark) before(o ackedMark) bool {
	return m.seg < o.seg || (m.seg == o.seg && m.off < o.off)
}

// ackedFile is what an ACKED file holds: the mark of its valid slot with the
// higher counter. valid is false for a missing file or two invalid slots.
type ackedFile struct {
	mark    ackedMark
	slot    int
	counter uint64
	valid   bool
}

// ackedState is a shard's mark in memory. Guarded by walShard.mu.
type ackedState struct {
	// f is the open ACKED file the slots are written through.
	f File
	// file is the last slot written.
	file ackedFile
	// flushed is the last slot known to be on the medium: the mark a power
	// loss may bring back while dirty is set.
	flushed ackedFile
	// dirty says a slot was written and not yet flushed.
	dirty    bool
	lastSync time.Time
	// settled is set once Open has checked the shard. The mark is neither
	// written nor moved before.
	settled bool
	// lostCause is set while a loss Open found is not yet held durably. The
	// mark does not move then.
	lostCause uint64
	// ends is the readable end of each segment replay read, for Open's check.
	ends map[uint64]int64
	// found is the mark recovery read, before it numbered a new segment.
	found ackedFile
}

// noteEnd records the readable end of a segment replay read.
func (a *ackedState) noteEnd(segID uint64, end int64) {
	if a.ends == nil {
		a.ends = make(map[uint64]int64)
	}
	a.ends[segID] = end
}

// reserveAckedSegment reads the shard's mark and moves nextSegmentID past the
// segment it names. That segment may be lost: a new one under its ID could grow
// past the mark before every replica is held, and the next Open would then see
// no loss. Runs in recovery, before a segment is created.
func (s *walShard) reserveAckedSegment() {
	af, err := readAckedFile(s.fs, s.dir)
	if err != nil {
		slog.Warn("waldb: the acknowledged mark cannot be read; treating it as missing",
			"dir", s.dir, "error", err)
		af = ackedFile{}
	}
	s.acked.found = af
	if af.valid && af.mark.off > 0 && af.mark.seg >= s.nextSegmentID {
		s.nextSegmentID = af.mark.seg + 1
	}
}

func encodeAckedSlot(b []byte, counter uint64, m ackedMark) {
	copy(b[0:4], ackedMagic[:])
	binary.LittleEndian.PutUint64(b[8:], counter)
	binary.LittleEndian.PutUint64(b[16:], m.seg)
	binary.LittleEndian.PutUint32(b[24:], m.off)
	binary.LittleEndian.PutUint32(b[28:], m.flags)
	binary.LittleEndian.PutUint32(b[4:], crc32.Checksum(b[8:ackedSlotSize], ackedCRCTable))
}

func decodeAckedSlot(b []byte) (uint64, ackedMark, bool) {
	if len(b) < ackedSlotSize || [4]byte(b[0:4]) != ackedMagic {
		return 0, ackedMark{}, false
	}
	if binary.LittleEndian.Uint32(b[4:]) != crc32.Checksum(b[8:ackedSlotSize], ackedCRCTable) {
		return 0, ackedMark{}, false
	}
	m := ackedMark{
		seg:   binary.LittleEndian.Uint64(b[16:]),
		off:   binary.LittleEndian.Uint32(b[24:]),
		flags: binary.LittleEndian.Uint32(b[28:]),
	}
	return binary.LittleEndian.Uint64(b[8:]), m, true
}

// parseAckedFile picks the valid slot with the higher counter. A short file
// has its missing bytes read as zeros, which no slot validates.
func parseAckedFile(raw []byte) ackedFile {
	var buf [ackedFileSize]byte
	copy(buf[:], raw)
	var out ackedFile
	for slot := 0; slot < 2; slot++ {
		counter, m, ok := decodeAckedSlot(buf[slot*ackedSlotSize : (slot+1)*ackedSlotSize])
		if ok && (!out.valid || counter > out.counter) {
			out = ackedFile{mark: m, slot: slot, counter: counter, valid: true}
		}
	}
	return out
}

// readAckedFile reads a shard directory's mark. A missing file or directory
// is no mark and no error.
func readAckedFile(fsys FS, shardDir string) (ackedFile, error) {
	f, err := fsys.Open(filepath.Join(shardDir, ackedFilename))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return ackedFile{}, nil
		}
		return ackedFile{}, err
	}
	defer func() {
		if cerr := f.Close(); cerr != nil {
			slog.Debug("waldb: closing the acknowledged mark after a read failed",
				"dir", shardDir, "error", cerr)
		}
	}()
	buf := make([]byte, ackedFileSize)
	n, err := f.ReadAt(buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return ackedFile{}, err
	}
	return parseAckedFile(buf[:n]), nil
}

// createAckedFile publishes a new ACKED holding m in its first slot: a
// flushed temporary file renamed into place, and the directory flushed. With
// noSync neither is flushed. It returns the file opened for slot writes.
func createAckedFile(fsys FS, shardDir string, m ackedMark, noSync bool) (File, ackedFile, error) {
	tmp := filepath.Join(shardDir, ackedTempFilename)
	path := filepath.Join(shardDir, ackedFilename)
	buf := make([]byte, ackedFileSize)
	encodeAckedSlot(buf[:ackedSlotSize], 1, m)
	if err := writeMarkerTemp(fsys, tmp, buf, noSync); err != nil {
		removeMarkerTemp(fsys, tmp)
		return nil, ackedFile{}, err
	}
	if err := fsys.Rename(tmp, path); err != nil {
		removeMarkerTemp(fsys, tmp)
		return nil, ackedFile{}, err
	}
	if !noSync {
		if err := syncDirFS(fsys, shardDir); err != nil {
			return nil, ackedFile{}, err
		}
	}
	f, err := fsys.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		return nil, ackedFile{}, err
	}
	return f, ackedFile{mark: m, slot: 0, counter: 1, valid: true}, nil
}

// storeAckedMark writes m as the shard's mark and flushes it when sync is set.
// It never writes the slot of the flushed mark: a mark not yet flushed is
// overwritten in its own slot, so a power loss that tears it leaves the
// flushed one. It writes whatever it is given: the
// callers decide the mark never leads the log. Caller holds s.mu.
func (s *walShard) storeAckedMark(m ackedMark, sync bool) error {
	a := &s.acked
	if a.f == nil {
		f, af, err := createAckedFile(s.fs, s.dir, m, s.opts.noSync)
		if err != nil {
			return &AckedMarkError{Dir: s.dir, Err: err}
		}
		a.f, a.file, a.flushed, a.dirty, a.lastSync = f, af, af, false, time.Now()
		return nil
	}
	slot, counter := 0, uint64(1)
	switch {
	case a.file.valid && a.dirty:
		slot, counter = a.file.slot, a.file.counter
	case a.file.valid:
		slot, counter = 1-a.file.slot, a.file.counter+1
	}
	var buf [ackedSlotSize]byte
	encodeAckedSlot(buf[:], counter, m)
	if _, err := a.f.WriteAt(buf[:], int64(slot*ackedSlotSize)); err != nil {
		return &AckedMarkError{Dir: s.dir, Err: err}
	}
	a.file = ackedFile{mark: m, slot: slot, counter: counter, valid: true}
	a.dirty = true
	if sync {
		return s.syncAcked()
	}
	return nil
}

// syncAcked flushes a slot written and not yet flushed. A store opened without
// flushes (noSync) issues none here either. Caller holds s.mu.
func (s *walShard) syncAcked() error {
	a := &s.acked
	if !a.dirty || a.f == nil {
		return nil
	}
	if !s.opts.noSync {
		if err := a.f.Sync(); err != nil {
			return &AckedMarkError{Dir: s.dir, Err: err}
		}
	}
	a.dirty = false
	a.flushed = a.file
	a.lastSync = time.Now()
	return nil
}

// ackedAt moves the mark forward to the acknowledged end off of segment seg,
// when that lies past it. force flushes it at once; otherwise it is flushed
// at most once per ackedSyncInterval. Caller holds s.mu.
func (s *walShard) ackedAt(seg uint64, off uint32, force bool) error {
	a := &s.acked
	if !a.settled || a.lostCause != 0 || a.f == nil {
		return nil
	}
	pos := ackedMark{seg: seg, off: off}
	if off > 0 && (!a.file.valid || a.file.mark.before(pos)) {
		sync := force || time.Since(a.lastSync) >= ackedSyncInterval
		return s.storeAckedMark(pos, sync)
	}
	if force {
		return s.syncAcked()
	}
	return nil
}

// advanceAcked moves the mark to the active segment's acknowledged end, which
// its last successful Sync set. Call it only once the write it covers is
// final: nothing may roll back below it after. Caller holds s.mu.
func (s *walShard) advanceAcked() error {
	if s.activeSegment == nil {
		return nil
	}
	return s.ackedAt(s.activeSegmentID, s.activeSegment.genStart, false)
}

// ackedNotAbove lowers the mark to (seg, off) and flushes it, if it lies past
// it, before log bytes above that position are removed. Caller holds s.mu.
func (s *walShard) ackedNotAbove(seg uint64, off int64) error {
	a := &s.acked
	if a.f == nil || !a.file.valid {
		return nil
	}
	limit := ackedMark{seg: seg, off: uint32(min(off, math.MaxUint32))}
	if !limit.before(a.file.mark) {
		return nil
	}
	return s.storeAckedMark(limit, true)
}

// names reports whether the mark lies in segment segID, so that Open would
// miss it.
func (af ackedFile) names(segID uint64) bool {
	return af.valid && af.mark.off > 0 && af.mark.seg == segID
}

// ackedBeforeRemove is garbage collection's hook, on every path that collects:
// before it deletes a segment, no mark a power loss can bring back names it.
// The mark moves to the active segment's acknowledged end if it names the
// segment itself, and is flushed if only the flushed one does. A failed write
// is fail-stop. Caller holds s.mu.
func (s *walShard) ackedBeforeRemove(segID uint64) error {
	a := &s.acked
	if a.f == nil {
		return nil
	}
	var err error
	switch {
	case a.file.names(segID):
		pos := ackedMark{seg: s.activeSegmentID}
		if s.activeSegment != nil {
			pos.off = s.activeSegment.genStart
		}
		err = s.storeAckedMark(pos, true)
	case a.flushed.names(segID):
		err = s.syncAcked()
	}
	if err != nil {
		if s.poison != nil {
			s.poison(err)
		}
		return err
	}
	return nil
}

// ensureAckedFile gives a shard directory its flushed mark before its first
// segment. Caller holds s.mu.
func (s *walShard) ensureAckedFile() error {
	a := &s.acked
	if !a.settled || a.f != nil || a.lostCause != 0 {
		return nil
	}
	return s.storeAckedMark(ackedMark{seg: s.nextSegmentID}, true)
}

// closeAcked flushes and closes the mark file. Caller holds s.mu.
func (s *walShard) closeAcked() error {
	a := &s.acked
	if a.f == nil {
		return nil
	}
	err := s.syncAcked()
	if cerr := a.f.Close(); cerr != nil && err == nil {
		err = &AckedMarkError{Dir: s.dir, Err: cerr}
	}
	a.f = nil
	return err
}

// ackedLost reports whether the log replay read ends before mark m.
func (a *ackedState) ackedLost(m ackedMark) bool {
	if m.off == 0 {
		return false
	}
	end, ok := a.ends[m.seg]
	return !ok || end < int64(m.off)
}

// recoveredEnd is the readable end of the highest segment replay read a record
// from. An empty segment above it, which an open without writes leaves behind,
// says nothing about the records below: a mark in it would detect no loss.
func (a *ackedState) recoveredEnd() ackedMark {
	var m ackedMark
	for seg, end := range a.ends {
		if end > 0 && seg >= m.seg {
			m = ackedMark{seg: seg, off: uint32(min(end, math.MaxUint32))}
		}
	}
	return m
}

// settleAckedMarks checks every shard's mark at Open, holds the shards that
// lost acknowledged records, and publishes ACKMARKS for a directory that had
// none, once every shard with segments has its mark.
func (db *DB) settleAckedMarks(dir string) error {
	fsys := db.opts.fs
	present := true
	if _, err := fsys.Stat(filepath.Join(dir, ackMarksFilename)); err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		present = false
	}
	for _, shard := range db.shards {
		if err := shard.settleAcked(present, db.retired.contains); err != nil {
			return err
		}
	}
	if present {
		return nil
	}
	return publishAckMarks(fsys, dir, db.opts.noSync)
}

// publishAckMarks writes ACKMARKS: a flushed temporary file renamed into
// place, and the directory flushed. With noSync neither is flushed.
func publishAckMarks(fsys FS, dir string, noSync bool) error {
	tmp := filepath.Join(dir, ackMarksTempFilename)
	if err := writeMarkerTemp(fsys, tmp, ackMarksContent, noSync); err != nil {
		removeMarkerTemp(fsys, tmp)
		return err
	}
	if err := fsys.Rename(tmp, filepath.Join(dir, ackMarksFilename)); err != nil {
		removeMarkerTemp(fsys, tmp)
		return err
	}
	if noSync {
		return nil
	}
	return syncDirFS(fsys, dir)
}

// settleAcked is one shard's check at Open. marksPresent says the WAL keeps
// marks, so a missing one was lost.
//
// A shard directory that lost every segment is reported and holds nothing: only
// the segments name its replicas. Each of them starts with an empty log, which
// is a cause of its own (logdb.LogHoldCauseEmptyDirectory).
func (s *walShard) settleAcked(marksPresent bool, retired func(nodeKey) bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := &s.acked
	defer func() { a.ends = nil }()

	af := a.found
	if len(a.ends) == 0 {
		// No log to compare: a new shard directory, or one the first segment
		// never reached. The mark is written before the first segment. A mark
		// past offset zero counted records, so here every segment is gone, and
		// with them the names of the replicas to hold. The operator is told.
		if af.valid && af.mark.off > 0 {
			slog.Error("waldb: the WAL shard directory lost every segment, with records it acknowledged; "+
				"the replicas it kept are unknown and none is held",
				"dir", s.dir,
				"mark_segment", af.mark.seg,
				"mark_offset", af.mark.off,
			)
		}
		if af.valid {
			if err := s.openAckedFile(af); err != nil {
				return err
			}
		}
		a.settled = true
		return nil
	}

	var cause uint64
	switch {
	case af.valid && a.ackedLost(af.mark):
		cause = logdb.LogHoldCauseLostAcknowledged
		if af.mark.flags&ackedFlagRepaired != 0 {
			cause = logdb.LogHoldCauseRepair
		}
	case !af.valid && marksPresent:
		cause = logdb.LogHoldCauseLostAcknowledged
	}

	if cause == 0 && af.valid {
		if err := s.openAckedFile(af); err != nil {
			return err
		}
		a.settled = true
		return nil
	}

	if cause != 0 {
		end := a.recoveredEnd()
		slog.Error("waldb: the WAL shard lost records it acknowledged; holding every replica in it",
			"dir", s.dir,
			"mark_segment", af.mark.seg,
			"mark_offset", af.mark.off,
			"mark_valid", af.valid,
			"log_segment", end.seg,
			"log_end", end.off,
			"cause", cause,
		)
		a.lostCause = cause
		if err := s.holdEveryReplica(cause, retired); err != nil {
			return err
		}
		a.lostCause = 0
	}

	// The holds, if any, are durable: the mark moves to what the log holds.
	pos := a.recoveredEnd()
	if s.activeSegment != nil && s.activeSegment.genStart > 0 {
		pos = ackedMark{seg: s.activeSegmentID, off: s.activeSegment.genStart}
	} else if pos.off > 0 && !s.opts.noSync {
		// A killed process may have left the end replay read in the page cache.
		// recover flushes the highest segment only, and with an empty one there
		// pos lies in a lower one. The mark must not outlive the bytes it counts.
		if err := s.syncSegmentFile(pos.seg); err != nil {
			return err
		}
	}
	if af.valid {
		if err := s.openAckedFile(af); err != nil {
			return err
		}
	}
	if err := s.storeAckedMark(pos, true); err != nil {
		return err
	}
	a.settled = true
	return nil
}

// openAckedFile opens an existing ACKED for slot writes and flushes it: after a
// process was killed, the mark read may be in the page cache only.
func (s *walShard) openAckedFile(af ackedFile) error {
	f, err := s.fs.OpenFile(filepath.Join(s.dir, ackedFilename), os.O_RDWR, 0o600)
	if err != nil {
		return &AckedMarkError{Dir: s.dir, Err: err}
	}
	s.acked.f, s.acked.file, s.acked.dirty = f, af, true
	return s.syncAcked()
}

// holdEveryReplica writes a hold with an unknown target for every replica the
// shard has records of, retired ones aside. Each write is flushed. Caller
// holds s.mu.
func (s *walShard) holdEveryReplica(cause uint64, retired func(nodeKey) bool) error {
	seen := make(map[nodeKey]bool)
	for key := range s.indexes {
		seen[key] = true
	}
	for key := range s.states {
		seen[key] = true
	}
	for key := range s.bootstraps {
		seen[key] = true
	}
	for key := range s.snapshots {
		seen[key] = true
	}
	for key := range s.holds {
		seen[key] = true
	}
	// A replica may have a compaction marker and nothing else.
	for key := range s.compactedTo {
		seen[key] = true
	}
	keys := make([]nodeKey, 0, len(seen))
	for key := range seen {
		if retired == nil || !retired(key) {
			keys = append(keys, key)
		}
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].ShardID != keys[j].ShardID {
			return keys[i].ShardID < keys[j].ShardID
		}
		return keys[i].ReplicaID < keys[j].ReplicaID
	})
	hold := logdb.LogHold{Index: math.MaxUint64, Cause: cause}
	for _, key := range keys {
		if s.holds[key] == hold {
			continue
		}
		if err := s.writeLogHold(key, hold); err != nil {
			return err
		}
	}
	return nil
}

// markRepairedShard is Repair's part: it leaves the repaired shard's mark
// ahead of the log it is about to cut, flagged as a repair, and flushed. In a
// directory without ACKMARKS every other shard directory with segments gets a
// mark at its readable end, and ACKMARKS is published last: from then on the
// next open trusts the marks, so a missing one would look lost and an empty one
// would hide a loss. The log of the repaired shard is not read for its mark: it
// is damaged, and a segment that cannot be read must not stop its repair.
func markRepairedShard(o dbOptions, dir string, shardIdx int, segID uint64, cleanEnd int64) error {
	fsys := o.fs
	present := true
	if _, err := fsys.Stat(filepath.Join(dir, ackMarksFilename)); err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		present = false
		for i := 0; i < DefaultShardCount; i++ {
			if i == shardIdx {
				continue
			}
			if err := ensureUpgradeMark(repairShard(o, filepath.Join(dir, shardDirName(i)), i)); err != nil {
				return err
			}
		}
	}

	shardDir := filepath.Join(dir, shardDirName(shardIdx))
	af, err := readAckedFile(fsys, shardDir)
	if err != nil {
		return err
	}
	// cleanEnd+1 always fits, so min never puts the mark at the cut and hides the
	// loss: the damage starts inside the file, and a segment has at most
	// maxSegmentFileSize bytes (see the assertion below).
	m := ackedMark{seg: segID, off: uint32(min(cleanEnd+1, math.MaxUint32)), flags: ackedFlagRepaired}
	if af.valid && m.before(af.mark) {
		m = ackedMark{seg: af.mark.seg, off: af.mark.off, flags: ackedFlagRepaired}
	}
	f, _, err := createAckedFile(fsys, shardDir, m, false)
	if err != nil {
		return &AckedMarkError{Dir: shardDir, Err: err}
	}
	if err := f.Close(); err != nil {
		return &AckedMarkError{Dir: shardDir, Err: err}
	}
	if present {
		return nil
	}
	return publishAckMarks(fsys, dir, false)
}

// A mark's offset has 32 bits: this fails to compile if a segment can be larger.
const _ = uint32(maxSegmentFileSize)

// ensureUpgradeMark writes a mark at the readable end of the log, the one an
// upgrading Open would write (recoveredEnd), for a shard directory that has
// segments and no readable mark.
func ensureUpgradeMark(s *walShard) error {
	entries, err := s.fs.ReadDir(s.dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	var segIDs []uint64
	for _, e := range entries {
		if id, ok := parseSegmentFilename(e.Name()); ok {
			segIDs = append(segIDs, id)
		}
	}
	if len(segIDs) == 0 {
		return nil
	}
	af, err := readAckedFile(s.fs, s.dir)
	if err != nil || af.valid {
		return err
	}
	sort.Slice(segIDs, func(i, j int) bool { return segIDs[i] > segIDs[j] })
	var m ackedMark
	for _, id := range segIDs {
		end, err := s.readableEnd(id)
		if err != nil {
			return err
		}
		if end > 0 {
			m = ackedMark{seg: id, off: uint32(min(end, math.MaxUint32))}
			break
		}
	}
	if m.off > 0 {
		// A killed process may have left its last records in the page cache.
		// The mark must not outlive the bytes it counts.
		if err := s.syncSegmentFile(m.seg); err != nil {
			return err
		}
	}
	f, _, err := createAckedFile(s.fs, s.dir, m, false)
	if err != nil {
		return &AckedMarkError{Dir: s.dir, Err: err}
	}
	if err := f.Close(); err != nil {
		return &AckedMarkError{Dir: s.dir, Err: err}
	}
	return nil
}

// readableEnd reads a segment and returns the end of its clean prefix.
func (s *walShard) readableEnd(segID uint64) (int64, error) {
	f, err := s.fs.Open(filepath.Join(s.dir, segmentFilename(segID)))
	if err != nil {
		return 0, &RecoveryError{SegmentID: segID, Err: err}
	}
	seg := &segment{
		f:         f,
		id:        segID,
		dir:       s.dir,
		blockSize: s.opts.blockSize,
		blockBuf:  make([]byte, s.opts.blockSize),
	}
	_, _, err = seg.ReadAll()
	if err = errors.Join(err, f.Close()); err != nil {
		return 0, &RecoveryError{SegmentID: segID, Err: err}
	}
	return seg.dataEnd, nil
}

// AckedMarkError reports a failure to read or write a WAL shard's
// acknowledged mark. A failed write is fail-stop, like a failed flush.
type AckedMarkError struct {
	// Dir is the WAL shard directory the mark belongs to.
	Dir string
	// Err is the underlying cause.
	Err error
}

// Error names the shard directory and the cause.
func (e *AckedMarkError) Error() string {
	return "waldb: acknowledged mark of " + e.Dir + ": " + e.Err.Error()
}

// Unwrap returns the underlying cause.
func (e *AckedMarkError) Unwrap() error { return e.Err }
