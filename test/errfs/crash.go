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

package errfs

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
)

// ErrCrashed is the cause every operation reports after Crash: the modelled
// machine lost power, and nothing more reaches its files until a new FS is
// opened on them.
var ErrCrashed = errors.New("errfs: crashed")

// crashState is the power-loss model behind TrackCrash and Crash. While on,
// every write through the ErrorFS records, by path, the pre-image of the
// bytes it overwrites below the file's last synced size, and every new file
// it creates is noted until its directory is synced. A successful sync of a
// file through ANY handle makes that file's writes durable; a successful
// sync of a directory makes the entries created in it durable. Crash then
// undoes everything not made durable: unsynced bytes revert, unsynced growth
// is cut, and files whose directory entry was never synced vanish.
//
// Renames and removals are applied to the bookkeeping but not reverted by
// Crash: the model covers file data and file creation, which is what the
// WAL's durability argument rests on.
type crashState struct {
	// on enables recording; set by TrackCrash before the writes to model.
	on atomic.Bool
	// crashed is set by Crash; tick then fails every operation.
	crashed atomic.Bool

	// gate keeps every state-changing operation whole on one side of Crash:
	// operations hold its read side for their duration, Crash its write side.
	gate sync.RWMutex

	// mu guards files and created.
	mu sync.Mutex
	// files holds, per path, the writes since its last successful sync.
	files map[string]*crashFile
	// created holds the files created since their directory's last sync.
	created map[string]struct{}
}

// crashFile is one path's unsynced state.
type crashFile struct {
	// baseSize is the file's size before its first unsynced change: Crash
	// truncates back to it.
	baseSize int64
	// journal holds the pre-images of unsynced writes below baseSize, in
	// write order.
	journal []undoRecord
	// broken is set when a pre-image could not be captured: Crash then
	// reports the loss as unmodellable instead of guessing.
	broken bool
}

// TrackCrash turns on the power-loss model for every later operation (see
// crashState) and returns the receiver for chaining. Call it before the
// writes whose durability a test examines with Crash.
func (efs *ErrorFS) TrackCrash() *ErrorFS {
	efs.crash.mu.Lock()
	if efs.crash.files == nil {
		efs.crash.files = make(map[string]*crashFile)
		efs.crash.created = make(map[string]struct{})
	}
	efs.crash.mu.Unlock()
	efs.crash.on.Store(true)
	return efs
}

// Crash models a power loss at this instant: every write not made durable
// by a sync is undone on the underlying files, every file whose directory
// entry was never synced is removed, and from then on every operation
// through this ErrorFS, and the files it opened, fails with ErrCrashed. A
// test reopens the files through a new FS to see what survived. Crash
// without TrackCrash only fails later operations. A non-nil error means the
// loss could not be applied as modelled, and the test must fail.
func (efs *ErrorFS) Crash() error {
	c := &efs.crash
	c.gate.Lock()
	defer c.gate.Unlock()
	c.crashed.Store(true)

	c.mu.Lock()
	defer c.mu.Unlock()
	var first error
	keep := func(err error) {
		if err != nil && first == nil {
			first = err
		}
	}
	for name := range c.created {
		delete(c.files, name)
		if err := efs.delegate.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
			keep(&LossReplayError{Stage: "remove " + name, Err: err})
		}
	}
	for name, cf := range c.files {
		keep(efs.revert(name, cf))
	}
	c.files = make(map[string]*crashFile)
	c.created = make(map[string]struct{})
	return first
}

// revert undoes one path's unsynced writes on the underlying file and syncs
// the result, so the loss outlives the test process's page cache.
func (efs *ErrorFS) revert(name string, cf *crashFile) error {
	if cf.broken {
		return &LossReplayError{Stage: "capture " + name, Err: errUndoIncomplete}
	}
	f, err := efs.delegate.OpenFile(name, os.O_RDWR, 0)
	if err != nil {
		return &LossReplayError{Stage: "open " + name, Err: err}
	}
	for i := len(cf.journal) - 1; i >= 0; i-- {
		rec := cf.journal[i]
		if _, wErr := f.WriteAt(rec.pre, rec.off); wErr != nil {
			_ = f.Close()
			return &LossReplayError{Stage: "restore " + name, Err: wErr}
		}
	}
	if tErr := f.Truncate(cf.baseSize); tErr != nil {
		_ = f.Close()
		return &LossReplayError{Stage: "truncate " + name, Err: tErr}
	}
	if sErr := f.Sync(); sErr != nil {
		_ = f.Close()
		return &LossReplayError{Stage: "sync " + name, Err: sErr}
	}
	if cErr := f.Close(); cErr != nil {
		return &LossReplayError{Stage: "close " + name, Err: cErr}
	}
	return nil
}

// gate takes the read side of the crash gate when the model is on and
// returns its release; a no-op otherwise.
func (efs *ErrorFS) gate() func() {
	if !efs.crash.on.Load() {
		return func() {}
	}
	efs.crash.gate.RLock()
	return efs.crash.gate.RUnlock
}

// crashFileLocked returns name's unsynced state, registering it with the
// file's current size as its base on first use. c.mu must be held.
func (ef *ErrorFile) crashFileLocked() *crashFile {
	c := &ef.efs.crash
	cf := c.files[ef.name]
	if cf == nil {
		cf = &crashFile{}
		if fi, err := ef.delegate.Stat(); err != nil {
			cf.broken = true
		} else {
			cf.baseSize = fi.Size()
		}
		c.files[ef.name] = cf
	}
	return cf
}

// crashRecord notes a change of n bytes at off: the file is registered as
// unsynced, and the pre-image of the part below its base size is kept.
func (ef *ErrorFile) crashRecord(off int64, n int) {
	if !ef.efs.crash.on.Load() {
		return
	}
	c := &ef.efs.crash
	c.mu.Lock()
	defer c.mu.Unlock()
	cf := ef.crashFileLocked()
	if cf.broken || n <= 0 {
		return
	}
	if off < 0 {
		cf.broken = true
		return
	}
	overlap := cf.baseSize - off
	if overlap <= 0 {
		return
	}
	if overlap > int64(n) {
		overlap = int64(n)
	}
	pre := make([]byte, overlap)
	if _, err := ef.delegate.ReadAt(pre, off); err != nil && !errors.Is(err, io.EOF) {
		cf.broken = true
		return
	}
	cf.journal = append(cf.journal, undoRecord{off: off, pre: pre})
}

// crashRecordAtCursor is crashRecord at the file's current offset.
func (ef *ErrorFile) crashRecordAtCursor(n int) {
	if !ef.efs.crash.on.Load() {
		return
	}
	off, err := ef.delegate.Seek(0, io.SeekCurrent)
	if err != nil {
		off = -1
	}
	ef.crashRecord(off, n)
}

// crashRecordTruncate notes a truncation to size: the bytes it cuts below
// the base size are kept so Crash can restore them.
func (ef *ErrorFile) crashRecordTruncate(size int64) {
	if !ef.efs.crash.on.Load() {
		return
	}
	fi, err := ef.delegate.Stat()
	if err != nil {
		ef.crashRecord(-1, 1)
		return
	}
	cut := fi.Size() - size
	if cut <= 0 {
		ef.crashRecord(size, 0)
		return
	}
	ef.crashRecord(size, int(cut))
}

// crashSynced makes name's writes durable and, when name is a directory,
// the entries created in it.
func (efs *ErrorFS) crashSynced(name string) {
	if !efs.crash.on.Load() {
		return
	}
	c := &efs.crash
	c.mu.Lock()
	defer c.mu.Unlock()
	dir := filepath.Clean(name)
	delete(c.files, dir)
	for created := range c.created {
		if filepath.Dir(created) == dir {
			delete(c.created, created)
		}
	}
}

// crashCreated notes a file created by OpenFile.
func (efs *ErrorFS) crashCreated(name string) {
	c := &efs.crash
	c.mu.Lock()
	defer c.mu.Unlock()
	c.created[filepath.Clean(name)] = struct{}{}
}

// crashRenamed moves oldpath's bookkeeping to newpath.
func (efs *ErrorFS) crashRenamed(oldpath, newpath string) {
	if !efs.crash.on.Load() {
		return
	}
	c := &efs.crash
	c.mu.Lock()
	defer c.mu.Unlock()
	oldKey, newKey := filepath.Clean(oldpath), filepath.Clean(newpath)
	if cf, ok := c.files[oldKey]; ok {
		delete(c.files, oldKey)
		c.files[newKey] = cf
	}
	if _, ok := c.created[oldKey]; ok {
		delete(c.created, oldKey)
		c.created[newKey] = struct{}{}
	}
}

// crashRemoved drops name's bookkeeping.
func (efs *ErrorFS) crashRemoved(name string) {
	if !efs.crash.on.Load() {
		return
	}
	c := &efs.crash
	c.mu.Lock()
	defer c.mu.Unlock()
	key := filepath.Clean(name)
	delete(c.files, key)
	delete(c.created, key)
}
