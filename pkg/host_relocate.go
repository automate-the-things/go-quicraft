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
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// RelocateResult is what Host.RelocateReplica did.
type RelocateResult struct {
	// Changed reports whether a relocation record was written. False means
	// the records already named the requested directory, or the replica has
	// never started on this host.
	Changed bool
	// PreviousDataDir is the DataDir the bootstrap record stated before the
	// call ("" selects the tree under NodeHostDir); for a replica without a
	// bootstrap record, the DataDir whose tree holds its recorded snapshot.
	PreviousDataDir string
	// PreviousSnapshotPath is the snapshot path recorded before the call,
	// "" when no snapshot is recorded.
	PreviousSnapshotPath string
	// SnapshotPath is the snapshot path recorded after the call, "" when no
	// snapshot is recorded.
	SnapshotPath string
}

// RelocateReplicaError is returned by Host.RelocateReplica when the new
// directory cannot be checked or does not qualify. Err is the cause:
// ErrRelocateStale for a directory without the recorded snapshot,
// ErrInvalidOperation for a path that cannot be used, or the filesystem or
// integrity error that stopped the check.
type RelocateReplicaError struct {
	// ShardID is the shard of the replica.
	ShardID uint64
	// ReplicaID is the replica whose directory was to change.
	ReplicaID uint64
	// Op names the step that failed.
	Op string
	// Path is the file or directory the step looked at.
	Path string
	// Err is the cause.
	Err error
}

// Error returns a human-readable description.
func (e *RelocateReplicaError) Error() string {
	return fmt.Sprintf("quicraft: RelocateReplica of shard %d replica %d: %s %q: %v",
		e.ShardID, e.ReplicaID, e.Op, e.Path, e.Err)
}

// Unwrap returns the cause.
func (e *RelocateReplicaError) Unwrap() error { return e.Err }

// SnapshotOutsideDataDirError is returned by StartShard when the replica's
// recorded snapshot lies in another replica snapshot directory than the one
// the Config selects on this host, for example after the replica's
// directory was copied to a new place or NodeHostDir was renamed. A start
// would otherwise read the snapshot from the old directory while writing new
// ones to the new directory. Call Host.RelocateReplica with the new
// directory first. It matches ErrInvalidOperation under errors.Is.
type SnapshotOutsideDataDirError struct {
	// ShardID is the shard whose start was refused.
	ShardID uint64
	// ReplicaID is the replica whose start was refused.
	ReplicaID uint64
	// RecordedDir is the replica snapshot directory the snapshot record
	// names.
	RecordedDir string
	// ConfiguredDir is the replica snapshot directory the Config selects.
	ConfiguredDir string
}

// Error returns a human-readable description.
func (e *SnapshotOutsideDataDirError) Error() string {
	return fmt.Sprintf(
		"quicraft: shard %d replica %d: recorded snapshot lies in %q, not in %q selected by the Config; call Host.RelocateReplica with the new DataDir before starting",
		e.ShardID, e.ReplicaID, e.RecordedDir, e.ConfiguredDir)
}

// Is reports whether target is ErrInvalidOperation.
func (e *SnapshotOutsideDataDirError) Is(target error) bool {
	return target == ErrInvalidOperation
}

// refuseSnapshotOutsideDataDir returns *SnapshotOutsideDataDirError when
// the snapshot record of a replica with a bootstrap record lies in another
// replica snapshot directory than dataDir selects. It accepts the same text,
// the same directory on disk under two names, and a recorded path in no
// layout this host creates that lies inside the shard's snapshot tree; a
// recorded path in no layout outside that tree is refused. It looks up the identity of both
// directories and opens no file in either.
func (h *Host) refuseSnapshotOutsideDataDir(shardID, replicaID uint64, dataDir string) error {
	ss, err := h.logdb.GetSnapshot(shardID, replicaID)
	if errors.Is(err, logdb.ErrNoSnapshot) {
		return nil
	}
	if err != nil {
		return err
	}
	baseDir := shardSnapshotBaseDir(h.cfg.NodeHostDir, dataDir, shardID)
	recordedDir, inLayout := replicaSnapshotDirFromRecord(ss.Filepath, shardID, replicaID)
	if !inLayout {
		return h.refuseUnknownLayoutOutside(shardID, replicaID, dataDir, ss.Filepath)
	}
	configuredDir := engine.ReplicaSnapshotDir(baseDir, shardID, replicaID)
	if recordedDir == configuredDir {
		return nil
	}
	same, err := h.sameDirectory(recordedDir, configuredDir)
	if err != nil {
		return err
	}
	if same {
		return nil
	}
	return &SnapshotOutsideDataDirError{
		ShardID:       shardID,
		ReplicaID:     replicaID,
		RecordedDir:   recordedDir,
		ConfiguredDir: configuredDir,
	}
}

// refuseUnknownLayoutOutside returns *SnapshotOutsideDataDirError for a
// recorded snapshot path in no layout this release writes that does not lie
// inside the shard's snapshot tree under dataDir: anything else lies outside
// the configured directory as far as this host can tell. A path inside that
// tree, and an empty one, are accepted as before. StartShard applies it to
// both record forms, and RelocateReplica answers "Unchanged" only where it
// accepts.
func (h *Host) refuseUnknownLayoutOutside(shardID, replicaID uint64, dataDir, recordedPath string) error {
	baseDir := shardSnapshotBaseDir(h.cfg.NodeHostDir, dataDir, shardID)
	if recordedPath == "" {
		return nil
	}
	// Absolute paths are compared: the record may have been written under a
	// relative NodeHostDir and read under its absolute name, or the reverse.
	recordedAbs, baseAbs, err := absolutePair(recordedPath, baseDir)
	if err == nil && pathWithin(recordedAbs, baseAbs) {
		return nil
	}
	return &SnapshotOutsideDataDirError{
		ShardID:       shardID,
		ReplicaID:     replicaID,
		RecordedDir:   filepath.Clean(recordedPath),
		ConfiguredDir: baseDir,
	}
}

// sameDirectory reports whether a and b both exist and are one directory on
// disk. A missing directory is not the same as anything; any other lookup
// error is returned, so the caller refuses rather than guesses.
func (h *Host) sameDirectory(a, b string) (bool, error) {
	ai, err := h.snapshotFsys().Stat(a)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	bi, err := h.snapshotFsys().Stat(b)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return os.SameFile(ai, bi), nil
}

// RelocateReplica records that a stopped replica continues under dataDir,
// with the same replica ID, identity and membership. dataDir has the meaning
// of Config.DataDir: "" selects the tree under this host's NodeHostDir.
//
// The caller first copies the replica's directory, and keeps the old one
// until the replica has started and caught up: RelocateReplica deletes
// nothing there except decrypt scratch files. It checks that the new tree
// holds the recorded snapshot with the checks a start makes and with the
// same content as the original (ErrRelocateStale if not; ErrInvalidOperation
// if the original is gone), waits for an epoch purge in progress, flushes
// the copy, every new directory above it and, where the new path passes
// symbolic links, the directories down to the first link, those that hold the
// links and those above their targets, and then writes one durable log record that changes the recorded
// DataDir and snapshot path together. A directory that cannot be flushed
// refuses the call. A crash leaves either the old or the new directory
// recorded, never both.
//
// The call is a no-op (Changed false) when the replica never started on
// this host, or when the records already name dataDir and its tree, so it
// may be made before every start. Even then a path to the replica's files with
// more than 40 symbolic links, or with a link cycle, is refused. A replica that joined before joins were
// recorded has a snapshot record and no bootstrap record: its snapshot path
// moves alone. A loaded, stopping or closing replica is
// refused, as are a retired one, a pending RemoveData, a running import, a
// relative dataDir, a missing dataDir, old and new trees or roots (the
// DataDir, or with none the NodeHostDir) that lie one inside the other, one
// snapshot tree under two roots, a new tree that links to an old root, into it
// or through it, and a new path of more than 40 symbolic links. Directories are compared by name and on disk, so a
// symbolic link does not hide one; a second name of the old root itself is
// accepted, and then there is no old directory to remove.
func (h *Host) RelocateReplica(shardID, replicaID uint64, dataDir string) (RelocateResult, error) {
	h.admitMu.RLock()
	if h.closed.Load() {
		h.admitMu.RUnlock()
		return RelocateResult{}, ErrClosed
	}
	h.removeDataWG.Add(1)
	h.admitMu.RUnlock()
	defer h.removeDataWG.Done()
	if h.logdb == nil {
		return RelocateResult{}, ErrInvalidOperation
	}

	// The import lock is the one StartShard and RemoveData hold, so no start,
	// removal or import interleaves with the checks and the switch.
	releaseImportLock, idle := h.tryAcquireImportLock(shardID)
	if !idle {
		if _, starting := h.startingShards.Load(shardID); starting {
			return RelocateResult{}, ErrShardNotReady
		}
		return RelocateResult{}, ErrImportInProgress
	}
	defer releaseImportLock()
	// The arguments and the records are checked first, under the import lock
	// alone: a refusal or an "Unchanged" answer writes nothing, so it does
	// not wait for an epoch purge of another shard (plan 1706, R3).
	if err := h.checkRelocateArguments(shardID, replicaID, dataDir); err != nil {
		return RelocateResult{}, err
	}
	if _, result, done, err := h.planRelocate(shardID, replicaID, dataDir); err != nil || done {
		return result, err
	}
	// An epoch purge in progress may have captured this replica at its old
	// directory; it ends before the record moves, and no purge starts until
	// the call returns, when a scan reads the new path from the LogDB. The
	// wait ends when Close starts (plan 1706, R3): a purge whose barrier
	// provider blocks until the engine stops must not hold the call, and
	// with it removeDataWG, past Close.
	if h.engine != nil {
		ctx, cancel := contextUntilClosed(h.closeStartC)
		release, err := h.engine.HoldSnapshotPurge(ctx)
		cancel()
		if err != nil {
			return RelocateResult{}, fmt.Errorf("quicraft: relocate shard %d replica %d: waiting for the epoch purge lock: %w (%w)",
				shardID, replicaID, ErrClosed, err)
		}
		defer release()
	}
	// The plan is read again under the purge lock, and only that plan is
	// applied.
	p, result, done, err := h.planRelocate(shardID, replicaID, dataDir)
	if err != nil || done {
		return result, err
	}
	return h.applyRelocate(p, result)
}

// relocatePlan is what RelocateReplica has read and computed before the
// switch: the recorded paths and the replica directories in both trees.
type relocatePlan struct {
	shardID         uint64
	replicaID       uint64
	dataDir         string
	previousDataDir string
	ss              logdb.Snapshot
	hasBoot         bool
	hasSnapshot     bool
	nodeHostDir     string // this host's NodeHostDir
	oldReplicaDir   string
	newReplicaDir   string
}

// refuse returns the RelocateReplicaError for the plan's replica.
func (p *relocatePlan) refuse(op, path string, err error) error {
	return &RelocateReplicaError{ShardID: p.shardID, ReplicaID: p.replicaID, Op: op, Path: path, Err: err}
}

// livePaths returns the paths the replica runs on after the switch: its new
// replica directory and the files of its recorded snapshot in the new tree.
// newSnapshotDir is where that snapshot lies there, "" without one.
func (p *relocatePlan) livePaths(newSnapshotDir string) []string {
	live := []string{p.newReplicaDir}
	if newSnapshotDir != "" {
		live = append(live, filepath.Join(newSnapshotDir, "snapshot.dat"), filepath.Join(newSnapshotDir, "snapshot.meta"))
	}
	return live
}

// checkRelocateArguments refuses a loaded or retired replica, with an empty
// dataDir a NodeHostDir with too many links, a pending RemoveData and a relative
// dataDir, in that order. The links come before the removal record because its
// lookup goes through NodeHostDir.
func (h *Host) checkRelocateArguments(shardID, replicaID uint64, dataDir string) error {
	if err := h.refuseLoadedReplica(shardID, replicaID); err != nil {
		return err
	}
	if err := h.refuseRetiredReplica(shardID, replicaID); err != nil {
		return err
	}
	if dataDir == "" {
		p := &relocatePlan{shardID: shardID, replicaID: replicaID}
		if err := p.refuseTooManyLinks(relocateRoot(h.cfg.NodeHostDir, dataDir)); err != nil {
			return err
		}
	}
	if _, pending, err := h.readRemoveDataIntent(shardID, replicaID); err != nil {
		return err
	} else if pending {
		return &RelocateReplicaError{ShardID: shardID, ReplicaID: replicaID,
			Op: "pending RemoveData", Path: dataDir, Err: ErrInvalidOperation}
	}
	if dataDir != "" && !filepath.IsAbs(dataDir) {
		return &RelocateReplicaError{ShardID: shardID, ReplicaID: replicaID,
			Op: "relative DataDir", Path: dataDir, Err: ErrInvalidOperation}
	}
	return nil
}

// planRelocate reads the recorded bootstrap and snapshot and computes the
// replica directories. done is true when nothing is to change; result is
// then the one to return. Before it answers so, it refuses requested paths with
// too many links; for a move checkRelocateTrees does.
func (h *Host) planRelocate(shardID, replicaID uint64, dataDir string) (*relocatePlan, RelocateResult, bool, error) {
	bs, hasBoot, err := h.logdb.GetBootstrap(shardID, replicaID)
	if err != nil {
		return nil, RelocateResult{}, true, err
	}
	ss, err := h.logdb.GetSnapshot(shardID, replicaID)
	if err != nil && !errors.Is(err, logdb.ErrNoSnapshot) {
		return nil, RelocateResult{}, true, err
	}
	hasSnapshot := err == nil && ss.Filepath != ""
	p := &relocatePlan{
		shardID:     shardID,
		replicaID:   replicaID,
		dataDir:     dataDir,
		ss:          ss,
		hasBoot:     hasBoot,
		hasSnapshot: hasSnapshot,
		nodeHostDir: h.cfg.NodeHostDir,
		newReplicaDir: engine.ReplicaSnapshotDir(
			shardSnapshotBaseDir(h.cfg.NodeHostDir, dataDir, shardID), shardID, replicaID),
	}
	if !hasBoot && !hasSnapshot {
		// Nothing is recorded, so nothing is written: the call only ever
		// writes to the log the replica's records already live in. A new
		// tree that holds a snapshot of this replica while the log holds no
		// record of it means the host was opened on another log (an empty
		// or a foreign WALDir): refuse rather than answer "Unchanged", since
		// the start would run the replica without its log.
		if err := p.refuseTooManyLinks(p.newReplicaDir); err != nil {
			return nil, RelocateResult{}, true, err
		}
		snapDir, found, scanErr := replicaSnapshotOnDisk(p.newReplicaDir)
		if scanErr != nil {
			return nil, RelocateResult{}, true, p.refuse("scan the new tree for snapshots", p.newReplicaDir, scanErr)
		}
		if found {
			return nil, RelocateResult{}, true, p.refuse("snapshot of a replica this log has no record of", snapDir,
				fmt.Errorf("%w: the host's log holds no record of the replica; open the host on the WALDir that holds its records", ErrInvalidOperation))
		}
		// StartShard makes its own checks.
		return nil, RelocateResult{}, true, nil
	}
	var result RelocateResult
	if hasSnapshot {
		result.PreviousSnapshotPath = ss.Filepath
		result.SnapshotPath = ss.Filepath
		recordedDir, inLayout := replicaSnapshotDirFromRecord(ss.Filepath, shardID, replicaID)
		if !inLayout {
			if hasBoot && bs.DataDir != dataDir {
				return nil, RelocateResult{}, true, p.refuse("recorded snapshot path in no replica layout", ss.Filepath, ErrInvalidOperation)
			}
			// "Unchanged" only where StartShard accepts such a record: inside
			// the shard's snapshot tree under dataDir, for both record forms.
			if outside := h.refuseUnknownLayoutOutside(shardID, replicaID, dataDir, ss.Filepath); outside != nil {
				return nil, RelocateResult{}, true, p.refuse("recorded snapshot path outside the shard's snapshot tree",
					ss.Filepath, fmt.Errorf("%w: %w", ErrInvalidOperation, outside))
			}
			if err := p.checkLinks(ss.Filepath); err != nil {
				return nil, RelocateResult{}, true, err
			}
			result.PreviousDataDir = bs.DataDir
			return nil, result, true, nil
		}
		p.oldReplicaDir = recordedDir
	}
	if hasBoot {
		p.previousDataDir = bs.DataDir
		if !hasSnapshot {
			p.oldReplicaDir = engine.ReplicaSnapshotDir(
				shardSnapshotBaseDir(h.cfg.NodeHostDir, bs.DataDir, shardID), shardID, replicaID)
		}
	} else {
		// A replica that joined before joins were recorded has no bootstrap
		// record: the DataDir it ran under is the one whose layout holds its
		// snapshot record, which StartShard compares the requested tree with.
		p.previousDataDir = h.dataDirOfReplicaSnapshotDir(p.oldReplicaDir)
	}
	result.PreviousDataDir = p.previousDataDir
	if (!hasBoot || p.previousDataDir == dataDir) && p.oldReplicaDir == p.newReplicaDir {
		// The recorded snapshot already lies in the new tree.
		if err := p.checkLinks(ss.Filepath); err != nil {
			return nil, RelocateResult{}, true, err
		}
		return nil, result, true, nil
	}
	return p, result, false, nil
}

// refuseTooManyLinks refuses new paths that lookupDirectories refuses for their
// links: more than maxRelocateLinks, or a cycle. It comes before the first
// lookup by the operating system, whose own limit gives another error. Any
// other failure is left to the lookups that follow, which name their step.
func (p *relocatePlan) refuseTooManyLinks(paths ...string) error {
	for _, path := range paths {
		if _, _, _, err := lookupDirectories(path); errors.Is(err, ErrInvalidOperation) {
			return p.refuse("follow the links of the new path", path, err)
		}
	}
	return nil
}

// checkLinks refuses too many links on the way to the requested root and to the
// paths the replica runs on under it. newSnapshotDir is where its snapshot lies
// there, "" without one.
func (p *relocatePlan) checkLinks(newSnapshotDir string) error {
	return p.refuseTooManyLinks(append([]string{relocateRoot(p.nodeHostDir, p.dataDir)}, p.livePaths(newSnapshotDir)...)...)
}

// checkRelocateTrees refuses a new path with too many links, a new root that is
// missing or not a directory, and a new tree that would not outlive the removal
// of an old directory. newSnapshotDir is where the recorded snapshot must lie in
// the new tree, "" without one.
func (h *Host) checkRelocateTrees(p *relocatePlan, newRoot, newSnapshotDir string) error {
	if err := p.checkLinks(newSnapshotDir); err != nil {
		return err
	}
	live := p.livePaths(newSnapshotDir)
	if info, err := h.snapshotFsys().Stat(newRoot); err != nil {
		return p.refuse("stat new directory", newRoot, err)
	} else if !info.IsDir() {
		return p.refuse("new directory is not a directory", newRoot, ErrInvalidOperation)
	}
	// The trees are the DataDirs the two replica directories lie in.
	newTree := filepath.Dir(filepath.Dir(filepath.Dir(p.newReplicaDir)))
	oldTree := filepath.Dir(filepath.Dir(filepath.Dir(p.oldReplicaDir)))
	if !p.hasBoot && p.dataDir != "" {
		sameTree, err := h.oneDirectory(oldTree, newTree)
		if err != nil {
			return p.refuse("compare old and new trees", newTree, err)
		}
		if sameTree {
			// One directory under two names, and no recorded DataDir the call
			// could change: the old root would only be inferred from the tree,
			// where snapshots/ gives its parent even if the replica ran with
			// snapshots/ itself as its DataDir.
			return nil
		}
	}
	if err := h.checkOldRoot(p, p.oldRoot(), oldTree, newRoot, newTree, live); err != nil || !p.hasBoot {
		return err
	}
	// The DataDir of the bootstrap record ("" is this host's NodeHostDir) is an
	// old directory too when the snapshot lies in another: the records of an
	// earlier release can name two.
	return h.checkOldRoot(p, relocateRoot(h.cfg.NodeHostDir, p.previousDataDir),
		filepath.Dir(shardSnapshotBaseDir(h.cfg.NodeHostDir, p.previousDataDir, p.shardID)), newRoot, newTree, live)
}

// checkOldRoot refuses a move after which removing oldRoot, the directory
// that holds the snapshot tree oldTree, would remove what the replica then
// runs on: live, paths in newTree under newRoot. The caller removes oldRoot
// whole once the replica has caught up. Paths are compared by text and on disk
// (directoryWithin): the caller may name the old directory through a symbolic
// link or, where case does not matter, in other case.
func (h *Host) checkOldRoot(p *relocatePlan, oldRoot, oldTree, newRoot, newTree string, live []string) error {
	if nested, err := h.directoriesNest(oldTree, newTree); err != nil {
		return p.refuse("compare old and new trees", newTree, err)
	} else if nested {
		return p.refuse("old and new trees nest", newTree, ErrInvalidOperation)
	}
	if nested, err := h.directoriesNest(oldRoot, newRoot); err != nil {
		return p.refuse("compare old and new directories", newRoot, err)
	} else if nested {
		return p.refuse("old and new directories nest", newRoot, ErrInvalidOperation)
	}
	// One root under two names is accepted: the records change their spelling
	// of one directory, nothing was copied and there is no old directory to
	// remove.
	if sameRoot, err := h.oneDirectory(oldRoot, newRoot); err != nil {
		return p.refuse("compare old and new directories", newRoot, err)
	} else if sameRoot {
		return nil
	}
	// One tree under two roots is not: between a NodeHostDir and its own
	// snapshots/ as DataDir the data stays where it is, and removing the old
	// root would remove it. The roots nest then, unless snapshots/ is a link
	// or a mount of a directory elsewhere.
	if sameTree, err := h.oneDirectory(oldTree, newTree); err != nil {
		return p.refuse("compare old and new trees", newTree, err)
	} else if sameTree {
		return p.refuse("old and new directories hold one snapshot tree", newRoot, ErrInvalidOperation)
	}
	// Roots that lie apart can still share data, through a link in the new
	// tree that leads to the old root itself or into it, and a link that
	// passes through the old root to a place outside breaks with it.
	for _, path := range live {
		if same, err := h.oneDirectory(path, oldRoot); err != nil {
			return p.refuse("compare new tree and old directory", path, err)
		} else if same {
			return p.refuse("new tree leads to the old directory", path, ErrInvalidOperation)
		}
		if within, err := h.directoryWithin(path, oldRoot, true); err != nil {
			return p.refuse("compare new tree and old directory", path, err)
		} else if within {
			return p.refuse("new tree leads into the old directory", path, ErrInvalidOperation)
		}
	}
	return nil
}

// oneDirectory reports whether a and b name one directory, by text (it may be
// gone) or on disk.
func (h *Host) oneDirectory(a, b string) (bool, error) {
	absA, absB, err := absolutePair(a, b)
	if err != nil {
		return false, err
	}
	if absA == absB {
		return true, nil
	}
	return h.sameDirectory(absA, absB)
}

// directoriesNest reports whether the old or the new directory lies strictly
// inside the other, or the path of the new one passes through the old one. The
// reverse, an old path that only passes a link standing in the new directory or
// a second name of the new directory, is no nesting: nothing of the new path
// depends on the old directory.
func (h *Host) directoriesNest(oldDir, newDir string) (bool, error) {
	if within, err := h.directoryWithin(oldDir, newDir, false); err != nil || within {
		return within, err
	}
	return h.directoryWithin(newDir, oldDir, true)
}

// directoryWithin reports whether inner lies strictly below outer, by text or
// on disk. The directories looked at on disk are those above the directory inner
// leads to; a second name of outer that inner only passes on the way to a
// directory elsewhere does not count. With everyHop they are those above the
// text of inner and all those lookupDirectories meets while it follows each
// symbolic link of inner, so a link inside outer that leads out of it counts:
// whether a name on the way to inner is looked up in outer under any name, and
// removing outer takes inner away. A second name of outer itself does not lie
// below it, whatever links it passes. A directory that does not exist is passed
// over, so an outer that is gone holds nothing and an inner not yet made is
// judged by the directories that exist on the way to it; any other lookup error
// is returned, so the caller refuses rather than guesses. A mount of a directory inside outer at
// another place is not recognised: nothing above the mount leads to outer.
func (h *Host) directoryWithin(inner, outer string, everyHop bool) (bool, error) {
	// A relative NodeHostDir against an absolute DataDir is otherwise never
	// nested.
	inner, outer, err := absolutePair(inner, outer)
	if err != nil {
		return false, err
	}
	if pathWithin(inner, outer) {
		return true, nil
	}
	outerInfo, err := h.snapshotFsys().Stat(outer)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	isOuter := func(dir string) (bool, error) {
		info, err := h.snapshotFsys().Stat(dir)
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return err == nil && os.SameFile(info, outerInfo), err
	}
	if everyHop {
		for dir := inner; dir != filepath.Dir(dir); {
			dir = filepath.Dir(dir)
			if found, err := isOuter(dir); err != nil || found {
				return found, err
			}
		}
	}
	if same, err := isOuter(inner); err != nil || same {
		return false, err
	}
	dirs, _, end, err := lookupDirectories(inner)
	if err != nil {
		return false, err
	}
	if !everyHop {
		dirs = nil
		for dir := end; dir != filepath.Dir(dir); {
			dir = filepath.Dir(dir)
			dirs = append(dirs, dir)
		}
	}
	for _, dir := range dirs {
		if found, err := isOuter(dir); err != nil || found {
			return found, err
		}
	}
	return false, nil
}

// maxRelocateLinks is how many symbolic links lookupDirectories follows on one
// path, as many as Linux does.
const maxRelocateLinks = 40

// lookupDirectories follows path name by name as the operating system does and
// returns every directory a name is looked up in, in that order, each by its
// path without symbolic links. A link sends the walk on to its target, from the
// directory that holds the link when the target is relative. linked is the tail
// of dirs that starts with the directory holding the first link, empty without
// one. end is what path leads to, itself a path without symbolic links. The walk
// ends at the first name that does not exist, and end is then that name in the
// directory it was looked up in. A name that exists and is not a directory ends
// it with syscall.ENOTDIR while any part of the path remains, be it "..", "." or
// a separator, so links behind it are neither followed nor counted. More than
// maxRelocateLinks links are refused with ErrInvalidOperation; any other lookup
// error is returned.
func lookupDirectories(path string) (dirs, linked []string, end string, err error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, nil, "", err
	}
	const sep = string(filepath.Separator)
	dir := filepath.VolumeName(abs) + sep
	rest := strings.TrimPrefix(abs, dir)
	firstLink, links := -1, 0
	for rest != "" {
		var name string
		name, rest, _ = strings.Cut(rest, sep)
		if name == "" || name == "." {
			continue
		}
		dirs = append(dirs, dir)
		if name == ".." {
			dir = filepath.Dir(dir)
			continue
		}
		next := filepath.Join(dir, name)
		info, err := os.Lstat(next)
		if errors.Is(err, fs.ErrNotExist) {
			dir = next
			break
		}
		if err != nil {
			return nil, nil, "", err
		}
		if info.Mode()&fs.ModeSymlink == 0 {
			if rest != "" && !info.IsDir() {
				// A Windows junction is no directory to Lstat, so Stat decides.
				if at, err := os.Stat(next); err == nil && !at.IsDir() {
					return nil, nil, "", &fs.PathError{Op: "lookup", Path: next, Err: syscall.ENOTDIR}
				}
			}
			dir = next
			continue
		}
		if links++; links > maxRelocateLinks {
			return nil, nil, "", fmt.Errorf("%w: more than %d symbolic links on the way to %s",
				ErrInvalidOperation, maxRelocateLinks, path)
		}
		if firstLink < 0 {
			firstLink = len(dirs) - 1
		}
		target, err := os.Readlink(next)
		if err != nil {
			return nil, nil, "", err
		}
		target = filepath.FromSlash(target)
		if filepath.IsAbs(target) {
			dir = filepath.VolumeName(target) + sep
			target = strings.TrimPrefix(target, dir)
		}
		// The target is not cleaned: a ".." in it is taken from where the
		// names before it lead.
		rest = target + sep + rest
	}
	if firstLink < 0 {
		return dirs, nil, dir, nil
	}
	return dirs, dirs[firstLink:], dir, nil
}

// absolutePair returns a and b as absolute paths, so that pathWithin
// compares them on one footing.
func absolutePair(a, b string) (string, string, error) {
	absA, err := filepath.Abs(a)
	if err != nil {
		return "", "", err
	}
	absB, err := filepath.Abs(b)
	if err != nil {
		return "", "", err
	}
	return absA, absB, nil
}

// oldRoot returns the directory the replica's data lay in before the call
// (plan 1706, R8): with a snapshot record, the root of the tree that holds
// the recorded snapshot (its DataDir, or the NodeHostDir holding snapshots/);
// without one, the recorded DataDir. The snapshot decides, not the
// bootstrap: in the repair of split records the bootstrap names B while the
// snapshot is still in A, and B may have just been recreated, so B as the
// anchor would leave B's own entry unsynced. A DataDir a bootstrap record
// names that holds the recorded snapshot is that root itself, whatever its
// name. A replica recorded without a bootstrap (LD, LE) has no recorded
// DataDir: its previous DataDir is inferred from the tree, and a tree named
// snapshots/ that is not the current host's may be the original NodeHostDir's
// (LE after the caller moved the NodeHostDir), so the root is derived from the
// tree as for any snapshot, and a tree named snapshots/ gives its parent.
// A replica with a bootstrap record, DataDir "" and no snapshot has its old
// tree derived from this host's NodeHostDir, so that is its root: a DataDir
// inside it would be removed with it.
func (p *relocatePlan) oldRoot() string {
	if p.hasBoot && p.previousDataDir != "" {
		// Absolute paths are compared: the snapshot may be recorded under a
		// relative NodeHostDir and the DataDir under its absolute name.
		replicaAbs, dataAbs, err := absolutePair(p.oldReplicaDir, p.previousDataDir)
		if !p.hasSnapshot || (err == nil && pathWithin(replicaAbs, dataAbs)) {
			return filepath.Clean(p.previousDataDir)
		}
	}
	if p.hasSnapshot {
		tree := filepath.Dir(filepath.Dir(filepath.Dir(p.oldReplicaDir)))
		if filepath.Base(tree) != "snapshots" {
			return tree
		}
		return filepath.Dir(tree)
	}
	return filepath.Clean(p.nodeHostDir)
}

// applyRelocate checks the new tree and the snapshot in it, then writes the
// one flushed record that changes both paths.
func (h *Host) applyRelocate(p *relocatePlan, result RelocateResult) (RelocateResult, error) {
	newRoot := relocateRoot(h.cfg.NodeHostDir, p.dataDir)
	newSnapshotPath := ""
	if p.hasSnapshot {
		rel, err := filepath.Rel(p.oldReplicaDir, filepath.Clean(p.ss.Filepath))
		if err != nil {
			return RelocateResult{}, p.refuse("locate snapshot in new tree", p.ss.Filepath, err)
		}
		newSnapshotPath = filepath.Join(p.newReplicaDir, rel)
	}
	if err := h.checkRelocateTrees(p, newRoot, newSnapshotPath); err != nil {
		return RelocateResult{}, err
	}

	if p.hasSnapshot {
		if err := h.checkRelocatedSnapshot(p.shardID, p.replicaID, newSnapshotPath, newRoot, p.oldRoot(), p.ss); err != nil {
			return RelocateResult{}, err
		}
		if err := h.matchRecordedSnapshot(p, newSnapshotPath); err != nil {
			return RelocateResult{}, err
		}
	} else {
		// Without a snapshot the record names the new root alone: it, the
		// directories below it on the way to a link of the replica directory,
		// and every directory above it up to the one it shares with the old
		// root, are made durable first. With DataDir "" the old root is this host's
		// NodeHostDir, which may have been created under a new directory just
		// before the host opened: what lies above it is not known to be
		// durable, so it is no anchor and the flush goes to the filesystem root.
		anchor := ""
		if p.previousDataDir != "" {
			anchor = p.oldRoot()
		}
		if dir, err := syncRootToFirstLink(h.snapshotFsys(), newRoot, p.newReplicaDir); err != nil {
			return RelocateResult{}, p.refuse("sync new directory", dir, err)
		}
		if dir, err := syncRelocateAncestors(h.snapshotFsys(), newRoot, anchor); err != nil {
			return RelocateResult{}, p.refuse("sync new directory's ancestors", dir, err)
		}
	}

	// The flushes above go by the text of the paths. Where a path passes a
	// link, the entry of the link and the way to its target count too.
	if dir, err := syncLinkedDirectories(h.snapshotFsys(), p.livePaths(newSnapshotPath)); err != nil {
		return RelocateResult{}, p.refuse("sync directories of a linked path", dir, err)
	}

	// The switch: one record, flushed, changes both paths.
	if err := h.logdb.RelocateNode(p.shardID, p.replicaID, p.dataDir, newSnapshotPath); err != nil {
		return RelocateResult{}, err
	}
	result.Changed = true
	result.SnapshotPath = newSnapshotPath

	// A plaintext scratch file orphaned in the old tree is the only thing
	// removed there.
	if p.oldReplicaDir != p.newReplicaDir {
		engine.SweepStaleDecryptTmpTree(filepath.Dir(filepath.Dir(p.oldReplicaDir)), p.shardID, p.replicaID)
	}
	h.logger.Info("replica relocated",
		"shard_id", p.shardID,
		"replica_id", p.replicaID,
		"previous_data_dir", p.previousDataDir,
		"data_dir", p.dataDir,
		"previous_snapshot", result.PreviousSnapshotPath,
		"snapshot", newSnapshotPath)
	return result, nil
}

// checkRelocatedSnapshot verifies the recorded snapshot at its new path with
// the checks a start makes (its stored hash and the recorded size), then
// flushes its files and every directory from it up to root, so the record
// written next never names a copy a crash can still lose.
func (h *Host) checkRelocatedSnapshot(shardID, replicaID uint64, snapshotDir, root, oldRoot string, ss logdb.Snapshot) error {
	refuse := func(op, path string, err error) error {
		return &RelocateReplicaError{ShardID: shardID, ReplicaID: replicaID, Op: op, Path: path, Err: err}
	}
	dataPath := filepath.Join(snapshotDir, "snapshot.dat")
	if _, err := h.snapshotFsys().Stat(dataPath); errors.Is(err, fs.ErrNotExist) {
		return refuse("find recorded snapshot", dataPath, ErrRelocateStale)
	} else if err != nil {
		return refuse("stat snapshot", dataPath, err)
	}
	if err := engine.VerifySnapshotArtifact(snapshotDir, dataPath); err != nil {
		return refuse("verify snapshot", dataPath, err)
	}
	if err := engine.VerifySnapshotFileSize(dataPath, ss.FileSize); err != nil {
		return refuse("verify snapshot size", dataPath, err)
	}
	// The checks above hold the file to its own meta and length only; a
	// reused directory can hold another, consistent snapshot of the same
	// index and size. The meta's identity and epoch must be the ones the log
	// records.
	metaPath := filepath.Join(snapshotDir, "snapshot.meta")
	m, err := readReencryptSourceMeta(h.snapshotFsys(), dataPath, dataPath)
	switch {
	case err != nil:
		return refuse("read snapshot meta", metaPath, err)
	case !m.present:
		return refuse("read snapshot meta", metaPath, fmt.Errorf("%w: no snapshot.meta", ErrRelocateStale))
	case m.err != nil:
		return refuse("read snapshot meta", metaPath, m.err)
	case m.meta.Index != ss.Index || m.meta.Term != ss.Term ||
		m.meta.ShardID != shardID || m.meta.ReplicaID != replicaID:
		return refuse("match snapshot to its record", metaPath, fmt.Errorf(
			"%w: snapshot.meta names shard %d replica %d index %d term %d, the log records index %d term %d",
			ErrRelocateStale, m.meta.ShardID, m.meta.ReplicaID, m.meta.Index, m.meta.Term, ss.Index, ss.Term))
	case !m.meta.EpochRecorded || m.meta.Epoch < ss.Epoch:
		// Once the replica is loaded the purge-floor scan reads this epoch
		// alone and keeps no key below it; the digest comparison with the
		// original cannot catch a value both copies share. A save records
		// its artifact's epoch, and a rebuild of a lost artifact keeps the
		// record and its older epoch, so the meta's is never below it.
		return refuse("match snapshot to its record", metaPath, fmt.Errorf(
			"%w: snapshot.meta names epoch %d (recorded %t), below the epoch %d the log records",
			ErrRelocateStale, m.meta.Epoch, m.meta.EpochRecorded, ss.Epoch))
	}
	// The meta's epoch must not exceed any frame's: the purge floor would
	// then retire a key the frames need (record <= meta <= every frame keeps
	// each frame's key both while the replica is stopped and once it runs).
	if m.meta.Epoch > 0 {
		if err := h.checkFrameEpochs(dataPath, m.meta.Epoch); err != nil {
			return refuse("match snapshot to its record", dataPath, err)
		}
	}
	for _, name := range []string{dataPath, filepath.Join(snapshotDir, "snapshot.meta")} {
		if err := h.syncFile(name); err != nil {
			return refuse("sync snapshot file", name, err)
		}
	}
	if err := syncDirChain(h.snapshotFsys(), snapshotDir, root); err != nil {
		return refuse("sync snapshot directories", snapshotDir, err)
	}
	// The new DataDir (or, without one, the new NodeHostDir), and directories
	// above it, may have been created just before the call: each entry is durable only once the directory holding
	// it is synced, and the record is about to point into them.
	if dir, err := syncRelocateAncestors(h.snapshotFsys(), root, oldRoot); err != nil {
		return refuse("sync new directory's ancestors", dir, err)
	}
	return nil
}

// syncRootToFirstLink syncs newRoot and, where the way from it to replicaDir
// passes a symbolic link, every directory below it down to the one that holds
// the first link, deepest first: each holds the entry of the next. The
// directory that holds the link is left to syncLinkedDirectories unless it is
// newRoot. Where the first link lies above newRoot, syncLinkedDirectories covers
// everything from there on and newRoot alone is synced here. It returns the
// directory whose sync failed, or the path that could not be followed.
func syncRootToFirstLink(fsys snapshotFS, newRoot, replicaDir string) (string, error) {
	root, err := filepath.Abs(newRoot)
	if err != nil {
		return newRoot, err
	}
	_, linked, _, err := lookupDirectories(replicaDir)
	if err != nil {
		return replicaDir, err
	}
	dir := root
	// Up to the first link the walk goes by the text of the path, so a
	// directory below root there is reached through root.
	if len(linked) > 0 && pathWithin(linked[0], root) {
		dir = filepath.Dir(linked[0])
	}
	for {
		if err := syncDir(fsys, dir); err != nil || dir == root {
			return dir, err
		}
		dir = filepath.Dir(dir)
	}
}

// syncLinkedDirectories syncs the directories on the way to paths that a walk
// by the text of the path misses or reaches only through a link: for each path
// with a symbolic link, every directory lookupDirectories meets from the one
// that holds the first link on, the last first and each once. They hold the
// entry of every link and of every directory on the way to its target, up to
// the filesystem root for an absolute target. None is left out because the old
// path passes it too: nothing shows that the entry of a link in the old path
// was ever flushed. The directories before the first link are synced by the
// caller before: those above the new root by syncRelocateAncestors, those from
// it on by checkRelocatedSnapshot or, without a snapshot, syncRootToFirstLink.
// A path without links needs no sync here. It returns the directory whose sync
// failed, or the path that could not be followed.
func syncLinkedDirectories(fsys snapshotFS, paths []string) (string, error) {
	synced := make(map[string]bool)
	for _, path := range paths {
		_, linked, _, err := lookupDirectories(path)
		if err != nil {
			return path, err
		}
		for _, dir := range slices.Backward(linked) {
			if synced[dir] {
				continue
			}
			if err := syncDir(fsys, dir); err != nil {
				return dir, err
			}
			synced[dir] = true
		}
	}
	return "", nil
}

// syncRelocateAncestors syncs every directory above root by the text of its
// path, deepest first, up to and including the deepest one that also holds
// oldRoot, or up to the filesystem root when oldRoot is "". What it leaves out
// are the directories above that shared one: the original tree the records
// name exists durably before the call and is reached through the same entries.
// That holds for plain directories only; from the first symbolic link of the
// new path on, syncLinkedDirectories leaves nothing out. NodeHostDir is no such anchor: without
// a DataDir the new root is a NodeHostDir copied just before the host opened.
// It returns the directory whose sync failed.
func syncRelocateAncestors(fsys snapshotFS, root, oldRoot string) (string, error) {
	anchor := ""
	if oldRoot != "" {
		abs, err := filepath.Abs(oldRoot)
		if err != nil {
			return oldRoot, err
		}
		anchor = abs
	}
	dir, err := filepath.Abs(root)
	if err != nil {
		return root, err
	}
	for anchor == "" || (dir != anchor && !pathWithin(anchor, dir)) {
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", nil
		}
		if err := syncDir(fsys, parent); err != nil {
			return parent, err
		}
		dir = parent
	}
	return "", nil
}

// matchRecordedSnapshot refuses a copy whose snapshot.dat or snapshot.meta
// differs from the recorded one's. Coordinates, size and the copy's own stored hash cannot
// tell two snapshots of the same index and size apart, and the log records
// no content digest: the recorded snapshot, which the caller keeps until the
// replica has started and caught up, is the authority. A recorded snapshot
// that cannot be read refuses the relocation.
func (h *Host) matchRecordedSnapshot(p *relocatePlan, newSnapshotDir string) error {
	// snapshot.meta carries the encryption epoch the purge floor trusts,
	// which the data file's digest does not cover.
	for _, name := range []string{"snapshot.dat", "snapshot.meta"} {
		recorded := filepath.Join(filepath.Clean(p.ss.Filepath), name)
		relocated := filepath.Join(newSnapshotDir, name)
		want, err := h.fileDigest(recorded)
		if err != nil {
			return p.refuse("read recorded snapshot", recorded, fmt.Errorf(
				"%w: the original directory is kept until the relocated replica has started and caught up: %w",
				ErrInvalidOperation, err))
		}
		got, err := h.fileDigest(relocated)
		if err != nil {
			return p.refuse("read relocated snapshot", relocated, err)
		}
		if !bytes.Equal(got, want) {
			return p.refuse("match snapshot to the recorded one", relocated, fmt.Errorf(
				"%w: its content differs from the recorded snapshot %s", ErrRelocateStale, recorded))
		}
	}
	return nil
}

// fileDigest returns the SHA-256 of the named file, read through the host's
// snapshot filesystem.
func (h *Host) fileDigest(name string) ([]byte, error) {
	f, err := h.snapshotFsys().Open(name)
	if err != nil {
		return nil, err
	}
	d := sha256.New()
	_, copyErr := io.Copy(d, f)
	closeErr := f.Close()
	if copyErr != nil {
		return nil, copyErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	return d.Sum(nil), nil
}

// checkFrameEpochs refuses an encrypted snapshot.dat with a frame sealed
// under an epoch below metaEpoch, reading only the frame headers (no key).
// An unreadable or malformed frame refuses too.
func (h *Host) checkFrameEpochs(dataPath string, metaEpoch uint64) error {
	f, err := h.snapshotFsys().Open(dataPath)
	if err != nil {
		return fmt.Errorf("open snapshot to read its frame epochs: %w", err)
	}
	epochs, scanErr := snapshotFrameEpochs(f)
	closeErr := f.Close()
	if scanErr != nil {
		return fmt.Errorf("read the frame epochs of %s: %w", dataPath, scanErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close %s after reading its frame epochs: %w", dataPath, closeErr)
	}
	for _, e := range epochs {
		if e < metaEpoch {
			return fmt.Errorf("%w: a frame of %s is sealed under epoch %d, below the epoch %d its snapshot.meta names",
				ErrRelocateStale, dataPath, e, metaEpoch)
		}
	}
	return nil
}

// syncFile flushes the named file through the host's snapshot filesystem.
func (h *Host) syncFile(name string) error {
	f, err := h.snapshotFsys().Open(name)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// refuseLoadedReplica returns an error while the replica is loaded,
// stopping or closing on this host, as RemoveData does.
func (h *Host) refuseLoadedReplica(shardID, replicaID uint64) error {
	if v, loaded := h.nodes.Load(shardID); loaded {
		ns, ok := v.(*nodeState)
		if !ok {
			return &TypeAssertionError{Context: "RelocateReplica nodeState lookup", ExpectedType: "*nodeState", ActualValue: v}
		}
		if ns.replicaID == replicaID {
			if ns.stopped.Load() {
				return ErrShardNotReady
			}
			return &ShardNotStoppedError{ShardID: shardID, ReplicaID: replicaID}
		}
	}
	if v, closing := h.closingShards.Load(shardID); closing {
		if ns, ok := v.(*nodeState); ok && ns.replicaID == replicaID {
			return &ShardNotStoppedError{ShardID: shardID, ReplicaID: replicaID}
		}
	}
	return nil
}

// relocateRoot is the directory that must exist for dataDir: dataDir
// itself, or NodeHostDir for "".
func relocateRoot(nodeHostDir, dataDir string) string {
	if dataDir != "" {
		return filepath.Clean(dataDir)
	}
	return filepath.Clean(nodeHostDir)
}

// contextUntilClosed returns a context cancelled when closed closes (a nil
// closed never does) or when the returned cancel is called; cancel also ends
// the goroutine that watches closed.
func contextUntilClosed(closed <-chan struct{}) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		select {
		case <-closed:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// pathWithin reports whether inner lies strictly below outer, by text.
func pathWithin(inner, outer string) bool {
	rel, err := filepath.Rel(outer, inner)
	if err != nil || rel == "." {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// replicaSnapshotOnDisk reports the first snapshot directory
// (snapshot-<index>) in replicaDir. A missing replicaDir holds none; any other
// read error is returned, so a caller that refuses on a snapshot found refuses
// on an unreadable directory too.
func replicaSnapshotOnDisk(replicaDir string) (string, bool, error) {
	entries, err := os.ReadDir(replicaDir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("read replica snapshot directory %s: %w", replicaDir, err)
	}
	for _, e := range entries {
		name := e.Name()
		if !e.IsDir() || !strings.HasPrefix(name, "snapshot-") {
			continue
		}
		if _, perr := strconv.ParseUint(strings.TrimPrefix(name, "snapshot-"), 10, 64); perr == nil {
			return filepath.Join(replicaDir, name), true, nil
		}
	}
	return "", false, nil
}
