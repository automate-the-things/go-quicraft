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

package raft

import (
	"bytes"
	"errors"
	"log/slog"
	"slices"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// errLatestConfigUnread says that the log has not been read to its end, so
// its latest configuration is unknown. It is not a fault: the next election
// timeout reads on.
var errLatestConfigUnread = errors.New("raft: latest configuration unknown: log not read to its end")

// latestConfig is the latest configuration in this replica's log, committed or
// not (Raft thesis 4.1, p. 35): the committed configuration (Peer.membership)
// with every config entry above its fold marker applied, in log order, through
// the last index. It is kept beside the committed one and never changes it.
//
//   - raftLog.append moves it (appended), on a leader and a follower alike. An
//     append that replaces a tail first falls back to what remains of the log.
//   - advanceConfigFold tells it that the marker moved (rebase): the entries
//     the committed configuration took over are no longer applied by it.
//   - rebaseConfigFold gives it a new base, at construction and when a
//     snapshot is adopted (rebase).
//   - catchUp reads what the log holds above it, at construction and at an
//     election timeout.
//
// Raft makes no decision on it yet. All of it is owned by the step worker. A
// raft without a Peer has none, so the methods the log calls accept nil.
type latestConfig struct {
	p *Peer

	// m is the configuration. It shares no map with Peer.membership.
	m *membership

	// through is the last index m covers. It is below the log's last index
	// while the log could not be read to its end, and m is then not the
	// latest configuration.
	through uint64

	// tail holds a copy of every config entry in (fold marker, through], in
	// log order. A fallback builds m from it and so reads no log.
	tail []proto.Entry

	// unusable is why the config entry at unusableAt cannot be used: it does
	// not decode, its wire version is outside this build's window, or it
	// makes more than maxVotingMembers voting members. No entry above it is
	// applied. nil when every entry was usable.
	unusable   error
	unusableAt uint64
}

// current returns the latest configuration. The error is errLatestConfigUnread
// while the log has not been read to its end, and otherwise the reason one of
// its config entries cannot be used.
func (c *latestConfig) current() (*membership, error) {
	if c.through != c.p.r.log.lastIndex() {
		return nil, errLatestConfigUnread
	}
	if c.unusable != nil {
		return nil, c.unusable
	}
	return c.m, nil
}

// appended follows entries that enter the log at entries[0].Index and replace
// everything from there on. hasConfig reports whether one of them is a config
// entry; without one only the covered index moves.
func (c *latestConfig) appended(entries []proto.Entry, hasConfig bool) {
	if c == nil {
		return
	}
	if first := entries[0].Index; first <= c.through {
		c.fallBack(first)
	}
	if entries[0].Index != c.through+1 {
		// Entries below these are still unread. catchUp reads these after
		// them.
		return
	}
	if !hasConfig {
		c.through = entries[len(entries)-1].Index
		return
	}
	c.fold(entries)
}

// fallBack removes the entries from index on. The committed configuration is
// always a valid base for what remains, because committed entries are never
// replaced.
func (c *latestConfig) fallBack(index uint64) {
	c.through = index - 1
	keep := len(c.tail)
	for keep > 0 && c.tail[keep-1].Index >= index {
		keep--
	}
	if keep == len(c.tail) {
		return
	}
	c.tail = slices.Delete(c.tail, keep, len(c.tail))
	c.rebuild()
}

// fold applies entries, which continue at through+1. It stops at an entry
// that is out of order, which a misbehaving store can answer, and reports
// whether it took them all.
func (c *latestConfig) fold(entries []proto.Entry) bool {
	for i := range entries {
		if entries[i].Index != c.through+1 {
			return false
		}
		if isConfigEntry(entries[i].Type) {
			e := entries[i]
			e.Cmd = bytes.Clone(e.Cmd)
			c.tail = append(c.tail, e)
			c.apply(e)
		}
		c.through++
	}
	return true
}

// apply applies one config entry to m by the rules of the committed fold.
func (c *latestConfig) apply(e proto.Entry) {
	if c.unusable != nil {
		return
	}
	m, _, err := c.p.applyConfigEntry(c.m, e)
	if err == nil && m.numVotingMembers() > maxVotingMembers {
		err = ErrTooManyVotingMembers
	}
	if err != nil {
		c.unusable, c.unusableAt = err, e.Index
		return
	}
	c.m = m
}

// rebuild builds m from the committed configuration and tail.
func (c *latestConfig) rebuild() {
	c.m = c.p.newMembership(c.p.membership.snapshot().toProto())
	c.unusable, c.unusableAt = nil, 0
	for i := range c.tail {
		c.apply(c.tail[i])
	}
}

// foldedThrough follows the fold marker after the committed fold moved it.
// The entries at or below the marker are part of the committed configuration
// now and leave tail; m has them already. Only when the fold read past what m
// covers, or took over an entry m could not use, is m built again.
func (c *latestConfig) foldedThrough(marker uint64) {
	if c == nil {
		return
	}
	c.dropFolded(marker)
	if c.through < marker || (c.unusable != nil && c.unusableAt <= marker) {
		c.through = max(c.through, marker)
		c.rebuild()
	}
}

// rebase follows a replaced committed configuration, which holds the log
// through marker. Config entries the log still holds above the marker stay in
// force; a snapshot that replaced the log leaves none.
func (c *latestConfig) rebase(marker uint64) {
	if c == nil {
		return
	}
	last := c.p.r.log.lastIndex()
	c.dropFolded(marker)
	c.tail = slices.DeleteFunc(c.tail, func(e proto.Entry) bool { return e.Index > last })
	c.through = max(min(c.through, last), marker)
	c.rebuild()
}

// dropFolded removes the entries at or below marker from tail.
func (c *latestConfig) dropFolded(marker uint64) {
	n := 0
	for n < len(c.tail) && c.tail[n].Index <= marker {
		n++
	}
	if n > 0 {
		c.tail = slices.Delete(c.tail, 0, n)
	}
}

// catchUp reads the log from the last covered index to its end. A read that
// fails leaves the configuration unknown and ends the pass; what was read
// before it is kept, and the next pass goes on from there.
func (c *latestConfig) catchUp() {
	if c == nil {
		return
	}
	l := c.p.r.log
	for last := l.lastIndex(); c.through < last; {
		low := c.through + 1
		entries, err := l.entries(low, last+1, c.p.r.maxReplicationPayload)
		if err != nil || len(entries) == 0 || !c.fold(entries) {
			slog.Debug("latest configuration unknown: log not read to its end",
				"shard", c.p.shardID,
				"replica", c.p.replicaID,
				"low", low,
				"covered_through", c.through,
				"last", last,
				"error", err,
			)
			return
		}
	}
}

// isConfigEntry reports whether an entry of type t carries a configuration.
func isConfigEntry(t uint64) bool {
	t &= proto.EntryTypeMask
	return t == proto.EntryConfigChange || t == proto.EntryInitialMembership
}
