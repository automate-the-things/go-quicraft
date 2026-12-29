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
	"errors"
	"log/slog"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// The membership fold.
//
// The membership is a fold over a gapless prefix of the committed log. Its end
// is the fold marker, Peer.configFoldedThrough: every config entry from the
// fold's base up to and including the marker has been offered to the
// membership, in order and once, and nothing above it has. The marker is never
// above the commit index.
//
// Two methods write the membership and the marker, and nothing else does:
//
//   - advanceConfigFold moves the marker forward. It always starts at
//     marker + 1, takes entries from a committed batch where the batch has
//     them and reads the rest from the log, and stops at the first entry it
//     cannot get. A "compacted" read is a gap like any other.
//   - rebaseConfigFold replaces both, at construction and when a snapshot is
//     adopted.
//
// Config changes the log only PROVES committed (a config change followed by a
// later one in the same log: a leader accepts the second only after the first
// was applied) count for a campaign and nowhere else. They go into a campaign
// view, a copy of the membership from which raft's voting maps are built until
// the fold catches up with it. The commit index is never raised from the
// proof: after a quorum-loss import an old tail can prove a change committed
// by the old voters only, and a replica that applied it would acknowledge an
// entry the new leader does not have.

// campaignView is the membership a campaign runs on: the fold's membership
// with the proven config changes in (commit index, through] applied.
type campaignView struct {
	m       *membership
	through uint64
}

// configFoldBase returns the index the fold starts above at construction: the
// snapshot's index when the recovered membership is the snapshot's, otherwise
// the membership's ConfigChangeID (zero for the bootstrap entry, so the fold
// starts at index 1). It is never above the commit index.
func configFoldBase(ms proto.Membership, logReader LogReader, committed uint64) uint64 {
	base := ms.ConfigChangeID
	if ss := logReader.Snapshot(); ss.Index > 0 && ss.Membership.ConfigChangeID == ms.ConfigChangeID {
		base = ss.Index
	}
	return min(base, committed)
}

// rebaseConfigFold replaces the membership and the fold marker, and drops a
// campaign view. The caller mirrors the result into raft (syncRaftRemotes).
func (p *Peer) rebaseConfigFold(m *membership, index uint64) {
	p.membership = m
	p.configFoldedThrough = index
	p.view = nil
	p.latest.rebase(index)
	p.publishMembership()
	p.configFoldedPub.Store(index)
}

// advanceConfigFold folds committed config entries in (marker, to] into the
// membership, taking them from batch where it holds them and from the log
// otherwise. It reports whether the marker reached to. A gap it cannot read
// stops it there, with the marker below the gap and no error. The error is a
// configuration fault (an entry that does not decode, a wire version outside
// this build's window, a membership the raft mirror cannot hold); it is also
// stored, so the engine fails the shard.
//
// to is never above the commit index: a larger to is cut to it and the fold
// reports itself incomplete. The membership is published once, at the end,
// and then the marker.
func (p *Peer) advanceConfigFold(to uint64, batch []proto.Entry) (bool, error) {
	complete := true
	if c := p.r.log.committed; to > c {
		to = c
		complete = false
	}
	changed := false
	var fault error
	stalled := false
	for low := p.configFoldedThrough + 1; low <= to && fault == nil && !stalled; low = p.configFoldedThrough + 1 {
		entries, ok := p.configFoldEntries(low, to, batch)
		if !ok {
			p.configFoldReadFailed = true
			complete = false
			break
		}
		for i := range entries {
			if entries[i].Index != p.configFoldedThrough+1 {
				// A reader that answers out of order is a gap, not an
				// answer: folding it would skip or repeat entries, and a
				// marker that does not move would never end this loop.
				complete = false
				stalled = true
				break
			}
			m, applied, err := p.applyConfigEntry(p.membership, entries[i])
			if err != nil {
				// Stop at the faulty entry, not past it: everything above it
				// is defined relative to a membership this replica cannot build.
				fault = err
				break
			}
			if applied {
				p.membership = m
				changed = true
			}
			p.configFoldedThrough = entries[i].Index
		}
	}
	if fault != nil {
		complete = false
		p.storeConfigFault(fault)
	}
	p.latest.foldedThrough(p.configFoldedThrough)
	if changed {
		p.publishMembership()
		if err := p.syncRaftRemotes(); err != nil && fault == nil {
			fault = err
		}
		p.clearJoiningIfKnown()
	}
	// Cleared only once the marker reaches the commit index. A pass that
	// stopped below the fold target (configFoldTarget), on a good read or a
	// stalled one, has not caught up; and while a batch is in flight the
	// target (processed) can sit below the index that failed. A fold reads
	// no further than the commit index, so a marker at it has read the
	// failed index, and it is never below the target.
	if p.configFoldedThrough >= p.r.log.committed {
		p.configFoldReadFailed = false
	}
	p.configFoldedPub.Store(p.configFoldedThrough)
	if p.view != nil && p.configFoldedThrough >= p.view.through {
		if err := p.dropCampaignView(); err != nil && fault == nil {
			fault = err
		}
	}
	return complete, fault
}

// configFoldEntries returns the entries from low on, up to to at most: from
// batch when it holds low, otherwise from the log, stopping below the batch so
// the batch is used for what it holds. false means low could not be read.
func (p *Peer) configFoldEntries(low, to uint64, batch []proto.Entry) ([]proto.Entry, bool) {
	if n := len(batch); n > 0 {
		first, last := batch[0].Index, batch[n-1].Index
		if low >= first && low <= last && batch[low-first].Index == low {
			return batch[low-first : min(to, last)-first+1], true
		}
		if low < first && first <= to {
			to = first - 1
		}
	}
	// Bounded in bytes as well as in entries: limitEntrySize always returns
	// at least one entry, so the bound cannot stall the fold.
	entries, err := p.r.log.entries(low, to+1, p.r.maxReplicationPayload)
	if err != nil || len(entries) == 0 || entries[0].Index != low {
		slog.Debug("config fold stopped at an unread entry",
			"shard", p.shardID,
			"replica", p.replicaID,
			"low", low,
			"to", to,
			"error", err,
		)
		return nil, false
	}
	return entries, true
}

// configFoldTarget is the index every fold path outside Commit folds to (the
// heartbeat retry, the requested Tick, the campaign resolver). While a batch
// is in flight (commitInFlight: handed out, not yet through Commit or
// discarded) it is log.processed, the last index handed to Commit and
// finished there: the batch is folded by its own Commit, and folding it here
// first would move the marker past what the apply path has been given. With
// nothing in flight no entry above processed has been handed out, so it is
// the commit index.
func (p *Peer) configFoldTarget() uint64 {
	if p.commitInFlight {
		return p.r.log.processed
	}
	return p.r.log.committed
}

// resolveStaleStartupConfig is the campaign gate's configuration check, called
// from startElection and handleTimeoutNow and nowhere else. It reports whether
// this replica may campaign at this timeout:
//
//  1. no stored configuration fault;
//  2. the fold reaches the commit index. While a batch is in flight
//     (commitInFlight) it folds no further than log.processed, the last index
//     handed to Commit and finished there, as every fold path does: the
//     batch is folded by its own Commit. The committed entries above the fold
//     marker are then checked read-only for a configuration fault
//     (scanConfigFaultAbove), and the campaign is refused until that Commit,
//     or the engine's DiscardCommitInFlight, ends the batch. With nothing in
//     flight no entry above processed has been handed out, so the fold goes
//     to the commit index and the campaign never waits on apply progress;
//  3. the proof scan reads the whole tail above it;
//  4. the campaign view, if the tail proves changes committed, is built.
//
// Each step that fails refuses this campaign only; the caller tries again at
// the next timeout. A fault found on the way is stored, so the engine fails
// the shard without a commit.
func (p *Peer) resolveStaleStartupConfig() bool {
	p.campaignAwaitsBatch = false
	// The timeout is when a tail that could not be read is tried again. The
	// campaign does not depend on the result.
	p.latest.catchUp()
	if p.configFault != nil {
		p.log().Error("configuration fault: refusing to campaign on a voting set "+
			"this replica cannot reconstruct",
			"shard", p.shardID,
			"replica", p.replicaID,
			"error", p.configFault,
		)
		return false
	}
	complete, err := p.advanceConfigFold(p.configFoldTarget(), nil)
	if err != nil {
		p.log().Error("configuration tail holds an undecodable committed config entry: "+
			"refusing to campaign on a configuration this replica cannot reconstruct",
			"shard", p.shardID,
			"replica", p.replicaID,
			"folded_through", p.configFoldedThrough,
			"stale_through", p.r.log.committed,
			"error", err,
		)
		return false
	}
	if !complete {
		p.log().Warn("configuration tail unresolved: refusing to campaign against a "+
			"possibly superseded voting set",
			"shard", p.shardID,
			"replica", p.replicaID,
			"folded_through", p.configFoldedThrough,
			"stale_through", p.r.log.committed,
			"config_change_id", p.membership.configChangeID,
		)
		return false
	}
	if p.configFoldedThrough < p.r.log.committed {
		// Only with a batch in flight: the fold stopped at processed and the
		// batch's own Commit folds the rest.
		if err := p.scanConfigFaultAbove(p.r.log.committed); err != nil {
			p.log().Error("committed configuration tail above processed holds a fault: "+
				"refusing to campaign on a voting set this replica cannot reconstruct",
				"shard", p.shardID,
				"replica", p.replicaID,
				"folded_through", p.configFoldedThrough,
				"processed", p.r.log.processed,
				"committed", p.r.log.committed,
				"error", err,
			)
			return false
		}
		p.log().Warn("committed entries in a batch not yet through Commit: refusing "+
			"to campaign against a voting set they may change",
			"shard", p.shardID,
			"replica", p.replicaID,
			"folded_through", p.configFoldedThrough,
			"processed", p.r.log.processed,
			"committed", p.r.log.committed,
		)
		p.campaignAwaitsBatch = p.commitInFlight
		return false
	}
	proven, ok := p.provenCommittedConfigIndex()
	if !ok {
		p.log().Warn("configuration proof scan incomplete: refusing to campaign "+
			"against a possibly superseded voting set",
			"shard", p.shardID,
			"replica", p.replicaID,
			"folded_through", p.configFoldedThrough,
		)
		return false
	}
	if err := p.buildCampaignView(proven); err != nil {
		p.log().Warn("campaign view not built: refusing to campaign",
			"shard", p.shardID,
			"replica", p.replicaID,
			"proven_through", proven,
			"error", err,
		)
		return false
	}
	return true
}

// scanConfigFaultAbove replays the committed config entries above the fold
// marker through through on a copy of the membership, read-only: the fold
// marker, the membership and raft's remotes stay as they are, since entries
// above processed are folded by the Commit that takes them. It stores and
// returns the configuration fault the fold would find there, so a campaign is
// refused and the engine fails the shard at once rather than after that
// Commit. A read that stops short is not a fault: the caller refuses the
// campaign while committed is above processed anyway.
func (p *Peer) scanConfigFaultAbove(through uint64) error {
	if through <= p.configFoldedThrough {
		return nil
	}
	m := p.newMembership(p.membership.snapshot().toProto())
	for low := p.configFoldedThrough + 1; low <= through; {
		entries, err := p.r.log.entries(low, through+1, p.r.maxReplicationPayload)
		// A read that stops short is not a configuration fault.
		readable := err == nil && len(entries) > 0 && entries[0].Index == low
		if !readable {
			return nil
		}
		for i := range entries {
			if entries[i].Index != low {
				return nil
			}
			next, _, err := p.applyConfigEntry(m, entries[i])
			if err == nil {
				// The fold finds an oversized voting set when it mirrors
				// the membership; the scan mirrors nothing, so it asks the
				// same capacity check directly.
				err = p.checkVotingCapacity(next)
			}
			if err != nil {
				p.storeConfigFault(err)
				return err
			}
			m = next
			low++
		}
	}
	return nil
}

// errViewUnread is buildCampaignView's answer when the proven range could not
// be read. It is not a fault: the next timeout tries again.
var errViewUnread = errors.New("raft: proven config range unreadable")

// buildCampaignView builds the campaign view for proven changes through
// proven, and mirrors it into raft. With nothing proven it drops a view and
// mirrors the membership. Every campaign builds its view anew.
func (p *Peer) buildCampaignView(proven uint64) error {
	if proven <= p.configFoldedThrough {
		if p.view != nil {
			return p.dropCampaignView()
		}
		return nil
	}
	m := p.newMembership(p.membership.snapshot().toProto())
	for low := p.configFoldedThrough + 1; low <= proven; {
		entries, err := p.r.log.entries(low, proven+1, p.r.maxReplicationPayload)
		if err != nil || len(entries) == 0 || entries[0].Index != low {
			if p.view != nil {
				if derr := p.dropCampaignView(); derr != nil {
					return derr
				}
			}
			return errViewUnread
		}
		for i := range entries {
			next, _, err := p.applyConfigEntry(m, entries[i])
			if err != nil {
				p.storeConfigFault(err)
				return err
			}
			m = next
		}
		low = entries[len(entries)-1].Index + 1
	}
	p.view = &campaignView{m: m, through: proven}
	return p.syncRaftRemotes()
}

// dropCampaignView drops the campaign view and mirrors the membership into
// raft again.
func (p *Peer) dropCampaignView() error {
	p.view = nil
	return p.syncRaftRemotes()
}

// dropViewOnReplacedLog drops the campaign view when the log at or below its
// last index was replaced since the last step. Only a follower's log is
// replaced, so a view never changes during an election.
func (p *Peer) dropViewOnReplacedLog() error {
	from := p.r.log.takeReplaced()
	if from == 0 || p.view == nil || from > p.view.through {
		return nil
	}
	return p.dropCampaignView()
}

// storeConfigFault records the first configuration fault; a later one never
// replaces it.
func (p *Peer) storeConfigFault(err error) {
	if p.configFault == nil {
		p.configFault = err
	}
}

// ConfigFoldedThrough returns the fold marker as last published. Safe from any
// goroutine. Read it BEFORE GetMembership: the step worker publishes the
// membership first and the marker second, so the membership read afterwards is
// at least as new as the marker says.
func (p *Peer) ConfigFoldedThrough() uint64 {
	return p.configFoldedPub.Load()
}
