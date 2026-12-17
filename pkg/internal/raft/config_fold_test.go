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
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// applyMembershipEntry is the test-only form of the single-entry apply the
// tests were written against: it applies e to the peer's membership through
// applyConfigEntry and keeps the result. It moves no fold marker and mirrors
// nothing into raft, as the function it stands in for did not.
func (p *Peer) applyMembershipEntry(e proto.Entry) (bool, error) {
	m, applied, err := p.applyConfigEntry(p.membership, e)
	if err != nil {
		return false, err
	}
	p.membership = m
	return applied, nil
}

// configStaleThrough is the test-only stand-in for the removed staleness
// watermark. The membership is current when the fold marker has reached the
// commit index; otherwise it is behind through the commit index, which is
// what the watermark recorded.
func (p *Peer) configStaleThrough() uint64 {
	if p.configFoldedThrough < p.r.log.committed {
		return p.r.log.committed
	}
	return 0
}

// commitInLog puts batch into the peer's log and commits through its last
// entry, as a replica that folds a batch has it: any index between the log's
// last entry and the batch is filled with an empty application entry of the
// batch's first term, so the fold reads a gapless committed log below the
// batch. It returns batch so a test can pass it straight to the fold.
func commitInLog(t *testing.T, p *Peer, batch ...proto.Entry) []proto.Entry {
	t.Helper()
	if len(batch) == 0 {
		return batch
	}
	first, last := batch[0].Index, batch[len(batch)-1].Index
	if first <= p.r.log.committed {
		t.Fatalf("fixture: batch starts at %d, at or below the commit index %d",
			first, p.r.log.committed)
	}
	var fill []proto.Entry
	for i := p.r.log.lastIndex() + 1; i < first; i++ {
		fill = append(fill, proto.Entry{Index: i, Term: batch[0].Term})
	}
	p.r.log.append(append(fill, batch...))
	p.r.log.commitTo(last)
	return batch
}
