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

import "github.com/jeremyhahn/go-quicraft/pkg/proto"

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
