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

package proto

// State represents the persistent Raft hard state: the current term, the
// candidate voted for, the highest committed log index, and the vote window
// this replica may still owe a leader's read lease, and the log hold: the log
// position it must reach before it may vote or campaign again, and why. The
// wire format is exactly 56 bytes (7 fixed uint64 fields):
//
//	[Term:8][Vote:8][Commit:8][VoteWindow:8]
//	[LogHoldIndex:8][LogHoldTerm:8][LogHoldCause:8]
type State struct {
	// Term is the current Raft term.
	Term uint64
	// Vote is the candidate this node voted for in the current term.
	// Zero if no vote has been cast.
	Vote uint64
	// Commit is the highest log index known to be committed.
	Commit uint64
	// VoteWindow is the longest vote window, in nanoseconds, that this
	// replica may have promised in a heartbeat acknowledgement and not yet
	// outlived. A leader counts such an acknowledgement toward a read lease
	// on the promise that the replica helps elect no one else for that long;
	// the promise must survive a restart, including one into a configuration
	// that would promise less, so a restarted replica withholds its vote for
	// at least this long. Zero means nothing is owed.
	VoteWindow uint64
	// LogHoldIndex records that this replica's log fell behind what it may
	// already have acknowledged, so it must not vote or campaign until its
	// log reaches the index the hold names. It has three meanings:
	//
	//   - 0: not held.
	//   - math.MaxUint64: held, and the index to reach is not known yet.
	//   - any other value: held until the log reaches this index.
	//
	// The hold must survive a restart, so it is part of the hard state.
	LogHoldIndex uint64
	// LogHoldTerm is the term of the leader's entry at LogHoldIndex. Zero
	// when not held or when the target is not known yet.
	LogHoldTerm uint64
	// LogHoldCause records why the hold was set, one of the LogHoldCause
	// constants. Zero when not held.
	LogHoldCause uint64
}

// LogHoldCause values for State.LogHoldCause. Zero means not held. The values
// are on disk in the WAL state record, so they never change or get reused.
const (
	// LogHoldCauseCommitAboveLog: the commit index is above the log.
	LogHoldCauseCommitAboveLog uint64 = 1
	// LogHoldCauseAckMark: the log is below the acknowledged mark.
	LogHoldCauseAckMark uint64 = 2
	// LogHoldCauseEmptyDir: the data directory is empty.
	LogHoldCauseEmptyDir uint64 = 3
	// LogHoldCauseLeaderHeartbeat: a leader heartbeat named a commit above
	// the log.
	LogHoldCauseLeaderHeartbeat uint64 = 4
	// LogHoldCauseMarkMissing: the acknowledged mark is missing.
	LogHoldCauseMarkMissing uint64 = 5
)

// stateSize is the fixed wire format size: 7 uint64 fields = 56 bytes.
const stateSize = 7 * 8 // 56 bytes

// Size returns the marshaled size in bytes. Always returns stateSize (56).
func (s *State) Size() int {
	return stateSize
}

// MarshalTo writes the state into buf and returns bytes written.
// buf must be at least 56 bytes. Returns ErrBufferTooSmall if buf
// is too short.
func (s *State) MarshalTo(buf []byte) (int, error) {
	if len(buf) < stateSize {
		return 0, ErrBufferTooSmall
	}
	putUint64(buf[0:], s.Term)
	putUint64(buf[8:], s.Vote)
	putUint64(buf[16:], s.Commit)
	putUint64(buf[24:], s.VoteWindow)
	putUint64(buf[32:], s.LogHoldIndex)
	putUint64(buf[40:], s.LogHoldTerm)
	putUint64(buf[48:], s.LogHoldCause)
	return stateSize, nil
}

// UnmarshalFrom reads the state from buf and returns bytes consumed.
// Returns ErrBufferTooSmall on truncated input.
func (s *State) UnmarshalFrom(buf []byte) (int, error) {
	if len(buf) < stateSize {
		return 0, ErrBufferTooSmall
	}
	s.Term = getUint64(buf[0:])
	s.Vote = getUint64(buf[8:])
	s.Commit = getUint64(buf[16:])
	s.VoteWindow = getUint64(buf[24:])
	s.LogHoldIndex = getUint64(buf[32:])
	s.LogHoldTerm = getUint64(buf[40:])
	s.LogHoldCause = getUint64(buf[48:])
	return stateSize, nil
}

// IsEmpty returns true if the state contains all zero values,
// indicating no hard state has been persisted.
func (s *State) IsEmpty() bool {
	return s.Term == 0 && s.Vote == 0 && s.Commit == 0 && s.VoteWindow == 0 &&
		s.LogHoldIndex == 0 && s.LogHoldTerm == 0 && s.LogHoldCause == 0
}

// Reset clears all fields for reuse.
func (s *State) Reset() {
	s.Term = 0
	s.Vote = 0
	s.Commit = 0
	s.VoteWindow = 0
	s.LogHoldIndex = 0
	s.LogHoldTerm = 0
	s.LogHoldCause = 0
}
