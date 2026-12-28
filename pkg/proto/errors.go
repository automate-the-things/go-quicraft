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

import (
	"errors"
	"fmt"
)

// Sentinel errors for wire format validation. These are returned by
// UnmarshalFrom methods when input data is malformed, truncated, or
// exceeds this package's fixed limits, and, for most limits, by
// MarshalTo methods for a value UnmarshalFrom would refuse.
var (
	// ErrBufferTooSmall is returned when the input buffer ends before the
	// value being unmarshaled does, or when the buffer passed to MarshalTo
	// is shorter than the encoding.
	ErrBufferTooSmall = errors.New("proto: buffer too small")

	// ErrInvalidEntryType is returned when an Entry.Type field (masked
	// with EntryTypeMask) does not match any known entry type constant, or
	// when the field sets a reserved bit.
	ErrInvalidEntryType = errors.New("proto: invalid entry type")

	// ErrInvalidMessageType is returned when a Message.Type field does
	// not match any known message type constant.
	ErrInvalidMessageType = errors.New("proto: invalid message type")

	// ErrAddressTooLong is returned when a node address string exceeds
	// MaxAddressLength bytes.
	ErrAddressTooLong = errors.New("proto: address exceeds MaxAddressLength")

	// ErrNodeIdentityTooLong is returned when a committed node identity
	// string in a ConfigChange exceeds MaxNodeIdentityLength bytes.
	ErrNodeIdentityTooLong = errors.New("proto: node identity exceeds MaxNodeIdentityLength")

	// ErrEntrySizeLimitExceeded is returned when an Entry.Cmd length
	// exceeds MaxEntrySize.
	ErrEntrySizeLimitExceeded = errors.New("proto: entry size exceeds MaxEntrySize")

	// ErrBatchSizeLimitExceeded is returned when the cumulative size
	// of a MessageBatch exceeds MaxBatchSize during unmarshal.
	ErrBatchSizeLimitExceeded = errors.New("proto: batch size exceeds MaxBatchSize")

	// ErrTooManyMessages is returned when the message count in a
	// MessageBatch (MaxMessagesPerBatch) or the entry count in a Message
	// (MaxEntriesPerMessage) is exceeded.
	ErrTooManyMessages = errors.New("proto: message count exceeds limit")

	// ErrTooManyMembershipEntries is returned when a membership map
	// count exceeds MaxMembershipEntries.
	ErrTooManyMembershipEntries = errors.New("proto: membership entry count exceeds limit")

	// ErrDuplicateMapKey is returned when a membership map on the wire
	// repeats a replica ID. The encoder writes each key exactly once in
	// ascending order, so a repeat is a non-canonical encoding.
	ErrDuplicateMapKey = errors.New("proto: duplicate map key")

	// ErrInvalidConfigChangeType is returned when a ConfigChange.Type
	// field does not match any known config change type constant
	// (AddNode, RemoveNode, AddNonVoting, AddWitness,
	// UpdateWitnessPolicy, UpdateWireVersion).
	ErrInvalidConfigChangeType = errors.New("proto: invalid config change type")

	// ErrUnsupportedVersion is returned when a version stamp in the buffer
	// does not name a layout this build decodes. Every gate is a closed set of
	// the current version and the previous one, not a range:
	//
	//   - transport-scoped: MessageBatch.BinVer and SnapshotChunk.BinVer must
	//     be in the receiver's WireWindow. WireWindow.CheckCommit returns it
	//     too, for a version a shard may not commit.
	//   - persisted-scoped: the Membership section's leading version byte must
	//     be membershipFormatVersion or previousMembershipFormatVersion. That
	//     case returns the richer *UnsupportedMembershipVersionError, which
	//     matches this sentinel under errors.Is.
	ErrUnsupportedVersion = errors.New("proto: unsupported wire version")

	// ErrFilepathTooLong is returned when a filepath string exceeds
	// MaxFilepathLen.
	ErrFilepathTooLong = errors.New("proto: filepath exceeds MaxFilepathLen")

	// ErrMetadataTooLong is returned when a metadata field exceeds
	// MaxMetadataLen.
	ErrMetadataTooLong = errors.New("proto: metadata exceeds MaxMetadataLen")

	// ErrChunkDataTooLong is returned when a snapshot chunk data payload
	// exceeds MaxSnapshotChunkDataLen.
	ErrChunkDataTooLong = errors.New("proto: chunk data exceeds MaxSnapshotChunkDataLen")

	// ErrChunkSizeMismatch is returned when a snapshot chunk's ChunkSize
	// header is non-zero and does not equal the actual length of its Data
	// payload. The two
	// are written consistently by the sender, so a mismatch is a malformed
	// or tampered chunk and is rejected rather than trusted for downstream
	// allocation or offset math.
	ErrChunkSizeMismatch = errors.New("proto: chunk size does not match data length")

	// ErrSnapshotWithoutPosition is returned by Message.MarshalTo when the
	// embedded Snapshot carries content but has zero Index and zero Term.
	// The message layout signals snapshot presence with Snapshot.IsEmpty,
	// which asks only about the log position, so such a snapshot would encode
	// as absent and be discarded whole. It is refused instead: a raft snapshot
	// always covers a real log index, so the value is a construction bug at the
	// sender rather than anything a peer should be asked to interpret.
	ErrSnapshotWithoutPosition = errors.New("proto: snapshot has content but no log position")

	// ErrLogIndexOutOfRange is returned by Snapshot.CheckBounds when the
	// snapshot's Index is at or above MaxLogIndex, by raft for a batch or a
	// leadership no-op that would pass that bound, and by raft when persisted
	// state names an index at its higher open ceiling. See MaxLogIndex.
	ErrLogIndexOutOfRange = errors.New("proto: log index at or above MaxLogIndex")

	// ErrTermOutOfRange is returned by Snapshot.CheckBounds when the snapshot's
	// Term is at or above MaxTerm, by raft when persisted state names a
	// term at its higher open ceiling, and by raft for a replicated batch
	// carrying an entry whose term
	// is 0 or exceeds the replicating leader's. See MaxTerm.
	ErrTermOutOfRange = errors.New("proto: term out of range")
)

// UnsupportedMembershipVersionError is returned when a persisted Membership
// section's leading version byte is outside the set this build decodes. It
// names the version found alongside the supported one so an operator reading a
// log line can tell the two causes apart without consulting the source: a byte
// that is a plausible version number means the data was written by a binary
// speaking a different format generation, and a byte that is not means the
// section is corrupt or the offset is wrong.
type UnsupportedMembershipVersionError struct {
	// Found is the version byte read from the buffer.
	Found uint8
}

// Error returns a human-readable description naming the version found and
// the one this build supports.
func (e *UnsupportedMembershipVersionError) Error() string {
	return fmt.Sprintf(
		"proto: unsupported membership format version %d (supported: %d)",
		e.Found, membershipFormatVersion)
}

// Is reports whether target matches the sentinel ErrUnsupportedVersion error,
// so existing errors.Is checks on the wire-version sentinel keep working.
func (e *UnsupportedMembershipVersionError) Is(target error) bool {
	return target == ErrUnsupportedVersion
}

// BatchVersionError is MessageBatch.UnmarshalFromWindow's refusal of a batch
// whose BinVer is not a member of the local wire window. It names the
// versions the peer stamped and advertised and the window it was read
// against, so a refusal on the receive path can say which side is which.
//
// errors.Is(err, ErrUnsupportedVersion) is true.
type BatchVersionError struct {
	// BinVer is the wire version stamped on the batch.
	BinVer uint64
	// MaxBinVer is the newest wire version the peer advertises it reads.
	MaxBinVer uint64
	// HasMaxBinVer is true when MaxBinVer was read from a complete batch
	// header; a payload too short to carry it leaves it false, and Error
	// then names no maximum.
	HasMaxBinVer bool
	// Local is the window the batch was read against.
	Local WireWindow
}

// Error names both sides' versions.
func (e *BatchVersionError) Error() string {
	if !e.HasMaxBinVer {
		return fmt.Sprintf("proto: batch wire version %d is outside the local window {current %d, previous %d}: %v",
			e.BinVer, e.Local.Current, e.Local.Previous, ErrUnsupportedVersion)
	}
	return fmt.Sprintf("proto: batch wire version %d (peer reads up to %d) is outside the local window {current %d, previous %d}: %v",
		e.BinVer, e.MaxBinVer, e.Local.Current, e.Local.Previous, ErrUnsupportedVersion)
}

// Is reports whether target is ErrUnsupportedVersion.
func (e *BatchVersionError) Is(target error) bool {
	return target == ErrUnsupportedVersion
}
