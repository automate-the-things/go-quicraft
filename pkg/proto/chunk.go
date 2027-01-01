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
	"bytes"
	"math"
)

// SnapshotChunk is used for streaming snapshots between nodes via
// transport. The wire format has 15 fixed uint64 fields plus HasFileInfo
// (bool as uint64), followed by variable-length fields:
//
//	[ShardID:8][ReplicaID:8][From:8][Index:8][Term:8]
//	[ChunkID:8][ChunkCount:8][ChunkSize:8][FileSize:8]
//	[Filepath:len+data][FileChunkID:8][FileChunkCount:8]
//	[HasFileInfo:8][FileInfo:var (if HasFileInfo)]
//	[Membership:var][OnDiskIndex:8][DeploymentID:8][BinVer:8]
//	[Epoch:8][Data:len+data]
type SnapshotChunk struct {
	// ShardID identifies the Raft shard.
	ShardID uint64
	// ReplicaID identifies the target replica.
	ReplicaID uint64
	// From is the sender replica ID.
	From uint64
	// Index is the snapshot log index.
	Index uint64
	// Term is the snapshot term.
	Term uint64
	// ChunkID is the chunk sequence number (0-based).
	ChunkID uint64
	// ChunkCount is the total number of chunks.
	ChunkCount uint64
	// ChunkSize is the byte size of this chunk's data.
	ChunkSize uint64
	// FileSize is the total snapshot file size.
	FileSize uint64
	// Filepath is the destination path for the snapshot.
	Filepath string
	// FileChunkID is the chunk ID within the current file.
	FileChunkID uint64
	// FileChunkCount is the total chunks in the current file.
	FileChunkCount uint64
	// HasFileInfo indicates whether FileInfo is present.
	HasFileInfo bool
	// FileInfo carries metadata for external snapshot files.
	FileInfo SnapshotFile
	// Membership is the cluster membership at the snapshot index.
	Membership Membership
	// OnDiskIndex is the on-disk state machine index.
	OnDiskIndex uint64
	// DeploymentID identifies the deployment.
	DeploymentID uint64
	// BinVer is the transport wire format version. The transport stamps
	// the version it sends the stream at; receivers require it to be in
	// their WireWindow (see UnmarshalFromWindow). The default window refuses
	// an unstamped chunk (BinVer 0); a window with a zero Previous accepts it.
	BinVer uint64
	// Epoch is the barrier encryption epoch used when the snapshot was
	// saved. Zero indicates no encryption (plaintext snapshot). The
	// receiver uses this to decrypt barrier-encrypted snapshot data.
	Epoch uint64
	// Data is the chunk payload. After UnmarshalFrom, Data aliases the
	// source buffer (zero-copy), like Entry.Cmd. The caller must copy if
	// the data needs to outlive the buffer. On the receive path the data of
	// each chunk is read into memory of its own, which is not pooled; see
	// SnapshotChunkFront.
	Data []byte
}

// Size returns the total marshaled size of the snapshot chunk in bytes.
func (sc *SnapshotChunk) Size() int {
	// 9 fixed uint64 fields: ShardID through FileSize
	sz := 9 * 8
	// Filepath: length-prefixed string
	sz += 4 + len(sc.Filepath)
	// FileChunkID + FileChunkCount
	sz += 2 * 8
	// HasFileInfo
	sz += 8
	if sc.HasFileInfo {
		sz += sc.FileInfo.Size()
	}
	// Membership
	sz += sc.Membership.Size()
	// OnDiskIndex + DeploymentID + BinVer + Epoch
	sz += 4 * 8
	// Data: length-prefixed bytes
	sz += 4 + len(sc.Data)
	return sz
}

// MarshalTo writes the snapshot chunk into buf and returns bytes written.
func (sc *SnapshotChunk) MarshalTo(buf []byte) (int, error) {
	// The read side's bounds, applied on WRITE. Every other type in this
	// package does this (Entry, Message, MessageBatch, Snapshot, SnapshotFile,
	// Membership, ConfigChange) precisely so it cannot emit metadata it
	// refuses to read back; SnapshotChunk was the one that did not, and could
	// produce four distinct frames its own UnmarshalFrom rejects.
	//
	// A producer whose values drift out of bounds otherwise emits chunks every
	// peer rejects, and at the sender a rejection is indistinguishable from a
	// broken connection — which is the failure the other seven types were
	// changed to prevent. Today's two producers stay inside these limits, so
	// this is defence in depth rather than a live bug.
	required := sc.Size()
	if len(buf) < required {
		return 0, ErrBufferTooSmall
	}
	// Checked AFTER the buffer-size check so error precedence is unchanged for
	// callers that already depend on it.
	if len(sc.Filepath) > MaxFilepathLen {
		return 0, ErrFilepathTooLong
	}
	if uint64(len(sc.Data)) > uint64(MaxSnapshotChunkDataLen) {
		return 0, ErrChunkDataTooLong
	}
	if sc.ChunkSize != 0 && sc.ChunkSize != uint64(len(sc.Data)) {
		return 0, ErrChunkSizeMismatch
	}
	// NOTE: BinVer is deliberately NOT validated here. An unstamped chunk
	// (BinVer 0) is refused on the read side by the default window, and
	// refusing it at marshal would be the stricter choice — but
	// TestSnapshotChunkValidatesBinVer marshals exactly such a chunk in order
	// to exercise the READER's version gate, and both production producers
	// (host.go emptySnapshotChunk and forEachSnapshotChunk) already stamp
	// PreviousWireVersion, which the transport replaces with the version it
	// sends at. Adding the write-side gate is a behaviour change for
	// callers rather than a bounds fix, so it is left to a deliberate decision.
	putUint64(buf[0:], sc.ShardID)
	putUint64(buf[8:], sc.ReplicaID)
	putUint64(buf[16:], sc.From)
	putUint64(buf[24:], sc.Index)
	putUint64(buf[32:], sc.Term)
	putUint64(buf[40:], sc.ChunkID)
	putUint64(buf[48:], sc.ChunkCount)
	putUint64(buf[56:], sc.ChunkSize)
	putUint64(buf[64:], sc.FileSize)
	offset := 72
	offset += putString(buf[offset:], sc.Filepath)
	putUint64(buf[offset:], sc.FileChunkID)
	offset += 8
	putUint64(buf[offset:], sc.FileChunkCount)
	offset += 8
	putBool(buf[offset:], sc.HasFileInfo)
	offset += 8
	if sc.HasFileInfo {
		n, err := sc.FileInfo.MarshalTo(buf[offset:])
		if err != nil {
			return 0, err
		}
		offset += n
	}
	n, err := sc.Membership.MarshalTo(buf[offset:])
	if err != nil {
		return 0, err
	}
	offset += n
	putUint64(buf[offset:], sc.OnDiskIndex)
	offset += 8
	putUint64(buf[offset:], sc.DeploymentID)
	offset += 8
	putUint64(buf[offset:], sc.BinVer)
	offset += 8
	putUint64(buf[offset:], sc.Epoch)
	offset += 8
	offset += putBytes(buf[offset:], sc.Data)
	return offset, nil
}

// UnmarshalFrom reads the snapshot chunk from buf and returns bytes consumed.
func (sc *SnapshotChunk) UnmarshalFrom(buf []byte) (int, error) {
	return sc.UnmarshalFromWindow(buf, DefaultWireWindow())
}

// UnmarshalFromWindow is UnmarshalFrom against an explicit accept set. The
// transport passes its host's window; UnmarshalFrom passes this build's.
func (sc *SnapshotChunk) UnmarshalFromWindow(buf []byte, w WireWindow) (int, error) {
	if len(buf) < 72 { // minimum: 9 uint64 fields
		return 0, ErrBufferTooSmall
	}
	sc.ShardID = getUint64(buf[0:])
	sc.ReplicaID = getUint64(buf[8:])
	sc.From = getUint64(buf[16:])
	sc.Index = getUint64(buf[24:])
	sc.Term = getUint64(buf[32:])
	sc.ChunkID = getUint64(buf[40:])
	sc.ChunkCount = getUint64(buf[48:])
	sc.ChunkSize = getUint64(buf[56:])
	sc.FileSize = getUint64(buf[64:])
	offset := 72
	fp, n, err := getString(buf[offset:], MaxFilepathLen, ErrFilepathTooLong)
	if err != nil {
		return 0, err
	}
	sc.Filepath = fp
	offset += n
	if len(buf) < offset+24 { // FileChunkID + FileChunkCount + HasFileInfo
		return 0, ErrBufferTooSmall
	}
	sc.FileChunkID = getUint64(buf[offset:])
	offset += 8
	sc.FileChunkCount = getUint64(buf[offset:])
	offset += 8
	sc.HasFileInfo = getBool(buf[offset:])
	offset += 8
	if sc.HasFileInfo {
		n, err = sc.FileInfo.UnmarshalFrom(buf[offset:])
		if err != nil {
			return 0, err
		}
		offset += n
	} else {
		sc.FileInfo.Reset()
	}
	n, err = sc.Membership.UnmarshalFrom(buf[offset:])
	if err != nil {
		return 0, err
	}
	offset += n
	if len(buf) < offset+32 { // OnDiskIndex + DeploymentID + BinVer + Epoch
		return 0, ErrBufferTooSmall
	}
	sc.OnDiskIndex = getUint64(buf[offset:])
	offset += 8
	sc.DeploymentID = getUint64(buf[offset:])
	offset += 8
	sc.BinVer = getUint64(buf[offset:])
	// Closed-set gate against w, the rolling-upgrade window {current,
	// previous} (one member until a release moves WireVersion), mirroring
	// MessageBatch.UnmarshalFromWindow; the rest of this note explains why
	// the set stays this small. This is a DELIBERATE choice, not the
	// persisted-format oversight fixed in Membership: SnapshotChunk is
	// transport-only. Its encoding exists solely between MarshalTo on the
	// sending QUIC stream and UnmarshalFrom on the receiving one — the
	// receiver keeps only chunk.Data (written to snapshot.dat) and re-derives
	// the metadata into a logdb.Snapshot record with waldb's own layout, so no
	// marshaled SnapshotChunk, and no BinVer byte, is ever written to disk or
	// read back after a restart. Both ends are live processes, so rejecting a
	// foreign dialect costs one snapshot transfer that the leader retries
	// after the upgrade, and admitting one would mean parsing an embedded
	// Membership whose layout this build cannot know. A widened range here
	// would buy nothing and would have to carry a decode path per version for
	// a format nothing persists.
	//
	// The transport stamps BinVer on every chunk. The default window refuses
	// an unstamped chunk (BinVer 0); a window with a zero Previous accepts it.
	if !w.Accepts(sc.BinVer) {
		return 0, ErrUnsupportedVersion
	}
	offset += 8
	sc.Epoch = getUint64(buf[offset:])
	offset += 8
	data, n, err := getBytes(buf[offset:], MaxSnapshotChunkDataLen, ErrChunkDataTooLong)
	if err != nil {
		return 0, err
	}
	sc.Data = data
	offset += n
	// ChunkSize is redundant with the length prefix on Data. When a sender
	// populates it (non-zero), require it to agree with the actual payload
	// length so a caller cannot trust an unverified header field for
	// allocation or offset math against a shorter (or longer) payload. A
	// zero value means "unspecified": consumers fall back to len(Data), the
	// authoritative length, so it carries no amplification risk and stays
	// compatible with callers that leave the redundant field unset.
	if sc.ChunkSize != 0 && sc.ChunkSize != uint64(len(sc.Data)) {
		return 0, ErrChunkSizeMismatch
	}
	return offset, nil
}

// Reset clears all fields for reuse.
func (sc *SnapshotChunk) Reset() {
	sc.ShardID = 0
	sc.ReplicaID = 0
	sc.From = 0
	sc.Index = 0
	sc.Term = 0
	sc.ChunkID = 0
	sc.ChunkCount = 0
	sc.ChunkSize = 0
	sc.FileSize = 0
	sc.Filepath = ""
	sc.FileChunkID = 0
	sc.FileChunkCount = 0
	sc.HasFileInfo = false
	sc.FileInfo.Reset()
	sc.Membership.Reset()
	sc.OnDiskIndex = 0
	sc.DeploymentID = 0
	sc.BinVer = 0
	sc.Epoch = 0
	sc.Data = nil
}

// SnapshotChunkFront finds the part of an encoded chunk that stands before its
// data while that part arrives, so that a reader of a stream can read the data
// straight into memory of its own. The zero value is ready for one chunk.
//
// Scan takes the bytes held so far and says how many more to read. It checks
// every length, count and version as UnmarshalFromWindow does and allocates
// nothing. When it returns 0 the other methods may be used.
//
// The metadata of a chunk is its path, its file record and its membership:
// the fields that repeat in the chunks of one file. Equal metadata has equal
// bytes, because the maps of a membership are written in order.
type SnapshotChunkFront struct {
	step frontStep
	// pos is the next byte to read. need is how many bytes from there the step
	// takes, and after is how many more the front has at the least.
	pos, need, after int

	// left is the number of entries still to read of the map in hand.
	left, maps int
	entries    int

	chunkSize uint64
	dataLen   int
	// The metadata is [snapshotChunkPathOffset:pathEnd] and
	// [pathEnd+snapshotChunkFileIDBytes:metadataEnd].
	pathEnd, metadataEnd int
}

// frontStep names what SnapshotChunkFront reads next.
type frontStep uint8

const (
	frontStart frontStep = iota
	frontPathLen
	frontPath
	frontFilePathLen
	frontFilePath
	frontFileMetadata
	frontMembershipVersion
	frontMembershipFixed
	frontMapCount
	frontMapSize
	frontMapEntry
	frontMapValue
	frontTail
	frontDataLen
	frontDone
)

const (
	// snapshotChunkPathOffset is where the path starts, with its length: after
	// the nine numbers ShardID to FileSize.
	snapshotChunkPathOffset = 9 * 8
	// snapshotChunkFileIDBytes is FileChunkID and FileChunkCount.
	snapshotChunkFileIDBytes = 2 * 8
	// snapshotChunkTailBytes is OnDiskIndex, DeploymentID, BinVer and Epoch.
	snapshotChunkTailBytes = 4 * 8

	membershipMaps    = 6
	membershipBoolMap = 3 // Removed is the fourth map

	// The least a front has from its tail, and from its membership, to its end.
	frontTailMin       = snapshotChunkTailBytes + 4
	frontMembershipMin = membershipFixedSize + membershipMaps*4 + frontTailMin

	// frontEntryBytes is what one entry of a membership map takes decoded,
	// apart from its value. It is the cost of the worst map, which has one
	// entry and room for eight.
	frontEntryBytes = 256
	// frontFixedBytes is what six empty maps take, and the rounding of the
	// strings beside them.
	frontFixedBytes = 512
)

// Scan reads on in buf, which holds the chunk from its first byte, and returns
// how many more bytes to read before the next call, or 0 when buf holds the
// whole front. It never asks for a byte of the data.
func (f *SnapshotChunkFront) Scan(buf []byte, w WireWindow) (more int, err error) {
	for f.step != frontDone {
		if short := f.pos + f.need - len(buf); short > 0 {
			return short + f.after, nil
		}
		if err := f.advance(buf[f.pos:], w); err != nil {
			return 0, err
		}
	}
	return 0, nil
}

// next ends a step that read n bytes. The step that follows takes need bytes
// and at least after bytes stand behind them.
func (f *SnapshotChunkFront) next(step frontStep, n, need, after int) {
	f.step, f.pos, f.need, f.after = step, f.pos+n, need, after
}

// advance makes one step. b starts at pos and holds the bytes the step needs.
func (f *SnapshotChunkFront) advance(b []byte, w WireWindow) error {
	switch f.step {
	case frontStart:
		f.next(frontPathLen, 0, snapshotChunkPathOffset+4, snapshotChunkFileIDBytes+8+frontMembershipMin)
	case frontPathLen:
		f.chunkSize = getUint64(b[56:])
		n, err := fieldLen(b[snapshotChunkPathOffset:], MaxFilepathLen, ErrFilepathTooLong)
		if err != nil {
			return err
		}
		f.pathEnd = snapshotChunkPathOffset + 4 + n
		f.next(frontPath, snapshotChunkPathOffset+4, n+snapshotChunkFileIDBytes+8, frontMembershipMin)
	case frontPath:
		if getBool(b[f.need-8:]) {
			f.next(frontFilePathLen, f.need, 4, 2*8+4+frontMembershipMin)
		} else {
			f.next(frontMembershipVersion, f.need, 1, frontMembershipMin-1)
		}
	case frontFilePathLen:
		n, err := fieldLen(b, MaxFilepathLen, ErrFilepathTooLong)
		if err != nil {
			return err
		}
		f.next(frontFilePath, 4, n+2*8+4, frontMembershipMin)
	case frontFilePath:
		n, err := fieldLen(b[f.need-4:], MaxMetadataLen, ErrMetadataTooLong)
		if err != nil {
			return err
		}
		f.next(frontFileMetadata, f.need, n, frontMembershipMin)
	case frontFileMetadata:
		f.next(frontMembershipVersion, f.need, 1, frontMembershipMin-1)
	case frontTail:
		if !w.Accepts(getUint64(b[16:])) {
			return ErrUnsupportedVersion
		}
		f.next(frontDataLen, snapshotChunkTailBytes, 4, 0)
	case frontDataLen:
		n, err := fieldLen(b, MaxSnapshotChunkDataLen, ErrChunkDataTooLong)
		if err != nil {
			return err
		}
		if f.chunkSize != 0 && f.chunkSize != uint64(n) {
			return ErrChunkSizeMismatch
		}
		f.dataLen = n
		f.next(frontDone, 4, 0, 0)
	default:
		return f.advanceMembership(b)
	}
	return nil
}

// advanceMembership makes the steps of advance that read the membership.
func (f *SnapshotChunkFront) advanceMembership(b []byte) error {
	// behind is what the front has at the least after the map in hand.
	behind := (membershipMaps-1-f.maps)*4 + frontTailMin
	switch f.step {
	case frontMembershipVersion:
		if !acceptsMembershipFormatVersion(b[0]) {
			return &UnsupportedMembershipVersionError{Found: b[0]}
		}
		f.next(frontMembershipFixed, 0, membershipFixedSize, frontMembershipMin-membershipFixedSize)
	case frontMembershipFixed:
		f.next(frontMapCount, membershipFixedSize, 4, behind)
	case frontMapCount:
		n := getUint32(b)
		if n > MaxMembershipEntries {
			return ErrTooManyMembershipEntries
		}
		f.left = int(n)
		f.entries += f.left
		if f.maps == membershipBoolMap {
			f.next(frontMapSize, 4, f.left*boolMapEntryBytes, behind)
		} else {
			f.next(frontMapSize, 4, f.left*mapEntryMinBytes, behind)
		}
	case frontMapSize:
		switch {
		case f.maps == membershipBoolMap:
			f.mapDone(f.need)
		case f.left == 0:
			f.mapDone(0)
		default:
			f.next(frontMapEntry, 0, mapEntryMinBytes, (f.left-1)*mapEntryMinBytes+behind)
		}
	case frontMapEntry:
		n, err := fieldLen(b[8:], MaxAddressLength, ErrAddressTooLong)
		if err != nil {
			return err
		}
		f.next(frontMapValue, mapEntryMinBytes, n, (f.left-1)*mapEntryMinBytes+behind)
	case frontMapValue:
		f.left--
		if f.left == 0 {
			f.mapDone(f.need)
		} else {
			f.next(frontMapEntry, f.need, mapEntryMinBytes, (f.left-1)*mapEntryMinBytes+behind)
		}
	}
	return nil
}

// mapDone ends the map in hand, whose last n bytes the step read.
func (f *SnapshotChunkFront) mapDone(n int) {
	f.maps++
	if f.maps < membershipMaps {
		f.next(frontMapCount, n, 4, (membershipMaps-1-f.maps)*4+frontTailMin)
		return
	}
	f.metadataEnd = f.pos + n
	f.next(frontTail, n, snapshotChunkTailBytes, 4)
}

// fieldLen reads the length of a field. It refuses what getBytes and getString
// refuse, before the field is there.
func fieldLen(b []byte, limit uint32, errOverLimit error) (int, error) {
	n := getUint32(b)
	if n > math.MaxInt32 {
		return 0, ErrBufferTooSmall
	}
	if n > limit {
		return 0, errOverLimit
	}
	return int(n), nil
}

// Len returns the size of the front: the data follows it.
func (f *SnapshotChunkFront) Len() int { return f.pos }

// DataLen returns the length of the data.
func (f *SnapshotChunkFront) DataLen() int { return f.dataLen }

// MetadataLen returns how many bytes AppendMetadata appends.
func (f *SnapshotChunkFront) MetadataLen() int {
	return f.metadataEnd - snapshotChunkFileIDBytes - snapshotChunkPathOffset
}

// DecodedSize returns what UnmarshalFrontMetadata can take at the most: the
// encoded length and a fixed size for each entry the maps declare.
func (f *SnapshotChunkFront) DecodedSize() int {
	return f.MetadataLen() + f.entries*frontEntryBytes + frontFixedBytes
}

// AppendMetadata appends the encoded metadata in buf to dst.
func (f *SnapshotChunkFront) AppendMetadata(dst, buf []byte) []byte {
	dst = append(dst, buf[snapshotChunkPathOffset:f.pathEnd]...)
	return append(dst, buf[f.pathEnd+snapshotChunkFileIDBytes:f.metadataEnd]...)
}

// MetadataEqual reports whether the metadata in buf is what AppendMetadata
// gave for another chunk.
func (f *SnapshotChunkFront) MetadataEqual(buf, metadata []byte) bool {
	path := f.pathEnd - snapshotChunkPathOffset
	return len(metadata) == f.MetadataLen() &&
		bytes.Equal(metadata[:path], buf[snapshotChunkPathOffset:f.pathEnd]) &&
		bytes.Equal(metadata[path:], buf[f.pathEnd+snapshotChunkFileIDBytes:f.metadataEnd])
}

// UnmarshalFront sets the numbers of the chunk from buf, whose front f has
// read. It leaves the metadata and the data as they are.
func (sc *SnapshotChunk) UnmarshalFront(buf []byte, f *SnapshotChunkFront) {
	sc.ShardID = getUint64(buf[0:])
	sc.ReplicaID = getUint64(buf[8:])
	sc.From = getUint64(buf[16:])
	sc.Index = getUint64(buf[24:])
	sc.Term = getUint64(buf[32:])
	sc.ChunkID = getUint64(buf[40:])
	sc.ChunkCount = getUint64(buf[48:])
	sc.ChunkSize = getUint64(buf[56:])
	sc.FileSize = getUint64(buf[64:])
	sc.FileChunkID = getUint64(buf[f.pathEnd:])
	sc.FileChunkCount = getUint64(buf[f.pathEnd+8:])
	sc.OnDiskIndex = getUint64(buf[f.metadataEnd:])
	sc.DeploymentID = getUint64(buf[f.metadataEnd+8:])
	sc.BinVer = getUint64(buf[f.metadataEnd+16:])
	sc.Epoch = getUint64(buf[f.metadataEnd+24:])
}

// UnmarshalFrontMetadata sets the path, the file record and the membership of
// the chunk from buf, whose front f has read. What it sets is a copy: buf can
// be used again.
func (sc *SnapshotChunk) UnmarshalFrontMetadata(buf []byte, f *SnapshotChunkFront) error {
	path, _, err := getString(buf[snapshotChunkPathOffset:f.pathEnd], MaxFilepathLen, ErrFilepathTooLong)
	if err != nil {
		return err
	}
	offset := f.pathEnd + snapshotChunkFileIDBytes
	hasFileInfo := getBool(buf[offset:])
	offset += 8
	var file SnapshotFile
	if hasFileInfo {
		n, err := file.UnmarshalFrom(buf[offset:f.metadataEnd])
		if err != nil {
			return err
		}
		file.Metadata = bytes.Clone(file.Metadata)
		offset += n
	}
	if _, err := sc.Membership.UnmarshalFrom(buf[offset:f.metadataEnd]); err != nil {
		return err
	}
	sc.Filepath, sc.HasFileInfo, sc.FileInfo = path, hasFileInfo, file
	return nil
}
