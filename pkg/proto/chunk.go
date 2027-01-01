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
	"crypto/sha256"
	"errors"
	"hash"
	"io"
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
	// SnapshotChunkReader.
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

// SnapshotChunkWindowBytes is the size of the window a SnapshotChunkReader
// reads through what stands before the data of a chunk, however long that is.
const SnapshotChunkWindowBytes = 64 << 10

// SnapshotChunkReserveBytes is the most memory a SnapshotChunkReader takes
// beyond what it asks its reserve function for: the window, and what the six
// maps of a decoded membership take on top of their encoded length. An entry of
// a map takes mapAllocBytesPerEntry, and its string at most 16 bytes more than
// its length. It follows from the limits of the format, so no membership a
// chunk may carry takes more.
const SnapshotChunkReserveBytes = SnapshotChunkWindowBytes +
	membershipMaps*MaxMembershipEntries*(mapAllocBytesPerEntry+16)

const (
	membershipMaps = 6

	// snapshotChunkNumberBytes is the nine numbers ShardID to FileSize.
	snapshotChunkNumberBytes = 9 * 8
	// snapshotChunkFileIDBytes is FileChunkID, FileChunkCount and HasFileInfo.
	snapshotChunkFileIDBytes = 3 * 8
	// snapshotFileFixedBytes is a file record without its path and metadata.
	snapshotFileFixedBytes = 4 + 2*8 + 4
	// snapshotChunkTailBytes is OnDiskIndex, DeploymentID, BinVer and Epoch.
	snapshotChunkTailBytes = 4 * 8

	// snapshotChunkFixedBytes is what every chunk has: all its fields without a
	// path, a file record, a member or data.
	snapshotChunkFixedBytes = snapshotChunkNumberBytes + 4 + snapshotChunkFileIDBytes +
		membershipFixedSize + membershipMaps*4 + snapshotChunkTailBytes + 4
)

// ErrSnapshotMembershipChanged is returned for a chunk whose membership is not
// the one the first chunk of its snapshot has.
var ErrSnapshotMembershipChanged = errors.New("proto: the chunks of a snapshot have different memberships")

// SnapshotChunkReadError is a failure of the stream a SnapshotChunkReader reads
// from. Every other error of the reader is about what the stream holds, or is
// the one its reserve function gave.
type SnapshotChunkReadError struct {
	// Err is the stream's own error, or io.ErrUnexpectedEOF when the stream
	// ended in the middle of a read.
	Err error
}

// Error returns the message of the stream's error.
func (e *SnapshotChunkReadError) Error() string { return e.Err.Error() }

// Unwrap returns the stream's error.
func (e *SnapshotChunkReadError) Unwrap() error { return e.Err }

// SnapshotChunkReader reads the chunks of one snapshot from a stream without
// holding a whole chunk in encoded form. The data of a chunk is read into
// memory of its own, and everything before it through a window of
// SnapshotChunkWindowBytes, which every chunk uses again.
//
// What the chunks repeat is kept once. The membership is decoded from the
// first chunk; the encoded bytes of every further one are hashed, and the chunk
// is refused when the hash is another. Equal memberships have equal bytes,
// because their maps are written in order. The path and the file record are
// kept as the first chunk of each file has them, and its further chunks get
// the same.
//
// A length or a count is checked against what is left of the chunk's frame, and
// given to reserve, before memory is taken for it. What the reader gives to
// reserve for a chunk is never more than the length of the chunk without
// snapshotChunkFixedBytes.
type SnapshotChunkReader struct {
	r       io.Reader
	wire    WireWindow
	reserve func(n int64) error

	// window[start:end] is read from the stream and not used yet, and left is
	// how much of the frame is still in the stream.
	window     []byte
	start, end int
	left       int
	// front is the least that stands before the data from start on. No more is
	// read ahead, so no byte of the data gets into the window.
	front int

	// sum hashes what is taken from the window while hashing is set. digest is
	// the hash of the first membership, and membershipLen its encoded length,
	// which is 0 until it is decoded.
	sum           hash.Hash
	hashing       bool
	digest        [sha256.Size]byte
	scratch       [sha256.Size]byte
	membershipLen int
	membership    Membership

	// file is set once path, hasInfo and info are those of a file.
	file    bool
	path    string
	hasInfo bool
	info    SnapshotFile
}

// NewSnapshotChunkReader returns a reader of the chunks of one snapshot in r
// whose versions w accepts. It calls reserve with the size of what it is about
// to keep, and ends the read with the error reserve returns.
func NewSnapshotChunkReader(r io.Reader, w WireWindow, reserve func(n int64) error) *SnapshotChunkReader {
	return &SnapshotChunkReader{
		r: r, wire: w, reserve: reserve,
		window: make([]byte, SnapshotChunkWindowBytes),
		sum:    sha256.New(),
	}
}

// ReadChunk reads the next chunk from its frame of length bytes. It refuses
// what UnmarshalFromWindow refuses, with the same error, and a membership other
// than the first chunk's. trailer is what the frame has after the chunk, or nil
// when that is longer than the window; it is good until the next call. After an
// error the reader cannot be used again.
func (d *SnapshotChunkReader) ReadChunk(length int) (chunk SnapshotChunk, trailer []byte, err error) {
	d.start, d.end, d.left = 0, 0, length
	d.front = snapshotChunkFixedBytes
	if err := d.readFields(&chunk); err != nil {
		return SnapshotChunk{}, nil, err
	}
	switch rest := d.remaining(); {
	case rest == 0:
	case rest <= len(d.window):
		trailer, err = d.take(rest)
	default:
		err = d.skip(rest)
	}
	if err != nil {
		return SnapshotChunk{}, nil, err
	}
	return chunk, trailer, nil
}

// readFields reads the fields of a chunk in their order.
func (d *SnapshotChunkReader) readFields(sc *SnapshotChunk) error {
	if err := d.readNumbers(sc); err != nil {
		return err
	}
	if err := d.readFile(sc); err != nil {
		return err
	}
	if err := d.readMembership(sc); err != nil {
		return err
	}
	if err := d.readTail(sc); err != nil {
		return err
	}
	return d.readData(sc)
}

// readNumbers reads ShardID to FileSize.
func (d *SnapshotChunkReader) readNumbers(sc *SnapshotChunk) error {
	b, err := d.take(snapshotChunkNumberBytes)
	if err != nil {
		return err
	}
	for i, field := range []*uint64{
		&sc.ShardID, &sc.ReplicaID, &sc.From, &sc.Index, &sc.Term,
		&sc.ChunkID, &sc.ChunkCount, &sc.ChunkSize, &sc.FileSize,
	} {
		*field = getUint64(b[8*i:])
	}
	return nil
}

// readFile reads Filepath to FileInfo.
func (d *SnapshotChunkReader) readFile(sc *SnapshotChunk) error {
	n, err := d.fieldLen(MaxFilepathLen, ErrFilepathTooLong)
	if err != nil {
		return err
	}
	b, err := d.take(n + snapshotChunkFileIDBytes)
	if err != nil {
		return err
	}
	sc.FileChunkID = getUint64(b[n:])
	sc.FileChunkCount = getUint64(b[n+8:])
	hasInfo := getBool(b[n+16:])
	first := !d.file || sc.FileChunkID == 0
	if first {
		if err := d.reserve(int64(n)); err != nil {
			return err
		}
		d.file, d.path, d.hasInfo, d.info = true, string(b[:n]), hasInfo, SnapshotFile{}
	}
	if hasInfo {
		if err := d.readFileInfo(first); err != nil {
			return err
		}
	}
	sc.Filepath, sc.HasFileInfo, sc.FileInfo = d.path, d.hasInfo, d.info
	return nil
}

// readFileInfo reads a file record, and keeps it when it is the first one of
// its file.
func (d *SnapshotChunkReader) readFileInfo(keep bool) error {
	d.front += snapshotFileFixedBytes
	n, err := d.fieldLen(MaxFilepathLen, ErrFilepathTooLong)
	if err != nil {
		return err
	}
	b, err := d.take(n + 2*8)
	if err != nil {
		return err
	}
	if keep {
		if err := d.reserve(int64(snapshotFileFixedBytes + n)); err != nil {
			return err
		}
		d.info.Filepath = string(b[:n])
		d.info.FileSize = getUint64(b[n:])
		d.info.FileID = getUint64(b[n+8:])
	}
	if n, err = d.fieldLen(MaxMetadataLen, ErrMetadataTooLong); err != nil {
		return err
	}
	if !keep {
		return d.skip(n)
	}
	d.info.Metadata, err = d.readBytes(n)
	return err
}

// readMembership decodes the membership of the first chunk, and checks that a
// further chunk has the same.
func (d *SnapshotChunkReader) readMembership(sc *SnapshotChunk) error {
	d.sum.Reset()
	d.hashing = true
	defer func() { d.hashing = false }()

	if d.membershipLen == 0 {
		before := d.remaining()
		if err := d.decodeMembership(); err != nil {
			return err
		}
		d.membershipLen = before - d.remaining()
		d.sum.Sum(d.digest[:0])
	} else {
		if d.membershipLen > d.remaining() {
			return ErrSnapshotMembershipChanged
		}
		d.front += d.membershipLen - membershipFixedSize - membershipMaps*4
		if err := d.skip(d.membershipLen); err != nil {
			return err
		}
		if d.sum.Sum(d.scratch[:0]); d.scratch != d.digest {
			return ErrSnapshotMembershipChanged
		}
	}
	sc.Membership = d.membership
	return nil
}

// decodeMembership decodes a membership as Membership.UnmarshalFrom does.
func (d *SnapshotChunkReader) decodeMembership() error {
	// The fields before the maps are decoded with maps that are empty.
	var fixed [membershipFixedSize + membershipMaps*4]byte
	version, err := d.take(1)
	if err != nil {
		return err
	}
	fixed[0] = version[0]
	if !acceptsMembershipFormatVersion(fixed[0]) {
		return &UnsupportedMembershipVersionError{Found: fixed[0]}
	}
	b, err := d.take(membershipFixedSize - 1)
	if err != nil {
		return err
	}
	copy(fixed[1:], b)
	m := &d.membership
	if _, err := m.UnmarshalFrom(fixed[:]); err != nil {
		return err
	}
	for _, addresses := range []*map[uint64]string{&m.Addresses, &m.Observers, &m.Witnesses} {
		if *addresses, err = readMap(d, mapEntryMinBytes, d.readAddress); err != nil {
			return err
		}
	}
	if m.Removed, err = readMap(d, boolMapEntryBytes, d.readBool); err != nil {
		return err
	}
	for _, identities := range []*map[uint64]string{&m.Identities, &m.RemovedIdentities} {
		if *identities, err = readMap(d, mapEntryMinBytes, d.readAddress); err != nil {
			return err
		}
	}
	return nil
}

// readMap reads one map of a membership as getMap and getBoolMap do. value reads
// what follows the key of an entry, and entryBytes is the least an entry has.
func readMap[V any](d *SnapshotChunkReader, entryBytes int, value func() (V, error)) (map[uint64]V, error) {
	b, err := d.take(4)
	if err != nil {
		return nil, err
	}
	count := getUint32(b)
	if count > MaxMembershipEntries {
		return nil, ErrTooManyMembershipEntries
	}
	least := int(count) * entryBytes
	if least > d.remaining() {
		return nil, ErrBufferTooSmall
	}
	if err := d.reserve(int64(least)); err != nil {
		return nil, err
	}
	d.front += least
	m := make(map[uint64]V, count)
	for range count {
		b, err := d.take(8)
		if err != nil {
			return nil, err
		}
		key := getUint64(b)
		v, err := value()
		if err != nil {
			return nil, err
		}
		if _, dup := m[key]; dup {
			return nil, ErrDuplicateMapKey
		}
		m[key] = v
	}
	return m, nil
}

// readAddress reads the value of an entry of a map of addresses or identities.
func (d *SnapshotChunkReader) readAddress() (string, error) {
	n, err := d.fieldLen(MaxAddressLength, ErrAddressTooLong)
	if err != nil {
		return "", err
	}
	if err := d.reserve(int64(n)); err != nil {
		return "", err
	}
	b, err := d.take(n)
	return string(b), err
}

// readBool reads the value of an entry of Membership.Removed.
func (d *SnapshotChunkReader) readBool() (bool, error) {
	b, err := d.take(8)
	return err == nil && getBool(b), err
}

// readTail reads OnDiskIndex to Epoch.
func (d *SnapshotChunkReader) readTail(sc *SnapshotChunk) error {
	b, err := d.take(snapshotChunkTailBytes)
	if err != nil {
		return err
	}
	sc.OnDiskIndex = getUint64(b)
	sc.DeploymentID = getUint64(b[8:])
	sc.BinVer = getUint64(b[16:])
	sc.Epoch = getUint64(b[24:])
	if !d.wire.Accepts(sc.BinVer) {
		return ErrUnsupportedVersion
	}
	return nil
}

// readData reads Data into memory of its own.
func (d *SnapshotChunkReader) readData(sc *SnapshotChunk) error {
	n, err := d.dataLen()
	if err != nil {
		return err
	}
	if sc.ChunkSize != 0 && sc.ChunkSize != uint64(n) {
		return ErrChunkSizeMismatch
	}
	sc.Data, err = d.readBytes(n)
	return err
}

// dataLen reads the length of the data. The data is not part of what stands
// before it, so it is not read ahead.
func (d *SnapshotChunkReader) dataLen() (int, error) {
	n, err := d.fieldLen(MaxSnapshotChunkDataLen, ErrChunkDataTooLong)
	d.front = 0
	return n, err
}

// remaining returns how much of the frame is not used yet.
func (d *SnapshotChunkReader) remaining() int { return d.end - d.start + d.left }

// fieldLen reads the length of a field. It refuses what getBytes and getString
// refuse, before the field itself is read.
func (d *SnapshotChunkReader) fieldLen(limit uint32, errOverLimit error) (int, error) {
	b, err := d.take(4)
	if err != nil {
		return 0, err
	}
	n := getUint32(b)
	switch {
	case n > math.MaxInt32:
		return 0, ErrBufferTooSmall
	case n > limit:
		return 0, errOverLimit
	case int(n) > d.remaining():
		return 0, ErrBufferTooSmall
	}
	d.front += int(n)
	return int(n), nil
}

// take returns the next n bytes of the frame, which may not be more than the
// window holds. They are good until the next call.
func (d *SnapshotChunkReader) take(n int) ([]byte, error) {
	if err := d.fill(n); err != nil {
		return nil, err
	}
	b := d.window[d.start : d.start+n]
	d.start += n
	d.front = max(d.front-n, 0)
	if d.hashing {
		d.sum.Write(b)
	}
	return b, nil
}

// fill reads until the window holds the next n bytes of the frame, and with
// them as much of what stands before the data as is there.
func (d *SnapshotChunkReader) fill(n int) error {
	held := d.end - d.start
	if n <= held {
		return nil
	}
	if n > held+d.left {
		return ErrBufferTooSmall
	}
	want := min(max(n, d.front), held+d.left, len(d.window))
	if d.start+want > len(d.window) {
		copy(d.window, d.window[d.start:d.end])
		d.start, d.end = 0, held
	}
	got, err := io.ReadAtLeast(d.r, d.window[d.end:d.start+want], n-held)
	d.end += got
	d.left -= got
	if err != nil {
		return &SnapshotChunkReadError{err}
	}
	return nil
}

// skip passes the next n bytes of the frame, which may be more than the window
// holds.
func (d *SnapshotChunkReader) skip(n int) error {
	for n > 0 {
		piece := min(n, len(d.window))
		if held := d.end - d.start; held > 0 {
			piece = min(piece, held)
		}
		if _, err := d.take(piece); err != nil {
			return err
		}
		n -= piece
	}
	return nil
}

// readBytes reads the next n bytes of the frame into memory of their own, and
// what the window does not hold yet straight from the stream.
func (d *SnapshotChunkReader) readBytes(n int) ([]byte, error) {
	if n == 0 {
		return nil, nil
	}
	if err := d.reserve(int64(n)); err != nil {
		return nil, err
	}
	p := make([]byte, n)
	held := copy(p, d.window[d.start:d.end])
	d.start += held
	d.front = max(d.front-n, 0)
	got, err := io.ReadFull(d.r, p[held:])
	d.left -= got
	if err != nil {
		return nil, &SnapshotChunkReadError{err}
	}
	return p, nil
}
