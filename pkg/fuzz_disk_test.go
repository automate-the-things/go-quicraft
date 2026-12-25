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

//go:build quicraft_fuzz

package quicraft

import (
	"bytes"
	"encoding/binary"
	"errors"
	"log/slog"
	"reflect"
	"runtime"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/golden"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// The targets in this file feed arbitrary bytes to the production decoders of
// the files the host reads at start and at import: the host identity file and
// the exported snapshot artifact's header and trailer. Each is seeded from the
// committed golden fixture of the current format, an empty input, and these
// malformed variants of the fixture:
//   - FuzzParseHostIdentity: one byte short, one byte too long, and a wrong
//     checksum.
//   - FuzzReadSnapshotArtifactHeader: one byte short of the fixed header, index
//     zero, an unknown compression, a wrong magic, the version after the
//     current one, and a fixed header alone that declares a membership one byte
//     over the limit or exactly at it.
//   - FuzzParseSnapshotArtifactTrailer: one byte short, one byte too long, and
//     a wrong magic.

// diskAllocSlack covers the error values and the header struct a decode
// allocates whatever its input.
const diskAllocSlack = 64 << 10

// silenceDiskFuzzLogger points the default logger at a discarding handler for
// the rest of the fuzz run and restores the previous one when it ends.
func silenceDiskFuzzLogger(f *testing.F) {
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	f.Cleanup(func() { slog.SetDefault(prev) })
}

// FuzzParseHostIdentity feeds arbitrary bytes to parseHostIdentity. A refusal
// is errHostIdentityMalformed with a zero identity; an accepted file encodes
// back to the same bytes.
func FuzzParseHostIdentity(f *testing.F) {
	silenceDiskFuzzLogger(f)
	fixture := golden.Load(f, "host-identity.bin")
	f.Add(fixture)
	f.Add(append([]byte(nil), fixture[:len(fixture)-1]...))
	f.Add(append(append([]byte(nil), fixture...), 0))
	badSum := append([]byte(nil), fixture...)
	badSum[len(badSum)-1] ^= 0xFF
	f.Add(badSum)
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, buf []byte) {
		got, err := parseHostIdentity(buf)
		if err != nil {
			if !errors.Is(err, errHostIdentityMalformed) || got != (hostIdentity{}) {
				t.Fatalf("refusal = (%+v, %v), want (zero, errHostIdentityMalformed)", got, err)
			}
			return
		}
		enc, err := marshalHostIdentity(got)
		if err != nil {
			t.Fatalf("marshalHostIdentity(%+v): %v", got, err)
		}
		if !bytes.Equal(enc, buf) {
			t.Fatalf("accepted file does not encode back to its bytes:\n got  %x\n want %x", enc, buf)
		}
	})
}

// FuzzReadSnapshotArtifactHeader feeds arbitrary bytes to
// readSnapshotArtifactHeader. A refusal is a *SnapshotArtifactError with a
// zero header and no raw bytes. An accepted input starts with the artifact
// magic and a version this binary reads. Its header holds the index, term,
// on-disk index and compression at their offsets in the input, with a non-zero
// index and a compression this binary reads, and its raw bytes are the input's
// prefix, as long as the fixed header plus the membership length it declares.
// The decode allocates at most proto.MaxDecodeMemoryFactor bytes per input
// byte, plus the membership buffer the header declares when that is within
// maxSnapshotArtifactMembLen (the buffer is sized before it is read), plus a
// fixed allowance.
func FuzzReadSnapshotArtifactHeader(f *testing.F) {
	silenceDiskFuzzLogger(f)
	fixture := golden.Load(f, "export-artifact.bin")
	f.Add(fixture)
	f.Add(append([]byte(nil), fixture[:snapshotArtifactFixedHeaderSize-1]...))
	zeroIndex := append([]byte(nil), fixture...)
	binary.LittleEndian.PutUint64(zeroIndex[12:20], 0)
	f.Add(zeroIndex)
	badCompression := append([]byte(nil), fixture...)
	binary.LittleEndian.PutUint16(badCompression[36:38], 0xFFFF)
	f.Add(badCompression)
	oversize := append([]byte(nil), fixture[:snapshotArtifactFixedHeaderSize]...)
	binary.LittleEndian.PutUint32(oversize[38:42], maxSnapshotArtifactMembLen+1)
	f.Add(oversize)
	atCap := append([]byte(nil), oversize...)
	binary.LittleEndian.PutUint32(atCap[38:42], maxSnapshotArtifactMembLen)
	f.Add(atCap)
	badMagic := append([]byte(nil), fixture...)
	badMagic[0] ^= 0xFF
	f.Add(badMagic)
	nextVersion := append([]byte(nil), fixture...)
	binary.LittleEndian.PutUint32(nextVersion[8:12], snapshotArtifactVersion+1)
	f.Add(nextVersion)
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, in []byte) {
		bound := uint64(proto.MaxDecodeMemoryFactor*len(in) + diskAllocSlack)
		if len(in) >= snapshotArtifactFixedHeaderSize {
			if declared := binary.LittleEndian.Uint32(in[38:42]); declared <= maxSnapshotArtifactMembLen {
				bound += uint64(declared)
			}
		}
		var (
			hdr snapshotArtifactHeader
			raw []byte
			err error
		)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		hdr, raw, err = readSnapshotArtifactHeader(bytes.NewReader(in))
		runtime.ReadMemStats(&after)
		if delta := after.TotalAlloc - before.TotalAlloc; delta > bound {
			t.Fatalf("readSnapshotArtifactHeader allocated %d bytes from %d, bound %d", delta, len(in), bound)
		}
		if err != nil {
			var aerr *SnapshotArtifactError
			if !errors.As(err, &aerr) {
				t.Fatalf("refusal is %T (%v), want *SnapshotArtifactError", err, err)
			}
			if raw != nil || !reflect.DeepEqual(hdr, snapshotArtifactHeader{}) {
				t.Fatalf("refusal returned header %+v and %d raw bytes", hdr, len(raw))
			}
			return
		}
		if !bytes.Equal(in[0:8], snapshotArtifactMagic[:]) {
			t.Fatalf("accepted magic %x", in[0:8])
		}
		if v := binary.LittleEndian.Uint32(in[8:12]); v != snapshotArtifactVersion && v != previousSnapshotArtifactVersion {
			t.Fatalf("accepted version %d; supported are %d and %d", v, snapshotArtifactVersion, previousSnapshotArtifactVersion)
		}
		if want := binary.LittleEndian.Uint64(in[12:20]); hdr.Index != want {
			t.Fatalf("Index = %d, the input holds %d", hdr.Index, want)
		}
		if want := binary.LittleEndian.Uint64(in[20:28]); hdr.Term != want {
			t.Fatalf("Term = %d, the input holds %d", hdr.Term, want)
		}
		if want := binary.LittleEndian.Uint64(in[28:36]); hdr.OnDiskIndex != want {
			t.Fatalf("OnDiskIndex = %d, the input holds %d", hdr.OnDiskIndex, want)
		}
		if want := binary.LittleEndian.Uint16(in[36:38]); uint16(hdr.Compression) != want {
			t.Fatalf("Compression = %d, the input holds %d", hdr.Compression, want)
		}
		if want := snapshotArtifactFixedHeaderSize + int(binary.LittleEndian.Uint32(in[38:42])); len(raw) != want {
			t.Fatalf("raw header is %d bytes, the input declares %d", len(raw), want)
		}
		if hdr.Index == 0 {
			t.Fatalf("accepted a header with index zero")
		}
		if !hdr.Compression.IsValid() {
			t.Fatalf("accepted a header with compression %d", hdr.Compression)
		}
		if len(raw) < snapshotArtifactFixedHeaderSize || len(raw) > len(in) || !bytes.Equal(raw, in[:len(raw)]) {
			t.Fatalf("raw header bytes (%d) are not the input's prefix (%d bytes)", len(raw), len(in))
		}
	})
}

// FuzzParseSnapshotArtifactTrailer feeds arbitrary bytes to
// parseSnapshotArtifactTrailer. A refusal is a *SnapshotArtifactError with a
// zero trailer; an accepted trailer encodes back to the same bytes.
func FuzzParseSnapshotArtifactTrailer(f *testing.F) {
	silenceDiskFuzzLogger(f)
	artifact := golden.Load(f, "export-artifact.bin")
	fixture := append([]byte(nil), artifact[len(artifact)-snapshotArtifactTrailerSize:]...)
	f.Add(fixture)
	f.Add(append([]byte(nil), fixture[:len(fixture)-1]...))
	f.Add(append(append([]byte(nil), fixture...), 0))
	badMagic := append([]byte(nil), fixture...)
	badMagic[0] ^= 0xFF
	f.Add(badMagic)
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, buf []byte) {
		got, err := parseSnapshotArtifactTrailer(buf)
		if err != nil {
			var aerr *SnapshotArtifactError
			if !errors.As(err, &aerr) || got != (snapshotArtifactTrailer{}) {
				t.Fatalf("refusal = (%+v, %v), want (zero, *SnapshotArtifactError)", got, err)
			}
			return
		}
		if enc := got.marshal(); !bytes.Equal(enc, buf) {
			t.Fatalf("accepted trailer does not encode back to its bytes:\n got  %x\n want %x", enc, buf)
		}
	})
}
