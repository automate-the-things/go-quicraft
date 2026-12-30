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

package transport

import (
	"bytes"
	"errors"
	"io"
	"runtime"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/golden"
)

// peerAuthLimits are the two messages of the second version and the limit of
// each.
var peerAuthLimits = []struct {
	name  string
	limit uint32
}{
	{"request", MaxPeerRequestSize},
	{"authenticator", MaxPeerAuthenticatorSize},
}

var goldenPeerAuthenticator = []byte("golden peer authenticator")

// TestGolden_PeerAuthenticatorFrame pins the frame of the second version in
// both directions, with its version and its two limits.
func TestGolden_PeerAuthenticatorFrame(t *testing.T) {
	if PeerAuthenticatorVersion != 0x02 {
		t.Fatalf("version = %#x, want 0x02", PeerAuthenticatorVersion)
	}
	if MaxPeerRequestSize != 65535 || MaxPeerAuthenticatorSize != 262144 {
		t.Fatalf("limits = %d and %d, want 65535 and 262144", MaxPeerRequestSize, MaxPeerAuthenticatorSize)
	}
	var buf bytes.Buffer
	if err := writePeerFrame(&buf, DefaultWireWindow(), PeerAuthenticatorVersion, MaxPeerAuthenticatorSize, goldenPeerAuthenticator); err != nil {
		t.Fatalf("writePeerFrame: %v", err)
	}
	golden.Check(t, "peer_authenticator_frame.bin", buf.Bytes())

	raw := golden.Load(t, "peer_authenticator_frame.bin")
	payload := append([]byte{0x02}, goldenPeerAuthenticator...)
	if want := peerProofFrameBytes(FlagPeerProof, uint32(len(payload)), payload); !bytes.Equal(raw, want) {
		t.Fatalf("golden frame = %x, want %x", raw, want)
	}
	r := bytes.NewReader(raw)
	got, err := readPeerFrame(r, DefaultWireWindow(), PeerAuthenticatorVersion, MaxPeerAuthenticatorSize)
	if err != nil {
		t.Fatalf("readPeerFrame: %v", err)
	}
	if !bytes.Equal(got, goldenPeerAuthenticator) {
		t.Fatalf("message = %q, want %q", got, goldenPeerAuthenticator)
	}
	if r.Len() != 0 {
		t.Fatalf("%d bytes left after the frame", r.Len())
	}
}

// leastAllocated returns the fewest bytes the process allocated while f ran,
// over several runs, so an allocation made elsewhere at the same time does
// not count against f.
func leastAllocated(f func()) uint64 {
	least := ^uint64(0)
	for range 20 {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		f()
		runtime.ReadMemStats(&after)
		least = min(least, after.TotalAlloc-before.TotalAlloc)
	}
	return least
}

// TestPeerAuthFrame_TooLargeRefused checks both limits of the second version
// on both ends, that the largest message passes, and that a declared length
// takes memory only for the bytes that arrive.
func TestPeerAuthFrame_TooLargeRefused(t *testing.T) {
	for _, tc := range peerAuthLimits {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			largest := bytes.Repeat([]byte{0xA5}, int(tc.limit))
			err := writePeerFrame(&buf, DefaultWireWindow(), PeerAuthenticatorVersion, tc.limit, append(largest, 0xA5))
			if !errors.Is(err, errPeerProofTooLarge) {
				t.Fatalf("write err = %v, want errPeerProofTooLarge", err)
			}
			if buf.Len() != 0 {
				t.Fatalf("a refused message wrote %d bytes", buf.Len())
			}

			if err := writePeerFrame(&buf, DefaultWireWindow(), PeerAuthenticatorVersion, tc.limit, largest); err != nil {
				t.Fatalf("write the largest message: %v", err)
			}
			got, err := readPeerFrame(&buf, DefaultWireWindow(), PeerAuthenticatorVersion, tc.limit)
			if err != nil || !bytes.Equal(got, largest) {
				t.Fatalf("read the largest message: err %v, equal %v", err, bytes.Equal(got, largest))
			}

			// No payload follows the header, so a reader that went on to
			// read one would fail differently.
			for _, length := range []uint32{1 + tc.limit + 1, 1 << 31, ^uint32(0)} {
				raw := peerProofFrameBytes(FlagPeerProof, length, nil)
				if _, err := readPeerFrame(bytes.NewReader(raw), DefaultWireWindow(), PeerAuthenticatorVersion, tc.limit); !errors.Is(err, errPeerProofTooLarge) {
					t.Fatalf("declared %d: read err = %v, want errPeerProofTooLarge", length, err)
				}
			}
		})
	}

	// A length within the limit whose bytes do not arrive.
	const most = 16 << 10
	for _, tc := range []struct {
		name    string
		version byte
		limit   uint32
	}{
		{"request", PeerAuthenticatorVersion, MaxPeerRequestSize},
		{"authenticator", PeerAuthenticatorVersion, MaxPeerAuthenticatorSize},
		{"proof of the first version", PeerProofVersion, MaxPeerProofSize},
	} {
		for _, arrived := range []int{0, 1, 100} {
			payload := bytes.Repeat([]byte{tc.version}, arrived)
			raw := peerProofFrameBytes(FlagPeerProof, 1+tc.limit, payload)
			wantEnd := io.ErrUnexpectedEOF
			if arrived == 0 {
				wantEnd = io.EOF
			}
			var err error
			got := leastAllocated(func() {
				_, err = readPeerFrame(bytes.NewReader(raw), DefaultWireWindow(), tc.version, tc.limit)
			})
			if !errors.Is(err, errPeerProofMissing) || !errors.Is(err, wantEnd) {
				t.Fatalf("%s, %d bytes arrived: err = %v, want errPeerProofMissing and %v", tc.name, arrived, err, wantEnd)
			}
			if got > most {
				t.Fatalf("%s: a declared length of %d with %d bytes arrived allocated %d bytes, want at most %d",
					tc.name, 1+tc.limit, arrived, got, most)
			}
		}
	}
}

// TestPeerAuthFrame_EmptyRefused checks that a frame without a message is
// refused by the reader, and an empty message by the writer.
func TestPeerAuthFrame_EmptyRefused(t *testing.T) {
	for _, tc := range peerAuthLimits {
		t.Run(tc.name, func(t *testing.T) {
			for name, raw := range map[string][]byte{
				"stream closed": nil,
				"no payload":    peerProofFrameBytes(FlagPeerProof, 0, nil),
				"version only":  peerProofFrameBytes(FlagPeerProof, 1, []byte{PeerAuthenticatorVersion}),
			} {
				msg, err := readPeerFrame(bytes.NewReader(raw), DefaultWireWindow(), PeerAuthenticatorVersion, tc.limit)
				if !errors.Is(err, errPeerProofMissing) {
					t.Fatalf("%s: err = %v, want errPeerProofMissing", name, err)
				}
				if msg != nil {
					t.Fatalf("%s: a refused frame returned a message", name)
				}
			}
			var buf bytes.Buffer
			for _, msg := range [][]byte{nil, {}} {
				if err := writePeerFrame(&buf, DefaultWireWindow(), PeerAuthenticatorVersion, tc.limit, msg); !errors.Is(err, errPeerProofMissing) {
					t.Fatalf("write err = %v, want errPeerProofMissing", err)
				}
			}
			if buf.Len() != 0 {
				t.Fatalf("an empty message wrote %d bytes", buf.Len())
			}
		})
	}
}

// TestPeerAuthFrame_Version1Refused checks that the reader of the second
// version refuses a frame of the first, the largest one included, and every
// other version.
func TestPeerAuthFrame_Version1Refused(t *testing.T) {
	for _, tc := range peerAuthLimits {
		t.Run(tc.name, func(t *testing.T) {
			for _, proof := range [][]byte{goldenPeerProof, make([]byte, MaxPeerProofSize)} {
				var buf bytes.Buffer
				if err := writePeerProofFrame(&buf, DefaultWireWindow(), proof); err != nil {
					t.Fatalf("writePeerProofFrame: %v", err)
				}
				if _, err := readPeerFrame(&buf, DefaultWireWindow(), PeerAuthenticatorVersion, tc.limit); !errors.Is(err, errPeerProofVersion) {
					t.Fatalf("a proof of %d bytes: err = %v, want errPeerProofVersion", len(proof), err)
				}
			}
			for _, v := range []byte{0x00, 0x03, 0xFF} {
				raw := peerProofFrameBytes(FlagPeerProof, 2, []byte{v, 'm'})
				if _, err := readPeerFrame(bytes.NewReader(raw), DefaultWireWindow(), PeerAuthenticatorVersion, tc.limit); !errors.Is(err, errPeerProofVersion) {
					t.Fatalf("version %#x: err = %v, want errPeerProofVersion", v, err)
				}
			}
		})
	}
}

// TestPeerProofFrame_Version2Refused checks that the reader of the first
// version refuses a request of the second for its version, the largest one
// included, and keeps its own limit for a longer frame.
func TestPeerProofFrame_Version2Refused(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int
		want error
	}{
		{"short request", 1, errPeerProofVersion},
		{"largest request", MaxPeerRequestSize, errPeerProofVersion},
		{"longer than a proof", MaxPeerProofSize + 1, errPeerProofTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := writePeerFrame(&buf, DefaultWireWindow(), PeerAuthenticatorVersion, MaxPeerAuthenticatorSize, make([]byte, tc.size)); err != nil {
				t.Fatalf("writePeerFrame: %v", err)
			}
			proof, err := readPeerProofFrame(&buf, DefaultWireWindow())
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			if proof != nil {
				t.Fatal("a refused frame returned a proof")
			}
		})
	}
}
