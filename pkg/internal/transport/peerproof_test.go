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
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/golden"
)

const peerProofTestDeadline = 30 * time.Second

// peerProofConnStates dials the listener once and returns the TLS state of
// the dialer's and of the acceptor's end of that one connection.
func peerProofConnStates(t *testing.T, ln *quic.Listener, client *tls.Config) (dialer, acceptor tls.ConnectionState) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), peerProofTestDeadline)
	defer cancel()
	type accepted struct {
		state tls.ConnectionState
		conn  *quic.Conn
		err   error
	}
	ch := make(chan accepted, 1)
	go func() {
		conn, err := ln.Accept(ctx)
		if err != nil {
			ch <- accepted{err: err}
			return
		}
		select {
		case <-conn.HandshakeComplete():
		case <-ctx.Done():
			ch <- accepted{conn: conn, err: ctx.Err()}
			return
		}
		ch <- accepted{state: conn.ConnectionState().TLS, conn: conn}
	}()
	conn, err := quic.DialAddr(ctx, ln.Addr().String(), client, &quic.Config{HandshakeIdleTimeout: peerProofTestDeadline})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.CloseWithError(0, "") }()
	var a accepted
	select {
	case a = <-ch:
	case <-ctx.Done():
		t.Fatal("acceptor never completed the handshake")
	}
	if a.conn != nil {
		defer func() { _ = a.conn.CloseWithError(0, "") }()
	}
	if a.err != nil {
		t.Fatalf("accept: %v", a.err)
	}
	return conn.ConnectionState().TLS, a.state
}

// TestPeerProof_ExporterValuesAgreeOnBothEnds is the ground the design
// stands on: over a real QUIC connection with the transport's own mTLS
// configuration, the dialer and the acceptor read the same dialer value and
// the same acceptor value, the two values differ, and a second connection
// between the same pair reads two other values.
func TestPeerProof_ExporterValuesAgreeOnBothEnds(t *testing.T) {
	pair, err := buildMTLSTLS(testMTLSConfig(t), nil)
	if err != nil {
		t.Fatalf("buildMTLSTLS: %v", err)
	}
	client := pair.client.Clone()
	// Two full handshakes; a resumed one would differ too, but the claim
	// under test is about two independent connections.
	client.ClientSessionCache = nil
	ln, err := quic.ListenAddr("127.0.0.1:0", pair.server, &quic.Config{HandshakeIdleTimeout: peerProofTestDeadline})
	if err != nil {
		t.Fatalf("quic.ListenAddr: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	var conns [2]peerProofBindings
	for i := range conns {
		dState, aState := peerProofConnStates(t, ln, client)
		dialerEnd, err := peerProofBindingsFor(dState)
		if err != nil {
			t.Fatalf("connection %d dialer bindings: %v", i, err)
		}
		acceptorEnd, err := peerProofBindingsFor(aState)
		if err != nil {
			t.Fatalf("connection %d acceptor bindings: %v", i, err)
		}
		if dialerEnd.dialer != acceptorEnd.dialer {
			t.Fatalf("connection %d: the two ends read different dialer values", i)
		}
		if dialerEnd.acceptor != acceptorEnd.acceptor {
			t.Fatalf("connection %d: the two ends read different acceptor values", i)
		}
		if dialerEnd.dialer == dialerEnd.acceptor {
			t.Fatalf("connection %d: the dialer and acceptor values are equal", i)
		}
		if dialerEnd.dialer == ([PeerProofBindingSize]byte{}) || dialerEnd.acceptor == ([PeerProofBindingSize]byte{}) {
			t.Fatalf("connection %d: an exporter value is all zero", i)
		}
		// The dialer proves over what the acceptor checks with, and the
		// other way round; neither end uses one value for both.
		dOwn, dPeer := dialerEnd.forRole(true)
		aOwn, aPeer := acceptorEnd.forRole(false)
		if !bytes.Equal(dOwn, aPeer) || !bytes.Equal(aOwn, dPeer) {
			t.Fatalf("connection %d: a proved value is not the value the peer checks with", i)
		}
		if bytes.Equal(dOwn, dPeer) || bytes.Equal(aOwn, aPeer) {
			t.Fatalf("connection %d: one end uses one value to prove and to check", i)
		}
		conns[i] = dialerEnd
	}
	if conns[0].dialer == conns[1].dialer || conns[0].acceptor == conns[1].acceptor ||
		conns[0].dialer == conns[1].acceptor || conns[0].acceptor == conns[1].dialer {
		t.Fatal("two connections of the same pair share an exporter value")
	}
}

// TestPeerProof_ForRoleReturnsCopies checks that a hook changing the slice
// it was given cannot change the value the transport checks with.
func TestPeerProof_ForRoleReturnsCopies(t *testing.T) {
	var b peerProofBindings
	b.dialer[0], b.acceptor[0] = 1, 2
	own, peer := b.forRole(true)
	own[0], peer[0] = 9, 9
	if b.dialer[0] != 1 || b.acceptor[0] != 2 {
		t.Fatal("forRole handed out the bindings' own memory")
	}
}

// TestPeerProof_BindingRefusedWithoutTLS13 checks that a state that is not
// a completed TLS 1.3 handshake gives no value.
func TestPeerProof_BindingRefusedWithoutTLS13(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state tls.ConnectionState
	}{
		{"zero state", tls.ConnectionState{}},
		{"handshake not complete", tls.ConnectionState{Version: tls.VersionTLS13}},
		{"TLS 1.2", tls.ConnectionState{Version: tls.VersionTLS12, HandshakeComplete: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, err := peerProofBindingsFor(tc.state)
			if !errors.Is(err, errPeerProofBinding) {
				t.Fatalf("err = %v, want errPeerProofBinding", err)
			}
			if b != (peerProofBindings{}) {
				t.Fatal("a refused state returned values")
			}
		})
	}
}

// TestPeerProof_LabelsPinned pins the labels, sizes, flag and version. A
// change to any of them is a new proof version (docs/quic-transport/
// engineering.md, "Peer verification").
func TestPeerProof_LabelsPinned(t *testing.T) {
	if PeerProofDialerLabel != "EXPERIMENTAL quicraft peer proof v1 dialer" {
		t.Fatalf("dialer label = %q", PeerProofDialerLabel)
	}
	if PeerProofAcceptorLabel != "EXPERIMENTAL quicraft peer proof v1 acceptor" {
		t.Fatalf("acceptor label = %q", PeerProofAcceptorLabel)
	}
	if PeerProofBindingSize != 32 {
		t.Fatalf("binding size = %d", PeerProofBindingSize)
	}
	if PeerProofVersion != 0x01 {
		t.Fatalf("proof version = %#x", PeerProofVersion)
	}
	if MaxPeerProofSize != 65535 {
		t.Fatalf("max proof size = %d", MaxPeerProofSize)
	}
	if FlagPeerProof != 0x04 || FlagPeerProof&(FlagCompressed|FlagSnapshot) != 0 {
		t.Fatalf("FlagPeerProof = %#x, want 0x04 sharing no bit with another flag", FlagPeerProof)
	}
}

var goldenPeerProof = []byte("golden peer proof")

// TestGolden_PeerProofFrame pins the peer-proof frame in both directions.
func TestGolden_PeerProofFrame(t *testing.T) {
	var buf bytes.Buffer
	if err := writePeerProofFrame(&buf, DefaultWireWindow(), goldenPeerProof); err != nil {
		t.Fatalf("writePeerProofFrame: %v", err)
	}
	golden.Check(t, "peer_proof_frame.bin", buf.Bytes())

	raw := golden.Load(t, "peer_proof_frame.bin")
	if raw[3] != byte(FlagPeerProof) || raw[FrameHeaderSize] != PeerProofVersion {
		t.Fatalf("golden frame flags %#x version %#x", raw[3], raw[FrameHeaderSize])
	}
	r := bytes.NewReader(raw)
	proof, err := readPeerProofFrame(r, DefaultWireWindow())
	if err != nil {
		t.Fatalf("readPeerProofFrame: %v", err)
	}
	if !bytes.Equal(proof, goldenPeerProof) {
		t.Fatalf("proof = %q, want %q", proof, goldenPeerProof)
	}
	if r.Len() != 0 {
		t.Fatalf("%d bytes left after the frame", r.Len())
	}
}

// peerProofFrameBytes builds a peer-proof frame by hand: header flags,
// declared payload length and payload are the caller's.
func peerProofFrameBytes(flags FrameFlags, length uint32, payload []byte) []byte {
	buf := make([]byte, FrameHeaderSize, FrameHeaderSize+len(payload))
	buf[0], buf[1], buf[2], buf[3] = MagicByte0, MagicByte1, WireVersion, byte(flags)
	binary.BigEndian.PutUint32(buf[4:], length)
	return append(buf, payload...)
}

// TestPeerProofFrame_TooLargeRefused checks both ends of the size limit.
func TestPeerProofFrame_TooLargeRefused(t *testing.T) {
	var buf bytes.Buffer
	if err := writePeerProofFrame(&buf, DefaultWireWindow(), make([]byte, MaxPeerProofSize+1)); !errors.Is(err, errPeerProofTooLarge) {
		t.Fatalf("write err = %v, want errPeerProofTooLarge", err)
	}
	if buf.Len() != 0 {
		t.Fatalf("a refused proof wrote %d bytes", buf.Len())
	}

	// The largest proof passes both ways.
	largest := bytes.Repeat([]byte{0xA5}, MaxPeerProofSize)
	if err := writePeerProofFrame(&buf, DefaultWireWindow(), largest); err != nil {
		t.Fatalf("write the largest proof: %v", err)
	}
	got, err := readPeerProofFrame(&buf, DefaultWireWindow())
	if err != nil || !bytes.Equal(got, largest) {
		t.Fatalf("read the largest proof: err %v, equal %v", err, bytes.Equal(got, largest))
	}

	// A header that declares one byte more is refused before any payload
	// is read: no payload follows, so a read would fail differently.
	raw := peerProofFrameBytes(FlagPeerProof, maxPeerProofPayload+1, nil)
	if _, err := readPeerProofFrame(bytes.NewReader(raw), DefaultWireWindow()); !errors.Is(err, errPeerProofTooLarge) {
		t.Fatalf("read err = %v, want errPeerProofTooLarge", err)
	}
}

// TestPeerProofFrame_UnknownVersionRefused checks that a proof version this
// build does not speak is refused.
func TestPeerProofFrame_UnknownVersionRefused(t *testing.T) {
	for _, v := range []byte{0x00, 0x02, 0xFF} {
		raw := peerProofFrameBytes(FlagPeerProof, 4, []byte{v, 'p', 'r', 'f'})
		if _, err := readPeerProofFrame(bytes.NewReader(raw), DefaultWireWindow()); !errors.Is(err, errPeerProofVersion) {
			t.Fatalf("version %#x: err = %v, want errPeerProofVersion", v, err)
		}
	}
}

// TestPeerProofFrame_MissingProofRefused checks every way a first frame can
// fail to carry a proof: another frame, a short read, an empty payload, a
// version byte with no proof, and an empty proof on the sending side.
func TestPeerProofFrame_MissingProofRefused(t *testing.T) {
	msg := make([]byte, FrameHeaderSize+3)
	if _, err := MarshalFrame(msg, []byte("msg"), FlagNone); err != nil {
		t.Fatalf("MarshalFrame: %v", err)
	}
	for _, tc := range []struct {
		name string
		raw  []byte
	}{
		{"message frame", msg},
		{"compressed proof flag", peerProofFrameBytes(FlagPeerProof|FlagCompressed, 2, []byte{PeerProofVersion, 'p'})},
		{"snapshot proof flag", peerProofFrameBytes(FlagPeerProof|FlagSnapshot, 2, []byte{PeerProofVersion, 'p'})},
		{"stream closed", nil},
		{"short header", []byte{MagicByte0, MagicByte1}},
		{"no payload", peerProofFrameBytes(FlagPeerProof, 0, nil)},
		{"version only", peerProofFrameBytes(FlagPeerProof, 1, []byte{PeerProofVersion})},
		{"short payload", peerProofFrameBytes(FlagPeerProof, 9, []byte{PeerProofVersion, 'p'})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proof, err := readPeerProofFrame(bytes.NewReader(tc.raw), DefaultWireWindow())
			if !errors.Is(err, errPeerProofMissing) {
				t.Fatalf("err = %v, want errPeerProofMissing", err)
			}
			if proof != nil {
				t.Fatal("a refused frame returned a proof")
			}
		})
	}
	var buf bytes.Buffer
	if err := writePeerProofFrame(&buf, DefaultWireWindow(), nil); !errors.Is(err, errPeerProofMissing) {
		t.Fatalf("write empty proof err = %v, want errPeerProofMissing", err)
	}
	if buf.Len() != 0 {
		t.Fatalf("an empty proof wrote %d bytes", buf.Len())
	}
}

// TestPeerProofFrame_HeaderRefused checks that the proof reader applies the
// same magic and frame-version gate as every other frame.
func TestPeerProofFrame_HeaderRefused(t *testing.T) {
	raw := peerProofFrameBytes(FlagPeerProof, 2, []byte{PeerProofVersion, 'p'})
	raw[0] ^= 0xFF
	if _, err := readPeerProofFrame(bytes.NewReader(raw), DefaultWireWindow()); !errors.Is(err, ErrInvalidMagic) {
		t.Fatalf("bad magic err = %v, want ErrInvalidMagic", err)
	}
	raw = peerProofFrameBytes(FlagPeerProof, 2, []byte{PeerProofVersion, 'p'})
	raw[2] = 0xEE
	var fv *FrameVersionError
	if _, err := readPeerProofFrame(bytes.NewReader(raw), DefaultWireWindow()); !errors.As(err, &fv) {
		t.Fatalf("bad frame version err = %v, want *FrameVersionError", err)
	}
}

// TestValidateFrameHeader_StillRefusesProofFlag checks that the message and
// snapshot path keeps refusing FlagPeerProof, alone or with another flag:
// only readPeerProofFrame accepts it.
func TestValidateFrameHeader_StillRefusesProofFlag(t *testing.T) {
	for _, flags := range []FrameFlags{FlagPeerProof, FlagPeerProof | FlagCompressed, FlagPeerProof | FlagSnapshot} {
		buf := make([]byte, FrameHeaderSize+1)
		if _, err := MarshalFrame(buf, []byte{PeerProofVersion}, flags); err != nil {
			t.Fatalf("MarshalFrame(%#x): %v", flags, err)
		}
		if err := ValidateFrameHeader(buf); !errors.Is(err, ErrUnknownFrameFlags) {
			t.Fatalf("ValidateFrameHeader(%#x) = %v, want ErrUnknownFrameFlags", flags, err)
		}
		if _, _, err := ReadFrameHeader(bytes.NewReader(buf)); !errors.Is(err, ErrUnknownFrameFlags) {
			t.Fatalf("ReadFrameHeader(%#x) = %v, want ErrUnknownFrameFlags", flags, err)
		}
	}
	var buf bytes.Buffer
	if err := writePeerProofFrame(&buf, DefaultWireWindow(), goldenPeerProof); err != nil {
		t.Fatalf("writePeerProofFrame: %v", err)
	}
	if err := ValidateFrameHeader(buf.Bytes()); !errors.Is(err, ErrUnknownFrameFlags) {
		t.Fatalf("a written proof frame passed ValidateFrameHeader: %v", err)
	}
}
