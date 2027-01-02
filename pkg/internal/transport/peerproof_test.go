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
	"io"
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

// openProofStream opens the proof stream of a new connection and returns the
// exchange of the named end with the peer's connection and stream. The
// exchange is bounded as the transport bounds it: on the acceptor also by the
// life of the connection.
func openProofStream(t *testing.T, dialer bool) (x *peerExchange, peer *quic.Conn, peerStream *quic.Stream) {
	t.Helper()
	dialConn, acceptConn := connWithStreamLimit(t, 1)
	ctx, cancel := context.WithTimeout(context.Background(), peerProofTestDeadline)
	t.Cleanup(cancel)
	dialed, err := dialConn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("open the proof stream: %v", err)
	}
	// The acceptor learns of the stream with the first byte on it.
	if _, err := dialed.Write([]byte{0}); err != nil {
		t.Fatalf("write the first byte: %v", err)
	}
	accepted, err := acceptConn.AcceptStream(ctx)
	if err != nil {
		t.Fatalf("accept the proof stream: %v", err)
	}
	if _, err := accepted.Read(make([]byte, 1)); err != nil {
		t.Fatalf("read the first byte: %v", err)
	}
	if dialer {
		return &peerExchange{ctx: ctx, conn: dialConn, win: DefaultWireWindow(), stream: dialed}, acceptConn, accepted
	}
	inbound, stop := context.WithTimeout(acceptConn.Context(), peerProofTestDeadline)
	t.Cleanup(stop)
	return &peerExchange{ctx: inbound, conn: acceptConn, inbound: true, win: DefaultWireWindow(), stream: accepted}, dialConn, dialed
}

// eachFrameVersion runs test for each end and the frame of each version.
func eachFrameVersion(t *testing.T, test func(t *testing.T, dialer bool, version byte, limit uint32)) {
	t.Helper()
	for _, v := range []struct {
		name    string
		version byte
		limit   uint32
	}{
		{"version 1", PeerProofVersion, MaxPeerProofSize},
		{"version 2", PeerAuthenticatorVersion, MaxPeerAuthenticatorSize},
	} {
		for _, dialer := range []bool{true, false} {
			t.Run(v.name+"/"+sideName(dialer), func(t *testing.T) { test(t, dialer, v.version, v.limit) })
		}
	}
}

// TestPeerProofFrame_FramingErrorSurvivesClose: a malformed frame that was read
// completely refuses the peer with its own reason, also when the peer closed
// the connection normally before the failure is classified.
func TestPeerProofFrame_FramingErrorSurvivesClose(t *testing.T) {
	eachFrameVersion(t, func(t *testing.T, dialer bool, version byte, limit uint32) {
		good := func() []byte { return peerProofFrameBytes(FlagPeerProof, 2, []byte{version, 'p'}) }
		badMagic, badVersion := good(), good()
		badMagic[0] ^= 0xFF
		badVersion[2] = 0xEE
		for _, tc := range []struct {
			name  string
			frame []byte
			want  PeerVerificationReason
		}{
			{"bytes after the last frame", append(good(), 0), PeerVerificationNoProof},
			{"bad magic", badMagic, PeerVerificationNoProof},
			{"unsupported frame version", badVersion, PeerVerificationNoProof},
			{"bad flags", peerProofFrameBytes(FlagPeerProof|FlagCompressed, 2, []byte{version, 'p'}), PeerVerificationNoProof},
			{"no payload", peerProofFrameBytes(FlagPeerProof, 0, nil), PeerVerificationNoProof},
			{"no message", peerProofFrameBytes(FlagPeerProof, 1, []byte{version}), PeerVerificationNoProof},
			{"over the limit", peerProofFrameBytes(FlagPeerProof, limit+2, nil), PeerVerificationProofTooLarge},
			{"unknown version", peerProofFrameBytes(FlagPeerProof, 2, []byte{0xEE, 'p'}), PeerVerificationUnknownVersion},
		} {
			t.Run(tc.name, func(t *testing.T) {
				x, peer, stream := openProofStream(t, dialer)
				if _, err := stream.Write(tc.frame); err != nil {
					t.Fatalf("write the frame: %v", err)
				}
				_, err := readPeerFrame(x.stream, x.win, version, limit)
				if err == nil {
					err = readPeerStreamEnd(x.stream)
				}
				if err == nil {
					t.Fatal("the malformed frame was read")
				}
				_ = peer.CloseWithError(0, "going away")
				<-x.conn.Context().Done()
				wantReason(t, sideName(dialer), x.fail(PeerVerificationNoProof, err), tc.want)
			})
		}
	})
}

// takenReader passes reads on to r and closes taken when it is asked for more
// after it has handed out want bytes.
type takenReader struct {
	r     io.Reader
	want  int
	taken chan struct{}
}

func (r *takenReader) Read(p []byte) (int, error) {
	if r.want == 0 {
		r.want = -1
		close(r.taken)
	}
	n, err := r.r.Read(p)
	r.want -= n
	return n, err
}

// cutFrames returns the starts of a frame of version that end inside it: in the
// header, right after it, and in the first and in a later piece of the payload.
func cutFrames(version byte) map[string][]byte {
	later := make([]byte, peerFrameScratch+100)
	later[0] = version
	return map[string][]byte{
		"part of the header":        {MagicByte0, MagicByte1},
		"header alone":              peerProofFrameBytes(FlagPeerProof, 9, nil),
		"part of the payload":       peerProofFrameBytes(FlagPeerProof, 9, []byte{version, 'p'}),
		"part of a longer payload":  peerProofFrameBytes(FlagPeerProof, 2*peerFrameScratch, later),
		"whole pieces of a payload": peerProofFrameBytes(FlagPeerProof, 2*peerFrameScratch, later[:peerFrameScratch]),
	}
}

// TestPeerProofFrame_CutShortIsConnectionLost: a frame the end of the
// connection cut short was never read completely, so nothing is refused. The
// connection ends only once the reader has taken what was sent of the frame and
// waits for the rest.
func TestPeerProofFrame_CutShortIsConnectionLost(t *testing.T) {
	eachFrameVersion(t, func(t *testing.T, dialer bool, version byte, limit uint32) {
		cases := cutFrames(version)
		cases["nothing sent"] = nil
		for name, sent := range cases {
			t.Run(name, func(t *testing.T) {
				x, peer, stream := openProofStream(t, dialer)
				if _, err := stream.Write(sent); err != nil {
					t.Fatalf("write the start of the frame: %v", err)
				}
				r := &takenReader{r: x.stream, want: len(sent), taken: make(chan struct{})}
				read := make(chan error, 1)
				go func() {
					_, err := readPeerFrame(r, x.win, version, limit)
					read <- err
				}()
				select {
				case <-r.taken:
				case err := <-read:
					t.Fatalf("the read ended before the connection did: %v", err)
				case <-x.ctx.Done():
					t.Fatal("the reader never took the start of the frame")
				}
				_ = peer.CloseWithError(0, "going away")
				if err := x.fail(PeerVerificationNoProof, <-read); !errors.Is(err, errPeerProofConnLost) {
					t.Fatalf("err = %v, want errPeerProofConnLost", err)
				}
			})
		}
	})
}

// readEndedStream has the peer send sent and end its stream, reads a frame, and
// then ends the connection before it returns what the exchange reports.
func readEndedStream(t *testing.T, dialer bool, version byte, limit uint32, sent []byte) error {
	t.Helper()
	x, peer, stream := openProofStream(t, dialer)
	if _, err := stream.Write(sent); err != nil {
		t.Fatalf("write the start of the frame: %v", err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("end the stream: %v", err)
	}
	_, err := readPeerFrame(x.stream, x.win, version, limit)
	if err == nil {
		t.Fatal("the cut frame was read")
	}
	_ = peer.CloseWithError(0, "going away")
	<-x.conn.Context().Done()
	return x.fail(PeerVerificationNoProof, err)
}

// TestPeerProofFrame_CutShortByTheStreamIsRefused: a peer that ends its stream
// inside a frame has sent a malformed one, also when the connection has ended
// by the time the failure is classified.
func TestPeerProofFrame_CutShortByTheStreamIsRefused(t *testing.T) {
	eachFrameVersion(t, func(t *testing.T, dialer bool, version byte, limit uint32) {
		for name, sent := range cutFrames(version) {
			t.Run(name, func(t *testing.T) {
				wantReason(t, sideName(dialer), readEndedStream(t, dialer, version, limit, sent), PeerVerificationNoProof)
			})
		}
	})
}

// TestPeerProofFrame_StreamEndedBeforeAFrame: a stream that ends where a frame
// would start holds no malformed frame. A host without a hook that stops ends
// the stream so, and then the connection: that is a lost connection.
func TestPeerProofFrame_StreamEndedBeforeAFrame(t *testing.T) {
	eachFrameVersion(t, func(t *testing.T, dialer bool, version byte, limit uint32) {
		if err := readEndedStream(t, dialer, version, limit, nil); !errors.Is(err, errPeerProofConnLost) {
			t.Fatalf("err = %v, want errPeerProofConnLost", err)
		}
	})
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
