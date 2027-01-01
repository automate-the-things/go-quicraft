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
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/qlog"
	"github.com/quic-go/quic-go/qlogwriter"
	"github.com/quic-go/quic-go/quicvarint"
	"golang.org/x/crypto/cryptobyte"
)

// updatingRFCsLeaf issues a loopback leaf with the given extra extensions and
// returns it as a certificate that is ready to present.
func updatingRFCsLeaf(t *testing.T, ca *reloadCA, extra ...pkix.Extension) tls.Certificate {
	t.Helper()
	return updatingRFCsLeafFor(t, ca, "localhost", extra...)
}

// updatingRFCsLeafFor is updatingRFCsLeaf for another DNS name. A subject
// alternative name among the extra extensions takes the place of dnsName.
func updatingRFCsLeafFor(t *testing.T, ca *reloadCA, dnsName string, extra ...pkix.Extension) tls.Certificate {
	t.Helper()
	key := newReloadKey(t)
	tmpl := &x509.Certificate{
		SerialNumber:    big.NewInt(7),
		Subject:         pkix.Name{CommonName: "localhost"},
		DNSNames:        []string{dnsName},
		NotBefore:       time.Now().Add(-time.Minute),
		NotAfter:        time.Now().Add(time.Hour),
		KeyUsage:        x509.KeyUsageDigitalSignature,
		ExtKeyUsage:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		ExtraExtensions: extra,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatalf("create leaf: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// unsigned replaces the signature of leaf by id-alg-unsigned and an empty
// value, the form of RFC 9925 §3.1.
func unsigned(t *testing.T, leaf tls.Certificate) tls.Certificate {
	t.Helper()
	var outer struct {
		TBS       asn1.RawValue
		Algorithm pkix.AlgorithmIdentifier
		Signature asn1.BitString
	}
	if rest, err := asn1.Unmarshal(leaf.Certificate[0], &outer); err != nil || len(rest) != 0 {
		t.Fatalf("parse leaf: %v (%d trailing bytes)", err, len(rest))
	}
	was, err := asn1.Marshal(outer.Algorithm)
	if err != nil {
		t.Fatalf("marshal signature algorithm: %v", err)
	}
	outer.Algorithm = pkix.AlgorithmIdentifier{Algorithm: asn1.ObjectIdentifier{1, 3, 6, 1, 5, 5, 7, 6, 36}}
	outer.Signature = asn1.BitString{}
	now, err := asn1.Marshal(outer.Algorithm)
	if err != nil {
		t.Fatalf("marshal id-alg-unsigned: %v", err)
	}
	if len(was) != len(now) || bytes.Count(outer.TBS.FullBytes, was) != 1 {
		t.Fatalf("setup: the algorithm identifier %x cannot be replaced in place", was)
	}
	outer.TBS = asn1.RawValue{FullBytes: bytes.Replace(outer.TBS.FullBytes, was, now, 1)}
	der, err := asn1.Marshal(outer)
	if err != nil {
		t.Fatalf("marshal unsigned leaf: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: leaf.PrivateKey}
}

// loopbackPair returns the two ends of one loopback connection. A net.Pipe has
// no buffer, so a side that refuses its peer half way through the peer's flight
// would block on its alert until the deadline.
func loopbackPair(t *testing.T) (serverEnd, clientEnd net.Conn) {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	var dialer net.Dialer
	if clientEnd, err = dialer.DialContext(t.Context(), "tcp", ln.Addr().String()); err != nil {
		t.Fatalf("dial: %v", err)
	}
	if serverEnd, err = ln.Accept(); err != nil {
		t.Fatalf("accept: %v", err)
	}
	for _, end := range []net.Conn{serverEnd, clientEnd} {
		t.Cleanup(func() { _ = end.Close() })
		if err := end.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
			t.Fatalf("set deadline: %v", err)
		}
	}
	return serverEnd, clientEnd
}

// updatingRFCsHandshake runs one handshake and returns what each side made of
// it. The client reads after its handshake, because a TLS 1.3 server judges the
// client certificate after the client has finished. A client configuration that
// names no server expects "localhost".
func updatingRFCsHandshake(t *testing.T, server, client *tls.Config) (serverErr, clientErr error) {
	t.Helper()
	serverEnd, clientEnd := loopbackPair(t)
	done := make(chan error, 1)
	go func() {
		conn := tls.Server(serverEnd, server)
		err := conn.HandshakeContext(t.Context())
		_ = conn.Close()
		done <- err
	}()
	client = client.Clone()
	if client.ServerName == "" {
		client.ServerName = "localhost"
	}
	conn := tls.Client(clientEnd, client)
	clientErr = conn.HandshakeContext(t.Context())
	if clientErr == nil {
		if _, err := conn.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
			clientErr = err
		}
	}
	_ = clientEnd.Close()
	return <-done, clientErr
}

// TestUpdatingRFCs_LeafRefusedInHandshake checks on both sides of a handshake
// that the production configuration refuses a leaf with a critical extension it
// does not know (RFC 5280 §6.1.5 (f) with erratum 9259) and a leaf without a
// signature (RFC 9925 §4).
func TestUpdatingRFCs_LeafRefusedInHandshake(t *testing.T) {
	ca := newReloadCA(t, "updating-rfcs-ca")
	good := peerPair(t, mtlsFor(t, ca, newReloadKey(t), 2, ca))
	unknown := pkix.Extension{Id: asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 32473, 1}, Value: []byte{5, 0}}
	critical := unknown
	critical.Critical = true

	isUnhandled := func(err error) bool {
		var want x509.UnhandledCriticalExtension
		return errors.As(err, &want)
	}
	isUnknownAuthority := func(err error) bool {
		var want x509.UnknownAuthorityError
		return errors.As(err, &want)
	}
	for _, tc := range []struct {
		name    string
		leaf    tls.Certificate
		refused func(error) bool
	}{
		{"unknown non-critical extension", updatingRFCsLeaf(t, ca, unknown), nil},
		{"unknown critical extension", updatingRFCsLeaf(t, ca, critical), isUnhandled},
		{"unsigned", unsigned(t, updatingRFCsLeaf(t, ca)), isUnknownAuthority},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := peerPair(t, &MTLSConfig{CACert: ca.pem, Certificate: &tc.leaf})
			serverErr, dialErr := updatingRFCsHandshake(t, good.server, peer.client)
			acceptErr, clientErr := updatingRFCsHandshake(t, peer.server, good.client)
			if tc.refused == nil {
				if err := errors.Join(serverErr, dialErr, acceptErr, clientErr); err != nil {
					t.Fatalf("handshake with an acceptable leaf: %v", err)
				}
				return
			}
			if !tc.refused(serverErr) {
				t.Errorf("listener's verdict on the leaf = %v (%T)", serverErr, serverErr)
			}
			if !tc.refused(clientErr) {
				t.Errorf("dialer's verdict on the leaf = %v (%T)", clientErr, clientErr)
			}
		})
	}
}

// initialSCID is the connection ID exchangeInitials sends as its own.
var initialSCID = []byte{0xc1, 0xd2, 0xe3, 0xf4, 5, 6, 7, 8}

// initialKeys protects the Initial packets of one direction with AES-GCM (RFC
// 9001 §5). Under GODEBUG=fips140=only crypto/cipher has no GCM that takes the
// nonce of its caller, which the nonce of a QUIC packet is. It has counter mode,
// so the tag is computed here.
type initialKeys struct {
	key cipher.Block
	iv  []byte
	hp  cipher.Block
}

// initialTagSize is the size of the authentication tag of a packet.
const initialTagSize = aes.BlockSize

// newInitialKeys derives the keys of the direction label names, "client in" or
// "server in", from the client's first destination connection ID, as RFC 9001
// §5.2 prescribes. Both sides can do that, so a test needs nothing from
// quic-go's internals to read what a listener sends.
func newInitialKeys(t *testing.T, dcid []byte, label string) initialKeys {
	t.Helper()
	saltV1 := []byte{
		0x38, 0x76, 0x2c, 0xf7, 0xf5, 0x59, 0x34, 0xb3, 0x4d, 0x17,
		0x9a, 0xe6, 0xa4, 0xc8, 0x0c, 0xad, 0xcc, 0xbb, 0x7f, 0x0a,
	}
	secret, err := hkdf.Extract(sha256.New, dcid, saltV1)
	if err != nil {
		t.Fatalf("extract the initial secret: %v", err)
	}
	expand := func(secret []byte, label string, size int) []byte {
		label = "tls13 " + label
		info := append([]byte{0, byte(size), byte(len(label))}, label...)
		out, err := hkdf.Expand(sha256.New, secret, string(append(info, 0)), size)
		if err != nil {
			t.Fatalf("expand %q: %v", label, err)
		}
		return out
	}
	block := func(key []byte) cipher.Block {
		b, err := aes.NewCipher(key)
		if err != nil {
			t.Fatalf("AES: %v", err)
		}
		return b
	}
	secret = expand(secret, label, sha256.Size)
	return initialKeys{
		key: block(expand(secret, "quic key", 16)),
		iv:  expand(secret, "quic iv", 12),
		hp:  block(expand(secret, "quic hp", 16)),
	}
}

// counter returns the given counter block of a packet: its nonce (RFC 9001
// §5.3) and the number of the block. Block 1 masks the tag, and the data starts
// at block 2 (NIST SP 800-38D §7.1).
func (k initialKeys) counter(number, block uint32) []byte {
	nonce := bytes.Clone(k.iv)
	tail := nonce[len(nonce)-4:]
	binary.BigEndian.PutUint32(tail, binary.BigEndian.Uint32(tail)^number)
	return binary.BigEndian.AppendUint32(nonce, block)
}

// crypt encrypts or decrypts the payload of a packet.
func (k initialKeys) crypt(number uint32, payload []byte) []byte {
	out := make([]byte, len(payload))
	cipher.NewCTR(k.key, k.counter(number, 2)).XORKeyStream(out, payload)
	return out
}

// tag returns the authentication tag of a packet (NIST SP 800-38D §6.4, §7.1).
func (k initialKeys) tag(number uint32, header, ciphertext []byte) []byte {
	var hashKey, hash [aes.BlockSize]byte
	k.key.Encrypt(hashKey[:], hashKey[:])
	lengths := binary.BigEndian.AppendUint64(nil, uint64(len(header))*8)
	lengths = binary.BigEndian.AppendUint64(lengths, uint64(len(ciphertext))*8)
	for _, part := range [][]byte{header, ciphertext, lengths} {
		for len(part) > 0 { // a short last block counts as padded with zeros
			part = part[subtle.XORBytes(hash[:], hash[:], part):]
			hash = gcmMultiply(hash, hashKey)
		}
	}
	tag := make([]byte, initialTagSize)
	k.key.Encrypt(tag, k.counter(number, 1))
	subtle.XORBytes(tag, tag, hash[:])
	return tag
}

// gcmMultiply multiplies two blocks in the field of GCM (NIST SP 800-38D §6.3).
func gcmMultiply(x, y [aes.BlockSize]byte) (product [aes.BlockSize]byte) {
	var high, low uint64
	yHigh, yLow := binary.BigEndian.Uint64(y[:8]), binary.BigEndian.Uint64(y[8:])
	for i := range 8 * len(x) {
		if x[i/8]>>(7-i%8)&1 == 1 {
			high, low = high^yHigh, low^yLow
		}
		reduce := yLow & 1 * 0xe1 << 56
		yHigh, yLow = yHigh>>1^reduce, yLow>>1|yHigh<<63
	}
	binary.BigEndian.PutUint64(product[:8], high)
	binary.BigEndian.PutUint64(product[8:], low)
	return product
}

// mask returns the header protection mask for the packet whose packet number
// starts at offset (RFC 9001 §5.4).
func (k initialKeys) mask(packet []byte, offset int) []byte {
	mask := make([]byte, aes.BlockSize)
	k.hp.Encrypt(mask, packet[offset+4:offset+4+aes.BlockSize])
	return mask
}

// sealInitial returns a datagram with one client Initial packet that carries
// data at offset of the CRYPTO stream.
func (k initialKeys) sealInitial(t *testing.T, dcid []byte, number uint32, offset int, data []byte) []byte {
	t.Helper()
	const datagramSize, numberSize = 1200, 4
	packet := []byte{0xc0 | (numberSize - 1), 0, 0, 0, 1} // Initial, version 1
	packet = append(append(packet, byte(len(dcid))), dcid...)
	packet = append(append(packet, byte(len(initialSCID))), initialSCID...)
	packet = append(packet, 0) // no token
	packet = quicvarint.AppendWithLen(packet, uint64(datagramSize-len(packet)-2), 2)
	numberAt := len(packet)
	packet = binary.BigEndian.AppendUint32(packet, number)

	payload := quicvarint.Append([]byte{6}, uint64(offset)) // CRYPTO
	payload = quicvarint.Append(payload, uint64(len(data)))
	payload = append(payload, data...)
	padding := datagramSize - len(packet) - len(payload) - initialTagSize
	if padding < 0 {
		t.Fatalf("setup: %d bytes of CRYPTO data do not fit in one datagram", len(data))
	}
	payload = append(payload, make([]byte, padding)...)

	ciphertext := k.crypt(number, payload)
	tag := k.tag(number, packet, ciphertext)
	packet = append(append(packet, ciphertext...), tag...)
	mask := k.mask(packet, numberAt)
	packet[0] ^= mask[0] & 0x0f
	for i := range numberSize {
		packet[numberAt+i] ^= mask[1+i]
	}
	return packet
}

// openInitial returns the frames of a packet that ends where the slice ends.
func (k initialKeys) openInitial(t *testing.T, packet []byte, numberAt int) []byte {
	t.Helper()
	if len(packet) < numberAt+4+initialTagSize {
		t.Fatalf("an Initial packet of %d bytes is too short", len(packet))
	}
	mask := k.mask(packet, numberAt)
	packet[0] ^= mask[0] & 0x0f
	payloadAt := numberAt + int(packet[0]&3) + 1
	var number uint32
	for i := numberAt; i < payloadAt; i++ {
		packet[i] ^= mask[1+i-numberAt]
		number = number<<8 | uint32(packet[i])
	}
	header, ciphertext := packet[:payloadAt], packet[payloadAt:len(packet)-initialTagSize]
	if !bytes.Equal(k.tag(number, header, ciphertext), packet[len(packet)-initialTagSize:]) {
		t.Fatal("open an Initial packet: the authentication tag does not match")
	}
	return k.crypt(number, ciphertext)
}

// initialAnswer is what a listener has said in its Initial packets.
type initialAnswer struct {
	chunks    map[int][]byte // CRYPTO data by offset
	closed    bool
	closeCode uint64
}

// message returns the first TLS message of the answer, or nil as long as a part
// of it is missing.
func (a *initialAnswer) message() []byte {
	var stream []byte
	for grown := true; grown; {
		grown = false
		for offset, data := range a.chunks {
			if offset <= len(stream) && offset+len(data) > len(stream) {
				stream = append(stream, data[len(stream)-offset:]...)
				grown = true
			}
		}
	}
	in := cryptobyte.String(stream)
	var body cryptobyte.String
	if !in.Skip(1) || !in.ReadUint24LengthPrefixed(&body) {
		return nil
	}
	return stream[:4+len(body)]
}

// varint takes one variable-length integer off b.
func varint(t *testing.T, b *[]byte) uint64 {
	t.Helper()
	v, n, err := quicvarint.Parse(*b)
	if err != nil {
		t.Fatalf("malformed packet: %v", err)
	}
	*b = (*b)[n:]
	return v
}

// takeBytes takes n bytes off b.
func takeBytes(t *testing.T, b *[]byte, n uint64) []byte {
	t.Helper()
	if n > uint64(len(*b)) {
		t.Fatalf("malformed packet: %d bytes announced, %d left", n, len(*b))
	}
	taken := (*b)[:n]
	*b = (*b)[n:]
	return taken
}

// addFrames records the frames of one Initial packet.
func (a *initialAnswer) addFrames(t *testing.T, frames []byte) {
	t.Helper()
	for len(frames) > 0 {
		switch kind := varint(t, &frames); kind {
		case 0, 1: // PADDING, PING
		case 2, 3: // ACK
			varint(t, &frames) // largest acknowledged
			varint(t, &frames) // delay
			ranges := varint(t, &frames)
			varint(t, &frames) // first range
			for range ranges {
				varint(t, &frames)
				varint(t, &frames)
			}
			if kind == 3 {
				for range 3 { // ECN counts
					varint(t, &frames)
				}
			}
		case 6: // CRYPTO
			offset := varint(t, &frames)
			data := takeBytes(t, &frames, varint(t, &frames))
			if len(data) > len(a.chunks[int(offset)]) {
				a.chunks[int(offset)] = data
			}
		case 0x1c: // CONNECTION_CLOSE of the transport
			a.closed, a.closeCode = true, varint(t, &frames)
			varint(t, &frames) // type of the frame at fault
			takeBytes(t, &frames, varint(t, &frames))
		default:
			t.Fatalf("frame type %#x in an Initial packet", kind)
		}
	}
}

// addDatagram records the Initial packets of one datagram; the packets of other
// types that follow them are protected with keys the exchange does not have.
func (a *initialAnswer) addDatagram(t *testing.T, keys initialKeys, datagram []byte) {
	t.Helper()
	for len(datagram) > 0 && datagram[0]&0x80 != 0 {
		rest := datagram[1:]
		if version := takeBytes(t, &rest, 4); !bytes.Equal(version, []byte{0, 0, 0, 1}) {
			t.Fatalf("a packet of version %x", version)
		}
		for range 2 { // destination and source connection IDs
			takeBytes(t, &rest, uint64(takeBytes(t, &rest, 1)[0]))
		}
		packetType := datagram[0] >> 4 & 3
		if packetType == 0 {
			takeBytes(t, &rest, varint(t, &rest)) // token
		}
		size := varint(t, &rest)
		numberAt := len(datagram) - len(rest)
		takeBytes(t, &rest, size)
		if packetType == 0 {
			a.addFrames(t, keys.openInitial(t, datagram[:len(datagram)-len(rest)], numberAt))
		}
		datagram = rest
	}
}

// exchangeInitials opens a QUIC connection to addr with the given ClientHello
// and returns the listener's answer once that holds a whole TLS message or a
// CONNECTION_CLOSE. It writes the packets itself, because no QUIC stack sends a
// ClientHello it has not built.
func exchangeInitials(t *testing.T, addr string, hello []byte) *initialAnswer {
	t.Helper()
	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		t.Fatalf("resolve %s: %v", addr, err)
	}
	conn, err := net.DialUDP("udp", nil, udpAddr)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	defer func() { _ = conn.Close() }()

	// The longest ID there is. It is the input key of the key derivation, and
	// GODEBUG=fips140=only accepts none below 14 bytes.
	dcid := make([]byte, 20)
	if _, err := rand.Read(dcid); err != nil {
		t.Fatalf("connection ID: %v", err)
	}
	seal, open := newInitialKeys(t, dcid, "client in"), newInitialKeys(t, dcid, "server in")
	var flight [][]byte
	const chunk = 1100
	for offset := 0; offset < len(hello); offset += chunk {
		data := hello[offset:min(offset+chunk, len(hello))]
		flight = append(flight, seal.sealInitial(t, dcid, uint32(len(flight)), offset, data))
	}

	answer := &initialAnswer{chunks: make(map[int][]byte)}
	buf := make([]byte, 65536)
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
		// A datagram can be lost: the flight goes out again when no answer comes.
		for _, datagram := range flight {
			if _, err := conn.Write(datagram); err != nil {
				t.Fatalf("send an Initial packet: %v", err)
			}
		}
		if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
			t.Fatalf("set read deadline: %v", err)
		}
		for {
			n, err := conn.Read(buf)
			if errors.Is(err, os.ErrDeadlineExceeded) {
				break
			}
			if err != nil {
				t.Fatalf("read the answer: %v", err)
			}
			answer.addDatagram(t, open, bytes.Clone(buf[:n]))
			if answer.closed || answer.message() != nil {
				return answer
			}
		}
	}
	t.Fatal("the listener did not answer the ClientHello")
	return nil
}

// startQUICClient starts a handshake with cfg and returns it with its
// ClientHello. The transport parameters hold the one value a listener checks
// against the packets, initial_source_connection_id.
func startQUICClient(t *testing.T, cfg *tls.Config) (*tls.QUICConn, []byte) {
	t.Helper()
	conn := tls.QUICClient(&tls.QUICConfig{TLSConfig: cfg})
	t.Cleanup(func() { _ = conn.Close() })
	conn.SetTransportParameters(append([]byte{0x0f, byte(len(initialSCID))}, initialSCID...))
	if err := conn.Start(t.Context()); err != nil {
		t.Fatalf("start handshake: %v", err)
	}
	var hello []byte
	for ev := conn.NextEvent(); ev.Kind != tls.QUICNoEvent; ev = conn.NextEvent() {
		if ev.Kind == tls.QUICWriteData {
			hello = append(hello, ev.Data...)
		}
	}
	return conn, hello
}

// serverKeyShare returns the key share of a ServerHello.
func serverKeyShare(t *testing.T, hello []byte) (tls.CurveID, []byte) {
	t.Helper()
	const typeServerHello, extKeyShare = 2, 51
	in := cryptobyte.String(hello)
	var kind uint8
	var body, session, extensions cryptobyte.String
	if !in.ReadUint8(&kind) || kind != typeServerHello ||
		!in.ReadUint24LengthPrefixed(&body) ||
		!body.Skip(2+32) || // legacy_version, random
		!body.ReadUint8LengthPrefixed(&session) ||
		!body.Skip(2+1) || // cipher suite, compression
		!body.ReadUint16LengthPrefixed(&extensions) {
		t.Fatalf("not a ServerHello: %x", hello)
	}
	for !extensions.Empty() {
		var id, group uint16
		var data, share cryptobyte.String
		if !extensions.ReadUint16(&id) || !extensions.ReadUint16LengthPrefixed(&data) {
			t.Fatal("malformed ServerHello extension")
		}
		if id != extKeyShare {
			continue
		}
		if !data.ReadUint16(&group) || !data.ReadUint16LengthPrefixed(&share) || !data.Empty() {
			t.Fatal("malformed key_share extension")
		}
		return tls.CurveID(group), share
	}
	t.Fatal("the ServerHello has no key_share extension")
	return 0, nil
}

// TestUpdatingRFCs_KeyShareReuse checks the listener's half of RFC 9846 §4.3.8,
// and for both sides that they take the share of a peer that reuses it. The
// listener is the running production one: the test derives the keys of its
// Initial packets from RFC 9001 §5.2 and reads the ServerHello from them. The
// client half of the first rule is TestClientKeySharesFresh_QUIC.
//
// No handshake with a reused share completes here; those of
// TestUpdatingRFCs_ReusedShareHandshakes do. The listener is followed up to its
// ServerHello. The client is crypto/tls with the production configuration,
// without quic-go, and is followed until it has handshake keys.
func TestUpdatingRFCs_KeyShareReuse(t *testing.T) {
	ca := newReloadCA(t, "updating-rfcs-ca")
	tr := newReloadTransport(t, mtlsFor(t, ca, newReloadKey(t), 2, ca), nil)
	productionListen(t, tr)
	cfg := tr.currentTLS().client.Clone()
	cfg.ServerName = "127.0.0.1"

	// Both connections bring the same client share. A ServerHello on each says
	// that the listener has taken it.
	_, hello := startQUICClient(t, cfg)
	first := exchangeInitials(t, tr.Addr().String(), hello).message()
	second := exchangeInitials(t, tr.Addr().String(), hello).message()

	t.Run("listener renews its share", func(t *testing.T) {
		group, a := serverKeyShare(t, first)
		again, b := serverKeyShare(t, second)
		// A hybrid share has two parts; one that renews only one of them
		// differs as a whole.
		const part = 32
		if group != again || len(a) != len(b) || len(a) < part {
			t.Fatalf("shares of %v (%d bytes) and %v (%d bytes), want one group and length", group, len(a), again, len(b))
		}
		if bytes.Equal(a[:part], b[:part]) || bytes.Equal(a[len(a)-part:], b[len(b)-part:]) {
			t.Errorf("%v: the listener sent the same key share material on two connections", group)
		}
	})

	// The client half of the second rule: two connections get the same
	// ServerHello. A client that has taken the share holds the handshake keys.
	t.Run("client takes a reused share", func(t *testing.T) {
		for i := range 2 {
			client, _ := startQUICClient(t, cfg)
			if err := client.HandleData(tls.QUICEncryptionLevelInitial, bytes.Clone(first)); err != nil {
				t.Fatalf("connection %d refused the ServerHello: %v", i+1, err)
			}
			taken := false
			for ev := client.NextEvent(); ev.Kind != tls.QUICNoEvent; ev = client.NextEvent() {
				taken = taken || ev.Kind == tls.QUICSetReadSecret && ev.Level == tls.QUICEncryptionLevelHandshake
			}
			if !taken {
				t.Fatalf("connection %d has no handshake keys after the ServerHello", i+1)
			}
		}
	})
}

// ticketTrace is a qlog trace that closes arrived when its connection receives
// a 1-RTT packet with a CRYPTO frame. TLS 1.3 over QUIC sends one kind of
// message there, NewSessionTicket: KeyUpdate and a CertificateRequest after the
// handshake are forbidden (RFC 9001 §4.4, §6).
type ticketTrace struct {
	once    sync.Once
	arrived chan struct{}
}

func (r *ticketTrace) AddProducer() qlogwriter.Recorder { return r }

func (r *ticketTrace) RecordEvent(e qlogwriter.Event) {
	ev, ok := e.(qlog.PacketReceived)
	if !ok || ev.Header.PacketType != qlog.PacketType1RTT {
		return
	}
	for _, f := range ev.Frames {
		if _, ok := f.Frame.(*qlog.CryptoFrame); ok {
			r.once.Do(func() { close(r.arrived) })
		}
	}
}

func (r *ticketTrace) Close() error { return nil }

// listenEchoStreams echoes every stream of every connection. The dial path
// opens a stream of its own, so the first one is not always the test's.
func listenEchoStreams(t *testing.T, cfg *tls.Config) string {
	t.Helper()
	ln, err := quic.ListenAddr("127.0.0.1:0", cfg, &quic.Config{HandshakeIdleTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			conn, err := ln.Accept(ctx)
			if err != nil {
				return
			}
			wg.Go(func() {
				defer func() { _ = conn.CloseWithError(0, "") }()
				for {
					str, err := conn.AcceptStream(ctx)
					if err != nil {
						return
					}
					wg.Go(func() { _, _ = io.Copy(str, str) })
				}
			})
		}
	})
	t.Cleanup(func() {
		cancel()
		_ = ln.Close()
		wg.Wait()
	})
	return ln.Addr().String()
}

// TestUpdatingRFCs_ProductionClientReceivesTicket checks that a transport that
// gets a session ticket on a connection it dialed ignores it (RFC 9846 §4.7.1,
// RFC 8446 erratum 7250): the ticket has arrived, the connection carries data
// after that, and the next dial resumes nothing. The production listener issues
// no tickets, so the peer is one that does; the dial is the production one.
func TestUpdatingRFCs_ProductionClientReceivesTicket(t *testing.T) {
	ca := newReloadCA(t, "updating-rfcs-ca")
	tr := newReloadTransport(t, mtlsFor(t, ca, newReloadKey(t), 2, ca), nil)
	traces := make(chan *ticketTrace, 8)
	tr.quicCfg.Tracer = func(context.Context, bool, quic.ConnectionID) qlogwriter.Trace {
		trace := &ticketTrace{arrived: make(chan struct{})}
		traces <- trace
		return trace
	}
	productionListen(t, tr)
	peer := peerPair(t, mtlsFor(t, ca, newReloadKey(t), 3, ca))

	// use dials addr, waits for a ticket when one is due, and then sends a byte
	// there and back.
	use := func(t *testing.T, addr string, ticket bool) *ticketTrace {
		t.Helper()
		conn, err := tr.dialForTest(addr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer func() { _ = conn.CloseWithError(0, "") }()
		trace := <-traces
		if ticket {
			waitForChan(t, trace.arrived, 10*time.Second, "no ticket reached the production client")
		}
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		str, err := conn.OpenStreamSync(ctx)
		if err != nil {
			t.Fatalf("open a stream: %v", err)
		}
		if _, err := str.Write([]byte{1}); err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := str.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
			t.Fatalf("set read deadline: %v", err)
		}
		if _, err := io.ReadFull(str, make([]byte, 1)); err != nil {
			t.Fatalf("no echo: %v", err)
		}
		if state := conn.ConnectionState().TLS; state.DidResume || len(state.VerifiedChains) == 0 {
			t.Fatalf("resumed = %v with %d verified chains, want a full handshake", state.DidResume, len(state.VerifiedChains))
		}
		return trace
	}

	t.Run("peer with tickets", func(t *testing.T) {
		addr := listenEchoStreams(t, ticketServer(peer.server))
		for range 2 {
			use(t, addr, true)
		}
	})
	// The control: without tickets nothing is taken for one.
	t.Run("peer without tickets", func(t *testing.T) {
		trace := use(t, listenEchoStreams(t, peer.server), false)
		select {
		case <-trace.arrived:
			t.Fatal("the trace reports a ticket of a peer that issues none")
		default:
		}
	})
}

// TestUpdatingRFCs_InternationalizedNames checks how the production TLS
// configuration verifies a certificate for a host name with letters outside
// ASCII (RFC 9549 §2.3). A certificate carries such a name as A-labels. An
// A-label is compared without regard to case and as a whole name. A name in
// another form is not converted: it matches no certificate.
//
// The result is that of the certificate check only. The test sets the server
// name itself and runs the handshake over TCP, so it shows neither how a dial
// resolves such a host nor that the dial hands it to crypto/tls as it stands.
func TestUpdatingRFCs_InternationalizedNames(t *testing.T) {
	ca := newReloadCA(t, "updating-rfcs-ca")
	constrained := constrainedCA(t, "XN--BCHER-KVA.example")
	pair := peerPair(t, mtlsFor(t, ca, newReloadKey(t), 2, ca, constrained))

	otherName := func(err error) bool {
		var want x509.HostnameError
		return errors.As(err, &want)
	}
	notPermitted := func(err error) bool {
		var want x509.CertificateInvalidError
		return errors.As(err, &want) && want.Reason == x509.CANotAuthorizedForThisName
	}
	malformed := func(err error) bool {
		return err != nil && strings.Contains(err.Error(), "SAN dNSName is malformed")
	}
	rawName, err := asn1.Marshal([]asn1.RawValue{
		{Class: asn1.ClassContextSpecific, Tag: 2, Bytes: []byte("bücher.example")},
	})
	if err != nil {
		t.Fatalf("marshal the subject alternative name: %v", err)
	}
	raw := pkix.Extension{Id: asn1.ObjectIdentifier{2, 5, 29, 17}, Value: rawName}

	for _, tc := range []struct {
		name    string
		host    string
		leaf    tls.Certificate
		refused func(error) bool
	}{
		{"A-label in another case", "xn--bcher-kva.example", updatingRFCsLeafFor(t, ca, "XN--Bcher-KVA.Example"), nil},
		{"another A-label", "xn--bcher-kva.example", updatingRFCsLeafFor(t, ca, "xn--n3h.example"), otherName},
		{"part of the name", "node.xn--bcher-kva.example", updatingRFCsLeafFor(t, ca, "xn--bcher-kva.example"), otherName},
		{"U-label for its A-label", "bücher.example", updatingRFCsLeafFor(t, ca, "xn--bcher-kva.example"), otherName},
		{"no U-label", "☃.example", updatingRFCsLeafFor(t, ca, "xn--n3h.example"), otherName},
		{"certificate without A-labels", "bücher.example", updatingRFCsLeafFor(t, ca, "", raw), malformed},
		{"name constraint in another case", "node.xn--bcher-kva.example", updatingRFCsLeafFor(t, constrained, "node.xn--bcher-kva.example"), nil},
		{"name constraint on another A-label", "node.xn--n3h.example", updatingRFCsLeafFor(t, constrained, "node.xn--n3h.example"), notPermitted},
		{"name constraint inside a label", "nodexn--bcher-kva.example", updatingRFCsLeafFor(t, constrained, "nodexn--bcher-kva.example"), notPermitted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, client := pair.server.Clone(), pair.client.Clone()
			server.Certificates = []tls.Certificate{tc.leaf}
			client.ServerName = tc.host
			serverErr, clientErr := updatingRFCsHandshake(t, server, client)
			if tc.refused == nil {
				if err := errors.Join(serverErr, clientErr); err != nil {
					t.Fatalf("handshake with a matching certificate: %v", err)
				}
				return
			}
			if !tc.refused(clientErr) {
				t.Fatalf("client's verdict on the name = %v (%T)", clientErr, clientErr)
			}
		})
	}
}

// constrainedCA returns a CA that may issue for permitted and the names below
// it only.
func constrainedCA(t *testing.T, permitted string) *reloadCA {
	t.Helper()
	key := newReloadKey(t)
	tmpl := &x509.Certificate{
		SerialNumber:                big.NewInt(1),
		Subject:                     pkix.Name{CommonName: "constrained-ca"},
		NotBefore:                   time.Now().Add(-time.Minute),
		NotAfter:                    time.Now().Add(time.Hour),
		KeyUsage:                    x509.KeyUsageCertSign,
		BasicConstraintsValid:       true,
		IsCA:                        true,
		PermittedDNSDomainsCritical: true,
		PermittedDNSDomains:         []string{permitted},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create the constrained CA: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse the constrained CA: %v", err)
	}
	return &reloadCA{cert: cert, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

// TestUpdatingRFCs_ClientHelloWithoutSupportedVersions checks that the
// production listener answers a ClientHello without the supported_versions
// extension with a protocol_version alert (RFC 9846 §E.2 with erratum 9040),
// which QUIC carries as CRYPTO_ERROR 0x146 in a CONNECTION_CLOSE (RFC 9001
// §4.8). The listener serves TLS 1.3 only, so no older version is left to
// proceed with.
func TestUpdatingRFCs_ClientHelloWithoutSupportedVersions(t *testing.T) {
	ca := newReloadCA(t, "updating-rfcs-ca")
	tr := newReloadTransport(t, mtlsFor(t, ca, newReloadKey(t), 2, ca), nil)
	productionListen(t, tr)
	for _, tc := range []struct {
		name          string
		legacyVersion uint16
	}{
		{"TLS 1.2", tls.VersionTLS12},
		{"TLS 1.1", tls.VersionTLS11},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hello := binary.BigEndian.AppendUint16(nil, tc.legacyVersion)
			hello = append(hello, bytes.Repeat([]byte{0x5a}, 32)...) // random
			hello = append(hello, 0)                                 // no session id
			hello = append(hello, 0, 2, 0xc0, 0x2b)                  // one TLS 1.2 cipher suite
			hello = append(hello, 1, 0)                              // no compression
			message := append([]byte{1, 0, 0, byte(len(hello))}, hello...)

			answer := exchangeInitials(t, tr.Addr().String(), message)
			const cryptoErrorProtocolVersion = 0x146
			if !answer.closed || answer.closeCode != cryptoErrorProtocolVersion {
				t.Fatalf("closed = %v with error code %#x, want CONNECTION_CLOSE with %#x",
					answer.closed, answer.closeCode, cryptoErrorProtocolVersion)
			}
		})
	}
}
