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
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// The four calls of the hook, as aroundAuth names them.
const (
	callBegin        = "begin"
	callRequest      = "request"
	callAuthenticate = "authenticate"
	callVerify       = "verify"
)

var peerAuthCalls = []string{callBegin, callRequest, callAuthenticate, callVerify}

// peerAuthCallReason is the reason of Design 7 for a call that failed.
func peerAuthCallReason(call string) PeerVerificationReason {
	if call == callVerify {
		return PeerVerificationHookRefused
	}
	return PeerVerificationProveFailed
}

func sideName(dialer bool) string {
	if dialer {
		return "dialer"
	}
	return "acceptor"
}

// testAuthenticator stands in for a hook that makes exported authenticators.
// A request is the role of its sender and a context. An authenticator is a
// signature over the request it answers, the certificate its sender presented
// and the exporter value of its sender's role.
type testAuthenticator struct {
	key     ed25519.PrivateKey
	peerPub ed25519.PublicKey
	// context, when set, replaces the random context of every request.
	context []byte
	// anyRole makes Authenticate answer a request of this end's own role.
	anyRole bool
	begins  atomic.Int32
}

// testAuthentication is one end of one exchange of a testAuthenticator.
type testAuthentication struct {
	a       *testAuthenticator
	conn    PeerConnection
	request []byte
}

func (a *testAuthenticator) Begin(_ context.Context, conn PeerConnection) (PeerAuthentication, error) {
	a.begins.Add(1)
	return &testAuthentication{a: a, conn: conn}, nil
}

// testRole is the first byte of a request the dialer or the acceptor sends.
func testRole(dialer bool) byte {
	if dialer {
		return 'C'
	}
	return 'S'
}

func (s *testAuthentication) Request(context.Context) ([]byte, error) {
	nonce := s.a.context
	if nonce == nil {
		nonce = make([]byte, 32)
		if _, err := rand.Read(nonce); err != nil {
			return nil, err
		}
	}
	s.request = append([]byte{testRole(s.conn.Dialer)}, nonce...)
	return bytes.Clone(s.request), nil
}

func (s *testAuthentication) Authenticate(_ context.Context, request []byte) ([]byte, error) {
	if !s.a.anyRole && (len(request) == 0 || request[0] != testRole(!s.conn.Dialer)) {
		return nil, errors.New("the request is not one of the peer's role")
	}
	signed, err := testAuthenticated(s.conn, s.conn.Dialer, request, s.conn.TLS.LocalCertificate[0])
	if err != nil {
		return nil, err
	}
	return ed25519.Sign(s.a.key, signed), nil
}

func (s *testAuthentication) Verify(_ context.Context, authenticator []byte) error {
	signed, err := testAuthenticated(s.conn, !s.conn.Dialer, s.request, s.conn.TLS.VerifiedChains[0][0].Raw)
	if err != nil {
		return err
	}
	if !ed25519.Verify(s.a.peerPub, signed, authenticator) {
		return errors.New("bad authenticator")
	}
	return nil
}

// testAuthenticated returns the bytes the authenticator of one role signs. The
// exporter label and the length are those of RFC 9261 section 5.1.
func testAuthenticated(conn PeerConnection, senderDialed bool, request, certificate []byte) ([]byte, error) {
	size := 32
	if conn.TLS.CipherSuite == tls.TLS_AES_256_GCM_SHA384 {
		size = 48
	}
	label := peerAuthExporterLabels[1]
	if senderDialed {
		label = peerAuthExporterLabels[0]
	}
	value, err := conn.TLS.ExportKeyingMaterial(label, nil, size)
	if err != nil {
		return nil, err
	}
	var signed []byte
	for _, part := range [][]byte{request, certificate, value} {
		signed = binary.BigEndian.AppendUint32(signed, uint32(len(part)))
		signed = append(signed, part...)
	}
	return signed, nil
}

// authenticatorPair returns two hooks that accept each other.
func authenticatorPair(t *testing.T) (dialer, acceptor *testAuthenticator) {
	t.Helper()
	d, a := signingPair(t)
	return &testAuthenticator{key: d.key, peerPub: d.peerPub}, &testAuthenticator{key: a.key, peerPub: a.peerPub}
}

// sharedAuthenticator returns a hook for a node whose peers hold the same key.
func sharedAuthenticator(t *testing.T, key ed25519.PrivateKey) *testAuthenticator {
	t.Helper()
	if key == nil {
		var err error
		if _, key, err = ed25519.GenerateKey(rand.Reader); err != nil {
			t.Fatal(err)
		}
	}
	return &testAuthenticator{key: key, peerPub: key.Public().(ed25519.PublicKey)}
}

// aroundAuth runs around in place of each call into inner. next makes the
// call; the bytes are those of Request and Authenticate, nil for the others.
type aroundAuth struct {
	inner  PeerAuthenticator
	around func(ctx context.Context, call string, next func() ([]byte, error)) ([]byte, error)
}

type aroundAuthentication struct {
	h     aroundAuth
	inner PeerAuthentication
}

func (h aroundAuth) Begin(ctx context.Context, conn PeerConnection) (PeerAuthentication, error) {
	s := &aroundAuthentication{h: h}
	_, err := h.around(ctx, callBegin, func() (_ []byte, err error) {
		s.inner, err = h.inner.Begin(ctx, conn)
		return nil, err
	})
	if err != nil {
		return nil, err
	}
	return s, nil
}

func (s *aroundAuthentication) Request(ctx context.Context) ([]byte, error) {
	return s.h.around(ctx, callRequest, func() ([]byte, error) { return s.inner.Request(ctx) })
}

func (s *aroundAuthentication) Authenticate(ctx context.Context, request []byte) ([]byte, error) {
	return s.h.around(ctx, callAuthenticate, func() ([]byte, error) { return s.inner.Authenticate(ctx, request) })
}

func (s *aroundAuthentication) Verify(ctx context.Context, authenticator []byte) error {
	_, err := s.h.around(ctx, callVerify, func() ([]byte, error) { return nil, s.inner.Verify(ctx, authenticator) })
	return err
}

// nilAuthenticator begins no authentication and reports no error.
type nilAuthenticator struct{}

func (nilAuthenticator) Begin(context.Context, PeerConnection) (PeerAuthentication, error) {
	return nil, nil
}

// authenticated runs one end of the second version's exchange.
func authenticated(a PeerAuthenticator, dialer bool) exchangeSide {
	return authenticatedAt(a, dialer, DefaultWireWindow())
}

// authenticatedAt is authenticated for a build whose wire window is w.
func authenticatedAt(a PeerAuthenticator, dialer bool, w WireWindow) exchangeSide {
	return func(ctx context.Context, conn *quic.Conn) error {
		if dialer {
			return authenticatePeerOutbound(ctx, conn, a, w)
		}
		return authenticatePeerInbound(ctx, conn, a, w)
	}
}

// runSide runs side against other, which is a hook that would accept it, and
// returns the error of side.
func runSide(t *testing.T, dialer bool, side, other exchangeSide) error {
	t.Helper()
	if dialer {
		err, _ := runExchange(t, 10*time.Second, side, other)
		return err
	}
	_, err := runExchange(t, 10*time.Second, other, side)
	return err
}

// runOn is runExchange over two ends that are already connected, for a test
// that needs several connections with the same certificates.
func runOn(t *testing.T, dialConn, acceptConn *quic.Conn, dial, accept exchangeSide) (dialErr, acceptErr error) {
	t.Helper()
	run := func(conn *quic.Conn, side exchangeSide) error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		err := side(ctx, conn)
		if err != nil {
			_ = conn.CloseWithError(QUICErrPeerProof, closeReasonRedacted)
		}
		return err
	}
	done := make(chan error, 1)
	go func() { done <- run(acceptConn, accept) }()
	dialErr = run(dialConn, dial)
	return dialErr, <-done
}

// rawPeer is an end without a hook: it runs script on the first stream, and
// then keeps the connection until the other end closes it.
func rawPeer(dialer bool, script func(s *quic.Stream) error) exchangeSide {
	return func(ctx context.Context, conn *quic.Conn) error {
		if err := scripted(dialer, script)(ctx, conn); err != nil {
			return err
		}
		<-conn.Context().Done()
		return nil
	}
}

// scripted is an end without a hook that is over once script has run on the
// first stream, which it opens or accepts.
func scripted(dialer bool, script func(s *quic.Stream) error) exchangeSide {
	return func(ctx context.Context, conn *quic.Conn) error {
		open := conn.AcceptStream
		if dialer {
			open = conn.OpenStreamSync
		}
		s, err := open(ctx)
		if err != nil {
			return err
		}
		return script(s)
	}
}

func sendRequest(s *quic.Stream, request []byte) error {
	return writePeerFrame(s, DefaultWireWindow(), PeerAuthenticatorVersion, MaxPeerRequestSize, request)
}

func sendAuthenticator(s *quic.Stream, authenticator []byte) error {
	return writePeerFrame(s, DefaultWireWindow(), PeerAuthenticatorVersion, MaxPeerAuthenticatorSize, authenticator)
}

func receiveRequest(s *quic.Stream) ([]byte, error) {
	return readPeerFrame(s, DefaultWireWindow(), PeerAuthenticatorVersion, MaxPeerRequestSize)
}

func receiveAuthenticator(s *quic.Stream) ([]byte, error) {
	return readPeerFrame(s, DefaultWireWindow(), PeerAuthenticatorVersion, MaxPeerAuthenticatorSize)
}

// upToAuthenticator plays a raw peer's part up to the authenticator it owes:
// it sends a request and reads the other end's messages that come before.
func upToAuthenticator(s *quic.Stream, dialer bool) error {
	request := append([]byte{testRole(dialer)}, make([]byte, 32)...)
	if dialer {
		if err := sendRequest(s, request); err != nil {
			return err
		}
		_, err := receiveRequest(s)
		return err
	}
	if _, err := receiveRequest(s); err != nil {
		return err
	}
	if err := sendRequest(s, request); err != nil {
		return err
	}
	_, err := receiveAuthenticator(s)
	return err
}

// upToRequest plays a raw peer's part up to the request it owes.
func upToRequest(s *quic.Stream, dialer bool) error {
	if dialer {
		return nil
	}
	_, err := receiveRequest(s)
	return err
}

func TestPeerAuth_BothSidesPass(t *testing.T) {
	d, a := authenticatorPair(t)
	dErr, aErr := runExchange(t, 10*time.Second, authenticated(d, true), authenticated(a, false))
	if dErr != nil || aErr != nil {
		t.Fatalf("dialer %v, acceptor %v", dErr, aErr)
	}
	if d.begins.Load() != 1 || a.begins.Load() != 1 {
		t.Fatalf("Begin called %d and %d times, want once on each end", d.begins.Load(), a.begins.Load())
	}
}

// TestPeerAuth_LargestMessagesPass: a request and an authenticator of exactly
// their limits pass in both directions, unchanged.
func TestPeerAuth_LargestMessagesPass(t *testing.T) {
	request := bytes.Repeat([]byte{'r'}, MaxPeerRequestSize)
	authenticator := bytes.Repeat([]byte{'a'}, MaxPeerAuthenticatorSize)
	largest := fixedAuthenticator{request: request, authenticator: authenticator}
	dErr, aErr := runExchange(t, peerProofTestDeadline, authenticated(largest, true), authenticated(largest, false))
	if dErr != nil || aErr != nil {
		t.Fatalf("dialer %v, acceptor %v", dErr, aErr)
	}
}

// fixedAuthenticator sends the same two messages on every connection and
// accepts a peer that sends the same.
type fixedAuthenticator struct{ request, authenticator []byte }

func (f fixedAuthenticator) Begin(context.Context, PeerConnection) (PeerAuthentication, error) {
	return f, nil
}

func (f fixedAuthenticator) Request(context.Context) ([]byte, error) { return f.request, nil }

func (f fixedAuthenticator) Authenticate(_ context.Context, request []byte) ([]byte, error) {
	if !bytes.Equal(request, f.request) {
		return nil, fmt.Errorf("the request arrived changed, %d bytes", len(request))
	}
	return f.authenticator, nil
}

func (f fixedAuthenticator) Verify(_ context.Context, authenticator []byte) error {
	if !bytes.Equal(authenticator, f.authenticator) {
		return fmt.Errorf("the authenticator arrived changed, %d bytes", len(authenticator))
	}
	return nil
}

// TestPeerAuth_CallOrder: the calls of both ends come in one order, because
// each waits for a message the one before it made. The acceptor starts only
// when the dialer's request is there, and calls Authenticate after Verify.
func TestPeerAuth_CallOrder(t *testing.T) {
	d, a := authenticatorPair(t)
	var mu sync.Mutex
	var got []string
	logged := func(side string, inner PeerAuthenticator) PeerAuthenticator {
		return aroundAuth{inner: inner, around: func(_ context.Context, call string, next func() ([]byte, error)) ([]byte, error) {
			mu.Lock()
			got = append(got, side+" "+call)
			mu.Unlock()
			return next()
		}}
	}
	dErr, aErr := runExchange(t, 10*time.Second,
		authenticated(logged("dialer", d), true), authenticated(logged("acceptor", a), false))
	if dErr != nil || aErr != nil {
		t.Fatalf("dialer %v, acceptor %v", dErr, aErr)
	}
	want := []string{
		"dialer begin", "dialer request",
		"acceptor begin", "acceptor request",
		"dialer authenticate",
		"acceptor verify", "acceptor authenticate",
		"dialer verify",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("calls %q\nwant  %q", got, want)
	}
}

// TestPeerAuth_FailingAuthenticatorRefused: an authenticator made with a key
// the other end does not know is refused by that end. The acceptor makes none
// for a dialer it refuses.
func TestPeerAuth_FailingAuthenticatorRefused(t *testing.T) {
	for _, dialer := range []bool{true, false} {
		t.Run(sideName(dialer)+"-refuses", func(t *testing.T) {
			d, a := authenticatorPair(t)
			stranger := sharedAuthenticator(t, nil)
			victim, forger := d, a
			if !dialer {
				victim, forger = a, d
			}
			forger.key = stranger.key
			var authenticates atomic.Int32
			counted := aroundAuth{inner: victim, around: func(_ context.Context, call string, next func() ([]byte, error)) ([]byte, error) {
				if call == callAuthenticate {
					authenticates.Add(1)
				}
				return next()
			}}
			err := runSide(t, dialer, authenticated(counted, dialer), authenticated(forger, !dialer))
			wantReason(t, sideName(dialer), err, PeerVerificationHookRefused)
			if pv, _ := errors.AsType[*PeerVerificationError](err); pv.Inbound == dialer {
				t.Fatalf("Inbound = %v on the %s", pv.Inbound, sideName(dialer))
			}
			if !dialer && authenticates.Load() != 0 {
				t.Fatal("the acceptor made an authenticator for a dialer it refused")
			}
		})
	}
}

// TestPeerAuth_NoRequestRefused and TestPeerAuth_NoAuthenticatorRefused: a
// peer that ends its stream where it owes a message is refused for sending
// none, and one that stays silent there is refused at the deadline.
func TestPeerAuth_NoRequestRefused(t *testing.T) {
	testMissingMessage(t, upToRequest)
}

func TestPeerAuth_NoAuthenticatorRefused(t *testing.T) {
	testMissingMessage(t, upToAuthenticator)
}

func testMissingMessage(t *testing.T, before func(s *quic.Stream, dialer bool) error) {
	t.Helper()
	for _, dialer := range []bool{true, false} {
		for _, silent := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s-refuses/silent=%v", sideName(dialer), silent), func(t *testing.T) {
				d, a := authenticatorPair(t)
				own := d
				if !dialer {
					own = a
				}
				var verified atomic.Bool
				watched := aroundAuth{inner: own, around: func(_ context.Context, call string, next func() ([]byte, error)) ([]byte, error) {
					if call == callVerify {
						verified.Store(true)
					}
					return next()
				}}
				side := func(ctx context.Context, conn *quic.Conn) error {
					if silent {
						c, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
						defer cancel()
						ctx = c
					}
					return authenticated(watched, dialer)(ctx, conn)
				}
				peer := rawPeer(!dialer, func(s *quic.Stream) error {
					if err := before(s, !dialer); err != nil || silent {
						return err
					}
					return s.Close()
				})
				want := PeerVerificationNoProof
				if silent {
					want = PeerVerificationTimedOut
				}
				wantReason(t, sideName(dialer), runSide(t, dialer, side, peer), want)
				if verified.Load() {
					t.Fatal("Verify was called without an authenticator")
				}
			})
		}
	}
}

// captured holds the two authenticators of one exchange.
type captured struct{ dialer, acceptor []byte }

// captureExchange runs one exchange that passes and returns the authenticator
// each end made.
func captureExchange(t *testing.T, dialConn, acceptConn *quic.Conn, d, a PeerAuthenticator) captured {
	t.Helper()
	var c captured
	keep := func(inner PeerAuthenticator, dst *[]byte) PeerAuthenticator {
		return aroundAuth{inner: inner, around: func(_ context.Context, call string, next func() ([]byte, error)) ([]byte, error) {
			b, err := next()
			if call == callAuthenticate {
				*dst = bytes.Clone(b)
			}
			return b, err
		}}
	}
	dErr, aErr := runOn(t, dialConn, acceptConn,
		authenticated(keep(d, &c.dialer), true), authenticated(keep(a, &c.acceptor), false))
	if dErr != nil || aErr != nil {
		t.Fatalf("exchange to capture: dialer %v, acceptor %v", dErr, aErr)
	}
	return c
}

// replaying is a raw peer that sends authenticator where it owes its own.
func replaying(dialer bool, authenticator []byte) exchangeSide {
	return rawPeer(dialer, func(s *quic.Stream) error {
		if err := upToAuthenticator(s, dialer); err != nil {
			return err
		}
		return sendAuthenticator(s, authenticator)
	})
}

// TestPeerAuth_FromAnotherConnectionRefused: an authenticator that passed on
// one connection is refused on the next one between the same two nodes, in
// each direction. The requests and the certificates are the same on both, so
// only the exporter value tells the connections apart.
func TestPeerAuth_FromAnotherConnectionRefused(t *testing.T) {
	pair := peerPair(t, testMTLSConfig(t))
	ln := peerAuthListen(t, pair.server)
	d, a := authenticatorPair(t)
	d.context, a.context = make([]byte, 32), make([]byte, 32)
	connect := func() (*quic.Conn, *quic.Conn) { return peerAuthConns(t, ln, pair.client) }

	dc, ac := connect()
	first := captureExchange(t, dc, ac, d, a)
	dc, ac = connect()
	if second := captureExchange(t, dc, ac, d, a); bytes.Equal(second.dialer, first.dialer) || bytes.Equal(second.acceptor, first.acceptor) {
		t.Fatal("two connections gave the same authenticator")
	}

	dc, ac = connect()
	_, err := runOn(t, dc, ac, replaying(true, first.dialer), authenticated(a, false))
	wantReason(t, "acceptor", err, PeerVerificationHookRefused)
	dc, ac = connect()
	err, _ = runOn(t, dc, ac, authenticated(d, true), replaying(false, first.acceptor))
	wantReason(t, "dialer", err, PeerVerificationHookRefused)
}

// TestPeerAuth_FromTheOtherDirectionRefused: two nodes that dial each other
// have two connections, and a peer's authenticator passes only as what it was
// made for: one it made when it was dialed is refused from it as a dialer, one
// it made when it dialed is refused from it as an acceptor, and an end's own
// authenticator is refused when it comes back.
func TestPeerAuth_FromTheOtherDirectionRefused(t *testing.T) {
	pair := peerPair(t, testMTLSConfig(t))
	ln := peerAuthListen(t, pair.server)
	node, peer := authenticatorPair(t)
	node.context, peer.context = make([]byte, 32), make([]byte, 32)
	connect := func() (*quic.Conn, *quic.Conn) { return peerAuthConns(t, ln, pair.client) }

	dc, ac := connect()
	nodeDialed := captureExchange(t, dc, ac, node, peer)
	dc, ac = connect()
	peerDialed := captureExchange(t, dc, ac, peer, node)

	t.Run("from the connection this end made", func(t *testing.T) {
		dc, ac := connect()
		_, err := runOn(t, dc, ac, replaying(true, nodeDialed.acceptor), authenticated(node, false))
		wantReason(t, "acceptor", err, PeerVerificationHookRefused)
	})
	t.Run("from the connection the peer dialed", func(t *testing.T) {
		dc, ac := connect()
		err, _ := runOn(t, dc, ac, authenticated(node, true), replaying(false, peerDialed.dialer))
		wantReason(t, "dialer", err, PeerVerificationHookRefused)
	})
	t.Run("its own on the same connection", func(t *testing.T) {
		self := &testAuthenticator{key: node.key, peerPub: node.key.Public().(ed25519.PublicKey)}
		reflect := rawPeer(false, func(s *quic.Stream) error {
			if _, err := receiveRequest(s); err != nil {
				return err
			}
			if err := sendRequest(s, append([]byte{testRole(false)}, make([]byte, 32)...)); err != nil {
				return err
			}
			own, err := receiveAuthenticator(s)
			if err != nil {
				return err
			}
			return sendAuthenticator(s, own)
		})
		dc, ac := connect()
		err, aErr := runOn(t, dc, ac, authenticated(self, true), reflect)
		if aErr != nil {
			t.Fatalf("reflecting acceptor: %v", aErr)
		}
		wantReason(t, "dialer", err, PeerVerificationHookRefused)
	})
}

// TestPeerAuth_RequestReturnedToItsMakerRefused: an acceptor that sends the
// dialer's own request back gets no authenticator from a hook that checks the
// role, and one that also returns the answer of a hook that does not is
// refused by Verify.
func TestPeerAuth_RequestReturnedToItsMakerRefused(t *testing.T) {
	for _, anyRole := range []bool{false, true} {
		t.Run(fmt.Sprintf("answers-any-role=%v", anyRole), func(t *testing.T) {
			d := sharedAuthenticator(t, nil)
			d.anyRole = anyRole
			echo := rawPeer(false, func(s *quic.Stream) error {
				request, err := receiveRequest(s)
				if err != nil {
					return err
				}
				if err := sendRequest(s, request); err != nil || !anyRole {
					return err
				}
				authenticator, err := receiveAuthenticator(s)
				if err != nil {
					return err
				}
				return sendAuthenticator(s, authenticator)
			})
			dErr, aErr := runExchange(t, 10*time.Second, authenticated(d, true), echo)
			if aErr != nil {
				t.Fatalf("echoing acceptor: %v", aErr)
			}
			want := PeerVerificationProveFailed
			if anyRole {
				want = PeerVerificationHookRefused
			}
			wantReason(t, "dialer", dErr, want)
		})
	}
}

// TestPeerAuth_VersionsRefuseEachOther: an acceptor of either version refuses
// a dialer of the other for its version, the dialer reports the refusal of its
// peer, and no message passes. An end with the second version and one without
// a hook refuse each other as in the first version.
func TestPeerAuth_VersionsRefuseEachOther(t *testing.T) {
	first := func(t *testing.T, mtls *MTLSConfig) *peerNode {
		return newPeerNode(t, mtls, newSharedKeyVerifier(t, nil))
	}
	second := func(t *testing.T, mtls *MTLSConfig) *peerNode {
		return newAuthNode(t, mtls, sharedAuthenticator(t, nil))
	}
	for _, tc := range []struct {
		name             string
		dialer, acceptor func(*testing.T, *MTLSConfig) *peerNode
	}{
		{"version 2 dials version 1", second, first},
		{"version 1 dials version 2", first, second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mtls := testMTLSConfig(t)
			d, a := tc.dialer(t, mtls), tc.acceptor(t, mtls)
			d.reg.Register(1, 2, a.addr())
			_, err := d.tr.getConnection(a.addr(), "")
			wantReason(t, "dialer", err, PeerVerificationRefusedByPeer)
			waitPeerRefusals(t, a, "acceptor")
			wantReason(t, "acceptor", a.refusals()[0], PeerVerificationUnknownVersion)
			keepSending(d, 1, 2, 300*time.Millisecond)
			if got := a.h.batchCount.Load(); got != 0 {
				t.Fatalf("the acceptor received %d batches", got)
			}
		})
	}

	t.Run("version 2 dials no hook", func(t *testing.T) {
		mtls := testMTLSConfig(t)
		d, plain := second(t, mtls), newPeerNode(t, mtls, nil)
		d.reg.Register(1, 2, plain.addr())
		go keepSending(d, 1, 2, peerProofRefusalWindow)
		waitPeerRefusals(t, d, "dialer")
		time.Sleep(peerProofRefusalWindow)
		if got := plain.h.batchCount.Load(); got != 0 {
			t.Fatalf("the hookless node received %d batches", got)
		}
		wantNoMessageFromPeer(t, d.refusals()[0], false)
	})
	t.Run("no hook dials version 2", func(t *testing.T) {
		mtls := testMTLSConfig(t)
		a := newAuthNode(t, mtls, sharedAuthenticator(t, nil), func(c *Config) { c.DialTimeout = 3 * time.Second })
		plain := newPeerNode(t, mtls, nil)
		plain.reg.Register(1, 2, a.addr())
		go keepSending(plain, 1, 2, peerProofRefusalWindow)
		waitPeerRefusals(t, a, "acceptor")
		time.Sleep(peerProofRefusalWindow)
		if got := a.h.batchCount.Load(); got != 0 {
			t.Fatalf("the acceptor received %d batches from a node without a hook", got)
		}
		wantNoMessageFromPeer(t, a.refusals()[0], true)
	})
}

// wantNoMessageFromPeer checks err refuses a peer without a hook: it sent no
// peer-proof frame, or nothing at all before the deadline.
func wantNoMessageFromPeer(t *testing.T, err error, inbound bool) {
	t.Helper()
	pv, ok := errors.AsType[*PeerVerificationError](err)
	if !ok || pv.Inbound != inbound {
		t.Fatalf("refusal %v: want a *PeerVerificationError with Inbound %v", err, inbound)
	}
	if pv.Reason != PeerVerificationNoProof && pv.Reason != PeerVerificationTimedOut {
		t.Fatalf("refusal reason %q, want no proof or timed out", pv.Reason)
	}
}

// newAuthNode starts a transport with a as its PeerAuthenticator.
func newAuthNode(t *testing.T, mtls *MTLSConfig, a PeerAuthenticator, opts ...func(*Config)) *peerNode {
	t.Helper()
	return newPeerNode(t, mtls, nil, append([]func(*Config){func(c *Config) { c.PeerAuthenticator = a }}, opts...)...)
}

// TestPeerAuth_HookFailureReasons is the table of Design 7 on each end.
func TestPeerAuth_HookFailureReasons(t *testing.T) {
	boom := errors.New("signer unavailable")
	for _, dialer := range []bool{true, false} {
		for _, call := range peerAuthCalls {
			faults := map[string]func() ([]byte, error){"error": func() ([]byte, error) { return nil, boom }}
			switch call {
			case callRequest:
				faults["empty"] = func() ([]byte, error) { return nil, nil }
				faults["too large"] = func() ([]byte, error) { return make([]byte, MaxPeerRequestSize+1), nil }
			case callAuthenticate:
				faults["empty"] = func() ([]byte, error) { return nil, nil }
				faults["too large"] = func() ([]byte, error) { return make([]byte, MaxPeerAuthenticatorSize+1), nil }
			}
			for name, fault := range faults {
				t.Run(sideName(dialer)+"/"+call+"/"+name, func(t *testing.T) {
					own, other := orderedPair(t, dialer)
					failing := aroundAuth{inner: own, around: func(_ context.Context, c string, next func() ([]byte, error)) ([]byte, error) {
						if c == call {
							return fault()
						}
						return next()
					}}
					err := runSide(t, dialer, authenticated(failing, dialer), authenticated(other, !dialer))
					wantReason(t, sideName(dialer), err, peerAuthCallReason(call))
					if name == "error" && !errors.Is(err, boom) {
						t.Fatalf("the error lost the hook's cause: %v", err)
					}
				})
			}
		}
		t.Run(sideName(dialer)+"/begin/nothing", func(t *testing.T) {
			_, other := orderedPair(t, dialer)
			for _, hook := range []PeerAuthenticator{nilAuthenticator{}, boundPeerAuthenticator(nilAuthenticator{}, 1)} {
				err := runSide(t, dialer, authenticated(hook, dialer), authenticated(other, !dialer))
				wantReason(t, sideName(dialer), err, PeerVerificationProveFailed)
			}
		})
		testPeerMessageReasons(t, dialer)
		t.Run(sideName(dialer)+"/no certificate", func(t *testing.T) { testNoBinding(t, dialer) })
	}
}

// orderedPair returns the hook of the named end and the hook of its peer.
func orderedPair(t *testing.T, dialer bool) (own, other *testAuthenticator) {
	t.Helper()
	d, a := authenticatorPair(t)
	if dialer {
		return d, a
	}
	return a, d
}

// testPeerMessageReasons sends the named end a bad frame in place of the
// request, and in place of the authenticator, its peer owes.
func testPeerMessageReasons(t *testing.T, dialer bool) {
	t.Helper()
	for _, m := range []struct {
		name   string
		before func(s *quic.Stream, dialer bool) error
		limit  uint32
	}{
		{"peer request", upToRequest, MaxPeerRequestSize},
		{"peer authenticator", upToAuthenticator, MaxPeerAuthenticatorSize},
	} {
		badMagic := peerProofFrameBytes(FlagPeerProof, 2, []byte{PeerAuthenticatorVersion, 'x'})
		badMagic[0] ^= 0xff
		for _, f := range []struct {
			name  string
			frame []byte
			want  PeerVerificationReason
		}{
			{"no payload", peerProofFrameBytes(FlagPeerProof, 0, nil), PeerVerificationNoProof},
			{"empty", peerProofFrameBytes(FlagPeerProof, 1, []byte{PeerAuthenticatorVersion}), PeerVerificationNoProof},
			{"another frame", peerProofFrameBytes(FlagNone, 2, []byte{PeerAuthenticatorVersion, 'x'}), PeerVerificationNoProof},
			{"bad magic", badMagic, PeerVerificationNoProof},
			{"too large", peerProofFrameBytes(FlagPeerProof, m.limit+2, nil), PeerVerificationProofTooLarge},
			{"version 1", peerProofFrameBytes(FlagPeerProof, 2, []byte{PeerProofVersion, 'x'}), PeerVerificationUnknownVersion},
		} {
			t.Run(sideName(dialer)+"/"+m.name+"/"+f.name, func(t *testing.T) {
				own, _ := orderedPair(t, dialer)
				peer := rawPeer(!dialer, func(s *quic.Stream) error {
					if err := m.before(s, !dialer); err != nil {
						return err
					}
					_, err := s.Write(f.frame)
					return err
				})
				err := runSide(t, dialer, authenticated(own, dialer), peer)
				wantReason(t, sideName(dialer), err, f.want)
			})
		}
	}
}

// testNoBinding runs one end over a connection whose dialer presented no
// certificate: the dialer has none to name and the acceptor no verified chain.
func testNoBinding(t *testing.T, dialer bool) {
	pair := peerPair(t, testMTLSConfig(t))
	server, client := pair.server.Clone(), pair.client.Clone()
	server.GetConfigForClient = nil
	server.ClientAuth = tls.NoClientCert
	server.VerifyPeerCertificate, server.VerifyConnection = nil, nil
	dc, ac := peerAuthConns(t, peerAuthListen(t, server), client)
	own, _ := orderedPair(t, dialer)
	conn := ac
	if dialer {
		conn = dc
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := authenticated(own, dialer)(ctx, conn)
	wantReason(t, sideName(dialer), err, PeerVerificationNoBinding)
	if own.begins.Load() != 0 {
		t.Fatal("the hook was called for a connection it cannot authenticate")
	}
}

// eachCall runs f for each of the four calls on each end.
func eachCall(t *testing.T, f func(t *testing.T, dialer bool, call string)) {
	t.Helper()
	for _, dialer := range []bool{true, false} {
		for _, call := range peerAuthCalls {
			t.Run(sideName(dialer)+"/"+call, func(t *testing.T) { f(t, dialer, call) })
		}
	}
}

// TestPeerAuth_HookPanicRefused: a panic in any of the four calls refuses the
// peer, and the call gives its slot back.
func TestPeerAuth_HookPanicRefused(t *testing.T) {
	eachCall(t, func(t *testing.T, dialer bool, call string) {
		own, other := orderedPair(t, dialer)
		bounded := boundPeerAuthenticator(aroundAuth{inner: own, around: func(_ context.Context, c string, next func() ([]byte, error)) ([]byte, error) {
			if c == call {
				panic("hook bug")
			}
			return next()
		}}, 1)
		err := runSide(t, dialer, authenticated(bounded, dialer), authenticated(other, !dialer))
		wantReason(t, sideName(dialer), err, peerAuthCallReason(call))
		if held := len(bounded.(*boundedPeerAuthenticator).slots); held != 0 {
			t.Fatalf("%d slots held after the panic", held)
		}
	})
}

// TestPeerAuth_TimedOutRefused: any of the four calls that does not return is
// left behind when the exchange ends, the peer is refused as timed out, and
// the call was given a context that ends with the exchange.
func TestPeerAuth_TimedOutRefused(t *testing.T) {
	eachCall(t, func(t *testing.T, dialer bool, call string) {
		own, other := orderedPair(t, dialer)
		release := make(chan struct{})
		defer close(release)
		hookCtx := make(chan context.Context, 1)
		var end context.CancelFunc
		stuck := aroundAuth{inner: own, around: func(ctx context.Context, c string, next func() ([]byte, error)) ([]byte, error) {
			if c == call {
				hookCtx <- ctx
				end() // the exchange ends while the hook runs
				<-release
			}
			return next()
		}}
		side := func(ctx context.Context, conn *quic.Conn) error {
			ctx, end = context.WithCancel(ctx)
			defer end()
			return authenticated(stuck, dialer)(ctx, conn)
		}
		err := runSide(t, dialer, side, authenticated(other, !dialer))
		wantReason(t, sideName(dialer), err, PeerVerificationTimedOut)
		if ctx := <-hookCtx; ctx.Err() == nil {
			t.Fatal("the context of the hook outlived the exchange")
		}
	})
}

// TestPeerAuth_SuccessAfterDeadlineRefused: a call that succeeds after the
// exchange's deadline does not make the exchange go on, for each call.
func TestPeerAuth_SuccessAfterDeadlineRefused(t *testing.T) {
	eachCall(t, func(t *testing.T, dialer bool, call string) {
		own, other := orderedPair(t, dialer)
		lc := &lateCtx{}
		var after atomic.Bool
		late := aroundAuth{inner: own, around: func(_ context.Context, c string, next func() ([]byte, error)) ([]byte, error) {
			if lc.late.Load() {
				after.Store(true)
			}
			b, err := next()
			if c == call {
				lc.late.Store(true)
			}
			return b, err
		}}
		side := func(ctx context.Context, conn *quic.Conn) error {
			lc.Context = ctx
			return authenticated(late, dialer)(lc, conn)
		}
		err := runSide(t, dialer, side, authenticated(other, !dialer))
		wantReason(t, sideName(dialer), err, PeerVerificationTimedOut)
		if after.Load() {
			t.Fatalf("the hook was called again after %s finished late", call)
		}
	})
}

// TestPeerAuth_HookCallsCapped: calls that never return hold at most the cap's
// slots, whichever of the four they are; a call without a slot is refused at
// its deadline and never reaches the hook, and one that returns frees its slot.
func TestPeerAuth_HookCallsCapped(t *testing.T) {
	const slots = 2
	for _, stuckCall := range peerAuthCalls {
		t.Run(stuckCall, func(t *testing.T) {
			var block atomic.Bool
			var entered atomic.Int32
			release := make(chan struct{})
			defer close(release)
			fixed := fixedAuthenticator{request: []byte("r"), authenticator: []byte("a")}
			b := boundPeerAuthenticator(aroundAuth{inner: fixed, around: func(_ context.Context, _ string, next func() ([]byte, error)) ([]byte, error) {
				entered.Add(1)
				if block.Load() {
					<-release // ignores ctx on purpose
				}
				return next()
			}}, slots)
			s, err := b.Begin(context.Background(), PeerConnection{})
			if err != nil {
				t.Fatalf("Begin: %v", err)
			}
			call := func(bound time.Duration, name string) error {
				ctx, cancel := context.WithTimeout(context.Background(), bound)
				defer cancel()
				return callPeerHook(ctx, func() (err error) {
					switch name {
					case callBegin:
						_, err = b.Begin(ctx, PeerConnection{})
					case callRequest:
						_, err = s.Request(ctx)
					case callAuthenticate:
						_, err = s.Authenticate(ctx, []byte("r"))
					case callVerify:
						err = s.Verify(ctx, []byte("a"))
					}
					return err
				})
			}
			entered.Store(0)
			block.Store(true)
			for i := range 2 * slots {
				if err := call(50*time.Millisecond, stuckCall); err == nil {
					t.Fatalf("call %d: a hook that never returns was not refused", i)
				}
			}
			for _, name := range peerAuthCalls {
				if err := call(50*time.Millisecond, name); err == nil {
					t.Fatalf("%s passed with every slot held", name)
				}
			}
			if got := entered.Load(); got != slots {
				t.Fatalf("%d calls reached the hook, want %d: the rest had no slot", got, slots)
			}
			block.Store(false)
			release <- struct{}{} // one stuck call returns
			for _, name := range peerAuthCalls {
				if err := call(peerProofTestDeadline, name); err != nil {
					t.Fatalf("%s did not get the slot a returned call freed: %v", name, err)
				}
			}
		})
	}

	tr, err := NewQUICTransport(Config{
		ListenAddress:     "127.0.0.1:0",
		DeploymentID:      42,
		MTLSConfig:        testMTLSConfig(t),
		PeerAuthenticator: sharedAuthenticator(t, nil),
	}, newTestHandler(), registry.NewRegistry())
	if err != nil {
		t.Fatalf("NewQUICTransport: %v", err)
	}
	b, ok := tr.peerAuthenticator.(*boundedPeerAuthenticator)
	if !ok || cap(b.slots) != maxPeerHookCalls {
		t.Fatalf("the transport's hook is %T, want one bounded at %d calls", tr.peerAuthenticator, maxPeerHookCalls)
	}
}

// messageFrame returns one frame that carries a Replicate message.
func messageFrame(t *testing.T) []byte {
	t.Helper()
	mb := proto.MessageBatch{
		BinVer:       proto.WireVersion,
		DeploymentID: 42,
		Requests:     []proto.Message{{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1}},
	}
	payload := make([]byte, mb.Size())
	n, err := mb.MarshalTo(payload)
	if err != nil {
		t.Fatalf("MarshalTo: %v", err)
	}
	var frame bytes.Buffer
	if err := WriteFrame(&frame, payload[:n], FlagNone); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	return frame.Bytes()
}

// TestPeerAuth_NodesExchangeMessages: messages pass in both directions between
// two nodes whose hooks accept each other, and neither refuses the other. The
// tests in which no message arrives stand on this one.
func TestPeerAuth_NodesExchangeMessages(t *testing.T) {
	mtls := testMTLSConfig(t)
	key := sharedAuthenticator(t, nil).key
	a := newAuthNode(t, mtls, sharedAuthenticator(t, key))
	b := newAuthNode(t, mtls, sharedAuthenticator(t, key))
	a.reg.Register(1, 2, b.addr())
	b.reg.Register(1, 1, a.addr())
	pollUntil(t, peerProofTestDeadline, 50*time.Millisecond, "messages in both directions", func() bool {
		a.replicate(1, 2)
		b.replicate(2, 1)
		return a.sendersSeen()[2] && b.sendersSeen()[1]
	})
	if ra, rb := a.tr.PeerRefusals(), b.tr.PeerRefusals(); ra != 0 || rb != 0 {
		t.Fatalf("%d and %d peers refused", ra, rb)
	}
}

// TestPeerAuth_NoMessageBeforeAuthenticator: a message a peer sends on another
// stream before its authenticator never reaches the handler, whether the peer
// dialed or was dialed, and a node sends none to a peer that has not passed.
func TestPeerAuth_NoMessageBeforeAuthenticator(t *testing.T) {
	const settle = 500 * time.Millisecond
	frame := messageFrame(t)
	// early sends the message on a stream of its own, and after a time in
	// which it would have been handled, an authenticator that fails.
	early := func(ctx context.Context, conn *quic.Conn, s *quic.Stream, dialer bool) error {
		if err := upToAuthenticator(s, dialer); err != nil {
			return err
		}
		other, err := conn.OpenStreamSync(ctx)
		if err != nil {
			return err
		}
		if _, err := other.Write(frame); err != nil {
			return err
		}
		quiet, cancel := context.WithTimeout(ctx, settle)
		defer cancel()
		if got, err := conn.AcceptStream(quiet); err == nil {
			return fmt.Errorf("the node opened stream %d to a peer that has not passed", got.StreamID())
		}
		return sendAuthenticator(s, []byte("not an authenticator"))
	}
	refused := func(t *testing.T, n *peerNode) {
		t.Helper()
		waitPeerRefusals(t, n, "node")
		wantReason(t, "node", n.refusals()[0], PeerVerificationHookRefused)
		time.Sleep(settle)
		if got := n.h.batchCount.Load(); got != 0 {
			t.Fatalf("the handler received %d batches", got)
		}
	}

	t.Run("inbound", func(t *testing.T) {
		mtls := testMTLSConfig(t)
		n := newAuthNode(t, mtls, sharedAuthenticator(t, nil))
		ctx, cancel := context.WithTimeout(context.Background(), peerProofTestDeadline)
		defer cancel()
		conn, err := quic.DialAddr(ctx, n.addr(), peerPair(t, mtls).client.Clone(), &quic.Config{HandshakeIdleTimeout: peerProofTestDeadline})
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer func() { _ = conn.CloseWithError(0, "") }()
		s, err := conn.OpenStreamSync(ctx)
		if err != nil {
			t.Fatalf("open the first stream: %v", err)
		}
		if err := early(ctx, conn, s, true); err != nil {
			t.Fatal(err)
		}
		refused(t, n)
	})
	t.Run("outbound", func(t *testing.T) {
		mtls := testMTLSConfig(t)
		n := newAuthNode(t, mtls, sharedAuthenticator(t, nil))
		conn, s := acceptFrom(t, n, mtls)
		ctx, cancel := context.WithTimeout(context.Background(), peerProofTestDeadline)
		defer cancel()
		if err := early(ctx, conn, s, false); err != nil {
			t.Fatal(err)
		}
		refused(t, n)
		wantPeerProofClose(t, conn)
	})
}

// acceptFrom makes n dial a listener without a hook, to send a message, and
// returns that connection and its first stream.
func acceptFrom(t *testing.T, n *peerNode, mtls *MTLSConfig) (*quic.Conn, *quic.Stream) {
	t.Helper()
	ln := peerAuthListen(t, peerPair(t, mtls).server)
	n.reg.Register(1, 2, ln.Addr().String())
	n.replicate(1, 2)
	ctx, cancel := context.WithTimeout(context.Background(), peerProofTestDeadline)
	defer cancel()
	conn, err := ln.Accept(ctx)
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	t.Cleanup(func() { _ = conn.CloseWithError(0, "") })
	s, err := conn.AcceptStream(ctx)
	if err != nil {
		t.Fatalf("accept the first stream: %v", err)
	}
	return conn, s
}

// wantPeerProofClose checks the node at the other end of conn closed it with
// QUICErrPeerProof and told it nothing but the redacted phrase.
func wantPeerProofClose(t *testing.T, conn *quic.Conn) {
	t.Helper()
	select {
	case <-conn.Context().Done():
	case <-time.After(peerProofTestDeadline):
		t.Fatal("the node did not close the connection of a refused peer")
	}
	wantRedactedClose(t, context.Cause(conn.Context()))
}

func wantRedactedClose(t *testing.T, err error) {
	t.Helper()
	appErr, ok := errors.AsType[*quic.ApplicationError](err)
	if !ok {
		t.Fatalf("%v carries no *quic.ApplicationError", err)
	}
	if !appErr.Remote || appErr.ErrorCode != QUICErrPeerProof || appErr.ErrorMessage != closeReasonRedacted {
		t.Fatalf("closed with remote=%v code=%#x reason=%q, want remote %#x %q",
			appErr.Remote, appErr.ErrorCode, appErr.ErrorMessage, QUICErrPeerProof, closeReasonRedacted)
	}
}

// exchangeVersion is one version of the exchange: a real end whose hook accepts
// every peer, one whose hook judges the peer with verify, and the frames of such
// an end written and read by hand.
type exchangeVersion struct {
	name    string
	real    func(dialer bool) exchangeSide
	judging func(dialer bool, verify func(ctx context.Context) error) exchangeSide
	frames  func(s *quic.Stream, dialer bool) error
}

func exchangeVersions() []exchangeVersion {
	proves := hookFunc{
		prove:  func(context.Context, []byte) ([]byte, error) { return []byte("p"), nil },
		verify: func(context.Context, []*x509.Certificate, []byte, []byte) error { return nil },
	}
	authenticates := fixedAuthenticator{request: []byte("r"), authenticator: []byte("a")}
	return []exchangeVersion{
		{
			name: "version 1",
			real: func(dialer bool) exchangeSide { return hooked(proves, dialer) },
			judging: func(dialer bool, verify func(ctx context.Context) error) exchangeSide {
				return hooked(hookFunc{
					prove:  proves.prove,
					verify: func(ctx context.Context, _ []*x509.Certificate, _, _ []byte) error { return verify(ctx) },
				}, dialer)
			},
			frames: func(s *quic.Stream, dialer bool) error {
				if !dialer {
					if _, err := readPeerProofFrame(s, DefaultWireWindow()); err != nil {
						return err
					}
					return writePeerProofFrame(s, DefaultWireWindow(), []byte("p"))
				}
				if err := writePeerProofFrame(s, DefaultWireWindow(), []byte("p")); err != nil {
					return err
				}
				_, err := readPeerProofFrame(s, DefaultWireWindow())
				return err
			},
		},
		{
			name: "version 2",
			real: func(dialer bool) exchangeSide { return authenticated(authenticates, dialer) },
			judging: func(dialer bool, verify func(ctx context.Context) error) exchangeSide {
				return authenticated(aroundAuth{inner: authenticates, around: func(ctx context.Context, call string, next func() ([]byte, error)) ([]byte, error) {
					if call == callVerify {
						if err := verify(ctx); err != nil {
							return nil, err
						}
					}
					return next()
				}}, dialer)
			},
			frames: func(s *quic.Stream, dialer bool) error {
				if !dialer {
					if _, err := receiveRequest(s); err != nil {
						return err
					}
					if err := sendRequest(s, []byte("r")); err != nil {
						return err
					}
					if _, err := receiveAuthenticator(s); err != nil {
						return err
					}
					return sendAuthenticator(s, []byte("a"))
				}
				if err := sendRequest(s, []byte("r")); err != nil {
					return err
				}
				if _, err := receiveRequest(s); err != nil {
					return err
				}
				if err := sendAuthenticator(s, []byte("a")); err != nil {
					return err
				}
				_, err := receiveAuthenticator(s)
				return err
			},
		},
	}
}

// eachExchangeEnd runs test once for each end of each version.
func eachExchangeEnd(t *testing.T, test func(t *testing.T, v exchangeVersion, dialer bool)) {
	t.Helper()
	for _, v := range exchangeVersions() {
		for _, dialer := range []bool{true, false} {
			t.Run(v.name+"/"+sideName(dialer), func(t *testing.T) { test(t, v, dialer) })
		}
	}
}

// connWithStreamLimit returns both ends of one connection on which each end
// may have limit streams open at a time.
func connWithStreamLimit(t *testing.T, limit int64) (dialConn, acceptConn *quic.Conn) {
	t.Helper()
	pair, err := buildMTLSTLS(testMTLSConfig(t), nil)
	if err != nil {
		t.Fatalf("buildMTLSTLS: %v", err)
	}
	conf := &quic.Config{HandshakeIdleTimeout: peerProofTestDeadline, MaxIncomingStreams: limit}
	ln, err := quic.ListenAddr("127.0.0.1:0", pair.server, conf)
	if err != nil {
		t.Fatalf("quic.ListenAddr: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), peerProofTestDeadline)
	defer cancel()
	dialConn, err = quic.DialAddr(ctx, ln.Addr().String(), pair.client.Clone(), conf)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = dialConn.CloseWithError(0, "") })
	acceptConn, err = ln.Accept(ctx)
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	t.Cleanup(func() { _ = acceptConn.CloseWithError(0, "") })
	return dialConn, acceptConn
}

// TestPeerExchange_StreamLeavesTheLimit: once the exchange has passed, the
// dialer's connection can open every stream the acceptor's limit allows it. The
// proof stream is the dialer's, so it counts against that limit alone, until
// the acceptor is done with it in both directions. Against a dialer written by
// hand that ends the stream in both directions, only the acceptor can keep the
// place taken; the other case is the exchange of two real ends.
//
// What the dialer leaves unread takes no place in any limit. That it reads the
// stream to its end as well is shown by
// TestPeerExchange_BytesAfterTheLastFrameRefused and
// TestPeerExchange_StreamNeverEndedTimesOut.
func TestPeerExchange_StreamLeavesTheLimit(t *testing.T) {
	const limit = 2
	for _, v := range exchangeVersions() {
		ended := scripted(true, func(s *quic.Stream) error {
			if err := v.frames(s, true); err != nil {
				return err
			}
			if err := s.Close(); err != nil {
				return err
			}
			if rest, err := io.ReadAll(s); err != nil || len(rest) != 0 {
				return fmt.Errorf("read the end of the stream: %d bytes, %w", len(rest), err)
			}
			return nil
		})
		for _, tc := range []struct {
			name string
			dial exchangeSide
		}{
			{"acceptor", ended},
			{"both ends", v.real(true)},
		} {
			t.Run(v.name+"/"+tc.name, func(t *testing.T) {
				dialConn, acceptConn := connWithStreamLimit(t, limit)
				dErr, aErr := runOn(t, dialConn, acceptConn, tc.dial, v.real(false))
				if dErr != nil || aErr != nil {
					t.Fatalf("dialer %v, acceptor %v", dErr, aErr)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				for i := range limit {
					if _, err := dialConn.OpenStreamSync(ctx); err != nil {
						t.Fatalf("open stream %d of %d after the exchange: %v", i+1, limit, err)
					}
				}
			})
		}
	}
}

// TestPeerExchange_BytesAfterTheLastFrameRefused: each end closes its side of
// the stream and then reads the other side to its end, so what follows the last
// frame is seen, and is a malformed exchange.
func TestPeerExchange_BytesAfterTheLastFrameRefused(t *testing.T) {
	eachExchangeEnd(t, func(t *testing.T, v exchangeVersion, dialer bool) {
		peer := scripted(!dialer, func(s *quic.Stream) error {
			if err := v.frames(s, !dialer); err != nil {
				return err
			}
			// The end under test has closed its side before this returns.
			if rest, err := io.ReadAll(s); err != nil || len(rest) != 0 {
				return fmt.Errorf("read the end of the stream: %d bytes, %w", len(rest), err)
			}
			if _, err := s.Write([]byte{0}); err != nil {
				return err
			}
			return s.Close()
		})
		wantReason(t, sideName(dialer), runSide(t, dialer, v.real(dialer), peer), PeerVerificationNoProof)
	})
}

// TestPeerExchange_PeerThatOnlyClosesPasses: a peer of a build that closes its
// side after the last frame and reads no further passes.
func TestPeerExchange_PeerThatOnlyClosesPasses(t *testing.T) {
	eachExchangeEnd(t, func(t *testing.T, v exchangeVersion, dialer bool) {
		peer := scripted(!dialer, func(s *quic.Stream) error {
			if err := v.frames(s, !dialer); err != nil {
				return err
			}
			return s.Close()
		})
		if err := runSide(t, dialer, v.real(dialer), peer); err != nil {
			t.Fatalf("%s: %v", sideName(dialer), err)
		}
	})
}

// TestPeerExchange_StreamNeverEndedTimesOut: the wait for the peer's end of the
// stream is part of the exchange and ends with it.
func TestPeerExchange_StreamNeverEndedTimesOut(t *testing.T) {
	eachExchangeEnd(t, func(t *testing.T, v exchangeVersion, dialer bool) {
		side := func(ctx context.Context, conn *quic.Conn) error {
			ctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			defer cancel()
			return v.real(dialer)(ctx, conn)
		}
		peer := scripted(!dialer, func(s *quic.Stream) error { return v.frames(s, !dialer) })
		wantReason(t, sideName(dialer), runSide(t, dialer, side, peer), PeerVerificationTimedOut)
	})
}

// TestPeerExchange_DialerVerifyAfterTheAcceptorIsDone: the acceptor's time limit
// does not run while the dialer judges the acceptor's last frame. The dialer's
// Verify returns only once the acceptor's side of the exchange has, and the
// acceptor has the shorter limit, so an acceptor that waited for that call would
// time out. Whatever the dialer then decides is its own to report: the acceptor
// has accepted it.
func TestPeerExchange_DialerVerifyAfterTheAcceptorIsDone(t *testing.T) {
	for _, v := range exchangeVersions() {
		for _, refused := range []error{nil, errors.New("refused by the dialer")} {
			t.Run(fmt.Sprintf("%s/refused=%v", v.name, refused != nil), func(t *testing.T) {
				acceptorDone := make(chan struct{})
				dial := v.judging(true, func(ctx context.Context) error {
					select {
					case <-acceptorDone:
						return refused
					case <-ctx.Done():
						return fmt.Errorf("the acceptor is not done: %w", ctx.Err())
					}
				})
				accept := func(ctx context.Context, conn *quic.Conn) error {
					defer close(acceptorDone)
					ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
					defer cancel()
					return v.real(false)(ctx, conn)
				}
				dErr, aErr := runExchange(t, 10*time.Second, dial, accept)
				if aErr != nil {
					t.Fatalf("acceptor: %v (dialer: %v)", aErr, dErr)
				}
				if refused == nil {
					if dErr != nil {
						t.Fatalf("dialer: %v", dErr)
					}
					return
				}
				wantReason(t, "dialer", dErr, PeerVerificationHookRefused)
				if !errors.Is(dErr, refused) {
					t.Fatalf("dialer: %v, want the hook's own error", dErr)
				}
			})
		}
	}
}

// TestPeerExchange_RefusedAfterTheLastFrame: a dialer that refuses the
// acceptor's last frame can close the connection while the acceptor still waits
// for the end of the stream. The acceptor accepted the dialer and reports no refusal of its own. A
// dialer refused at the same point was not admitted, and reports that.
func TestPeerExchange_RefusedAfterTheLastFrame(t *testing.T) {
	eachExchangeEnd(t, func(t *testing.T, v exchangeVersion, dialer bool) {
		refused := errors.New("refused after the last frame")
		peer := scripted(!dialer, func(s *quic.Stream) error {
			if err := v.frames(s, !dialer); err != nil {
				return err
			}
			// The end under test has closed its side before this returns.
			if _, err := io.ReadAll(s); err != nil {
				return err
			}
			return refused
		})
		err := runSide(t, dialer, v.real(dialer), peer)
		if dialer {
			wantReason(t, "dialer", err, PeerVerificationRefusedByPeer)
		} else if err != nil {
			t.Fatalf("acceptor: %v", err)
		}
	})
}

// lastCheckCtx is the context of an acceptor's exchange that lets a test act
// between the end of the dialer's stream and the acceptor's last check. Once
// armed, the next Err call runs atCheck first, whose error, if any, is what Err
// returns from then on. A dialer arms it after it has read the acceptor's last
// frame and before it ends its stream: every check of a hook call is over then,
// so that Err call is the last check.
type lastCheckCtx struct {
	context.Context
	armed   atomic.Bool
	once    sync.Once
	atCheck func() error
	err     error
}

func (c *lastCheckCtx) Err() error {
	if c.armed.Load() {
		c.once.Do(func() { c.err = c.atCheck() })
		if c.err != nil {
			return c.err
		}
	}
	return c.Context.Err()
}

// TestPeerExchange_EndedAtTheLastCheck: the acceptor has read a clean end of the
// dialer's stream, and only then the dialer closes the connection or the
// deadline passes, before the acceptor makes its last check. As in the
// transport, the acceptor's context ends with the connection. A refusal by the
// dialer is the dialer's to report, as it is before the end of the stream; the
// connection it closed gives the acceptor no stream, not even one opened before
// the close. Every other end is reported as what it is.
func TestPeerExchange_EndedAtTheLastCheck(t *testing.T) {
	cases := []struct {
		name     string
		closes   bool // the dialer closes with code at the check, else the deadline passes
		code     quic.ApplicationErrorCode
		trailing bool // a byte follows the dialer's last frame
		check    func(t *testing.T, err error)
	}{
		{name: "the dialer refuses", closes: true, code: QUICErrPeerProof, check: func(t *testing.T, err error) {
			if err != nil {
				t.Fatalf("acceptor: %v, want no failure of its own", err)
			}
		}},
		{name: "the dialer stops", closes: true, code: QUICErrShutdown, check: func(t *testing.T, err error) {
			if !errors.Is(err, errPeerProofConnLost) {
				t.Fatalf("acceptor: %v, want errPeerProofConnLost", err)
			}
		}},
		{name: "the deadline passes", check: func(t *testing.T, err error) {
			wantReason(t, "acceptor", err, PeerVerificationTimedOut)
		}},
		{name: "the deadline passes after a malformed end", trailing: true, check: func(t *testing.T, err error) {
			wantReason(t, "acceptor", err, PeerVerificationNoProof)
			if !errors.Is(err, errPeerProofTrailing) {
				t.Fatalf("acceptor: %v, want errPeerProofTrailing", err)
			}
		}},
	}
	for _, v := range exchangeVersions() {
		for _, tc := range cases {
			t.Run(v.name+"/"+tc.name, func(t *testing.T) {
				last := &lastCheckCtx{}
				atCheck := make(chan struct{})
				dial := func(ctx context.Context, conn *quic.Conn) error {
					return scripted(true, func(s *quic.Stream) error {
						if err := v.frames(s, true); err != nil {
							return err
						}
						if tc.closes {
							// A stream the acceptor must not be handed.
							early, err := conn.OpenStreamSync(ctx)
							if err != nil {
								return err
							}
							if err := WriteFrame(early, []byte("raft"), FlagNone); err != nil {
								return err
							}
						}
						last.armed.Store(true)
						if tc.trailing {
							if _, err := s.Write([]byte{0}); err != nil {
								return err
							}
						}
						if err := s.Close(); err != nil || !tc.closes {
							return err
						}
						select {
						case <-atCheck:
							return conn.CloseWithError(tc.code, closeReasonRedacted)
						case <-ctx.Done():
							return fmt.Errorf("the acceptor made no last check: %w", ctx.Err())
						}
					})(ctx, conn)
				}
				accept := func(_ context.Context, conn *quic.Conn) error {
					ctx, cancel := context.WithTimeout(conn.Context(), 10*time.Second)
					defer cancel()
					last.Context = ctx
					last.atCheck = func() error {
						close(atCheck)
						if !tc.closes {
							return context.DeadlineExceeded
						}
						<-ctx.Done() // ends with the connection
						return nil
					}
					err := v.real(false)(last, conn)
					if tc.closes {
						streamCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
						defer cancel()
						if _, serr := conn.AcceptStream(streamCtx); !isConnectionClosed(serr) {
							t.Errorf("a stream of the closed connection: err = %v, want its close", serr)
						}
					}
					return err
				}
				dErr, aErr := runExchange(t, 10*time.Second, dial, accept)
				if dErr != nil {
					t.Fatalf("dialer: %v (acceptor: %v)", dErr, aErr)
				}
				tc.check(t, aErr)
			})
		}
	}
}

// strangers returns two nodes whose hooks refuse each other, the hook of the
// first, and the error of its dial to the second.
func strangers(t *testing.T) (hook *testAuthenticator, d, a *peerNode, err error) {
	t.Helper()
	mtls := testMTLSConfig(t)
	hook = sharedAuthenticator(t, nil)
	d = newAuthNode(t, mtls, hook)
	a = newAuthNode(t, mtls, sharedAuthenticator(t, nil))
	if _, err = d.tr.getConnection(a.addr(), ""); err == nil {
		t.Fatal("a dial to a peer with another key passed")
	}
	return hook, d, a, err
}

// TestPeerAuth_RefusalIsRemembered: a second dial within the cooldown makes no
// connection and no hook call, and returns the first refusal.
func TestPeerAuth_RefusalIsRemembered(t *testing.T) {
	hook, d, a, first := strangers(t)
	_, second := d.tr.getConnection(a.addr(), "")
	if second != first {
		t.Fatalf("second dial within the cooldown returned %v, want the remembered %v", second, first)
	}
	if got := hook.begins.Load(); got != 1 {
		t.Fatalf("Begin called %d times, want 1: the refusal was not remembered", got)
	}
	if got := d.tr.PeerRefusals(); got != 1 {
		t.Fatalf("the dialer counted %d refusals, want 1", got)
	}
}

// TestPeerAuth_CloseCodeAndReasonRedacted: the end that refuses an
// authenticator closes with QUICErrPeerProof and the redacted phrase, and only
// its own record and event carry the reason.
func TestPeerAuth_CloseCodeAndReasonRedacted(t *testing.T) {
	t.Run("acceptor refuses", func(t *testing.T) {
		_, _, a, err := strangers(t)
		wantReason(t, "dialer", err, PeerVerificationRefusedByPeer)
		wantRedactedClose(t, err)
		waitPeerRefusals(t, a, "acceptor")
		wantReason(t, "acceptor", a.refusals()[0], PeerVerificationHookRefused)
	})
	t.Run("dialer refuses", func(t *testing.T) {
		mtls := testMTLSConfig(t)
		events := &pvEvents{}
		n := newAuthNode(t, mtls, sharedAuthenticator(t, nil), func(c *Config) { c.EventListener = events.listener() })
		conn, s := acceptFrom(t, n, mtls)
		if err := upToAuthenticator(s, false); err != nil {
			t.Fatal(err)
		}
		if err := sendAuthenticator(s, []byte("not an authenticator")); err != nil {
			t.Fatal(err)
		}
		wantPeerProofClose(t, conn)
		wantReason(t, "event", events.await(t, "dialer"), PeerVerificationHookRefused)
	})
}

// TestPeerAuth_ConnectionLostIsNotRefusal: a connection that one end closes
// before the exchange, or in the middle of it, fails the exchange on the other
// with errPeerProofConnLost and never as a refusal; a node reports nothing.
func TestPeerAuth_ConnectionLostIsNotRefusal(t *testing.T) {
	wantLost := func(t *testing.T, side string, err error) {
		t.Helper()
		if !errors.Is(err, errPeerProofConnLost) {
			t.Fatalf("%s: err = %v, want errPeerProofConnLost", side, err)
		}
		if _, refused := errors.AsType[*PeerVerificationError](err); refused {
			t.Fatalf("%s: a lost connection was reported as a refusal: %v", side, err)
		}
	}
	for _, dialer := range []bool{true, false} {
		t.Run("before the exchange/"+sideName(dialer)+"-closes", func(t *testing.T) {
			own, other := orderedPair(t, dialer)
			closing := func(ctx context.Context, conn *quic.Conn) error {
				_ = conn.CloseWithError(0, "going away")
				err := authenticated(own, dialer)(ctx, conn)
				wantLost(t, sideName(dialer), err)
				return err
			}
			var err error
			if dialer {
				_, err = runExchange(t, 10*time.Second, closing, authenticated(other, false))
			} else {
				err, _ = runExchange(t, 10*time.Second, authenticated(other, true), closing)
			}
			wantLost(t, sideName(!dialer), err)
		})
		t.Run("before the authenticator/"+sideName(!dialer)+"-closes", func(t *testing.T) {
			own, _ := orderedPair(t, dialer)
			peer := func(ctx context.Context, conn *quic.Conn) error {
				return rawPeer(!dialer, func(s *quic.Stream) error {
					if err := upToAuthenticator(s, !dialer); err != nil {
						return err
					}
					return conn.CloseWithError(0, "going away")
				})(ctx, conn)
			}
			wantLost(t, sideName(dialer), runSide(t, dialer, authenticated(own, dialer), peer))
		})
	}
	t.Run("not reported", func(t *testing.T) {
		mtls := testMTLSConfig(t)
		events := &pvEvents{}
		n := newAuthNode(t, mtls, sharedAuthenticator(t, nil), func(c *Config) { c.EventListener = events.listener() })
		conn, s := acceptFrom(t, n, mtls)
		if err := upToAuthenticator(s, false); err != nil {
			t.Fatal(err)
		}
		_ = conn.CloseWithError(0, "going away")
		// Nothing signals an exchange that ended without a report, so the
		// node is given time in which a report would have come.
		time.Sleep(time.Second)
		if got := n.tr.PeerRefusals(); got != 0 || len(n.refusals()) != 0 {
			t.Fatalf("%d refusals counted and %v reported for a connection that went away", got, n.refusals())
		}
		events.mu.Lock()
		defer events.mu.Unlock()
		if len(events.errs) != 0 {
			t.Fatalf("OnPeerVerificationFailed saw %v for a connection that went away", events.errs)
		}
		n.tr.dialRefusals.Range(func(k, _ any) bool {
			t.Fatalf("the lost dial was remembered as a refusal: %v", k)
			return false
		})
	})
}

// TestPeerAuth_AdjacentWireWindows: the exchange passes in both directions
// between a build that has moved to a new frame version and one a version
// behind, as a rolling upgrade needs.
func TestPeerAuth_AdjacentWireWindows(t *testing.T) {
	newer := WireWindow{FrameCurrent: WireVersion + 2, FramePrevious: WireVersion + 1}
	older := WireWindow{FrameCurrent: WireVersion + 1, FramePrevious: WireVersion + 1}
	for _, newerDials := range []bool{true, false} {
		t.Run(fmt.Sprintf("newer-dials=%v", newerDials), func(t *testing.T) {
			d, a := authenticatorPair(t)
			dw, aw := newer, older
			if !newerDials {
				dw, aw = aw, dw
			}
			dErr, aErr := runExchange(t, 10*time.Second, authenticatedAt(d, true, dw), authenticatedAt(a, false, aw))
			if dErr != nil || aErr != nil {
				t.Fatalf("dialer %v, acceptor %v", dErr, aErr)
			}
		})
	}
}

// TestPeerAuth_BothHooksRefused: a transport takes one hook of either version
// and not both.
func TestPeerAuth_BothHooksRefused(t *testing.T) {
	mtls := testMTLSConfig(t)
	v, a := newSharedKeyVerifier(t, nil), sharedAuthenticator(t, nil)
	for _, tc := range []struct {
		name string
		v    PeerVerifier
		a    PeerAuthenticator
		want error
	}{
		{"both", v, a, ErrPeerHookConflict},
		{"version 1", v, nil, nil},
		{"version 2", nil, a, nil},
		{"none", nil, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewQUICTransport(Config{
				ListenAddress:     "127.0.0.1:0",
				DeploymentID:      42,
				MTLSConfig:        mtls,
				PeerVerifier:      tc.v,
				PeerAuthenticator: tc.a,
			}, newTestHandler(), registry.NewRegistry())
			if !errors.Is(err, tc.want) {
				t.Fatalf("NewQUICTransport: %v, want %v", err, tc.want)
			}
		})
	}
}
