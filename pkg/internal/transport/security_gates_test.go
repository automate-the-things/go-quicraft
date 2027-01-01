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
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/quic-go/quic-go"
)

// identityCapturingHandler records the PeerAuth.Identity the transport hands
// the handler for each inbound batch.
type identityCapturingHandler struct {
	testHandler
	mu         sync.Mutex
	identities []string
	got        chan struct{}
}

func newIdentityCapturingHandler() *identityCapturingHandler {
	h := &identityCapturingHandler{got: make(chan struct{}, 16)}
	h.batchNotify = make(chan struct{}, 100)
	h.snapshotNotify = make(chan struct{}, 100)
	return h
}

func (h *identityCapturingHandler) HandleMessage(batch proto.MessageBatch, peer PeerAuth) error {
	h.mu.Lock()
	h.identities = append(h.identities, peer.Identity)
	h.mu.Unlock()
	select {
	case h.got <- struct{}{}:
	default:
	}
	return h.testHandler.HandleMessage(batch, peer)
}

func (h *identityCapturingHandler) awaitIdentity(t *testing.T, d time.Duration) string {
	t.Helper()
	select {
	case <-h.got:
	case <-time.After(d):
		t.Fatal("no batch reached the handler")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.identities[len(h.identities)-1]
}

// TestInboundPeerAuthCarriesConnectionIdentity pins the binding the entire
// sender gate rests on.
//
// PeerAuth.Identity is what IsRemovedIdentity and the committed-sender check
// consult. The test sends a batch over a live mTLS connection and requires the
// handler to receive the identity in the sender's certificate.
//
// The batch below carries an in-band From naming a DIFFERENT replica, so the
// test also pins that the identity is taken from the connection rather than
// from anything in the frame.
func TestInboundPeerAuthCarriesConnectionIdentity(t *testing.T) {
	h := newIdentityCapturingHandler()
	recv, send, cleanup := transportPairWith(t, 42, h, newTestHandler())
	defer cleanup()

	want := send.LocalNodeIdentity()
	if want == "" {
		t.Fatal("the sending transport has no local identity; the assertion " +
			"below would pass against an empty string either way")
	}

	send.Send([]proto.Message{{
		Type: proto.Heartbeat, ShardID: 1, From: 99, To: 1,
	}})

	got := h.awaitIdentity(t, 5*time.Second)
	if got != want {
		t.Fatalf("PeerAuth.Identity = %q, want the sender's certificate "+
			"identity %q. The handler's authorization decisions are made on "+
			"this value; an empty or frame-derived one silently disables the "+
			"removed-replica deny list", got, want)
	}
	if got == "99" || got == "" {
		t.Fatalf("PeerAuth.Identity = %q: it must come from the verified "+
			"peer certificate of THIS connection, never from the batch", got)
	}
	_ = recv
}

// TestListenerRefusesUnauthenticatedClients pins mandatory mTLS end to end.
//
// Asserting on the struct FIELDS of the *tls.Config that buildMTLSTLS returns
// proves the config was built; it says nothing about the config Start actually
// hands to Listen. This test dials a live listener with clients built from the
// listener's own MTLSConfig, so they accept the listener, and each case differs
// from an admitted client in one property. Each case passes only on the refusal
// it names:
//
//   - no-client-cert presents no certificate. The client observes the
//     listener's certificate_required alert. Were a certificate not required in
//     the handshake, refuseInboundPromiscuousCert would still refuse the
//     connection after Accept, but with an application error, which fails here.
//   - foreign-ca-leaf presents a leaf of another CA. The client observes the
//     listener's unknown_ca alert, the result of its chain verification.
//   - wrong-alpn offers another protocol. The client observes the listener's
//     no_application_protocol alert.
//   - tls12-only allows TLS 1.2 and no other version. The client observes its
//     own TLS library's version error, as QUIC needs TLS 1.3. The error is made
//     before the client sends anything, so this case does not test the listener.
//
// Under TLS 1.3 the CLIENT finishes its handshake before the server has
// verified the client certificate, so a successful dial does NOT mean
// admission: the alert can arrive as the dial's error or, later, as the close
// cause of the connection. A timeout is neither, and fails the case.
func TestListenerRefusesUnauthenticatedClients(t *testing.T) {
	mtls := testMTLSConfig(t)
	h := newIdentityCapturingHandler()
	recv, sender, cleanup := transportPairWith(t, 42, h, newTestHandler(),
		func(c *Config) { c.MTLSConfig = mtls })
	defer cleanup()

	good, err := buildMTLSTLS(mtls, nil)
	if err != nil {
		t.Fatalf("buildMTLSTLS: %v", err)
	}
	foreign, err := buildMTLSTLS(testMTLSConfig(t), nil)
	if err != nil {
		t.Fatalf("buildMTLSTLS(foreign CA): %v", err)
	}

	noCert := good.client.Clone()
	noCert.Certificates = nil

	// The two test CAs have the same subject, so the client finds this leaf
	// acceptable to the listener's CA list and does present it.
	foreignLeaf := good.client.Clone()
	foreignLeaf.Certificates = foreign.client.Certificates

	wrongALPN := good.client.Clone()
	wrongALPN.NextProtos = []string{"h3"}

	// Both bounds: with the inherited minimum of TLS 1.3 the range would be
	// empty, and any TLS stack refuses that, whether or not it speaks QUIC.
	tls12 := good.client.Clone()
	tls12.MinVersion = tls.VersionTLS12
	tls12.MaxVersion = tls.VersionTLS12
	// The library's error is the same for an empty range, so this tells the two
	// apart: outside QUIC the configuration does offer a version.
	if got := offeredTLSVersions(t, tls12); !slices.Equal(got, []uint16{tls.VersionTLS12}) {
		t.Fatalf("the tls12-only client offers versions %#x outside QUIC, want only TLS 1.2", got)
	}

	// CONTROL FIRST: a correctly-configured peer IS admitted, so the negative
	// cases below are verdicts rather than a blanket inability to connect.
	before := h.countIdentities()
	sender.Send([]proto.Message{{Type: proto.Heartbeat, ShardID: 1, From: 2, To: 1}})
	waitForCount(t, h, before+1, testDialTimeout, "the control peer was never admitted: every negative case "+
		"below would then pass for the wrong reason")

	// SECOND CONTROL: the unmodified client configuration is admitted over the
	// same raw dial the negative cases use, so a fault in that dial or its frame
	// cannot make them pass.
	target := recv.Addr().String()
	before = h.countIdentities()
	if _, err := dialAndWriteFrame(t, good.client.Clone(), target); err != nil {
		t.Fatalf("the raw dial with the unmodified client configuration failed: %v", err)
	}
	waitForCount(t, h, before+1, testDialTimeout, "the raw dial with the unmodified client configuration "+
		"was never admitted: every negative case below would then pass for the wrong reason")

	// The TLS alerts of RFC 8446, Section 6. crypto/tls does not export them.
	const (
		alertUnknownCA             = 48
		alertCertificateRequired   = 116
		alertNoApplicationProtocol = 120
	)
	for name, tc := range map[string]struct {
		cfg     *tls.Config
		refused func(error) error
	}{
		"no-client-cert":  {noCert, refusedByListener(alertCertificateRequired)},
		"foreign-ca-leaf": {foreignLeaf, refusedByListener(alertUnknownCA)},
		"wrong-alpn":      {wrongALPN, refusedByListener(alertNoApplicationProtocol)},
		"tls12-only":      {tls12, refusedByOwnTLSVersion},
	} {
		t.Run(name, func(t *testing.T) {
			start := h.countIdentities()
			conn, err := dialAndWriteFrame(t, tc.cfg, target)
			if conn != nil {
				// The dial succeeded, so the verdict is the close cause. An
				// error of the later steps is at most a consequence of it.
				select {
				case <-conn.Context().Done():
					err = context.Cause(conn.Context())
				case <-time.After(testDialTimeout):
					t.Fatalf("the listener did not refuse a %s client: the connection "+
						"is still open (stream error: %v)", name, err)
				}
			}
			if verdict := tc.refused(err); verdict != nil {
				t.Fatalf("a %s client was not refused as expected: %v", name, verdict)
			}
			// No batch can arrive after this point, so there is nothing to wait
			// for. A TLS alert means that the listener's handshake failed, and
			// quic-go gives only a connection with a completed handshake to
			// Accept, where the transport first gets hold of it.
			if got := h.countIdentities(); got != start {
				t.Fatalf("a %s client delivered a batch to the handler: "+
					"mandatory mTLS is enforced only in the struct the config "+
					"builder returns, not on the live listener", name)
			}
		})
	}
}

// refusedByListener returns a check that an error is the given TLS alert, sent
// by the remote end.
func refusedByListener(alert quic.TransportErrorCode) func(error) error {
	const cryptoErrorBase = 0x100 // RFC 9001, Section 4.8
	want := cryptoErrorBase + alert
	return func(err error) error {
		var te *quic.TransportError
		if !errors.As(err, &te) || !te.Remote || te.ErrorCode != want {
			return fmt.Errorf("got %v, want the remote transport error %#x", err, uint64(want))
		}
		return nil
	}
}

// refusedByOwnTLSVersion checks that err is the local error of a client whose
// configuration allows no TLS version that QUIC can use. crypto/tls has no
// error value for it, and the alert code is the generic internal_error, so the
// text decides. A range that is empty even without QUIC gives the same text.
func refusedByOwnTLSVersion(err error) error {
	var te *quic.TransportError
	if !errors.As(err, &te) || te.Remote || !strings.Contains(te.Error(), "no supported versions") {
		return fmt.Errorf("got %v, want the client's own TLS version error", err)
	}
	return nil
}

// offeredTLSVersions returns the versions a client with cfg offers in the
// ClientHello of a TLS connection without QUIC, or none when it sends no
// ClientHello.
func offeredTLSVersions(t *testing.T, cfg *tls.Config) []uint16 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testDialTimeout)
	defer cancel()

	cfg = cfg.Clone()
	cfg.ServerName = "localhost" // quic-go takes it from the address it dials
	clientConn, serverConn := net.Pipe()
	defer func() { _ = serverConn.Close() }()
	clientDone := make(chan error, 1)
	go func() {
		err := tls.Client(clientConn, cfg).HandshakeContext(ctx)
		_ = clientConn.Close() // ends the server's read when no ClientHello was sent
		clientDone <- err
	}()

	var offered []uint16
	errSeen := errors.New("ClientHello seen")
	serverErr := tls.Server(serverConn, &tls.Config{
		MinVersion: tls.VersionTLS12,
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			offered = slices.Clone(hello.SupportedVersions)
			return nil, errSeen
		},
	}).HandshakeContext(ctx)
	clientErr := <-clientDone
	if !errors.Is(serverErr, errSeen) {
		t.Logf("no ClientHello: client error %v, server error %v", clientErr, serverErr)
	}
	return offered
}

// dialAndWriteFrame dials target with cfg and writes one well-formed message
// frame. The error names the step that failed. The connection is nil only when
// the dial failed. It stays open until the test ends: closing it right after
// the write could discard the frame before the listener reads it.
func dialAndWriteFrame(t *testing.T, cfg *tls.Config, target string) (*quic.Conn, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testDialTimeout)
	defer cancel()

	// quic-go's default handshake limits are shorter than testDialTimeout.
	conn, err := quic.DialAddr(ctx, target, cfg, &quic.Config{HandshakeIdleTimeout: testDialTimeout})
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}
	t.Cleanup(func() { _ = conn.CloseWithError(0, "test") })

	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		return conn, fmt.Errorf("open stream: %w", err)
	}
	defer func() { _ = stream.Close() }()

	batch := proto.MessageBatch{
		DeploymentID: 42,
		BinVer:       proto.WireVersion,
		Requests:     []proto.Message{{Type: proto.Heartbeat, ShardID: 1, From: 2, To: 1}},
	}
	payload := make([]byte, batch.Size())
	n, err := batch.MarshalTo(payload)
	if err != nil {
		return conn, fmt.Errorf("marshal batch: %w", err)
	}
	frame := make([]byte, FrameHeaderSize+n)
	written, err := MarshalFrame(frame, payload[:n], FlagNone)
	if err != nil {
		return conn, fmt.Errorf("marshal frame: %w", err)
	}
	if err := stream.SetWriteDeadline(time.Now().Add(testDialTimeout)); err != nil {
		return conn, fmt.Errorf("set write deadline: %w", err)
	}
	if _, err := stream.Write(frame[:written]); err != nil {
		return conn, fmt.Errorf("write frame: %w", err)
	}
	return conn, nil
}

func (h *identityCapturingHandler) countIdentities() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.identities)
}

func waitForCount(t *testing.T, h *identityCapturingHandler, want int, d time.Duration, msg string) {
	t.Helper()
	pollUntil(t, d, 10*time.Millisecond, msg, func() bool {
		return h.countIdentities() >= want
	})
}

// peerVisibleCloseError returns the CONNECTION_CLOSE the REMOTE end sent for a
// connection, which is the only place the reason phrase a peer actually
// receives can be read. quic-go cancels the connection context with the close
// error as its cause.
func peerVisibleCloseError(t *testing.T, conn *quic.Conn, timeout time.Duration) *quic.ApplicationError {
	t.Helper()
	select {
	case <-conn.Context().Done():
	case <-time.After(timeout):
		t.Fatal("the connection was never closed, so no close error is observable")
	}
	var appErr *quic.ApplicationError
	if !errors.As(context.Cause(conn.Context()), &appErr) {
		t.Fatalf("close cause = %v, want a *quic.ApplicationError",
			context.Cause(conn.Context()))
	}
	if !appErr.Remote {
		t.Fatalf("close error is LOCAL (%+v): this must be read from the side "+
			"that RECEIVED the close, or the reason phrase under test is the "+
			"one this process wrote to itself", appErr)
	}
	return appErr
}

// TestAuthorizationCloseReasonIsNotDisclosedToPeer pins that an authorization
// verdict is not written out to the peer in the CONNECTION_CLOSE reason phrase.
//
// The phrase travels verbatim — quic-go's PackApplicationClose copies
// ErrorMessage straight onto the wire, and only TLS-alert (crypto) closes have
// their reason stripped — so "peer certificate revoked" would be the readable answer
// to a question the peer should have to work for. The precise verdict is still
// logged locally at each close site; only the wire copy is removed.
//
// The numeric application error code is deliberately still distinct per verdict
// and is asserted, so this test also pins that the redaction did not go so far
// as to make a policy close indistinguishable from a resource limit.
func TestAuthorizationCloseReasonIsNotDisclosedToPeer(t *testing.T) {
	t.Run("revoked", func(t *testing.T) {
		t1, t2, cleanup := transportPairWithRevocation(t)
		defer cleanup()

		// t1 dials t2 and is the side that will publish the revocation, so the
		// peer-visible close is read from t2's INBOUND connection.
		outbound, err := t1.getConnection(t2.Addr().String(), "")
		if err != nil {
			t.Fatalf("getConnection: %v", err)
		}
		inbound, _ := awaitInboundConn(t, t2)

		certs := outbound.ConnectionState().TLS.PeerCertificates
		if len(certs) == 0 {
			t.Fatal("test setup: no peer certificate on an mTLS connection")
		}
		t1.revocationChecker.AddRevokedSerial(certs[0].SerialNumber.Text(16))
		t1.revokeCheckConnections()

		appErr := peerVisibleCloseError(t, inbound, 5*time.Second)
		if appErr.ErrorMessage != "" {
			t.Fatalf("the peer received the reason phrase %q for a revocation "+
				"close: the reason phrase is transmitted verbatim and tells an "+
				"attacker which of its certificates the cluster still accepts",
				appErr.ErrorMessage)
		}
		if appErr.ErrorCode != QUICErrRevoked {
			t.Fatalf("close code = %d, want QUICErrRevoked (%d)",
				appErr.ErrorCode, QUICErrRevoked)
		}
	})

	t.Run("removed-from-membership", func(t *testing.T) {
		receiver, sender, cleanup := inboundCertMatchPair(t)
		defer cleanup()

		sender.Send([]proto.Message{{Type: proto.Heartbeat, ShardID: 1, From: 2, To: 1}})
		awaitInboundConn(t, receiver)

		// The peer-visible side is the SENDER's outbound connection.
		outbound, err := sender.getConnection(receiver.Addr().String(), "")
		if err != nil {
			t.Fatalf("getConnection: %v", err)
		}

		if n := receiver.closeInboundFromPeer("localhost:9999"); n == 0 {
			t.Fatal("no inbound connection was closed, so no close error is " +
				"observable and the assertion below would be vacuous")
		}

		appErr := peerVisibleCloseError(t, outbound, 5*time.Second)
		if appErr.ErrorMessage != "" {
			t.Fatalf("the peer received the reason phrase %q for a membership "+
				"removal close, disclosing the verdict verbatim", appErr.ErrorMessage)
		}
		if appErr.ErrorCode != QUICErrPeerRemoved {
			t.Fatalf("close code = %d, want QUICErrPeerRemoved (%d)",
				appErr.ErrorCode, QUICErrPeerRemoved)
		}
	})
}
