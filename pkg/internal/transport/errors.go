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
	"errors"
	"fmt"
	"time"

	"github.com/quic-go/quic-go"
)

// Sentinel errors for transport operations. Each uses the "transport:"
// prefix for clear provenance in error chains. These are pre-allocated
// for zero-alloc hot path returns and use with errors.Is().
var (
	// ErrInvalidMagic is returned when the frame header magic bytes
	// do not match the expected 0x51 0x43 ("QC").
	ErrInvalidMagic = errors.New("transport: invalid magic bytes")

	// ErrUnsupportedVersion is returned when the version in the frame
	// header is not a member of the local frame window.
	ErrUnsupportedVersion = errors.New("transport: unsupported wire version")

	// ErrFrameTooLarge is returned when the frame payload length exceeds
	// MaxFrameSize (16MB).
	ErrFrameTooLarge = errors.New("transport: frame exceeds max size")

	// ErrUnknownFrameFlags is returned when a frame header on a message or
	// snapshot stream sets a flag bit other than FlagCompressed and
	// FlagSnapshot, FlagPeerProof included. The body of
	// such a frame would be parsed under a meaning the sender did not
	// intend, so the frame is refused rather than misread.
	ErrUnknownFrameFlags = errors.New("transport: frame header sets undefined flag bits")

	// ErrPeerVerification is matched by every *PeerVerificationError: a peer
	// refused by the peer-verification exchange (peerproof.go).
	ErrPeerVerification = errors.New("transport: peer verification failed")

	// ErrPeerHookConflict is returned for a Config that sets both
	// PeerVerifier and PeerAuthenticator: a connection runs one version of
	// the exchange, and a peer must not choose which.
	ErrPeerHookConflict = errors.New("transport: PeerVerifier and PeerAuthenticator are both set")

	// ErrPeerIdentityMismatch is returned when an inbound message batch
	// carries a DeploymentID other than the configured one.
	ErrPeerIdentityMismatch = errors.New("transport: peer identity mismatch")

	// ErrSnapshotNotAccepting marks a MessageHandler.AuthorizeSnapshot
	// refusal that is an ordinary shard state — the shard failed, or is
	// stopping — rather than an authorization failure. A leader retransmits
	// to such a replica as a matter of course, so the transport reports it
	// quietly and apart from unauthorized transfers.
	ErrSnapshotNotAccepting = errors.New("transport: shard is not accepting snapshots")

	// ErrDecompressedSizeLimitExceeded is returned when the declared
	// decompressed size exceeds MaxDecompressedSize, preventing
	// decompression bomb attacks.
	ErrDecompressedSizeLimitExceeded = errors.New("transport: decompressed size exceeds limit")

	// ErrDecompressionMismatch is returned when the actual decompressed
	// length differs from the declared length in the Snappy header.
	ErrDecompressionMismatch = errors.New("transport: decompression length mismatch")

	// ErrStreamClosed is returned when a send or dial finds the transport
	// stopped or stopping, or its stream's connection no longer pooled.
	ErrStreamClosed = errors.New("transport: stream closed")

	// ErrBufferTooSmall is returned when a buffer is too small to hold
	// the data being marshaled or unmarshaled.
	ErrBufferTooSmall = errors.New("transport: buffer too small")

	// ErrPayloadTooLarge is returned when WriteFrame or MarshalFrame
	// receives a payload larger than MaxFrameSize.
	ErrPayloadTooLarge = errors.New("transport: payload too large")

	// ErrMTLSConfigRequired is returned when MTLSConfig is nil. QUIC
	// transport requires mutual TLS authentication for all connections.
	// Self-signed and unauthenticated modes are not supported.
	ErrMTLSConfigRequired = errors.New("transport: MTLSConfig is required (mutual TLS is mandatory)")

	// ErrSharedPeerCertificate is the sentinel form of
	// SharedPeerCertificateError, for errors.Is() matching.
	ErrSharedPeerCertificate = errors.New("transport: local certificate covers peer addresses")

	// ErrPromiscuousPeerCertificate is the sentinel for
	// PromiscuousPeerCertificateError, for errors.Is() matching. It is the
	// receive-side counterpart of ErrSharedPeerCertificate: an inbound peer
	// whose certificate also covers this node's host holds a certificate taken
	// to cover every member's address, so the connection is refused.
	ErrPromiscuousPeerCertificate = errors.New("transport: peer certificate covers this node's address")

	// ErrNoLocalCertificate is returned when an operation needs this node's own
	// leaf certificate and it is unavailable. NewQUICTransport rejects an
	// unparsable leaf, so this only guards against a future construction path
	// that forgets to populate it — failing closed rather than skipping a
	// security precondition.
	ErrNoLocalCertificate = errors.New("transport: local leaf certificate unavailable")

	// ErrMTLSReload is the sentinel form of MTLSReloadError, for errors.Is()
	// matching: a ReloadMTLS was refused and the previous material stays in
	// use.
	ErrMTLSReload = errors.New("transport: mTLS reload refused")

	// ErrNodeIdentityChanged is the sentinel form of
	// NodeIdentityChangedError, for errors.Is() matching.
	ErrNodeIdentityChanged = errors.New("transport: reloaded certificate changes the node identity")

	// ErrNoRevAvailContradiction is the sentinel form of
	// NoRevAvailContradictionError, for errors.Is() matching.
	ErrNoRevAvailContradiction = errors.New("transport: peer certificate contradicts its noRevAvail extension")

	// ErrInvalidMaxStreamsPerConnection is returned when MaxStreamsPerConnection < 1.
	ErrInvalidMaxStreamsPerConnection = errors.New("transport: max streams per connection must be >= 1")

	// ErrCACertificateParse is returned when the CA certificate PEM cannot
	// be decoded or parsed, or holds no certificate usable as an issuer.
	// Used as a sentinel for errors.Is() matching
	// against CACertificateParseError.
	ErrCACertificateParse = errors.New("transport: CA certificate parse failed")

	// ErrSnapshotChunkWriteTimeout is the sentinel for
	// SnapshotChunkWriteTimeoutError. Returned when writing a snapshot
	// chunk fails for any reason: the per-chunk write deadline expiring
	// (a slow receiver or network stall) is one cause, the receiver
	// closing the connection or resetting the stream mid-transfer is
	// another. The wrapped stream error tells them apart.
	ErrSnapshotChunkWriteTimeout = errors.New("transport: snapshot chunk write deadline exceeded")
)

// Application-level QUIC error codes. QUIC reserves 0x00 for
// no-error and framework codes; application codes start at 0x01.
// Using named constants instead of raw 0 values makes CloseWithError
// calls self-documenting and enables protocol-level error diagnosis.
const (
	// QUICErrShutdown indicates a graceful transport shutdown. It also closes
	// an outbound that predates the peer's incarnation, and a connection that
	// ended during peer verification without a verdict on the peer.
	QUICErrShutdown quic.ApplicationErrorCode = 0x1

	// QUICErrConnLimitReached indicates the global connection limit was reached.
	// It is also the code when admission exits abnormally before any verdict.
	QUICErrConnLimitReached quic.ApplicationErrorCode = 0x2

	// QUICErrIPLimitReached indicates the per-IP connection limit was reached.
	QUICErrIPLimitReached quic.ApplicationErrorCode = 0x3

	// QUICErrDuplicateDial indicates a freshly dialed connection lost a
	// dial race: another dial to the same target already populated the
	// connection cache, so the loser is closed instead of leaking alive
	// on keep-alives outside the cache's bookkeeping.
	QUICErrDuplicateDial quic.ApplicationErrorCode = 0x4

	// QUICErrPromiscuousCert indicates the inbound peer's certificate also
	// covers this node's own host, so it cannot be told apart from any other
	// member. See refuseInboundPromiscuousCert.
	QUICErrPromiscuousCert quic.ApplicationErrorCode = 0x5

	// QUICErrRevoked is sent when a live connection's peer certificate is
	// found revoked (or unverifiable) by the periodic re-check, rather than at
	// handshake. See revokeCheckConnections.
	QUICErrRevoked quic.ApplicationErrorCode = 0x6

	// QUICErrInboundIdle is sent when an inbound connection is reclaimed for
	// having carried no frame for inboundIdleRetention. See
	// reapIdleInboundConns.
	QUICErrInboundIdle quic.ApplicationErrorCode = 0x7

	// QUICErrPeerRemoved is sent to the inbound half of a peer whose removal
	// from membership this node has committed. See closeInboundFromPeer.
	QUICErrPeerRemoved quic.ApplicationErrorCode = 0x8

	// QUICErrDialIdentity closes an outbound connection whose peer presents a
	// node identity membership does not bind to any replica routed to the
	// dialed address or is not a send's destination. See getConnection.
	QUICErrDialIdentity quic.ApplicationErrorCode = 0x9

	// QUICErrPeerProof closes a connection, from either end, whose
	// peer-verification exchange failed: no proof, a proof the hook refused,
	// a malformed proof frame, a hook error or a timeout. See
	// QUICTransport.verifyPeer.
	QUICErrPeerProof quic.ApplicationErrorCode = 0xA

	// QUICErrMemberClosed closes every connection, inbound, outbound, draining
	// or still in its peer-verification exchange, that presents the node
	// identity a CloseMember call names. The member stays a member: its next
	// connection runs the handshake and the peer proof again. Sent with the
	// redacted reason. See CloseMember.
	QUICErrMemberClosed quic.ApplicationErrorCode = 0xB
)

// closeReasonRedacted is the CONNECTION_CLOSE reason phrase used for every
// close whose cause is an authorization verdict on the peer itself:
// revocation, certificate policy, membership removal, dial identity, peer
// proof. CloseMember and the idle reclaim of an inbound connection use it too.
//
// The reason phrase is transmitted verbatim to the peer — quic-go's
// PackApplicationClose copies ErrorMessage straight onto the wire, and only
// TLS-alert (crypto) CONNECTION_CLOSE frames have their reason stripped, so a
// handshake-stage verdict never travels but every one of these post-handshake
// verdicts did. A prose phrase is the readable form of the verdict; a peer
// probing for which of its certificates the cluster still accepts got the
// answer written out for it. Every one of these closes logs its precise reason
// locally, which is where an operator diagnosing the cluster reads it.
//
// It is deliberately empty rather than a generic sentence: any phrase is
// something that can drift back into a description of the verdict, and it adds
// nothing the numeric application error code does not already carry. The code
// is still distinct per verdict (QUICErrRevoked / QUICErrPromiscuousCert /
// QUICErrPeerRemoved) — that is the protocol contract, and collapsing it would
// cost the peer the ability to tell a policy close from a resource limit — so
// this narrows the disclosure to its coarsest form rather than removing it.
const closeReasonRedacted = ""

// errMemberClosed is the cause of a dial whose connection CloseMember closed
// while its peer proof exchange ran. It is not a refusal and is not
// remembered: the next send dials again at once.
var errMemberClosed = errors.New("transport: connection closed by CloseMember before it was pooled")

// Stream-level QUIC error codes, sent in STOP_SENDING / RESET_STREAM frames
// via Stream.CancelRead / Stream.CancelWrite. These are distinct from the
// connection-level quic.ApplicationErrorCode values above.
const (
	// QUICStreamErrReceiverGone is sent via CancelRead when the receiver
	// abandons an inbound stream (frame error, budget exhaustion, snapshot
	// drop, shutdown). The STOP_SENDING it triggers makes the peer's next
	// Write on the stream fail fast and releases the stream's flow-control
	// credit, instead of letting the peer silently black-hole data into a
	// stream nobody drains.
	QUICStreamErrReceiverGone quic.StreamErrorCode = 0x1

	// QUICStreamErrFrameRejected is sent via CancelRead when the receiver
	// abandons an inbound stream because a frame on it was unacceptable
	// (bad magic, wrong wire version, foreign deployment, undecodable or
	// over-limit batch) rather than because the receiver or the connection
	// is gone.
	//
	// The distinction is what keeps a rejected frame from tearing the
	// connection down. Both cases surface at the sender as the same
	// *quic.StreamError from Write, so without a distinct code the sender
	// must assume the connection is dead: it closes and re-dials, retries the
	// identical unacceptable frame, and loops — a dial storm that also starves
	// the peer of the very data it is waiting for. Seeing this code, the
	// sender drops the batch and replaces only the stream (see
	// isPeerFrameRejection).
	QUICStreamErrFrameRejected quic.StreamErrorCode = 0x3

	// QUICStreamErrShutdown is sent via CancelWrite when the transport is
	// stopping while a snapshot chunk write is in flight. The RESET_STREAM
	// unblocks a Write that would otherwise hold Stop() hostage for up to
	// snapshotChunkWriteDeadline per chunk. It is also sent via CancelRead to
	// unblock an inbound snapshot read when the transport stops.
	QUICStreamErrShutdown quic.StreamErrorCode = 0x2
)

// FrameDecompressError wraps an underlying Snappy decode failure that
// occurred during transport frame decompression.
type FrameDecompressError struct {
	Err error
}

// Error returns a human-readable description of the frame decompression failure.
func (e *FrameDecompressError) Error() string {
	return fmt.Sprintf("transport: frame decompression failed: %v", e.Err)
}

// Unwrap returns the underlying error for errors.Is/As chain traversal.
func (e *FrameDecompressError) Unwrap() error {
	return e.Err
}

// Snapshot chunk sentinel errors for errors.Is() matching.
var (
	// ErrChunkFilepathTooLong is returned when a snapshot chunk's Filepath
	// exceeds the POSIX PATH_MAX limit.
	ErrChunkFilepathTooLong = errors.New("transport: snapshot chunk filepath too long")

	// ErrChunkDataTooLarge is returned when a snapshot chunk's Data payload
	// exceeds the maximum allowed size.
	ErrChunkDataTooLarge = errors.New("transport: snapshot chunk data too large")

	// ErrChunkDeploymentIDMismatch is returned when a snapshot chunk's
	// DeploymentID does not match the configured deployment.
	ErrChunkDeploymentIDMismatch = errors.New("transport: snapshot chunk deployment ID mismatch")

	// ErrChunkFilepathTraversal is returned when a snapshot chunk's Filepath
	// contains path traversal sequences.
	ErrChunkFilepathTraversal = errors.New("transport: snapshot chunk filepath contains path traversal")

	// ErrChunkHeaderMismatch is returned when a snapshot chunk's identity
	// fields (ShardID, Index, Epoch, From, or ReplicaID) do not match the
	// stream header that was used for authorization, epoch pinning and
	// resource accounting. Accepting such a
	// chunk could persist snapshot data under a barrier epoch that was
	// never pinned, letting a concurrent epoch purge strand an
	// undecryptable snapshot.
	ErrChunkHeaderMismatch = errors.New("transport: snapshot chunk does not match stream header")
)

// ChunkFilepathTooLongError is returned when a deserialized snapshot chunk
// has a Filepath exceeding the POSIX PATH_MAX (4096 bytes).
type ChunkFilepathTooLongError struct {
	ShardID uint64
	Length  int
	Max     int
}

// Error returns a human-readable description of the filepath violation.
func (e *ChunkFilepathTooLongError) Error() string {
	return fmt.Sprintf(
		"transport: snapshot chunk filepath too long for shard %d (%d bytes, max %d)",
		e.ShardID, e.Length, e.Max)
}

// Is reports whether target matches the sentinel ErrChunkFilepathTooLong.
func (e *ChunkFilepathTooLongError) Is(target error) bool {
	return target == ErrChunkFilepathTooLong
}

// ChunkDataTooLargeError is returned when a deserialized snapshot chunk's
// Data payload exceeds the maximum allowed size
// (proto.MaxSnapshotChunkDataLen, 8MB).
type ChunkDataTooLargeError struct {
	ShardID uint64
	Length  int
	Max     int
}

// Error returns a human-readable description of the data size violation.
func (e *ChunkDataTooLargeError) Error() string {
	return fmt.Sprintf(
		"transport: snapshot chunk data too large for shard %d (%d bytes, max %d)",
		e.ShardID, e.Length, e.Max)
}

// Is reports whether target matches the sentinel ErrChunkDataTooLarge.
func (e *ChunkDataTooLargeError) Is(target error) bool {
	return target == ErrChunkDataTooLarge
}

// ChunkDeploymentIDMismatchError is returned when a snapshot chunk's
// DeploymentID does not match the receiver's configured deployment ID.
type ChunkDeploymentIDMismatchError struct {
	ShardID  uint64
	Expected uint64
	Got      uint64
}

// Error returns a human-readable description of the mismatch.
func (e *ChunkDeploymentIDMismatchError) Error() string {
	return fmt.Sprintf(
		"transport: snapshot chunk deployment ID mismatch for shard %d (expected %d, got %d)",
		e.ShardID, e.Expected, e.Got)
}

// Is reports whether target matches the sentinel ErrChunkDeploymentIDMismatch.
func (e *ChunkDeploymentIDMismatchError) Is(target error) bool {
	return target == ErrChunkDeploymentIDMismatch
}

// ChunkFilepathTraversalError is returned when a deserialized snapshot chunk
// has a Filepath containing path traversal sequences (e.g. "..").
type ChunkFilepathTraversalError struct {
	ShardID  uint64
	Filepath string
}

// Error returns a human-readable description of the path traversal violation.
func (e *ChunkFilepathTraversalError) Error() string {
	return fmt.Sprintf(
		"transport: snapshot chunk filepath contains path traversal for shard %d",
		e.ShardID)
}

// Is reports whether target matches the sentinel ErrChunkFilepathTraversal.
func (e *ChunkFilepathTraversalError) Is(target error) bool {
	return target == ErrChunkFilepathTraversal
}

// ChunkHeaderMismatchError is returned when a deserialized snapshot chunk's
// ShardID, Index, Epoch, From, or ReplicaID differs from the stream's snapshot
// header. The header is the authority for authorization and epoch
// pinning, so every chunk must match it
// before any chunk data is retained.
type ChunkHeaderMismatchError struct {
	// Field names the mismatching chunk field ("shard_id", "index", "epoch",
	// "from", "replica_id").
	Field string
	// ChunkID identifies the offending chunk within the transfer.
	ChunkID uint64
	// HeaderValue is the value declared in the stream header.
	HeaderValue uint64
	// ChunkValue is the conflicting value carried by the chunk.
	ChunkValue uint64
}

// Error returns a human-readable description of the header mismatch.
func (e *ChunkHeaderMismatchError) Error() string {
	return fmt.Sprintf(
		"transport: snapshot chunk %d field %s does not match stream header (header %d, chunk %d)",
		e.ChunkID, e.Field, e.HeaderValue, e.ChunkValue)
}

// Is reports whether target matches the sentinel ErrChunkHeaderMismatch.
func (e *ChunkHeaderMismatchError) Is(target error) bool {
	return target == ErrChunkHeaderMismatch
}

// ErrEmptyDialHost is returned when a dial target has an empty host portion.
// Dialing with an empty host would verify the peer certificate against a
// hardcoded "localhost" ServerName, masking misconfiguration; we reject it.
var ErrEmptyDialHost = errors.New("transport: dial target has empty host")

// DialError is returned when a connection to a target is not made or not
// usable: an empty target host (ErrEmptyDialHost), a *DialIdentityError, a
// *PeerVerificationError, or a connection lost or closed during the peer
// proof. It wraps that cause and includes the target address. A target that
// net.ResolveUDPAddr refuses, such as one without a port, is returned as the
// resolver's own error, not as a DialError.
type DialError struct {
	Target string
	Err    error
}

// DialIdentityError reports a connection refused because the peer's verified
// node identity is not one membership binds to a replica routed to the dialed
// address, or not the replica a snapshot send was for (Config.ReplicaIdentity).
// Presented is empty when the peer offered no verified leaf, when the send had
// no bound destination identity, and when the cached stream belongs to a
// connection to another peer.
type DialIdentityError struct {
	Presented string
}

// FrameVersionError is the refusal, by ValidateFrameHeaderWindow and by the
// peer-proof frame reader, of a frame whose version byte is not a member of
// the local frame window. It names the
// version found and the window it was read against.
//
// errors.Is(err, ErrUnsupportedVersion) is true.
type FrameVersionError struct {
	// Found is the frame version byte the peer sent.
	Found byte
	// Current and Previous are the local frame window.
	Current, Previous byte
}

// Error names both sides' versions.
func (e *FrameVersionError) Error() string {
	return fmt.Sprintf("transport: frame version %d is outside the local frame window {current %d, previous %d}: %v",
		e.Found, e.Current, e.Previous, ErrUnsupportedVersion)
}

// Is reports whether target is ErrUnsupportedVersion.
func (e *FrameVersionError) Is(target error) bool {
	return target == ErrUnsupportedVersion
}

// PeerVerificationReason names why a peer-verification exchange refused a
// peer (peerproof.go).
type PeerVerificationReason uint8

const (
	// PeerVerificationNoProof means the peer sent no peer-proof frame, another
	// frame first, an empty proof or a malformed frame, or the stream ended
	// before the proof did. In the second version (peerauth.go) a request or
	// an authenticator is meant, here and below. It is also the reason when the proof stream cannot
	// be opened, accepted, read, written or closed.
	PeerVerificationNoProof PeerVerificationReason = iota + 1
	// PeerVerificationHookRefused means this node's hook refused the peer's proof.
	PeerVerificationHookRefused
	// PeerVerificationProveFailed means this node's hook returned an error, an
	// empty message or one over its limit when asked for one to send, or failed
	// to begin.
	PeerVerificationProveFailed
	// PeerVerificationProofTooLarge means the peer's proof frame declares a proof
	// longer than its limit: MaxPeerProofSize, or MaxPeerRequestSize and
	// MaxPeerAuthenticatorSize in the second version.
	PeerVerificationProofTooLarge
	// PeerVerificationUnknownVersion means the peer's proof frame carries a proof
	// version other than the one this node's hook speaks.
	PeerVerificationUnknownVersion
	// PeerVerificationTimedOut means the exchange did not finish within its bound.
	PeerVerificationTimedOut
	// PeerVerificationRefusedByPeer means the peer closed the connection with
	// QUICErrPeerProof.
	PeerVerificationRefusedByPeer
	// The value 8 is reserved: it named a removed reason, and the reasons after
	// it keep their numbers.
	_
	// PeerVerificationNoBinding means the connection's TLS state gives no
	// exporter value or no verified peer chain, or, in the second version,
	// names no local certificate.
	PeerVerificationNoBinding
)

// String returns the reason's name as logged and reported.
func (r PeerVerificationReason) String() string {
	switch r {
	case PeerVerificationNoProof:
		return "no proof"
	case PeerVerificationHookRefused:
		return "hook refused the proof"
	case PeerVerificationProveFailed:
		return "hook failed to prove"
	case PeerVerificationProofTooLarge:
		return "proof too large"
	case PeerVerificationUnknownVersion:
		return "unknown proof version"
	case PeerVerificationTimedOut:
		return "timed out"
	case PeerVerificationRefusedByPeer:
		return "refused by the peer"
	case PeerVerificationNoBinding:
		return "no exporter value or verified chain"
	default:
		return fmt.Sprintf("unknown reason %d", uint8(r))
	}
}

// PeerVerificationError is a peer refused by the peer-verification exchange
// on one connection. It matches ErrPeerVerification with errors.Is and
// unwraps to its cause (the hook's error, a frame error or an I/O error).
type PeerVerificationError struct {
	// Remote is the connection's remote address.
	Remote string
	// Inbound is true when this node accepted the connection, false when it
	// dialed it.
	Inbound bool
	// Reason names the step that refused the peer.
	Reason PeerVerificationReason
	// Err is the cause.
	Err error
}

// Error names the direction, the peer, the reason and the cause.
func (e *PeerVerificationError) Error() string {
	dir := "outbound"
	if e.Inbound {
		dir = "inbound"
	}
	return fmt.Sprintf("transport: peer verification of %s peer %s failed: %s: %v", dir, e.Remote, e.Reason, e.Err)
}

// Is reports whether target is ErrPeerVerification.
func (e *PeerVerificationError) Is(target error) bool {
	return target == ErrPeerVerification
}

// Unwrap returns the cause.
func (e *PeerVerificationError) Unwrap() error {
	return e.Err
}

// Error returns a human-readable description of the refusal.
func (e *DialIdentityError) Error() string {
	return fmt.Sprintf("transport: dialed peer presents node identity %q, which membership binds to no replica at this address", e.Presented)
}

// Error returns a human-readable description of the dial failure.
func (e *DialError) Error() string {
	return fmt.Sprintf("transport: dial %s failed: %v", e.Target, e.Err)
}

// Unwrap returns the underlying error for errors.Is/As chain traversal.
func (e *DialError) Unwrap() error {
	return e.Err
}

// CACertificateParseError is returned when the CA certificate PEM provided
// in MTLSConfig.CACert cannot be decoded, a DER block cannot be parsed as an
// X.509 certificate, or no certificate in it can act as an issuer. This is a
// fail-fast error at startup, and a refusal in ReloadMTLS, when
// RevocationConfig is non-nil, because OCSP/CRL checking requires a valid
// issuer certificate.
type CACertificateParseError struct {
	// Reason describes the failure mode (e.g., "PEM decode yielded no CERTIFICATE block").
	Reason string
	// Err is the underlying parse error, if any. Nil when no
	// CERTIFICATE block was decoded or no certificate can act as an issuer.
	Err error
}

// Error returns a human-readable description of the CA certificate parse failure.
func (e *CACertificateParseError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("transport: CA certificate parse failed: %s: %v", e.Reason, e.Err)
	}
	return fmt.Sprintf("transport: CA certificate parse failed: %s", e.Reason)
}

// Is reports whether target matches the sentinel ErrCACertificateParse.
func (e *CACertificateParseError) Is(target error) bool {
	return target == ErrCACertificateParse
}

// Unwrap returns the underlying error for errors.Is/As chain traversal.
func (e *CACertificateParseError) Unwrap() error {
	return e.Err
}

// SnapshotChunkWriteTimeoutError is returned when writing a snapshot chunk
// to a QUIC stream fails. Despite its name it wraps every chunk write
// failure, not only the per-chunk write deadline expiring: a receiver that
// closes the connection or resets the stream mid-transfer is reported as
// this type too. ShardID and ReplicaID name the target, ChunkID is the
// zero-based position of the failed chunk in the transfer, and Err (returned
// by Unwrap) is the stream error that says which failure it was. The
// snapshot send is aborted and the snapshotTracker slot is released so
// Stop() can proceed.
type SnapshotChunkWriteTimeoutError struct {
	ShardID   uint64
	ReplicaID uint64
	ChunkID   uint64
	Err       error
}

// Error returns a human-readable description of the failed chunk write.
// The text keeps its historical "deadline exceeded" wording; the wrapped
// error it ends with names the actual cause.
func (e *SnapshotChunkWriteTimeoutError) Error() string {
	return fmt.Sprintf(
		"transport: snapshot chunk write deadline exceeded for shard %d replica %d chunk %d: %v",
		e.ShardID, e.ReplicaID, e.ChunkID, e.Err)
}

// Is reports whether target matches the sentinel ErrSnapshotChunkWriteTimeout.
func (e *SnapshotChunkWriteTimeoutError) Is(target error) bool {
	return target == ErrSnapshotChunkWriteTimeout
}

// Unwrap returns the underlying error for errors.Is/As chain traversal.
func (e *SnapshotChunkWriteTimeoutError) Unwrap() error {
	return e.Err
}

// ErrInvalidShardID is the sentinel for InvalidShardIDError, which
// describes an inbound Raft message with ShardID == 0, never valid for a
// real shard.
var ErrInvalidShardID = errors.New("transport: invalid shard ID (zero)")

// InvalidShardIDError describes an inbound Raft message with a zero
// ShardID. The transport's receive path does not return it.
// Zero is reserved and never assigned to real shards, so
// a message with ShardID == 0 indicates corruption or a malicious peer.
// The receive path counts and drops the whole batch, with a rate-limited log,
// rather than closing the connection.
type InvalidShardIDError struct {
	From    uint64
	MsgType uint64
}

// Error returns a human-readable description of the invalid shard ID.
func (e *InvalidShardIDError) Error() string {
	return fmt.Sprintf(
		"transport: received message with ShardID=0 from replica %d (type %d)",
		e.From, e.MsgType,
	)
}

// Is reports whether target matches the sentinel ErrInvalidShardID.
func (e *InvalidShardIDError) Is(target error) bool {
	return target == ErrInvalidShardID
}

// TypeAssertionError is returned when a type assertion fails on data
// retrieved from interface{} sources. This indicates an internal
// programming error where the actual type does not match the expected type.
type TypeAssertionError struct {
	Context      string // description of where the assertion occurred
	ExpectedType string // the type that was expected
	ActualValue  any    // the actual value retrieved (may be nil)
}

// Error returns a human-readable description of the type assertion failure.
func (e *TypeAssertionError) Error() string {
	return fmt.Sprintf(
		"transport: type assertion failed in %s: expected %s, got %T",
		e.Context, e.ExpectedType, e.ActualValue,
	)
}

// WorkerPanicError records a panic recovered from a transport background
// goroutine. It captures the worker name, the recovered value, and the
// stack trace at the point of panic for diagnostic logging.
type WorkerPanicError struct {
	WorkerName string // identifies the goroutine (e.g., "sendQueueWorker", "connectionCleanup")
	Target     string // target address for per-target workers, empty otherwise
	Value      any    // the value passed to panic()
	Stack      []byte // runtime stack trace captured via debug.Stack()
}

// Error returns a human-readable description of the worker panic.
func (e *WorkerPanicError) Error() string {
	if e.Target != "" {
		return fmt.Sprintf(
			"transport: %s[%s] panicked: %v",
			e.WorkerName, e.Target, e.Value,
		)
	}
	return fmt.Sprintf(
		"transport: %s panicked: %v",
		e.WorkerName, e.Value,
	)
}

// ErrSnapshotMemoryBudgetExceeded is the sentinel for
// SnapshotMemoryBudgetExceededError. Returned when a snapshot
// receive's memory charge exceeds the configured memory budget, or a chunk does
// not fit in what remains of the host-global or the per-peer budget.
var ErrSnapshotMemoryBudgetExceeded = errors.New("transport: snapshot memory budget exceeded")

// ErrMessageRecvMemoryBudgetExceeded is returned when an inbound message frame
// would push total in-flight message-receive memory past MaxMessageReceiveMemory,
// or one connection's share of it past the per-connection limit. The offending
// frame is dropped and its stream kept; this
// bounds an OOM DoS where a peer opens many
// streams that each declare a large frame length and withhold the body.
var ErrMessageRecvMemoryBudgetExceeded = errors.New("transport: message receive memory budget exceeded")

// MaxMessageReceiveMemoryTooSmallError is returned by Config.Validate when
// MaxMessageReceiveMemory cannot hold one maximum-size frame. Minimum is that
// frame's receive charge (maxFrameCharge).
type MaxMessageReceiveMemoryTooSmallError struct {
	Configured int64
	Minimum    int64
}

// Error returns a human-readable description of the violation.
func (e *MaxMessageReceiveMemoryTooSmallError) Error() string {
	return fmt.Sprintf(
		"transport: max message receive memory %d is below minimum %d (one maximum-size frame)",
		e.Configured, e.Minimum)
}

// Is reports whether target matches the sentinel ErrInvalidMaxMessageReceiveMemory.
func (e *MaxMessageReceiveMemoryTooSmallError) Is(target error) bool {
	return target == ErrInvalidMaxMessageReceiveMemory
}

// ErrFrameDrainIncomplete is returned when a dropped frame's body could not be
// fully discarded. Unlike the budget error it is not retryable: the stream is
// desynchronised mid-frame, so the next "header" would be parsed out of
// undelivered payload. The caller must tear the stream down.
var ErrFrameDrainIncomplete = errors.New("transport: frame body drain incomplete; stream desynchronised")

// FrameDrainError carries the declared length and drained byte count of a
// frame body that could not be fully discarded.
type FrameDrainError struct {
	Declared uint32
	Drained  int64
	Err      error
}

// Error returns a human-readable description of the incomplete drain.
func (e *FrameDrainError) Error() string {
	return fmt.Sprintf("transport: drained %d of %d frame body bytes; stream desynchronised: %v",
		e.Drained, e.Declared, e.Err)
}

// Is reports whether target matches the sentinel ErrFrameDrainIncomplete.
func (e *FrameDrainError) Is(target error) bool {
	return target == ErrFrameDrainIncomplete
}

// Unwrap returns the underlying I/O error for errors.Is/As chain traversal.
func (e *FrameDrainError) Unwrap() error {
	return e.Err
}

// SnapshotMemoryBudgetExceededError is returned when the memory charged for a
// single snapshot receive exceeds the configured memory budget, or its next
// chunk does not fit in what remains of the host-global or the per-peer budget
// (see transferMemory).
// This prevents a malicious or misconfigured peer from causing unbounded
// memory growth on the receiver.
type SnapshotMemoryBudgetExceededError struct {
	// Accumulated is what this receive would hold of the budget that refused it,
	// the refused charge included.
	Accumulated int64
	// Budget is the budget that refused, host-global or per-peer.
	Budget int64
}

// Error returns a human-readable description of the budget violation.
func (e *SnapshotMemoryBudgetExceededError) Error() string {
	return fmt.Sprintf(
		"transport: snapshot memory budget exceeded: accumulated %d bytes, budget %d bytes",
		e.Accumulated, e.Budget,
	)
}

// Is reports whether target matches the sentinel ErrSnapshotMemoryBudgetExceeded.
func (e *SnapshotMemoryBudgetExceededError) Is(target error) bool {
	return target == ErrSnapshotMemoryBudgetExceeded
}

// Sentinels for inbound snapshot liveness and admission failures.
var (
	// ErrSnapshotTransferTimeout is returned when a single inbound snapshot
	// transfer exceeds the limit derived from its declared chunk count (see
	// transferLimit): at most maxSnapshotTransferDuration, or a fixed time for
	// each declared chunk when that is longer.
	ErrSnapshotTransferTimeout = errors.New("transport: snapshot transfer exceeded maximum duration")

	// ErrSnapshotProgressStalled is returned when an inbound snapshot
	// transfer falls below the minimum throughput over the last
	// snapshotProgressWindow. Without it the
	// per-frame read deadline is reset every iteration, so a peer trickling
	// bytes can hold a concurrency slot indefinitely.
	ErrSnapshotProgressStalled = errors.New("transport: snapshot transfer below minimum throughput")

	// ErrSnapshotZeroLengthFrameFlood is returned when an inbound snapshot
	// stream emits more than maxConsecutiveZeroLengthFrames consecutive
	// zero-length chunk frames. A legitimate sender produces none.
	ErrSnapshotZeroLengthFrameFlood = errors.New("transport: snapshot zero-length chunk frame flood")

	// ErrSnapshotHeaderLength is returned when a snapshot stream declares a
	// header length outside the accepted range.
	ErrSnapshotHeaderLength = errors.New("transport: snapshot header length out of range")

	// ErrSnapshotChunkCount is returned when a snapshot header declares more
	// chunks than the receiver admits: the protocol ceiling, lowered to what
	// the configured memory budget could hold.
	ErrSnapshotChunkCount = errors.New("transport: snapshot chunk count exceeds maximum")
)

// SnapshotTransferTimeoutError reports an inbound snapshot transfer aborted
// for exceeding the time its declared chunk count allows it, Limit here.
type SnapshotTransferTimeoutError struct {
	Elapsed       time.Duration
	Limit         time.Duration
	ReceivedBytes int64
}

// Error returns a human-readable description of the transfer timeout.
func (e *SnapshotTransferTimeoutError) Error() string {
	return fmt.Sprintf(
		"transport: snapshot transfer exceeded maximum duration (%s elapsed, limit %s, %d bytes received)",
		e.Elapsed, e.Limit, e.ReceivedBytes)
}

// Is reports whether target matches the sentinel ErrSnapshotTransferTimeout.
func (e *SnapshotTransferTimeoutError) Is(target error) bool {
	return target == ErrSnapshotTransferTimeout
}

// SnapshotProgressStalledError reports an inbound snapshot transfer aborted
// for moving less than MinBytesPerSec on average over the last
// snapshotProgressWindow. Elapsed is the length of that window, and
// ReceivedBytes what arrived in it, not in the whole transfer.
type SnapshotProgressStalledError struct {
	Elapsed        time.Duration
	ReceivedBytes  int64
	MinBytesPerSec int64
}

// Error returns a human-readable description of the stalled transfer.
func (e *SnapshotProgressStalledError) Error() string {
	return fmt.Sprintf(
		"transport: snapshot transfer below minimum throughput (%d bytes in %s, floor %d B/s)",
		e.ReceivedBytes, e.Elapsed, e.MinBytesPerSec)
}

// Is reports whether target matches the sentinel ErrSnapshotProgressStalled.
func (e *SnapshotProgressStalledError) Is(target error) bool {
	return target == ErrSnapshotProgressStalled
}

// ErrSnapshotSendRateTooLow is the sentinel for SnapshotSendRateTooLowError.
var ErrSnapshotSendRateTooLow = errors.New("transport: snapshot send rate too low")

// SnapshotSendRateTooLowError reports a snapshot that was not sent because
// Config.MaxSnapshotSendRate, Rate here, cannot pass one frame of it in
// 15 seconds, even with no other transfer. Every frame
// repeats the path and the membership of the snapshot, so a large membership
// makes the frame large. NeededRate is the least rate, in bytes per second,
// that sends this snapshot. ReplicaID is the receiving replica.
type SnapshotSendRateTooLowError struct {
	ShardID    uint64
	ReplicaID  uint64
	FrameBytes int64
	Rate       int64
	NeededRate int64
}

// Error returns a human-readable description with the rate that is needed.
func (e *SnapshotSendRateTooLowError) Error() string {
	return fmt.Sprintf(
		"transport: snapshot of shard %d for replica %d not sent: MaxSnapshotSendRate %d B/s is too low for its frames of %d bytes, set at least %d B/s",
		e.ShardID, e.ReplicaID, e.Rate, e.FrameBytes, e.NeededRate)
}

// Is reports whether target matches the sentinel ErrSnapshotSendRateTooLow.
func (e *SnapshotSendRateTooLowError) Is(target error) bool {
	return target == ErrSnapshotSendRateTooLow
}

// SnapshotZeroLengthFrameFloodError reports an inbound snapshot stream that
// emitted a run of zero-length chunk frames.
type SnapshotZeroLengthFrameFloodError struct {
	Count int
	Max   int
}

// Error returns a human-readable description of the zero-length frame flood.
func (e *SnapshotZeroLengthFrameFloodError) Error() string {
	return fmt.Sprintf(
		"transport: snapshot stream sent %d consecutive zero-length chunk frames (max %d)",
		e.Count, e.Max)
}

// Is reports whether target matches the sentinel ErrSnapshotZeroLengthFrameFlood.
func (e *SnapshotZeroLengthFrameFloodError) Is(target error) bool {
	return target == ErrSnapshotZeroLengthFrameFlood
}

// SnapshotHeaderLengthError reports a snapshot stream whose declared header
// length falls outside [SnapshotHeaderSize, maxSnapshotHeaderWireLen].
type SnapshotHeaderLengthError struct {
	Declared uint32
	Min      uint32
	Max      uint32
}

// Error returns a human-readable description of the header length violation.
func (e *SnapshotHeaderLengthError) Error() string {
	return fmt.Sprintf(
		"transport: snapshot header length %d out of range [%d, %d]",
		e.Declared, e.Min, e.Max)
}

// Is reports whether target matches the sentinel ErrSnapshotHeaderLength.
func (e *SnapshotHeaderLengthError) Is(target error) bool {
	return target == ErrSnapshotHeaderLength
}

// SnapshotChunkCountError reports a snapshot header declaring more chunks
// than the receiver accepts.
type SnapshotChunkCountError struct {
	Declared uint64
	Max      uint64
}

// Error returns a human-readable description of the chunk count violation.
func (e *SnapshotChunkCountError) Error() string {
	return fmt.Sprintf(
		"transport: snapshot header declares %d chunks (max %d)",
		e.Declared, e.Max)
}

// Is reports whether target matches the sentinel ErrSnapshotChunkCount.
func (e *SnapshotChunkCountError) Is(target error) bool {
	return target == ErrSnapshotChunkCount
}

// SharedPeerCertificateError reports that this node's own leaf certificate also
// covers one or more other member addresses of the cluster.
//
// Every address-scoped in-band decision — clearing a spoofed SourceAddress,
// permitting a peerEpoch mutation and the eviction of a live outbound, and
// learning a member's route from a SourceAddress — reduces to
// "is the claimed host present in the sender's verified certificate". A
// certificate that covers other members' hosts (a wildcard SAN, or one shared
// certificate carrying every node's SAN) makes that question answer yes for
// every peer address, so any single compromised replica can claim every
// other node's address. Per-node SANs are a hard deployment precondition, and
// this error is what enforces it at startup, at a config change and at a
// certificate reload.
type SharedPeerCertificateError struct {
	// SelfAddress is this node's own advertised Raft address.
	SelfAddress string
	// CoveredPeers are the other members' hosts this node's certificate also
	// covers, sorted for a deterministic message.
	CoveredPeers []string
}

// Error returns a human-readable description of the certificate overlap.
func (e *SharedPeerCertificateError) Error() string {
	return fmt.Sprintf(
		"transport: local certificate for %s also covers peer hosts %v; "+
			"per-node certificate SANs are required (a wildcard or shared "+
			"certificate lets any replica speak for every peer)",
		e.SelfAddress, e.CoveredPeers)
}

// Is reports whether target matches the sentinel ErrSharedPeerCertificate.
func (e *SharedPeerCertificateError) Is(target error) bool {
	return target == ErrSharedPeerCertificate
}

// MTLSReloadError reports that ReloadMTLS refused new mTLS material. Nothing
// was swapped: every handshake keeps using the material in force before the
// call. Err is the check that failed — ErrMTLSConfigRequired or
// ErrIncompleteMTLSConfig (material missing), ErrInvalidCertKeyPair (the
// leaf does not parse or its key does not match), ErrInvalidCACert (no
// certificate in the CA bundle), a *CACertificateParseError (revocation is
// enabled and the bundle does not parse or holds no issuer),
// ErrNoLocalCertificate (no leaf in force to compare with), a
// *NodeIdentityChangedError, or a *SharedPeerCertificateError. The last three
// are not checks NewQUICTransport runs.
type MTLSReloadError struct {
	Err error
}

// Error returns a human-readable description of the refused reload.
func (e *MTLSReloadError) Error() string {
	return fmt.Sprintf("transport: mTLS reload refused, previous material kept: %v", e.Err)
}

// Is reports whether target matches the sentinel ErrMTLSReload.
func (e *MTLSReloadError) Is(target error) bool {
	return target == ErrMTLSReload
}

// Unwrap returns the check that failed.
func (e *MTLSReloadError) Unwrap() error {
	return e.Err
}

// NodeIdentityChangedError reports a reloaded leaf whose public key differs
// from the one in force. The node identity is the SHA-256 of the leaf's
// SubjectPublicKeyInfo, and peers count this node's quorum-bearing messages
// only under the identity they committed for it, so a reload that changed it
// would lock this node out of every shard it serves. Renewing or re-issuing
// the certificate on the same keypair keeps the identity; a new keypair goes
// through a membership change that commits the new identity.
type NodeIdentityChangedError struct {
	// Current is the identity of the leaf in force.
	Current string
	// Reloaded is the identity of the refused leaf.
	Reloaded string
}

// Error returns a human-readable description of the identity change.
func (e *NodeIdentityChangedError) Error() string {
	return fmt.Sprintf("transport: reloaded certificate changes the node identity from %s to %s; "+
		"re-issue the certificate on the same keypair", e.Current, e.Reloaded)
}

// Is reports whether target matches the sentinel ErrNodeIdentityChanged.
func (e *NodeIdentityChangedError) Is(target error) bool {
	return target == ErrNodeIdentityChanged
}

// NoRevAvailContradictionError reports a certificate in a peer's verified chain
// that says it has no revocation information (noRevAvail, RFC 9608) and is also
// a CA certificate or names a place to get that information. RFC 9608 Section 3
// makes such a certificate invalid, so the handshake is refused. The remedy is
// to re-issue the certificate without one of the two.
type NoRevAvailContradictionError struct {
	// Serial is the serial number of the certificate in hexadecimal. It can
	// be that of an intermediate certificate.
	Serial string
	// Conflict names what contradicts noRevAvail, for example "CA flag" or
	// "OCSP location".
	Conflict string
}

// Error returns a human-readable description of the contradiction.
func (e *NoRevAvailContradictionError) Error() string {
	return fmt.Sprintf("transport: peer certificate with serial %s is invalid: "+
		"it has the noRevAvail extension and also: %s (RFC 9608 Section 3)", e.Serial, e.Conflict)
}

// Is reports whether target matches the sentinel ErrNoRevAvailContradiction.
func (e *NoRevAvailContradictionError) Is(target error) bool {
	return target == ErrNoRevAvailContradiction
}

// PromiscuousPeerCertificateError reports that an inbound peer's verified leaf
// certificate also covers this node's own host.
//
// It is the mirror image of SharedPeerCertificateError and the enforcing half
// of the same precondition. SharedPeerCertificateError is raised by the local
// node about its own certificate at startup and at config-change time — a
// misconfiguration detector an attacker simply declines to run. This one is
// raised on the receive path about a certificate the peer actually presented,
// which is why it, and not the startup check, is what stops a wildcard-cert
// holder from claiming another member's address.
type PromiscuousPeerCertificateError struct {
	// PeerAddress is the QUIC remote address the connection arrived from.
	PeerAddress string
	// SelfHost is this node's own canonical host, which the peer's leaf
	// should not have covered.
	SelfHost string
}

// Error returns a human-readable description of the overlap.
func (e *PromiscuousPeerCertificateError) Error() string {
	return fmt.Sprintf(
		"transport: peer %s presented a certificate that also covers this "+
			"node's host %s; per-node certificate SANs are required (a "+
			"wildcard or shared certificate lets its holder assert any "+
			"replica's identity)",
		e.PeerAddress, e.SelfHost)
}

// Is reports whether target matches the sentinel ErrPromiscuousPeerCertificate.
func (e *PromiscuousPeerCertificateError) Is(target error) bool {
	return target == ErrPromiscuousPeerCertificate
}
