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

package config

import (
	"crypto"
	"crypto/tls"
	"crypto/x509"
	"math"
	"net"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// Default values for TransportConfig fields.
const (
	DefaultStreamPoolSize             int    = 16
	DefaultMaxStreamPoolSize          int    = 256
	DefaultMaxSnapshotReceiveRate     int64  = 256 * 1024 * 1024 // 256 MB/s
	DefaultMaxConcurrentSnapshotRecv  int    = 4
	DefaultMaxSnapshotReceiveMemory   int64  = 1024 * 1024 * 1024 // 1 GB
	DefaultMaxDecompressedSize        uint32 = 16 * 1024 * 1024   // 16 MB (transport.MaxFrameSize)
	DefaultMessageReceiveBudgetFrames int    = 4
	DefaultMaxConnectionsPerIP        int    = 16
	DefaultMaxIncomingConnections     int    = 256
	DefaultSendBatchMaxSize           int    = 64 * 1024       // 64 KB
	DefaultUDPRecvBufSize             int    = 7 * 1024 * 1024 // 7 MB (within typical rmem_max)
	DefaultUDPSendBufSize             int    = 7 * 1024 * 1024 // 7 MB (within typical wmem_max)
	DefaultMaxStreamsPerConnection    int    = 256
	DefaultStreamReadIdleTimeout             = 30 * time.Second

	// MinMaxSnapshotReceiveRate is the smallest accepted non-zero value for
	// MaxSnapshotReceiveRate. Rates below this floor are rejected by Validate
	// because the receiver applies rate limiting by sleeping proportional to
	// chunk size: an absurdly low rate (e.g. a few bytes per second) would
	// compute a multi-day per-chunk sleep that holds the snapshot concurrency
	// semaphore and memory budget for the entire duration, stalling
	// availability. 64 KB/s is the slowest rate that keeps per-chunk sleeps
	// bounded to a sane range for typical multi-megabyte chunks.
	MinMaxSnapshotReceiveRate int64 = 64 * 1024 // 64 KB/s

	// MaxConcurrentSnapshotSends is how many snapshot transfers of one host
	// run at once, at most, when MaxSnapshotSendRate is set. They share the
	// rate evenly. Each of their frames has 15 seconds, half of
	// SnapshotChunkReadTimeout, so fewer run at once when a large membership
	// makes the frames larger than the rate passes in about two seconds. A
	// further transfer waits for its turn before it opens its stream. With no
	// rate set there is no such limit.
	MaxConcurrentSnapshotSends = 8

	// MinSnapshotSendChunkSize and MaxSnapshotSendChunkSize bound the frame
	// of one snapshot chunk when MaxSnapshotSendRate is set: between them it
	// is what the rate passes in one second. Every chunk repeats the path and
	// the membership of the snapshot, and a frame is at least twice as large
	// as these. It is also large enough that a receiver takes the number of
	// chunks, which makes a snapshot above 32 GiB need larger ones at the least
	// rate. With no rate set the data of every chunk but the last is
	// MaxSnapshotSendChunkSize.
	MinSnapshotSendChunkSize = 64 * 1024       // 64 KB
	MaxSnapshotSendChunkSize = 2 * 1024 * 1024 // 2 MB

	// SnapshotChunkReadTimeout is how long a receiver of a snapshot waits for
	// one chunk before it ends the transfer.
	SnapshotChunkReadTimeout = 30 * time.Second
)

// MTLSConfig holds the PEM-encoded certificate material for mutual TLS
// authentication. All QUIC transport connections require mTLS; there is
// no insecure fallback.
type MTLSConfig struct {
	// CACert is the PEM-encoded CA certificate used to verify peer certificates.
	CACert []byte

	// Cert is the PEM-encoded certificate for this node.
	Cert []byte

	// Key is the PEM-encoded private key for this node.
	Key []byte

	// Certificate, when non-nil, supplies a pre-built TLS certificate in place
	// of the PEM Cert/Key pair. Its PrivateKey may be a hardware-backed
	// crypto.Signer for a TPM/HSM-resident key that never leaves the device,
	// which cannot be expressed as PEM Key bytes. When set, Cert/Key may be
	// empty; CACert is still required for peer verification.
	Certificate *tls.Certificate
}

// RevocationConfig holds certificate revocation checking configuration.
// When set on TransportConfig, the transport installs a VerifyConnection
// callback that rejects revoked peer certificates at TLS handshake time.
// No TLS session is resumed between members, so every connection, a
// reconnect included, is a full handshake and is checked against the
// checker's current verdict. A peer whose certificate was revoked after its
// first handshake can therefore reconnect only until that verdict is renewed:
// a cached OCSP "good" is used for up to OCSPCacheSeconds (5 minutes by
// default), less if the response's NextUpdate comes first, and CRL files are
// reloaded from disk every CheckInterval, without a restart.
type RevocationConfig struct {
	// CRLPaths are file paths to PEM-encoded CRL files. These files are
	// watched for content changes on each CheckInterval tick using
	// SHA-256 hash comparison (no filesystem watcher dependency).
	CRLPaths []string

	// OCSPResponderURL is the URL of an OCSP responder for online
	// certificate status checks. When empty, OCSP checking is disabled
	// and only CRL checking is used.
	OCSPResponderURL string

	// OCSPCacheSeconds controls how long OCSP responses are cached to
	// avoid per-handshake HTTP requests. Default: 300 (5 minutes).
	OCSPCacheSeconds int

	// OCSPTimeoutSeconds is the HTTP timeout for OCSP responder
	// requests. Default: 5.
	OCSPTimeoutSeconds int

	// CheckInterval controls how often CRL files are reloaded from
	// disk. Default: 60s.
	CheckInterval time.Duration

	// Mode determines the revocation checking strategy:
	//   "crl"  - CRL files only
	//   "ocsp" - OCSP responder only
	//   "both" - consults both sources; revoked by EITHER is revoked
	//   "any"  - either CRL or OCSP confirms revocation (default)
	// Any other value is rejected by Validate; a typo must not silently
	// select the default strategy.
	Mode string

	// AllowSoftFail, when true, admits a peer whose revocation status cannot be
	// determined (OCSP responder unreachable, CRL stale/unreadable, or no
	// revocation source configured). The default (false) FAILS CLOSED: for an
	// intra-cluster mTLS control where the operator owns the CA and responder,
	// revocation is the only mechanism to evict a compromised-but-unexpired
	// certificate, so an unknown status must reject rather than admit — an
	// attacker who got a node revoked could otherwise keep connecting by making
	// the responder appear unreachable. Set this only when the availability
	// tradeoff is understood. A definitive "revoked" verdict always rejects
	// regardless of this flag.
	AllowSoftFail bool

	// OnCertRevoked is called when a certificate is found to be revoked
	// during a TLS handshake. The serial number is passed as a lowercase
	// hex string. May be nil.
	OnCertRevoked func(serial string)
}

// AdmissionCheck decides which addresses may start a TLS handshake with this
// host. It is an address filter and no authentication: a sender can write any
// source address, and the transport does not validate the address before it
// asks. Every admitted connection still passes mTLS and every later check.
type AdmissionCheck interface {
	// AdmitConnection is asked about a new inbound connection before its TLS
	// handshake starts. Nil lets the handshake start; an error refuses the
	// connection with the QUIC error CONNECTION_REFUSED and no handshake. The
	// error's text is not sent and not logged. A panic or runtime.Goexit
	// refuses the connection too, and is logged at a limited rate. It is not
	// asked about connections this host dials.
	//
	// remote is the address the packet came from, a *net.UDPAddr. A member
	// dials from the UDP socket it listens on, so without address translation
	// in between it is that member's listen address.
	//
	// The transport makes one call at a time and accepts no other new
	// connection until it returns; the packets of new connections wait in a
	// bounded queue and are dropped when it is full. Stopping the transport
	// waits for it too. So it must return fast and do no I/O. Established
	// connections do not wait for it. It can be called before NewHost has
	// returned, and more than once for one attempt to connect: a refusal is
	// not remembered, and each further packet that would start the connection
	// is asked about again. A value shared by several hosts must be safe for
	// concurrent use.
	AdmitConnection(remote net.Addr) error
}

// TransportConfig exposes transport-layer tuning parameters. All fields
// have documented defaults and a zero-value TransportConfig is valid
// after calling SetDefaults.
type TransportConfig struct {
	// MTLSConfig holds the mTLS certificate material. Required when
	// transport is enabled (the default). Must contain valid PEM-encoded
	// CACert, Cert, and Key.
	MTLSConfig *MTLSConfig

	// RevocationConfig holds optional certificate revocation checking
	// configuration. When non-nil, CRL and/or OCSP checking is enabled
	// with hot-reload support. See RevocationConfig for details.
	RevocationConfig *RevocationConfig
	// StreamPoolSize is the number of QUIC streams per connection for
	// multiplexing shard traffic. Default: 16.
	StreamPoolSize int

	// MaxStreamPoolSize is the upper bound for StreamPoolSize. Default: 256.
	//
	// There is no auto-scaling. The pool is fixed at StreamPoolSize for the
	// lifetime of the connection -- streamIndexFor reads it as a constant --
	// and this field exists only so Validate can reject a StreamPoolSize
	// above it.
	MaxStreamPoolSize int

	// MaxSnapshotReceiveRate is the target inbound snapshot bandwidth in
	// bytes per second for each snapshot transfer, not for each connection.
	// The receiver waits after each chunk to hold it, at most 5 seconds per
	// chunk, so a transfer of large chunks can run faster than a low rate.
	// Transfers are limited one by one, so the total inbound rate can reach
	// this value times MaxConcurrentSnapshotReceives. Default: 256 MB/s.
	//
	// The receiver paces each inbound transfer, on its own stream, by
	// sleeping after each chunk for the chunk's length at this rate. One
	// sleep is capped at 5s and the time cut off is not made up, so at a
	// rate too low to take one chunk in 5s the transfer runs faster than
	// this rate. The rate also sizes the whole transfer's deadline (16 times
	// the declared chunks at their largest size at this rate, plus a grace
	// period, kept between 5 minutes and 1 hour); a lower rate allows a
	// longer transfer.
	MaxSnapshotReceiveRate int64

	// MaxSnapshotSendRate is what this host sends in snapshots, in bytes per
	// second, over all transfers that run at once. The transfers share it
	// evenly. At most MaxConcurrentSnapshotSends run at once, and fewer with
	// a large membership; a further one waits for its turn. Votes, heartbeats
	// and log entries are neither counted nor delayed. Zero, the default, is
	// no limit. A rate must be at least MinMaxSnapshotReceiveRate (64 KB/s).
	//
	// Every chunk repeats the path and the membership of the snapshot. A
	// snapshot for which these are so large that the rate does not pass one
	// frame in 15 seconds is not sent; the log names the rate it needs. At
	// 64 KB/s that is a frame of more than 960 KiB, which takes a path and a
	// membership of more than 480 KiB, about 1800 members with addresses of
	// 256 bytes.
	//
	// Set it only when every host that receives snapshots from this one runs
	// a release that has this field: an older receiver allows a transfer less
	// time than a low rate needs.
	MaxSnapshotSendRate int64

	// MaxConcurrentSnapshotReceives is the maximum number of concurrent
	// inbound snapshot streams. Default: 4.
	MaxConcurrentSnapshotReceives int

	// MaxSnapshotReceiveMemory is the total bytes allowed for in-flight
	// snapshot receives across all connections. A receiver holds every chunk
	// of an inbound snapshot in memory until the transfer ends, so this budget
	// bounds the largest snapshot a peer can send, not only how many arrive
	// at once.
	//
	// One peer gets at most ceil(n/2) of the n MaxConcurrentSnapshotReceives
	// slots and the same share of this budget: ceil(n/2)/n of it, 512 MiB at
	// the defaults (1 GiB, n = 4). A snapshot larger than its sender's share
	// is refused on every attempt, and a follower that needs it never catches
	// up; the receiver logs "per-peer receive memory budget exhausted". Size
	// the budget to at least the largest snapshot (Config.MaxSnapshotSize,
	// 4 GiB by default) times n/ceil(n/2), about twice the largest snapshot,
	// plus the encoded length of its membership and of the path and record of
	// each of its files, which are kept once.
	//
	// Beside the budget each transfer can use an allowance and a reserve. The
	// allowance is one sixty-fourth of the data of the same transfer and takes
	// the fixed records of its chunks; records beyond it count against the
	// budget. The reserve is a fixed 4.79 MiB for each of
	// MaxConcurrentSnapshotReceives: the window a frame is read through, what
	// the largest membership takes in memory beyond its encoded length, and
	// the first records. No transfer can use up either of another.
	//
	// 0 uses the default. A value above 0 must be at least the memory one
	// largest legal chunk needs (proto.MaxSnapshotChunkDataLen, 8 MiB, plus
	// 64 KiB); Validate refuses a smaller one, which cannot hold one chunk of
	// the largest legal size. A host with a smaller value must raise it even
	// if its snapshots were small enough so far.
	// Default: 1 GB.
	MaxSnapshotReceiveMemory int64

	// MaxMessageReceiveMemory is the total bytes allowed for in-flight inbound
	// message-frame payload buffers across all connections and streams. It
	// bounds an OOM DoS where a peer opens many streams that each declare a
	// large frame length and withhold the body.
	//
	// Each frame is charged at proto.MaxDecodeMemoryFactor times its wire
	// length plus its decompression delta (proto.FrameDecodeCharge), so the
	// budget bounds decoded heap. One maximum-size frame is charged 128 MB
	// (16 MB x 8). Zero selects the default, MessageReceiveBudgetFrames such
	// charges: 512 MB at the defaults. An explicit value wins over the
	// derivation, and Validate rejects one below a single maximum-size frame's
	// charge with *MaxMessageReceiveMemoryTooSmallError. One peer may hold at
	// most a quarter of the budget, and never less than one maximum-size frame.
	//
	// It bounds APPLICATION frame buffers only. QUIC additionally buffers
	// received bytes before the application reads them, up to
	// MaxIncomingConnections * the per-connection QUIC receive window; that
	// window is derived from this value, so the total inbound receive
	// footprint is this budget PLUS the QUIC-level windows.
	MaxMessageReceiveMemory int64

	// MessageReceiveBudgetFrames is the number of maximum-size frames the
	// default MaxMessageReceiveMemory admits at once. It sizes the default in
	// the unit the receive path charges, so the default follows the frame size
	// and the decode factor instead of drifting from them. Ignored when
	// MaxMessageReceiveMemory is set. Default: 4.
	MessageReceiveBudgetFrames int

	// MaxDecompressedSize is the maximum allowed size after Snappy
	// decompression. It must equal DefaultMaxDecompressedSize, which is the
	// transport's MaxFrameSize; zero selects that value.
	//
	// It is the receiving half of the wire contract rather than a local
	// tunable. The send path admits messages against MaxFrameSize, a
	// compile-time constant, so a replica configured below it rejects frames
	// every other node considers valid. The sender treats such a rejection as
	// a frame-level failure and keeps the connection (so a wire-version
	// mismatch cannot become a dial storm), which leaves the misconfigured
	// replica silently unable to replicate. Validate rejects the value instead.
	MaxDecompressedSize uint32

	// MaxConnectionsPerIP is the maximum number of QUIC connections
	// allowed from a single source IP. Default: 16.
	MaxConnectionsPerIP int

	// MaxIncomingConnections is the total number of concurrent inbound
	// QUIC connections. Default: 256.
	MaxIncomingConnections int

	// MaxStreamsPerConnection is the maximum number of concurrent
	// stream-processing goroutines per inbound QUIC connection. Since an
	// idle stream on a live connection is kept open (see
	// StreamReadIdleTimeout), each accepted stream holds one goroutine and
	// one slot of this budget until its connection closes; the worst-case
	// goroutine count is MaxIncomingConnections * MaxStreamsPerConnection.
	// Default: 256.
	MaxStreamsPerConnection int

	// StreamReadIdleTimeout bounds how long an inbound stream read waits
	// at a clean frame boundary before re-checking its connection's
	// liveness. It is NOT a stream lifetime: an idle stream on a live
	// connection is kept open across re-checks (replication streams sit
	// idle between bursts while heartbeats keep the connection alive).
	// Only a dead connection or a half-delivered frame stall ends a
	// stream. Default: 30s.
	StreamReadIdleTimeout time.Duration

	// SendBatchMaxSize is the initial capacity in bytes (plus the frame
	// header) of each pooled send buffer. It is a sizing hint only: it does
	// not trigger a flush or cap a batch, and a batch that encodes larger
	// gets a buffer of the size it needs. Default: 64 KB.
	SendBatchMaxSize int

	// UDPRecvBufSize is the SO_RCVBUF size for the UDP socket. Larger
	// buffers prevent packet drops under burst traffic, especially in
	// multi-node clusters where many QUIC connections share the same
	// socket. Default: 7 MB; SetDefaults replaces 0 with it. A negative
	// value makes go-quicraft set nothing, but quic-go still tries to raise
	// a small buffer itself. Linux cuts a request above net.core.rmem_max
	// to that maximum and reports no error.
	UDPRecvBufSize int

	// UDPSendBufSize is the SO_SNDBUF size for the UDP socket. Larger
	// buffers allow more outbound packets to be queued before blocking.
	// Default: 7 MB; SetDefaults replaces 0 with it. A negative value makes
	// go-quicraft set nothing, but quic-go still tries to raise a small
	// buffer itself. Linux cuts a request above net.core.wmem_max to that
	// maximum and reports no error.
	UDPSendBufSize int

	// DisableCompression disables Snappy compression on the transport
	// wire. By default, non-heartbeat messages are Snappy-compressed
	// when the compressed payload is smaller than the original. Set
	// this to true for localhost benchmarks where compression adds CPU
	// overhead without bandwidth savings, or when comparing against
	// systems that do not compress transport messages.
	DisableCompression bool

	// AdmissionCheck, when set, is asked for every new inbound connection
	// before its TLS handshake starts; an error refuses the connection with
	// no handshake. See AdmissionCheck for the contract. Nil, the default,
	// admits every address to the handshake. Set a pointer, or another
	// comparable type: comparing two TransportConfig values with == panics
	// when both hold the same non-comparable type here. It has no effect
	// when the transport is disabled.
	AdmissionCheck AdmissionCheck

	// TransportDisabled indicates that the transport layer is not used.
	// When true, MTLSConfig validation is skipped because no QUIC
	// connections will be established. WithoutTransport() sets this
	// internally, but the field is exported and honoured when set directly.
	//
	// NewHost gates transport creation on
	// (WithoutTransport() || TransportConfig.TransportDisabled), so setting
	// this field directly both skips mTLS validation AND prevents the QUIC
	// transport from being constructed — the same effect as the
	// WithoutTransport() host option. The two are kept in lockstep on
	// purpose: skipping the mTLS check without also disabling the transport
	// would be exactly backwards.
	TransportDisabled bool
}

// snapshotChunkReceiveAllowance is the memory one snapshot chunk needs beyond
// its Data payload: the chunk's frame header and fixed fields, the longest
// file path it may name (4 KiB) and the retained struct header the receiver
// charges. 64 KiB covers all of them with room to spare.
const snapshotChunkReceiveAllowance int64 = 64 * 1024

// minSnapshotReceiveMemory is the smallest non-zero MaxSnapshotReceiveMemory
// Validate accepts: the memory one chunk of the largest legal size
// (proto.MaxSnapshotChunkDataLen, 8 MiB) needs. The receiver refuses a chunk
// its budget cannot hold, so a smaller budget cannot hold such a chunk, and a
// host with a smaller value must raise it even if its snapshots were small
// enough so far. The transport package tests that this floor is at or above
// the receiver's own largest-chunk charge.
const minSnapshotReceiveMemory = int64(proto.MaxSnapshotChunkDataLen) + snapshotChunkReceiveAllowance

// SetDefaults fills zero-valued fields with their documented defaults.
func (tc *TransportConfig) SetDefaults() {
	if tc.StreamPoolSize == 0 {
		tc.StreamPoolSize = DefaultStreamPoolSize
	}
	if tc.MaxStreamPoolSize == 0 {
		tc.MaxStreamPoolSize = DefaultMaxStreamPoolSize
	}
	if tc.MaxSnapshotReceiveRate == 0 {
		tc.MaxSnapshotReceiveRate = DefaultMaxSnapshotReceiveRate
	}
	if tc.MaxConcurrentSnapshotReceives == 0 {
		tc.MaxConcurrentSnapshotReceives = DefaultMaxConcurrentSnapshotRecv
	}
	if tc.MaxSnapshotReceiveMemory == 0 {
		tc.MaxSnapshotReceiveMemory = DefaultMaxSnapshotReceiveMemory
	}
	if tc.MaxDecompressedSize == 0 {
		tc.MaxDecompressedSize = DefaultMaxDecompressedSize
	}
	if tc.MessageReceiveBudgetFrames == 0 {
		tc.MessageReceiveBudgetFrames = DefaultMessageReceiveBudgetFrames
	}
	// Derived after MaxDecompressedSize, which the frame charge depends on. A
	// frame count the budget cannot represent is left for Validate to report.
	if tc.MaxMessageReceiveMemory == 0 && tc.messageReceiveBudgetFramesFit() {
		tc.MaxMessageReceiveMemory = int64(tc.MessageReceiveBudgetFrames) * tc.maxFrameReceiveCharge()
	}
	if tc.MaxConnectionsPerIP == 0 {
		tc.MaxConnectionsPerIP = DefaultMaxConnectionsPerIP
	}
	if tc.MaxIncomingConnections == 0 {
		tc.MaxIncomingConnections = DefaultMaxIncomingConnections
	}
	if tc.SendBatchMaxSize == 0 {
		tc.SendBatchMaxSize = DefaultSendBatchMaxSize
	}
	if tc.UDPRecvBufSize == 0 {
		tc.UDPRecvBufSize = DefaultUDPRecvBufSize
	}
	if tc.UDPSendBufSize == 0 {
		tc.UDPSendBufSize = DefaultUDPSendBufSize
	}
	if tc.MaxStreamsPerConnection == 0 {
		tc.MaxStreamsPerConnection = DefaultMaxStreamsPerConnection
	}
	if tc.StreamReadIdleTimeout == 0 {
		tc.StreamReadIdleTimeout = DefaultStreamReadIdleTimeout
	}
}

// Validate checks all transport configuration constraints. Returns a
// *ValidationError describing the first violated rule, or nil
// if the configuration is valid.
//
// The three groups are checked in a FIXED order — limits, then mTLS material,
// then revocation — because callers and tests observe the FIRST violated rule.
func (tc *TransportConfig) Validate() error {
	if err := tc.validateLimits(); err != nil {
		return err
	}
	if err := tc.validateMTLS(); err != nil {
		return err
	}
	return tc.validateRevocation()
}

// validateLimits checks the numeric transport limits.
func (tc *TransportConfig) validateLimits() error {
	if tc.StreamPoolSize < 1 {
		return newValidationError("TransportConfig.StreamPoolSize", "must be >= 1")
	}
	if tc.MaxStreamPoolSize < tc.StreamPoolSize {
		return newValidationError("TransportConfig.MaxStreamPoolSize",
			"must be >= StreamPoolSize")
	}
	if tc.MaxSnapshotReceiveRate < 0 {
		return newValidationError("TransportConfig.MaxSnapshotReceiveRate",
			"must be >= 0")
	}
	// A non-zero rate below the floor would make the receiver's
	// proportional-sleep rate limiter compute multi-day per-chunk sleeps,
	// holding the snapshot semaphore and memory budget and stalling
	// availability. Zero is accepted (SetDefaults supplies the default).
	if tc.MaxSnapshotReceiveRate > 0 && tc.MaxSnapshotReceiveRate < MinMaxSnapshotReceiveRate {
		return newValidationError("TransportConfig.MaxSnapshotReceiveRate",
			"must be 0 (use default) or >= 64 KB/s")
	}
	if tc.MaxSnapshotSendRate < 0 {
		return newValidationError("TransportConfig.MaxSnapshotSendRate",
			"must be >= 0")
	}
	// Below the least rate a frame takes longer than its receiver waits for
	// it when MaxConcurrentSnapshotSends transfers share the rate, so no
	// snapshot would ever arrive.
	if tc.MaxSnapshotSendRate > 0 && tc.MaxSnapshotSendRate < MinMaxSnapshotReceiveRate {
		return newValidationError("TransportConfig.MaxSnapshotSendRate",
			"must be 0 (no limit) or >= 64 KB/s")
	}
	if tc.MaxConcurrentSnapshotReceives < 1 {
		return newValidationError("TransportConfig.MaxConcurrentSnapshotReceives",
			"must be >= 1")
	}
	if tc.MaxSnapshotReceiveMemory < 0 {
		return newValidationError("TransportConfig.MaxSnapshotReceiveMemory",
			"must be >= 0")
	}
	if tc.MaxSnapshotReceiveMemory > 0 && tc.MaxSnapshotReceiveMemory < minSnapshotReceiveMemory {
		return newValidationError("TransportConfig.MaxSnapshotReceiveMemory",
			"must be 0 (use default) or at least the memory one largest snapshot "+
				"chunk needs (proto.MaxSnapshotChunkDataLen, 8 MiB, plus 64 KiB): a "+
				"smaller budget cannot hold one chunk of the largest legal size; "+
				"raise it even if snapshots were small enough so far")
	}
	if tc.MaxDecompressedSize != DefaultMaxDecompressedSize {
		return newValidationError("TransportConfig.MaxDecompressedSize",
			"must equal DefaultMaxDecompressedSize (the transport frame size): "+
				"the send path admits frames against that constant, so a lower "+
				"value silently rejects frames every peer considers valid and "+
				"stops replication to this node")
	}
	if err := tc.validateMessageReceiveBudget(); err != nil {
		return err
	}
	if tc.MaxConnectionsPerIP < 1 {
		return newValidationError("TransportConfig.MaxConnectionsPerIP",
			"must be >= 1")
	}
	if tc.MaxIncomingConnections < 1 {
		return newValidationError("TransportConfig.MaxIncomingConnections",
			"must be >= 1")
	}
	if tc.SendBatchMaxSize < 1 {
		return newValidationError("TransportConfig.SendBatchMaxSize",
			"must be >= 1")
	}
	if tc.MaxStreamsPerConnection < 1 {
		return newValidationError("TransportConfig.MaxStreamsPerConnection",
			"must be >= 1")
	}
	if tc.StreamReadIdleTimeout < 0 {
		return newValidationError("TransportConfig.StreamReadIdleTimeout",
			"must be >= 0 (0 uses the default)")
	}
	return nil
}

// maxFrameReceiveCharge returns what one maximum-size frame reserves against
// the message-receive budget: proto.FrameDecodeCharge at the transport frame
// size and MaxDecompressedSize, the same composition the receive path charges
// a frame. DefaultMaxDecompressedSize is the transport frame size; the
// transport package asserts the two equal at compile time.
func (tc *TransportConfig) maxFrameReceiveCharge() int64 {
	return proto.FrameDecodeCharge(int64(DefaultMaxDecompressedSize), int64(tc.MaxDecompressedSize))
}

// messageReceiveBudgetFramesFit reports whether MessageReceiveBudgetFrames
// maximum-frame charges are representable as a budget.
func (tc *TransportConfig) messageReceiveBudgetFramesFit() bool {
	return tc.MessageReceiveBudgetFrames >= 0 &&
		int64(tc.MessageReceiveBudgetFrames) <= math.MaxInt64/tc.maxFrameReceiveCharge()
}

// validateMessageReceiveBudget checks the message-receive budget and the
// frame count its default is derived from. Zero for either is accepted:
// SetDefaults supplies it.
func (tc *TransportConfig) validateMessageReceiveBudget() error {
	if !tc.messageReceiveBudgetFramesFit() {
		return newValidationError("TransportConfig.MessageReceiveBudgetFrames",
			"must be >= 0 (0 uses the default) and small enough that that many "+
				"maximum-size frame charges fit in an int64 budget")
	}
	if tc.MaxMessageReceiveMemory < 0 {
		return newValidationError("TransportConfig.MaxMessageReceiveMemory",
			"must be >= 0")
	}
	if minimum := tc.maxFrameReceiveCharge(); tc.MaxMessageReceiveMemory > 0 && tc.MaxMessageReceiveMemory < minimum {
		return &MaxMessageReceiveMemoryTooSmallError{
			Configured: tc.MaxMessageReceiveMemory,
			Minimum:    minimum,
		}
	}
	return nil
}

// validateMTLS checks the mandatory mTLS material.
//
// When transport is enabled, MTLSConfig must be provided. All QUIC connections
// require mTLS; there is no insecure fallback. When TransportDisabled is true
// (set by WithoutTransport()), this validation is skipped.
func (tc *TransportConfig) validateMTLS() error {
	if !tc.TransportDisabled {
		if tc.MTLSConfig == nil {
			return &MTLSConfigRequiredError{}
		}
		// mTLS is mandatory (no insecure fallback), so empty/invalid cert
		// material must be rejected at the config boundary rather than
		// surfacing as an opaque handshake error at runtime.
		mtls := tc.MTLSConfig
		if len(mtls.CACert) == 0 {
			return newValidationError("TransportConfig.MTLSConfig.CACert", "must be a non-empty PEM CA certificate")
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(mtls.CACert) {
			return newValidationError("TransportConfig.MTLSConfig.CACert", "no valid PEM certificate found")
		}
		// The node leaf comes from EITHER a pre-built Certificate (e.g. a
		// hardware-signer-backed key) OR the PEM Cert/Key pair. Reject only when
		// neither is usable.
		if mtls.Certificate != nil {
			if len(mtls.Certificate.Certificate) == 0 {
				return newValidationError("TransportConfig.MTLSConfig.Certificate", "must contain at least one certificate")
			}
			// A pre-built leaf with no private key produces a Certificate that
			// passes the length check yet fails every QUIC handshake at runtime.
			// Require a usable signer here. Accept any crypto.Signer so a
			// hardware-signer-backed key (TPM/PKCS#11) — whose PrivateKey is an
			// opaque signer, not raw key bytes — is still allowed.
			if _, ok := mtls.Certificate.PrivateKey.(crypto.Signer); !ok {
				return newValidationError("TransportConfig.MTLSConfig.Certificate",
					"PrivateKey must be a non-nil crypto.Signer")
			}
		} else {
			if len(mtls.Cert) == 0 {
				return newValidationError("TransportConfig.MTLSConfig.Cert", "must be a non-empty PEM certificate (or set Certificate)")
			}
			if len(mtls.Key) == 0 {
				return newValidationError("TransportConfig.MTLSConfig.Key", "must be a non-empty PEM private key (or set Certificate)")
			}
			// Trial-parse so a malformed keypair is caught here.
			if _, err := tls.X509KeyPair(mtls.Cert, mtls.Key); err != nil {
				return newValidationError("TransportConfig.MTLSConfig", "Cert/Key are not a valid PEM keypair: "+err.Error())
			}
		}
	}
	return nil
}

// validateRevocation checks the optional certificate-revocation configuration.
func (tc *TransportConfig) validateRevocation() error {
	if rc := tc.RevocationConfig; rc != nil {
		// Reject unknown mode strings: a typo ("CRL", "strict") would
		// otherwise silently select the default strategy.
		switch rc.Mode {
		case "", "crl", "ocsp", "both", "any":
		default:
			return newValidationError("TransportConfig.RevocationConfig.Mode",
				`must be one of "crl", "ocsp", "both", "any" (or empty for the default)`)
		}
		// A mode that consults a source requires that source to be
		// configured; otherwise the checker can never produce a verdict.
		usesCRL := rc.Mode == "crl" || rc.Mode == "both"
		usesOCSP := rc.Mode == "ocsp" || rc.Mode == "both"
		if usesCRL && len(rc.CRLPaths) == 0 {
			return newValidationError("TransportConfig.RevocationConfig.CRLPaths",
				`must be non-empty when Mode is "crl" or "both"`)
		}
		if usesOCSP && rc.OCSPResponderURL == "" {
			return newValidationError("TransportConfig.RevocationConfig.OCSPResponderURL",
				`must be non-empty when Mode is "ocsp" or "both"`)
		}
		if rc.OCSPCacheSeconds < 0 {
			return newValidationError("TransportConfig.RevocationConfig.OCSPCacheSeconds",
				"must be >= 0 (0 uses the default)")
		}
		if rc.OCSPTimeoutSeconds < 0 {
			return newValidationError("TransportConfig.RevocationConfig.OCSPTimeoutSeconds",
				"must be >= 0 (0 uses the default)")
		}
		if rc.CheckInterval < 0 {
			return newValidationError("TransportConfig.RevocationConfig.CheckInterval",
				"must be >= 0 (0 uses the default)")
		}
		// The default mode ("any") names no specific source, so the two checks
		// above cannot catch it. Enabling revocation with the fail-closed
		// default and nothing to consult admits EVERY revoked certificate for
		// the process lifetime with no error, no log and no metric — the
		// failure mode revocation exists to prevent. Soft-fail is the
		// documented opt-out and explicitly covers "no revocation source
		// configured", so it is left alone.
		if !usesCRL && !usesOCSP && !rc.AllowSoftFail &&
			len(rc.CRLPaths) == 0 && rc.OCSPResponderURL == "" {
			return newValidationError("TransportConfig.RevocationConfig",
				`must configure CRLPaths or OCSPResponderURL when revocation is enforced (set AllowSoftFail, or leave RevocationConfig nil, to disable revocation checking)`)
		}
	}
	return nil
}
