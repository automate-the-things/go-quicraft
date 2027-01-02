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
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"hash/fnv"
	"log/slog"
	"math"
	"net"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/golang/snappy"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/supervise"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/transport/revocation"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/quic-go/quic-go"
	"golang.org/x/sync/singleflight"
)

// streamShardCount is the number of stream pool shards. Must be a power
// of two for fast modulo via bitmask.
const streamShardCount = 16

// sendWriteDeadline is the maximum time for a single stream.Write on
// the send path. Kept short (2s) to quickly detect dead connections
// from peer restarts, avoiding prolonged stalls that block replication.
const sendWriteDeadline = 2 * time.Second

// sendQueueIdleTimeout is how long a per-target send queue worker waits
// with no messages before cleaning itself up. It only retires the idle
// goroutine and channel; the next Send to this target lazily re-creates them.
//
// It does not idle-close the underlying QUIC connection. KeepAlivePeriod (10s)
// is below MaxIdleTimeout (30s), so quic-go PINGs the connection indefinitely
// and it never idle-closes on its own — a cached outbound to a peer that has
// gone quiet (including one removed from membership but still running) is kept
// alive by keep-alive traffic until it is torn down explicitly (a peer restart
// via evictStaleOutboundOnRecv, a dead-context sweep in cleanStaleConnections,
// a committed membership removal via CloseTarget, or transport Stop). The 60s
// value simply frees the idle worker promptly.
const sendQueueIdleTimeout = 60 * time.Second

// snapshotChunkWriteDeadline is the maximum time for a single chunk write
// on the snapshot send path. A chunk carries far more bytes than a Raft
// message -- the sender emits 2MiB chunks and the receiver accepts up to
// proto.MaxSnapshotChunkDataLen (8MB) -- so this deadline is much larger
// than sendWriteDeadline. If the receiver is slow or the network stalls,
// the deadline prevents indefinite blocking
// that would hold a snapshotTracker slot and make Stop() hang forever.
const snapshotChunkWriteDeadline = 30 * time.Second

// defaultSendQueueLen is the per-target send queue capacity. Each target
// (remote host address) gets its own buffered channel and sender goroutine.
// Messages are enqueued non-blocking (dropped if full -- Raft retransmits).
// 2048 matches dragonboat's SendQueueLength default, sized to absorb burst
// traffic from multiple shards targeting the same host without dropping
// Replicate/ReplicateResp messages that are critical for commit progress.
const defaultSendQueueLen = 2048

// streamShard is a bucket in the sharded stream pool. Each shard has its
// own mutex to reduce contention across concurrent senders.
//
// owners records, for each pooled stream, the *quic.Conn it was opened on.
// A stream's liveness is judged against its own connection, not whatever
// connection is currently cached for the target: in the peer-restart window a
// delayed pre-open can store a stream opened on a now-closed conn while a fresh
// conn is cached for the same target. Comparing only against the cached conn
// would return that dead stream, the write would fail, and the failure path
// would then tear down the healthy cached conn. owners is kept in exact
// lockstep with streams under mu (put/drop mutate both). A key present in
// streams but absent from owners is treated as "owner unknown" and falls back
// to the currently-cached-conn liveness check (only manually-constructed test
// transports inject a raw stream without an owner).
type streamShard struct {
	mu      sync.RWMutex
	streams map[streamKey]*quic.Stream
	owners  map[streamKey]*quic.Conn
}

// put records stream as the pooled entry for key, owned by conn. The caller
// must hold sh.mu. owners is nil only for a manually-constructed test transport
// that never reaches an insert site, so the guard keeps that path panic-free.
func (sh *streamShard) put(key streamKey, stream *quic.Stream, conn *quic.Conn) {
	sh.streams[key] = stream
	if sh.owners != nil {
		sh.owners[key] = conn
	}
}

// drop removes key from the stream pool and the owner map; the caller holds sh.mu.
func (sh *streamShard) drop(key streamKey) {
	delete(sh.streams, key)
	delete(sh.owners, key)
}

// streamKey identifies a pooled stream by its target address and pool index.
type streamKey struct {
	target string
	idx    uint64
}

// sendQueue is a per-target async send queue with a priority heartbeat
// channel (hbCh). closed is set only under sendQueuesMu (write), by
// retirement, the idle prune or the worker's close (closeSendQueue). A producer checks it and sends under the read
// lock, so a message enters exactly one queue (see tryEnqueue).
type sendQueue struct {
	ch     chan proto.Message
	hbCh   chan proto.Message // high-priority heartbeat channel
	closed atomic.Bool        // set under sendQueuesMu (write) by retirement, idle prune or close
	// bytes is the size of the data messages ch holds, counted only while
	// the transport has a send queue byte limit (sendQueueByteLimit).
	// Heartbeats (hbCh) are not counted.
	bytes atomic.Uint64
	// batch and hbBatch are the worker's scratch slices for the data and
	// heartbeat batches it writes. Only the goroutine draining this queue
	// touches them, and each send clears its batch however it ends, a panic or
	// a runtime.Goexit included (sendQueuedFrom), so a sent message's entries
	// and snapshot metadata are not kept reachable until the slot is reused.
	batch   []proto.Message
	hbBatch []proto.Message
}

// reserve counts size bytes against limit for a message about to enter ch.
// It refuses when the queue would pass limit, unless the queue counts
// nothing, so one message larger than the whole limit still goes.
func (sq *sendQueue) reserve(size, limit uint64) bool {
	for {
		cur := sq.bytes.Load()
		if cur != 0 && (cur+size < cur || cur+size > limit) {
			return false
		}
		if sq.bytes.CompareAndSwap(cur, cur+size) {
			return true
		}
	}
}

// release gives back size bytes a message counted on its way in.
func (sq *sendQueue) release(size uint64) {
	sq.bytes.Add(^(size - 1))
}

// QUICTransport provides QUIC-based message delivery for the Raft engine.
// It manages connection pooling, stream multiplexing, and frame-level I/O
// for both regular Raft messages and snapshot transfers.
//
// Send() is non-blocking: messages are enqueued into per-target send queues
// (one per remote host address). Each queue has a dedicated sender goroutine
// that batches messages and performs the actual QUIC I/O. This ensures the
// step worker never blocks on transport operations.
//
// QUICTransport is safe for concurrent use by multiple goroutines.
type QUICTransport struct {
	// netFault follows every copy the fault injector identified from its
	// send queue to the frame that writes it (integration builds only; nil
	// in a normal build).
	netFault *netFaultTracker
	cfg      Config
	handler  MessageHandler
	reg      *registry.Registry
	// tlsState is the current certificate, CA pool and derived
	// verification state, swapped whole by ReloadMTLS. Every new handshake
	// reads it (listenerTLS, dial), so a reload reaches the next handshake
	// without touching an established connection. Read it through
	// currentTLS.
	tlsState atomic.Pointer[tlsPair]
	// reloadMu serializes ReloadMTLS, so the checker's issuer set and the
	// stored pair are always replaced together.
	reloadMu sync.Mutex
	quicCfg  *quic.Config
	udpConn  *net.UDPConn
	quicTr   *quic.Transport
	listener *quic.Listener
	// listen, when set, is called by Start in place of quicTr.Listen, with
	// the same arguments. Only tests set it, before Start.
	listen func(*quic.Transport, *tls.Config, *quic.Config) (*quic.Listener, error)

	connMu sync.RWMutex
	conns  map[string]*quic.Conn
	// connPeer holds, for each pooled outbound connection, the node identity
	// its peer presented, so the identity pin (getConnection, connServes) does
	// not re-derive it — a TLS state copy and a hash — on every send. Maintained
	// under connMu with conns: set where a connection is pooled, deleted
	// wherever one is removed.
	connPeer map[*quic.Conn]string

	// connEpoch records, for each cached outbound in conns, the peer boot
	// epoch this node believed the target to be running when that outbound
	// was dialed (0 when the peer had never been heard from). It is written
	// and deleted under connMu at exactly the sites that write and delete
	// conns, so the two maps never diverge.
	//
	// It is what makes restart detection complete. peerEpoch alone only
	// records incarnations we have heard from, and an outbound can easily
	// exist for a target whose epoch we have never recorded (we dial before
	// the peer's first batch reaches us, or a teardown dropped the record
	// while a later re-dial repopulated conns). In that state a restart is
	// indistinguishable from first contact, so without this map the
	// black-holed outbound would survive until MaxIdleTimeout -- 30s of
	// one-way silence.
	// Comparing the received epoch against the epoch the outbound was dialed
	// under decides the question without needing to remember history.
	connEpoch map[string]uint64

	// draining holds the outbounds evictStaleOutboundOnRecv has taken out of
	// conns but not yet closed: each is closed when its
	// staleOutboundDrainGrace expires, or by stop if that comes first. The
	// entry is the close obligation; whoever deletes it closes the
	// connection. The value is the target the outbound was dialed to, so
	// CloseTarget can close a removed peer's draining outbounds at once
	// rather than leave them to the grace timer. Guarded by connMu.
	draining map[*quic.Conn]string

	// pending holds the outbound connections dialAndPool has dialed and
	// pinned but not yet pooled: each is added once its handshake and the
	// identity pin pass, before the peer proof exchange starts, so
	// CloseMember sees a dial that is still being verified. The value is the
	// node identity the connection presented. dialAndPool pools a connection
	// only if its entry is still here, in the same critical section that
	// removes it; an entry CloseMember took out is a connection it has
	// closed, and the dial fails. Every other exit of dialAndPool removes the
	// entry. Guarded by connMu.
	pending map[*quic.Conn]string

	dialGroup singleflight.Group

	// dialReports orders the connection events of consecutive dials to one
	// destination (see getConnection).
	dialReports dialReportSequencer

	// bootEpoch is this process's per-start identity, stamped into every
	// outgoing MessageBatch (SourceEpoch). It changes only when this node
	// restarts.
	bootEpoch uint64

	// peerEpoch tracks what is known about each peer address's process
	// incarnations. Its epoch field is the value a new outbound is stamped
	// with in connEpoch, so that a later batch can tell whether the cached
	// outbound belongs to the incarnation that sent it. Keying on the epoch
	// (not the inbound *quic.Conn identity) avoids the eviction cascade that
	// benign re-dials caused, because a re-dial from the same process carries
	// the same epoch.
	//
	// Entries are created only for addresses an authenticated peer certificate
	// covers, and reaped by reapPeerIncarnations once the address has neither a
	// cached outbound nor recent traffic, so the map cannot grow without bound
	// across membership churn.
	peerEpochMu sync.Mutex
	peerEpoch   map[string]*peerIncarnation

	streamShards [streamShardCount]streamShard

	// beforeStreamInsert is a test seam, nil outside tests: when set,
	// getStream calls it after opening a stream on the slow path and before
	// taking the shard lock, so a test can stage the races that path resolves.
	beforeStreamInsert func()

	// sendQueuesMu protects the sendQueues map. Reads (fast path in Send)
	// use RLock; writes (queue creation for new targets) use Lock.
	sendQueuesMu sync.RWMutex
	sendQueues   map[string]*sendQueue

	snapshotRecv *snapshotReceiver
	// snapshotSend paces everything this host sends in snapshots. Nil when
	// Config.MaxSnapshotSendRate is 0, which is no limit.
	snapshotSend *snapshotSendBudget

	// msgRecvBudget is the remaining aggregate memory budget (bytes) for inbound
	// message-frame payload buffers across all connections/streams. A frame
	// reserves its decode charge here before allocating its receive buffer and
	// releases it once dispatched, bounding total in-flight message memory to
	// MaxMessageReceiveMemory. Mirrors snapshotReceiver.memoryBudget for the
	// regular message path, which otherwise has no aggregate cap (OOM DoS).
	msgRecvBudget atomic.Int64

	stopC   chan struct{}
	stopped atomic.Bool

	// cleanupInterval is how often connectionCleanupOnce sweeps stale, revoked
	// and idle connections. It defaults to connectionCleanupInterval and is a
	// field rather than a bare use of that constant so a test can drive the
	// sweep without waiting for a real tick.
	//
	// It is per-instance for the reason this codebase gives elsewhere (see
	// seal.Barrier.randReader): a mutable package global is reachable from
	// production code and from every other test in the binary, and a field is
	// reachable from neither. It keeps the panic-path unit test from waiting
	// a full 30-second tick, which would slow an otherwise fast package and
	// widen the window for load-induced test timeouts.
	cleanupInterval time.Duration

	// stopOnce guards the teardown so exactly one caller runs it, and
	// stopDone is closed when that teardown has finished. Stop documents that
	// every goroutine has finished when it returns, so a second or concurrent
	// caller must block on stopDone rather than returning into a transport
	// that is still mid-teardown. stopDone is closed from a defer inside the
	// once: sync.Once treats a panicking f as done, and without the defer a
	// panicking teardown would strand every later caller forever.
	stopOnce sync.Once
	stopDone chan struct{}

	// acceptWG tracks the accept loop alone, separately from t.wg, so stop()
	// can join it at a point where t.wg cannot yet be joined.
	//
	// t.wg covers the accept loop and every connection handler, and those
	// handlers only return once their connections are closed — so waiting on
	// t.wg before closing anything would deadlock. The accept loop has no such
	// dependency: the listener close and shutdownCancel are enough to end it.
	//
	// Joining it is what makes the inbound shutdown sweep complete rather than
	// best-effort. Listener.Close does not discard the connections already
	// queued inside quic-go (baseServer.accept drains connQueue after
	// stopAccepting is closed), so the loop can still admit one after the
	// shutdown has begun. Because acceptLoopIteration publishes into
	// inboundConns synchronously, "the accept loop has returned" means "every
	// connection it admitted is in the map", and a sweep after this join can no
	// longer miss one and let quicTr.Close() destroy it unannounced.
	acceptWG sync.WaitGroup

	// acceptSem and acceptIPs are the accept loop's admission accounting:
	// the global connection semaphore (MaxIncomingConnections) and the per-IP
	// tracker (MaxConnectionsPerIP). They are created once, by
	// startAcceptLoop, so a supervised restart of the loop keeps the counts
	// of the connections already admitted.
	acceptSem chan struct{}
	acceptIPs *ipConnTracker

	// inboundRefusalForTest, when set, replaces refuseInboundPromiscuousCert
	// in admission. The co-location exemption makes that refusal unreachable
	// between two loopback transports, so tests of its rejection branch need
	// a seam.
	inboundRefusalForTest func(conn *quic.Conn) error

	// queuedCloseForTest, when set, runs before closeQueuedOnShutdown closes
	// each connection it drained from the accept queue, so tests can make
	// the drain outlast a deadline.
	queuedCloseForTest func()

	shutdownCtx     context.Context
	shutdownCancel  context.CancelFunc
	wg              sync.WaitGroup
	snapshotTracker shutdownTracker // tracks in-flight snapshot sends and receives

	// bufPool recycles byte buffers for frame marshaling on the send path.
	bufPool sync.Pool

	// snappyEncPool recycles Snappy encode destination buffers to avoid
	// per-send allocations on the compression path. Buffers are returned
	// after the compressed data is copied into the frame buffer.
	snappyEncPool sync.Pool

	// localAddrStr caches the string form of the local UDP listen address.
	// Computed once in Start() to avoid repeated net.UDPAddr.String() calls
	// on every sendBatch invocation.
	localAddrStr string

	// hbPrefix is the pre-serialized MessageBatch header for heartbeat
	// frames: [BinVer:8][DeploymentID:8][SourceEpoch:8][MaxBinVer:8]
	// [SourceAddrLen:4][SourceAddr:N]; each send overwrites BinVer.
	// Computed once in Start() after the local address is known. Used by
	// sendHeartbeatBatch to avoid repeated serialization of invariant
	// fields on the ReadIndex critical path.
	hbPrefix []byte

	// wireLookup returns a shard's committed WireVersion; outbound batches
	// and snapshot streams are stamped from it. Nil until the host sets it,
	// which means every shard sends the window's previous version.
	wireLookup atomic.Pointer[WireVersionLookup]

	// eventListener holds optional event callbacks for connection and snapshot
	// lifecycle events. May be nil.
	eventListener *config.EventListener

	// metrics collects transport-level metrics. Nil when disabled.
	metrics Metrics

	// enqueueRaceHook, when set (tests only), runs in tryEnqueue between
	// resolving a send queue and offering a message to it: the window in
	// which a concurrent retirement or idle prune can close that queue.
	enqueueRaceHook func(addr string)

	// enqueueOfferHook, when set (tests only), runs in tryEnqueue under
	// sendQueuesMu (read) after the queue was found open and before the
	// message is offered to it: the interval a concurrent retirement or idle
	// prune must not be able to enter.
	enqueueOfferHook func(addr string)

	// frameWriteHook, when set (tests only), runs in sendFrame and
	// sendHeartbeatBatch on the worker that writes a frame, after its stream
	// is resolved and right before the frame is written: a test blocks it to
	// hold a write in progress, or changes the pool under it.
	frameWriteHook func()

	// snapshotStreamClosedHook, when set (tests only), runs at the end of
	// closeSnapshotStream with the stream a snapshot send has just ended.
	snapshotStreamClosedHook func(*quic.Stream)

	// revocationChecker performs CRL/OCSP certificate revocation checking.
	// Nil when revocation checking is disabled. Created in NewQUICTransport
	// when Config.RevocationConfig is non-nil.
	revocationChecker *revocation.Checker

	// srcAddrAuth caches, per inbound *quic.Conn, the result of validating a
	// batch's claimed SourceAddress against that connection's verified peer
	// certificate. inboundAuthorizedFor calls ConnectionState()+VerifyHostname,
	// which is too costly to run on every batch (heartbeats are frequent); a
	// peer's certificate and advertised address are stable for a connection's
	// lifetime, so the decision is computed once per (conn, claimed-address)
	// and reused. Entries are removed when the inbound connection's handler
	// returns (handleConnection). Keyed by *quic.Conn, value *srcAddrAuthEntry.
	srcAddrAuth sync.Map

	// inboundConns tracks live inbound connections. Inbound connections were
	// held only as locals
	// inside handleConnection, so nothing could reach them after admission —
	// and revocation runs only in VerifyConnection, i.e. only at handshake.
	// A peer whose certificate was revoked, or whose replica the shard
	// committed a removal for, therefore kept its session for the lifetime of
	// the process: quic-go's keep-alive (10s) sits below MaxIdleTimeout (30s),
	// so the connection never idle-closes, and CloseTarget only reaches the
	// outbound half. Revocation stopped a compromised node reconnecting and
	// nothing else.
	//
	// Tracking is only half of it: the reclaim policies are what act on this
	// map, and there are three, none of which owns a goroutine.
	// revokeCheckConnections and reapIdleInboundConns run on the existing 30s
	// cleanup tick — revocation re-checks, and an idle bound that is the only
	// thing able to reclaim a connection whose peer completes a handshake and
	// then says nothing. closeInboundFromPeer is event-driven from CloseTarget,
	// so a committed membership removal reaches the half the removed member
	// controls.
	//
	// Entries are added once the handshake has completed, keyed by *quic.Conn
	// with an *inboundConnState value, and removed by forgetInboundConnState,
	// which runs after every stream goroutine on the connection has finished.
	inboundConns sync.Map

	// connMsgBudget holds the per-peer message-receive reservation, keyed by
	// the peer's authenticated identity (msgBudgetKey) with value
	// *peerMsgBudget. The global msgRecvBudget alone lets one peer occupy the
	// entire budget and force every other peer's frames into the exhaustion
	// path; this sub-budget caps any single peer at maxConnMsgRecv.
	//
	// It was keyed by *quic.Conn, which did not achieve that: MaxConnectionsPerIP
	// is 16, so one peer opened four connections, saturated four separate
	// sub-budgets of MaxMessageReceiveMemory/4 each, and drove the global
	// budget to zero — after which every other peer's frames were silently
	// dropped. Reproduced with 16 streams and 128 bytes of traffic: the frame
	// header alone reserves its declared length before the body is read, so
	// the attacker never has to send one.
	//
	// Keying on identity rather than the connection is what makes the cap mean
	// what its name says. The identity is already derived on this path for
	// authorization, so this costs one map lookup, not a new mechanism.
	// Entries are refcounted by live connection and removed when the last one
	// closes.
	connMsgBudget sync.Map

	// maxConnMsgRecv is the per-peer ceiling on in-flight message-frame
	// memory, in proto.DecodeCharge units like msgRecvBudget, derived from
	// MaxMessageReceiveMemory.
	maxConnMsgRecv int64

	// lastProtocolViolationLog is the Unix-nanosecond timestamp of the most
	// recent protocol-violation warning this transport emitted. Per-instance,
	// not package-global: a shared limiter lets one transport's log flood
	// suppress every other transport's first diagnostic, and in-process
	// multi-node deployments (and the test suite) run many transports at once.
	lastProtocolViolationLog atomic.Int64

	// peerRefusals counts peers refused by the peer-verification exchange,
	// in both directions; see reportPeerRefused.
	peerRefusals atomic.Uint64

	// peerVerifier is Config.PeerVerifier bounded at maxPeerHookCalls
	// outstanding calls, or nil without a hook.
	peerVerifier PeerVerifier

	// peerAuthenticator is Config.PeerAuthenticator bounded likewise, or nil.
	// At most one of the two hooks is set (Config.Validate).
	peerAuthenticator PeerAuthenticator

	// Rate-limit stamps for the remaining peer-driven diagnostics on the
	// inbound hot path. Every one of these lines is triggerable at the frame
	// rate by one authenticated peer, and slog's default handler writes
	// synchronously to stderr under a single mutex — so an unsampled line here
	// puts a write syscall on the raft receive path and serialises every other
	// log call in the process behind it. The counters beside them are
	// unconditional, so the sampled line can carry the true total.
	lastRecvBudgetLog     atomic.Int64
	lastZeroShardLog      atomic.Int64
	lastSpoofedSourceLog  atomic.Int64
	lastSnapshotRejectLog atomic.Int64

	recvBudgetDrops     atomic.Uint64
	zeroShardDrops      atomic.Uint64
	spoofedSourceClears atomic.Uint64
	snapshotStreamDrops atomic.Uint64

	// peerFrameRejections counts every frame a peer's decoder refused
	// (QUICStreamErrFrameRejected). The warning below it is rate-limited, and
	// the receiver's own diagnostic is rate-limited to 10s, so a storm of
	// rejections — the signature of a producer emitting a batch no peer can
	// accept — is otherwise nearly invisible in logs. The counter is
	// incremented on every rejection, never sampled.
	peerFrameRejections atomic.Uint64

	// lastPeerRejectionLog is the Unix-nanosecond timestamp of the most recent
	// peer-rejection warning, per transport instance (see
	// lastProtocolViolationLog for why it is not package-global).
	lastPeerRejectionLog atomic.Int64

	// lastIdentityMismatchLog rate-limits dropIdentityMismatch's warning.
	lastIdentityMismatchLog atomic.Int64

	// lastAdmissionCheckLog rate-limits runAdmissionCheck's error line.
	lastAdmissionCheckLog atomic.Int64

	// dialRefusals holds, per dialRefusalKey, the last dial refused by the
	// identity pin (dialRefusal), so it is not re-dialed within
	// dialRefusalCooldown. Expired entries are swept on the cleanup tick
	// (sweepDialRefusals) and an address's entries are dropped by CloseTarget.
	dialRefusals sync.Map
}

// srcAddrAuthSlots is the number of distinct claimed SourceAddresses cached
// per inbound connection. A legitimate peer advertises exactly one, but a
// single slot is defeated by a peer alternating two claimed addresses, which
// forces a full ConnectionState()+VerifyHostname on every batch while holding
// the entry mutex and so serializes that connection's receive path.
const srcAddrAuthSlots = 4

// srcAddrAuthMaxDistinct bounds how many distinct claimed SourceAddresses one
// connection may have verified against its certificate. Past this bound the
// negative result is assumed without re-verifying: a peer cycling addresses is
// abusive, and failing closed only clears the (unauthenticated) SourceAddress.
const srcAddrAuthMaxDistinct = 16

// srcAddrAuthSlot is one cached (claimed address, decision) pair.
type srcAddrAuthSlot struct {
	addr       string
	authorized bool
	valid      bool
}

// srcAddrAuthEntry caches SourceAddress authorization decisions for a single
// inbound connection. Slots are filled round-robin and scanned linearly;
// distinct counts how many addresses have been verified for this connection.
type srcAddrAuthEntry struct {
	mu       sync.Mutex
	slots    [srcAddrAuthSlots]srcAddrAuthSlot
	next     int
	distinct int
}

// newBootEpoch returns a per-process boot epoch used to detect peer restarts
// (evictStaleOutboundOnRecv compares the SourceEpoch carried on inbound
// batches and evicts the cached outbound connection when it changes). It mixes
// the wall clock with a random salt so two processes that start within the
// same nanosecond — or after a backward clock step — still receive distinct
// epochs. Restart detection keys on any *change* in this value, not ordering,
// so the salt cannot weaken correctness; it only closes the same-nanosecond
// collision window that would otherwise fall back to the 30s QUIC idle timeout.
func newBootEpoch() uint64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {
		return uint64(time.Now().UnixNano()) ^ binary.LittleEndian.Uint64(b[:])
	}
	return uint64(time.Now().UnixNano())
}

// NewQUICTransport creates a new QUIC transport with the given configuration.
// It applies defaults, validates the config, and builds the TLS configuration.
// The transport is not started until Start is called.
func NewQUICTransport(
	cfg Config,
	handler MessageHandler,
	reg *registry.Registry,
) (*QUICTransport, error) {
	cfg.SetDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	if cfg.MTLSConfig == nil {
		return nil, ErrMTLSConfigRequired
	}

	// Create the revocation checker when configured. The checker is
	// passed to buildMTLSTLS to wire VerifyConnection, which runs on
	// every handshake (no session is resumed between members), on both
	// server and client TLS configs. The whole CA bundle is parsed and
	// handed to the checker, which selects the actual issuer per leaf and
	// per CRL: TLS verifies against every block in the bundle
	// (AppendCertsFromPEM), so wiring revocation to only the first block
	// would build OCSP requests naming the wrong issuer and reject every
	// intermediate-signed CRL. Parse errors are fatal: a missing issuer
	// would silently disable OCSP checks at runtime.
	var checker *revocation.Checker
	if cfg.RevocationConfig != nil {
		revCfg := *cfg.RevocationConfig
		revCfg.SetDefaults()
		if err := revCfg.Validate(); err != nil {
			return nil, err
		}
		issuers, parseErr := parseCACertificates(cfg.MTLSConfig.CACert)
		if parseErr != nil {
			return nil, parseErr
		}
		checker = revocation.NewChecker(revCfg, issuers...)
	}

	pair, err := buildMTLSTLS(cfg.MTLSConfig, checker)
	if err != nil {
		return nil, err
	}

	// Align the QUIC-level incoming-stream limit with the number of streams
	// we will actually service concurrently. handleConnection sizes its
	// data-stream semaphore to MaxStreamsPerConnection and a separate snapshot
	// semaphore to MaxConcurrentSnapshotRecv; snapshot streams are accounted
	// against the latter for the duration of their (slow) transfer so they
	// never displace data streams. The incoming-stream budget therefore
	// reserves MaxConcurrentSnapshotRecv slots on top of the data-stream pool,
	// so QUIC flow-control backpressure kicks in exactly when our combined
	// processing capacity (data + snapshot) is reached. Advertising a much
	// larger limit (the old hardcoded 4096) let a peer open streams that then
	// sat accepted-but-unserviced.
	maxIncomingStreams := cfg.MaxStreamsPerConnection
	if maxIncomingStreams < 1 {
		maxIncomingStreams = defaultMaxStreamsPerConnection
	}
	snapStreams := cfg.MaxConcurrentSnapshotRecv
	if snapStreams < 1 {
		snapStreams = defaultMaxConcurrentSnapRecv
	}
	maxIncomingStreams += snapStreams
	// Guarantee the incoming-stream budget always leaves room for a peer's
	// full outbound ordered-stream pool (StreamPoolSize) plus its dedicated
	// snapshot/ephemeral streams. Without this floor an operator who raises
	// StreamPoolSize toward MaxStreamsPerConnection could starve snapshot
	// delivery: the peer's snapshot OpenStreamSync would block on QUIC
	// flow control until its dial deadline expired.
	if minStreams := cfg.StreamPoolSize + snapshotStreamHeadroom; maxIncomingStreams < minStreams {
		maxIncomingStreams = minStreams
	}

	qcfg := &quic.Config{
		MaxIdleTimeout: 30 * time.Second,
		// The handshake idle limit follows the dial budget: quic-go abandons
		// a handshake that idles this long and caps the whole handshake at
		// twice it, so a dial context wider than this could never be
		// reached. Production's DialTimeout is 5s; the test fixture's wider
		// budget widens both together.
		HandshakeIdleTimeout:       cfg.DialTimeout,
		MaxIncomingStreams:         int64(maxIncomingStreams),
		MaxIncomingUniStreams:      -1,
		KeepAlivePeriod:            10 * time.Second,
		InitialStreamReceiveWindow: initialStreamReceiveWindow,
		MaxStreamReceiveWindow:     maxStreamReceiveWindow,
		MaxConnectionReceiveWindow: connectionReceiveWindow(cfg.MaxMessageReceiveMemory, cfg.MaxIncomingConnections),
	}

	shutdownCtx, shutdownCancel := context.WithCancel(context.Background())

	// In an integration build the receive side reports each message it
	// hands over to the injector (netFaultObserver); in a normal build this
	// is compiled away.
	if netFaultEnabled && handler != nil {
		handler = netFaultObserver{MessageHandler: handler}
	}
	t := &QUICTransport{
		cfg:             cfg,
		handler:         handler,
		reg:             reg,
		quicCfg:         qcfg,
		conns:           make(map[string]*quic.Conn),
		connPeer:        make(map[*quic.Conn]string),
		connEpoch:       make(map[string]uint64),
		draining:        make(map[*quic.Conn]string),
		pending:         make(map[*quic.Conn]string),
		bootEpoch:       newBootEpoch(),
		peerEpoch:       make(map[string]*peerIncarnation),
		sendQueues:      make(map[string]*sendQueue),
		stopC:           make(chan struct{}),
		cleanupInterval: connectionCleanupInterval,
		stopDone:        make(chan struct{}),
		shutdownCtx:     shutdownCtx,
		shutdownCancel:  shutdownCancel,
		bufPool: sync.Pool{
			New: func() any {
				buf := make([]byte, 0, cfg.SendBatchMaxSize+FrameHeaderSize)
				return &buf
			},
		},
		// Without a New function the encode pool could never bootstrap:
		// Put was gated on a successful Get, so every compressed send
		// heap-allocated its destination buffer on the hot path.
		snappyEncPool: sync.Pool{
			New: func() any {
				buf := make([]byte, 0, maxPoolBufSize)
				return &buf
			},
		},
	}
	if netFaultEnabled {
		t.netFault = newNetFaultTracker()
	}

	t.tlsState.Store(pair)

	for i := range t.streamShards {
		t.streamShards[i].streams = make(map[streamKey]*quic.Stream)
		t.streamShards[i].owners = make(map[streamKey]*quic.Conn)
	}

	t.snapshotSend = newSnapshotSendBudget(cfg.MaxSnapshotSendRate, wallClock{})
	t.snapshotRecv = newSnapshotReceiver(
		cfg.MaxConcurrentSnapshotRecv,
		cfg.MaxSnapshotReceiveMemory,
		cfg.MaxSnapshotReceiveRate,
		cfg.DeploymentID,
		handler,
	)
	t.snapshotRecv.wire = cfg.Wire
	t.snapshotRecv.SetSnapshotTracker(&t.snapshotTracker)
	t.msgRecvBudget.Store(cfg.MaxMessageReceiveMemory)
	// Cap any single peer at a quarter of the aggregate budget, but never
	// below one maximum-size frame's charge, so a legitimate peer's largest
	// legal frame always fits. The cap is in the aggregate's unit
	// (proto.DecodeCharge): a cap counted in wire bytes against an aggregate
	// counted at the decode factor bounded one peer at twice the aggregate,
	// which bounded nothing.
	t.maxConnMsgRecv = max(cfg.MaxMessageReceiveMemory/4, maxFrameCharge(cfg.MaxDecompressedSize))

	t.eventListener = cfg.EventListener
	t.metrics = cfg.Metrics
	t.snapshotRecv.listener = cfg.EventListener
	t.snapshotRecv.metrics = cfg.Metrics
	t.revocationChecker = checker
	t.peerVerifier = boundPeerVerifier(cfg.PeerVerifier, maxPeerHookCalls)
	t.peerAuthenticator = boundPeerAuthenticator(cfg.PeerAuthenticator, maxPeerHookCalls)

	return t, nil
}

// Start binds the UDP listener, creates the QUIC transport and listener,
// and starts the accept loop. It returns after the listener is ready.
func (t *QUICTransport) Start() error {
	recvBuf := t.cfg.UDPRecvBufSize
	sendBuf := t.cfg.UDPSendBufSize
	lc := net.ListenConfig{
		Control: func(_, _ string, c syscall.RawConn) error {
			return c.Control(func(fd uintptr) {
				setListenerSockopts(fd, recvBuf, sendBuf)
			})
		},
	}
	conn, err := lc.ListenPacket(context.Background(), "udp", t.cfg.ListenAddress)
	if err != nil {
		return err
	}
	udpConn, ok := conn.(*net.UDPConn)
	if !ok {
		if closeErr := conn.Close(); closeErr != nil {
			slog.Debug("connection close failed after type assertion error", "error", closeErr)
		}
		return &TypeAssertionError{
			Context:      "Start UDP listener",
			ExpectedType: "*net.UDPConn",
			ActualValue:  conn,
		}
	}
	t.udpConn = udpConn

	t.quicTr = &quic.Transport{
		Conn: udpConn,
	}
	if t.cfg.AdmissionCheck != nil {
		t.quicTr.ConnContext = t.admitConnection
	}

	// The revocation checker's first CRL load completes before the listener
	// exists: a handshake the listener completed while that load was still
	// reading would be judged without it.
	if t.revocationChecker != nil {
		t.revocationChecker.Start()
	}

	serverTLS := t.listenerTLS()
	listen := t.listen
	if listen == nil {
		listen = (*quic.Transport).Listen
	}
	listener, err := listen(t.quicTr, serverTLS, t.quicCfg)
	if err != nil {
		if t.revocationChecker != nil {
			t.revocationChecker.Stop()
		}
		if closeErr := udpConn.Close(); closeErr != nil {
			slog.Debug("UDP connection close failed after listener error", "error", closeErr)
		}
		return err
	}
	t.listener = listener

	// Cache the local address string to avoid repeated net.UDPAddr.String()
	// calls on every sendBatch invocation.
	t.localAddrStr = t.udpConn.LocalAddr().String()

	// A kernel-assigned port is resolved before anything serializes the
	// advertised address, so no peer is ever told port 0.
	t.resolveAdvertisedPort()

	// Pre-serialize the heartbeat MessageBatch header now that the local
	// address is resolved. This enables the zero-alloc heartbeat fast path.
	t.initHeartbeatPrefix()

	// Now that the advertised address is resolved, say so if it leaves the
	// promiscuous-certificate refusal unable to ask its question.
	t.reportPromiscuousCertCoverage()

	t.acceptWG.Add(1)
	t.startAcceptLoop()

	supervise.Supervise(&t.wg, t.stopC, t.connectionCleanup, nil)

	return nil
}

// SetEpochTracker configures the epoch tracker on the snapshot receiver.
// When set, the receiver will register in-flight epochs during snapshot
// transfers to prevent premature key purge. Must be called before Start.
func (t *QUICTransport) SetEpochTracker(tracker EpochTracker) {
	t.snapshotRecv.SetEpochTracker(tracker)
}

// SetShardEpochTrackers configures a per-shard epoch tracker resolver on the
// snapshot receiver, used when each Raft shard is sealed under its own barrier
// (per-tenant WAL/snapshot encryption). When set, a received snapshot pins its
// in-flight epoch on the barrier mapped to the snapshot's shardID instead of a
// single host-wide tracker. This is additive: SetEpochTracker continues to work
// for the single-barrier case, and a non-nil per-shard resolver takes
// precedence. Must be called before Start.
func (t *QUICTransport) SetShardEpochTrackers(fn func(shardID uint64) EpochTracker) {
	t.snapshotRecv.SetShardEpochTrackers(fn)
}

// SetListenerDispatcher installs the host's listener dispatcher, which
// delivers OnSnapshotRejected for a transfer the snapshot receiver rejected off
// the receive goroutine, the same way the engine delivers that event, so a
// listener may call any Host API from it, including StopShard, except
// Host.Close, which waits for the dispatcher, and a call that waits for a
// later notification, which the dispatcher must deliver. dispatch
// reports whether it accepted fn; a refused notification is dropped and logged.
// Every other EventListener callback the transport fires stays inline.
//
// The host calls it before Start whenever it builds a transport. Leaving it
// unset is supported only for a transport built standalone by this package's
// tests, where the listener then runs inline.
func (t *QUICTransport) SetListenerDispatcher(dispatch func(fn func()) bool) {
	t.snapshotRecv.setListenerDispatcher(dispatch)
}

// Stop gracefully shuts down the transport. It signals all per-target
// sender goroutines to exit via stopC, waits for them to drain, stops
// the accept loop, waits for in-flight snapshot transfers, closes all
// connections — both the ones this transport dialed and the ones it accepted,
// so the shutdown is announced to every peer rather than only to half of
// them — and waits for all goroutines to finish.
//
// Stop is idempotent and safe to call concurrently: exactly one caller runs
// the teardown and every other caller blocks until it has completed. Returning
// early on the second call would contradict the guarantee above — the caller
// would be told every goroutine had finished while the first Stop was still
// closing connections and draining the WaitGroup.
func (t *QUICTransport) Stop() error {
	t.stopOnce.Do(t.stop)
	<-t.stopDone
	return nil
}

// stop performs the one-shot teardown behind Stop's sync.Once.
func (t *QUICTransport) stop() {
	defer close(t.stopDone)

	t.stopped.Store(true)
	close(t.stopC)
	t.shutdownCancel()

	// Stop the revocation checker's CRL reload goroutine before
	// tearing down connections.
	if t.revocationChecker != nil {
		t.revocationChecker.Stop()
	}

	// Acquire sendQueuesMu to synchronize with any in-progress
	// getOrCreateSendQueue call. This creates a happens-before edge: any
	// wg.Add(1) that was in progress (inside the write lock with
	// stopped=false) must complete before we proceed. After this point,
	// all future getOrCreateSendQueue calls see stopped=true and return
	// nil without calling wg.Add(1). The read of t.stopped under the lock
	// is the observable work that makes the barrier explicit (and not an
	// empty critical section).
	t.sendQueuesMu.Lock()
	_ = t.stopped.Load()
	t.sendQueuesMu.Unlock()

	// Set the snapshot shutdown flag and wait for all in-flight
	// snapshot sends and receives to complete before tearing down
	// connections. After this, TryAdd returns false so no new
	// snapshot operations can begin.
	t.snapshotTracker.ShutdownAndWait()

	// Every diagnostic below is contained (supervise.LogContained): stop is
	// a sequence of teardown steps, several under locks, and a log handler
	// that panicked or called runtime.Goexit in one of them left the rest
	// undone — connMu or a stream shard lock held for good, the listener
	// socket bound, the goroutines unjoined.
	if t.listener != nil {
		if err := t.listener.Close(); err != nil {
			supervise.LogContained(func() { slog.Debug("QUIC listener close failed", "error", err) })
		}
	}

	// Wait for the accept loop to return before touching any connection map.
	// The listener close alone does not stop admissions: quic-go's
	// baseServer.accept drains its connection queue after stopAccepting is
	// closed, so a connection can still be handed to the loop here. Joining the
	// loop is what makes the inbound sweep below complete — after this point no
	// further connection can be admitted, and every one that was is already
	// published in t.inboundConns (acceptLoopIteration publishes synchronously,
	// before launching the handler). Without this join the sweep could miss a
	// just-admitted connection, quicTr.Close() would destroy it locally, and
	// the peer would be left holding it unannounced.
	//
	// This is not t.wg: that also covers the connection handlers, which cannot
	// return until their connections are closed, so joining it here would
	// deadlock. The accept loop has no such dependency — the listener close and
	// shutdownCancel above are enough to end it.
	t.acceptWG.Wait()

	// The join covers what the loop admitted, not what the listener queued.
	// The loop exits as soon as it sees stopped, and its Accept runs on
	// shutdownCtx, cancelled above, which can win over a queued connection;
	// a connection whose handshake completed but which the loop never took is
	// still in the listener's queue, unpublished, so the inbound sweep below
	// cannot reach it and quicTr.Close would destroy it unannounced. Drain the
	// queue and announce on each one here.
	if n := t.closeQueuedOnShutdown(); n > 0 {
		supervise.LogContained(func() { slog.Debug("announced shutdown on queued inbound connections", "connections", n) })
	}

	t.connMu.Lock()
	for addr, conn := range t.conns {
		if err := conn.CloseWithError(QUICErrShutdown, "transport shutdown"); err != nil {
			supervise.LogContained(func() { slog.Debug("QUIC connection close failed", "addr", addr, "error", err) })
		}
		delete(t.connPeer, conn)
		delete(t.conns, addr)
		delete(t.connEpoch, addr)
	}
	// Outbounds evicted by evictStaleOutboundOnRecv and still inside their
	// drain grace are out of t.conns but not yet closed. Their drain
	// goroutines return on stopC without closing, so the close is here, on
	// the same side of quicTr.Close as the pooled ones.
	for conn := range t.draining {
		if err := conn.CloseWithError(QUICErrShutdown, "transport shutdown"); err != nil {
			supervise.LogContained(func() { slog.Debug("QUIC draining connection close failed", "error", err) })
		}
		delete(t.draining, conn)
	}
	t.connMu.Unlock()

	// Announce the shutdown on the inbound half too. Closing only t.conns
	// tells the peers this node dialed that it is going away and leaves every
	// peer that dialed us holding a connection it still believes is live:
	// quic-go's Transport.Close below destroys those connections locally
	// without emitting a CONNECTION_CLOSE, so the peer learns nothing until
	// MaxIdleTimeout expires or one of its own writes fails. A leader keeps
	// enqueuing to a dead follower for that whole window, and its
	// cleanStaleConnections cannot evict a connection it never sees as stale.
	//
	// A crash cannot be announced; a planned shutdown can, and this is the one
	// frame that says so. Ordering is load-bearing in both directions — it must
	// run after the listener close (so the set of connections to chase has
	// stopped growing from the listener's side) and before t.quicTr.Close(),
	// which destroys the connections locally and tears the socket down, making
	// any close issued after it a silent no-op.
	//
	// It is complete rather than best-effort because of the acceptWG join
	// above: no connection can be admitted after it, and every one that was is
	// already in the map.
	if n := t.closeInboundOnShutdown(); n > 0 {
		supervise.LogContained(func() { slog.Debug("announced shutdown on inbound connections", "connections", n) })
	}

	t.peerEpochMu.Lock()
	clear(t.peerEpoch)
	t.peerEpochMu.Unlock()

	// Close all pooled streams.
	for i := range t.streamShards {
		shard := &t.streamShards[i]
		shard.mu.Lock()
		for k, s := range shard.streams {
			if err := s.Close(); err != nil {
				target, idx := k.target, k.idx
				supervise.LogContained(func() {
					slog.Debug("QUIC stream close failed", "target", target, "idx", idx, "error", err)
				})
			}
			shard.drop(k)
		}
		shard.mu.Unlock()
	}

	if t.quicTr != nil {
		if err := t.quicTr.Close(); err != nil {
			supervise.LogContained(func() { slog.Debug("QUIC transport close failed", "error", err) })
		}
	}

	t.wg.Wait()

	// quic.Transport closes only a socket it created itself, never the Conn
	// it was handed, so the listener socket is closed here. Without this the
	// address stays bound after Stop and a restart on it fails with
	// EADDRINUSE.
	if t.udpConn != nil {
		if err := t.udpConn.Close(); err != nil {
			supervise.LogContained(func() { slog.Debug("UDP listener close failed", "error", err) })
		}
	}
}

// closeQueuedOnShutdown takes every connection left in the closed listener's
// accept queue and closes it with QUICErrShutdown, so its dialer learns of the
// shutdown at once instead of after MaxIdleTimeout. It must run after the
// listener close (a closed listener's Accept returns the queued connections and
// then ErrServerClosed, never blocking) and after the accept loop has returned
// (so nothing else takes from the queue), and before quicTr.Close.
//
// Accept runs on an uncancelled context, and the drain ends only on the
// listener's close error (ErrServerClosed). A deadline would cover every
// synchronous CloseWithError below: once it expired, quic-go's Accept could
// pick ctx.Done() over a nonempty queue, and quicTr.Close would destroy the
// rest of the queue unannounced. The closed listener cannot block Accept once
// the queue is empty, so no deadline is needed.
func (t *QUICTransport) closeQueuedOnShutdown() int {
	if t.listener == nil {
		return 0
	}
	ctx := context.Background()
	closed := 0
	for {
		conn, err := t.listener.Accept(ctx)
		if err != nil {
			return closed
		}
		if t.queuedCloseForTest != nil {
			t.queuedCloseForTest()
		}
		if err := conn.CloseWithError(QUICErrShutdown, "transport shutdown"); err != nil {
			remote := conn.RemoteAddr().String()
			supervise.LogContained(func() {
				slog.Debug("QUIC queued inbound connection close failed", "remote", remote, "error", err)
			})
		}
		closed++
	}
}

// Addr returns the local address the transport is listening on.
// Returns nil if the transport has not been started.
func (t *QUICTransport) Addr() net.Addr {
	if t.udpConn == nil {
		return nil
	}
	return t.udpConn.LocalAddr()
}

// AdvertisedAddr returns the address this transport tells peers to reach it
// at. After Start it carries the bound port when the configured advertise
// address asked for a kernel-assigned one (port 0).
func (t *QUICTransport) AdvertisedAddr() string {
	return t.localAddr()
}

// resolveAdvertisedPort replaces a port-0 AdvertiseAddress with the port the
// listener actually bound, keeping the advertised host. Start calls it once,
// after binding and before any goroutine reads the config.
func (t *QUICTransport) resolveAdvertisedPort() {
	host, port, err := net.SplitHostPort(t.cfg.AdvertiseAddress)
	if err != nil || port != "0" {
		return
	}
	_, bound, err := net.SplitHostPort(t.localAddrStr)
	if err != nil {
		return
	}
	t.cfg.AdvertiseAddress = net.JoinHostPort(host, bound)
}

// Send delivers Raft messages to their target replicas via non-blocking
// per-target send queues. Each unique target address gets a dedicated
// buffered channel (capacity 2048) and a background sender goroutine.
// Messages are resolved to target addresses and enqueued without blocking.
//
// If a target's queue is full (sender goroutine backed up by slow QUIC),
// the message is silently dropped. This is safe because Raft handles
// retransmission via heartbeat and replicate cycles. The large queue
// capacity (2048) absorbs normal burst traffic without drops.
//
// This non-blocking design ensures the step worker's tick/processReady
// loop is never stalled by transport operations (QUIC dial, stream open,
// stream write with the 2s sendWriteDeadline), preventing heartbeat
// starvation and cascading multi-node stalls.
//
// Each message is deep-copied (entries and their Cmd payloads, and the
// snapshot metadata's membership maps) before enqueueing into
// the per-target channel. The caller may reuse or modify the msgs slice and
// its contents after Send returns.
func (t *QUICTransport) Send(msgs []proto.Message) {
	if t.stopped.Load() {
		return
	}
	if len(msgs) == 0 {
		return
	}

	// Hoisted once per Send: the drop sites below fire on every message to an
	// unresolved target during membership churn, and the variadic slog form
	// builds and boxes its []any at the call site regardless of whether Debug
	// is enabled.
	debugOn := debugEnabled()

	for i := range msgs {
		msg := msgs[i] // copy the message value (shallow)
		copyMessageRefs(&msg)
		addr, err := t.reg.Resolve(msg.ShardID, msg.To)
		if err != nil {
			// Debug level: unresolved targets recur for every message to a
			// removed/not-yet-registered replica, so this can be high-frequency.
			if debugOn {
				slog.Debug("transport: dropping message: target address unresolved",
					"shard", msg.ShardID,
					"to", msg.To,
					"msg_type", proto.MessageTypeName(msg.Type),
					"error", err,
				)
			}
			if t.metrics != nil {
				t.metrics.IncMessagesDropped(msg.ShardID, msg.To, dropReasonUnresolvedTarget)
			}
			continue
		}
		// Injected network fault (integration builds only). Decided once the
		// target resolved, so every delayed copy the injector decides (and
		// registers as held) is put on a timer by netFaultDeliver with no
		// exit in between, and a drop is silent: the connection stays up and
		// no error is reported, exactly as a lossy or partitioned network
		// behaves. A message the plan identified is registered under that
		// identity, which travels with it to the receiver's report;
		// heartbeats travel a priority queue and are not judged. In a
		// normal build netFaultEnabled is a false constant and this whole
		// branch is compiled away.
		var fault netFaultAction
		if netFaultEnabled {
			fault = netFaultDecide(msg.ShardID, msg.From, msg.To)
			if fault.Drop {
				continue
			}
			if fault.ID != 0 && !isHeartbeatMessage(msg.Type) {
				netFaultSend(msg.From, msg.To, fault.ID, fault.Gen, fault.Seq)
			}
		}
		if netFaultEnabled && fault.ID != 0 {
			if !t.netFaultDeliver(addr, msg, fault, debugOn) {
				return // transport stopped
			}
			continue
		}
		if !t.enqueueToTarget(addr, msg, debugOn) {
			return // transport stopped
		}
	}
}

// copyMessageRefs deep-copies the parts of msg that still alias the caller's
// structures, so the transport owns msg once it is enqueued.
func copyMessageRefs(msg *proto.Message) {
	// Deep-copy entries to break the alias with the step worker's
	// reusable proposeBuf. The EntryQueue.Swap double-buffering
	// reuses backing arrays across drain cycles, so without this
	// copy, the sendQueueWorker may read entry fields while a
	// concurrent Add overwrites the same backing array.
	if len(msg.Entries) > 0 {
		entries := make([]proto.Entry, len(msg.Entries))
		for j := range msg.Entries {
			entries[j] = msg.Entries[j]
			if len(msg.Entries[j].Cmd) > 0 {
				cmd := make([]byte, len(msg.Entries[j].Cmd))
				copy(cmd, msg.Entries[j].Cmd)
				entries[j].Cmd = cmd
			}
		}
		msg.Entries = entries
	}
	// Snapshot is copied by value with the message, but proto.Snapshot
	// embeds Membership's six maps, all still
	// aliasing the caller's structures. Membership.MarshalTo ranges over
	// those maps on the async send path, so an in-place mutation by the
	// caller would be an unrecoverable "concurrent map iteration and map
	// write" fatal error that the worker's recover cannot catch. Deep-copy
	// them so the documented reuse contract actually holds.
	if !msg.Snapshot.IsEmpty() {
		copySnapshotRefs(&msg.Snapshot)
	}
}

// netFaultDeliver applies an injected delay or duplication (integration
// builds only; see netfault_on.go). msg is already deep-copied. Each extra
// copy is deep-copied again, so the copies share nothing. A delayed copy is
// enqueued from a timer, never by blocking Send, which runs on the step
// worker; it is discarded if the transport has stopped by then. Delays drawn
// per message are what reorder messages on one link. enqueue is safe from a
// timer goroutine: it never blocks, re-checks the stopped flag under the
// send-queue lock, and send-queue channels are never closed. It returns false
// only when the transport stopped before an immediate enqueue. The injector
// registered every copy as held when it decided it; each copy is released
// once it is written to its stream or discarded (netFaultEnqueue), so a test
// can wait until no copy decided under a fault plan is still on a timer, in a
// send queue or being written. A written copy may still arrive at the peer
// shortly afterwards, so no check may rest on its absence.
func (t *QUICTransport) netFaultDeliver(addr string, msg proto.Message, fault netFaultAction, debugOn bool) bool {
	c := netFaultCopy{id: fault.ID, gen: fault.Gen}
	running := true
	// handed counts the copies whose release another owner took on: a copy
	// passed to netFaultEnqueue (which releases it even if a backpressure
	// callback panics or exits the goroutine) or put on a timer. If this
	// loop ends abnormally, the copies not yet handed are released here, so
	// none stays pending for good.
	handed := 0
	defer func() {
		for ; handed <= fault.Duplicates; handed++ {
			netFaultDiscard(c)
		}
	}()
	for i := 0; i <= fault.Duplicates; i++ {
		m := msg
		if i > 0 {
			copyMessageRefs(&m)
		}
		if fault.Delay <= 0 {
			// Every copy goes through netFaultEnqueue even once the
			// transport stopped, so each one is released.
			handed++
			if !t.netFaultEnqueue(addr, m, c, debugOn) {
				running = false
			}
			continue
		}
		handed++
		time.AfterFunc(fault.Delay, func() {
			if t.stopped.Load() {
				netFaultDiscard(c)
				return
			}
			t.netFaultEnqueue(addr, m, c, debugOn)
		})
	}
	return running
}

// netFaultEnqueue enqueues one copy of a message for addr. With a tracker
// the copy is released when its send queue's worker has written or discarded
// it; without one (a transport the test built by hand) it is released at
// once, as nothing follows it further.
func (t *QUICTransport) netFaultEnqueue(addr string, m proto.Message, c netFaultCopy, debugOn bool) bool {
	if t.netFault != nil {
		return t.netFault.queue(t, addr, m, c, debugOn)
	}
	running, _ := t.enqueue(addr, m, debugOn)
	netFaultDiscard(c)
	return running
}

// netFaultDiscard releases a copy the injector registered as held; a copy it
// did not identify (a send outside any plan) was never held.
func netFaultDiscard(c netFaultCopy) {
	if c.id != 0 {
		netFaultReleaseCopy()
	}
}

// netFaultCopy is the identity the injector gave one send: id names the
// send, gen the plan generation it was decided under. The zero value is a
// send outside any plan, which is not judged and not held.
type netFaultCopy struct {
	id, gen uint64
}

// netFaultTracker follows each queued message's identity from its send queue
// to the frame that writes it, since a send queue carries bare messages. It
// pairs them by content key in queue order: every message enqueued in an
// integration build registers here, identified or not, under the same lock as
// the enqueue and against the very queue it entered, so equal messages pair
// with their own identities in the order that queue holds them.
//
// State is kept per *sendQueue, never per target: a retired queue's worker may
// still drain while a fresh queue and worker serve the same target, and each
// worker must only ever see the identities of its own queue.
type netFaultTracker struct {
	mu sync.Mutex
	// queued holds, per send queue and content key, the identities of
	// messages waiting in that queue, in queue order.
	queued map[*sendQueue]map[uint64][]netFaultCopy
}

// netFaultFlight holds the identities of the batch one send queue's worker is
// writing, until the write returns. Only that worker touches it.
type netFaultFlight struct {
	// ids holds message i's identity at i, in the batch's order. The worker
	// carries each identity with its own message through grouping by
	// destination, dropping and framing, so a message never takes on the
	// identity of another message of equal content.
	ids []netFaultCopy
}

func newNetFaultTracker() *netFaultTracker {
	return &netFaultTracker{
		queued: make(map[*sendQueue]map[uint64][]netFaultCopy),
	}
}

// queue enqueues m for addr and registers its identity c with the queue it
// entered; a copy that did not enter a queue (stopped transport, full queue)
// is released. The offer and the registration happen under nf.mu, so a
// worker's take always finds the identity of a message it took; the
// backpressure callbacks (metrics, debug log) of a full queue run after nf.mu
// is released, and the copy is released even if one of them panics or exits
// the goroutine.
func (nf *netFaultTracker) queue(t *QUICTransport, addr string, m proto.Message, c netFaultCopy, debugOn bool) bool {
	res := nf.offer(t, addr, m, c)
	if res == enqueued {
		return true
	}
	defer netFaultDiscard(c)
	if res == enqueueStopped {
		return false
	}
	t.noteQueueFull(addr, m, debugOn)
	return true
}

// offer is tryEnqueue registering c with the one queue m entered, under nf.mu.
func (nf *netFaultTracker) offer(t *QUICTransport, addr string, m proto.Message, c netFaultCopy) enqueueResult {
	nf.mu.Lock()
	defer nf.mu.Unlock()
	sq, res := t.tryEnqueue(addr, m)
	if res != enqueued {
		return res
	}
	byKey := nf.queued[sq]
	if byKey == nil {
		byKey = make(map[uint64][]netFaultCopy)
		nf.queued[sq] = byKey
	}
	k := netFaultKey(&m)
	byKey[k] = append(byKey[k], c)
	return res
}

// take moves the identities of batch, which sq's worker just took from sq,
// from queued into the flight that worker writes, one per message: the
// queue is FIFO, so the i-th message of a content key in batch is the
// oldest of that key still queued.
func (nf *netFaultTracker) take(sq *sendQueue, batch []proto.Message) *netFaultFlight {
	f := &netFaultFlight{ids: make([]netFaultCopy, len(batch))}
	nf.mu.Lock()
	defer nf.mu.Unlock()
	byKey := nf.queued[sq]
	for i := range batch {
		k := netFaultKey(&batch[i])
		fifo := byKey[k]
		if len(fifo) == 0 {
			continue
		}
		if len(fifo) == 1 {
			delete(byKey, k)
		} else {
			byKey[k] = fifo[1:]
		}
		f.ids[i] = fifo[0]
	}
	if len(byKey) == 0 {
		delete(nf.queued, sq)
	}
	return f
}

// netFaultIDs returns the identities of f's batch, or nil for a nil f.
func (f *netFaultFlight) netFaultIDs() []netFaultCopy {
	if f == nil {
		return nil
	}
	return f.ids
}

// netFaultCarrying returns msgs followed by a carrier of ids, where ids[i] is
// msgs[i]'s identity; a nil ids (a batch no send queue took) carries none.
func netFaultCarrying(msgs []proto.Message, ids []netFaultCopy) []proto.Message {
	copies := make([]netFaultCopy, len(msgs))
	copy(copies, ids)
	reqs := make([]proto.Message, len(msgs), len(msgs)+1)
	copy(reqs, msgs)
	return append(reqs, netFaultCarrier(copies))
}

// netFaultSpan returns ids[lo:hi], the identities of the messages lo to hi of
// the batch ids travels with, clamped to ids; nil when ids is nil (a batch
// that carries no identities).
func netFaultSpan(ids []netFaultCopy, lo, hi int) []netFaultCopy {
	if ids == nil {
		return nil
	}
	hi = min(hi, len(ids))
	return ids[min(lo, hi):hi]
}

// done releases every held copy of f, written or discarded, once the write
// returned.
func (f *netFaultFlight) done() {
	n := netFaultHeld(f.ids)
	f.ids = nil
	for range n {
		netFaultReleaseCopy()
	}
}

// drop releases every held copy still registered with sq, whose worker
// exited.
func (nf *netFaultTracker) drop(sq *sendQueue) {
	nf.mu.Lock()
	n := 0
	for _, fifo := range nf.queued[sq] {
		n += netFaultHeld(fifo)
	}
	delete(nf.queued, sq)
	nf.mu.Unlock()
	for range n {
		netFaultReleaseCopy()
	}
}

// netFaultHeld counts the identified copies of fifo.
func netFaultHeld(fifo []netFaultCopy) int {
	n := 0
	for _, c := range fifo {
		if c.id != 0 {
			n++
		}
	}
	return n
}

// netFaultCarry appends the carrier of ids, the identities of mb's messages
// in order, to mb's messages in an
// integration build and returns the batch's payload size with it; in a
// normal build it returns payloadSize and leaves mb alone.
func (t *QUICTransport) netFaultCarry(mb *proto.MessageBatch, ids []netFaultCopy, payloadSize int) int {
	if !netFaultEnabled || t.netFault == nil {
		return payloadSize
	}
	mb.Requests = netFaultCarrying(mb.Requests, ids)
	return mb.Size()
}

// netFaultCarrierHint marks the carrier message (with ShardID
// math.MaxUint64, which no shard uses).
const netFaultCarrierHint = 0x6e65746661756c74

// netFaultCarrier is the message a frame appends after its messages in an
// integration build: entry i carries message i's identity as Index (send)
// and Term (plan generation). netFaultObserver strips it on receipt.
func netFaultCarrier(copies []netFaultCopy) proto.Message {
	entries := make([]proto.Entry, len(copies))
	for i, c := range copies {
		entries[i] = proto.Entry{Index: c.id, Term: c.gen}
	}
	return proto.Message{
		Type:    proto.Replicate,
		ShardID: math.MaxUint64,
		Hint:    netFaultCarrierHint,
		Entries: entries,
	}
}

// netFaultCarrierSize bounds the bytes a carrier adds to a frame of n
// messages.
func netFaultCarrierSize(n int) int {
	copies := make([]netFaultCopy, n)
	for i := range copies {
		copies[i] = netFaultCopy{id: math.MaxUint64, gen: math.MaxUint64}
	}
	c := netFaultCarrier(copies)
	return c.Size()
}

// isNetFaultCarrier reports whether m is a carrier.
func isNetFaultCarrier(m *proto.Message) bool {
	return m.ShardID == math.MaxUint64 && m.Hint == netFaultCarrierHint
}

// netFaultStreamTrailerSize is the size of the stream identity an
// integration build appends to each snapshot chunk frame.
const netFaultStreamTrailerSize = 8

// netFaultStampChunk appends the snapshot stream identity to a marshaled
// chunk frame (integration builds only); the receiver reads it back with
// netFaultChunkStream after decoding the chunk.
func netFaultStampChunk(frame []byte, stream uint64) ([]byte, int) {
	frame = binary.LittleEndian.AppendUint64(frame, stream)
	return frame, len(frame)
}

// netFaultChunkStream returns the stream identity a frame carries after the
// used bytes its chunk decoded from. The decoder reports how many bytes the
// chunk took, so a stamped frame is exactly one trailer longer than that and
// a frame without one (from a sender built without the integration hooks, or
// built by hand) has nothing after it; anything else carries no identity and
// yields 0, and the chunk is decoded the same either way.
func netFaultChunkStream(frame []byte, used int) uint64 {
	if used < 0 || len(frame)-used != netFaultStreamTrailerSize {
		return 0
	}
	return binary.LittleEndian.Uint64(frame[used:])
}

// netFaultReleaseCopy is how a held copy is released: netFaultRelease, which
// a test replaces to count the releases.
var netFaultReleaseCopy = netFaultRelease

// netFaultSend is how Send registers an identified send: netFaultSent, which
// a test replaces to see the identities sent.
var netFaultSend = netFaultSent

// netFaultSnapshotOpening, when set (tests only), runs in both snapshot send
// paths of an integration build after the destination is resolved and before
// the connection and the stream are had: a test blocks it to take a mark
// while a stream is still opening.
var netFaultSnapshotOpening func()

// netFaultSnapshotChunkWritten, when set (tests only), runs in SendSnapshot
// of an integration build after chunk i of the stream is written: a test
// blocks it to install a cut between two chunks of a transfer in progress.
var netFaultSnapshotChunkWritten func(i int)

// netFaultSnapshotChunkCleared, when set (tests only), runs on both snapshot
// send paths of an integration build after chunk i cleared the cut check and
// before it is written: a test blocks it to install a cut between the check
// and the write. For the final chunk it runs inside the step that holds cut
// changes back until the write returns.
var netFaultSnapshotChunkCleared func(i uint64)

// netFaultSnapshotReceiving, when set (tests only), runs on the receive path
// of an integration build once every chunk of a stream arrived, before the
// reception is reported: a test blocks it to have the reception land inside
// a cut window. It is read on a receive goroutine the test does not join,
// so it is set and cleared atomically.
var netFaultSnapshotReceiving atomic.Pointer[func()]

// netFaultSnapshotWrite runs write, the write of chunk i of the snapshot
// stream nfStream from->to, and reports whether the chunk cleared the cut and
// the error of write. In an integration build the chunk is checked against
// the cut first and, when it clears, the test hook
// netFaultSnapshotChunkCleared runs before write; the final chunk is
// checked, written and, once its write returns, recorded finished in one step
// against cut changes, so no cut falls between a completed final write and
// its finish. Every chunk clears in a normal build.
func netFaultSnapshotWrite(from, to, nfStream, i uint64, final bool, write func() error) (bool, error) {
	if !netFaultEnabled {
		return true, write()
	}
	return netFaultSnapshotChunkWrite(from, to, nfStream, final, func() error {
		if netFaultSnapshotChunkCleared != nil {
			netFaultSnapshotChunkCleared(i)
		}
		return write()
	})
}

// netFaultSnapshotReception reports, in an integration build, that the
// receiver of the link from->to received every chunk of the snapshot stream
// identified stream, once its final chunk is validated: before that chunk's
// rate-limit sleep and before its handler runs. Either can run past a rejoin
// (a handler waits on the local Raft verdict), and the leak check judges the
// reception, not those waits. The
// test hook netFaultSnapshotReceiving runs first. It does nothing in a normal
// build.
func netFaultSnapshotReception(from, to, stream uint64) {
	if !netFaultEnabled {
		return
	}
	if hook := netFaultSnapshotReceiving.Load(); hook != nil {
		(*hook)()
	}
	netFaultSnapshotReceived(from, to, stream)
}

// writeSnapshotChunkFrame writes buf, the encoded chunk idx of a snapshot for
// replica of shard, as one frame under a fresh write deadline.
func writeSnapshotChunkFrame(stream *quic.Stream, buf []byte, frameVer byte, shardID, replicaID, idx uint64) error {
	if err := stream.SetWriteDeadline(time.Now().Add(snapshotChunkWriteDeadline)); err != nil {
		return err
	}
	if err := writeFrameAt(stream, buf, FlagNone, frameVer); err != nil {
		return &SnapshotChunkWriteTimeoutError{
			ShardID:   shardID,
			ReplicaID: replicaID,
			ChunkID:   idx,
			Err:       err,
		}
	}
	return nil
}

// netFaultReceive is how netFaultObserver reports a received message:
// netFaultReceived, which a test replaces to count the reports.
var netFaultReceive = netFaultReceived

// netFaultObserver wraps the message handler in integration builds (see
// NewQUICTransport). It strips the carrier its sender appended to a batch
// and reports to the injector, before handing the batch on, every message it
// receives except heartbeats under the identity the carrier gives it: the
// injector judges reordering by the order the receiver took each send in,
// not by the order a send queue took them. A message without an identity (a
// send outside any plan) is not reported.
type netFaultObserver struct {
	MessageHandler
}

// HandleMessage reports each identified non-heartbeat message of batch to
// the injector and passes the batch, without its carrier, to the wrapped
// handler.
func (o netFaultObserver) HandleMessage(batch proto.MessageBatch, peer PeerAuth) error {
	n := len(batch.Requests)
	if n > 0 && isNetFaultCarrier(&batch.Requests[n-1]) {
		ids := batch.Requests[n-1].Entries
		batch.Requests = batch.Requests[:n-1]
		for i := range batch.Requests {
			m := &batch.Requests[i]
			if i < len(ids) && ids[i].Index != 0 && !isHeartbeatMessage(m.Type) {
				netFaultReceive(m.From, m.To, ids[i].Index, ids[i].Term)
			}
		}
	}
	return o.MessageHandler.HandleMessage(batch, peer)
}

// netFaultKey hashes what the wire carries of m. Only the sending side uses it:
// offer files the identity of a queued message under this key, and take finds it
// again when the queue's worker takes the message. Origin never crosses the
// wire and is left out.
func netFaultKey(m *proto.Message) uint64 {
	h := fnv.New64a()
	var b [8]byte
	word := func(v uint64) {
		binary.LittleEndian.PutUint64(b[:], v)
		_, _ = h.Write(b[:])
	}
	reject := uint64(0)
	if m.Reject {
		reject = 1
	}
	for _, v := range [...]uint64{
		m.Type, m.From, m.To, m.ShardID, m.ReplicaID, m.Term, m.LogTerm, m.LogIndex,
		m.Commit, reject, m.Hint, m.Snapshot.Index, m.Snapshot.Term, uint64(len(m.Entries)),
	} {
		word(v)
	}
	for i := range m.Entries {
		e := &m.Entries[i]
		word(e.Index)
		word(e.Term)
		word(e.Type)
		word(uint64(len(e.Cmd)))
		_, _ = h.Write(e.Cmd)
	}
	return h.Sum64()
}

// debugEnabled reports whether the default logger would emit a Debug record.
// The variadic slog.Debug form builds its []any and boxes every value at the
// call site before the handler's Enabled check runs, so high-frequency drop
// paths must gate on this instead of calling slog.Debug unconditionally.
func debugEnabled() bool {
	return slog.Default().Enabled(context.Background(), slog.LevelDebug)
}

// copySnapshotRefs replaces every reference-typed field reachable from a
// snapshot's metadata with an owned copy, so the transport's asynchronous
// marshal never races a caller mutating the original.
// Every map on the membership is covered, including the two authorization maps:
// Identities was missed when it was added, and a snapshot whose identity map is
// mutated between the enqueue and the marshal would ship a configuration that
// authorizes a different set of replicas than the one the caller submitted.
func copySnapshotRefs(s *proto.Snapshot) {
	s.Membership.Addresses = copyAddrMap(s.Membership.Addresses)
	s.Membership.Observers = copyAddrMap(s.Membership.Observers)
	s.Membership.Witnesses = copyAddrMap(s.Membership.Witnesses)
	s.Membership.Identities = copyAddrMap(s.Membership.Identities)
	s.Membership.RemovedIdentities = copyAddrMap(s.Membership.RemovedIdentities)
	if s.Membership.Removed != nil {
		removed := make(map[uint64]bool, len(s.Membership.Removed))
		for k, v := range s.Membership.Removed {
			removed[k] = v
		}
		s.Membership.Removed = removed
	}
}

// copyAddrMap returns an owned copy of a replica-ID-to-address map, or nil
// when the source is nil (preserving the distinction the wire format keeps).
func copyAddrMap(src map[uint64]string) map[uint64]string {
	if src == nil {
		return nil
	}
	dst := make(map[uint64]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

// enqueueToTarget resolves the per-target send queue and enqueues msg on the
// appropriate channel (heartbeat-priority or data). It returns false only when
// the transport is stopped (the queue could not be created). A queue retired
// or idle-pruned concurrently is replaced before msg is offered (tryEnqueue),
// so msg never lands in an orphaned channel and never enters two queues.
func (t *QUICTransport) enqueueToTarget(addr string, msg proto.Message, debugOn bool) bool {
	if netFaultEnabled && t.netFault != nil {
		// Register the message, unidentified, so the identities of equal
		// messages queued after it stay paired with their own copies.
		return t.netFault.queue(t, addr, msg, netFaultCopy{}, debugOn)
	}
	running, _ := t.enqueue(addr, msg, debugOn)
	return running
}

// enqueue is enqueueToTarget reporting, besides whether the transport still
// runs, whether msg entered a send queue: queued is false when the queue was
// full and the message was dropped.
func (t *QUICTransport) enqueue(addr string, msg proto.Message, debugOn bool) (running, queued bool) {
	running, sq := t.enqueueInto(addr, msg, debugOn)
	return running, sq != nil
}

// enqueueInto is enqueue reporting the send queue msg entered, nil when it
// entered none. A full queue drops msg and reports it through the metrics and
// debug log, after the message was offered.
func (t *QUICTransport) enqueueInto(addr string, msg proto.Message, debugOn bool) (running bool, into *sendQueue) {
	sq, res := t.tryEnqueue(addr, msg)
	switch res {
	case enqueueStopped:
		return false, nil
	case enqueueFull:
		t.noteQueueFull(addr, msg, debugOn)
		return true, nil
	}
	return true, sq
}

// enqueueResult is what tryEnqueue did with a message.
type enqueueResult uint8

const (
	// enqueueStopped: the transport stopped; msg entered no queue.
	enqueueStopped enqueueResult = iota
	// enqueueFull: the target's queue was full; msg was dropped.
	enqueueFull
	// enqueued: msg entered exactly one send queue, which a worker drains.
	enqueued
)

// tryEnqueue offers msg to addr's send queue without blocking and invokes no
// callback, so a caller may hold a lock across it. Heartbeats go to the
// priority channel so they are never blocked behind a backlog of data
// messages.
//
// The offer is atomic with retirement: it runs under sendQueuesMu (read),
// while a queue is closed (retireSendQueue, the worker's idle prune) only
// under that lock (write), so a message enters a queue only while it is open
// and enters exactly one queue. A queue found closed is replaced by a fresh
// one before the message is offered. An idle prune checks that the channels
// are empty under the same lock, so a message that entered a queue is always
// drained by its worker.
func (t *QUICTransport) tryEnqueue(addr string, msg proto.Message) (*sendQueue, enqueueResult) {
	hb := isHeartbeatMessage(msg.Type)
	for {
		sq := t.getOrCreateSendQueue(addr)
		if sq == nil {
			return nil, enqueueStopped
		}
		if t.enqueueRaceHook != nil {
			t.enqueueRaceHook(addr)
		}
		ch := sq.ch
		if hb {
			ch = sq.hbCh
		}
		t.sendQueuesMu.RLock()
		if sq.closed.Load() {
			// Retired or pruned since it was resolved: take a fresh queue.
			t.sendQueuesMu.RUnlock()
			continue
		}
		if t.enqueueOfferHook != nil {
			t.enqueueOfferHook(addr)
		}
		var size uint64
		limit := t.sendQueueByteLimit()
		if limit != 0 && !hb {
			size = uint64(msg.Size())
			if !sq.reserve(size, limit) {
				t.sendQueuesMu.RUnlock()
				return nil, enqueueFull
			}
		}
		select {
		case ch <- msg:
			t.sendQueuesMu.RUnlock()
			return sq, enqueued
		default:
			if size != 0 {
				sq.release(size)
			}
			t.sendQueuesMu.RUnlock()
			return nil, enqueueFull
		}
	}
}

// sendQueueByteLimit is the byte limit of each send queue, 0 when queues
// are not bounded by bytes (Config.MaxSendQueueBytes 0 or math.MaxUint64).
func (t *QUICTransport) sendQueueByteLimit() uint64 {
	if l := t.cfg.MaxSendQueueBytes; l != math.MaxUint64 {
		return l
	}
	return 0
}

// tookQueued gives back the bytes msg was counted for when sq's worker
// took it from sq.ch.
func (t *QUICTransport) tookQueued(sq *sendQueue, msg proto.Message) {
	if t.sendQueueByteLimit() != 0 {
		sq.release(uint64(msg.Size()))
	}
}

// closeSendQueue is the end of sq's worker for good. It marks sq closed
// under sendQueuesMu (write) before anything else, as retirement and the
// idle prune do: a producer checks closed and offers under the read lock
// (tryEnqueue), so after this point no message enters sq, and a producer
// that still holds sq takes a fresh queue or, on a stopped transport, is
// refused. It then releases the netfault copies sq holds and, when queues
// are bounded by bytes, drops the data messages sq still holds and gives
// back their bytes, so the count ends at zero. The caller must not hold
// sendQueuesMu: the worker's stop path, its terminal exit after a panic
// and the supervisor's stopped callback call it without the lock.
func (t *QUICTransport) closeSendQueue(sq *sendQueue) {
	t.sendQueuesMu.Lock()
	sq.closed.Store(true)
	t.sendQueuesMu.Unlock()
	t.netFaultDropQueue(sq)
	if t.sendQueueByteLimit() == 0 {
		return
	}
	for {
		select {
		case m := <-sq.ch:
			t.tookQueued(sq, m)
		default:
			return
		}
	}
}

// noteQueueFull reports a message dropped on a full send queue. Raft
// retransmits it on the next heartbeat or replicate cycle.
func (t *QUICTransport) noteQueueFull(addr string, msg proto.Message, debugOn bool) {
	if debugOn {
		// Debug level: backpressure can be high-frequency under load.
		if isHeartbeatMessage(msg.Type) {
			slog.Debug("heartbeat queue backpressure",
				"target", addr,
				"shard", msg.ShardID,
				"msg_type", proto.MessageTypeName(msg.Type),
			)
		} else {
			slog.Debug("send queue backpressure",
				"target", addr,
				"shard", msg.ShardID,
				"msg_type", proto.MessageTypeName(msg.Type),
				"queue_cap", defaultSendQueueLen,
			)
		}
	}
	if t.metrics != nil {
		t.metrics.IncMessagesDropped(msg.ShardID, msg.To, dropReasonQueueFull)
	}
}

// getOrCreateSendQueue returns the send queue for the given target address,
// creating one (with a background sender goroutine) if it does not exist.
// Returns nil if the transport is stopped. The fast path uses RLock for
// minimal contention on repeated sends to the same set of targets.
func (t *QUICTransport) getOrCreateSendQueue(target string) *sendQueue {
	if t.stopped.Load() {
		return nil
	}

	// Fast path: queue already exists and is not pruned.
	t.sendQueuesMu.RLock()
	sq, ok := t.sendQueues[target]
	t.sendQueuesMu.RUnlock()
	if ok && !sq.closed.Load() {
		return sq
	}

	// Slow path: create a new queue and start its sender goroutine.
	t.sendQueuesMu.Lock()
	if t.stopped.Load() {
		t.sendQueuesMu.Unlock()
		return nil
	}
	// Double-check after acquiring write lock. A queue that has been marked
	// closed by an idle-pruning worker is treated as absent: the worker sets
	// closed=true and deletes the map entry under this same lock, so any
	// entry we observe here as closed is mid-prune and must be replaced.
	sq, ok = t.sendQueues[target]
	if ok && !sq.closed.Load() {
		t.sendQueuesMu.Unlock()
		return sq
	}
	sq = &sendQueue{
		ch:   make(chan proto.Message, defaultSendQueueLen),
		hbCh: make(chan proto.Message, 64),
	}
	t.sendQueues[target] = sq
	// A worker a runtime.Goexit ended while the transport stops is not
	// restarted: the supervisor's stopped callback releases the copies its
	// queue still holds.
	supervise.Supervise(&t.wg, t.stopC, func() { t.sendQueueWorker(target, sq) }, func() { t.closeSendQueue(sq) })
	t.sendQueuesMu.Unlock()
	return sq
}

// retireSendQueue removes the per-target send queue for target, following the
// worker's own prune protocol: mark the queue closed and delete the map entry
// under sendQueuesMu (write). A producer checks closed and sends under the read
// lock (tryEnqueue), so it either sent before the retirement or finds the queue
// closed and takes a fresh one. A message is never sent to a retired queue.
//
// The worker goroutine is not stopped here — its channels may still hold
// messages, and closing a channel a producer may be sending on would panic. It
// drains what is buffered, finds the queue idle, and retires itself; the
// identity check on its own prune keeps it from deleting a queue created after
// this one was retired.
func (t *QUICTransport) retireSendQueue(target string) {
	t.sendQueuesMu.Lock()
	if sq, ok := t.sendQueues[target]; ok {
		sq.closed.Store(true)
		delete(t.sendQueues, target)
	}
	t.sendQueuesMu.Unlock()
}

// sendQueueWorker is the per-target sender goroutine. It drains the send
// queue channels, batches messages, and delivers them via sendToTarget.
// The goroutine exits when stopC is closed or after sendQueueIdleTimeout
// of inactivity. Idle pruning prevents goroutine and memory leaks when
// cluster membership changes over time: removed nodes' send queues are
// cleaned up automatically instead of persisting until transport shutdown.
//
// Priority: heartbeat messages (in hbCh) are always drained before data
// messages (in ch). This prevents leader election instability under heavy
// replication load, where data messages could otherwise fill the queue and
// delay heartbeats past the election timeout.
//
// Batching strategy: after reading the first message, drain all remaining
// buffered messages (up to 256 for data, 16 for heartbeats) into a batch
// before sending. This amortizes QUIC frame overhead and reduces the number
// of stream writes per batch.
//
// It runs under supervise.Supervise, which counts it in t.wg and starts it
// again on a fresh goroutine if a runtime.Goexit ends it.
func (t *QUICTransport) sendQueueWorker(target string, sq *sendQueue) {
	for t.sendQueueWorkerOnce(target, sq) {
		if !supervise.AwaitRestart(t.stopC) {
			// Terminal exit after a panic: no worker drains sq again, so
			// the copies it still holds are released. A restart keeps them
			// queued for the next iteration.
			t.closeSendQueue(sq)
			return
		}
	}
}

// netFaultDropQueue releases every identified copy still registered with sq,
// whose worker has ended for good (integration builds only; a no-op without
// a tracker).
func (t *QUICTransport) netFaultDropQueue(sq *sendQueue) {
	if netFaultEnabled && t.netFault != nil {
		t.netFault.drop(sq)
	}
}

// sendQueueWorkerOnce runs one iteration of the send queue worker loop
// and recovers from panics. Returns true if the worker panicked, false
// if it returned normally (via stop signal or idle timeout).
func (t *QUICTransport) sendQueueWorkerOnce(target string, sq *sendQueue) (panicked bool) {
	normalReturn := false
	defer func() {
		if r, abnormal := supervise.ClassifyExit(recover(), normalReturn); abnormal {
			panicked = true
			stack := debug.Stack()
			logRecovered("sendQueueWorker panic recovered, restarting", r, stack,
				"target", target,
				"error", &WorkerPanicError{WorkerName: "sendQueueWorker", Target: target, Value: r, Stack: stack})
		}
	}()
	t.drainSendQueue(target, sq)
	normalReturn = true
	return false
}

// drainSendQueue is the send queue worker's body: it sends what sq holds to
// target until the transport stops or the queue is pruned idle.
func (t *QUICTransport) drainSendQueue(target string, sq *sendQueue) {
	// Pre-size to the drain cap (1 initial + up to 255 more = 256) so a full
	// burst does not force a slice re-grow on the send path.
	if sq.batch == nil {
		sq.batch = make([]proto.Message, 0, 256)
	}
	if sq.hbBatch == nil {
		sq.hbBatch = make([]proto.Message, 0, maxHeartbeatsPerWrite)
	}
	idleTimer := time.NewTimer(sendQueueIdleTimeout)
	defer idleTimer.Stop()

	resetIdleTimer := func() {
		if !idleTimer.Stop() {
			select {
			case <-idleTimer.C:
			default:
			}
		}
		idleTimer.Reset(sendQueueIdleTimeout)
	}

	for {
		// Priority check: if heartbeats are pending, handle them first.
		// This non-blocking select ensures heartbeats are never starved
		// by a backlog of data messages in the main channel.
		select {
		case msg := <-sq.hbCh:
			t.sendHeartbeatsFrom(target, sq, msg, maxHeartbeatsPerWrite)
			resetIdleTimer()
			continue
		default:
		}

		// Blocking select: wait for any message type, stop signal, or idle timeout.
		select {
		case <-t.stopC:
			t.closeSendQueue(sq)
			return
		case msg := <-sq.hbCh:
			t.sendHeartbeatsFrom(target, sq, msg, maxHeartbeatsPerWrite)
		case <-idleTimer.C:
			// No messages sent for sendQueueIdleTimeout. Remove
			// ourselves from the map and exit. The next Send to
			// this target will re-create the queue.
			//
			// Between the select picking the idle timer case and
			// acquiring the lock, a concurrent Send() may have
			// enqueued a message. Check under the lock whether the
			// channels are non-empty; if so, keep the entry alive.
			t.sendQueuesMu.Lock()
			if len(sq.ch) > 0 || len(sq.hbCh) > 0 {
				t.sendQueuesMu.Unlock()
				resetIdleTimer()
				continue
			}
			// Mark the queue closed under the write lock, and only now that
			// both channels are empty. A producer checks closed and sends
			// under the read lock (tryEnqueue), so no message can enter this
			// queue after the check above. A producer that already holds this
			// *sendQueue finds it closed and takes a fresh queue. A message
			// enters exactly one queue, and that queue's worker drains it.
			//
			// Delete only while the map still points at our queue: an explicit
			// retirement (retireSendQueue, on a committed member removal) may
			// already have removed this entry and a later Send created a fresh
			// queue and worker at the same key. Deleting unconditionally would
			// evict that live queue from the map without marking it closed,
			// leaving two workers draining two channels for one target.
			sq.closed.Store(true)
			if cur, ok := t.sendQueues[target]; ok && cur == sq {
				delete(t.sendQueues, target)
			}
			t.sendQueuesMu.Unlock()
			t.netFaultDropQueue(sq)
			slog.Debug("send queue idle pruned", "target", target)
			return
		case msg := <-sq.ch:
			t.tookQueued(sq, msg)
			batch := sq.batch[:0]
			batch = append(batch, msg)

			// Drain additional buffered messages for batching.
		drainLoop:
			for range 255 {
				select {
				case m := <-sq.ch:
					t.tookQueued(sq, m)
					batch = append(batch, m)
				default:
					break drainLoop
				}
			}

			sq.batch = batch[:0]
			// The send clears batch, however it ends (see sendQueuedFrom).
			t.sendQueued(target, sq, batch)
		}

		// Reset the idle timer after a successful send.
		resetIdleTimer()
	}
}

// maxHeartbeatsPerWrite is the most heartbeats a send queue's worker takes
// from hbCh for one write.
const maxHeartbeatsPerWrite = 16

// sendHeartbeatsFrom writes first and up to min(limit, maxHeartbeatsPerWrite)-1
// more heartbeats waiting in sq.hbCh as one batch, which the send clears. It
// returns the number of heartbeats it took, first included, whether or not the
// write succeeded. Only sq's worker calls it.
func (t *QUICTransport) sendHeartbeatsFrom(target string, sq *sendQueue, first proto.Message, limit int) int {
	limit = min(limit, maxHeartbeatsPerWrite)
	hb := sq.hbBatch[:0]
	hb = append(hb, first)
drain:
	for len(hb) < limit {
		select {
		case m := <-sq.hbCh:
			hb = append(hb, m)
		default:
			break drain
		}
	}
	n := len(hb)
	sq.hbBatch = hb[:0]
	t.sendQueuedFrom(target, sq, hb, nil) // clears hb, however the send ends
	return n
}

// sendHeartbeatsBetweenFrames writes every heartbeat waiting in sq.hbCh when
// it is called, in groups of at most maxHeartbeatsPerWrite, between two data
// frames of the batch sq's worker is writing: a heartbeat then waits for at
// most the data frame being written, not for the whole batch. A nil sq (a
// batch no worker took, or a heartbeat batch) does nothing. The data frames
// keep their order, and each keeps its own netfault identities: the heartbeats
// take theirs from sq in a flight of their own.
func (t *QUICTransport) sendHeartbeatsBetweenFrames(target string, sq *sendQueue) {
	if sq == nil {
		return
	}
	// The count is read once: heartbeats queued while these are written wait
	// for the next frame, so a fast producer cannot hold back the data frames
	// left in this batch.
	for n := len(sq.hbCh); n > 0; {
		select {
		case m := <-sq.hbCh:
			n -= t.sendHeartbeatsFrom(target, sq, m, n)
		default:
			return
		}
	}
}

// sendQueued is sendToTarget for a batch sq's worker took. In an
// integration build it moves the batch's identities, registered with sq, to
// the frames that write it and releases each held copy once the write
// returned. It clears batch, as sendQueuedFrom does.
func (t *QUICTransport) sendQueued(target string, sq *sendQueue, batch []proto.Message) {
	t.sendQueuedFrom(target, sq, batch, sq)
}

// sendQueuedFrom is sendQueued writing, between two data frames of batch,
// the heartbeats waiting in hb (see sendHeartbeatsBetweenFrames); hb is nil
// when batch is itself a heartbeat batch, so a heartbeat write never nests.
//
// It clears batch on every way out. The worker's batches are scratch slices
// that outlive the send, and a slot keeps its message's entries and snapshot
// metadata reachable until a later batch overwrites it. A metrics callback can
// end the send in a panic or a runtime.Goexit, which skips whatever the caller
// does after this returns, so the clear is deferred here, once per send.
func (t *QUICTransport) sendQueuedFrom(target string, sq *sendQueue, batch []proto.Message, hb *sendQueue) {
	defer clear(batch)
	var f *netFaultFlight
	if netFaultEnabled && t.netFault != nil {
		f = t.netFault.take(sq, batch)
		defer f.done()
	}
	t.sendToTarget(target, batch, f.netFaultIDs(), hb)
}

// sendToTarget dispatches a batch of messages to a single target, routing
// heartbeat-only batches through the fast path. Extracted from Send() to
// share logic between the single-target and parallel multi-target paths.
//
// Every message is pinned to its destination: it is written only over a
// connection whose peer presents the identity membership binds to the replica
// it is for (Config.ReplicaIdentity). Connections are keyed by address and
// shared by every replica routed there, and address learning lets a member of
// any shard move its own route onto another replica's address, so the batch
// is split by destination identity — nearly always a single group, since every
// replica a node hosts presents that node's identity — and each group carries
// its identity down to the connection it takes (getStream, getConnection),
// through any re-dial or retry on the way.
func (t *QUICTransport) sendToTarget(target string, batch []proto.Message, ids []netFaultCopy, hb *sendQueue) {
	if t.cfg.ReplicaIdentity == nil || len(batch) == 0 {
		t.sendGroup(target, "", batch, ids, hb)
		return
	}
	want := t.cfg.ReplicaIdentity(batch[0].ShardID, batch[0].To)
	for i := 1; i < len(batch); i++ {
		if t.cfg.ReplicaIdentity(batch[i].ShardID, batch[i].To) != want {
			t.sendMixedGroupsFrom(target, batch, ids, hb)
			return
		}
	}
	if want == "" {
		t.dropUnbound(target, batch)
		return
	}
	t.sendGroup(target, want, batch, ids, hb)
}

// sendGroupOf is the messages of one destination identity, with the netfault
// identity of each (nil outside an integration build) beside it.
type sendGroupOf struct {
	msgs []proto.Message
	ids  []netFaultCopy
}

// sendMixedGroups sends a batch whose messages are for replicas bound to
// different identities, one group per identity, in the order each identity
// first appears; order within a group is preserved. Each message's netfault
// identity travels in its group with it, so a group dropped or sent out of
// batch order never shifts an identity onto another message.
func (t *QUICTransport) sendMixedGroups(target string, batch []proto.Message, ids []netFaultCopy) {
	t.sendMixedGroupsFrom(target, batch, ids, nil)
}

// sendMixedGroupsFrom is sendMixedGroups writing the heartbeats waiting in hb
// between data frames (see sendHeartbeatsBetweenFrames).
func (t *QUICTransport) sendMixedGroupsFrom(target string, batch []proto.Message, ids []netFaultCopy, hb *sendQueue) {
	var order []string
	groups := make(map[string]*sendGroupOf)
	for i := range batch {
		want := t.cfg.ReplicaIdentity(batch[i].ShardID, batch[i].To)
		g, seen := groups[want]
		if !seen {
			g = &sendGroupOf{}
			groups[want] = g
			order = append(order, want)
		}
		g.msgs = append(g.msgs, batch[i])
		if ids != nil {
			g.ids = append(g.ids, netFaultSpan(ids, i, i+1)...)
		}
	}
	for _, want := range order {
		g := groups[want]
		if want == "" {
			t.dropUnbound(target, g.msgs)
			continue
		}
		t.sendGroup(target, want, g.msgs, g.ids, hb)
	}
}

// dropUnbound drops messages for replicas no identity is bound to: with
// pinning enabled there is no peer they may be written to.
func (t *QUICTransport) dropUnbound(target string, msgs []proto.Message) {
	for i := range msgs {
		t.dropIdentityMismatch(target, &msgs[i])
	}
}

// sendGroup sends messages that must all reach the peer presenting want; ids
// holds their netfault identities in order (nil outside an integration
// build).
func (t *QUICTransport) sendGroup(target, want string, batch []proto.Message, ids []netFaultCopy, hb *sendQueue) {
	if t.hbPrefix != nil && isHeartbeatBatch(batch) {
		t.sendHeartbeatBatch(target, want, batch)
	} else {
		t.sendBatchCarrying(target, want, batch, ids, hb)
	}
}

// streamDropReason is the drop label for a batch whose stream could not be
// had: identity_mismatch when the peer at target is not its destination.
func streamDropReason(err error) string {
	if _, mismatch := errors.AsType[*DialIdentityError](err); mismatch {
		return dropReasonIdentityMismatch
	}
	return dropReasonStreamUnavailable
}

// incBatchDropped records one IncMessagesDropped sample per message in a
// dropped batch, so the counter measures messages rather than batches. No-op
// when metrics are disabled.
func (t *QUICTransport) incBatchDropped(msgs []proto.Message, reason string) {
	if t.metrics == nil {
		return
	}
	for i := range msgs {
		t.metrics.IncMessagesDropped(msgs[i].ShardID, msgs[i].To, reason)
	}
}

// sendBatch delivers a batch of messages to target, splitting it into as many
// frames as it takes. A batch is a coalescing artifact of the send queue, not a
// unit the peer sees, so it must never be all-or-nothing:
//
//   - Messages whose combined marshaled size exceeds MaxFrameSize are split
//     across consecutive frames on the same (ordered) stream, instead of being
//     dropped together on a MarshalFrame failure.
//   - A message no peer can accept — more entries than
//     proto.MaxEntriesPerMessage, or bigger on its own than a frame — is
//     dropped here, before it is written. Writing it makes the peer's decoder
//     reject the frame and reset the stream, which the sender can only read as
//     an I/O failure; the batch is then retried unchanged and the loop is
//     unbounded. Dropping it also stops one unsendable message from taking the
//     rest of its batch (heartbeats included) down with it.
//
// It sends to a destination with no bound identity and carries no netfault
// identities; the send workers call sendBatchCarrying directly.
func (t *QUICTransport) sendBatch(target string, msgs []proto.Message) {
	t.sendBatchCarrying(target, "", msgs, nil, nil)
}

// sendBatchCarrying is sendBatch whose frames carry the netfault identities
// ids holds for msgs, ids[i] beside msgs[i]: a frame carries the identities
// of exactly the messages it writes, and a message dropped as unsendable
// takes its identity with it. After each data frame it writes the heartbeats
// waiting in hb (nil: none), so a heartbeat waits for at most one data frame.
func (t *QUICTransport) sendBatchCarrying(target, want string, msgs []proto.Message, ids []netFaultCopy, hb *sendQueue) {
	headerSize := batchHeaderSize(t.localAddr())
	if netFaultEnabled && t.netFault != nil {
		// Room for the identity carrier sendFrame appends.
		headerSize += netFaultCarrierSize(len(msgs))
	}
	for len(msgs) > 0 {
		n, payload, err := sendableGroup(headerSize, msgs)
		if err != nil {
			t.dropUnsendable(target, &msgs[0], headerSize, err)
			msgs = msgs[1:]
			ids = netFaultSpan(ids, 1, len(ids))
			continue
		}
		t.sendFrame(target, want, msgs[:n], payload, netFaultSpan(ids, 0, n))
		msgs = msgs[n:]
		ids = netFaultSpan(ids, n, len(ids))
		t.sendHeartbeatsBetweenFrames(target, hb)
	}
}

// dropUnsendable records and reports a message the transport refuses to write.
// It is logged at Error because it is a producer defect — raft must bound both
// the byte size (Config.MaxApplyEntrySize) and the entry count
// (proto.MaxEntriesPerMessage) of every message it builds — and because the
// data in it is never delivered: the peer waiting on those entries stalls
// until the producer stops emitting the same message.
func (t *QUICTransport) dropUnsendable(target string, msg *proto.Message, headerSize int, reason error) {
	slog.Error("transport: dropping message that cannot be framed; the peer will not receive it until the producer bounds this message",
		"target", target,
		"shard", msg.ShardID,
		"to", msg.To,
		"msg_type", proto.MessageTypeName(msg.Type),
		"entries", len(msg.Entries),
		"message_bytes", msg.Size(),
		"batch_header_bytes", headerSize,
		"max_frame_size", MaxFrameSize,
		"max_entries_per_message", proto.MaxEntriesPerMessage,
		"error", reason,
	)
	if t.metrics != nil {
		t.metrics.IncMessagesDropped(msg.ShardID, msg.To, dropReasonUnsendable)
	}
}

// peerRejectionLogInterval rate-limits the peer-rejection warning. It matches
// protocolViolationLogInterval so the two ends of the same event are sampled at
// the same cadence.
const peerRejectionLogInterval = 10 * time.Second

// recordPeerFrameRejection counts a frame the peer's decoder refused and emits
// a rate-limited warning carrying the running total, so a storm is visible as a
// number even though the log lines are sampled.
func (t *QUICTransport) recordPeerFrameRejection(target string, shardID uint64, batchSize int, err error) {
	total := t.peerFrameRejections.Add(1)

	now := time.Now().UnixNano()
	last := t.lastPeerRejectionLog.Load()
	if now-last < int64(peerRejectionLogInterval) {
		return
	}
	if !t.lastPeerRejectionLog.CompareAndSwap(last, now) {
		return
	}
	slog.Warn("transport: peer rejected a frame; batch dropped, connection kept",
		"target", target,
		"shard", shardID,
		"batch_size", batchSize,
		"total_rejections", total,
		"rate_limit", peerRejectionLogInterval,
		"error", err,
	)
}

// PeerFrameRejections returns the number of frames peers have rejected since
// this transport started.
func (t *QUICTransport) PeerFrameRejections() uint64 {
	return t.peerFrameRejections.Load()
}

// sendFrame marshals msgs as one MessageBatch and writes it as a single framed
// payload to the appropriate stream for the target. payloadSize is the size
// sendBatch already measured the group at, which it has verified fits a frame;
// a stale value can only under-size the buffer, which MarshalTo reports as
// ErrBufferTooSmall on the drop path below. Errors are logged and dropped.
func (t *QUICTransport) sendFrame(target, want string, msgs []proto.Message, payloadSize int, ids []netFaultCopy) { //nolint:gocognit // metrics instrumentation adds branches
	debugOn := debugEnabled()
	var sendStart time.Time
	if t.metrics != nil || debugOn {
		sendStart = time.Now()
	}
	binVer, frameVer := t.batchSendVersions(msgs)
	mb := proto.MessageBatch{
		BinVer:        binVer,
		MaxBinVer:     t.cfg.Wire.Proto.Current,
		DeploymentID:  t.cfg.DeploymentID,
		SourceEpoch:   t.bootEpoch,
		SourceAddress: t.localAddr(),
		Requests:      msgs,
	}

	sz := t.netFaultCarry(&mb, ids, payloadSize)
	bufPtr := t.getBuf(sz + FrameHeaderSize)
	buf := (*bufPtr)[:sz+FrameHeaderSize]

	payloadBuf := buf[FrameHeaderSize:]
	n, err := mb.MarshalTo(payloadBuf)
	if err != nil {
		// A marshal failure indicates an internal sizing bug; surface it
		// loudly rather than dropping the batch silently.
		t.putBuf(bufPtr)
		slog.Error("transport: dropping batch that failed to marshal",
			"target", target,
			"batch_size", len(msgs),
			"error", err,
		)
		t.incBatchDropped(msgs, dropReasonMarshalFailed)
		return
	}

	// Determine the stream index: heartbeats use stream 0.
	var shardID uint64
	isHeartbeat := false
	if len(msgs) > 0 {
		shardID = msgs[0].ShardID
		isHeartbeat = isHeartbeatMessage(msgs[0].Type)
	}

	// Apply Snappy compression to the serialized payload. Only use
	// compression if it reduces size (incompressible data is sent raw).
	// Heartbeat messages are tiny (<200 bytes) where Snappy overhead
	// exceeds savings; skip compression to reduce latency on the
	// ReadIndex critical path. DisableCompression bypasses Snappy
	// entirely for all message types.
	payload := payloadBuf[:n]
	flags := FlagNone
	var snappyBuf []byte     // tracks the pooled encode buffer for deferred return
	var snappyBufPtr *[]byte // original pool pointer; returned in Put to avoid local-variable aliasing
	if !isHeartbeat && !t.cfg.DisableCompression {
		maxEnc := snappy.MaxEncodedLen(len(payload))
		snappyBufPtr = t.snappyEncPool.Get().(*[]byte)
		if cap(*snappyBufPtr) < maxEnc {
			// Grow through the pooled pointer so the buffer is still returned
			// (subject to the maxPoolBufSize cap) instead of being discarded.
			*snappyBufPtr = make([]byte, 0, maxEnc)
		}
		snappyBuf = (*snappyBufPtr)[:cap(*snappyBufPtr)]
		compressed := snappy.Encode(snappyBuf, payload)
		if len(compressed) < len(payload) {
			payload = compressed
			flags = FlagCompressed
		}
	}

	// Ensure the buffer is large enough for the compressed frame. The pooled
	// buffer must not be returned before MarshalFrame runs: payload may alias
	// it (uncompressed sends marshal straight into it), so pooling it first
	// would let a concurrent Get hand that backing array to another sender
	// while it is still being copied from.
	totalSize := FrameHeaderSize + len(payload)
	grewBuf := cap(buf) < totalSize
	oldBufPtr := bufPtr
	if grewBuf {
		newBuf := make([]byte, totalSize)
		bufPtr = &newBuf
		buf = newBuf
	} else {
		buf = buf[:totalSize]
	}

	_, err = marshalFrameAt(buf, payload, flags, frameVer)
	if grewBuf {
		t.putBuf(oldBufPtr)
	}

	// Return the Snappy encode buffer now that the payload has been
	// copied into the frame buffer. The compressed slice aliases
	// snappyBuf, so it must not be used after this point.
	//
	// We return the original *[]byte pointer from Get rather than
	// creating a pointer to a local slice header. This avoids a
	// subtle escape-analysis dependency where &localSlice would
	// only be heap-allocated due to the Pool.Put interface{} box.
	if snappyBufPtr != nil {
		*snappyBufPtr = snappyBuf[:0] // reset length but keep capacity
		// Apply the standard pool cap: an encode buffer sized for a large
		// payload must not be retained per P as unaccounted memory.
		if cap(*snappyBufPtr) <= maxPoolBufSize {
			t.snappyEncPool.Put(snappyBufPtr)
		}
		snappyBufPtr = nil //nolint:ineffassign,wastedassign // defensive nil to prevent use-after-pool-return
	}
	snappyBuf = nil //nolint:wastedassign // defensive nil to prevent use-after-pool-return

	if err != nil {
		// Unreachable in normal operation: sendBatch sizes every group against
		// MaxFrameSize before this point, so a failure here means the marshaled
		// size disagreed with MessageBatch.Size() — an internal sizing defect.
		// Dropping (rather than writing an unacceptable frame) is still the
		// correct response: retrying it unchanged can never succeed, and
		// emitting it would cost the connection.
		t.putBuf(bufPtr)
		slog.Error("transport: dropping frame that failed to marshal despite passing the pre-write size check",
			"target", target,
			"shard", shardID,
			"batch_size", len(msgs),
			"payload_bytes", len(payload),
			"max_frame_size", MaxFrameSize,
			"max_replication_payload_bytes", MaxReplicationPayloadBytes,
			"error", err,
		)
		t.incBatchDropped(msgs, dropReasonMarshalFailed)
		return
	}

	frameSize := totalSize

	// Every failure branch below settles first — the frame buffer returned,
	// a dead connection and its streams evicted — and only then runs user
	// code (the drop metrics and diagnostics): a MetricsCollector or log
	// handler that panicked or called runtime.Goexit before the eviction
	// left the dead connection pooled, so every later send hung on it for
	// the full write deadline.
	stream, err := t.getStream(target, shardID, isHeartbeat, want)
	if err != nil {
		t.putBuf(bufPtr)
		// Debug level: repeats for every batch while a peer is unreachable;
		// Raft retransmits once the peer returns.
		if debugOn {
			slog.Debug("transport: dropping batch: stream unavailable",
				"target", target,
				"batch_size", len(msgs),
				"error", err,
			)
		}
		t.incBatchDropped(msgs, streamDropReason(err))
		return
	}

	err = stream.SetWriteDeadline(time.Now().Add(sendWriteDeadline))
	if err != nil {
		t.putBuf(bufPtr)
		t.dropFailedStreamConn(target, streamKey{target: target, idx: t.streamIndexFor(shardID, isHeartbeat)}, stream, "write deadline failure")
		t.incBatchDropped(msgs, dropReasonWriteFailed)
		return
	}

	if t.frameWriteHook != nil {
		t.frameWriteHook()
	}
	_, err = stream.Write(buf[:frameSize])
	t.putBuf(bufPtr)
	if err != nil {
		// The peer's decoder rejected a frame on this stream and reset it.
		// That is a statement about the frame, not about the connection — the
		// connection is provably alive, since the peer had to receive and parse
		// a frame on it to reject one. Treating it as a dead connection is what
		// turns a single unacceptable batch into a dial storm: close, re-dial,
		// re-send the same batch, repeat. Drop the batch and replace only the
		// stream; the connection, and every other stream on it, survives.
		if isPeerFrameRejection(err) {
			t.evictStream(target, shardID, isHeartbeat, stream)
			t.incBatchDropped(msgs, dropReasonPeerRejected)
			t.recordPeerFrameRejection(target, shardID, len(msgs), err)
			return
		}
		// Stream write failed — likely a dead connection. Close and evict
		// the connection the stream was on, and all its streams, so the next
		// send attempt dials fresh. Without this, other cached streams on the
		// same dead connection would each hang for the full write deadline
		// before failing, compounding latency on every message type. Only
		// that connection goes: one that already replaced it for this
		// address is healthy and stays pooled (see dropFailedStreamConn).
		t.dropFailedStreamConn(target, streamKey{target: target, idx: t.streamIndexFor(shardID, isHeartbeat)}, stream, "stream write failure")
		// Debug level: a dead peer fails every in-flight batch until eviction
		// completes; Raft retransmits the dropped messages.
		if debugOn {
			slog.Debug("transport: dropping batch: stream write failed",
				"target", target,
				"batch_size", len(msgs),
				"error", err,
			)
		}
		t.incBatchDropped(msgs, dropReasonWriteFailed)
		return
	}
	sendElapsed := time.Since(sendStart)
	if t.metrics != nil {
		t.metrics.ObserveSendLatency(sendElapsed)
		for i := range msgs {
			t.metrics.IncMessagesSent(msgs[i].ShardID, msgs[i].To, msgs[i].Type)
		}
	}
	if !sendStart.IsZero() && len(msgs) > 0 {
		slog.Debug("message batch sent",
			"target", target,
			"batch_size", len(msgs),
			"frame_bytes", frameSize,
			"send_ns", sendElapsed.Nanoseconds(),
		)
	}
}

// writeSnapshotHeader writes the framed SnapshotHeader that opens a snapshot
// stream, which is what tells the receiver this stream carries a snapshot
// rather than a message batch (FlagSnapshot).
//
// Extracted from SendSnapshot so that function stays under the cyclomatic
// limit: it sits right at the threshold, and the three error branches here
// were enough to push it over when the network-fault guard was added.
//
// The write deadline is set here rather than by the caller because a header
// write to a stalled receiver would otherwise block indefinitely, holding a
// snapshotTracker slot and with it Stop().
func writeSnapshotHeader(stream *quic.Stream, first *proto.SnapshotChunk, ver byte) error {
	if err := stream.SetWriteDeadline(time.Now().Add(snapshotChunkWriteDeadline)); err != nil {
		return err
	}
	hdr := SnapshotHeader{
		ShardID:    first.ShardID,
		ReplicaID:  first.ReplicaID,
		Index:      first.Index,
		Term:       first.Term,
		ChunkCount: first.ChunkCount,
		Epoch:      first.Epoch,
		From:       first.From,
	}
	var hdrBuf [SnapshotHeaderSize]byte
	if _, err := hdr.MarshalTo(hdrBuf[:]); err != nil {
		return err
	}
	return writeFrameAt(stream, hdrBuf[:], FlagSnapshot, ver)
}

// sendSnapshotHeader is writeSnapshotHeader once the host's send rate has passed
// the header frame.
func (t *QUICTransport) sendSnapshotHeader(stream *quic.Stream, first *proto.SnapshotChunk, ver byte) error {
	if err := t.awaitSnapshotHeaderShare(stream); err != nil {
		return err
	}
	return writeSnapshotHeader(stream, first, ver)
}

// SendSnapshot sends snapshot chunks over a dedicated QUIC stream.
// Each snapshot transfer uses a fresh bidirectional stream to avoid
// interference with the regular message stream pool. The snapshotTracker
// is used to track in-flight sends so Stop() can wait for completion.
//
// Security note: Snapshot confidentiality and integrity in transit are provided
// by QUIC's mandatory TLS 1.3 encryption layer. All snapshot chunk data flows
// over a TLS-protected QUIC connection with mutual TLS (mTLS) authentication.
// Application-layer encryption of snapshot payloads (double encryption) is not
// currently implemented. This is a potential future defense-in-depth enhancement
// for deployments where the TLS termination point is untrusted, but for
// standard deployments the QUIC TLS layer provides sufficient protection.
// At-rest snapshot encryption is handled by the seal.Barrier when configured.
//
// With Config.MaxSnapshotSendRate set, the header and every chunk wait for their
// share of the rate. The caller chooses the chunks here, so they should carry
// no more data than SnapshotSendChunkSize: the larger the largest of them, the
// fewer transfers run at once, and one the rate cannot pass in time ends the
// call with a SnapshotSendRateTooLowError.
func (t *QUICTransport) SendSnapshot(chunks []proto.SnapshotChunk) error {
	if len(chunks) == 0 {
		return nil
	}

	// Atomically register this send operation. TryAdd returns false if
	// Stop() has already initiated shutdown, eliminating the TOCTOU race
	// between the old stopped.Load() check and WaitGroup.Add(1).
	if !t.snapshotTracker.TryAdd() {
		return ErrStreamClosed
	}
	defer t.snapshotTracker.Done()

	first := &chunks[0]
	// With a send rate set, only so many transfers run at once. The wait for
	// a turn comes before the stream is opened and before the address is
	// resolved, so neither is stale when the transfer begins.
	largest := largestSnapshotFrame(chunks)
	endTurn, err := t.beginSnapshotSend(first.ShardID, first.ReplicaID, first.ChunkCount, largest)
	if err != nil {
		return err
	}
	defer endTurn()

	snapStart := time.Now()

	// A partition that let snapshots through would not be a partition: a
	// follower cut off from its leader must fall behind, which is the whole
	// point of the catch-up tests. Reported as a stream error rather than a
	// silent success so the sender retries, which is what an interrupted
	// transfer looks like. Compiled away in a normal build.
	if netFaultEnabled && netFaultDrop(first.ShardID, first.From, first.ReplicaID) {
		return ErrStreamClosed
	}
	target, err := t.reg.Resolve(first.ShardID, first.ReplicaID)
	if err != nil {
		return err
	}
	// A snapshot is the whole state machine: it goes only over a connection
	// to the replica it is for (see sendToTarget).
	want, bound := t.wantFor(first.ShardID, first.ReplicaID)
	if !bound {
		return &DialError{Target: target, Err: &DialIdentityError{}}
	}
	if netFaultEnabled && netFaultSnapshotOpening != nil {
		netFaultSnapshotOpening()
	}
	conn, err := t.getConnection(target, want)
	if err != nil {
		return err
	}

	// Derive the stream-open context from shutdownCtx so that when
	// Stop() cancels shutdownCtx, the OpenStreamSync call is unblocked
	// and the stream is automatically torn down. The 60s timeout
	// covers the handshake; per-chunk deadlines handle data transfer.
	openCtx, openCancel := context.WithTimeout(t.shutdownCtx, 60*time.Second)
	defer openCancel()

	stream, err := conn.OpenStreamSync(openCtx)
	if err != nil {
		return err
	}
	defer t.closeSnapshotStream(stream, first.ShardID, first.ReplicaID)
	// The stream's identity rides at the end of each chunk frame, so the
	// receiver can report which stream it completed (integration builds
	// only; see netFaultStampChunk). It is taken only once the stream is
	// open: a mark taken while the connection or the stream was still being
	// had must not exclude a stream that opens and delivers after it. The
	// partition is checked again in the same step, against cut changes, so
	// a cut installed while the stream was opening refuses it rather than
	// letting it be numbered after a mark taken under the cut.
	var nfStream uint64
	if netFaultEnabled {
		var ok bool
		if nfStream, ok = netFaultSnapshotStarted(first.From, first.ReplicaID); !ok {
			return ErrStreamClosed
		}
	}

	// The whole stream is stamped with the shard's committed version as it
	// stands now, so a switch committed mid-transfer cannot split it.
	binVer, frameVer := t.shardSendVersions(first.ShardID)
	if err := t.sendSnapshotHeader(stream, first, frameVer); err != nil {
		return err
	}

	// Fire OnSnapshotSendStarted after the header is written successfully.
	// If the send fails after this point, OnSnapshotSendAborted is fired
	// via the deferred closure below, which is in place before Started
	// runs. Every listener call is isolated (deliverEvent): one that
	// panicked or called runtime.Goexit used to end the send, or turn a
	// delivered snapshot into a failed one.
	snapInfo := config.SnapshotInfo{
		ShardID:   first.ShardID,
		ReplicaID: first.ReplicaID,
		Index:     first.Index,
		From:      first.From,
	}
	sendOK := false
	defer func() {
		if !sendOK {
			deliverEvent(t.snapshotEvent(onSnapshotSendAborted, snapInfo))
		}
	}()
	deliverEvent(t.snapshotEvent(onSnapshotSendStarted, snapInfo))

	// Write each chunk as a framed payload. Stamp the deployment ID on
	// each chunk so the receiver can validate it matches (analogous to
	// how sendBatch stamps DeploymentID on the MessageBatch header).
	//
	// Each chunk gets a fresh write deadline to prevent indefinite blocking
	// if the receiver is slow or the network stalls. Without this, a
	// stalled WriteFrame holds the snapshotTracker slot forever, making
	// Stop() -> ShutdownAndWait() block indefinitely.
	// Arm the shutdown watcher so a chunk write blocked on a stalled receiver
	// cannot hold Stop() for the full 30s per-chunk deadline. It is disarmed
	// explicitly once the last chunk is written (see below) so a concurrent
	// Stop cannot reset a stream that already carried the whole snapshot; the
	// defer is the backstop for the error returns inside the loop.
	releaseWriteWatch := t.cancelSnapshotWriteOnStop(stream)
	defer releaseWriteWatch()

	for i := range chunks {
		// Abort between chunks as soon as shutdown begins; the watcher above
		// handles a write already in flight.
		select {
		case <-t.stopC:
			return ErrStreamClosed
		default:
		}
		// The write deadline starts after this wait (writeSnapshotChunkFrame).
		if err := t.awaitSnapshotShare(stream, &chunks[i], largest); err != nil {
			return err
		}
		// A cut installed mid-transfer stops the stream at the next chunk,
		// as a partition would: a transfer that began before the cut must
		// not finish through it; the final chunk is checked like the rest,
		// and is written and recorded finished in one step against cut
		// changes (see netFaultSnapshotWrite). Every chunk clears in a
		// normal build.
		cleared, err := netFaultSnapshotWrite(first.From, first.ReplicaID, nfStream, uint64(i), i == len(chunks)-1, func() error {
			// The chunk is copied by value (marshalSnapshotChunk) so
			// stamping DeploymentID does not mutate the caller's backing
			// array. SendSnapshotStreaming already operates on a by-value
			// copy via its emit callback.
			chunkBuf, err := t.marshalSnapshotChunk(chunks[i], binVer, nfStream)
			if err != nil {
				return err
			}
			return writeSnapshotChunkFrame(stream, chunkBuf, frameVer, first.ShardID, first.ReplicaID, uint64(i))
		})
		if err != nil {
			return err
		}
		if !cleared {
			return ErrStreamClosed
		}
		if netFaultEnabled && netFaultSnapshotChunkWritten != nil {
			netFaultSnapshotChunkWritten(i)
		}
	}

	// Every chunk is on the wire: disarm the shutdown watcher before any
	// success bookkeeping so a concurrent Stop cannot reset a completed
	// transfer while this call reports it as sent.
	releaseWriteWatch()

	// Calculate total snapshot bytes sent.
	var snapBytes int64
	for i := range chunks {
		snapBytes += int64(len(chunks[i].Data))
	}

	// Mark send as successful before firing completion events.
	sendOK = true
	t.reportSnapshotSent(snapInfo, uint64(len(chunks)), snapBytes, time.Since(snapStart))
	return nil
}

// marshalSnapshotChunk encodes one SendSnapshot chunk for the wire: the chunk
// is taken by value and stamped with the deployment ID and the stream's binary
// version, so the caller's backing array is never mutated, and in an
// integration build the stream's identity is appended (netFaultStampChunk).
func (t *QUICTransport) marshalSnapshotChunk(chunk proto.SnapshotChunk, binVer uint64, nfStream uint64) ([]byte, error) {
	chunk.DeploymentID = t.cfg.DeploymentID
	chunk.BinVer = binVer
	buf := make([]byte, chunk.Size())
	n, err := chunk.MarshalTo(buf)
	if err != nil {
		return nil, err
	}
	if netFaultEnabled {
		buf, n = netFaultStampChunk(buf[:n], nfStream)
	}
	return buf[:n], nil
}

// closeSnapshotStream closes an outbound snapshot stream when its send
// returns. A close failure's diagnostic is contained: this runs from a defer
// of a send whose result is already settled, and a log handler must not
// replace that result with a panic or end the goroutine before the send's
// remaining defers (the snapshot tracker) run.
//
// After Close it also ends the stream's read side (CancelRead with code 0).
// The sender never reads a snapshot stream, and quic-go releases a stream
// only once both directions are done: a receive side that is neither read to
// its FIN nor cancelled keeps the stream in the connection's stream map for
// the connection's life. CancelRead acts on the receive side only: the
// STOP_SENDING it sends stops the peer's writes, never the delivery of the
// data this side already wrote and closed.
func (t *QUICTransport) closeSnapshotStream(stream *quic.Stream, shardID, replicaID uint64) {
	if closeErr := stream.Close(); closeErr != nil {
		supervise.LogContained(func() {
			slog.Debug("snapshot stream close failed",
				"shard", shardID, "replica", replicaID, "error", closeErr)
		})
	}
	stream.CancelRead(0)
	if t.snapshotStreamClosedHook != nil {
		t.snapshotStreamClosedHook(stream)
	}
}

// cancelSnapshotWriteOnStop arms a watcher that resets the snapshot stream's
// write side when the transport begins shutting down mid-transfer. Each chunk
// write may block for up to snapshotChunkWriteDeadline (30s); without the
// watcher, Stop()'s ShutdownAndWait stalls behind every in-flight chunk write.
// CancelWrite unblocks a blocked Write immediately, failing the transfer with
// a stream error that the per-chunk error handling already surfaces. The
// returned release func must be called (deferred) when the transfer finishes.
//
// The release func is idempotent and disarms the watcher under a mutex, which
// closes the success race: without it, a close(stopC) landing between the last
// successful chunk write and the release call lets the watcher reset a stream
// that already carried the whole snapshot, discarding the peer's
// buffered-but-unread data while the sender reports success (OnSnapshotSent,
// IncSnapshotsSent). Callers therefore release explicitly once the final chunk
// is written, before any success bookkeeping, and defer the same func as a
// backstop for the error paths.
func (t *QUICTransport) cancelSnapshotWriteOnStop(stream *quic.Stream) func() {
	done := make(chan struct{})
	var mu sync.Mutex
	released := false
	go func() {
		select {
		case <-t.stopC:
			mu.Lock()
			defer mu.Unlock()
			if !released {
				stream.CancelWrite(QUICStreamErrShutdown)
			}
		case <-done:
		}
	}()
	return func() {
		mu.Lock()
		alreadyReleased := released
		released = true
		mu.Unlock()
		if !alreadyReleased {
			close(done)
		}
	}
}

// SnapshotChunkProducer is a function that streams snapshot chunks to an
// emit callback one at a time. The producer reads chunk data from disk and
// calls emit for each chunk; emit writes the chunk to the wire. If emit
// returns an error (e.g., network write failure), the producer stops
// immediately and returns that error.
//
// This design keeps at most one chunk's worth of data (typically 2MB) in
// memory at any time, preventing OOM on large snapshots.
type SnapshotChunkProducer func(emit func(proto.SnapshotChunk) error) error

// SendSnapshotStreaming sends snapshot chunks over a dedicated QUIC stream
// using a streaming producer that emits chunks one at a time. Unlike
// SendSnapshot which requires all chunks in memory at once, this method
// holds at most one chunk in memory at any point, making it safe for large
// snapshots (up to 4GB).
//
// The meta parameter provides snapshot metadata for the stream header.
// The produce function is called with an emit callback; it must call emit
// for each chunk in order. Each chunk is serialized and written to the
// wire immediately upon emission.
//
// It is SendSnapshotStreamingOf for chunks with no path and no membership.
func (t *QUICTransport) SendSnapshotStreaming(meta SnapshotHeader, produce SnapshotChunkProducer) error {
	repeated := &proto.SnapshotChunk{}
	return t.SendSnapshotStreamingOf(meta, repeated, t.SnapshotSendChunkSize(repeated, 0), produce)
}

// SendSnapshotStreamingOf is SendSnapshotStreaming for a snapshot whose chunks
// all repeat what repeated, a chunk without data, holds, and carry at most
// chunkSize bytes of data, which SnapshotSendChunkSize gives. With
// Config.MaxSnapshotSendRate set, a chunk with more ends the transfer, and a
// snapshot whose frames the rate cannot pass in time is not sent: the call
// returns a SnapshotSendRateTooLowError before it opens a stream. With and
// without a rate it opens none either for a snapshot whose frames would pass
// MaxFrameSize, or of more chunks than a receiver admits.
func (t *QUICTransport) SendSnapshotStreamingOf(
	meta SnapshotHeader, repeated *proto.SnapshotChunk, chunkSize int, produce SnapshotChunkProducer,
) error {
	// Atomically register this send operation. TryAdd returns false if
	// Stop() has already initiated shutdown, eliminating the TOCTOU race
	// between the old stopped.Load() check and WaitGroup.Add(1).
	if !t.snapshotTracker.TryAdd() {
		return ErrStreamClosed
	}
	defer t.snapshotTracker.Done()

	// Wait for a turn when a send rate is set; see SendSnapshot.
	largest := snapshotRepeatedBytes(repeated) + int64(chunkSize)
	endTurn, err := t.beginSnapshotSend(meta.ShardID, meta.ReplicaID, meta.ChunkCount, largest)
	if err != nil {
		return err
	}
	defer endTurn()

	snapStart := time.Now()

	// A partition that let snapshots through would not be a partition: a
	// follower cut off from its leader must fall behind, which is the whole
	// point of the catch-up tests. Reported as a stream error rather than a
	// silent success so the sender retries, which is what an interrupted
	// transfer looks like. Compiled away in a normal build.
	if netFaultEnabled && netFaultDrop(meta.ShardID, meta.From, meta.ReplicaID) {
		return ErrStreamClosed
	}
	target, err := t.reg.Resolve(meta.ShardID, meta.ReplicaID)
	if err != nil {
		return err
	}
	// A snapshot is the whole state machine: it goes only over a connection
	// to the replica it is for (see sendToTarget).
	want, bound := t.wantFor(meta.ShardID, meta.ReplicaID)
	if !bound {
		return &DialError{Target: target, Err: &DialIdentityError{}}
	}
	if netFaultEnabled && netFaultSnapshotOpening != nil {
		netFaultSnapshotOpening()
	}
	conn, err := t.getConnection(target, want)
	if err != nil {
		return err
	}

	// Derive the stream-open context from shutdownCtx so that when
	// Stop() cancels shutdownCtx, the OpenStreamSync call is unblocked
	// and the stream is automatically torn down. The 60s timeout
	// covers the handshake; per-chunk deadlines handle data transfer.
	openCtx, openCancel := context.WithTimeout(t.shutdownCtx, 60*time.Second)
	defer openCancel()

	stream, err := conn.OpenStreamSync(openCtx)
	if err != nil {
		return err
	}
	defer t.closeSnapshotStream(stream, meta.ShardID, meta.ReplicaID)
	// Named once open, with the partition checked again in the same step;
	// see SendSnapshot.
	var nfStream uint64
	if netFaultEnabled {
		var ok bool
		if nfStream, ok = netFaultSnapshotStarted(meta.From, meta.ReplicaID); !ok {
			return ErrStreamClosed
		}
	}

	// Write snapshot header first. Its deadline starts after the wait.
	if err := t.awaitSnapshotHeaderShare(stream); err != nil {
		return err
	}
	if err := stream.SetWriteDeadline(time.Now().Add(snapshotChunkWriteDeadline)); err != nil {
		return err
	}
	var hdrBuf [SnapshotHeaderSize]byte
	if _, err := meta.MarshalTo(hdrBuf[:]); err != nil {
		return err
	}
	// One version for the whole stream; see SendSnapshot.
	binVer, frameVer := t.shardSendVersions(meta.ShardID)
	if err := writeFrameAt(stream, hdrBuf[:], FlagSnapshot, frameVer); err != nil {
		return err
	}

	// Fire OnSnapshotSendStarted after the header is written successfully.
	// The Aborted report is in place before Started runs, and every listener
	// call is isolated (see SendSnapshot).
	snapInfo := config.SnapshotInfo{
		ShardID:   meta.ShardID,
		ReplicaID: meta.ReplicaID,
		Index:     meta.Index,
		From:      meta.From,
	}
	sendOK := false
	defer func() {
		if !sendOK {
			deliverEvent(t.snapshotEvent(onSnapshotSendAborted, snapInfo))
		}
	}()
	deliverEvent(t.snapshotEvent(onSnapshotSendStarted, snapInfo))

	// Stream chunks from the producer. Each chunk is serialized and
	// written to the wire immediately, then its data buffer can be GC'd
	// before the next chunk is read from disk.
	// Arm the shutdown watcher so a chunk write blocked on a stalled receiver
	// cannot hold Stop() for the full 30s per-chunk deadline. It is disarmed
	// explicitly once the producer finishes so a concurrent Stop cannot reset
	// a stream that already carried the whole snapshot.
	releaseWriteWatch := t.cancelSnapshotWriteOnStop(stream)
	defer releaseWriteWatch()

	var chunkIdx uint64
	var snapBytes int64
	emitErr := produce(func(chunk proto.SnapshotChunk) error {
		// Abort between chunks as soon as shutdown begins; the watcher above
		// handles a write already in flight.
		select {
		case <-t.stopC:
			return ErrStreamClosed
		default:
		}
		// The write deadline starts after this wait (writeSnapshotChunkFrame).
		if err := t.awaitSnapshotShare(stream, &chunk, largest); err != nil {
			return err
		}
		// A cut installed mid-transfer stops the stream at the next chunk;
		// the final chunk is written and recorded finished in one step
		// against cut changes (see SendSnapshot).
		cleared, writeErr := netFaultSnapshotWrite(meta.From, meta.ReplicaID, nfStream, chunkIdx, chunkIdx+1 >= meta.ChunkCount, func() error {
			chunk.DeploymentID = t.cfg.DeploymentID
			chunk.BinVer = binVer
			chunkBuf := make([]byte, chunk.Size())
			chunkN, marshalErr := chunk.MarshalTo(chunkBuf)
			if marshalErr != nil {
				return marshalErr
			}
			if netFaultEnabled {
				chunkBuf, chunkN = netFaultStampChunk(chunkBuf[:chunkN], nfStream)
			}
			return writeSnapshotChunkFrame(stream, chunkBuf[:chunkN], frameVer, meta.ShardID, meta.ReplicaID, chunkIdx)
		})
		if writeErr != nil {
			return writeErr
		}
		if !cleared {
			return ErrStreamClosed
		}
		snapBytes += int64(len(chunk.Data))
		chunkIdx++
		return nil
	})
	if emitErr != nil {
		return emitErr
	}

	// Every chunk is on the wire: disarm the shutdown watcher before any
	// success bookkeeping (see SendSnapshot).
	releaseWriteWatch()

	// Mark send as successful before firing completion events.
	sendOK = true
	t.reportSnapshotSent(snapInfo, chunkIdx, snapBytes, time.Since(snapStart))
	return nil
}

// localAddr returns the address this node advertises to peers as its
// reachable Raft transport address. When AdvertiseAddress is set in the
// config it takes priority over the OS-reported local socket address so
// that nodes behind NAT or in Docker containers advertise their external
// hostname/IP rather than 0.0.0.0 or [::].
func (t *QUICTransport) localAddr() string {
	if t.cfg.AdvertiseAddress != "" {
		return t.cfg.AdvertiseAddress
	}
	if t.localAddrStr != "" {
		return t.localAddrStr
	}
	return t.cfg.ListenAddress
}

// getBuf retrieves a buffer from the pool, ensuring it has at least minCap
// capacity. When the pooled buffer is too small it is returned to the pool
// before the replacement is allocated (as getRecvBuf does); dropping it would
// discard a live pooled buffer on every oversized send and steadily drain the
// pool.
func (t *QUICTransport) getBuf(minCap int) *[]byte {
	bufPtr := t.bufPool.Get().(*[]byte)
	if cap(*bufPtr) < minCap {
		t.putBuf(bufPtr)
		buf := make([]byte, minCap)
		return &buf
	}
	return bufPtr
}

// putBuf returns a buffer to the pool if it is not oversized.
func (t *QUICTransport) putBuf(bufPtr *[]byte) {
	if cap(*bufPtr) <= maxPoolBufSize {
		*bufPtr = (*bufPtr)[:0]
		t.bufPool.Put(bufPtr)
	}
}

// SendQueueCount returns the number of active per-target send queues.
// Used for testing and metrics.
func (t *QUICTransport) SendQueueCount() int {
	t.sendQueuesMu.RLock()
	n := len(t.sendQueues)
	t.sendQueuesMu.RUnlock()
	return n
}

// isHeartbeatMessage returns true if the message type is a heartbeat or
// heartbeat response.
func isHeartbeatMessage(msgType uint64) bool {
	return msgType == proto.Heartbeat || msgType == proto.HeartbeatResp
}
