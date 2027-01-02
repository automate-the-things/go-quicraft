# QUIC Transport — Engineering Contract

> **Status: NORMATIVE** · Scope: go-quicraft `pkg/internal/transport`,
> `pkg/internal/transport/revocation`, `pkg/internal/registry`,
> `pkg/internal/netaddr` · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

These packages are internal: they are not importable from outside the
module. The transport is configured through `config.TransportConfig` and
`config.MTLSConfig` and driven by the `Host`; there is no `Transport` interface
to swap and no exported transport type. This document is the implementation
contract for work inside this repository. An embedder's surface is
[`api.md`](api.md).

Design rationale, rejected alternatives and the scope fence are in
[`architecture.md`](architecture.md).

## Overview

QuicRaft uses QUIC exclusively for peer-to-peer communication. There is no
TCP fallback and no insecure mode: `TransportConfig.Validate` refuses a
transport without mTLS material, and every connection is mutually
authenticated. The properties that made QUIC the right substrate:

- **Built-in TLS 1.3.** Encryption is part of the connection, not a wrapper
  around it, and the handshake carries the client certificate.
- **Stream multiplexing.** Every shard on a host shares one UDP socket, and all
  traffic to a given peer address shares one cached outbound connection whose
  streams are keyed by shard. A large replication burst on one shard does not
  head-of-line block another shard's heartbeats. (Each node dials the other
  independently, so a healthy pair normally holds two connections, one in each
  direction.)
- **No session resumption.** No TLS session is resumed between members: the
  client keeps no session cache and the server issues no session tickets, so
  every connection, a reconnect included, is a full handshake that verifies the
  chain against the current pool and, when `RevocationConfig` is set, checks the
  leaf for revocation. A
  reconnect costs one certificate flight and one handshake signature per side;
  TLS 1.3 resumption without early data saves no round trip.

Early data (0-RTT) is not available. It needs a resumed TLS session, and members
resume none; no setting enables it, and the listener's `quic.Config` leaves
`Allow0RTT` false. 0-RTT data is replayable (RFC 9001 §9.2).

The transport is implemented in `pkg/internal/transport/` as a concrete
`QUICTransport` type. There is no `Transport` interface: the `Host` holds
`*QUICTransport` directly and gives the engine an internal `transportSender`
that wraps it and satisfies the engine's `MessageSender`. The underlying QUIC library is
[quic-go](https://github.com/quic-go/quic-go) v0.67.0 (see `go.mod`).
v0.60.0 is a hard floor, not merely the current requirement: below it, packet
protection is built with the general `cipher.NewGCM` and a process panics under
`GODEBUG=fips140=only`. See
[FIPS 140-3 exemption record](architecture.md#fips-140-3-exemption-record).

Source files:

| File                  | Responsibility                                              |
|-----------------------|-------------------------------------------------------------|
| `quic.go`             | `QUICTransport` struct, Start/Stop, Send, send queues, SendSnapshot |
| `conn.go`             | Connection pool, dial, stream pool, peer incarnations, certificate exclusivity |
| `recv.go`             | Accept loop, stream dispatch, message-frame decode, peer identity |
| `admission.go`        | The admission check, asked before the TLS handshake of an inbound connection |
| `heartbeat.go`        | Pre-serialized heartbeat fast path                          |
| `frame.go`            | Frame wire format, send-side framing admission (`sendableGroup`) |
| `flags.go`            | `FlagSnapshot` and `FlagPeerProof`, the frame flags defined outside `frame.go` |
| `peerproof.go`        | Peer verification: the two TLS exporter values of a connection, the peer-proof frame and its reader, the steps both versions share, the exchange of the first version |
| `peerauth.go`         | Peer verification, second version: the `PeerAuthenticator` hook and its exchange |
| `tls.go`              | mTLS config builder (`buildMTLSTLS`), CA bundle parsing, the `VerifyConnection` callback |
| `norevavail.go`       | Refuses a certificate that contradicts its `noRevAvail` extension (RFC 9608 §3) |
| `tls_reload.go`       | In-place swap of the certificate, key and CA pool            |
| `tls_curves_fips.go` / `tls_curves_nofips.go` | The key-exchange groups of a `-tags fips` build and of a standard build |
| `revocation/`         | CRL/OCSP checker with hot reload and negative caching       |
| `config.go`           | Internal `Config`, defaults, validation, metric label sets  |
| `handler.go`          | `MessageHandler` and `PeerAuth`                             |
| `snapshot_header.go`  | `SnapshotHeader` wire format (56 bytes, big-endian)         |
| `snapshot_recv.go`    | Snapshot receiver: concurrency, memory, rate and liveness bounds |
| `shutdown_tracker.go` | Lock-free in-flight counter that can reject new work atomically |
| `errors.go`           | Typed transport errors and QUIC application error codes     |
| `events.go`           | Runs event callbacks isolated from the transport's own goroutines |
| `sockopt_unix.go` / `sockopt_windows.go` | Listener socket buffer sizes per platform |
| `netfault_on.go` / `netfault_off.go` | Build-tagged (`quicraft_netfault`) partition injector; compiled away in normal builds |

## Connection management

### Connection pool

`QUICTransport` maintains a connection pool keyed by target address:

```go
type QUICTransport struct {
    connMu    sync.RWMutex
    conns     map[string]*quic.Conn   // target address -> QUIC connection
    connEpoch map[string]uint64       // target address -> peer boot epoch it was dialed under
    dialGroup singleflight.Group      // coalesce concurrent dials
    // ...
}
```

Source: `pkg/internal/transport/quic.go`

`conns` and `connEpoch` are written and deleted at exactly the same sites under
`connMu`, so they never diverge. `connEpoch` is what makes restart detection
complete; see [Rolling restart detection](#rolling-restart-detection) below.

**Lookup (fast path)**: `RLock`, map lookup, verify `conn.Context()` is
not done. If alive, return immediately. If done, the connection is removed and
its pooled streams evicted before the dial.

**Dial (slow path)**: `singleflight.Group` ensures only one goroutine dials
a given target. Other callers block on the same flight and receive the
shared result. The dial deadline is `Config.DialTimeout` (default
`dialTimeout`, 5 s) and derives from `shutdownCtx`, so `Stop` unblocks it.

```
getConnection(target, want)
    |-- RLock: check conns[target]
    |   |-- alive? return
    |   |-- dead? removeConnection + evictStreamsOwnedBy
    |-- dialGroup.Do(target+want, dialAndPool)   // runs no listener or log handler
    |   |-- turn = dialReports.take(target+want)  // place in report order
    |   |-- net.ResolveUDPAddr
    |   |-- net.SplitHostPort(target) -> host   (empty host => ErrEmptyDialHost)
    |   |-- dialEpoch = knownPeerEpoch(target)  // captured BEFORE the dial
    |   |-- clientTLS.ServerName = host
    |   |-- quicTr.Dial(ctx, addr, clientTLS, quicCfg)
    |   |-- peer identity == want, or close    // exact pin (see Identity pinning)
    |   |-- verifyPeer, if a peer hook is set, or close   // calls the hook
    |   |-- Lock: re-check cache, then conns[target] = conn
    |   |             connEpoch[target] = dialEpoch
    |   |-- go preOpenHeartbeatStream(target, conn)
    |-- turn.await(); report()   // the dialing goroutine only: log
    |              // (contained), then OnConnectionEstablished /
    |              // OnConnectionFailed (isolated); then release the turn
    |              // and close(outcome.reported)
    |-- <-outcome.reported   // every coalesced sender
    |-- return conn
```

The connection event is reported after `Do` has returned, and only by the
goroutine that ran the dial. Inside the singleflight, a listener or log handler
that panicked or called `runtime.Goexit` was re-raised in every waiting sender,
and a listener that re-entered the transport would find the dial's entry still
held. The coalesced senders share a `dialOutcome` — the connection and a
`reported` channel — and wait on `reported`, which the dialing goroutine closes
once the report has returned, so no sender returns before its dial's event is
delivered.

That orders the senders of one flight, not consecutive flights: `Do` drops a
flight before it returns, so a dial to the same destination can start, finish
and report while the previous one's goroutine has not yet reported. A
per-destination report sequencer (`dialReports`) closes that gap. Each dial
takes a turn when its flight starts and reports only after the dial before it
has, so events are delivered in the order the dials started: a failed dial's
`OnConnectionFailed` cannot arrive after the `OnConnectionEstablished`
of the retry that followed it. A turn is also released by `defer`, after its
predecessors, so a dial ended by a panic or `runtime.Goexit` before reporting
does not hold back the dials after it. The sequencer keeps an entry only while
a dial to that destination is pending, and a send served from the connection
pool never touches it. A connection-event callback that blocked on another
dial to the same destination would wait on itself; the callbacks' contract
already requires them to return quickly.

**Server name and the empty-host rule.** `dialAndPool` extracts the host with
`net.SplitHostPort(target)` and sets `clientTLS.ServerName = host`, which is what
makes the peer's SANs load bearing. A target that does not resolve, a malformed
one included, returns the resolver's own error, not a `DialError`. These
failures, and an empty host, happen before the dial, so they deliver no
`OnConnectionFailed` event.
An *empty* host is refused with `ErrEmptyDialHost` rather than defaulted:
verifying a peer certificate against an implicit `"localhost"` would mask a
misconfigured address and silently fail SAN matching against real
hostname or IP certificates.

**Identity pinning.** The handshake proves only a cluster certificate whose SAN
covers the host, which a wildcard or shared-SAN certificate held by anyone on
the path to that address also satisfies. So every connection is taken for a
specific destination identity, `Config.ReplicaIdentity(shard, replica)`. The
host answers it with the identity membership binds to that replica, which is
the same identity an inbound sender from that replica is held to. The pin
travels with the send down to the point it takes a connection:

- `sendToTarget` splits a batch by destination identity (nearly always one
  group: every replica a node hosts presents that node's identity) and drops,
  as `identity_mismatch`, messages for a replica nothing binds.
- `getStream` hands out a pooled stream only when its connection's peer
  presented that identity (`connServes`); `getConnection` hands out the pooled
  connection only on the same condition; and `dialAndPool` keeps a dial only
  when the peer presents **exactly** that identity, closing it otherwise
  (`QUICErrDialIdentity`, `DialIdentityError`). Every re-dial and retry on the
  write path goes through these, so no write can reach an unchecked peer.
- One connection is pooled per address. When the pooled peer presented another
  identity that is **still bound** at the address (two bound identities meet
  at one address only when a member has moved its own route onto another
  replica's), the send is refused and dropped, not re-dialed, so that member can
  neither receive the replica's traffic nor churn the connection
  (`replaceUnboundPeer`). When the pooled peer is bound to **nothing** there any
  more (its replica removed, or rebound to a new keypair at the same address),
  the connection is closed (compare-and-remove) and the send dials whoever is
  bound now.
- A refusal is remembered per (address, identity) for `dialRefusalCooldown`, so
  it costs no handshake, and no registry scan, per send. Expired refusals are
  swept on the connection-cleanup tick and `CloseTarget` drops an address's
  refusals, so the set holds only recent refusals, not every pair ever refused.

The peer identity of each pooled connection is recorded at dial (`connPeer`,
under `connMu` with `conns`), so the pin costs no TLS-state copy or hash per
send: about 22 ns and no allocations for a one-message batch, and about 28 ns
per additional message (`BenchmarkPinnedSendOverhead`). With pinning on, an
empty destination identity fails closed: a caller that names none gets no
connection rather than an unpinned one.

**Dial race.** `singleflight` coalesces only overlapping dials. A dial that
starts just after another completed reaches the insert with the cache already
populated, so `dialAndPool` re-checks under `connMu` and keeps the live
winner, closing the loser with `QUICErrDuplicateDial`. Overwriting would leak
the cached connection, which keep-alives would then hold open forever with its
pre-opened streams diverging from the pool's bookkeeping.

**Background cleanup.** One goroutine (`connectionCleanup`) runs every
`connectionCleanupInterval` (30 s) and performs four sweeps:

- `cleanStaleConnections` drops pooled outbounds whose `Context()` is done,
  evicts the streams of each dead connection (`evictStreamsOwnedBy`, so a
  stream already pooled on a replacement for the same address stays), and fires `OnConnectionFailed`, all outside `connMu`,
  because that lock is on every shard's send path and the listener callback is
  user code of unbounded duration. Every dead target's streams are evicted
  before any user code runs; then the diagnostics (contained) and the
  callbacks, one per target, in order, each isolated (`supervise.RunEach`), so
  a callback that panics or calls `runtime.Goexit` skips neither the others nor
  any eviction. It also calls `reapPeerIncarnations`, which forgets a peer's
  incarnation record once the address has had neither a cached outbound nor
  traffic for `peerIncarnationRetention` (10 × the interval, so 5 minutes).
- `revokeCheckConnections` re-runs the revocation verdict against every live
  inbound and outbound leaf. `VerifyConnection` fires only at handshake, so
  without this a certificate revoked after admission would keep its session for
  the life of the process.
- `reapIdleInboundConns` closes inbound connections that have carried no frame
  for `inboundIdleRetention` (also 5 minutes). Nothing else can reclaim them:
  this node's keep-alive (10 s) sits below `MaxIdleTimeout` (30 s), so QUIC's
  idle timeout never fires on an accepted connection.
- `sweepDialRefusals` drops identity-pin refusals older than
  `dialRefusalCooldown` (1 s).

The stamp used by the idle sweep is taken on every *frame*, not on stream
acceptance. Senders cache and reuse one stream across bursts, so a connection
carrying continuous replication traffic can accept no new stream for hours.

A committed membership removal reaches both halves: `CloseTarget` tears down the
outbound and `closeInboundFromPeer` closes every inbound whose verified leaf
covers the removed address. Matching there is by **certificate**, not by remote
address: a connection's remote address carries the peer's ephemeral source port,
which never equals the Raft address a membership change names. A removed peer on
this node's own host, or at a loopback address, is skipped on the inbound side,
because a certificate cannot tell the two apart. While any snapshot transfer is
in flight, to or from any peer, `CloseTarget` closes nothing and returns false.

`CloseMember(identity)` closes the connections of a member that **stays** a
member, matched by the node identity each connection presented (`connPeer` for
pooled outbounds, `peerNodeIdentity` for the rest), so two members on one host or
on loopback are told apart exactly. Under `connMu` it takes every matching entry
out of `conns` (with `connPeer` and `connEpoch`), `draining` (taking over the close
obligation, so `closeAfterDrain` does not close it again) and `pending`; outside
the lock it collects the matching `inboundConns`, closes everything once with
`QUICErrMemberClosed` and the redacted reason, and evicts the pooled streams of
the closed outbounds. It differs from `CloseTarget` on purpose: it is not
deferred by a snapshot in flight (only a transfer on a closed connection is cut),
it does not skip a peer that shares this node's host name, and it keeps the
member's send queue, peer incarnation and remembered dial refusals.

`pending` (connection to presented identity, guarded by `connMu`) makes a dial
visible to that sweep from the moment its handshake and identity pin pass,
before `verifyPeerOutbound` starts. `dialAndPool` pools the connection only if it
is still pending, in the critical section that removes the entry; every other
exit removes it. A dial whose connection the sweep took fails with a plain dial
error (`errMemberClosed`), not a remembered refusal, so the next send dials at
once. Inbound connections are already visible before their proof exchange:
`publishInboundConn` runs before `verifyInboundPeer`, and an inbound exchange the
call ends is not counted or reported as a refusal: `refuseInboundPeer` skips the
report when the connection was already closed locally with `QUICErrMemberClosed`.
A connection not yet registered when the sweep runs (a dial before its identity
pin passes, an inbound before `publishInboundConn`) is not closed. With a peer
hook configured, such a connection's `Verify` starts after the sweep, so a
caller that means to refuse the member changes what its hook answers first, then
calls. `CloseMember` returns the number of connections it closed that were still
open when it collected them, so a second call right after the first returns 0
even while a closed connection is still being torn down. Calls that overlap count
each connection once between them: a map entry taken under `connMu` belongs to one
call, and an inbound entry, which stays until its owner removes it, is claimed in
its `inboundConnState` by the call that counts it.

### Connection close codes

`CloseWithError` codes are what a peer sees when this node drops a connection.
The reason *phrase* travels to the peer verbatim, so for the security verdicts
it is redacted (`closeReasonRedacted`) and the detail is logged locally instead;
the code stays distinct per verdict because that is the protocol contract.

| Code | Name | Meaning |
|------|------|---------|
| `0x0` | (no name) | An outbound this node evicted after a failed write, or closed because its peer was removed from membership |
| `0x1` | `QUICErrShutdown` | Graceful transport shutdown, an outbound evicted as predating the peer's current incarnation, or a connection that ended during the peer-verification exchange, which is not a refusal |
| `0x2` | `QUICErrConnLimitReached` | `MaxIncomingConnections` exhausted |
| `0x3` | `QUICErrIPLimitReached` | `MaxConnectionsPerIP` exhausted |
| `0x4` | `QUICErrDuplicateDial` | This dial lost a race; the cached connection is being reused |
| `0x5` | `QUICErrPromiscuousCert` | The peer's leaf also covers this node's own host |
| `0x6` | `QUICErrRevoked` | The peer's certificate is no longer admissible |
| `0x7` | `QUICErrInboundIdle` | Reclaimed after `inboundIdleRetention` with no frames |
| `0x8` | `QUICErrPeerRemoved` | A committed membership change removed this peer; sent on its inbound connections only |
| `0x9` | `QUICErrDialIdentity` | The peer did not present the identity bound to the destination: a fresh dial that failed the pin, or a pooled connection whose peer is no longer bound at the address (`replaceUnboundPeer`) |
| `0xA` | `QUICErrPeerProof` | The peer-verification exchange refused the peer: no proof, a proof the hook refused, or a late frame (see [Peer verification](#peer-verification)) |
| `0xB` | `QUICErrMemberClosed` | `CloseMember` closed this member's connections; it stays a member and its next connection runs the handshake and peer proof again. The end that closes does not count a proof exchange it cut as a refusal; nor does a remote dialer whose exchange it ends: that is a lost connection (`errPeerProofConnLost`), a failed dial that is not remembered, so its next send dials at once. The dialer still records a refusal, and waits its 1 s `dialRefusalCooldown`, if its own hook refused or failed, or if its stream reported the close and the connection's context did not follow within `peerProofLostGrace` (100 ms). Only `0xA` is a refusal by the peer |

Stream-level codes: `QUICStreamErrReceiverGone` (`0x1`) means this receiver has
abandoned the stream, `QUICStreamErrShutdown` (`0x2`) cancels a snapshot write
during shutdown, and `QUICStreamErrFrameRejected` (`0x3`) means the frame was
unacceptable but the connection is fine; see
[Failed write handling](#stream-pool-and-heartbeat-streams).

### Peer verification

With a peer hook set, every connection runs one exchange, in both directions,
after the TLS 1.3 handshake and before any stream carries a Raft message.
Without one the transport sends and reads nothing new, and a proof frame from a
peer is an unknown flag. The exchange has two versions, and the hook that is set
picks the one the transport runs (`verifyPeer`):

| Version | Hook | What each end sends | File |
|---|---|---|---|
| `0x01` | `Config.PeerVerifier` (the host's `WithPeerVerifier`) | one proof over a TLS exporter value | `peerproof.go` |
| `0x02` | `Config.PeerAuthenticator` (the host's `WithPeerAuthenticator`) | one request and one authenticator, such as those of RFC 9261 | `peerauth.go` |

`Config.Validate` refuses a config with both hooks (`ErrPeerHookConflict`).

The first version:

- **Two values per connection.** Each end reads two 32-byte TLS exporter
  values with an empty context: `EXPERIMENTAL quicraft peer proof v1 dialer`
  and `... v1 acceptor`. The dialer proves over the first and the acceptor
  verifies with it; the acceptor proves over the second. A proof returned to
  its maker, or replayed from another connection, is checked against another
  value and fails.
- **The order.** The dialer calls `Prove`, opens the connection's first stream
  and writes one proof frame (see [Frame flags](#frame-flags)). The acceptor
  reads it and calls `Verify` with the peer's verified chain, leaf first, and
  only then `Prove`, so a refused peer costs it no proof. The dialer reads the
  acceptor's frame and calls `Verify`.

The second version, for a hook that answers a request of the peer. The transport
carries the messages and never reads them:

- **What the hook is told.** `Begin` gets a `PeerConnection`: which end this is,
  and the TLS state of the completed handshake, with the exporter values, the
  peer's verified chain and the certificate this end presented. A state without
  one of the last two is refused before any hook call
  (`PeerVerificationNoBinding`). `Begin` returns the `PeerAuthentication` of
  that one connection, whose methods are called one after another.
- **The order.** Four frames cross on the connection's first stream. The dialer
  calls `Begin` and `Request` and sends its request. The acceptor waits for the
  completed handshake, reads that frame, and only then calls `Begin` and
  `Request` and sends its own. Before those calls it checks only the framing of
  the first frame: the header, the length, the version byte and that a request
  is there. A peer whose first frame fails that check costs it no hook call; a
  well-framed request of any content costs it `Begin` and, only when `Begin`
  returned without an error and the exchange has time left, `Request`. The
  dialer calls `Authenticate` with the acceptor's request and sends its
  authenticator.
  The acceptor calls `Verify`. Its hook gets the dialer's request only after
  that call returned nil, as the argument of `Authenticate`, and the result is
  sent, so a refused dialer gets no authenticator. The dialer calls `Verify`.
- **Limits.** A request is 1 to `MaxPeerRequestSize` (65,535) bytes and an
  authenticator 1 to `MaxPeerAuthenticatorSize` (262,144). A hook that returns
  an empty or longer message refuses the peer (`PeerVerificationProveFailed`),
  as does one whose `Begin`, `Request` or `Authenticate` fails.

Both versions:

- **The end of the stream.** Each end closes its side of the stream right after
  its last frame and, before the exchange passes, reads the other side to its
  end (`finish`). The dialer's last frame comes before its last `Verify`, so it
  closes before that call and reads the end after it; the acceptor closes after
  all its hook calls. So neither end waits for a hook of the other once it has
  the other's last frame, and the acceptor's time limit does not cover the
  dialer's last `Verify`. A byte after the last frame is refused, and so is a
  frame its sender ended the stream inside (`PeerVerificationNoProof`).
- **A refusal by the dialer comes last.** The acceptor has accepted the dialer
  by the time the dialer calls its last `Verify`. When that call refuses, the
  dialer reports the refusal and closes the connection with `QUICErrPeerProof`.
  The acceptor reports no refusal: its exchange has passed, or passes when the
  close reaches it while it still waits for the end of the stream.
- **Dial side.** `dialAndPool` runs it after the identity check and before the
  connection enters the pool or the heartbeat stream is opened, under the
  dial's own `DialTimeout` context. A refusal returns a `DialError` wrapping the
  `*PeerVerificationError` and is remembered for `dialRefusalCooldown`, like an
  identity refusal, so a send does not dial and prove again at once.
- **Accept side.** `handleConnection` runs it on the connection's own
  goroutine, never on the accept loop, bounded by `DialTimeout`, before the
  stream loop: no stream reaches `handleStream` before the peer has passed. A
  first stream that holds anything but a proof frame, or a frame that does not
  arrive in time, is refused.
- **Bounds.** Every hook call runs under the exchange's
  context; a hook that does not return is left on its own goroutine and the
  peer is refused (`PeerVerificationTimedOut`). One transport has at most 256
  hook calls outstanding (`maxPeerHookCalls`): a call holds its slot until the
  hook returns, so hooks that never return pin at most 256 goroutines, and a
  call that gets no slot before the deadline is refused without reaching the
  hook; a slot taken after the exchange has ended is given back and the hook is
  not called. A hook that succeeds after the deadline refuses the peer too: the
  exchange checks its context after each hook and before it passes, comparing
  the deadline with the clock as well as reading `ctx.Err`, since a deadline
  can pass before its timer cancels the context.
- **Refusals.** The connection is closed with `QUICErrPeerProof` (`0xA`) and
  the redacted reason phrase. Locally the refusal is a `*PeerVerificationError`
  (`ErrPeerVerification`): the remote address, inbound or outbound, the reason
  and the cause, the hook's error included. Each refusal is counted
  (`PeerRefusals`), logged at the sampled rate of a protocol violation,
  handed to `Config.OnPeerRefused(remote, err)` and delivered to
  `EventListener.OnPeerVerificationFailed`: an inbound refusal from the
  accept side, a refused dial with its connection report, before
  `OnConnectionFailed`. The collector and `OnPeerRefused` run isolated
  (`deliverEvent`), so one that panics or calls `runtime.Goexit` skips
  neither the connection events nor the refusal's cooldown.
- **Lost connections.** When the connection itself ends during the exchange
  (the peer closed it, the network was lost, or this host is stopping), the
  connection is not admitted, but no peer is refused: nothing is counted in
  `PeerRefusals`, logged as a protocol violation, handed to `OnPeerRefused` or
  delivered to `OnPeerVerificationFailed`. The exchange fails with
  `errPeerProofConnLost` (`peerProofConnLost`), decided by the cause of
  `conn.Context()`, never by an error's text, and only for a step that was
  waiting for the peer's message or ran out of time; a message that arrived and
  failed, a malformed frame, a frame cut short by the end of the stream rather
  than of the connection, and this side's own hook failing stay refusals. A
  stream that ended before the first byte of a frame is a lost connection when
  the connection has ended too, and a refusal while it is open: a host without a
  hook that is stopping ends the stream so.
  A close by the peer with `QUICErrPeerProof` is the peer refusing this host
  and is reported as `PeerVerificationRefusedByPeer`. A refused dial of this
  kind is an ordinary failed dial (`OnConnectionFailed`), not remembered for
  the cooldown, and this side closes with `QUICErrShutdown`, so the peer does
  not read it as a refusal either. A peer that stays connected and sends no
  proof, and a timeout with the connection still open, are refusals.
- **Mixed pairs.** A node with a hook and a node without refuse each other in
  both directions, so a running cluster cannot be converted by rolling restart
  without the two groups parting. The same holds for two nodes whose hooks are
  of different versions: the end that reads the other's frame refuses it with
  `PeerVerificationUnknownVersion`, and the other end reports
  `PeerVerificationRefusedByPeer`.
- **Checked once.** A proof is not checked again during a connection's life.
  `ReloadMTLS` leaves live connections alone; a connection made after it runs
  the exchange under the new session.

### Rolling restart detection

Every `MessageBatch` carries the sender's
`SourceEpoch`, a per-process boot epoch, and every outbound records, in
`connEpoch`, the epoch its target was believed to be running when it was
dialed. On receive, `evictStaleOutboundOnRecv` evicts the cached outbound when
that stamp does not match the epoch of the batch that just arrived: the
outbound belongs to an incarnation the peer has left behind, so it is
black-holed and would otherwise linger until `MaxIdleTimeout` (~30s), stalling
`HeartbeatResp`/`ReplicateResp` and triggering avoidable elections. The key is
the epoch, not the inbound `*quic.Conn` pointer: each peer dials independently
and re-dials benignly, and those re-dials carry the same epoch. Keying on the
connection pointer evicts on every benign re-dial and produces a
self-sustaining cascade.

Boot epochs are `UnixNano ^ crypto/rand`, so two of them cannot be ordered by
comparison. Each peer's record therefore keeps a small ring of superseded
epochs (`supersededEpochRing`, 4), making its incarnation history one-way. A
last-writer-wins record would go backwards: a restart leaves the old inbound
draining, so a frame written by the dead incarnation can arrive after the fresh
outbound has been dialed and evict the healthy connection. A batch bearing an
already-superseded epoch is ignored for both recording and eviction.

Acting on `SourceEpoch` requires authorization: it and `SourceAddress` are
in-band and unauthenticated by mTLS, so a record is created or advanced only
when the claimed target's host appears in the inbound connection's verified
peer certificate. The dead-outbound branch is exempt: a spoofed batch cannot
make our own outbound's context `Done`.

### Stream pool and heartbeat streams

Streams are pooled to reduce per-message overhead. The pool holds
`StreamPoolSize` (default 16) indices per target. `MaxStreamPoolSize` (default
256) is only the validation ceiling `StreamPoolSize` is checked against. **The
pool does not auto-scale**, and nothing in the transport grows it at runtime.

Stream index assignment (`streamIndexFor`):

- **Heartbeats**: always stream index 0.
- **Data messages**: `idx = (shardID % (poolSize - 1)) + 1`, or 0 when
  `poolSize <= 1`.

The pool itself is sharded into `streamShardCount` (16, a power of two) buckets
selected by `idx & (streamShardCount - 1)`, each with its own mutex, to reduce
contention between concurrent senders.

**Persistent heartbeat streams.** Stream 0 is pre-opened by a goroutine spawned
from the dial path (`preOpenHeartbeatStream`, 5 s deadline) and kept for the
life of the connection, keeping `OpenStreamSync` off the heartbeat and ReadIndex
critical path. Failure to pre-open is non-fatal; the first heartbeat opens it
lazily.

**Streams are judged by their owning connection, not the cached one.** Each
shard bucket keeps an `owners` map alongside `streams`, recording the
`*quic.Conn` each pooled stream was opened on. In the peer-restart window a
delayed pre-open can store a stream opened on a now-closed connection while a
fresh one is already cached for the same target. Comparing against the cached
connection alone would hand out that dead stream, the write would fail, and the
failure path would then tear down the healthy connection.

`cachedStream` therefore resolves three cases:

| Owner state | Action |
|-------------|--------|
| Owner is the cached conn and alive | Return the stream (after re-checking it is still the cached entry), unless the connection's certificate is not the member the send wants; the slow path then decides |
| Owner is the cached conn and dead | Evict the connection and all its streams; redial |
| Owner is some other conn, or none is cached | Evict just that stream; the slow path opens a fresh one on the current connection |

**Failed write handling.** A `SetWriteDeadline` or `Write` failure tears down
the connection the failed stream was on, and only that one
(`dropFailedStreamConn`). The stream's owner is read from its shard; the shard
lock is released before `connMu` is taken, and every close runs with neither
held:

| Failed stream | Action |
| --- | --- |
| Still pooled, owner known | Unpool the owner by compare-and-delete, close it, evict only its streams (`evictStreamsOwnedBy`); the next send dials fresh |
| No longer pooled | Nothing: the path that dropped it already dealt with its connection, and a connection that replaced it for the same address is healthy and stays pooled with its streams |
| Pooled, owner unknown (test-injected streams only) | Close the address's pooled connection and evict all its streams |

The teardown runs before the drop metric and the diagnostic. The one exception is a
stream reset carrying `QUICStreamErrFrameRejected`: the peer's decoder refused
the frame, which proves the connection is alive, so only the batch is dropped
and only that stream is replaced (`evictStream`). Treating it as a dead
connection would turn one unacceptable batch into a dial storm.

### QUIC configuration

Source: `pkg/internal/transport/quic.go`, `NewQUICTransport`

```go
qcfg := &quic.Config{
    MaxIdleTimeout:             30 * time.Second,
    HandshakeIdleTimeout:       cfg.DialTimeout,            // 5 s by default
    MaxIncomingStreams:         int64(maxIncomingStreams), // derived, see below
    MaxIncomingUniStreams:      -1,                        // disabled
    KeepAlivePeriod:            10 * time.Second,
    InitialStreamReceiveWindow: initialStreamReceiveWindow, // 2 MB
    MaxStreamReceiveWindow:     maxStreamReceiveWindow,     // 8 MB
    MaxConnectionReceiveWindow: connectionReceiveWindow(
        cfg.MaxMessageReceiveMemory, cfg.MaxIncomingConnections), // derived
}
```

Two of these are derived rather than constant.

`MaxIncomingStreams` is `MaxStreamsPerConnection + MaxConcurrentSnapshotRecv`,
floored at `StreamPoolSize + snapshotStreamHeadroom` (4). Snapshot streams are
charged to a separate semaphore for the duration of their transfer, so the
advertised budget has to cover both; the floor stops an operator who raises
`StreamPoolSize` from starving a peer's snapshot stream on flow control. A
fixed large value would advertise far more streams than the receiver can
service. See [Stream isolation](#stream-isolation-data-vs-snapshot).

`HandshakeIdleTimeout` follows the dial budget: quic-go abandons a handshake
that idles that long and caps the whole handshake at twice it, so a dial
deadline wider than this could never be reached.

`MaxConnectionReceiveWindow` is `MaxMessageReceiveMemory / MaxIncomingConnections`,
floored at the 8 MB per-stream window and capped at 32 MB. quic-go buffers bytes
before the application reads them, so a window fixed independently of the
application budget multiplies by `MaxIncomingConnections` into memory that
budget does not cover: 32 MB × 256 connections is 8 GB against a 512 MB budget.
The floor means the QUIC-level footprint is not strictly inside the budget for
small budgets; it is bounded and documented rather than silently unbounded.

A receive window also caps a connection at `window / RTT`. At the defaults the
derivation floors at 8 MB, which sustains roughly 134 Gbps at a 0.5 ms same-AZ
RTT but caps a 10 Gbps path beyond about 6.7 ms RTT. Cross-region deployments on
10 GbE or faster should raise `MaxMessageReceiveMemory` (or lower
`MaxIncomingConnections`) to widen the window.

**UDP buffer tuning.** `Start` sets `SO_RCVBUF` (`UDPRecvBufSize`, default
7 MB) and `SO_SNDBUF` (`UDPSendBufSize`, default 7 MB) on the listening socket
through a `net.ListenConfig` control function (`setListenerSockopts`, in
`sockopt_unix.go` and `sockopt_windows.go`). It sets no `SO_REUSEADDR` on any
platform, so the listener holds its address exclusively and a second bind of
it, by another transport or any other socket, fails with `EADDRINUSE`. `Stop`
closes the socket (quic-go never closes a socket it was handed), and UDP has
no `TIME_WAIT`, so a restart binds the same address as soon as `Stop` returns
without any reuse option. On Linux the option would let two sockets that both
set it share the address and silently split its datagrams; on Windows it
would let a socket bind over the live listener. A `setsockopt` failure is logged at WARN (on Unix, naming
`net.core.rmem_max` / `net.core.wmem_max`) rather than failing startup, so a
host with tight sysctls runs with the OS default instead of refusing to boot.
Setting either buffer to a negative value skips that call; 0 is replaced
with the 7 MB default before the socket is bound.

## Send path

Source: `pkg/internal/transport/quic.go`

```
Engine Step Worker
    |
    |  sender.Send(msgs []proto.Message)
    v
QUICTransport.Send()
    |-- for each msg: deep-copy entries + snapshot membership maps
    |   (break alias with the step worker's reusable proposeBuf)
    |-- addr = registry.Resolve(msg.ShardID, msg.To)   // miss => drop, "unresolved_target"
    |-- enqueueToTarget(addr, msg)                     // non-blocking enqueue
    v
sendQueue (per target: data channel cap 2048 + heartbeat channel cap 64)
    |
    v  drained by background sendQueueWorker(target) goroutine
sendQueueWorker
    |-- read first message, then drain buffered messages into a batch
    |   (heartbeats drained before data; up to 16 hb / 256 data per batch)
    |-- sendToTarget: heartbeat-only batch -> sendHeartbeatBatch (fast path)
    |                 otherwise            -> sendBatch
    |-- clear the batch once written, so sent entries are not kept reachable
    v
sendBatch(target, msgs)
    |-- loop: sendableGroup(headerSize, msgs) -> how many fit ONE frame
    |   |-- msgs[0] unframeable? drop it ("unsendable"), continue
    |   |-- sendFrame(target, msgs[:n], payloadSize)
    |   |-- heartbeats waiting in hbCh? write up to 16 now, before the next frame
    v
sendFrame
    |-- build MessageBatch{BinVer, DeploymentID, SourceEpoch, MaxBinVer, SourceAddress, Requests}
    |-- bufPtr = getBuf(size + FrameHeaderSize)   // sync.Pool
    |-- mb.MarshalTo(payloadBuf)
    |-- non-heartbeat && !DisableCompression: Snappy encode; keep only if smaller
    |-- MarshalFrame(buf, payload, flags)         // prepend the 8-byte header
    |-- stream = getStream(target, shardID, isHeartbeat)
    |-- stream.SetWriteDeadline(now + sendWriteDeadline)   // 2s
    |-- stream.Write(buf[:frameSize])
    |-- putBuf(bufPtr)
```

Key properties:

- **Non-blocking enqueue.** `Send` deep-copies and enqueues; it never dials,
  opens streams, or writes. The step worker cannot stall on transport I/O.
- **Deep copy is not optional.** `Entry.Cmd` aliases the step worker's reusable
  `proposeBuf`, and `proto.Snapshot` embeds `Membership`'s six maps, which
  `MarshalTo` ranges over on the async send path. A caller mutating those in
  place would be an unrecoverable "concurrent map iteration and map write" fatal
  error that the worker's `recover` cannot catch.
- **Best-effort drop on full.** A full channel drops the message, counts
  `queue_full`, and Raft retransmits on the next heartbeat or replicate cycle.
  With `MaxSendQueueBytes` set, a data message that would take the queue past
  that size is dropped the same way. A queue holding no counted bytes always
  takes one message, and heartbeats are not counted.
- **Per-target send queues.** Each target address gets its own buffered queue and
  a dedicated `sendQueueWorker`, so a slow target cannot block a fast one.
- **A batch is a coalescing artifact, never all-or-nothing.** Messages whose
  combined marshaled size exceeds `MaxFrameSize` are split across consecutive
  frames on the same ordered stream rather than dropped together.
- **Unsendable messages are dropped before the write.** A message with more than
  `proto.MaxEntriesPerMessage` (10000) entries, or larger on its own than a
  frame, is refused by `sendBatch` and logged at ERROR with the drop reason
  `unsendable`. Writing it would make the peer's decoder reset the stream, which
  the sender can only read as an I/O failure, so the identical batch would be
  retried forever. See [Replication payload sizing](#replication-payload-sizing).
- **Buffer pooling.** `sync.Pool` with initial capacity
  `SendBatchMaxSize + FrameHeaderSize`; buffers above `maxPoolBufSize` (256 KB)
  are left for GC. A separate pool recycles Snappy encode destinations.
- **Compression.** Snappy is applied to non-heartbeat frames by default, and the
  compressed payload is kept only when it is actually smaller. Heartbeats skip
  it (about 100 bytes each, where Snappy costs more latency than it saves).
  `TransportConfig.DisableCompression` turns it off entirely.
- **Heartbeat fast path.** A heartbeat-only batch uses `sendHeartbeatBatch`,
  which writes through a `MessageBatch` header prefix pre-serialized once in
  `Start` (`BinVer`, `DeploymentID`, `SourceEpoch`, `MaxBinVer`,
  `SourceAddress`), overwrites its `BinVer` with the lowest committed wire
  version among the batch's shards, computes the frame size from the constant
  `proto.HeartbeatMessageSize` (100 bytes), and skips compression. The wire
  result is an ordinary `FlagNone` frame.
- **Heartbeat metrics.** `sendHeartbeatBatch` counts each heartbeat it writes
  with `IncMessagesSent` and observes one `ObserveSendLatency` per write, as
  `sendFrame` does for data, without an allocation per heartbeat.
- **Heartbeats between data frames.** The one worker per peer writes both data
  and heartbeats. After each data frame of a batch it writes every heartbeat
  waiting in `hbCh` when it looks (in writes of at most 16), so a heartbeat
  waits for at most the data frame being written. Heartbeats queued while those
  are written wait for the next frame, so a fast producer cannot hold back the
  data frames left in that batch. Before a batch starts, waiting heartbeats
  still go first. Data order is unchanged, and each frame keeps its own
  netfault identities.
- **Write deadline.** `sendWriteDeadline` is 2 s, kept short so a peer restart is
  detected quickly instead of stalling replication. `heartbeatWriteDeadline` is
  the same 2 s. One frame is one `Write` under that deadline, so the link must
  carry a whole frame in 2 s. `sendableGroup` packs queued messages into a frame
  of up to `MaxFrameSize` (16 MiB) before Snappy, and one Replicate message
  carries up to `Config.MaxApplyEntrySize` of entries (default
  `MaxReplicationPayloadBytes`, about 16 MB). A full frame of incompressible
  entries therefore needs about 8 MB/s (about 64 Mbit/s) of goodput to the
  peer. A slower link fails the write, evicts the connection and drops the
  frame; raft sends the same entries again and the follower does not catch up.
  On a slower link lower `MaxApplyEntrySize` to about link rate × 2 s, with
  margin. Remaining limit: this bounds each message, not each frame. When
  several Replicate messages for one peer are queued together, the worker still
  packs them into one frame of up to `MaxFrameSize`.

### Replication payload sizing

`MaxReplicationPayloadBytes` (`pkg/internal/transport/frame.go`) is the largest
raw entry payload one replication batch may carry and still fit a frame:

```
MaxFrameSize - FrameHeaderSize - batchFramingReserve
  = 16777216  - 8               - 65536
  = 16711672 bytes (~15.94 MB)
```

Raft's `maxReplicationPayload` is `Config.MaxApplyEntrySize`, whose default is
this constant (`config.DefaultMaxApplyEntrySize`), and `Config.Validate` rejects
any larger value with `*MaxApplyEntrySizeExceededError`. `pkg/config` carries a
duplicate of the constant, and a compile-time assertion in `frame.go` fails the
build if the duplicate is ever larger than the transport's bound. The duplicate
exists because `pkg/internal/transport` imports `pkg/config` and the dependency
cannot go the other way.

The clamp is load bearing. An oversized message is dropped by the send path,
raft does not advance the follower's next index, so it rebuilds the identical
oversized message on every replicate cycle and the follower never catches up:
no backoff, no batch-size reduction, and no snapshot fallback, because the
entries are still present. `proto.MaxEntriesPerMessage` is the other half of the
same contract: a byte-bounded batch of tiny entries can still exceed the
decoder's entry-count limit with the same outcome.

### Per-target send queues and idle pruning

`Send` is non-blocking because each target address has a dedicated buffered
`sendQueue` (data channel capacity 2048, plus a high-priority heartbeat channel)
drained by a background `sendQueueWorker`. To avoid leaking goroutines and memory
as cluster membership changes, a worker that sees no traffic for
`sendQueueIdleTimeout` (60 s) removes its queue from the `sendQueues` map and
exits; the next `Send` to that target lazily recreates the queue.

That idle-prune introduces a race: a producer may have already obtained the
`*sendQueue` from `getOrCreateSendQueue` and offer into a channel whose worker
has just pruned the map entry and returned, leaving the message in an orphaned
channel with no drainer. To close it, each `sendQueue` carries a
`closed atomic.Bool`, set only under `sendQueuesMu` (write), and the offer
(`tryEnqueue`) checks `closed` and sends under `sendQueuesMu` (read), so a
message enters a queue only while it is open and enters exactly one queue:

- The idle prune checks that both channels are empty, sets `closed` and
  deletes the map entry, all under the write lock, then exits.
- `retireSendQueue` (a committed member removal) sets `closed` and deletes the
  map entry under the write lock; the worker drains what is buffered and then
  prunes itself.
- The worker's close owns the end of a queue whose worker ends for good: the
  worker on `Stop`, its terminal exit after a panic, and the supervisor's
  stopped callback each call `closeSendQueue`, which sets `closed` under the
  write lock **before** it releases the netfault copies and, when
  `MaxSendQueueBytes` bounds the queues, drains the data channel. A producer that
  resolved the queue before `Stop` and offers after
  that point finds it closed, asks for a fresh queue, and is refused because
  the transport stopped. No caller holds `sendQueuesMu` when it calls
  `closeSendQueue`.
- `getOrCreateSendQueue` treats a `closed` queue as absent on both its RLock
  fast path and its write-locked double-check, so it never hands back a
  closed queue.

A producer that finds its queue closed takes a fresh one before it offers;
the message is never sent and then re-sent. Best-effort delivery is preserved
(full queues still drop and Raft retransmits), but a message cannot be
silently lost into an orphaned channel.

When `MaxSendQueueBytes` bounds the queues, each queue counts the encoded
size of the data messages its channel holds (heartbeats are not counted).
The offer reserves the bytes before the channel send and gives them back if
the channel is full; the worker gives them back as it takes each message;
`closeSendQueue` drops what the closed queue still holds and gives back its
bytes, so a queue whose worker ended counts zero.

### Snapshot send

Source: `pkg/internal/transport/quic.go`, `SendSnapshot` and
`SendSnapshotStreaming`

Snapshots use a dedicated bidirectional stream, never the pooled message
streams:

1. `snapshotTracker.TryAdd()`, refused with `ErrStreamClosed` once `Stop` has
   begun, which is what lets shutdown wait for in-flight transfers without a
   `WaitGroup.Add`/`Wait` race.
2. Resolve the target address from the registry.
3. Get (or dial) the connection.
4. `conn.OpenStreamSync` on a context derived from `shutdownCtx` with a 60 s
   timeout covering the stream handshake.
5. Write the 56-byte `SnapshotHeader` as the first frame, **with `FlagSnapshot`
   set**. This flag is what routes the stream to the snapshot handler.
6. Write each `SnapshotChunk` as a subsequent frame with `FlagNone`. Only the
   header frame carries `FlagSnapshot`.
7. Close the stream (deferred).

**There is no in-stream acknowledgment.** The sender writes the chunks and
closes; it does not wait for the receiver to confirm them. Delivery is confirmed
at the raft layer instead, by the follower's `ReplicateResp` once its raft has
processed the install. `SnapshotStatus` tells the leader only how the send
ended; see [Snapshot transfer sequencing](#snapshot-transfer-sequencing).

**Deadlines.** Every chunk write is preceded by
`SetWriteDeadline(now + snapshotChunkWriteDeadline)` (30 s), far longer than the
2 s message deadline because a chunk can be megabytes. Without it a stalled
`WriteFrame` would hold a `snapshotTracker` slot and make `Stop` hang forever.

**Shutdown interlock.** `cancelSnapshotWriteOnStop` arms a watcher that calls
`stream.CancelWrite` when `stopC` closes, so `Stop` does not wait out a 30 s
per-chunk deadline. The returned release func is idempotent and disarms under a
mutex, and both send paths call it **explicitly after the last chunk, before any
success bookkeeping**. Without that ordering, a `close(stopC)` landing between
the final write and the deferred release would let the watcher reset a stream
that already carried the whole snapshot, discarding the peer's buffered data
while the sender reported `OnSnapshotSent` and incremented `IncSnapshotsSent`.

**Streaming variant.** `SendSnapshotStreaming(meta, produce)` takes a
`SnapshotChunkProducer` that emits chunks one at a time through a callback, so
at most one chunk (typically 2 MB) is resident regardless of snapshot size.
`SendSnapshot`, which takes a fully materialized `[]proto.SnapshotChunk`, is the
older form and requires the whole snapshot in memory.

**Confidentiality in transit** comes from QUIC's mandatory TLS 1.3 plus mTLS.
There is no application-layer encryption of chunk payloads on top of it. At-rest
snapshot encryption is the barrier's job; see
[Encryption](../seal-barrier/architecture.md).

### Snapshot transfer sequencing

`msg.Hint` on an `InstallSnapshot` message carries `raft.snapshotSeq`, a
monotonically increasing counter local to the sending raft instance, stamped by
`sendSnapshot` and recorded on the remote's `snapshotSeq` by
`becomeSnapshot`. It is a **transfer sequence number, not a log index**.

When the `SnapshotStatus` comes back, raft accepts it only when
`rm.state == remoteSnapshot && msg.Hint == rm.snapshotSeq`; anything else is a
status for a superseded attempt and is discarded. That is what disambiguates
re-sends of the same snapshot *index*, which are otherwise indistinguishable.

`deliverSnapshotControl` (`pkg/messagehandler.go`) retries one-shot snapshot
control messages `snapshotCtrlDeliverAttempts` (5) times with a
`snapshotCtrlDeliverBackoff` (100 ms) pause, because these messages have no
protocol-level retransmission: a dropped status leaves the leader's remote
paused in snapshot state until the follower's acknowledgment arrives or the
backstop countdown armed when the send began (`snapshotTransferTicks`, 60 ticks)
runs out. Full state-machine detail lives in [Raft
Protocol](../raft-consensus/engineering.md).

## Receive path

Source: `pkg/internal/transport/recv.go`

```
QUIC Listener
    |-- admitConnection(remote), if an AdmissionCheck is set   // refused: CONNECTION_REFUSED, no TLS
    |-- TLS handshake
    v
startAcceptLoop()
    |-- sem = make(chan struct{}, MaxIncomingConnections)   // once, kept across restarts
    |-- ipTracker = newIPConnTracker(MaxConnectionsPerIP)
    v
acceptLoop(sem, ipTracker)  [scoped by shutdownCtx]
    |-- listener.Accept(shutdownCtx) -> conn
    |-- ipTracker.tryAcquire(ip)                  // MaxConnectionsPerIP
    |-- refuseInboundPromiscuousCert(conn)        // peer cert must not cover US
    |-- sem acquire (NON-blocking; refuse at limit)
    |-- publishInboundConn(conn) -> activity      // inboundConns entry; reclaim policies
    |-- go handleConnection(conn, activity)
    v
handleConnection(conn, activity)  [scoped by conn.Context()]
    |-- acquirePeerMsgBudgetRef(conn)             // per-PEER receive sub-budget
    |-- verifyInboundPeer(conn), if a peer hook is set   // refused: close, return
    |-- streamSem = make(chan struct{}, MaxStreamsPerConnection)   // data streams
    |-- snapSem   = make(chan struct{}, MaxConcurrentSnapshotRecv) // snapshot streams
    |-- loop: conn.AcceptStream(connCtx) -> stream
    |-- streamSem acquire (or connCtx done)
    |-- go handleStream(conn, stream, activity, streamSem, snapSem)
    v
handleStream(...)
    |-- loop:
    |   |-- readFrameHeaderResilient(idleTimeout=30s, activeTimeout=30s)
    |   |     |-- clean idle boundary on a LIVE conn -> errStreamIdle, keep stream
    |   |     |-- partial header -> finish under the active deadline
    |   |-- activity.touch(now)              // stamps the connection as live
    |   |-- if flags & FlagSnapshot:
    |   |       handoffToSnapSem: release streamSem, non-blocking acquire snapSem
    |   |       handleSnapshotStream, return
    |   |-- handleMessageFrame(conn, stream, length, flags)
    v
handleMessageFrame(...)
    |-- charge = proto.DecodeCharge(length)  // length x MaxDecodeMemoryFactor
    |-- reserveConnMsgRecvBudget(conn, charge)  // per-peer sub-budget, first
    |-- reserveMsgRecvBudget(charge)         // aggregate; on refusal hand the per-peer charge back, then drain
    |-- buf = getRecvBuf(length)             // sync.Pool
    |-- io.ReadFull(stream, payload)
    |-- if FlagCompressed: bound declared size, charge the delta, Snappy decode
    |-- batch.UnmarshalFromWindow(payload, Wire.Proto)   // pooled *proto.MessageBatch
    |-- reject any msg with ShardID == 0
    |-- validate DeploymentID               // cross-deployment rejection, before any connection state changes
    |-- clear SourceAddress unless the peer cert covers it
    |-- evictStaleOutboundOnRecv(SourceAddress, SourceEpoch, conn)
    |-- validate message count <= proto.MaxMessagesPerBatch
    |-- bulk-copy every Entry.Cmd out of the pooled buffer (ONE allocation)
    |-- putRecvBuf(buf); return the Snappy buffer
    |-- handler.HandleMessage(batch, PeerAuth{Identity, AuthorizesAddress})
    v
hostMessageHandler.HandleMessage()
    |-- bind msg.From to PeerAuth.Identity (committed, pending or anchor config)
    |-- drop it if the batch's wire version is outside this host's window
    |-- LeaderExec / LeaderExecResp: host.serveLeaderExec / completeLeaderExec
    |-- otherwise engine.DeliverMessage(msg.ShardID, msg); engine.NotifyWork(msg.ShardID)
```

`LeaderExec` (28) and `LeaderExecResp` (29), the leader-executed request and
its reply, are ordinary messages in an ordinary `MessageBatch`: the transport
has no leader-exec path of its own. They pass the same deny-list, destination
and sender-binding checks as every other message, with no type exempted, and
only then does the host route them to the leader-exec handler instead of the
raft engine. A frame whose sender fails binding is dropped with the usual
reason (`missing_identity`, `unknown_member`, `identity_mismatch` and so on)
before it reaches either.

**Admission check.** With `Config.AdmissionCheck` set, `Start` installs
`admitConnection` as `quic.Transport.ConnContext`; without one the callback
stays nil. quic-go calls it on its one server goroutine, before it creates the
connection, so a refused address costs no TLS work and no connection state, and
a slow check delays every other new connection. The check runs on a helper
goroutine while that goroutine waits, so a panic or `runtime.Goexit` in it
refuses the one connection and cannot end the listener. The refused dialer sees
a `*quic.TransportError` with `CONNECTION_REFUSED`, which is a plain dial
failure and not a remembered refusal: its next send dials again.

**Connection limits.** `acceptLoop` enforces `MaxIncomingConnections` (default
256) via a semaphore and `MaxConnectionsPerIP` (default 16) via an
`ipConnTracker`. Both acquisitions are non-blocking: at the global limit the
connection is closed with `QUICErrConnLimitReached`, at the per-IP limit with
`QUICErrIPLimitReached`.

**Idle streams are kept open on purpose.** `StreamReadIdleTimeout` (30 s) bounds
how long a read waits *at a clean frame boundary* before re-checking the
connection's liveness. It is not a stream lifetime. A sender caches and reuses
one stream across bursts, so abandoning an idle stream on a live connection puts
the leader back to writing into a stream nobody drains: proposals stop
committing and never self-heal. Only a dead connection or a half-delivered frame
stalling past `frameReadActiveTimeout` (30 s) ends a stream. The cost is that
each accepted stream pins one goroutine and one `MaxStreamsPerConnection` slot
until its connection closes, bounding worst-case goroutines from authenticated
peers at `MaxIncomingConnections × MaxStreamsPerConnection` (65536 at the
defaults).

**Frame rejection keeps the connection.** When a frame is refused for a protocol
violation the stream is abandoned with `QUICStreamErrFrameRejected` as the
STOP_SENDING code, so the peer can tell "your frame was unacceptable" from "this
receiver is gone" and drop only the batch. `stream.CancelRead` is called on
every exit path because quic-go's `stream.Close` closes the send direction only;
leaving the receive direction open would black-hole up to
`MaxStreamReceiveWindow` of the peer's traffic while its `sendBatch` reported
success.

**Receive-budget exhaustion is transient.** `handleMessageFrame` drains the frame
body and returns `ErrMessageRecvMemoryBudgetExceeded`, and `handleStream`
*continues* rather than tearing the stream down. Tearing it down would fail the
peer's next write, evict the whole connection, and turn one peer's burst into
cluster-wide connection churn for every other peer sharing the budget.

**Peer-driven logs are sampled.** Every warning reachable from the receive path
is triggerable at frame rate by one authenticated peer, and slog's default
handler writes synchronously to stderr under a single mutex, so an unsampled
line there puts a write syscall on the raft receive path and serializes every
other log call in the process behind it. Each is gated by `LogSampled` at
`protocolViolationLogInterval` (10 s) and paired with an unconditional counter
(`recvBudgetDrops`, `zeroShardDrops`, `spoofedSourceClears`,
`snapshotStreamDrops`, `peerFrameRejections`) so the sampled
line can carry the true total. The rate-limit stamps are per transport instance,
not package-global: many transports run in one process during tests and
in-process multi-node deployments.

**Accept-loop resilience:** Each accept iteration runs inside a deferred panic
recovery boundary (`acceptLoopIteration`). A recovered panic is logged with a
full stack trace and, before re-entering, the loop applies a
`supervise.RestartDelay` (100 ms) backoff so a persistent panic trigger cannot
spin the CPU or flood logs. An `Accept` error while the transport is not
stopped takes the same backoff: quic-go returns one only once the listener is
closed, and then on every call, so a listener that failed for good costs one
logged attempt per restart delay rather than a spin. A successful accept and a
refused admission re-enter immediately, so accept latency is unaffected. This mirrors the backoff applied
to `sendQueueWorker` and `connectionCleanup`.

**Goexit and hostile log handlers:** the accept loop, the connection cleanup
loop and every send-queue worker run under `supervise.Supervise`
(`pkg/internal/supervise`), which starts the loop again on a fresh goroutine,
after the same delay and with the same `wg` accounting, when a
`runtime.Goexit` in code it runs (a slog handler, an identity resolver, an
event listener) ends it. The accept loop's semaphore and per-IP tracker are
created once, outside the restarted loop, so a restart keeps the admission
accounting of the connections already running, and `acceptWG` is released
exactly once: on the loop's normal return, or by the supervisor when a Goexit
ends it during shutdown. Every transport recovery — these three, and the
one-shot `handleConnection`, `handleStream` and `preOpenHeartbeatStream` —
settles first and logs last: the diagnostic goes through
`supervise.LogContained`, off the goroutine it reports on, so a slog handler
or a panic value's `String`/`Error` method that panics or calls
`runtime.Goexit` cannot crash the process or end the goroutine it is reporting
on. `LogContained` never blocks its caller: it queues the record for the one
contained-diagnostics worker (see `docs/raft-consensus/engineering.md`), and a
slog handler that blocks costs that worker and a bounded queue, not a
goroutine per record — a peer that keeps sending snapshot streams the receiver
rejects cannot grow the goroutine count through their diagnostics. The cleanup
sweep releases the connection-pool lock by `defer`, so a panic in it cannot
leave the pool locked for the restarted sweep and every sender.

**Critical windows.** The transport runs code it does not own at these points:
a slog handler (any log call), an `EventListener` callback or the revocation
`OnCertRevoked` notification, a `MetricsCollector`, the host's identity resolver
and refusal callbacks (`OnPeerRefused`, `OnWireVersionRefused`), and the
peer hook (`PeerVerifier` or `PeerAuthenticator`), which runs during connection
setup on a contained goroutine. None of it runs between
a state change and the cleanup or hand-off that settles it. Inside a window
like that, a panic or `runtime.Goexit` would skip the settlement. Each window
is closed one of three ways:

- **Settle first.** All structural work is done, or owned by a defer that user
  code cannot skip, before any user code runs.
- **Contain diagnostics.** A log call on a path with work still to do goes
  through `supervise.LogContained`.
- **Isolate callbacks.** A callback runs through `deliverEvent`
  (`supervise.RunEach`): synchronously and in order, on a helper goroutine
  that the transport waits for.

| Window | Settled by |
|---|---|
| connection accepted, per-IP slot and semaphore taken, before the handler owns them | a deferred rollback releases every slot and closes the connection on any exit that does not hand them over; the refusal is logged afterwards |
| data-stream slot released at snapshot hand-off, before the stream's ownership flag is cleared | the flag is cleared together with the release; the refusal log is contained |
| frame budget refused, before the body is drained | the warning is contained, so the stream survives at a clean boundary |
| inbound batch delivered | receive metrics are recorded after `HandleMessage` |
| dead connections removed from the pool, before their streams are evicted and `OnConnectionFailed` delivered | every eviction runs first; then the logs (contained), then one isolated callback per target |
| revoked, idle, removed or shutting-down connection found | closed before its log, which is contained |
| stale outbound found on the receive path | unpooled, handed to its drain goroutine and its streams evicted before the log; closed after `staleOutboundDrainGrace` (1 s), so frames already written still arrive |
| write failure on the send or heartbeat path | buffer returned and connection or stream evicted before the drop metric and log |
| stream dropped from the pool, before it is closed | every dropped stream is closed before any log |
| dial complete, before senders coalesced on it are released | the connection event is reported after `singleflight.Do` returns, by the dialing goroutine only |
| snapshot fully sent | `sendOK` is recorded first; the log, `OnSnapshotSent` and the metric are isolated, and `OnSnapshotSendAborted` is armed before `OnSnapshotSendStarted` runs |
| snapshot rejected or received | the rejection is handed to the dispatcher first; logs are contained and callbacks isolated |
| teardown in `stop()` | every diagnostic is contained, so no log can leave a lock held or a step undone |
| revocation: failed CRL read, changed CRL, initial load | the set is marked stale, or the new set committed, or the reload loop started, before the log, which is contained |
| revoked certificate found in the TLS handshake | `OnCertRevoked` is isolated from the handshake goroutine |

What remains, and why it is safe: a log, metric or identity resolver on a path
that drops messages (an unresolved target, a full queue, an unsendable
message, an identity mismatch) holds nothing, so an abnormal exit there loses
only messages that Raft retransmits. A log on a stream-teardown path
(protocol violation, drain failure) runs while every stream
resource is still owned by a defer.

### Stream isolation (data vs snapshot)

`handleConnection` maintains **two** per-connection semaphores so slow snapshot
transfers can never starve acceptance of replication and heartbeat streams:

- `streamSem` (sized to `MaxStreamsPerConnection`) bounds concurrent
  **data-stream** processing goroutines.
- `snapSem` (sized to `MaxConcurrentSnapshotRecv`, default 4) bounds concurrent
  **snapshot** receives.

Every accepted stream first acquires a `streamSem` slot. A data stream holds it
until `handleStream` returns; a snapshot stream gives it up early. On detecting
`FlagSnapshot`, `handleStream` releases the `streamSem` slot and acquires a
`snapSem` slot for the duration of the (potentially multi-second) transfer; a
`streamSemHeld` flag tracks ownership so the slot is released exactly once and
never double-released in the deferred cleanup. If the snapshot budget is
exhausted (or the connection is closing) the acquisition is non-blocking and the
snapshot is dropped rather than blocking acceptance of new streams. A drop at
this limit is reported only by the sampled WARN `snapshot stream dropped:
per-connection snapshot limit reached`; it reaches neither
`IncSnapshotsRejected` nor `OnSnapshotRejected`.

Because snapshot transfers are accounted against `snapSem` rather than
`streamSem`, the QUIC-level `MaxIncomingStreams` limit (set in
`NewQUICTransport`) is sized as `MaxStreamsPerConnection + MaxConcurrentSnapshotRecv`
so flow-control backpressure kicks in exactly when the combined data + snapshot
processing capacity is reached. A floor of
`StreamPoolSize + snapshotStreamHeadroom` (4) is also enforced so an operator who
raises `StreamPoolSize` cannot starve a peer's snapshot stream on QUIC flow
control.

### Receive memory budgets

A frame's buffer is allocated from its declared length before the body is
read, so without an aggregate cap an authenticated peer can open many streams
that each declare `MaxFrameSize` and withhold the body, pinning 16 MB per stream
until the read deadline. Two budgets bound that:

- **`msgRecvBudget`** is the host-wide `MaxMessageReceiveMemory`. A frame
  reserves `proto.DecodeCharge(length)`, its declared length times
  `proto.MaxDecodeMemoryFactor` (8), before allocating, and releases on
  dispatch; a compressed frame later reserves the decode charge of its
  decompression delta too. The factor is the measured ceiling on heap per wire
  byte, so the budget bounds the heap decoded frames can occupy, not just the
  bytes read. The arithmetic saturates rather than wraps.
- **`connMsgBudget`** is a per-peer sub-budget capped at `maxConnMsgRecv`
  (`MaxMessageReceiveMemory / 4`, floored at `maxFrameCharge` so a legal frame
  always fits). It is charged in the same decode-charge unit as
  `msgRecvBudget`; charged in wire bytes against an aggregate charged at 8x, the
  cap was twice the aggregate and bounded nothing.

The per-peer sub-budget is reserved first. A frame refused by either budget
holds nothing while its body drains: a refused frame that kept its aggregate
reservation through the drain would let a peer that withholds its bodies hold
the aggregate whatever its cap.

The default budget is derived, not fixed. `maxFrameCharge` is
`proto.FrameDecodeCharge(MaxFrameSize, MaxDecompressedSize)`, the most one frame
can reserve under the two reservations above, 128 MB at today's constants. The
default is `config.DefaultMessageReceiveBudgetFrames` (4) of those, 512 MB, and
`Validate` rejects a budget below one with `*MaxMessageReceiveMemoryTooSmallError`.
Because the default and the receive path both build on `proto.DecodeCharge`, a
change to the frame size or the decode factor moves both together.

The sub-budget is keyed on the peer's authenticated node identity, not on
`*quic.Conn`. A per-connection key bounds nothing: `MaxConnectionsPerIP` is 16,
so one peer can open four connections, saturate four separate sub-budgets,
drive the global budget to zero, and have every other peer's frames dropped.
Entries are refcounted by live connection, removed when the last one closes,
and retired atomically so a concurrent acquire cannot split a peer's
accounting.

Compression is charged honestly. Snappy reaches ratios above 1000:1, so a
compressed frame reserves the compressed length up front and then reserves the
positive delta to the declared decompressed length before decoding, with
balanced deferred releases on every exit path. Charging only the compressed
length would defeat the aggregate budget.

### Entry.Cmd buffer safety

`Entry.UnmarshalFrom` is zero-copy: `Cmd` aliases the source buffer. The receive
buffer is pooled and recycled while the step worker still reads those fields
asynchronously, so any alias left behind would be read after the buffer had been
handed to another frame.

The receive path detaches every `Cmd` into **one bulk allocation** before
returning the buffer, reducing N allocations per frame to 1:

```go
totalCmdBytes := 0
for i := range batch.Requests {
    for j := range batch.Requests[i].Entries {
        totalCmdBytes += len(batch.Requests[i].Entries[j].Cmd)
    }
}
if totalCmdBytes > 0 {
    bulk := make([]byte, totalCmdBytes)
    off := 0
    for i := range batch.Requests {
        for j := range batch.Requests[i].Entries {
            cmd := batch.Requests[i].Entries[j].Cmd
            if len(cmd) > 0 {
                copy(bulk[off:], cmd)
                batch.Requests[i].Entries[j].Cmd = bulk[off : off+len(cmd) : off+len(cmd)]
                off += len(cmd)
            }
        }
    }
}
```

`Cmd` is the only such alias on a decoded `Message`. `Snapshot.Filepath` and
every membership map own their storage already (their decoders copy).

Source: `pkg/internal/transport/recv.go`, `handleMessageFrame()`

The same reasoning governs the read side that feeds `sendAppend`.
`LogReader.protoEntryBuf` (`pkg/logdb/reader.go`) is retained by `GetRange`'s
caller past the lock, so it is confined to the single goroutine that owns
`GetRange`: the step worker on a running shard, and `StartShard` before that
worker exists, which never overlap. Sharing it across goroutines is a data
race. Every other reader takes a separate path: `termLocked` has its own
`termLogdbBuf`/`termProtoBuf` and never retains a result, and `GetRangeCopy`
copies under the lock into a private buffer. See
[Engine Pipeline](../raft-consensus/engineering.md) and [WAL Storage](../log-storage/engineering.md).

### Snapshot receive

When `FlagSnapshot` is set on the first frame, the stream is routed to
`handleSnapshotStream` -> `processSnapshotHeader` -> `snapshotReceiver`.

The `SnapshotHeader` (56 bytes) identifies the snapshot and its sender:

```go
type SnapshotHeader struct {
    ShardID    uint64
    ReplicaID  uint64
    Index      uint64
    Term       uint64
    ChunkCount uint64
    Epoch      uint64
    From       uint64
}
```

All seven fields are big-endian. `Epoch` is the barrier encryption epoch of the
streamed bytes, and it is 0 from every current sender: the sender decrypts
before streaming and sends the snapshot as plaintext inside TLS. The receiver
does not persist it: it encrypts the artifact under its own barrier as it
writes it and records its own epoch in `snapshot.meta` and LogDB. A non-zero
`Epoch` would be registered with the barrier's `EpochTracker` while the
transfer is in flight, so its key is not purged underneath it.

`From` is the sending replica. The receiver authorizes the transfer from the
header alone, through `MessageHandler.AuthorizeSnapshot(shard, replica, from,
index, peer)`, which the host answers with the same gates `HandleSnapshot`
applies, before it takes a receive slot or any memory. Authorizing only after
the transfer would let any holder of a cluster certificate, a member of no
shard, hold a peer's slots and half the snapshot memory budget for the length
of a transfer. Every chunk must then carry the header's `From` and `ReplicaID`
(as well as its shard, index and epoch), so what is persisted is what was
authorized; `HandleSnapshot` re-checks before it persists anything. A rejection
before authorization is counted under shard 0, since the shard the header names
is unverified until then. A snapshot offered to a shard that is failed or
stopping is refused as `not_accepting`, an ordinary state rather than an
authorization failure.

Source: `pkg/internal/transport/snapshot_header.go`

The `snapshotReceiver` enforces host-wide limits:

- **MaxConcurrentSnapshotReceives** (default 4): parallel inbound transfers,
  across every peer.
- **MaxSnapshotReceiveMemory** (default 1 GB): total in-flight chunk memory.
  `receiveChunks` keeps every accepted chunk for the whole transfer, and what it
  keeps is charged for that long, before the memory is allocated.
  `proto.SnapshotChunkReader` reads every frame the same way, whatever its size.
  What stands before the data passes through a window of 64 KiB, which every
  frame uses again. The data, which comes last, is read from the stream into
  memory of its own length, so no frame is kept and no data is copied. A length
  the peer declares is checked against the rest of the frame and against the
  budget before memory is taken.

  The membership, which every chunk repeats, is decoded from the first chunk and
  kept once. In every further chunk its encoded bytes are hashed (SHA-256) as they
  pass the window, and a chunk with another membership ends the transfer as
  `malformed`. The path and the file record are kept as the first chunk of each
  file has them, and the further chunks of the file share them.

  | Memory | Limit | What counts |
  |---|---|---|
  | budget | `MaxSnapshotReceiveMemory` | the data, and once the encoded length of each membership, path and file record that is kept |
  | allowance | one sixty-fourth of the data the same transfer has charged | the blocks of chunk records; what passes the allowance counts against the budget |
  | reserve | 4.79 MiB (`snapshotSlotReserveBytes`) for each of `MaxConcurrentSnapshotReceives` | the window, what a decoded membership takes beyond its encoded length, the table of blocks, and the first block |

  The records of the chunks (`SnapshotChunks`) lie in blocks of 64
  (`snapshotBlockChunks`). A block is charged whole, with the room of one record
  more for what the allocator rounds up, and only then allocated; it is never
  copied or grown. A table with one pointer for each block of the declared count,
  128 KiB at the most, says which block is which and is allocated once. A refused
  transfer has therefore allocated nothing beyond its reserve. The handler puts
  the records in order in the same blocks (`validateSnapshotChunks`) and allocates
  nothing for it.

  Received snapshots use at most the sum of the three: `MaxSnapshotReceiveMemory`
  × 65/64 + `MaxConcurrentSnapshotReceives` × 4.79 MiB, 1059 MiB at the defaults.
  Each transfer has its allowance from its own data, so none uses up another's.
  The sum is taken anew with each chunk: a transfer that begins with short chunks
  gets back what its later data covers. 64 chunks of 32 KiB, the least a full
  paced frame carries, bring the allowance for the next block. The reserve is
  computed from the limits of the format, so no legal membership needs more, and
  no other transfer can use it up. It is charged to nothing.

  Every part of a frame counts once at most, so no transfer costs the budget more
  than its whole frames and their structs. A snapshot the budget admits in chunks
  of 2 MiB is admitted with every send rate. `reserveChunkMemory` is
  the only code that charges the budget.
  `maxAdmissibleChunkCount` uses the same sum: the first
  block, which is the reserve's, and as many more as the budget has room for.
  `TransportConfig.Validate` refuses a value above 0 but below
  `proto.MaxSnapshotChunkDataLen` plus 64 KiB, the memory one largest chunk
  needs; 0 selects the default. Both budget rejections name
  `MaxSnapshotReceiveMemory`, and the per-peer one names the share.
- **MaxSnapshotReceiveRate** (default 256 MB/s): the receive loop paces chunk
  reads by sleeping proportional to each chunk's size (`rateLimitChunkSleep`).
  This one is not host-wide: it paces each transfer separately, so the
  host-wide ceiling is the rate times `MaxConcurrentSnapshotReceives`.

...and per-peer sub-limits on top of them, because a host-global semaphore and
budget are both holdable in full by one peer, after which every legitimate
snapshot to a recovering follower is dropped and the shard cannot restore
quorum:

- `maxPerPeer` = `ceil(MaxConcurrentSnapshotRecv / 2)` concurrent transfers.
- `maxPerPeerMemory`, derived from the global budget in the same proportion
  (`perPeerSnapshotMemory`), floored so one maximum-size legal chunk always
  fits and clamped to the global budget. Without it a peer entitled to two of
  four slots could still charge the *whole* budget against either one. At the
  defaults the share is 512 MiB: a larger snapshot is refused on every
  attempt, so size the budget at more than n/ceil(n/2) (about 2) times the
  largest snapshot.

Both are keyed on `snapshotFairnessKey`, derived from the peer's authenticated
certificate rather than from anything the peer picks per connection. Keying a
fairness limit on an `ip:port` makes it a formality.

**Whole-transfer liveness.** The per-frame read deadline is reset every
iteration, so on its own it bounds nothing: a peer emitting one frame header
just inside each deadline holds a concurrency slot indefinitely. Four bounds
close that:

| Bound | Value | Purpose |
|-------|-------|---------|
| `transferLimit` | `transferBudget`, or 30 s (`chunkAllowance`) for each declared chunk when that is longer | Absolute deadline |
| `transferBudget` | derived, clamped to [`minSnapshotTransferDuration` 5 min, `maxSnapshotTransferDuration` 1 h] | What the declared work takes at this host's own rate: `snapshotProgressGracePeriod` plus `snapshotTransferRateMultiple` (16) times the time the declared chunks take at the configured rate limit |
| `snapshotProgressGracePeriod` | 60 s | Grace before the throughput floor applies, absorbing stream setup and sender disk reads |
| `minSnapshotReceiveBytesPerSec` | 4096 | Average throughput required over the last minute (`snapshotProgressWindow`), past the grace period; half of what a transfer gets that shares the least send rate with seven others, so it only evicts a peer trickling bytes to hold a slot |
| `maxConsecutiveZeroLengthFrames` | 8 | A legitimate sender emits none, so a run of them is a peer burning the declared `ChunkCount` |

Two drops come before the snapshot header is read and neither increments
`IncSnapshotsRejected` nor fires `OnSnapshotRejected`: a stream over the
per-connection snapshot limit (`recv.go`), which is logged at a sampled rate,
and a stream whose connection has ended or whose transport is stopping when it
is handed to the snapshot budget. Every other transfer that does not complete, including one whose
header could not be read (counted under shard 0), increments
`IncSnapshotsRejected` exactly once and submits `OnSnapshotRejected` exactly
once (delivered on the host's listener dispatcher, installed with
`SetListenerDispatcher`). When the
listener queue is full that notification is dropped, logged and counted in
`ListenerNotificationsDropped`; the rejection counter still counts the
transfer. A refusal routes through `rejectStream` or `rejectSnapshot`, which
do both. A stream read that fails while the transport is stopping (a stop
cancels a blocked read) counts as `shutdown`, not `io_error`. A frame header
that was read in full but is invalid (bad magic, version, flags or length)
counts as `malformed`, also while the transport is stopping. A transfer that ends
before every declared chunk arrived does both too, with the reason `shutdown`
when the transport is stopping, `malformed` when the header declared no
chunks, and `io_error` otherwise (an early EOF or a failed read deadline). A
complete transfer whose snapshot handler returns an error (a refused chunk
set; a refusal for a paused or stopped shard, a sender that is not a member,
an identity mismatch or a superseded install; a failure to store the
snapshot; or a recovery that could not be
queued after the snapshot was recorded) is logged and counted as `io_error`,
but does not fire `OnSnapshotRejected`: that event fires only for a transfer
that did not complete. A handler that returns no error (a duplicate or a
declined snapshot) is not counted. The reason comes from a closed label set (`shutdown`, `concurrency_limit`, `memory_budget`, `liveness`,
`malformed`, `io_error`, `unauthorized`, `not_accepting`). The set is
closed deliberately: the label
feeds Prometheus, and a per-transfer string would create unbounded child series.
A silent return would leave the sender waiting out its ack timeout with no local
record of why the transfer never landed. A transfer that ends early (the peer
closes the stream, or the transport stops) fires `OnSnapshotRejected`, logs a
warning and increments the counter.

**Rate-limit bounds:** A per-chunk sleep is capped at `maxRateLimitChunkSleep`
(5 s) so a pathologically small configured rate cannot compute a multi-day sleep
that holds the concurrency semaphore and memory budget for the entire duration.
A chunk whose sleep is capped arrives faster than the configured rate, and the
difference is not made up later: with 2 MiB chunks, rates below about 410 KiB/s
are not reached. As a complementary guard at the config boundary,
`TransportConfig.Validate` rejects any non-zero `MaxSnapshotReceiveRate` below
`MinMaxSnapshotReceiveRate` (64 KB/s); a value of 0 selects the default. The 5 s
ceiling is a defense-in-depth backstop behind that minimum-rate floor.

**Transfer liveness:** three bounds end a transfer that does not move on. Each
chunk frame must arrive within 30 s (`config.SnapshotChunkReadTimeout`). After
the first minute a transfer must have moved at least 4 KB/s on average over the
last minute (`minSnapshotReceiveBytesPerSec`, `snapshotProgressWindow`): a fast
start does not make up for a standstill later. And the whole transfer has a limit
(`transferLimit`), the longer of two: what the declared work takes at
`MaxSnapshotReceiveRate` times 16, between 5 minutes and an hour
(`transferBudget`), and 30 s for each declared chunk, which can pass the hour.
The second is there for a host that paces what it sends: each of its frames is
on its way for 15 s at the most (see the send rate below), so 30 s is twice what
an honest chunk takes. The declared count is bounded by
`maxAdmissibleChunkCount`, so the limit is too.

**Send rate:** `MaxSnapshotSendRate` puts everything a host sends in snapshots
under one `snapshotSendBudget`, `SendSnapshotStreaming` and `SendSnapshot`
alike. What counts is the encoded frame, with the path and the membership that
every chunk repeats, and the 64 bytes of the header frame that begins a transfer. A snapshot producer asks `SnapshotSendChunkSize` once for
each transfer, because the header declares the number of chunks before the first
one is sent. The frame is what the rate passes in one second, between 64 KiB and
2 MiB, and never less than twice what it repeats, so at least half of it is data.
A receiver admits `defaultMaxSnapshotChunkCount` chunks, so a snapshot that would
need more gets longer frames: at the least rate that is one above 32 GiB.
With the setting at 0 the data of a chunk is 2 MiB, and there is no
budget, no turn and no wait. With any setting the whole frame stays within the
16 MiB the format allows: beside a very large membership a chunk carries less
data. A snapshot that would need a longer frame, or more chunks than a receiver
admits, is refused before its stream is opened.

A transfer first takes a turn (`begin`). As many run at once as leave each frame
15 s (`snapshotFrameSeconds`) on its way, against the 30 s a receiver waits for
it: eight with frames of the usual size, fewer when the largest frame of any of
them is larger, one at the least. At 64 KB/s, eight transfers with frames of
64 KiB run at once, and three with frames of 320 KiB. A further transfer waits
before it opens its stream, until it is its turn or the transport closes. The
turns go in the order the transfers came, and none with small frames passes one
with large ones, so each gets its turn.

A frame that takes longer than 15 s with no other transfer running is never
started. The send ends with `SnapshotSendRateTooLowError`, which names the rate
it needs, one fifteenth of the frame for each second. The host logs it, and
`IncMessagesDropped` counts it with the reason `snapshot_send_rate`. At the least
rate that is a frame of more than 960 KiB, for a path and membership of more than
480 KiB or for a snapshot that needs frames of that length to stay within the
number of chunks.

Before its header and before each chunk the transfer waits until the rate has
passed that frame. The
transfers take the rate in quarters of a usual frame, one behind the other, so
they share it evenly, and when one ends the others get its part. The wait holds
no lock, and the write deadline of a chunk starts after it. Snapshots have
streams of their own, so heartbeats, votes and log entries never wait for the
budget.

Source: `pkg/internal/transport/snapshot_send_rate.go`

**Memory budget safety:** `transferMemory` records every charge of a transfer, and
`receiveChunks` defers its `release`, the only one, which restores the budget on
all exit paths, including early returns on error. Without this, early returns after processing N>0 chunks would
permanently leak the budget for those chunks, eventually starving other
snapshot receives.

**Error logging:** `HandleSnapshot` errors are logged via `slog.Warn` with
structured context (shard, replica, chunk count, error) instead of being
silently discarded. This enables operational visibility into snapshot failures.

**Timer hygiene:** Rate-limiting uses `time.NewTimer` with explicit `Stop()`
instead of `time.After`, preventing timer leaks when the receive loop aborts
early (e.g., on error or connection close).

## Frame format

Source: `pkg/internal/transport/frame.go`

Every message and snapshot chunk is wrapped in an 8-byte binary frame header:

```
+-------+-------+---------+-------+---------------------------+
| Magic | Magic | Version | Flags |         Length            |
| 0x51  | 0x43  |  0x01   | 1byte |     4 bytes (BE)          |
+-------+-------+---------+-------+---------------------------+
|                     Payload (Length bytes)                  |
+-------------------------------------------------------------+
```

| Field   | Offset | Size   | Value                             |
|---------|--------|--------|-----------------------------------|
| Magic   | 0      | 2      | `0x51 0x43` ("QC" for QuicRaft)   |
| Version | 2      | 1      | `0x01` (`transport.WireVersion`)  |
| Flags   | 3      | 1      | Bitfield (see below)              |
| Length  | 4      | 4      | uint32 big-endian, max 16 MB      |

Maximum frame payload: `MaxFrameSize = 16 * 1024 * 1024` (16 MB).

**Version validation:** `ValidateFrameHeaderWindow` accepts the closed set
`{transport.WireVersion, transport.PreviousWireVersion}`, both `0x01` today.
Any other value, 0x00 and 0xFF alike, returns a `*FrameVersionError` naming the
version found and the two accepted; it matches `ErrUnsupportedVersion` under
`errors.Is`. Rejecting 0x00 keeps an uninitialized buffer from being read as a
valid frame. The gate is a set and not a range, so it does not widen when the
constant moves.

A release that changes the frame layout moves `transport.WireVersion` and sets
`PreviousWireVersion` to the value it replaced. Two builds from different
unreleased commits can still disagree on layout while both stamp `0x01`. See
[format versioning](../compatibility/architecture.md#format-versioning).

**Decompression limit:** Payloads are decompressed only if the decompressed
size is within `MaxDecompressedSize`, which is PINNED to `MaxFrameSize` (16 MB)
and rejected by `Validate` at any other value. It prevents decompression bombs
without being a per-node tunable: the send path admits frames against the
`MaxFrameSize` constant, so a receiver configured lower would refuse frames
every peer considers valid, and because a frame rejection deliberately keeps
the connection (see [Failed write handling](#stream-pool-and-heartbeat-streams)),
that replica would silently stop
replicating. Nothing is bought by lowering it either, since a peer wanting this
node to buffer 16 MB can simply send an uncompressed 16 MB frame.

### Frame flags

```go
// frame.go
type FrameFlags byte

const (
    FlagNone       FrameFlags = 0x00  // regular message batch, uncompressed
    FlagCompressed FrameFlags = 0x01  // Snappy-compressed payload
)

// flags.go
const (
    FlagSnapshot  FrameFlags = 0x02  // opens a snapshot stream
    FlagPeerProof FrameFlags = 0x04  // a peer-proof frame (peerproof.go)
)
```

`FlagCompressed` is set when the payload was compressed with Snappy; the
receiver decompresses before unmarshaling.

`FlagSnapshot` marks **only the first frame** of a snapshot stream, the one
carrying the `SnapshotHeader`. It is what routes the stream to
`handleSnapshotStream`. Every subsequent chunk frame on that stream is written
with `FlagNone`: both `SendSnapshot` and `SendSnapshotStreaming` write it through
`writeSnapshotChunkFrame`.

`FlagPeerProof` marks a peer-proof frame of the peer-verification exchange (SPEC
row `peer-verification-hook`, plans `docs/plans/1712.md` and
`docs/plans/1944.md`), sent on a connection's first stream before anything else
when the host supplies a hook: one frame from each end in the first version, two
in the second. It is set alone. Only `readPeerFrame` accepts it, the reader of
both versions; `ValidateFrameHeaderWindow` keeps
refusing it with `ErrUnknownFrameFlags`, so a proof frame never reaches the
message or snapshot handlers, and a node without a hook refuses a peer that
sends one.

The peer-proof frame is the 8-byte header (magic, a frame version the window
accepts, `FlagPeerProof`, big-endian length) and a payload of one proof-version
byte followed by one message the transport never reads:

| Version byte | Message | Largest size in bytes |
|---|---|---|
| `PeerProofVersion` (`0x01`) | a proof | `MaxPeerProofSize` (65,535) |
| `PeerAuthenticatorVersion` (`0x02`) | a request | `MaxPeerRequestSize` (65,535) |
| `PeerAuthenticatorVersion` (`0x02`) | an authenticator | `MaxPeerAuthenticatorSize` (262,144) |

The reader checks the length before it reads the payload, refuses a version
other than the one its exchange runs (`errPeerProofVersion`), a longer message
(`errPeerProofTooLarge`) and a frame with no message or any other flags
(`errPeerProofMissing`). The writer refuses an empty or oversized message and
writes nothing, and stamps the
window's previous frame version (`FramePrevious`), the one a build a version
behind reads too, so the exchange passes between two adjacent builds during a
wire version change.

In the first version each end proves over, and checks with, a 32-byte TLS 1.3 exporter value
(RFC 8446 section 7.5) read with an empty context and one of two fixed,
private-use labels (RFC 5705 section 4):

| Label | Proved over by | Checked with by |
|---|---|---|
| `EXPERIMENTAL quicraft peer proof v1 dialer` (`PeerProofDialerLabel`) | the dialer | the acceptor |
| `EXPERIMENTAL quicraft peer proof v1 acceptor` (`PeerProofAcceptorLabel`) | the acceptor | the dialer |

Both ends of one connection read the same two values, and another connection
reads others, because an exporter value depends on the whole handshake
(`TestPeerProof_ExporterValuesAgreeOnBothEnds`). A proof sent back to its maker
is checked against the other value; a proof from another connection is checked
against another handshake's value. The frame is no part of `MessageBatch` or
`SnapshotChunk`, so it never moves `WireVersion`: a change to the frame or to a
label is a new version byte. `TestGolden_PeerProofFrame`,
`TestGolden_PeerAuthenticatorFrame` and `TestPeerProof_LabelsPinned` pin them.

### Payload layouts

The frame payload is a `proto.MessageBatch` (or, on a snapshot stream, a
`SnapshotHeader` followed by `proto.SnapshotChunk` frames). Their byte layouts,
bounds and version gates are specified once, in
[`../wire-protocol/engineering.md`](../wire-protocol/engineering.md). The facts
this layer depends on:

- `MessageBatch.BinVer` must be in this host's wire window,
  `{proto.WireVersion, proto.PreviousWireVersion}`, and `DeploymentID` must
  equal this host's; a mismatch drops the whole batch.
- `SourceAddress` and `SourceEpoch` are in-band and unauthenticated by mTLS;
  see [Per-node SANs](#per-node-sans-are-a-hard-deployment-precondition).
- A decoded `Entry.Cmd` aliases the receive buffer until the transport detaches
  it ([Entry.Cmd buffer safety](#entrycmd-buffer-safety)).
- `proto` integers are little-endian; the transport's own frame header and
  `SnapshotHeader` are big-endian.

## TLS configuration

Source: `pkg/internal/transport/tls.go`, `pkg/config/transportconfig.go`

mTLS is **mandatory** for all transport connections. There is no insecure
fallback mode. Certificate material is provided via `config.TransportConfig`:

```go
// Public API (pkg/config/transportconfig.go)
type MTLSConfig struct {
    CACert []byte  // PEM-encoded CA certificate (ALWAYS required)
    Cert   []byte  // PEM-encoded node certificate
    Key    []byte  // PEM-encoded private key

    // Certificate, when non-nil, replaces the PEM Cert/Key pair. Its
    // PrivateKey may be any crypto.Signer, including a TPM/HSM-resident
    // key that cannot be exported to PEM. CACert is still required.
    Certificate *tls.Certificate
}

type RevocationConfig struct {
    CRLPaths          []string      // Paths to CRL PEM files (hot-reload)
    OCSPResponderURL  string        // OCSP responder URL (optional)
    OCSPCacheSeconds  int           // Positive-result cache TTL (default 300)
    OCSPTimeoutSeconds int          // OCSP HTTP timeout (default 5)
    CheckInterval     time.Duration // CRL reload interval (default 60s)
    Mode              string        // "crl" | "ocsp" | "both" | "any" (default "any")
    AllowSoftFail     bool          // admit peers whose status is UNKNOWN (default false = fail closed)
    OnCertRevoked     func(serial string)
    // ... see config.RevocationConfig
}

type TransportConfig struct {
    MTLSConfig       *MTLSConfig        // Required when transport is enabled
    RevocationConfig *RevocationConfig  // Optional certificate revocation
    // ... other fields
}
```

`TransportConfig.Validate` rejects incomplete material at the config boundary
rather than letting it surface as an opaque handshake error: it requires a
CA bundle that parses, and either a `Certificate` whose `PrivateKey` is a
non-nil `crypto.Signer` or a `Cert`/`Key` pair that trial-parses as a keypair.

The `Certificate` field is what makes a TPM- or HSM-resident transport key
usable: its `PrivateKey` may be any `crypto.Signer`, so the key never has to
exist as PEM bytes. `buildMTLSTLS` parses the leaf from DER when the pre-built
certificate does not populate `Leaf`, and rejects one whose leaf cannot be parsed
at all, because the startup SAN-exclusivity precondition below cannot be evaluated
without it. This is the transport's own key, separate from the barrier root key;
see [Key Custody](../seal-barrier/architecture.md#delegated-hardware-mode-is-total-by-design) for the
at-rest side.

**TLS properties** (`buildMTLSTLS`):

- **Server config**: `ClientAuth: tls.RequireAndVerifyClientCert`, with the CA
  bundle as both `RootCAs` and `ClientCAs`.
- **Client config**: verifies the server against the same pool and presents the
  node's own certificate. `ServerName` is set per dial from the target host.
- **ALPN**: `"quicraft"`.
- **Minimum version**: TLS 1.3 (`MinVersion: tls.VersionTLS13`).
- **Curve preference**: `handshakeCurves()`, which is build-dependent:
  `[X25519MLKEM768, SecP256r1MLKEM768, X25519, P-256, P-384]` in a standard
  build (`tls_curves_nofips.go`), `[SecP256r1MLKEM768, P-256, P-384]` with
  `-tags fips` (`tls_curves_fips.go`). Each list leads with a post-quantum
  hybrid of RFC 10024 (ECDH plus FIPS 203 ML-KEM-768),
  because a recorded classical handshake over replicated data could be
  decrypted later; it costs about 0.5 ms per full handshake
  (`BenchmarkQUICHandshake`) and nothing per message. The larger ClientHello
  spans two QUIC Initial packets, which quic-go reassembles.
  X25519 is not FIPS 140-3 approved, so a FIPS build must not be able to name
  it or any hybrid built on it; the module accepts `SecP256r1MLKEM768` under
  `GODEBUG=fips140=only` (`TestFIPSOnlyNegotiatesHybrid`), and both builds
  offer it and P-256, so the two builds still share a hybrid and a classical
  group and a cluster can be converted one node at a time. Do not trim either
  list to one entry: `TestHandshakeCurves_InteroperateAcrossBuilds` and
  `TestHandshakeCurves_QUIC` fail, and an X25519-only list fails every
  intra-cluster handshake under `GODEBUG=fips140=on`. No cipher suites are configured explicitly; TLS 1.3
  suite selection is left to `crypto/tls`. FIPS-mode *cipher* selection is a
  sealing-layer concern; see [Encryption](../seal-barrier/architecture.md).
- **No session resumption**: the client config has no `ClientSessionCache` and
  the server config sets `SessionTicketsDisabled`, so no ticket is issued or
  offered and every handshake is a full one. The listener clones the server
  config and `GetConfigForClient` returns it, so every path that serves a
  handshake, before and after `ReloadMTLS`, has tickets disabled
  (`TestMTLSConfig_NoTicketsNoCache`). A session can therefore never carry a
  chain the current pool did not verify: every handshake verifies the chain
  against the current pool and runs `VerifyConnection`. When `RevocationConfig`
  is set, that callback refuses a leaf that the checker's current
  verdict calls revoked. That verdict can lag the CA: a cached OCSP `good` is
  used for up to `OCSPCacheSeconds` (five minutes by default), less if the
  response's `NextUpdate` comes first, and a new CRL file counts from the next
  `CheckInterval` reload. Without `RevocationConfig` no leaf is
  revocation-checked. The cost is the
  certificate flight, one chain verification and one handshake signature per
  side per reconnect; connections are pooled and long-lived, so it is paid on
  reconnects only (a leaf key in hardware pays one hardware signature per
  reconnect per direction). Mixed builds: a dialer that still keeps a cache is
  offered no ticket, and a member that dials an acceptor that still issues
  tickets keeps none, so both get a full handshake
  (`TestNoResumption_CacheKeepingClientGetsFullHandshake`,
  `TestNoResumption_ProductionClientIgnoresTickets`,
  `TestReloadMTLS_NoResumptionBeforeOrAfterReload`,
  `TestCloseMember_ReconnectIsFullHandshake`). With no resumed session there is
  no early data either (`TestEarlyData_ReconnectingNodeSendsNone`).
- **Live reload**: the server config, client config and own leaf form one
  `tlsPair` in an `atomic.Pointer`. The listener is created once with
  `GetConfigForClient` returning the current pair's server config. Each dial
  clones the current client config. `ReloadMTLS` validates and builds a whole
  new pair, checks that the key is unchanged and that the leaf is exclusive,
  swaps the revocation issuer set, and stores the pair. A connection keeps its
  session until it reconnects. See the [CA rollover runbook](ca-rollover.md).
- **Issuers of established sessions**: `Checker.SetIssuers` moves an issuer
  the new bundle drops into a retained set instead of forgetting it. The
  handshake path calls `IsRevokedUnder`, which resolves against the bundle of
  the `tls.Config` that verified the chain, so a retained issuer never admits a
  new handshake. The sweep in
  `revokeCheckConnections` calls `IsRevokedEstablished`, which falls back to
  the retained set, so an old-CA session keeps its issuer-scoped CRL entries
  and its OCSP lookups instead of being closed for want of an issuer. CRL
  signatures verify against both sets. After each sweep
  `PruneRetainedIssuers` keeps only the retained issuers that a surviving leaf
  needs or that signed a loaded CRL (`TestReloadMTLS_CADropKeepsSessionUnderEnforcedOCSP`,
  `TestReloadMTLS_CADropStillRevokesUnderIssuerScopedCRL`).
- **Reload against admission**: `Host.ReloadMTLS` and peer admission
  (`StartShard`, a membership add) share `Host.peerAdmitMu`. Admission checks
  SAN exclusivity under it and records the addresses in an admitting set
  until they are in the registry; reload checks the registry plus that set
  and publishes the pair under the same lock. A conflicting reload and
  admission cannot both succeed
  (`TestHostReloadMTLS_SerializedWithPeerAdmission`). The lock is taken on
  admission and reload only, never per message.

**CA bundle parsing.** `parseCACertificates` parses *every* CERTIFICATE block in
the bundle and keeps those able to issue. TLS verification consumes the whole
bundle via `AppendCertsFromPEM`, so revocation must be able to select the same
issuer the peer's leaf was actually signed by, and in a root plus
issuing-intermediate PKI that is never the first block. With `RevocationConfig`
set, a bundle with no usable issuer is a fatal startup error
(`CACertificateParseError`); without it, startup requires only that the bundle
holds a parsable certificate. The error is fatal because OCSP requests would
otherwise name the wrong CA, which is a permanent silent no-op under soft-fail
and a total handshake outage when revocation is enforced.

**Certificates that contradict `noRevAvail`.** A certificate with the
`noRevAvail` extension says that no revocation information exists for it. RFC
9608 §3 makes it invalid when it also has the CA flag, a CRL distribution point,
a freshest-CRL extension or an OCSP location. crypto/x509 does not check that, so
`VerifyConnection` does, on the server and the client `tls.Config`, with and
without `RevocationConfig`. The refusal is a `NoRevAvailContradictionError`; the
peer sees the TLS alert `bad_certificate`.

- **What is judged:** every certificate of every verified chain except the trust
  anchor, which is the last one of a chain. Path validation does not judge an
  anchor (RFC 5280 §6.1): the operator put it in `CACert` and vouches for it. The
  peer's own certificate is judged always, also when it is itself in `CACert`. An
  intermediate with `noRevAvail` is refused for its CA flag.
- **One bad chain is enough.** When a peer has several verified chains, a single
  one with such a certificate refuses it. The `PeerVerifier` hooks get the first
  chain, and must not get one with an invalid certificate. So a CA certificate
  with `noRevAvail` passes as an anchor, but not when the peer also presents it
  as an intermediate under another anchor.
- **Presence counts.** The rule looks for the extension or the OCSP access
  method, not for a usable location, and it does not use the `x509.Certificate`
  fields that list only URIs. An authority information access extension that
  does not have the form of RFC 5280 §4.2.2.1 is refused too, because it can hide
  an OCSP location. It must list at least one entry, and each entry must be one
  object identifier and one `GeneralName`, with nothing after them. The contents
  of the name must have the form its tag names (RFC 5280 §4.2.1.6): for example,
  a URI is an IA5String and an IP address has 4 or 16 bytes. Of an `x400Address`
  only the encoding of its elements is checked. The syntax of a DNS name, a URI
  or an email address is not checked, and an empty one is accepted. crypto/x509
  accepts some certificates that break this rule.
- **It comes before the revocation check.** A certificate it refuses is not
  looked up, so `OnCertRevoked` does not fire for it. `noRevAvail` alone changes
  nothing: the configured revocation check runs as for any other leaf.
- A node does not judge its own certificate at start or in `ReloadMTLS`. Its
  peers refuse it.

Tests: `TestNoRevAvailContradiction_RefusedInHandshake`,
`TestNoRevAvailContradiction_AccessInformationEntries`,
`TestNoRevAvailContradiction_ProductionListener`,
`TestNoRevAvailContradiction_ProductionDial`.

**Certificate revocation.** When `RevocationConfig` is set, the
`VerifyConnection` callback of both the server and client `tls.Config` also
checks the leaf for revocation.
`VerifyConnection` runs on every handshake, and every handshake is a full one
(no session is resumed between members), so every connection, a reconnect
included, is revocation-checked.

- **Empty peer-certificate sets fail closed.** `ErrNoPeerCertificate` is
  returned rather than nil. Mandatory mTLS makes this unreachable today, but
  returning nil would encode "no cert ⇒ accept", a latent fail-open if the TLS
  config ever changed.
- **Leaf-only checking:** Only the leaf certificate (`PeerCertificates[0]`) is
  revocation-checked, not the entire presented chain. The leaf is the end-entity
  certificate that authenticates the peer and the one that gets revoked when a
  node is decommissioned or compromised. The CA trust pool has already validated
  the chain before `VerifyConnection` runs, and checking intermediates/root on
  every handshake added per-handshake OCSP latency for certificates governed by
  the CA's own lifecycle rather than per-node revocation.
- **OCSP negative cache:** When an OCSP query fails (responder down, timeout,
  network error) the failure is cached for `ocspUnavailableTTL` (10 s). During
  that short window, reconnect handshakes short-circuit instead of re-querying a
  dead responder and adding the full OCSP timeout to every handshake. The
  negative cache only suppresses re-queries; it never upgrades an unavailable
  result to "good" or "revoked". Its TTL is far shorter than the positive-result
  cache (`OCSPCacheSeconds`, default 300 s) so the responder is retried promptly
  once it recovers.
- **Fail closed by default:** an unknown revocation status (OCSP responder
  unreachable, CRL stale or unreadable, no revocation source configured)
  **rejects** the connection. The knob is `RevocationConfig.AllowSoftFail`, and
  its zero value (`false`) is the fail-closed posture, so a `RevocationConfig`
  you never touch enforces revocation. Set `AllowSoftFail: true` only when the
  availability tradeoff is understood: it admits peers whose status cannot be
  determined, which lets an attacker keep using a revoked certificate simply by
  making the responder look unreachable. A definitive "revoked" verdict rejects
  either way.

  The internal `revocation.Config` carries a field of the same name and the
  same sense, so the host copies `AllowSoftFail` across rather than negating
  it. Fail-closed is therefore intrinsic to the checker: a zero-valued
  `revocation.Config` enforces no matter which code built it, and soft-fail
  has to be asked for.
- **Mode must name a source it can consult.** `Validate` rejects an unrecognised
  `Mode` (a typo like `"CRL"` or `"strict"` would otherwise silently select the
  default), requires `CRLPaths` for `"crl"`/`"both"` and `OCSPResponderURL` for
  `"ocsp"`/`"both"`, and rejects the default `"any"` mode with neither source
  configured while `AllowSoftFail` is false. That last combination admits every
  revoked certificate for the process lifetime with no error, no log and no
  metric, the exact failure revocation exists to prevent. At runtime the
  checker repeats the check for whichever mode it was given: under enforcement,
  a mode with no usable source returns an error rather than "not revoked", so a
  checker built without `Validate` cannot become a silent no-op.
- **Revocation is re-checked after admission.** `VerifyConnection` fires only at
  handshake, so `revokeCheckConnections` re-runs the verdict against every live
  inbound and outbound leaf on the 30 s cleanup tick and closes any that is no
  longer admissible with `QUICErrRevoked`. A checker *error* is treated the same
  as revoked, matching the handshake posture. Post-revocation survival is
  therefore bounded by one tick after the checker's verdict changes (which can
  lag the CA, as above) rather than by the process lifetime.
  The verdict is logged locally and deliberately kept out of the
  CONNECTION_CLOSE reason phrase, which travels to the peer verbatim.

All nodes in a cluster must share the same CA certificate for mutual
verification.

### Per-node SANs are a hard deployment precondition

Each node **must** have its own leaf certificate whose SANs name **only that
node's advertised Raft host**. This is not a hardening recommendation; it is a
correctness precondition for the two address-based controls below, and
`StartShard` **fails closed** when it is violated.

`MessageBatch.SourceAddress` and `MessageBatch.SourceEpoch` travel **in band**.
mTLS authenticates the *connection*, not those fields, so the transport binds
them to the sender's verified certificate via `inboundAuthorizedFor`
(`certs[0].VerifyHostname(host) == nil`). Two controls reduce to that answer:

1. clearing a spoofed `SourceAddress` before it reaches the handler
   (`recv.go`, which otherwise poisons the `(shardID, replicaID) -> address`
   registry),
2. deciding who may mutate `peerEpoch` and **evict a live outbound**
   (`observePeerEpoch` / `evictStaleOutboundOnRecv`).

The host's address learning (`learnFromSource` in `pkg/messagehandler.go`)
consumes the first: it records a sender's address only when the certificate
covers it.

`VerifyHostname` tests SAN **presence**, not SAN **exclusivity**. Issue the
cluster one wildcard certificate (`*.raft.svc.cluster.local`), or one
certificate carrying every node's SAN, and both answer "authorized" for
**every** peer address. A single compromised replica can then claim any peer's
address with a fresh `SourceEpoch` per batch and drive every node to evict its
healthy outbound to a **third-party** victim: an attacker-controlled,
cluster-wide replication stall, i.e. exactly the cascade the epoch mechanism
exists to prevent.

`Host.StartShard` therefore calls
`QUICTransport.VerifyPeerAddressExclusivity(RaftAddress, memberAddresses)` and
returns `transport.ErrSharedPeerCertificate` (a `*SharedPeerCertificateError`
naming the offending hosts, re-exported as `quicraft.ErrSharedPeerCertificate`
and `quicraft.SharedPeerCertificateError`) when this node's own leaf also covers another
member's host. It fails closed rather than warning because the weakness is
invisible from a running cluster, the operator has no signal to act on, and the
only remediation, re-issued certificates, has to happen before the cluster
carries data.

`StartShard`'s check is a **misconfiguration detector**, not an attack control:
it inspects the LOCAL node's own certificate against addresses an operator
handed the local API, so a malicious joiner never runs it. The enforcing
counterpart is on the receive path.

**Inbound peers with a promiscuous certificate are refused at accept.**
`refuseInboundPromiscuousCert` runs on every accepted connection, since
`Accept` yields every inbound connection,
and closes it with `QUICErrPromiscuousCert` (`0x5`) when the peer's verified
leaf **also covers this node's own host**. A certificate that covers this member
covers every member, so its holder can satisfy the address binding for any
replica of any shard. This node cannot enumerate the other members here (the
transport has no shard membership) and does not need to: it is itself a member,
so "covers me" is a sound proxy for "covers everyone", checkable against nothing
but its own configured address.

It runs **once per connection**, deliberately. The per-message alternative,
probing each member address through the `PeerAuth` callback, thrashes the
4-slot per-connection decision cache and trips its 16-distinct-miss fail-closed
cap (`inboundAuthorizedForCached`), which would permanently kill every
connection on any shard with five or more members. A certificate is fixed for
the life of a connection, so once is also sufficient.

**Known limitation: co-located replicas.** A certificate is matched on its
HOST only; the port is not part of the decision. Replicas separated only by port
(`127.0.0.1:5000`, `127.0.0.1:5001`) are therefore indistinguishable to both
controls, and no certificate policy can separate them. Both the startup
check and the receive-side refusal skip peers sharing this node's own host (the
same host under any spelling, or any loopback address: `isCoLocatedCertHost`),
since flagging them would fail every single-machine deployment while offering
nothing actionable. **Deployments that need these controls must give each
replica its own host.** Sender authorization is unaffected: it is by node
identity, so two hosts on one machine with separate keypairs stay distinct.

**What governs `msg.From`.** The address-based binding above governs only
`SourceAddress` learning and epoch-driven eviction. The replica ID Raft counts
toward quorum is never authorized by address: every member carries a committed
node identity, and every inbound message is bound to it. The identity is
`sha256(leaf.RawSubjectPublicKeyInfo)` (`NodeIdentityFromCertificate`, rendered
`spki:<hex>`). It is derived from the peer's public key rather than matched
against its SANs, so a wildcard certificate proves nothing about it, and it is
unchanged by certificate renewal on the same keypair. It reaches membership only
through consensus or the operator anchor (`Config.MemberIdentities`), never
captured from a connection. See
[Compatibility](../compatibility/architecture.md#node-identities-are-mandatory).

The internal transport builds separate server and client `tls.Config`
instances from the provided PEM material. The `ServerName` field on the client
is dynamically set to the target host during dial (extracted via
`net.SplitHostPort`), enabling mTLS with non-localhost targets.

### Peer-restart eviction budget

An authorized restart hint is bounded as well as authenticated. Each peer
address may drive at most `evictionBudget` (4) epoch-driven evictions per
`evictionWindow` (30 s); past that the hint is ignored and recovery degrades to
the QUIC `MaxIdleTimeout` path. A genuine restart costs exactly one eviction,
so the budget is invisible in normal operation, but without it an
authenticated peer could stamp a fresh `SourceEpoch` on every batch and, past
the 4-slot `supersededEpochRing` hysteresis, force a full QUIC handshake plus
stream-pool teardown **per batch**.

## Node registry

Source: `pkg/internal/registry/registry.go`

The registry maps `(shardID, replicaID)` pairs to network addresses. It is
a concrete type (no interface) for hot-path efficiency.

```go
type Registry struct {
    addresses sync.Map     // NodeInfo -> string
    count     atomic.Int64
}

type NodeInfo struct {
    ShardID   uint64
    ReplicaID uint64
}
```

`Resolve` runs on every message the transport sends, so the backing store is a
`sync.Map` rather than a mutex-guarded map: a lookup is an atomic pointer read
from the read-only map with no lock acquisition. Mutations take the slower
`Store`/`Delete` path, which is fine because they happen only on membership
change.

| Method                | Description                                            |
|-----------------------|--------------------------------------------------------|
| `Resolve`             | Look up an address; returns `*NodeNotFoundError` on miss |
| `Register`            | Add or overwrite an address                            |
| `RegisterIfAbsent`    | `LoadOrStore`: establish a mapping only if none exists  |
| `Remove`              | Delete an entry (no-op if absent)                       |
| `CompareAndRemove`    | `CompareAndDelete`: roll back a speculative pre-register |
| `CompareAndRegister`  | `CompareAndSwap`: restore a prior mapping on rollback   |
| `AddressInUse`        | Whether *any* shard still resolves a replica to an address |
| `ReplicasAt`          | Every `(shardID, replicaID)` currently routed to an address |
| `Addresses`           | Every distinct registered address; a certificate reload checks SAN exclusivity against each |
| `Count`               | Number of registered nodes                              |

The compare-and-swap variants are not conveniences. A sender the committed
configuration does not name may **establish** a mapping but must never
**replace** one, and doing that as a separate Resolve-then-Register is not
atomic: two concurrent receives for the same `(shard, replica)` both see no
entry, both register, and the loser's address silently replaces the winner's:
exactly the hijack the check exists to deny. `RegisterIfAbsent` closes that
window, leaving `Register` and `CompareAndRegister` as the only paths that can
replace an established mapping.

`AddressInUse` exists because one QUIC connection is keyed by **address** and
multiplexed across every shard talking to that host. Before a caller tears a
connection down for one shard's committed removal, it has to establish that no
other shard still resolves a replica to the same address.

The registry is populated by `Host.StartShard()` when members are registered,
kept current as membership changes apply and as the message handler learns a
certificate-covered sender address (`learnFromSource`), and cleaned by
`Host.StopShard()` when a shard is unloaded.

### Address resolution flow

```
Step Worker produces Message{ShardID: 100, To: 3}
    |
    v
QUICTransport.Send()
    |-- reg.Resolve(msg.ShardID=100, msg.To=3) -> "10.0.0.3:4001"
    |-- enqueueToTarget("10.0.0.3:4001", msg)  // non-blocking
    v
per-target sendQueue -> sendQueueWorker drains/batches -> sendBatch
```

A `Resolve` miss is not an error condition: it recurs for every message aimed at
a removed or not-yet-registered replica during membership churn, so the message
is dropped at Debug level and counted as `unresolved_target`.

## Transport configuration summary

`TransportConfig` fields (with defaults):

| Field                           | Type          | Default        | Description                          |
|---------------------------------|---------------|----------------|--------------------------------------|
| `MTLSConfig`                    | pointer       | required       | mTLS certificate material; required unless `TransportDisabled` |
| `RevocationConfig`              | pointer       | nil            | Optional CRL/OCSP revocation         |
| `StreamPoolSize`                | int           | 16             | Streams per connection; index 0 is the heartbeat stream |
| `MaxStreamPoolSize`             | int           | 256            | Validation ceiling for `StreamPoolSize` (the pool does not auto-scale) |
| `MaxStreamsPerConnection`       | int           | 256            | Concurrent inbound data-stream goroutines per connection |
| `StreamReadIdleTimeout`         | time.Duration | 30 s           | Idle re-check interval at a clean frame boundary; not a stream lifetime |
| `MaxSnapshotReceiveRate`        | int64         | 256 MB/s       | Inbound bandwidth of each snapshot transfer, not of the host; non-zero values below 64 KB/s are rejected |
| `MaxSnapshotSendRate`           | int64         | 0 (no limit)   | Outbound snapshot bandwidth of the whole host, shared evenly by at most 8 transfers at once; non-zero values below 64 KB/s are rejected |
| `MaxConcurrentSnapshotReceives` | int           | 4              | Parallel inbound snapshot transfers  |
| `MaxSnapshotReceiveMemory`      | int64         | 1 GB           | Total in-flight snapshot chunk budget |
| `MaxMessageReceiveMemory`       | int64         | 512 MB (derived) | Aggregate in-flight message-frame heap budget (each frame charged at 8x its wire length plus decompression delta); zero derives `MessageReceiveBudgetFrames` x 128 MB; below 128 MB is rejected; also derives the QUIC per-connection receive window |
| `MessageReceiveBudgetFrames`    | int           | 4              | Maximum-size frames the derived `MaxMessageReceiveMemory` default admits; ignored when the budget is set |
| `MaxDecompressedSize`           | uint32        | 16 MB (pinned) | Decompression size limit; must equal `MaxFrameSize` |
| `MaxConnectionsPerIP`           | int           | 16             | Concurrent inbound connections per source IP |
| `MaxIncomingConnections`        | int           | 256            | Total inbound connection limit       |
| `SendBatchMaxSize`              | int           | 64 KB          | Initial capacity of pooled send buffers; it does not cap a batch |
| `UDPRecvBufSize`                | int           | 7 MB           | `SO_RCVBUF`; 0 takes the default, a negative value skips the `setsockopt`, but `quic-go` still tries to raise a smaller buffer to 7 MiB |
| `UDPSendBufSize`                | int           | 7 MB           | `SO_SNDBUF`; 0 takes the default, a negative value skips the `setsockopt`, but `quic-go` still tries to raise a smaller buffer to 7 MiB |
| `DisableCompression`            | bool          | false          | Disable Snappy compression           |
| `AdmissionCheck`                | interface     | nil            | Asked for every new inbound connection before its TLS handshake; an error refuses it |
| `TransportDisabled`             | bool          | false          | Skip mTLS validation and skip building the transport (same effect as `WithoutTransport()`) |

The internal `transport.Config` adds fields the public struct does not
expose. The host supplies `ListenAddress`, `AdvertiseAddress` (its
`RaftAddress`), `DeploymentID`, `EventListener` and `MaxSendQueueBytes` (its
`MaxSendQueueSize`) from `HostConfig`; `Wire`, `PeerVerifier`,
`PeerAuthenticator` and `Metrics` from its host options; and `ReplicaIdentity`
and `OnWireVersionRefused` from its own wiring. `DialTimeout` is left at its
5 s default, and `OnPeerRefused` is left nil. `AdvertiseAddress` takes priority over the OS-reported
socket address when stamping `MessageBatch.SourceAddress`, which is what lets a
node behind NAT or in a container advertise a reachable external address rather
than `0.0.0.0` or `[::]`.

## Transport metrics

The transport emits metrics through `quicraft.TransportMetrics`
(`pkg/metrics.go`) when one is configured; when nil, collection is skipped
entirely:

```go
type TransportMetrics interface {
    ObserveSendLatency(d time.Duration)
    IncMessagesSent(shardID, to uint64, msgType uint64)
    IncMessagesReceived(shardID, from uint64, msgType uint64)
    IncSnapshotsSent(shardID uint64, bytes int64, d time.Duration)
    IncSnapshotsReceived(shardID uint64, bytes int64, d time.Duration)
    IncSnapshotsRejected(shardID uint64, reason string)
    IncMessagesDropped(shardID, to uint64, reason string)
}
```

The two `reason` arguments come from closed sets defined by the transport and
must be treated as metric labels, never as free-form strings: deriving new
label values from them creates unbounded Prometheus child series.

| Counter | Reasons |
|---------|---------|
| `IncSnapshotsRejected` | `shutdown`, `concurrency_limit`, `memory_budget`, `liveness`, `malformed`, `io_error`, `unauthorized`, `not_accepting` |
| `IncMessagesDropped` | `unresolved_target`, `queue_full`, `stream_unavailable`, `write_failed`, `marshal_failed`, `protocol_violation`, `unsendable`, `peer_rejected`, `identity_mismatch`, `snapshot_send_rate` |

`shardID` is 0 for `IncSnapshotsRejected` when the transfer was rejected before
its sender was authorized, since until then the shard the header names is
unverified. Both `shardID` and `to` are 0 for `protocol_violation`: the whole
frame is refused, for a bad header, an undecodable batch, a foreign
`DeploymentID` or too many messages, or the peer is refused by the
peer-verification exchange, so no single target is named.

Beyond the metrics interface, `QUICTransport` keeps unconditional atomic
counters for the sampled diagnostics (`PeerFrameRejections()` and
`PeerRefusals()` are exported;
`recvBudgetDrops`, `zeroShardDrops`, `spoofedSourceClears`,
and `snapshotStreamDrops` are reported inside the sampled log
lines), plus `ConnectionCount()`, `StreamCount()` and `SendQueueCount()`.

## Test strategy

Targets: `make test-transport`, `make bench-transport`, `make ci-fuzz-seeds`,
`make ci-fuzz-mutation`, `make fuzz-transport`, `make ci-netfault`,
`make ci-fault-linearizability`.

| Layer | What it covers |
|---|---|
| **Unit** (`pkg/internal/transport/*_test.go`) | frame encode/decode, the stream pool, connection admission and per-IP limits, the mTLS config builder, node-identity derivation, the revocation checker's CRL reload and OCSP cache |
| **Fuzz** (build tag `quicraft_fuzz`) | `FuzzFrameHeaderRoundTrip`, `FuzzFrameHeaderUnmarshalCrash`, `FuzzFrameWithPayload`, `FuzzMessageFrameDecode`, `FuzzHeartbeatDetection`, `FuzzSnapshotHeaderRoundTrip`, `FuzzSnapshotHeaderUnmarshalCrash`, `FuzzSnapshotChunkRoundTrip`, `FuzzSnapshotChunkStreamCrash`, and `FuzzParseCRLs` in `revocation/`: frame, snapshot-stream, payload and CRL decoding against arbitrary bytes. The transport is the one place in the repository where the input is genuinely adversarial. `make ci-fuzz-seeds` replays the seed corpora; `make ci-fuzz-mutation` runs a bounded mutation pass per target. |
| **Integration** (`test/integration`) | real QUIC connections between real hosts, with real certificates (one leaf per host from a per-cluster CA, `test/testpki`) |
| **Fault injection** (`test/netfault`, `make ci-netfault`) | partitions, loss, delay, duplication and reordering between live replicas (`quicraft_netfault` build tag). `make ci-netfault` runs the `e2e` and `host` integration suites, the transport package and the fault-evidence checks; `make ci-fault-linearizability` runs the live-fault linearizability cases and is not in the pull-request gate. It exercises what a process kill cannot: a live leader deposed by a quorum it can no longer reach. |

**Seams for fault injection**: `test/netfault` is consulted from the transport's
send path, and only in a build tagged `quicraft_netfault` (`netfault_on.go`); in
a normal build the check is a false constant and folds away. Faults are applied
on the sending side, so both nodes stay alive and keep their term and role; the
receive path only reports deliveries back to the injector.
There is deliberately no injectable dialer: a fake dialer cannot reproduce
QUIC's own loss recovery and flow control, which is what most transport bugs
are about.

**Fixtures**: certificates are generated per test run rather than checked in. A
checked-in key is a real key.

**Coverage**: the repository floor is `COVER_MIN = 91`, applied to the module
total (`make coverage`) and to every package under `pkg/`
(`make coverage-packages`).

## Observability

**Metrics.** An embedder sees the transport through the `MetricsCollector`
passed with `WithMetrics`: its `TransportMetrics` methods, plus
`SecurityMetrics.IncUnauthorizedMessageDropped` and
`IncUnauthorizedSnapshotDropped`, which the host's message handler records.
`ConnectionCount()`, `StreamCount()` and `SendQueueCount()` are methods on the
internal `QUICTransport` and are not reachable from outside the module. Metric
names and the Prometheus collector are in
[`../observability/engineering.md`](../observability/engineering.md).

The signals worth alerting on:

| Signal | Why |
|---|---|
| `IncMessagesDropped` with `queue_full` | a peer that cannot keep up shows here before it shows as a Raft timeout |
| `IncMessagesDropped` with `identity_mismatch` | a destination replica's bound identity is not what the peer at its address presents |
| `IncMessagesDropped` with `snapshot_send_rate` | `MaxSnapshotSendRate` is too low for a snapshot, and the replica that needs it does not get it until the rate is raised |
| `IncSnapshotsRejected` with `concurrency_limit` or `memory_budget` | snapshot transfers are being shed |
| `IncUnauthorizedMessageDropped` with `identity_mismatch` | a forged `From`, or a stale identity after a key rotation; never routine |
| `IncUnauthorizedMessageDropped` with `missing_identity` | committed membership names the sender but records no node identity for it, so nothing can authorize it; every message from that member is dropped |
| `OnConnectionFailed` events | dial failures, including TLS handshake refusals and revoked peers, and established connections the 30 s sweep found closed |

**Logging** (`log/slog`). The events worth alerting on:

| Level | Message | Why |
|---|---|---|
| WARN | `refusing inbound connection: peer certificate is not exclusive` | the peer's leaf also covers this node's host (`refuseInboundPromiscuousCert`) |
| WARN | `closing connection: peer certificate is no longer admissible` | a live connection failed the periodic revocation re-check |
| WARN | `inbound frame header rejected` | bad magic, oversized frame, or a foreign wire version: two binaries from different commits (sampled) |
| WARN | `per-IP connection limit reached` | `MaxConnectionsPerIP`; the global `MaxIncomingConnections` refusal closes with `QUICErrConnLimitReached` and is not logged above Debug |
| WARN | unauthorized-message drops (host message handler, sampled) | the peer's authenticated identity is not one any configuration this replica holds binds to the claimed sender |
| INFO | `peer connection failed` | an outbound dial failed: unreachable UDP path, TLS refusal (wrong CA, SAN, revoked) or a peer presenting the wrong identity (`DialIdentityError`) |
| ERROR | `transport: dropping message that cannot be framed; ...` | a producer emitted a message no peer can accept (`unsendable`) |

**No certificate private key, no session secret, and no message payload appears
in any log line.** A refused peer is identified by its SPKI identity and its
address, both of which are already public.

## Cross-references

- [Architecture Overview](../multi-group-host/architecture.md) -- system overview, data flow, configuration
- [Wire Format](../wire-protocol/engineering.md) -- MessageBatch, Message, Entry and Membership encodings
- [Raft Protocol](../raft-consensus/engineering.md) -- snapshot state machine, `SnapshotStatus` sequencing, replication
- [Engine Pipeline](../raft-consensus/engineering.md) -- step workers, ready loop, LogReader buffer ownership
- [Encryption](../seal-barrier/architecture.md) -- barrier epochs, at-rest snapshot and WAL sealing
- [Compatibility](../compatibility/architecture.md) -- format versioning, node identities
- [Session Deduplication](../client-sessions/engineering.md) -- Entry session fields and at-most-once delivery
- [Deployment](../multi-group-host/user.md) -- certificate issuance, per-node SAN requirements
