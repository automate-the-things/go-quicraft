# QUIC Transport — API

> **Status: NORMATIVE** · Scope: go-quicraft `pkg/internal/transport` and its
> configuration surface in `pkg/config` · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## Transport coverage

This feature is the repository's only network transport, so the table reads
differently from the other features':

| Transport | This feature |
|---|---|
| **QUIC** | the listener and dialer this feature implements. It carries Raft messages and snapshot chunks between replicas of one cluster. It is not a client-facing API and there is no request/response service on it. |
| **Embedded (Go call)** | the configuration surface below. The transport itself has no exported Go type: `pkg/internal/transport` is `internal/` and not importable. |
| Unix socket / REST / gRPC / MCP | n/a; this repository serves none of them |

These are not missing capabilities. A client-facing transport is the composing
layer's job; this one speaks a peer protocol between replicas.

## There is no exported transport API

The `Host` holds a concrete `*transport.QUICTransport` from an `internal/`
package. There is deliberately no `Transport` interface, no exported transport
type, and no way to substitute an implementation; see
[`architecture.md`](architecture.md).

What an embedder controls is configuration and three host options:

```go
func WithoutTransport() HostOption
func WithPeerVerifier(v PeerVerifier) HostOption
func WithPeerAuthenticator(a PeerAuthenticator) HostOption
```

`WithoutTransport` disables the transport entirely: the QUIC transport is not
constructed, and mTLS validation is skipped because there is nothing to
validate. This is "no transport", not "QUIC without TLS". Use it for
single-node embedded deployments and tests. `WithPeerVerifier` and
`WithPeerAuthenticator` each install a check of every peer that runs after the
mTLS handshake; a host takes one of them.

## Configuration surface

Import: `github.com/jeremyhahn/go-quicraft/pkg/config`. The transport is
configured through `HostConfig.TransportConfig`, a `TransportConfig` value.
Zero-valued fields take the defaults below (`SetDefaults`).

### `TransportConfig`

| Field | Type | Default | Meaning |
|---|---|---|---|
| `MTLSConfig` | `*MTLSConfig` | none | Required whenever the transport is enabled; `ErrMTLSConfigRequired` otherwise. |
| `RevocationConfig` | `*RevocationConfig` | nil | CRL / OCSP checking; nil disables revocation checking |
| `StreamPoolSize` | `int` | 16 (`DefaultStreamPoolSize`) | streams per connection; index 0 carries heartbeats, the rest carry data keyed by shard |
| `MaxStreamPoolSize` | `int` | 256 | the ceiling `Validate` checks `StreamPoolSize` against; the pool does not grow at runtime |
| `MaxStreamsPerConnection` | `int` | 256 | concurrent inbound data streams (and goroutines) per connection |
| `MaxIncomingConnections` | `int` | 256 | total inbound connections |
| `MaxConnectionsPerIP` | `int` | 16 | inbound connections from one source IP |
| `StreamReadIdleTimeout` | `time.Duration` | 30s | how long a read waits at a clean frame boundary before re-checking the connection; not a stream lifetime |
| `MaxMessageReceiveMemory` | `int64` | 512 MB (derived) | aggregate heap budget for inbound message frames. Each frame reserves its declared length, plus any decompression delta, times `proto.MaxDecodeMemoryFactor` (8) before its body is read (`proto.FrameDecodeCharge`), so a peer cannot declare a huge frame and withhold it. Zero derives the default as `MessageReceiveBudgetFrames` maximum-size frame charges (128 MB each). An explicit value wins; one below a single maximum-size frame charge is rejected with `*config.MaxMessageReceiveMemoryTooSmallError`. One peer may hold at most a quarter of it, never less than one maximum-size frame. |
| `MessageReceiveBudgetFrames` | `int` | 4 | maximum-size frames the derived `MaxMessageReceiveMemory` default admits at once; ignored when `MaxMessageReceiveMemory` is set |
| `MaxSnapshotReceiveRate` | `int64` | 256 MB/s | inbound bandwidth of each snapshot transfer, not of the host; the host-wide ceiling is this times `MaxConcurrentSnapshotReceives`. A non-zero value below 64 KB/s is rejected. The wait per chunk is at most 5 s, so with 2 MB chunks a rate below about 410 KB/s is exceeded. |
| `MaxSnapshotSendRate` | `int64` | 0 (no limit) | what this host sends in snapshots, in bytes per second, over all its transfers together. They share it evenly. As many run at once as leave each chunk frame 15 seconds on its way: `MaxConcurrentSnapshotSends` (8) at the most, fewer when a large membership makes the frames larger, 1 at the least; a further one waits for its turn before it opens its stream. A frame is what the rate passes in one second, between 64 KiB and 2 MiB, never less than twice the file path and membership it repeats, and large enough that a receiver admits the number of chunks; with no rate, the data of a chunk is 2 MiB. A snapshot whose frames the rate cannot pass in 15 seconds each (at the least rate, more than 960 KiB) is not sent: `SnapshotSendRateTooLowError` names the rate it needs. Heartbeats, votes and log entries are neither counted nor delayed. A non-zero value below 64 KB/s (`MinMaxSnapshotReceiveRate`) is rejected. |
| `MaxConcurrentSnapshotReceives` | `int` | 4 | concurrent inbound snapshot transfers |
| `MaxSnapshotReceiveMemory` | `int64` | 1 GB | in-flight snapshot chunk memory; a transfer is held in memory, and one peer gets ceil(n/2) of the n = `MaxConcurrentSnapshotReceives` slots and the same share (512 MiB at the defaults), so a larger snapshot is refused on every attempt. It counts the data, and once the encoded length of the membership and of each file's path and record. On top of it a host uses up to one sixty-fourth of it for the records of the chunks, and a fixed 4.64 MiB for each of the n slots: 1059 MiB in all at the defaults. Once the sixty-fourth is full, records count against the budget. Set it to more than about twice your largest snapshot; a value above 0 but below one chunk (`proto.MaxSnapshotChunkDataLen` plus 64 KiB) is refused |
| `MaxDecompressedSize` | `uint32` | 16 MB | Snappy decompression ceiling; must equal the transport's frame size, any other value is rejected |
| `SendBatchMaxSize` | `int` | 64 KB | initial capacity of pooled send buffers; it does not cap a batch |
| `UDPRecvBufSize` / `UDPSendBufSize` | `int` | 7 MB each | socket buffers. Zero takes the default. A negative value skips go-quicraft's own `setsockopt`, but `quic-go` still tries to raise a smaller buffer to 7 MiB, so these settings are useful only to ask for more. |
| `DisableCompression` | `bool` | false | turn off Snappy for message frames (benchmarking) |
| `AdmissionCheck` | `AdmissionCheck` | nil | asked for every new inbound connection before its TLS handshake; an error refuses it. See [Admission check](#admission-check) |
| `TransportDisabled` | `bool` | false | set by `WithoutTransport()`; skips mTLS validation and does not build the transport |

### `MTLSConfig`

| Field | Type | Meaning |
|---|---|---|
| `CACert` | `[]byte` | PEM CA bundle, used as both `RootCAs` and `ClientCAs`; always required |
| `Cert` | `[]byte` | PEM leaf certificate |
| `Key` | `[]byte` | PEM private key |
| `Certificate` | `*tls.Certificate` | a pre-built certificate in place of `Cert`/`Key`; its `PrivateKey` may be any `crypto.Signer`, such as a TPM- or HSM-resident key |

Everything else about the TLS configuration is fixed and not exposed: TLS 1.3
minimum, `RequireAndVerifyClientCert`, `RootCAs` plus a per-dial `ServerName`,
ALPN `"quicraft"`, and a curve list that depends on the build tag
(`[X25519MLKEM768, SecP256r1MLKEM768, X25519, P-256, P-384]`, or
`[SecP256r1MLKEM768, P-256, P-384]` with `-tags fips`). See
[`architecture.md`](architecture.md#the-tls-configuration-is-fixed-not-configurable).

Certificate requirements an issuer must satisfy:

- Each node's leaf carries a SAN covering the address peers dial it at
  (`HostConfig.RaftAddress`).
- It must not cover another member's host. `StartShard` refuses to start when
  the local leaf covers another member's host, and a peer whose leaf covers
  the local node's host is refused at inbound connection setup.
- Each host has its own keypair. The node identity is
  `"spki:" + hex(sha256(leaf.RawSubjectPublicKeyInfo))`; `Host.NodeIdentity()`
  reports it, and every member admission names it.

### Reloading the material

`Host.ReloadMTLS(*config.MTLSConfig) error` replaces the certificate, key and
CA pool of a running node. It validates the material exactly as at start, and
it also refuses a leaf for a different key (`NodeIdentityChangedError`) or a
leaf covering a peer's host (`SharedPeerCertificateError`). A refused reload
returns `*MTLSReloadError` and changes nothing; see
[the Host API](../multi-group-host/api.md#live-mtls-reload). The fixed settings
above are unchanged by a reload. With revocation enabled, the checker's
issuer set is replaced in the same step; an issuer it drops is kept only to
check the established connections it admitted, until the last one closes and
no loaded CRL is signed by it.

The transport keeps the material in one atomically swapped value. The
listener's `GetConfigForClient` and each dial read it at the start of a
handshake, so every new handshake, inbound and outbound, uses the material in
force at that moment. **An established connection keeps the session it was
authenticated with until it closes and reconnects.** No TLS session is
resumed between members: servers issue no session tickets and clients keep no
session cache, so a reconnect, after a reload or not, is a full handshake
against the pool in force, at the cost of one certificate flight and one
handshake signature per side. Replacing a CA is the [CA rollover runbook](ca-rollover.md).

### `RevocationConfig`

| Field | Type | Default | Meaning |
|---|---|---|---|
| `CRLPaths` | `[]string` | none | PEM CRL files, read and verified again at every `CheckInterval`; the SHA-256 content hash only decides whether `CRL reloaded` is logged |
| `OCSPResponderURL` | `string` | none | OCSP responder |
| `OCSPCacheSeconds` | `int` | 300 | response cache TTL; the cache holds 4096 entries |
| `OCSPTimeoutSeconds` | `int` | 5 | per-query HTTP timeout |
| `CheckInterval` | `time.Duration` | 60s | interval at which every CRL file is re-read and re-verified |
| `Mode` | `string` | `"any"` | `"crl"`, `"ocsp"`, `"both"`, `"any"`; any other value is rejected |
| `AllowSoftFail` | `bool` | false | Unknown status fails closed by default. Setting this admits peers whose status cannot be determined. |
| `OnCertRevoked` | `func(serial string)` | nil | called with the lowercase hex serial when a handshake finds a revoked certificate |

`Validate` requires `CRLPaths` for `"crl"` and `"both"`, `OCSPResponderURL` for
`"ocsp"` and `"both"`, and at least one of them for `"any"` unless
`AllowSoftFail` is set. At runtime, a mode with no usable source refuses the
connection rather than reporting "not revoked", in every mode including
`"crl"`.

#### A CRL error per mode

A CRL error means a not-found lookup cannot be trusted as "not revoked":
`ErrCRLStale` (no fresh CRL is loaded) or `ErrNoCRLForIssuer` (CRL files are
configured, but none of the loaded CRLs is signed by the leaf's issuer). Each
issuer in the bundle that issues peer leaves needs its CRL loaded, as its own
file or as another PEM block in a configured file. `CRLPaths` is fixed when
the checker starts: `ReloadMTLS` does not add paths. A serial
found on a loaded CRL is revoked in every mode, whatever the errors.

A CRL is matched to its issuer by the exact DER bytes of its issuer name
against the CA's subject plus its signature, the rule Go applies between a
leaf and its CA. A CA reissued with a differently encoded subject needs a CRL
signed under the new encoding; a CRL whose issuer name matches no CA in the
bundle byte for byte fails the load with `ErrCRLSignature`.

A CRL must cover every certificate of its issuer. One whose scope is narrower
(an Issuing Distribution Point, as in a partitioned CRL, a Certificate Issuer
entry, as in an indirect CRL, or a Delta CRL Indicator) fails the load whether
or not the extension is marked critical. A critical extension the checker does
not handle, these three included, gives a `*CRLCriticalExtensionError`, which
matches `ErrCRLUnhandledCriticalExtension` and `ErrInvalidCRL` under
`errors.Is`. A non-critical one of the three gives a `*CRLScopeExtensionError`,
which matches `ErrCRLScopeExtension` and `ErrInvalidCRL`.

Each of these failures keeps the previous set and marks it stale, so the
refused CRL never counts as its issuer's coverage.

| `Mode` | CRL error under enforcement | With `AllowSoftFail` |
|---|---|---|
| `"crl"` | refused | admitted |
| `"both"` | refused | admitted unless OCSP says revoked |
| `"any"`, no responder | refused | admitted |
| `"any"`, with a responder | refused, even when OCSP answers good | admitted unless OCSP says revoked |
| `"ocsp"` | not consulted | not consulted |

A refused handshake fails; a live connection whose leaf is refused is closed
by the next 30-second check with `QUICErrRevoked`. A leaf whose issuer is not
in the bundle at all is refused with `ErrNoIssuerCertificate` instead.

The check is installed as `VerifyConnection`, and no TLS session is resumed
between members, so every handshake is checked, a reconnect included, and live
connections are re-checked every 30 seconds.

The error names in this section are internal to go-quicraft and cannot be
matched from an application. Look for their text in the log. A refused load is
the WARN `CRL reload failed`, or `initial CRL reload failed` at startup, and
does not stop the host. `ErrNoCRLForIssuer` reads `revocation: no loaded CRL is
signed by the certificate's issuer; revocation status unknown`; `ErrCRLStale`
reads `revocation: no fresh CRL loaded; revocation status unknown`.

### Admission check

`TransportConfig.AdmissionCheck` sets the host's one admission check. It
decides which addresses may start a TLS handshake with this host.

```go
type AdmissionCheck interface {
	AdmitConnection(remote net.Addr) error
}
```

The transport asks it for every new inbound connection, before any TLS work. A
nil error lets the handshake start. An error refuses the connection: the dialer
gets the QUIC error `CONNECTION_REFUSED`, and the error's text is neither sent
nor logged. A check that panics or calls `runtime.Goexit` refuses the
connection too, and the transport logs at most one such line every 10 seconds.
Connections this host dials are not asked about. Without a check, every address
gets a handshake.

- **It is a filter, not authentication.** `remote` is the source address of a
  UDP packet, which the transport does not validate first and a sender can
  forge. Every admitted connection still passes mTLS, identity binding and the
  connection limits.
- **`remote` is a `*net.UDPAddr`.** A member dials from the UDP socket it
  listens on, so without address translation in between it is that member's
  listen address.
- **It must return fast and do no I/O.** The transport makes one call at a time
  and accepts no other new connection until it returns. Packets of new
  connections wait in a bounded queue and are dropped when it is full.
  Established connections do not wait, but closing the host does.
- **It can be asked more than once for one attempt.** A refusal is not
  remembered, so each further packet that would start the connection is asked
  about again. The first call can come before `NewHost` has returned. A value
  shared by several hosts must be safe for concurrent use.
- **Use a pointer or another comparable type**, so that `TransportConfig`
  values can still be compared with `==`.

It has no effect on a host without a transport. See
[the usage guide](user.md#task-refuse-connections-before-the-handshake).

### Peer verification

The exchange has two versions, and a host runs the one its hook belongs to:

| Option | Hook | What each end sends |
|---|---|---|
| `WithPeerVerifier(v)` | `PeerVerifier` | one proof over a TLS exporter value |
| `WithPeerAuthenticator(a)` | `PeerAuthenticator` | one request, and one authenticator that answers the peer's request |

A host takes one hook. It is set once, when the host is built, and is never
changed while it runs. Without a hook nothing is sent or expected.

Both ends of a connection must run the same version. A host with a hook and a
host without one refuse each other in both directions, and so do a host with a
`PeerVerifier` and a host with a `PeerAuthenticator`: the accepting end reports
`PeerVerificationUnknownVersion` and the dialing end
`PeerVerificationRefusedByPeer`. See
[the usage guide](user.md#task-verify-every-peer-with-a-hook).

`NewHost` refuses these before it touches the disk:

| Refused | Error |
|---|---|
| a nil hook, or a nil pointer in the interface | `quicraft.ErrNilPeerVerifier`, `quicraft.ErrNilPeerAuthenticator` |
| both hooks | `quicraft.ErrPeerHookConflict` |
| a hook on a host without a transport (`WithoutTransport` or `TransportConfig.TransportDisabled`) | `quicraft.ErrPeerVerifierWithoutTransport`, `quicraft.ErrPeerAuthenticatorWithoutTransport` |

`ReloadMTLS` leaves live connections and what they proved alone; a connection
made after it runs the exchange again.

#### `PeerVerifier`

```go
type PeerVerifier interface {
	// Prove returns the proof this node sends on one connection.
	Prove(ctx context.Context, binding []byte) ([]byte, error)
	// Verify checks the proof the peer sent on the same connection.
	Verify(ctx context.Context, chain []*x509.Certificate, binding, proof []byte) error
}
```

On every connection, in both directions, after the TLS 1.3 handshake and
before any Raft message is accepted, each end sends the proof its `Prove` made
over `binding`, a 32-byte TLS exporter value of its own direction, and passes
the proof it received, with the peer's verified certificate chain (leaf first)
and the value the peer proved over, to its `Verify`. A nil error accepts the
peer. A proof is 1 to `quicraft.MaxPeerProofSize` (65,535) bytes the transport
never reads: go-quicraft names no algorithm. Both calls run under the
exchange's context and may run concurrently for different connections. Each end
has its own deadline of 5 seconds, the transport's dial timeout: the dialer's
starts before the handshake, and the acceptor's starts when its side of the
exchange starts. A call that outlives the deadline of its end refuses the peer.
The exporter labels, `EXPERIMENTAL quicraft peer proof v1 dialer` and
`EXPERIMENTAL quicraft peer proof v1 acceptor`, and the proof frame are fixed
and versioned; see [Peer verification](engineering.md#peer-verification) and
[Frame flags](engineering.md#frame-flags).

#### `PeerAuthenticator`

This version carries what an exported authenticator (RFC 9261) needs: a request
from each end, and the TLS state from which the hook derives its own exporter
values.

```go
type PeerAuthenticator interface {
	// Begin starts the authentication of one connection.
	Begin(ctx context.Context, conn PeerConnection) (PeerAuthentication, error)
}

type PeerAuthentication interface {
	// Request returns the request this end sends to the peer.
	Request(ctx context.Context) ([]byte, error)
	// Authenticate answers the peer's request with this end's authenticator.
	Authenticate(ctx context.Context, request []byte) ([]byte, error)
	// Verify checks the authenticator the peer sent for this end's request.
	Verify(ctx context.Context, authenticator []byte) error
}

type PeerConnection struct {
	Dialer bool                // true on the end that dialed, the TLS client
	TLS    tls.ConnectionState // the completed TLS 1.3 handshake
}
```

`PeerConnection.TLS` gives the exporter (`ExportKeyingMaterial`), the cipher
suite, the peer's verified chain (`VerifiedChains`) and the certificate this
end presented (`LocalCertificate`). Do not modify what it refers to.

On every connection, in both directions, after the TLS 1.3 handshake and before
any Raft message is accepted:

1. The dialer calls `Begin` and `Request` and sends its request.
2. The acceptor, once that request has arrived, calls `Begin` and `Request` and
   sends its own.
3. The dialer calls `Authenticate` with the acceptor's request and sends the
   authenticator.
4. The acceptor calls `Verify` and, only if it accepts, `Authenticate`, and
   sends its authenticator.
5. The dialer calls `Verify`.

A nil error from `Verify` accepts the peer. The calls of one connection never
overlap; calls for different connections may run concurrently. All of them run
under the exchange's context. Each end has its own deadline of 5 seconds, the
transport's dial timeout: the dialer's starts before the handshake, and the
acceptor's starts when its side of the exchange starts. Each end waits for the
calls of the other under its own deadline, and a call that outlives the deadline
of its end refuses the peer.

A request is 1 to `quicraft.MaxPeerRequestSize` (65,535) bytes and an
authenticator 1 to `quicraft.MaxPeerAuthenticatorSize` (262,144) bytes. The
transport never reads either, and go-quicraft names no algorithm. So the
transport cannot tell whether an authenticator belongs to its connection: the
hook must bind it to the exporter values, the certificate and the role of
`PeerConnection`, and to the request it answers.

### Closing one member's connections

`Host.CloseMemberConnections(identity string) (int, error)` closes every
connection this host holds with the member presenting `identity`, in both
directions and including those still in the proof exchange, with application
code `0xB` (`QUICErrMemberClosed`), and returns how many open connections it
closed. Connections with every other peer are not touched, and membership is
not consulted or changed. The call is local to the host it runs on.
`quicraft.NodeIdentityFromCertificate(leaf)` gives a leaf's identity, so a
`Verify` names its peer with `NodeIdentityFromCertificate(chain[0])`; a
`PeerAuthenticator` has the leaf in `PeerConnection.TLS.VerifiedChains[0][0]`.

The order is: change what the hook answers for the member first, then call.
A connection not yet registered when the call sweeps is not closed; its
`Verify` starts after the sweep. The identity must be `"spki:"` and 64 hex
digits (upper case is lowered), else `quicraft.ErrInvalidNodeIdentity`; a
closed host returns `ErrClosed`; a host without a transport or without such a
connection returns `(0, nil)`.

The member that is cut off dials again at its next send. If the host now
refuses it, it is refused like any other peer and tries once a second. A
snapshot being sent to it is aborted and sent again. See
[the Host API](../multi-group-host/api.md#close-one-members-connections).

## Errors and signals an embedder sees

| Error or signal | Raised when |
|---|---|
| `config.ErrMTLSConfigRequired` (`*MTLSConfigRequiredError`) | the transport is enabled with no `MTLSConfig` |
| `*config.ValidationError` | a limit, the mTLS material or the revocation configuration is invalid; `Field` names it. A `MaxMessageReceiveMemory` below one maximum-size frame charge returns `*config.MaxMessageReceiveMemoryTooSmallError` instead |
| `quicraft.ErrMemberIdentityRequired` | a member admission on a host with a transport names no node identity |
| `quicraft.ErrSharedPeerCertificate` (`*quicraft.SharedPeerCertificateError`) | `StartShard` or a membership add where the local leaf also covers another member's host; `CoveredPeers` names them |
| `*quicraft.SnapshotSendError` / `*quicraft.SnapshotReceiveError` | a snapshot transfer failed |
| `IncUnauthorizedMessageDropped` / `IncUnauthorizedSnapshotDropped` (metrics) | an inbound message or snapshot came from a peer whose identity no configuration this replica holds binds to the claimed sender. The handler refuses it with `*quicraft.UnauthorizedMessageError`, which is logged, not returned to the embedder. |
| `IncMessagesDropped` (metrics) | the transport dropped an outbound message, refused an inbound frame as a protocol violation, or refused a peer in the peer-verification exchange (both `protocol_violation`, shard and target 0). Frames dropped because the receive memory budget is full are not counted: they show only in sampled WARN lines that end in `receive memory budget exhausted`. A snapshot that was not sent because `MaxSnapshotSendRate` is too low for it is counted as `snapshot_send_rate`. The reason labels are in [`engineering.md`](engineering.md#transport-metrics) |
| `quicraft.ErrNoRevAvailContradiction` (`*quicraft.NoRevAvailContradictionError`) | an outbound dial reached a peer with a certificate that has the `noRevAvail` extension and also the CA flag, a CRL location or an OCSP location, which RFC 9608 §3 makes invalid. `Serial` names the certificate and `Conflict` the contradiction. It is in the `Err` of `OnConnectionFailed`; match the sentinel with `errors.Is` and the type with `errors.As`. A listener refuses such a peer with the TLS alert `bad_certificate` and gives no event |
| `EventListener.OnConnectionFailed` | an outbound dial failed after its address resolved, including TLS refusals, a peer presenting the wrong identity and a peer the peer-verification exchange refused; or, with a nil `Err`, the 30-second sweep found an established outbound connection dead. An address that does not resolve gives no event, nor does a target without a host such as `":5000"`. A loss that a send notices first is followed by a re-dial without this event |
| `quicraft.ErrInvalidNodeIdentity` | `Host.CloseMemberConnections` was given a string that is not `"spki:"` and 64 hex digits |
| `quicraft.ErrNilPeerVerifier`, `quicraft.ErrPeerVerifierWithoutTransport` | `NewHost` was given `WithPeerVerifier(nil)`, or the option on a host without a transport |
| `quicraft.ErrNilPeerAuthenticator`, `quicraft.ErrPeerAuthenticatorWithoutTransport` | the same for `WithPeerAuthenticator` |
| `quicraft.ErrPeerHookConflict` | `NewHost` was given `WithPeerVerifier` and `WithPeerAuthenticator` |
| `EventListener.OnPeerVerificationFailed` (`ConnectionInfo.Err` is a `*quicraft.PeerVerificationError`, matching `quicraft.ErrPeerVerification`) | the peer-verification exchange refused a peer, inbound or outbound; `Reason` names the step (`PeerVerificationNoProof`, `PeerVerificationHookRefused`, `PeerVerificationProveFailed`, `PeerVerificationProofTooLarge`, `PeerVerificationUnknownVersion`, `PeerVerificationTimedOut`, `PeerVerificationRefusedByPeer`, `PeerVerificationNoBinding`) and `Err` the cause, the hook's own error included. The connection is closed with application code `0xA`, and none of the peer's Raft messages is processed. |

Host-level errors and the full vocabulary are in
[`../multi-group-host/api.md`](../multi-group-host/api.md).

## What crosses the wire

`proto.MessageBatch`, and on a snapshot stream a 56-byte `SnapshotHeader`
followed by `proto.SnapshotChunk` frames, each framed by this layer. The frame
header carries `transport.WireVersion` (`0x01`); the receiver accepts the
current and the previous frame version and nothing else. See
[`../wire-protocol/api.md`](../wire-protocol/api.md).

Node identity is derived from the mTLS leaf, never from the message body:

```
"spki:" + hex(sha256(leaf.RawSubjectPublicKeyInfo))
```

## Versioning and deprecation

- `transport.WireVersion` = `0x01`, transport-scoped. A receiver accepts the
  closed set `{WireVersion, PreviousWireVersion}`; both are `0x01` today.
- The transport version moves in every release that changes the layout of any
  type reachable from `MessageBatch` or `SnapshotChunk`, including the embedded
  persisted ones. See the
  [format versioning rule](../compatibility/architecture.md#format-versioning)
  and
  [`../wire-protocol/architecture.md`](../wire-protocol/architecture.md#the-transport-version-is-a-supremum).
- Nothing here is deprecated. There is no setting that relaxes sender
  authorization: a member is authorized by its committed node identity and by
  nothing else. See [`../compatibility/`](../compatibility/architecture.md).
