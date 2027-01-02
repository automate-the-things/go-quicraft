# QUIC Transport — Usage

> **Status: NORMATIVE** · Scope: go-quicraft `pkg/internal/transport` and its
> configuration surface · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

You deal with the transport in four ways: giving it certificates, giving every
member its identity, sizing its limits, and diagnosing why two nodes will not
talk. There is nothing to install and no daemon to run; it is a UDP listener
inside your process.

## Before you start

- A UDP path between every pair of nodes. QUIC runs over UDP; a firewall that
  allows TCP on the port but not UDP produces a cluster that never forms and
  logs nothing more specific than dial failures.
- A CA and one certificate, on its own keypair, per node. There is no
  self-signed or skip-verification mode.
- `HostConfig.ListenAddress` for the local bind, and `HostConfig.RaftAddress`
  for the address peers dial. They differ whenever the node is behind NAT or in
  a container.

## Task: issue certificates that will work

Each node's leaf must:

1. Be signed by the CA in `MTLSConfig.CACert`, which is used as both
   `RootCAs` and `ClientCAs`; the same bundle verifies in both directions.
2. Carry a SAN covering the address other nodes dial it at: the `RaftAddress`,
   not the bind address. Hostname verification is on.
3. Not cover any other member's host. `StartShard` refuses to start when your
   leaf covers another member's host, and a peer whose leaf covers yours is
   refused at connection setup. Wildcard and shared certificates do not work.
4. Not contradict itself about revocation. A certificate with the `noRevAvail`
   extension must not also have the CA flag, a CRL distribution point, a
   freshest-CRL extension or an OCSP location: RFC 9608 makes that certificate
   invalid, and the other nodes refuse it. They also refuse it when its
   `Authority Information Access` extension is empty or malformed, which includes
   a malformed name in an entry. This holds without `RevocationConfig` too, and
   for intermediate certificates.

Earlier versions accepted a certificate that breaks rule 4. Look at each leaf and
intermediate certificate before you upgrade:

```sh
openssl x509 -noout -text -in cert.pem
```

If the output has `X509v3 No Revocation Available` (an older OpenSSL prints
`2.5.29.56`), it must not have `CA:TRUE`, `X509v3 CRL Distribution Points`,
`X509v3 Freshest CRL`, or an `OCSP` entry under `Authority Information Access`.
An `Authority Information Access` extension that `openssl` prints empty or cannot
read is refused too, and so is a URI or a DNS name in it with a byte outside
ASCII, which `openssl` prints as it is. Two more malformed names do not show in
this output: a `DirName` with its attributes joined by `+` in the wrong DER
order, and the contents of a name printed as `<unsupported>`. Ask your CA about a
certificate with such a name. If the certificate has one of these faults,
re-issue it on the same key, without `noRevAvail` or with the other extension
corrected or left out. Do that before the first node is upgraded, because an
upgraded node refuses the old certificate.

```go
cfg.TransportConfig.MTLSConfig = &config.MTLSConfig{
	CACert: caPEM,
	Cert:   leafPEM,
	Key:    keyPEM,
}
```

If the key lives in a TPM or HSM, set `MTLSConfig.Certificate` to a
`*tls.Certificate` whose `PrivateKey` is the device's `crypto.Signer` instead of
`Cert` and `Key`.

There is no way to run without mTLS material. Omitting it fails with
`config.ErrMTLSConfigRequired`; `WithoutTransport()` disables the transport
entirely rather than relaxing it.

## Task: renew a certificate or replace the CA

Reload the new material in place. A node does not need to restart:

```go
err := host.ReloadMTLS(&config.MTLSConfig{CACert: caPEM, Cert: certPEM, Key: keyPEM})
```

The leaf must be issued for the node's existing key, because the key is the
node's identity (next task). A refused reload returns `*MTLSReloadError` and
leaves the old material in force. New handshakes use the new material right
away. Connections that are already up keep theirs until they reconnect. To
replace the CA itself, follow the
[CA rollover runbook](ca-rollover.md): three steps, and a fourth when a mode
that consults CRLs is on. A node reloaded out of order refuses
its peers.

## Task: give every member its identity

A member is authorized by its node identity and by nothing else. A peer whose
identity no configuration names has every message dropped, and a message is
written only to the peer presenting the identity bound to its destination. The
identity is derived from the node's public key and reported by
`Host.NodeIdentity()`:

```go
self := host.NodeIdentity() // "spki:<hex>"
```

Every admission names it:

- **Founding a shard**: `Config.MemberIdentities` maps every replica in the
  members map to its node's identity.
- **Joining**: `Config.MemberIdentities` names the replicas the joiner will
  accept its bootstrap snapshot from.
- **Adding later**: `SyncRequestAddNodeWithIdentity`,
  `SyncRequestAddObserverWithIdentity` and `SyncRequestAddWitnessWithIdentity`
  (and their async `Request*` forms). The identity-less `RequestAddNode`,
  `RequestAddObserver` and `RequestAddWitness` return
  `ErrMemberIdentityRequired` on a host with a transport, unless the
  configuration already binds that replica (a role change such as promoting an
  observer keeps its existing binding).

```go
err := host.SyncRequestAddNodeWithIdentity(ctx, shardID, replicaID,
	"node4.example.com:5000", node4Identity, 0)
```

There is no setting for this; it follows from the host having a transport.
Renewing a certificate on the same keypair keeps the identity. A new keypair is
a new identity, and a restarted host must present the identity the shard
committed for it. The full procedure is in
[`../compatibility/architecture.md`](../compatibility/architecture.md#node-identities-are-mandatory).

## Task: turn on revocation

```go
cfg.TransportConfig.RevocationConfig = &config.RevocationConfig{
	CRLPaths:      []string{"/etc/quicraft/crl/issuing.crl"},
	Mode:          "crl",
	CheckInterval: 60 * time.Second,
}
```

`ExampleTransportConfig_Validate_revocation` in
`pkg/config/example_transport_test.go` runs this rule: mode `"crl"` with a CRL
path validates, and mode `"ocsp"` with no `OCSPResponderURL` is refused.

Understand the default before you enable it: unknown status fails closed. A
mode with no usable source refuses connections rather than treating them as
unrevoked, in every mode including `"crl"`. That is the correct behaviour, and
it will take your cluster down if the CRL file goes missing.

Every CA in the bundle that issues peer leaves needs its CRL loaded, as its
own file in `CRLPaths` or as another PEM block in a configured file. Under
enforcement a leaf whose issuer signed none of the loaded CRLs is refused
with `ErrNoCRLForIssuer`. (The error names in this section appear only as log
text; see the API page.) A running node reads only the `CRLPaths` it started
with, so a new path needs a restart; a new block in a configured file is
read at the next poll. See
[A CRL error per mode](api.md#a-crl-error-per-mode) for what each mode does.

A CRL matches its CA by the exact bytes of its issuer name against the CA's
subject, and by the CA's signature, as Go's chain building matches a leaf to
its CA. A CA reissued with a subject that is equal but encoded differently
(another string type, letter case or spacing) needs a CRL signed under the
new encoding: a CRL under the old encoding does not cover the new CA, and
fails the load with `ErrCRLSignature` once no CA in the bundle carries the
old encoding.
A CRL carrying a critical extension the checker does not handle, such as the
Issuing Distribution Point of a partitioned CRL, is refused with
`ErrCRLUnhandledCriticalExtension`. A delta CRL, a CRL with an Issuing
Distribution Point, or an indirect CRL entry is refused with
`ErrCRLScopeExtension` even when the extension is marked non-critical;
publish one complete CRL per CA. A refused load keeps the previous set,
marked stale, and adds every revocation a configured CA signed, so OCSP mode
still refuses a certificate a CRL revokes.

Validation rejects a configuration with no source at startup, so the common
failure is a CRL that disappears later. If you ship CRLs separately from the
binary, have them present before the process starts and keep them present.

`AllowSoftFail: true` opts out. It is a real tradeoff, not a convenience flag:
it admits peers whose status cannot be determined, so a revoked node can keep
connecting by making the responder look unreachable.

CRL files are read and verified again at every `CheckInterval` (60s), so
replacing the file is enough; no restart and no signal. The content hash only
decides whether `CRL reloaded` is logged. Live connections are re-checked every 30 seconds, so a revoked
peer loses its existing sessions too.

## Task: size the limits

The defaults suit an ordinary cluster. The ones worth revisiting:

```go
cfg.TransportConfig.UDPRecvBufSize = 7 << 20 // the default; a lower setting does not save memory, see below
cfg.TransportConfig.UDPSendBufSize = 7 << 20
cfg.TransportConfig.MessageReceiveBudgetFrames = 4 // or set MaxMessageReceiveMemory outright
cfg.TransportConfig.MaxSnapshotReceiveRate = 256 << 20
```

`ExampleTransportConfig_SetDefaults` in `pkg/config/example_transport_test.go`
shows `SetDefaults` filling both UDP buffer sizes with 7 MB and keeping a size
set before the call.

Two things people get wrong:

- **`MaxMessageReceiveMemory` is a heap budget, and each frame is charged
  eight times its wire size.** That factor is the measured ceiling on how much
  larger a decoded frame is than its bytes, so one maximum-size 16 MB frame is
  charged 128 MB. The default is derived in that unit:
  `MessageReceiveBudgetFrames` (4) maximum-size frames, 512 MB, which admits at
  most 64 MB of frames in flight. Raise the frame count, or set the budget
  outright, if many peers send large batches at once; a budget below 128 MB is
  rejected at startup, because it could never admit a maximum-size frame. One
  peer may hold at most a quarter of the budget, never less than one
  maximum-size frame. The budget also sets each connection's QUIC receive
  window (budget divided by `MaxIncomingConnections`, between 8 MB and 32 MB).
  At the defaults the quotient is 2 MB, so the window is the 8 MB floor. It
  grows only when the budget passes 2 GB at 256 connections, or
  `MaxIncomingConnections` falls below 64 at 512 MB. A larger window helps
  many shards that share one connection on a long fat link, 10 GbE beyond
  about 7 ms RTT. Each stream keeps a fixed 8 MB maximum, so one shard's
  stream or one snapshot does not get faster. No metric counts the frames
  dropped for a full budget; watch the log for WARN lines that end in
  `receive memory budget exhausted`.
- **Raising `UDPRecvBufSize` above the kernel maximum silently clamps.** On
  Linux, check `net.core.rmem_max` and `net.core.wmem_max`: a request over the
  maximum is cut to it with no error and no go-quicraft WARN. `quic-go` writes
  one line through the standard `log` package (`failed to sufficiently
  increase receive buffer size`) when the buffer stays too small. A smaller or
  negative setting does not keep a small buffer, because `quic-go` still tries
  to raise it to 7 MiB. The default
  buffers are 7 MiB (7340032 bytes) each. Set both ceilings at least that high:
  `sudo sysctl -w net.core.rmem_max=7340032 net.core.wmem_max=7340032`. To keep
  them after a reboot, put the two settings in a file in `/etc/sysctl.d/`.

Early data (0-RTT) is not available, and no setting enables it: every
reconnect is a full handshake.

## Task: watch the right signals

The transport's internals are not exported. You see it through the
`MetricsCollector` you pass with `WithMetrics` and the `EventListener` in
`HostConfig`:

- **`IncMessagesDropped` with reason `queue_full`** is the leading indicator. A
  peer that cannot keep up shows there well before it shows up as a spurious
  leader election.
- **`IncUnauthorizedMessageDropped` with `identity_mismatch`** means a peer
  presented an identity other than the one committed for the replica it
  claims. That is a forged sender or a key rotated without updating
  membership; it is never routine.
- **`IncMessagesDropped` with `identity_mismatch`** is the outbound side: the
  peer at a replica's address does not present that replica's identity.
- **`OnConnectionFailed`** fires when a dial fails after its address resolved,
  TLS refusals included, and, with a nil `Err`, when the 30-second sweep finds
  an established outbound connection dead; a loss that a send notices first is
  followed by a re-dial without this event. A peer name that does not resolve,
  or a target without a host such as `":5000"`, delivers no event: a dropped message batch shows as `IncMessagesDropped` with
  `stream_unavailable` and a DEBUG log line, and a snapshot that cannot be sent
  shows as the WARN log line `snapshot send failed`.
- **`OnPeerVerificationFailed`** (not in 1.0.0-rc.2) fires for every peer the
  peer-verification exchange refused, in either direction: a proof that is
  missing, malformed, too large or of an unknown version, a hook that refuses
  or fails, an exchange that runs out of time with the connection still open,
  and a peer that refused this host
  (`PeerVerificationRefusedByPeer`). It does not fire when the connection itself
  ends during the exchange: the peer closed it, the network was lost, or this
  host is stopping. Such a connection is still not admitted, but it is not
  logged or counted as a protocol violation; a dial that ends this way is
  reported to `OnConnectionFailed` only. See the next task.

## Task: refuse connections before the handshake

**Not in 1.0.0-rc.2.** Builds of `main` after it have this setting.

A TLS handshake costs CPU even when the peer has no valid certificate. To spend
none on addresses that have no business with the host, set an admission check:

```go
// memberAddrs admits the addresses it holds.
type memberAddrs struct {
	allowed atomic.Pointer[map[string]bool] // "ip:port" of each peer
}

func (m *memberAddrs) AdmitConnection(remote net.Addr) error {
	if (*m.allowed.Load())[remote.String()] {
		return nil
	}
	return errNotAMember // your error
}

check := &memberAddrs{}
check.allowed.Store(&peers) // before NewHost: the check can be asked at once
cfg.TransportConfig.AdmissionCheck = check
```

Things to plan for:

- **It is a filter on top of mTLS, not a replacement.** The source address of a
  UDP packet can be forged. The check only decides who may try the handshake.
- **Match what this host sees.** A peer's address is the UDP address it listens
  on, unless address translation changes it on the way; then compare the IP
  only, or the translated address.
- **Answer from memory.** New connections are checked one at a time, so a check
  that does a DNS lookup or a network call holds up every other peer that is
  connecting.
- **It covers one direction.** This host still dials a peer it refuses. A
  member the check refuses by mistake cannot send this host votes or
  acknowledgments, so a wrong list can cost a shard its quorum.
- **A refusal is not final.** A refused member dials again at its next send, so
  once the check admits it, it connects and catches up without a restart. Its
  host reports each refused dial to `OnConnectionFailed`.
- **Live connections are not checked again.** To drop a peer that is already
  connected, change the answer first, then close its connections
  ([Task: cut one member off](#task-cut-one-member-off)).

The contract is in the API guide: [Admission check](api.md#admission-check).

## Task: verify every peer with a hook

**Not in 1.0.0-rc.2.** Builds of `main` after it have these hooks; 1.0.0-rc.2
has no `WithPeerVerifier` and no `WithPeerAuthenticator`, so the code below
does not compile against it.

A host can require, on top of mTLS, that every peer proves something about
the connection it is on: for example a post-quantum signature from the host's
own PKI. There are two kinds of hook, and a host takes one:

- **`WithPeerVerifier`** when one message from each end is enough: a proof over
  a value the transport hands you.
- **`WithPeerAuthenticator`** when each end must first send a request that the
  other answers, or when the hook derives its own values from the TLS session,
  as the exported authenticators of RFC 9261 do.

### With a `PeerVerifier`

```go
host, err := quicraft.NewHost(cfg, quicraft.WithBarrier(b), quicraft.WithPeerVerifier(v))
```

`v` is a `quicraft.PeerVerifier`. On every connection each end calls
`v.Prove` over a 32-byte value both ends of that one connection read from its
TLS session, sends the proof, and calls `v.Verify` on the proof it received,
with the peer's certificate chain and the value the peer proved over. A
missing proof, a refused one, or one made for another connection or returned
to the side that made it refuses the peer: its connection is closed and none
of its Raft messages is processed. The API guide names the error and the
reasons: [Peer verification](api.md#peer-verification).

### With a `PeerAuthenticator`

```go
host, err := quicraft.NewHost(cfg, quicraft.WithBarrier(b), quicraft.WithPeerAuthenticator(a))
```

`a` is a `quicraft.PeerAuthenticator`. On every connection each end calls
`a.Begin` with its role and the TLS state of that connection, then uses what
`Begin` returned: `Request` makes the request this end sends, `Authenticate`
answers the peer's request, and `Verify` checks the peer's answer. A missing
or refused answer refuses the peer in the same way as a missing or refused
proof.

The transport hands your bytes over and never reads them, so your hook must
bind each authenticator to its connection. Make it cover the request it
answers, an exporter value of the role that sends it, and the certificate that
end presented; a request must carry a fresh random context and the role of its
sender. Leave one out, and an authenticator from another connection, or your
own one sent back to you, can pass.

### What to plan for

- **Every member runs the same version of the hook, from the start.** A host
  with a hook and a host without one refuse each other in both directions, and
  so do a host with a `PeerVerifier` and one with a `PeerAuthenticator`. A
  running cluster therefore cannot be converted by rolling restart, neither to
  a hook nor from one version to the other: while the restarted nodes run the
  new hook and the others do not, the two groups cannot reach each other, and a
  three-replica shard cannot commit while its middle node restarts. Build a
  cluster that must not pause with the hook from the start, or convert it
  with every node stopped.
- **Stay well inside the dial timeout.** Each end has a 5-second timeout of its
  own. The dialer's starts with the dial and covers everything: the handshake,
  the dialer's `Prove`, the acceptor's `Verify`, the acceptor's `Prove` and the
  dialer's `Verify`, one after another. The acceptor's starts when it accepts
  the connection, after the handshake, and covers the same calls except the
  dialer's `Verify`. A signer that takes more than about 2.5 seconds refuses
  every peer (`PeerVerificationTimedOut`). With a `PeerAuthenticator` the
  dialer's timeout covers both ends' `Begin`, `Request`, `Authenticate` and
  `Verify`, over two round trips, and the acceptor's covers all of them except
  the dialer's `Verify`. A node that restarts makes one proof, or one request and one
  authenticator, for each peer in each direction at once, so measure your hook
  under that load.
- **Checked once per connection.** A proof is not checked again while the
  connection lives. To cut a peer off later and keep it a member, make the
  hook refuse its identity, then close its connections (next task). To cut
  it off for good, revoke its certificate or remove it from the membership.
  `ReloadMTLS` does not re-run the exchange on live connections; the next
  connection runs it under the new material.
- **Watch `OnPeerVerificationFailed`.** On an ordinary cluster it never
  fires; each event carries a `*quicraft.PeerVerificationError` naming the
  peer, the direction, the reason and the hook's own error. The peer is told
  only that it was refused. The dialer's `Verify` is the last call, after the
  acceptor has accepted the dialer: when it refuses, the event fires on the
  dialer only, and the acceptor sees the connection close.

`NewHost` refuses a nil hook (`ErrNilPeerVerifier`,
`ErrNilPeerAuthenticator`), both hooks together (`ErrPeerHookConflict`) and a
hook on a host without a transport (`ErrPeerVerifierWithoutTransport`,
`ErrPeerAuthenticatorWithoutTransport`).

## Task: cut one member off

To make a member prove itself again, or to shut it out while it stays a
member, close its connections on each host:

```go
v.Refuse(identity) // your hook: Verify now refuses this identity
n, err := host.CloseMemberConnections(identity)
```

Change what the hook answers first, then call: a connection that was not yet
registered when the call looked for connections of its kind (dialed or accepted)
is not closed, but its `Verify` starts after that look, which can be before the
call returns, and sees the new answer. In `Verify`,
`quicraft.NodeIdentityFromCertificate(chain[0])` names the peer, in the form
`Host.NodeIdentity()` reports; a `PeerAuthenticator` reads the same leaf from
`PeerConnection.TLS.VerifiedChains[0][0]`. The call closes connections with that one
member only, in both directions, and only on the host it runs on; call it on
every host to cut the member off from all of them. A string that is not an
identity returns `ErrInvalidNodeIdentity`.

What the member sees: its connections close with code `0xB`; its next send
dials at once. The same holds for a dial of its own that the call caught in the
proof exchange: it fails as a lost connection, not as a refusal, unless the
member's own hook refused or failed, or its connection was more than 100 ms late
in reporting the close; then it waits one second. If the host now refuses it, it
is refused at the proof exchange (code `0xA`) and dials again once a second. A snapshot being sent to it is
aborted and sent again. Once the hook accepts it again it reconnects and
catches up; nothing has to be added back.

## Task: run without a transport

```go
host, err := quicraft.NewHost(cfg, quicraft.WithoutTransport(), quicraft.WithoutEncryption())
```

For single-node embedded deployments and tests. The QUIC transport is not
constructed, mTLS validation is skipped, and member identities are not
required, because nothing crosses a wire. Such a host has no key, so
`Host.NodeIdentity()` returns `""`; `ExampleHost_NodeIdentity` in
`pkg/example_transport_test.go` runs it.

## Task: choose a FIPS mode

If you deploy into a FIPS-regulated environment, this is the decision to make.

### The three modes

`GODEBUG=fips140=` selects how Go's FIPS 140-3 module behaves:

| Mode | Module active | Non-approved API |
|---|---|---|
| `off` (default) | no | allowed |
| `on` | yes | allowed |
| `only` | yes | refused |

### What works, measured

Measured with `-tags fips`, real handshakes and live three- and five-node
clusters:

| | `fips140=on` | `fips140=only` |
|---|---|---|
| seal layer, WAL, snapshots (at rest) | works | works |
| TLS 1.3 handshake, approved curves and the SecP256r1MLKEM768 hybrid | works | works |
| QUIC packet protection | works | works |
| Raft replication across a live cluster | works | works |
| OCSP revocation checking | works | panics |

Use `GODEBUG=fips140=only`. With revocation `Mode: "crl"` nothing in
go-quicraft is refused under `only`.

### The approved-only recipe

go-quicraft is a library, so the build tag and the environment belong to your
binary:

```bash
GOFIPS140=v1.26.0 go build -tags fips -o your-service ./cmd/your-service
GODEBUG=fips140=only ./your-service
```

`GOFIPS140` is read by `go build`, not by the running program.
`go version -m your-service` shows the value the binary was built with.

```go
cfg.TransportConfig.RevocationConfig = &config.RevocationConfig{
	CRLPaths:      []string{"/etc/quicraft/crl/issuing.crl"},
	Mode:          "crl", // not "ocsp", "both", or "any"
	CheckInterval: 60 * time.Second,
}
```

`ExampleTransportConfig_Validate_revocation` validates this configuration.

Leaving `RevocationConfig` nil also avoids OCSP, at the cost of no revocation
checking at all. That is a security tradeoff, not a FIPS one; see
[Task: turn on revocation](#task-turn-on-revocation).

Four requirements. Three make it approved-only; the second is defence in
depth, and you want it anyway:

1. **`quic-go` v0.60.0 or later.** go-quicraft requires v0.67.0. Below v0.60.0
   the process panics constructing the initial packet-protection AEAD, before
   any handshake.
2. **`-tags fips`.** Not for the curve list: Go filters X25519 out of the
   offered groups under `fips140` mode on its own, and an untagged build
   handshakes fine under `only` (on `X25519MLKEM768`, whose ML-KEM half the
   module counts; a tagged build uses `SecP256r1MLKEM768`, both halves
   approved). The tag is for the seal layer: it compiles
   Argon2id and ChaCha20-Poly1305 out of the binary, so no configuration,
   environment or stored metadata can reach them. Untagged, they are present
   and refused at runtime (`ErrKDFNotFIPSApproved`). Absence beats refusal,
   and this is the only combination the project's gate tests.
3. **`GODEBUG=fips140=only`** in a binary built with `GOFIPS140=v1.26.0`, the
   certified module version. `on` loads the
   module but still permits non-approved algorithms, so it proves less than it looks.
4. **Revocation `Mode: "crl"`.** This is the one that is easy to miss, because
   the default (`any`) reaches OCSP whenever a responder URL is configured.

If you run under `fips140=on` today, you can move to `only`. Nothing else in
your configuration needs to change, except the revocation mode if you use OCSP.

### Why OCSP refuses `only`

Not because OCSP is weak. The refused primitive is SHA-1, used as an identifier
rather than for any security property: RFC 6960 §4.1.1 defines a `CertID` as
the hash of the issuer's name and public key, which a responder matches against
its index. `golang.org/x/crypto/ocsp.CreateRequest` computes it, and under
`only` that call panics:

```
crypto/sha1: use of SHA-1 is not allowed in FIPS 140-only mode
```

A compliant responder rejects any other hash, so this cannot be fixed in the
library or the dependency. It can be avoided, which is what `Mode: "crl"` does:

| `Mode` | Reaches SHA-1? |
|---|---|
| `"crl"` | never |
| `"ocsp"` | yes |
| `"both"` | yes |
| `"any"` (default) | only when `OCSPResponderURL` is set |

If you need OCSP and approved-only, those requirements conflict, and the
conflict is the OCSP standard's.

### Do not use GOEXPERIMENT=boringcrypto

BoringCrypto is a different validated module. `NewGCMWithRandomNonce` fails
there with `cipher: NewGCMWithRandomNonce requires aes.Block`, and that is what
the seal layer uses. You would trade a working deployment for broken
data-at-rest.

### What we can and cannot tell you about compliance

Established:

- Under `fips140=only` the validated module is active and every algorithm
  go-quicraft executes is one the module vouches for: the seal layer, the WAL,
  snapshots, the TLS 1.3 handshake, and QUIC packet protection.
- `make verify-fips` proves it continuously, over every package except the
  revocation checker.
- `make verify-fips-exempt` runs the revocation checker under `fips140=on`, so
  it is gated rather than merely excluded.

Not established, and not claimed:

- That your deployment as a whole is FIPS 140-3 validated. This is a library.
  Go's module is the validated component; what a certificate covers, and what
  your assessor accepts, are questions for them.
- Anything about a deployment that keeps OCSP revocation enabled. That path
  executes SHA-1.

In short: with `quic-go` v0.60.0 or later, `-tags fips`,
`GODEBUG=fips140=only` and revocation `Mode: "crl"`, go-quicraft is FIPS at rest
and on the wire, with no exemptions. Enable OCSP and you take on one documented
exemption, for an issuer identifier that protects nothing.

The [FIPS 140-3 exemption record](architecture.md#fips-140-3-exemption-record)
carries the full citations, the scope enforcement and the acceptance; that is
the document to hand an assessor.

## Troubleshooting

**The cluster never forms and the logs show only dial failures.** Check UDP.
This is the most common cause, and QUIC gives no better diagnostic: from the
client's side an unreachable UDP port and a silent server look the same.

**`config.ErrMTLSConfigRequired`.** The transport is enabled with no
`MTLSConfig`. There is no unauthenticated mode; if you want one, you want
`WithoutTransport()`, which is a different thing.

**`StartShard` fails saying the local certificate also covers peer hosts.**
Your leaf is a wildcard or carries other members' SANs. Issue one certificate
per node naming only that node's host.

**Handshake failures between two nodes that both have valid certificates.** In
order of likelihood: the SAN does not cover the address being dialed; the
nodes were issued by different CAs and only one bundle was distributed; or one
leaf covers the other node's host, which is refused deliberately. An error that
names the `noRevAvail` extension means the peer's certificate contradicts itself
about revocation; the other side of that connection sees only the TLS alert
`bad certificate`. See the certificate rules under the first task.

**Connections refused right after enabling revocation.** That is the
fail-closed default. A CRL path that does not exist, or an OCSP responder that
is unreachable, means unknown status, and unknown status is not "not revoked".
Fix the source rather than setting `AllowSoftFail`.

**Messages dropped as unauthorized (`unknown_member`).** The receiving replica
holds no configuration naming the sender. After a membership change this
clears once the replica applies it. If it persists for a leader, the replica
missed the change that added that leader; restart it with a
`Config.MemberIdentities` that names the leader.

**Messages dropped as unauthorized (`identity_mismatch`).** The peer's
certificate is on a different keypair from the one committed for the replica it
claims. Reissuing a certificate with a new key changes the identity; reissuing
on the same key does not. Rotate the key through a membership change, not by
swapping the certificate.

**Messages dropped as unauthorized (`missing_identity`).** The shard's
configuration records no identity for a member. That configuration was written
without identities; wipe and re-bootstrap it.

**`StartShard` on a restart fails with `*InvalidMemberError` saying the
committed identity is not the one this host presents.** The host's keypair
changed. Every peer would refuse it, so the start is refused instead. Restore
the original key, or remove and re-add the replica with the new identity. (If
the binding was committed after the snapshot the restart recovered from, the
host starts and logs the same message at ERROR instead.)

**Heartbeats look delayed under load.** Stream 0 is reserved for heartbeats,
and they ride a priority channel. The one send worker per peer drains it ahead
of data and after each data frame. A heartbeat can wait for the data frame being
written, for the heartbeats being written before it, and for one more data frame
when it is queued while those heartbeats go out. When there is no open
connection or stream, it also waits for the dial or the stream open, which comes
before the 2 s write deadline is set. If you see longer delays, look at
`queue_full` drops and at whether the process is CPU-starved.

**Replication to a peer on a slow link never catches up, and the connection is
re-dialed over and over.** Each frame must be written within the 2 s send
deadline. A frame can hold up to 16 MiB, and with the default
`MaxApplyEntrySize` (about 16 MB) a single Replicate message can fill it. That
needs about 8 MB/s (64 Mbit/s) to the peer for incompressible entries. On a
slower link lower `MaxApplyEntrySize` to about the link's rate × 2 s, with
margin. The first entry of a message is always sent whole, even when it is larger
than `MaxApplyEntrySize`, so size `MaxProposalPayloadSize` together with it to
keep single proposals under that size too. The
setting bounds each message, not each frame: several messages queued for
one peer at once can still be packed into one frame of up to 16 MiB.

**A recovering follower saturates the link.** That is what
`MaxSnapshotReceiveRate`, `MaxConcurrentSnapshotReceives` and
`MaxSnapshotReceiveMemory` bound. Snapshot transfers use their own streams
outside the stream pool, so they do not block replication, but they use the
bandwidth you allow them. The rate applies to each transfer, so the total is
the rate times `MaxConcurrentSnapshotReceives`: 1 GB/s by default. A transfer
is held in memory, and one sending host gets ceil(n/2) of the n receive slots
and the same share of `MaxSnapshotReceiveMemory` (512 MiB by default); a larger
snapshot is refused on every attempt. Set `MaxSnapshotReceiveMemory` to more
than about twice your largest snapshot.

**The process panics inside the QUIC library under `GODEBUG=fips140=only`.**
Your `quic-go` is older than v0.60.0. go-quicraft requires v0.67.0, so this
means a `replace` directive or a downgrade in the embedding module.

**The process panics with `crypto/sha1: use of SHA-1 is not allowed` under
`GODEBUG=fips140=only`.** That is OCSP, the one documented exemption. Set
revocation `Mode: "crl"` and it is never computed. See
[Choose a FIPS mode](#task-choose-a-fips-mode).

**`inbound frame header rejected` with an unsupported version, or decode
errors between nodes.** The two binaries do not read each other's wire format.
Each build accepts its own wire version and the previous one; a release that
changes a layout moves the version, so an unsupported version means the two
releases are too far apart. A decode error under a matching version means a node
runs an unreleased build: two such builds can differ in layout and stamp the
same version. Run one release on every node; see
[format versioning](../compatibility/architecture.md#format-versioning).
