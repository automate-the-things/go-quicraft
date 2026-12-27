# CA rollover runbook

> **Status: NORMATIVE** · Scope: go-quicraft `Host.ReloadMTLS` and
> `pkg/internal/transport` · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

This runbook replaces the certificate authority that signs a cluster's node
certificates without restarting a node and without losing quorum. It uses
`Host.ReloadMTLS` (contrib/dragonboat: `NodeHost.ReloadMutualTLS`), which
swaps a node's certificate, key and CA pool in place.

The same call also renews a leaf before it expires, without a rollover. That
is step 2 on its own, using the current CA.

## What a reload does

- **New handshakes only.** Every handshake that starts after `ReloadMTLS`
  returns uses the new material, inbound and outbound. An established
  connection keeps the session it was authenticated with until it closes and
  reconnects. A reload never tears down a live connection. No TLS session
  is resumed between members (no session tickets, no client session cache), so
  every reconnect after a reload is a full handshake verified against the new
  pool; when `RevocationConfig` is set, its leaf is also checked for
  revocation.
- **All or nothing.** The new material is validated before anything changes.
  A refused reload returns `*MTLSReloadError` and leaves the old material in
  force.
- **The key stays.** A node's identity is the SHA-256 of its leaf's public
  key (`Host.NodeIdentity`). Peers commit that identity in
  `MemberIdentities`, so a reload must keep the same key pair. A new leaf
  issued for a new key is refused with `NodeIdentityChangedError`. Changing a
  node's key is a membership change, not a reload.
- **Exclusivity.** The new leaf must not cover a peer's host, which is the
  same rule `StartShard` enforces (`SharedPeerCertificateError`). A reload
  and a peer admission (`StartShard`, a membership add) are serialized: each
  checks against the state the other publishes, so one of them is refused
  when they conflict, never both admitted.
- **Revocation.** With revocation checking enabled, the CA bundle must hold
  the issuers of the peer leaves. The checker's issuer set is swapped
  together with the pool. A CA the new bundle drops is still kept by the
  checker for the connections it admitted, and only for them: their CRL
  entries and OCSP lookups keep resolving against it, so after step 3 such a
  session stays up while its leaf is good and is closed by the next 30-second
  sweep once its leaf is revoked. The dropped CA admits no new handshake. The
  checker releases it once the last such connection has closed and no loaded
  CRL is signed by it. In a mode that
  consults CRLs, each issuer needs its own CRL loaded: under enforcement a
  leaf whose issuer signed none of the loaded CRLs is refused with
  `ErrNoCRLForIssuer`, and a live session of such a leaf is closed by the
  next 30-second sweep. A running node reads only the `CRLPaths` it started
  with: `ReloadMTLS` swaps the issuers, not the CRL paths, so a CRL written
  to a new path is not read until the node restarts. A CRL file may hold
  several PEM blocks, one per issuer. A CRL matches its issuer by the exact
  bytes of its issuer name against the CA's subject, plus the CA's signature:
  if `NEW` keeps `OLD`'s key and name but encodes the name differently, it
  needs its own CRL signed under the new encoding. A CRL must cover every
  certificate of its issuer: a delta, partitioned or indirect CRL is refused,
  with `ErrCRLUnhandledCriticalExtension` when the extension that narrows it
  is critical and `ErrCRLScopeExtension` when it is not.

## Procedure

Let `OLD` be the CA in use and `NEW` its replacement. Each step is applied to
**every** node before the next step starts on **any** node. Node order within
a step does not matter. Confirm after each node that `ReloadMTLS` returned
nil, and after each step that the shard still commits. Commits alone do not
prove the step: they can run on connections made before it. Also open a fresh
mTLS connection to every node after each step, as described in step 1.

1. **Trust both.** Reload every node with its current leaf and key and the
   CA bundle `OLD + NEW`. In a mode that consults CRLs, then publish a CRL
   file the node already has in `CRLPaths` with `NEW`'s signed CRL as a
   second PEM block next to `OLD`'s, atomically as in step 4: write the
   complete file in the same directory and rename it over the old path. Do
   not append to the file in place. A poll that reads it mid-append finds
   `NEW`'s block cut off and fails the file with `ErrCRLMalformedPEM`: it logs
   `CRL reload failed` and marks the CRL set stale, which under enforcement
   refuses every new handshake and also closes live connections, until a later
   poll reads a complete file. A poll that
   reads it before `NEW`'s begin line is complete loads `OLD`'s block alone
   and logs `CRL reloaded`. Wait for the node's next CRL
   poll (`CheckInterval`) to log `CRL reloaded` for that path, with no
   `CRL reload failed` after it. That log names the file, not the issuers it
   covered, so before step 2 starts also confirm that a `NEW`-issued peer is
   admitted: open an mTLS connection to the node's transport address with a
   spare leaf `NEW` issued for this check. Judge only the TLS result, and wait
   about a second after the dial returns: in TLS 1.3 the client side can
   finish before the node has checked the leaf. A TLS alert (a QUIC crypto
   error) is a refusal. The node does not log its cause; at this point the
   likely one is that `NEW`'s CRL has not loaded, so republish the file and
   wait for another poll. A close with an application error is not a refusal:
   the leaf was accepted, and the node closed the connection because the probe
   is not a member. Do not put `NEW`'s CRL at a new path: the
   running node does not read it, and step 2 then refuses `NEW`'s leaves under
   enforcement (see Revocation above). A new path takes effect only after a
   restart with it in `CRLPaths`.

   In a mode that consults OCSP, also make the responder at
   `OCSPResponderURL` answer for leaves `NEW` issues, signed by `NEW` or by a
   delegate `NEW` issued with the OCSP-signing key usage. A node has one
   responder URL for every issuer. Under enforcement an `unknown` or
   unverifiable answer refuses the peer, so check that the responder returns
   `good` for a leaf issued by `NEW` before step 2 starts. Keep it answering
   for `OLD` until every connection admitted under `OLD` has closed.
2. **Rotate the leaves.** Have `NEW` issue a leaf for each node's **existing**
   key, with the same SANs. Reload every node with that leaf, its key, and
   still `OLD + NEW`.
3. **Drop the old CA.** Reload every node with its `NEW` leaf, its key, and
   the bundle `NEW` alone. In a mode that consults CRLs, leave `OLD`'s CRL
   block in the file and keep it fresh: have `OLD` sign a new CRL before the
   current one's `NextUpdate` and write it into the file as before. The
   running node still verifies `OLD`'s CRL with the issuer it retained for
   the connections it admitted under `OLD`, and an expired `OLD` CRL marks
   the whole CRL set stale, which under enforcement refuses every new
   handshake and also closes live connections.
   **Do not restart a node between step 3 and step 4**: a restarted node has only
   the `NEW` bundle and no retained `OLD` issuer, so it cannot verify `OLD`'s
   CRL, rejects the file, marks the whole CRL set stale, and under
   enforcement refuses healthy `NEW` peers.
4. **Remove the old CRL** (modes that consult CRLs only). Let established
   connections cycle as they normally do: a connection made before step 3
   keeps working until it reconnects, and reconnects under `NEW`. Once the
   connections admitted under `OLD` have drained, replace the CRL file
   atomically with one that holds only `NEW`'s block: write the new file in
   the same directory and rename it over the old path, so the poll never
   reads a partial file. Wait for the node's next CRL poll to log
   `CRL reloaded` for that path, with no `CRL reload failed` after it, before
   restarting the node or moving on. A connection still admitted under `OLD`
   at that point loses its `OLD` CRL coverage and is closed by the next
   30-second sweep (`ErrNoCRLForIssuer`); its peer reconnects with its `NEW`
   leaf. Only after this reload succeeds is a restart with the `NEW`-only
   bundle safe.

In a mode that consults no CRLs, the rollover ends at step 3: let established
connections cycle as they normally do, and every connection authenticates
against `NEW` once it has reconnected. With OCSP, keep the responder answering
for `OLD` until then.

`test/integration/host/ca_rollover_test.go` runs steps 1 to 3 on a live 3-node
shard under continuous proposals, with revocation checking off. It does not
cover the revocation parts of steps 1 and 3, or step 4.

## What fails if a step is skipped or misordered

| Mistake | Result |
|---|---|
| Step 2 on a node before step 1 reached every peer | That node's new leaf is signed by `NEW`, which some peers do not yet trust. Its new connections to those peers are refused in both directions. If that splits enough nodes, the shard loses quorum once old connections drop. |
| Step 3 on a node before step 2 reached every peer | That node no longer trusts `OLD`, but some peers still present `OLD` leaves. Its new connections to them are refused. |
| Restart a node after step 3 with `OLD`'s CRL block still in its CRL file | The restarted node cannot verify `OLD`'s CRL without a retained `OLD` issuer. It rejects the file, marks the whole CRL set stale, and under enforcement refuses every peer, including healthy `NEW` peers. Finish step 4 first. |
| `OLD`'s CRL left to expire between step 3 and step 4 | The expired CRL marks the whole CRL set stale. Under enforcement every new handshake is refused and live connections are closed. If the file expires on enough nodes, the shard loses quorum until a fresh CRL loads. Keep `OLD`'s CRL fresh until step 4 removes it. |
| Step 3 skipped | The rollover is incomplete. Anything signed by `OLD`, including a compromised or retired `OLD`, is still trusted. |
| Leaf re-issued for a new key | The reload is refused (`NodeIdentityChangedError`), and nothing changes. |
| Leaf covering another member's host | The reload is refused (`SharedPeerCertificateError`), and nothing changes. |
| Revocation enabled and the bundle has no CA | The reload is refused (`ErrCACertificateParse`), and nothing changes. |
| Restart a node with files from an earlier step | The node starts with that step's material. That is safe only if the current step is compatible with it, by the same rules as above. Update the files on disk with each reload. |

A refused reload is always safe to retry with corrected material. A
**successful** reload with the wrong bundle cannot be detected locally. It
shows up as refused handshakes in the peer logs, and is fixed by reloading the
previous step's material.
