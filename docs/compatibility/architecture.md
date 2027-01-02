# Compatibility and upgrades: architecture

> **Status: NORMATIVE** · Scope: go-quicraft, all persisted and wire formats ·
> Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

What this library promises across versions, what it does not, and why. The
policy spans `pkg/proto`, the WAL, `snapshot.meta`, snapshot artifacts and the
sealed root key, so it has its own folder rather than a section in each
feature. Each feature's `api.md` summarises its own surface under "Versioning
and deprecation" and points here.

| Document | Holds |
|---|---|
| this file | the stability guarantee, the pinning policy, the policy from v1.1.0, the identity requirement, rejected alternatives |
| [engineering.md](engineering.md) | every version discriminator, its byte layout, its check and its error; the payload-type ladder; tests |
| [api.md](api.md) | the interface requirements an embedder's own types must meet, and the error values each check returns |
| [user.md](user.md) | the upgrade path, upgrade notes for every release, bootstrapping a cluster with identities |

There is no `cli.md`: go-quicraft is a library and ships no binaries, and
nothing in it migrates or inspects a data directory, so there is no upgrade verb
to document.

Sources: `pkg/proto/constants.go`, `pkg/proto/membership.go`,
`pkg/internal/transport/frame.go`, `pkg/logdb/waldb/format.go`,
`pkg/logdb/waldb/db.go`, `pkg/logdb/waldb/record.go`,
`pkg/internal/engine/snapshot_meta.go`, `pkg/snapshot_artifact_trailer.go`,
`pkg/host.go`, `pkg/seal/barrier.go`, `CHANGELOG.md`, `VERSION`.

The current release is the one in `VERSION` at the repository root, a release
candidate for the first stable release; this document does not repeat the number, so it cannot go
stale. The first stable release will be 1.1.0, and the next candidate is
1.1.0-rc.1.

## Stability guarantee

go-quicraft has no stable release yet. Before 1.1.0 a minor version may break
anything. The disk and wire guarantees below hold already.

| Surface | Guarantee before 1.1.0 |
|---|---|
| Exported Go API (`pkg`, `pkg/config`, `pkg/sm`, `pkg/seal`, `pkg/logdb`, ...) | None between minor versions. Breaks are listed in the CHANGELOG under BREAKING. |
| Run-time behaviour of an unchanged signature | None between minor versions. A change that compiles but alters what a caller observes is listed under BREAKING too. |
| On-disk formats (WAL chunk framing and records, snapshots, `snapshot.meta`, exported artifacts, sealed root key) | Directories written by v1.0.0-rc.2 or a later candidate are read by the release right after it. Directories written by any earlier build are wiped and re-synced; see [the upgrade path](user.md#upgrade-path). |
| Wire format between nodes | `WireVersion` bumps with every layout change, and each gate reads the closed window `{current, previous}`. Where the data directories carry over, a release is rolled out one node at a time from the release before it and a shard switches through its Raft log ([engineering.md](engineering.md#rolling-upgrade-what-v110-carries)). The upgrade from v1.0.0-rc.1 to v1.0.0-rc.2 wipes every data directory, so it is a whole-cluster cold upgrade ([user.md](user.md#upgrade-path)). Binaries built from different commits before v1.0.0-rc.1 may not interoperate. |
| Alphas (`-alpha` tags) | None: no data carried over, no rolling upgrade. |

There is no long-term-support line. Before 1.1.0 the exported Go API has no
deprecation window and no compatibility shim. Disk formats are different: v1.0.0-rc.2
is the first release whose data directories carry over, and each release after
it also reads the layouts of the release before it
([Format versioning](#format-versioning)). Pin an exact version and upgrade
deliberately.

### Released versions

- An `-alpha` tag is an internal build of a commit that passed CI. The
  `v1.0.N-alpha` tags are published automatically from `main`; `VERSION` and the
  CHANGELOG do not move with them. No alpha is a supported source or target of
  an upgrade that keeps data.
- An `-rc.N` tag is a candidate for staging, not a production release. A newer
  candidate supersedes the older ones.
- A plain `vX.Y.Z` tag, from `v1.1.0`, is a production release.
- Alphas are numbered in the line below the next stable version: `vX.Y.N-alpha`,
  then `vX.(Y+1).0-rc.N` and `vX.(Y+1).0`. The alphas before the first stable
  release are `v1.0.N-alpha`, and they go on under that number while `v1.1.0-rc.N`
  candidates exist. A stable version so sorts above every alpha made before it,
  and Go's version selection never picks an older alpha over it.
- `v1.0.N-alpha` sorts above `v1.0.0-rc.1` and `v1.0.0-rc.2`. Until `v1.1.0` is
  tagged, `@latest` skips every pre-release and picks an
  older 0.x release. Pin the exact version.
- A published tag is never moved or deleted: module versions are immutable, and
  repointing a checksummed tag breaks downstream builds. A tag whose release
  pipeline did not complete (`v0.4.0-alpha`, `v0.5.0-alpha`, `v0.13.0-alpha`,
  `v0.24.1-alpha`) still resolves as a module version; use the release after it.
- A v2+ line takes the `/v2` module path suffix; the release workflow refuses a
  v2+ tag without it.

## Format versioning

<a id="format-versions-are-pinned-until-the-first-production-release"></a>

This is the one statement of the versioning rule for every wire and persisted
format. Every other text links here instead of restating it.

- **The wire version moves with its layout since v1.0.0-rc.1.** A release whose
  diff changes the layout of any type reachable from `MessageBatch` or
  `SnapshotChunk` bumps `proto.WireVersion` and sets `proto.PreviousWireVersion`
  to the value it replaced (see
  [The transport version is a supremum](#the-transport-version-is-a-supremum)).
  `scripts/check-wire-version.sh` refuses a release whose wire layout moved
  while the version did not.
- **The peer-proof frame has its own version.** The frame of the
  peer-verification exchange (`FlagPeerProof`) is no part of `MessageBatch` or
  `SnapshotChunk`, so it does not move `proto.WireVersion`. Its payload starts
  with a proof-version byte (`0x01`); a change to the frame or to one of its two
  TLS exporter labels is a new proof version, and a peer refuses a version it
  does not know (`docs/quic-transport/engineering.md`, "Frame flags"). The
  second version of the exchange has its own version byte in the same frame
  layout (`0x02`, `PeerAuthenticatorVersion`), for a request of up to 65,535
  bytes and an authenticator of up to 262,144. The reader of each version
  refuses the frames of the other.
- **Disk formats were changed in place up to and including v1.0.0-rc.1.**
  Data directories written by v1.0.0-rc.1 or any earlier build are wiped, not
  upgraded. No later build promises to read them, and none refuses them for
  their age: v1.0.0-rc.1 stamped the same version numbers, so an open that
  succeeds proves nothing.
- **From v1.0.0-rc.2 on, the next candidate reads what the last one wrote.**
  No disk layout changes in place: a layout change bumps that format's
  version (its version number, magic or WAL payload-type byte), and the new
  build decodes both the old and the new layout, so each candidate after
  v1.0.0-rc.2, v1.1.0 after the last candidate, and every release after
  v1.1.0 opens the data directories written by the release before it. An
  operator upgrading from the release immediately before
  keeps every node's data directories ([upgrade path](user.md#upgrade-path)). Directories
  written by v1.0.0-rc.2 are the earliest the retention guarantee covers. The
  guarantee is one step: an upgrade that skips a candidate is supported only
  by upgrading through each skipped candidate in turn.
- **The upgrade gate proves the one step, and only where it is promised.**
  Each release after v1.0.0-rc.2 runs the two-build upgrade test
  (`make test-upgrade`) from its base line: the newest earlier
  `vX.Y.Z-rc.N` or `vX.Y.Z` tag from v1.0.0-rc.2 on, never an alpha
  (`test/upgrade/previous-candidate.sh`). An alpha, and a target at or before
  v1.0.0-rc.2, has no base line and the gate passes without the test: the
  alpha line does not support rolling upgrades, and nothing before the wipe
  boundary is upgraded. Any other target with no base line fails.
  `make release-candidate` runs the base line only after its annotated tag
  verifies against the release signers file, builds that verified commit and
  the tested `main` from a pinned clean snapshot under a cleared environment
  (no release credentials), and refuses to tag unless `main` is still the
  commit the test passed on. The upgrade job of `release-gates.yml`, which
  `release.yml` calls, runs the same test again before `release.yml` publishes.
- **The disk gate enforces exactly this rule.** `scripts/check-disk-format.sh`
  compares the golden fixture of every persisted layout
  ([the pinned layouts](engineering.md#pinned-layouts-and-their-golden-fixtures))
  with the last release's. Against a v1.0.0-rc.2 or later tag, a changed
  fixture passes only with both a version bump (a discriminator the gate
  lists for that layout is declared differently than at the tag) and the
  tag's bytes kept beside the new fixture with a test that decodes them
  through the production reader; the gate refuses a change without both, at
  every release, v1.1.0 and later included. Against an earlier tag it
  reports an in-place change and passes, since those directories are wiped.

The persisted version numbers today are 1 for every format except the exported
artifact header, which is 2, and the sealed-state MAC and the sealed root key's
`HKDFVersion`, which are 3. Every decoder refuses a number it does not read.

- Up to and including v1.0.0-rc.1 a disk layout change was made in place: the
  number did not move and the old layout was not read. From v1.0.0-rc.2 a
  layout change moves the number, and the decoder keeps reading the old number
  with the old layout.
- A program that embeds the library or reads its formats is updated to the new
  layout together with it.
- Data that no rule above keeps readable is not migrated: development clusters
  holding it are wiped and re-synced. There is no dual-read path for it and no
  legacy decode case.
- When a layout change must stay detectable, the record's payload-type byte is
  retired and the next free byte allocated. A retired byte is never reallocated,
  so a stale record falls through to the standard `ErrUnknownPayloadType`.
  There are no per-layout constants or per-layout error types: the remedy for
  every stale layout is the same.
- A new message type extends the type range and changes no layout, but the
  release that adds it still bumps `proto.WireVersion` and sets
  `proto.PreviousWireVersion`. A shard sends the type only after its
  [wire switch](#open-questions-for-the-owner) (question 3), and a switch exists
  only between two distinct versions: without the bump, nothing tells a member
  that cannot decode the type from one that can. `scripts/check-wire-version.sh`
  refuses a release whose set of accepted message, entry or config-change types
  changed since the last release without the bump. `LeaderExec`
  (28) and `LeaderExecResp` (29) were added without one, before v1.0.0-rc.1.
- A bump of a persisted version number means a decoder that reads the old
  layout and a supported window that widens rather than moves.

The consequence: **two binaries built from different commits before
v1.0.0-rc.1, or from different unreleased commits, may be mutually unreadable
while both stamp the same version.** Mixing them over the wire or over a data
directory is unsupported, and the failure is a decode or recovery error rather
than a version mismatch that names itself. Outside a supported upgrade, build
every node from the same commit.

The version byte is kept in every format, even while its value does not move,
because it is what makes a bump possible. A format with no in-band
discriminator cannot be superseded, and refusing any value the build does not
read turns a skew into a clean refusal instead of fields read at the wrong
offsets.

### One discriminator per thing it protects

There is no single format version. Each discriminator is scoped to what it
protects, so a transport-only change never makes a node unable to replay its own
log. [engineering.md](engineering.md#version-discriminators) lists all of them.

### The transport version is a supremum

`Membership` is embedded in `Snapshot`, in `Message`, in `MessageBatch`, and
directly in `SnapshotChunk`. A `Membership` layout change therefore alters the
transport bytes.

> **From v1.0.0-rc.1 onward:** every release that changes the layout of any
> type reachable from `MessageBatch` or `SnapshotChunk`, including the embedded
> persisted ones, bumps `proto.WireVersion` and sets `PreviousWireVersion` to
> the value it replaced. The transport pin ends there.

### The wire window and its refusal

A build accepts a closed window of two wire versions, `{current, previous}`
(`proto.WireWindow`). Consumers read it with `proto.DefaultWireWindow()` at
compile time or `Host.WireWindow()` on a running host. A peer is
interoperable when its batch's `BinVer` is in the window and its `MaxBinVer`,
the highest version it reads, is at least the window's previous.

The transport refuses a frame or batch outside the window before it is
decoded. The Raft layer repeats the check after the sender is authorized:
every message of a batch from a peer outside the window is dropped before it
reaches the shard inbox, the raft step, elections or the leader-exec router.
The refusal is a `*WireVersionMismatchError` naming the shard, the sender,
the peer's `BinVer` and `MaxBinVer` and this host's window;
`errors.Is(err, proto.ErrUnsupportedVersion)` holds. It is logged once per
`(shard, sender)` each time the peer's values change, not per batch. A peer
that comes back inside the window is accepted with no restart.

`pkg/proto/testdata/wire_layout.golden` records a fingerprint of the wire
layout with the `WireVersion` it was taken at. `TestWireLayoutGolden` fails
when the layout moves without regenerating it, and
`scripts/check-wire-version.sh`, run by `make release-candidate` and
`make release` against the newest non-alpha release tag, fails when the
fingerprint moved and `WireVersion` did not.

The relation is `>=`, not `==`: a transport-only change leaves persisted bytes
alone. The two constants stay separate and neither is derived from the other,
because deriving the persisted version from the wire version would change the
byte every replica expects at log index 1 on the first transport-only bump. The
compile-time guard and the test that hold this are in
[engineering.md](engineering.md#the-supremum-is-enforced-at-compile-time).

## From v1.1.0

This policy binds from the `v1.1.0` tag on; the project owner has acknowledged
it. The [format versioning](#format-versioning) rules bind already.

### Semantic versioning from 1.1.0

| Bump | Before 1.1.0 | From 1.1.0 |
|---|---|---|
| PATCH | Bug fix, no API change | Bug fix |
| MINOR | Added API or a breaking change | Added API, backward compatible |
| MAJOR | Not used | Breaking change. The module path gains `/vN` and every consumer's imports change, so it is taken deliberately. |

A breaking change is an exported identifier removed or renamed, a signature
changed, an observable run-time behaviour changed, or an on-disk or wire layout
changed outside the windows of [questions 2 and
3](#open-questions-for-the-owner). A published tag is never moved or deleted,
and a consumer's pinned version never decreases.

### The breaking-change protocol, bottom-up

A breaking change travels from this module to the modules that depend on it, in
dependency order:

1. Land it here with a CHANGELOG entry carrying `BREAKING:` in its heading
   (`### Changed — BREAKING: …`), with `go build ./...` and `go test ./...`
   green.
2. Tag go-quicraft.
3. Walk up through every known consumer: at each layer bump the pin, adapt,
   verify build and tests, then move up. Never skip a layer, and never pin a
   consumer to a version its own dependency lacks.
4. Verify again at the top of the walk.
5. Update the documents the change falsifies, in the same change.
6. Never merge a partial walk. If a layer cannot be updated, stop and report the
   gap.

### Format versions start moving

The rules of [Format versioning](#format-versioning) apply to every release
candidate as well as to every stable release. A release that changes the wire
layout bumps `proto.WireVersion` under the
[supremum rule](#the-transport-version-is-a-supremum), sets
`PreviousWireVersion` to the value it replaced, and keeps that value in its read
window; a release candidate never ships a changed wire layout under an unchanged
wire version. The constants this governs are those in
[engineering.md](engineering.md#version-discriminators): `proto.WireVersion`,
`transport.WireVersion`, the `Membership` section version and `waldb`
`membershipSectionVersion`, `walFormatVersion` (the `WALFORMAT` marker),
`snapshotMetaVersion`, `snapshotArtifactVersion`, and the sealed root key
versions and `sealedStateMACVersion`. A disk discriminator moves only under the
disk rule: the new build reads the old layout. Every bump of any of them needs
the project owner's approval, asked for and granted each time.

### Migration discipline

Wipe and re-sync is an answer only for directories no rule covers. For a
released layout it is not: a release reads the layout of the release before it,
under the rules of questions 2 to 5.

### What does not change

- All transport is QUIC. There is no TCP fallback before or after 1.1.0.
- Node identities stay mandatory on every host with a transport
  ([Node identities are mandatory](#node-identities-are-mandatory)).
- One discriminator per thing it protects; the persisted `Membership` version
  is never derived from `proto.WireVersion`.
- Every decoder fails closed on a layout it does not read.

<a id="open-questions-for-the-owner"></a>

### Policy by question

1. **How does a break ship?** As a MAJOR under a new `/vN` module path, and
   every layer of the walk changes its imports. A format bump that keeps the
   read window of question 2 and the upgrade window of question 3 is not a break
   and ships as MINOR; one that drops either window is MAJOR. One exception: a
   security fix may break a public surface within a MAJOR, only when no
   compatible fix exists. The project owner approves each case, and the release
   notes name the break, the reason and what to use instead. An approved break
   must be an entry of the list of approved breaks, with the surface, the exact
   change, the release, the reason, what to use instead and the reference of
   the approval. A gate accepts exactly that change. Until its release an entry that
   matches no difference fails the build; then it stays in the list as the
   record, for the gates that compare with older releases. The project owner
   approves each entry, and regenerating a golden file accepts no break. The list is slice 7
   of [plan 1720](../plans/1720.md). *Why:* the
   [Go modules reference](https://go.dev/ref/mod) requires packages with one
   import path to stay backward compatible, and a `/vN` suffix from v2.
2. **How many prior layouts does a release read?** Exactly one prior MINOR: a
   release `N.M.x` reads every layout that `N.(M-1)` wrote, and nothing older.
   It writes only its own layouts, subject to question 3's switch. A MAJOR may
   drop the window and says so under BREAKING. Data older than the window
   upgrades by stepping through each MINOR in turn, or is re-synced from
   upgraded peers. Each decoder gates on a closed set of two values, current and
   previous, and refuses everything else. *Why:* one prior version is the
   smallest window that makes a rolling upgrade possible, and every extra
   version is a decoder that has to stay correct for data nobody writes.
3. **Can a cluster run two versions?** Only during a rolling upgrade across one
   MINOR, by a fixed window and never by negotiation. A release `N.M` accepts
   its own wire version and `N.(M-1)`'s. It keeps sending the previous version,
   and writing the previous persisted layouts, until a switch is committed
   through the Raft log once every member runs `N.M`. A new message type is sent
   only after that switch. The switch never goes back. Across a MAJOR there is
   no rolling upgrade unless its CHANGELOG says otherwise. *Why:* a committed
   switch is applied at the same index by every replica and replayed the same
   way after a crash; per-connection negotiation would let a leader send
   different layouts to different followers on a decision that is not in the
   log.
4. **How is data migrated?** In place, by the library, after the switch, and one
   way. The library reads the old layout and writes new records, segments and
   snapshots in the new one. It never rewrites an existing file in place: old
   records age out through compaction and snapshots, so a crash mid-migration
   leaves only layouts the release reads. Re-sync from an upgraded peer stays a
   valid remedy at every version. There is no offline tool. *Why:* a tool would
   be a second product to keep correct, and append-only migration reuses the
   WAL's crash safety.
5. **Is a downgrade supported?** Only to the previous MINOR, and only before the
   switch is committed: until then no new layout has been written, so a node can
   go back to the release it was upgraded from. After the switch, restore a
   backup or re-sync. *Why:* the switch is a point every replica agrees on, and
   a reverse migration is code nobody runs in normal operation.
6. **Is there a deprecation window?** Yes. A name is marked with a
   `// Deprecated:` comment naming its replacement in a MINOR release at least
   two MINOR releases before the MAJOR that removes it, and the CHANGELOG lists it
   under `### Deprecated`. The name stays for the rest of that MAJOR line. A
   deprecation never removes a capability without a replacement.
7. **How does a WAL record layout change?** It allocates the next free
   payload-type byte. The old byte is still decoded for the window of question
   2, then retired: left unallocated and never reused, so a stale record falls
   through to `ErrUnknownPayloadType`. `walFormatVersion` moves only when the
   chunk or segment framing changes. *Why:* a record change bumping the framing
   version would put every record type behind one switch.
8. **Which event starts this policy?** The `v1.1.0` tag. A plain `vX.Y.Z` is
   always production; every `-rc.N` and `-alpha` before it is a pre-release. A
   release candidate may still change or break the exported Go API; between
   candidates the disk and wire formats follow
   [Format versioning](#format-versioning).
9. **What if a draft standard a surface follows changes?** The new form is added
   beside the old one, and both are written and tested until the old one may go.

## Node identities are mandatory

`msg.From`, the replica ID Raft counts toward quorum, travels in-band and is
not authenticated by mTLS. Committed membership therefore records a node
identity per replica, and it is the only thing the receive path checks. The
identity is `sha256(leaf.RawSubjectPublicKeyInfo)`, rendered `spki:<hex>`: a
hash of the node's public key, unchanged by certificate renewal on the same
keypair.

On every host with a transport, identities are required at admission:

- `StartShard(join=false)` on a first start requires `Config.MemberIdentities` to
  name every member (`*InvalidMemberError` naming the replica), with this host's
  own entry equal to its `NodeIdentity()`, no identity bound to two replicas,
  and no entry for replica 0.
- `StartShard(join=true)` on a first start requires at least one replica other
  than itself: normally an entry in `Config.MemberIdentities`, the **anchor**,
  which names the replicas the joiner accepts its bootstrap snapshot from, each
  bound to the identity its connection must present. The snapshot's own
  membership is not trusted for this. On any start, entries beyond the members
  map form the operator anchor the receive gate consults for a sender no held
  configuration names, which is how a replica that was down while a member was
  added and elected learns who leads.
- `RequestAddNode`, `RequestAddObserver` and `RequestAddWitness` return
  `ErrMemberIdentityRequired` unless the configuration already holds an identity
  for the replica; use the `*WithIdentity` forms. The leader's propose-time
  validator enforces the same rule (`config.Config.RequireMemberIdentities`,
  which the Host sets on every shard behind a transport).
- `ImportSnapshot` refuses a configuration with an identity-less active member;
  a `WithImportMembership` rewrite supplies identities through
  `WithImportMemberIdentities`.
- A member with no committed identity has every message dropped (reason
  `missing_identity`). There is no option to make identities optional.

A host started `WithoutTransport()` has no wire boundary and none of this
applies.

Consequences an operator plans for:

1. A wildcard certificate no longer lets its holder assert another member's
   `msg.From` or bootstrap a joining replica.
2. A member can move to a new address and keep its votes and acks counted
   without a config change.
3. An inbound connection whose certificate also covers this node's own host is
   refused at the transport, except from peers on the same machine or loopback.
   **A cluster running one wildcard or shared-SAN certificate across distinct
   hosts will stop connecting.** Every host needs its own keypair; two hosts
   sharing one share an identity, and the membership validator refuses to
   commit an identity twice (`ErrDuplicateMemberIdentity`).

The procedure is in [user.md](user.md#bootstrapping-and-growing-a-cluster).

## Rejected alternatives

| Alternative | Why not |
|---|---|
| Bump a version number on every layout change before v1.0.0-rc.2 | v1 would ship at an arbitrary high version recording layout churn no deployment ever depended on. |
| A migration or dual-read path for each old layout | Outside the [one-step rule](#format-versioning) no pre-release data is promised to stay readable, and every migration is code that has to stay correct for a layout nobody runs. Wipe and re-sync is the one remedy. |
| A named constant or error type per retired layout | A maintenance burden with no payoff, since every stale layout has the same remedy. One standard error (`ErrUnknownPayloadType`) is the whole contract. |
| One format version for everything | A transport-only change would make a node unable to replay its own log. |
| Deriving the persisted `Membership` version from `proto.WireVersion` | The first transport-only bump would change the byte every replica expects at log index 1. |
| Binding a member by address instead of by key | A wildcard or multi-SAN certificate covers every member's address, two replica IDs at one address give one host two votes, and a member that moves address loses its votes until a config change commits, which cannot happen during quorum loss. |
| Learning a peer's identity from its own connection | It would let a holder of a promiscuous certificate register itself as any replica. |

## What this does not do

- No rolling upgrade across a boundary where the data directories do not
  carry over: up to and including the upgrade from v1.0.0-rc.1 to
  v1.0.0-rc.2, a new node and an old node never exchange traffic, and the
  upgrade is a whole-cluster wipe and restore. From v1.0.0-rc.2, an upgrade to
  the release right after the running one may be rolled out one node at a
  time ([Stability guarantee](#stability-guarantee)). Which data a new build
  reads is [Format versioning](#format-versioning).
- No downgrade at any boundary before v1.1.0; from then, only what
  [question 5](#open-questions-for-the-owner) allows.
- No migration of a data directory by a tool. `waldb.Reencrypt` changes the
  barrier a WAL is encrypted under; it is not a format migration.
- No deprecation window before v1.1.0: a removed name is gone in the release
  that removes it.

## Cross-references

- [Deployment](../multi-group-host/user.md): configuration, directory layout, disaster recovery
- [Lifecycle](../multi-group-host/engineering.md): startup, crash recovery, WAL replay, shutdown
- [Wire format](../wire-protocol/engineering.md): byte-level layouts of every proto type
- [WAL persistence](../log-storage/engineering.md): segment and chunk framing, the `WALFORMAT` marker
- [Encryption](../seal-barrier/architecture.md): barrier, epochs, sealed root key, AAD binding
- [Membership changes](../membership-changes/user.md): node identities in practice
- [API reference](../multi-group-host/api.md): exported surface and error types
