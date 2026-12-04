# P2P control plane: go-quicraft

> **Status: PROPOSED** · Scope: go-quicraft's part of the P2P control plane:
> the proposed `fault-model` and `formal-model` rows, built on the shipped
> `compatibility` and `membership-changes` rows · Last verified: 2026-12-04
> This page is design only. No SPEC.md row exists for `fault-model` or
> `formal-model` yet; the rows are added in a separate change.

The P2P control plane runs go-qrdb cells whose operators are assumed hostile
to availability: an operator may stop a node, wipe it, restore an old copy of
its disk or starve it of resources. go-quicraft is the consensus engine under
every cell, so it has to say which of those faults it survives, which it only
detects, and why the membership protocol stays safe through them. Two proposed
rows carry that:

- **`fault-model`**: the stated fault model of a go-quicraft group, disk
  rollback included, and the behaviour the library guarantees under each fault.
- **`formal-model`**: a formal model of membership change, checked, that states
  the safety properties the `membership-changes` row relies on.

Both build on the shipped `compatibility` row (from v1.0.0 a build accepts the
current and the previous wire version) and the shipped `membership-changes`
row (one change at a time, applied on commit, members bound to a node
identity).

## Ownership

The P2P control plane is built bottom-up across seven repositories: go-frost,
go-quicraft, go-qrdb, go-xkms, go-quicbaas, trusted-firmware,
go-trusted-platform. Each owns its own share and documents it in its own
repository.

### What go-quicraft owns

| Piece | What it means here | Where it lives today |
|---|---|---|
| The fault model (`fault-model`, proposed) | The list of faults a group is built to tolerate, the ones it detects and refuses, and the ones out of scope, each with the guarantee that holds | partly stated across `log-storage`, `durable-by-default` and `raft-consensus`; never in one place |
| Disk rollback detection (part of `fault-model`) | A replica that restarts on an older, internally consistent copy of its data directory notices, and refuses to vote or acknowledge until it is safe | not provided: WAL recovery proves a directory is internally consistent, not that it is the newest one the replica wrote |
| The membership-change model (`formal-model`, proposed) | A formal model of one-at-a-time change, applied on commit, with the `configChangeIndex` replay guard, witnesses in the voting set, identity binding and replica retirement; the properties it proves; the check that runs it | not provided |
| Membership changes (`membership-changes`, shipped) | the protocol the model describes | `pkg/membership.go`, `pkg/internal/raft`, `pkg/proto` |
| The wire window (`compatibility`, shipped) | `{current, previous}` wire versions from v1.0.0, so a cell upgrades one node at a time | `proto.WireVersion`, `PreviousWireVersion` |

The guarantee go-quicraft states is about safety: no two leaders in one term,
and no acknowledged write lost, for any sequence of the faults the model lists.
It does not promise availability under a hostile operator; how much
availability a cell keeps is an open question below.

### What go-quicraft does not own

| Concern | Owner |
|---|---|
| Peer discovery, cluster formation, the member map handed to `StartShard` | go-qrdb |
| Shamir custody, the unseal ceremony, recovery and rekey | go-qrdb |
| Records, tenants and their isolation; the cell itself | go-qrdb |
| Hardware and cloud sealing strategies | go-xkms |
| Re-exporting the control-plane surface to the layers above | go-quicbaas |
| Consuming the control plane as a product | go-trusted-platform |
| go-frost's and trusted-firmware's shares | stated in their own repositories; not described here |
| Certificate issuance and rotation behind the node identity | not this library: identity is a pin over a certificate someone else issued |

go-quicraft is embedded by go-qrdb only. Every layer above go-qrdb reaches the
fault model and the membership guarantees through go-qrdb's SDK, never by
importing go-quicraft.

## The seam on both sides

Each row below is provided here and reaches the top of the stack through two
SDK edges: go-qrdb embeds go-quicraft and re-exports it, go-quicbaas re-exports
go-qrdb's surface, and go-trusted-platform consumes it. The rows in the other
repositories do not exist yet; where their names are not known the table says
so rather than inventing them.

### `fault-model` (new)

| Side | Row | What crosses the seam |
|---|---|---|
| Provider (go-quicraft) | `fault-model` | the fault table; a typed refusal when a replica detects that its data directory was rolled back; the detection state in the value `Host.HealthCheck()` returns |
| Embedder (go-qrdb) | to be named in Pass 2 | the refusal and health state, re-exported under go-qrdb's SDK; what a cell does with a rolled-back node (repair from peers or wipe and rejoin) |
| Re-export (go-quicbaas) | to be named in Pass 2 | the same, re-exported |
| Consumer (go-trusted-platform) | to be named in Pass 2 | the stated fault model, quoted as a product guarantee; the operator signal for a rolled-back node |

### `formal-model` (new)

| Side | Row | What crosses the seam |
|---|---|---|
| Provider (go-quicraft) | `formal-model` | the model, the properties it states, and the check that runs it; no runtime surface |
| Embedder (go-qrdb) | to be named in Pass 2 | the properties go-qrdb relies on when it forms a cell and changes its members (one change at a time, each change named by the configuration index it follows) |
| Re-export (go-quicbaas) | to be named in Pass 2 | none expected beyond citing the provider row; to be confirmed in Pass 2 |
| Consumer (go-trusted-platform) | to be named in Pass 2 | the properties, quoted as a product guarantee |

### `compatibility` (shipped; change only if rollback detection persists new state)

| Side | Row | What crosses the seam |
|---|---|---|
| Provider (go-quicraft) | `compatibility` | unchanged policy: `{current, previous}` wire versions from v1.0.0. If rollback detection adds persisted state, that state gets its own discriminator under this row's rules |
| Embedder (go-qrdb) | to be named in Pass 2 | the upgrade order for a cell, one node at a time inside the wire window |
| Re-export (go-quicbaas) | to be named in Pass 2 | the same, re-exported |
| Consumer (go-trusted-platform) | to be named in Pass 2 | the supported upgrade path |

### `membership-changes` (shipped; no change proposed)

| Side | Row | What crosses the seam |
|---|---|---|
| Provider (go-quicraft) | `membership-changes` | unchanged: the `RequestAdd*WithIdentity` requests, `RequestRemoveNode`, `*StaleConfigChangeError`, `*ReplicaRetiredError`. A change is proposed only if `formal-model` finds a defect |
| Embedder (go-qrdb) | to be named in Pass 2 | discovery, quorum checks and the member map handed to `StartShard`, all go-qrdb's |
| Re-export (go-quicbaas) | to be named in Pass 2 | the same, re-exported |
| Consumer (go-trusted-platform) | to be named in Pass 2 | adding and removing cell members as a product operation |

## Rejected alternatives

## Prerequisites

## Non-goals

## Open questions for the owner
