# go-quicraft: what must be true for the final release candidate

**go-quicraft stops at its release candidate.** The owner decided that nothing is tagged v1 before go-trusted-platform. This list therefore ends with a proven candidate, and the v1.0.0 tag waits.

`VERSION` is 1.0.0-rc.2, so the final candidate is v1.0.0-rc.3 or later. `<rc>` below is its tag. Commands marked **new** come from the plans in [`docs/plans/`](../plans/).

go-qrdb runs on the candidate in staging for 7 days without a Raft fault (approved).

## A. Before the candidate is cut

| # | What must be true | Proof |
|---|---|---|
| 1 | A replica never campaigns with an outdated membership (#1459) | `make test-raft`; **new** `TestClusterSim_FindsTwoLeadersWithoutTheConfigGate` |
| 2 | A replica that lost its log cannot cost acknowledged writes | **new** `TestLostLog_*` in `make ci-netfault`, **new** `TestRepair_*` in `make ci-errfs` |
| 3 | Log memory is bounded by default, and a full shard recovers | **new** `TestLogMemory_*` in `make ci-integration` |
| 4 | The two-build upgrade test runs in CI, and so does a test for every build tag | **new** `make ci-nextwire`, `make test-upgrade`, `TestEveryBuildTagIsRunByATarget` |
| 5 | The checker runs under live faults | **new** `make ci-fault-linearizability` |
| 5a | A stopped replica continues under another data directory with the same replica ID, and a moved directory started without the call is refused (#1706; adds record type `0x10` before formats freeze) | **new** `TestRelocate*` in `make test`, `TestRelocate_KilledAtEveryStep` in `make ci-errfs`, `TestRelocate_ThreeReplicasUnderLoad` in `make ci-integration` |
| 5b | With a peer-verification hook on both sides a cluster elects and replicates; a peer with no proof, a failing proof or a proof from another connection is refused; a build with no hook and rc.2 still form one cluster (#1712) | **new** `TestPeerProof_*` in `make test`, `TestPeerVerifier_*` in `make ci-integration`; `make test-upgrade` |
| 6 | The new nightly is green 7 nights in a row on `main` | **new** workflow `consensus-nightly.yml` |
| 7 | The existing nightly is green | Issue #1454 closes by itself. Its failures are dependency updates and scans: land or refuse #1455, #1456 and #1457 first |
| 8 | No open issue or pull request is major or serious | The issue list. #1451 (threat model) is merged |
| 9 | Every suite passes on one `main` commit | `make ci-full`, `make test-clusterproof`, and the CI Gate of that commit |
| 10 | The public API is final | `make api-check` against rc.2, every listed change reviewed |
| 11 | All texts give one rule for formats and upgrades, and every row says what is true | `rolling-upgrade-proof` slice 5 is merged; `docs/SPEC.md`, the changelog and the runbooks are read once against the code |

## B. Cutting it

| # | What must be true | Proof |
|---|---|---|
| 12 | The candidate is signed and tagged, and its wire and disk layouts agree with rc.2 | `make release-candidate VERSION=<rc>`, with **new** `scripts/check-disk-format.sh v1.0.0-rc.2` |
| 13 | Every release gate passes on the tag | `release.yml`, with the new upgrade and clusterproof gates. Clusterproof is not in it today |

The build job builds each released source module and uploads its unsigned
CycloneDX JSON SBOM to the workflow run. A separate publish job in the
`release` Actions environment signs and attaches each SBOM and detached SSH
signature to the GitHub release. Configure that environment to require
release-owner approval and to allow only protected release tags. The release
owner provisions the environment secret `RELEASE_SIGNING_KEY` with the release
private key and the environment variable `RELEASE_SBOM_ALLOWED_SIGNERS` with
the corresponding public allowed-signers line, using principal
`go-quicraft-release`. That line has exactly three fields (principal, key type,
key); a trailing key comment fails publication. The signing key must also be authorized by the
canonical Git release trust anchor, `.release-allowed-signers` in the
approved commit. For a public source export, the release owner provisions
the environment variable `RELEASE_ALLOWED_SIGNERS` with the contents of
the same allowed-signers file used for the maintainer's Git release.
The tracked anchor takes precedence when present. A missing verifier or
a missing or untrusted key fails publication.

The GitHub release includes the public `sbom-allowed-signers` file as an asset.
Obtain the trusted release-key fingerprint from the release owner independently
of the release download and confirm that the public key in that file matches
it. To verify a downloaded SBOM and its adjacent signature, use:

```sh
ssh-keygen -Y verify -f sbom-allowed-signers \
  -I go-quicraft-release -n go-quicraft-sbom \
  -s root.cdx.json.sig < root.cdx.json
```

The same command applies to each module's `.cdx.json` and `.cdx.json.sig`
asset pair, and to the `toolchain.cdx.json` and `integration.cdx.json` image
SBOMs the publish job builds, scans and signs before it pushes the images. The
module paths are encoded in the asset names. On a clean
checkout, `make integration-test-sbom` exercises SBOM generation for the
actual modules and signature verification with a temporary test key.

## C. On the candidate's own commit

| # | What must be true | Proof |
|---|---|---|
| 14 | The long fault-injection run passes: 60 machine-hours, different seeds, no violation and no "unknown" | **new** workflow `candidate-evidence.yml` on `<rc>`; record in `docs/testing/rc-evidence/<rc>.md` |
| 15 | A cluster upgrades from rc.2 to `<rc>` on its own data, under load, with and without encryption | **new** `make test-upgrade` on the tag |
| 16 | It is no slower than rc.2 on the append, commit and apply paths | `make bench-compare BASELINE=v1.0.0-rc.2` on a quiet machine, with benchstat. A loss above 5% is explained or fixed |
| 17 | go-qrdb is green on it | In go-qrdb, on a branch that requires `<rc>`: `make build`, `make lint`, `make test`, `make integration-test`, `make integration-test-features` |
| 18 | go-qrdb runs on it in staging for 7 days, with one node replaced and one upgrade from its current release | go-qrdb's staging record; no shard failure, no lost write, no unexplained election |

When C passes, the candidate is final and the work on go-quicraft ends.

**If an item in C fails:** fix it on `main`, cut the next candidate and repeat B and C in full. A fix is never carried on old evidence.

**Start item 17 early.** go-qrdb still pins v0.24.3-alpha, and the candidate has breaking API changes since then. Its move to rc.2 can start now, as an issue in go-qrdb; only the last step then needs `<rc>`. That move also covers the new memory defaults, which its guide describes as "no limit".

## D. Later, when go-trusted-platform is ready for v1

Not part of the current work.

| # | What must be true | Proof |
|---|---|---|
| 19 | go-enclave has a public release (`docs/SPEC.md:94`, #427): its types are part of go-quicraft's public API | The release |
| 20 | Nothing but `VERSION`, the changelog and `docs/` changed since `<rc>` | **new** `scripts/check-rc-evidence.sh`, run by `make release`. If anything else changed, cut a new candidate and repeat B and C |
| 21 | Formats are frozen from this release | **new** `TestDiskFormatGate_FrozenFromV1`; `TestWireLayoutGolden` |
| 22 | The owner signs off | Then `make release VERSION=v1.0.0` |

## Order of the work

| Wave | Can run side by side | Waits for |
|---|---|---|
| 1, now | `lost-log-replica` 1; `log-memory-bounds` 1, 2; `rolling-upgrade-proof` 1, 2, 3, 5; `consensus-fault-evidence` 1; `relocate-replica` 1; `peer-verification-hook` 1; go-qrdb's move to rc.2 | nothing |
| 2 | `lost-log-replica` 2, 5; `log-memory-bounds` 3, 4, 5; `consensus-fault-evidence` 2, 3; `rolling-upgrade-proof` 4; `relocate-replica` 2; `peer-verification-hook` 2 | #1459 for `lost-log-replica` 2 and `consensus-fault-evidence` 2 |
| 3 | `lost-log-replica` 3, 4; `consensus-fault-evidence` 4; `relocate-replica` 3; `peer-verification-hook` 3 | wave 2 |
| 4 | `lost-log-replica` 6; `log-memory-bounds` 6; `consensus-fault-evidence` 5 | wave 3 |
| 5 | A6 to A11, then B and C | everything above |

**Files that two slices share** (the second to merge rebases):

| File | Slices |
|---|---|
| `pkg/internal/raft/raft.go` | #1459; `lost-log-replica` 2, 3; `log-memory-bounds` 3 |
| `pkg/host.go` | `lost-log-replica` 1, 4; `log-memory-bounds` 3; `rolling-upgrade-proof` 2; `peer-verification-hook` 3 |
| `pkg/logdb/waldb/db.go` | `lost-log-replica` 1, 5; `log-memory-bounds` 2; `relocate-replica` 1 |
| `pkg/internal/transport/quic.go` | `log-memory-bounds` 5; `consensus-fault-evidence` 1; `peer-verification-hook` 2 |
