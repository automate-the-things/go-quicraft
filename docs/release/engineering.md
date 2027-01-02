# The final release candidate

> **Status: REFERENCE** · Scope: what must be true before, at and after the
> final v1.1.0 release candidate, how it is cut, and what `release.yml`
> publishes · Last verified: 2026-12-27

go-quicraft stops at its release candidate: nothing is tagged v1 before
go-trusted-platform is ready. The v1.1.0 conditions are in
[SPEC.md, Release criteria](../SPEC.md#release-criteria).

The first stable version is v1.1.0. `VERSION` is 1.0.0-rc.2, so the final
candidate is v1.1.0-rc.1 or later. `<rc>`
below is its tag. The **Exists** column says whether the proof is in this
repository today; the rows' plans are in [`docs/plans/`](../plans/).

## What is not automated

- The long fault-injection run of item 14. `candidate-evidence.yml` runs it only
  when a person starts it on the candidate's tag, and a person commits the
  record it makes, `docs/testing/rc-evidence/<rc>.md`.
- The linearizability suite under faults (`make ci-fault-linearizability`) on
  the release tag. `release.yml` does not run it; its process-crash gate runs
  only `make test-clusterproof` and `test/durable`.
- The seven green nights (item 6), the issue list (item 8), the benchmark
  comparison (item 16) and everything on go-qrdb's side (items 17 and 18): a
  person checks each one.
- The signature of the tag inside `release.yml`. The Makefile recipe verifies
  the signatures before it pushes; the workflow checks the tag's form, its
  `VERSION` file and its changelog section. It also requires a successful `main` push run of `ci.yml` on the tagged commit
  or, for a release commit pushed with its tag, on the commit it was cut from.
  "What `release.yml` does with the tag" below has the exact rule.

## A. Before the candidate is cut

| # | What must be true | Proof | Exists |
|---|---|---|---|
| 1 | A replica never campaigns with an outdated membership | `make test-raft`; `TestClusterSim_FindsTwoLeadersWithoutTheConfigGate` | yes |
| 2 | A replica that lost its log cannot cost acknowledged writes | `TestLostLog_*` in `make ci-netfault`; `TestRepair_*` in `make test` | only `TestRepair_*` |
| 3 | Log memory is bounded by default, and a full shard recovers | `TestLogMemory_*` in `make test` and in `make ci-integration` | yes |
| 4 | The two-build upgrade test runs in CI, and so does a test for every build tag | `make ci-nextwire`, `make test-upgrade`, `TestEveryBuildTagIsRunByATarget` | yes |
| 5 | The checker runs under live faults | `make ci-fault-linearizability` | yes |
| 5a | A stopped replica continues under another data directory with the same replica ID, and a moved directory started without the call is refused (adds record type `0x10` before formats freeze) | `TestRelocate*` in `make test`, `TestRelocate_KilledAtEveryStep` in `make ci-errfs`, `TestRelocate_ThreeReplicasUnderLoad` in `make ci-integration` | yes |
| 5b | With a peer-verification hook on both sides a cluster elects and replicates; a peer with no proof, a failing proof or a proof from another connection is refused; a build with no hook and rc.2 still form one cluster | `TestPeerProof_*` in `make test`, `TestPeerVerifier_*` in `make ci-integration`; `make test-upgrade` | yes |
| 5c | A log segment that ends before the point its successor names is refused (adds record type `0x11` before formats freeze) | `TestSegmentLink_*` in `make test`, `TestSegmentLink_EveryCrashPointOpens` in `make ci-errfs` | no |
| 6 | The consensus nightly is green 7 nights in a row on `main` | `consensus-nightly.yml` | yes |
| 7 | The scan nightly is green | `nightly.yml`; its failures are dependency updates and scans, and each is landed or refused | yes |
| 8 | No open issue or pull request is major or serious | The issue list | by hand |
| 9 | Every suite passes on one `main` commit | `make ci-full`, `make test-clusterproof`, and the `CI Gate` of that commit; `release.yml` checks the CI run of that commit | yes |
| 10 | The public API is final | `API_BASE=v1.0.0-rc.2 make api-check`, every listed change reviewed | yes |
| 11 | All texts give one rule for formats and upgrades, and every row says what is true | `docs/SPEC.md`, the changelog and the runbooks are read once against the code | by hand |

## B. Cutting it

| # | What must be true | Proof | Exists |
|---|---|---|---|
| 12 | The candidate is signed and tagged, and its wire and disk layouts agree with the previous candidate | `make release-candidate VERSION=<rc>` | yes |
| 13 | Every release gate passes on the tag, the upgrade and process-crash gates included | `release.yml`; the process-crash gate runs `make test-clusterproof` and `test/durable` | yes |

### The recipe

`make release-candidate VERSION=vX.Y.Z-rc.N` runs on a clean `main` that equals
the remote's `main`. `RELEASE_REMOTE` names the remote (default `dev`),
`RELEASE_ALLOWED_SIGNERS` the allowed-signers file, and `CHANGELOG.md` must
already hold a section for the version. The recipe:

0. Checks the version's form, the branch, a clean tree and the local `main`
   against the remote's `main` before any gate runs, and records that commit.
   The record of an earlier run is removed first, before any check, so no
   later run reads it. A failed check writes nothing, and so does a
   `git status` that fails or a version that is more than one line of the
   target's form.
1. Checks the wire version and the on-disk formats against the newest published
   tag that is not an alpha. Both scripts run in a temporary worktree of the
   recorded commit, never the checkout, so an uncommitted or unlanded edit to
   a gate script cannot run.
2. Runs the upgrade test from the previous candidate to this commit
   (`test/upgrade/previous-candidate.sh` picks it and its tag signature is
   verified). Only the tested commit can be released.
3. Writes `VERSION`, pins the root requirement in `contrib/dragonboat/go.mod`,
   and makes one signed commit and three signed tags: `<rc>`,
   `test/performance/<rc>` and `contrib/dragonboat/<rc>`.
4. Verifies the signatures, pushes the commit and the tags in one atomic push,
   and reads them back.

`make release` does the same for a final version, without step 2; the workflow's
`upgrade` job makes that check on the tag. In place of step 2
`scripts/check-rc-evidence.sh` requires a record of a passed long fault run on
the newest candidate's commit, and that only `VERSION`, the changelog and
`docs/` changed since. Step 3 makes every check of step 0
again, because time passes while the gates run. One commit is checked, gated
and released: the upgrade test runs only on the recorded commit, and step 3
writes nothing unless `main` is still that commit, so a `main` that moves while
the gates run, locally or on the remote, stops the release before `VERSION` is
written. A missing record stops it too. The record is one file in the
checkout's git directory, so only one release may run in a checkout at a
time: the release lock, described below, refuses a second one. `make
release` does not run the upgrade test's check of step 3, even with
`REL_UPGRADE_GATE` set in the environment. `make release-alpha` cuts nothing:
it refuses and names `release-on-push.yml`, which publishes every alpha.

One release runs at a time in a clone. A release that is interrupted can leave
its lock, the directory `quicraft-release.lock` in the git directory. The next
one then stops, names the lock and prints the command that removes it. Remove it
only when no release is running.

### How an alpha is published

`release-on-push.yml` starts when a CI run for a push to `main` succeeds. It
tags a commit only after the release gates passed on it:

1. **Plan.** `scripts/release-publish.sh` first finishes an interrupted
   release, if there is one. Then it chooses the version: the highest version
   tag with its patch number raised by one, or the version in `VERSION` when
   that is higher, with the suffix `-alpha`. A release candidate counts neither
   as the highest tag nor as the version in `VERSION`: the alphas go on as
   `v1.0.N-alpha` beside `v1.1.0-rc.N`, and as `v1.1.N-alpha` after `v1.1.0`.
   `make next-alpha-version` prints the version after the highest tag by the
   same rule, without reading `VERSION`. A commit that the highest tag already
   contains gets none, so rerunning its CI run releases nothing. A commit that
   a candidate or a stable tag names or contains gets none either, also when its
   CI run ends after that tag. A commit that
   changes only `.md` files and `docs/` gets none of its own: the job then looks
   for the newest commit with code since the highest tag and takes the first
   commit from there on that has a CI run on `main`, if that run is green.
   Otherwise it releases nothing.
2. **Gates.** `release-gates.yml` runs every release gate on that commit.
3. **Build.** The job builds and scans the assets and the images, and pushes
   each image as `sha-<commit>`, not under the version. It hands on the
   unsigned assets with their `SHA256SUMS`, and the SHA-256 digest of that file
   as a job output.
4. **Sign.** The job checks the assets against that digest and signs each SBOM
   with `ssh-keygen`. It signs nothing when the SBOMs are not exactly the ones
   `RELEASE_SBOMS` in the workflow names; a new module or image adds its SBOM
   to that list in both workflows. It is the only job in the `release` environment and the
   only one that can read the signing key. It has no checkout, runs no code of
   the repository, and its token has no permission.
5. **Publish.** The job checks the assets against the digest, and the SBOMs and
   signatures against the commit: the complete set, each signed by a key of the
   release trust anchor that is also the published signer. It adds the
   signatures to the assets and to `SHA256SUMS`, makes a draft release and
   checks that it holds every asset. It pushes the three tags, `<tag>`, `test/performance/<tag>` and
   `contrib/dragonboat/<tag>`, in one atomic push. It then adds the version tag
   to the images and makes the release public, as a prerelease.

The workflow makes the tags, and they are not signed. `VERSION` and
`CHANGELOG.md` do not change. The release notes name the commit and list the
commits since the version tag before it.

**A failed gate uses no number.** A run that fails before the tags are pushed
leaves no tag, and the next green commit gets the same number. A draft it left
is deleted and made again under that number. The workflow reports a failed
release as an issue. The tags made before this order, from `v1.0.34-alpha` on,
have no release where their gates failed after the tag was made. They stay as
they are: no tag is moved or deleted.

**The random fuzz search is a release gate.** For each package with a fuzz
target, the gate runs the seeds and the committed corpus, then a short random
search (`make ci-fuzz-mutation`). CI on a push to `main` runs no fuzz
target, so a green `main` can still meet a red gate. The finding is fixed, and
the next green commit is released. The other fuzz runs gate no release: the
weekly and manual runs of `ci.yml` replay the seeds and the corpus
(`fuzz-seeds`), `consensus-nightly.yml` searches `pkg/internal/raft`,
`pkg/internal/session` and `pkg/internal/engine` for longer every night, and
`fuzz.yml` and `batch.yml` search when started by hand.

**Nobody approves an automatic alpha.** The owner approved the publishes of
green pushes as a whole. A candidate or a final version is cut only on the
owner's word.

**Commits between two releases share the next number.** One release runs at a
time and one waits. A newer green commit replaces the one that waits, so a
commit that arrives while a release runs may get no version of its own; the
next release contains it.

**An interrupted release is finished by the next run.** When a run dies after
its tags are pushed, its checked draft is still there. The next run compares
the tags on the remote with the tagged commit, tags the images and publishes
the draft, without running a gate or a build again. It then plans its own
commit. Two cases differ:

- The draft was deleted. The next run gates and builds the tagged commit again
  under its existing tags. The new commit gets no version in that run; the next
  release contains it.
- A higher alpha or stable version tag was pushed in between. The workflow
  looks only at the highest tag that is not a release candidate, so a
  maintainer publishes the older draft by hand. A higher candidate tag
  (`-rc.N`) needs no such step: the next run still finishes the draft.

### What `release.yml` does with the tag

`release.yml` is for candidate and final tags. An `-alpha` tag pushed by hand is
refused.

Before the gates, the `validate` job requires
a successful `main` push run of `ci.yml` on the tagged commit or, for a release
commit pushed with its tag, on the commit it was cut from. If the latest
completed run on the tagged commit itself did not
succeed, the tag is refused whatever its parent's result. The parent counts only
when it is on `main` and the release commit changes nothing but `VERSION` and
the go-quicraft require line of `contrib/dragonboat/go.mod`, both to the tag's
version.

The gates are in `release-gates.yml`, which `release.yml` and
`release-on-push.yml` both call. They are lint, security, trivy,
integration, netfault, errfs, mixed wire
versions, upgrade, process-crash, FIPS, fuzz, the nested modules and
`contrib/dragonboat`, and the race suite with a 91% coverage
floor.

`release.yml` then publishes the tag in three jobs, with the steps an alpha
uses:

1. **`release-build`** builds the archives and the images, scans the images, and
   generates a CycloneDX JSON SBOM for each source module and each image. It
   pushes each image as `sha-<commit>`, not under the version. It hands on the
   unsigned assets with their `SHA256SUMS`, the SHA-256 digest of that file, and
   the scanned image ID and pushed digest of each image. It runs the
   repository's build code in no environment, so it can read no signing key.
2. **`sign`** checks the assets against that digest and signs each SBOM with
   `ssh-keygen`, or nothing when the SBOMs are not exactly the ones
   `RELEASE_SBOMS` names. It is the only job in the `release` environment and the only
   one that can read the signing key. It has no checkout, runs no code of the
   repository, and its token has no permission.
3. **`release`** checks the assets against the digest, and the SBOMs and
   signatures against the approved commit: the complete set, each signed by a
   key of the release trust anchor that is also the published signer. Only then
   does it put the version tag on each image, by its digest and after a check
   that the digest is the scanned image, and make the GitHub release. It runs in
   no environment.

`release.yml` and `release-on-push.yml` share the `release` Actions environment.
A rule on that environment must allow the `main` branch, because
`release-on-push.yml` runs there, and the release tags. The release
owner provisions the environment secret `RELEASE_SIGNING_KEY` with the release
private key and the environment variable `RELEASE_SBOM_ALLOWED_SIGNERS` with
the corresponding public allowed-signers line, using principal
`go-quicraft-release`. That line has exactly three fields (principal, key type,
key); a trailing key comment fails publication. The signing key must also be authorized by the
canonical Git release trust anchor, `.release-allowed-signers` in the
approved commit. The tracked anchor takes precedence when present. A public
source export that does not track it needs the variable
`RELEASE_ALLOWED_SIGNERS` with the contents of the same allowed-signers file
used for the maintainer's Git release. It must be a repository or organization
variable: the jobs that verify are in no environment and read a variable of the
`release` environment as empty. A missing verifier or a missing or untrusted key
fails publication before a version tag or a release is made.

The GitHub release holds:

| Asset | Signed |
|---|---|
| `go-quicraft-linux-amd64.a`, `go-quicraft-linux-arm64.a` | no |
| `SHA256SUMS`, over every other asset | no |
| one `.cdx.json` per source module, and one each for the `toolchain` and `integration` images | yes, a `.cdx.json.sig` beside each |
| `sbom-allowed-signers` | no; compare its key as described below |

The images go to `ghcr.io/<owner>/<repository>/toolchain:<tag>` and
`integration:<tag>`, after a vulnerability scan and a scan of their history. An
alpha, beta or rc tag is published as a prerelease.

### Verify an SBOM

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
SBOMs. To check the archives and the SBOMs you downloaded against
`SHA256SUMS`, use `sha256sum --check --ignore-missing SHA256SUMS`.

The registry at times denies the first push of a new package, so each image push
is tried up to four times, 30 seconds apart. `release.yml` tries each version tag
in the same way, with the release tag checked again before every attempt. The
module paths are encoded in the asset names. On a clean
checkout, `make integration-test-sbom` exercises SBOM generation for the
actual modules and signature verification with a temporary test key.

### Find the source of a program in an image

`toolchain.cdx.json` and `integration.cdx.json` hold the source address of
every GPL and LGPL program and library in the two images, at the exact version
the image holds, as an external reference of the type `source-distribution`:

- an Alpine package: its directory in Alpine's `aports` repository at the
  commit it was built from. The `APKBUILD` file there names the upstream
  archive with its checksum, and the patches lie beside it;
- a program built with Go: the archive of its main module on the public module
  proxy. Every such program has the address, whatever its licence. The
  programs of the Go distribution itself have none: they are not under the GPL
  or the LGPL.

To print name, version and address:

```sh
jq -r '.components[] | . as $c | .externalReferences[]?
  | select(.type == "source-distribution") | [$c.name, $c.version, .url] | @tsv' \
  toolchain.cdx.json integration.cdx.json
```

`scripts/release-sbom.py image` adds the addresses in the step "Scan and
inventory release images" of both release workflows. An Alpine package counts
as GPL or LGPL when the scanner's inventory or the image's own package database
(`/lib/apk/db/installed`) says so. A GPL or LGPL component that the command can
give no address stops the release before the push, and so does an Alpine package
that is missing from one of the two records or has no licence there.

## C. On the candidate's own commit

| # | What must be true | Proof | Exists |
|---|---|---|---|
| 14 | The long fault-injection run passes: 60 machine-hours, different seeds, no violation and no "unknown" | `candidate-evidence.yml`, started by hand on `<rc>`: `make candidate-evidence` as 12 jobs of 5 hours, joined into `docs/testing/rc-evidence/<rc>.md` ([testing](../testing/infrastructure.md#release-candidate-evidence)) | yes |
| 15 | A cluster upgrades from rc.2 to `<rc>` on its own data, under load, with and without encryption | The `upgrade` job of `release-gates.yml`, which `release.yml` calls; `make test-upgrade` on the tag | yes |
| 16 | It is no slower than rc.2 on the append, commit and apply paths | `make bench-compare BASELINE=v1.0.0-rc.2` on a quiet machine, with benchstat. A loss above 5% is explained or fixed | yes |
| 17 | go-qrdb is green on it | In go-qrdb, on a branch that requires `<rc>`: `make build`, `make lint`, `make test`, `make integration-test`, `make integration-test-features` | in go-qrdb |
| 18 | go-qrdb runs on it in staging for 7 days without a Raft fault, with one node replaced and one upgrade from its current release | go-qrdb's staging record; no shard failure, no lost write, no unexplained election | in go-qrdb |

When C passes, the candidate is final.

**If an item in C fails:** fix it on `main`, cut the next candidate and repeat B
and C in full. A fix is never carried on old evidence.

Move go-qrdb to rc.2 before the candidate exists, so that only the last step of
item 17 needs `<rc>`.

The final candidate should already require a public go-enclave release (item 19).
Moving to one later changes `go.mod`, and item 20 then asks for a new candidate
and all of B and C again.

## D. Later, when go-trusted-platform is ready for v1

| # | What must be true | Proof | Exists |
|---|---|---|---|
| 19 | go-enclave has a public release: its types are part of go-quicraft's public API | The release | no |
| 20 | Nothing but `VERSION`, the changelog and `docs/` changed since `<rc>` | `scripts/check-rc-evidence.sh`, run by `make release`. If anything else changed, cut a new candidate and repeat B and C | yes |
| 21 | Formats are frozen from this release | `TestWireLayoutGolden`, and `scripts/check-disk-format.sh`, run by `make release` and `make release-candidate` against the newest release or candidate tag, which is v1.1.0 for the release after it | yes |
| 22 | The owner signs off | Then `make release VERSION=v1.1.0` | by hand |
