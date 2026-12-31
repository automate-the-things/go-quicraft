# Contributing to QuicRaft

QuicRaft is a consensus library that other systems keep their data in, so the
bar for a change is set by what a defect would cost, not by the size of the
diff. This guide covers the workflow and the rules that matter most.

## Before you start

Open an issue first for anything beyond a typo or an obvious bug fix. Protocol
changes, format changes and new public API benefit from a design conversation
before code is written; the constraints below are unusual enough that it
usually saves a rewrite.

Do not report security vulnerabilities in public issues. See
[SECURITY.md](SECURITY.md).

## Setup

You need:

- Go 1.27.5 or later (see `go.mod`), with Go's bin directory
  (`$(go env GOPATH)/bin`) on your `PATH`.
- git, make, curl and a C compiler (the race detector uses cgo).
- [shellcheck](https://www.shellcheck.net/) and `timeout` (GNU coreutils) for
  `make lint-gates`, which `make ci` runs. Install them with your system's
  package manager; `make install-tools` does not.
- Docker, for the containerized integration suite and the devcontainer.

Every module comes from the public Go module proxy.

```sh
git clone https://github.com/jeremyhahn/go-quicraft
cd go-quicraft
make install-tools   # golangci-lint, gosec, govulncheck, trivy, nancy, actionlint
make test
```

`make install-tools` puts golangci-lint, actionlint and trivy in `.tools/bin`,
where the make targets look first, and gosec, govulncheck and nancy in Go's bin
directory. golangci-lint is built with your Go toolchain; after a Go upgrade,
`make install-lint` rebuilds it alone.

The trivy step supports only Linux on x86_64 and arm64. Elsewhere it fails and
`make install-tools` stops there. On such a system, install the version
`TRIVY_VERSION` in `scripts/tool-pins.sh` names yourself and put it on `PATH`,
where the make targets find it, and install the other tools with:

```bash
make install-gosec install-govulncheck install-nancy install-lint install-actionlint
```

`make docker-make` runs the targets in an image that holds all of these tools but
nancy.

`make lint-gates` compares the API with the newest release or candidate tag
reachable from your branch, or with an alpha tag when there is neither.
In a clone without tags it prints a notice and compares nothing, so
fetch them first (`git fetch --tags`).

## Make targets

| Target | What it does |
|---|---|
| `make test` | All unit tests with the race detector |
| `make test-<pkg>` | One package, e.g. `test-raft`, `test-waldb`, `test-seal` |
| `make fmt` | Fails if `gofmt -l` reports any file |
| `make vet` | `go vet ./...` |
| `make lint` | gofmt, `go vet`, then golangci-lint in every module |
| `make lint-gates` | The repository's own gates: actionlint over the workflows, then the API check against the last release or candidate tag |
| `make security` | gosec, govulncheck, `go mod verify`, Trivy |
| `make coverage` | Coverage over `./...`, the total and every package under `pkg/` enforced against `COVER_MIN` (91%) |
| `make coverage-<pkg>` | One package, against the same floor. `make coverage-packages` is an alias of `make coverage` |
| `make coverage-report` | Prints the per-function coverage of the last `make coverage` and writes `build/coverage/total.html`; runs no tests |
| `make ci` | `fmt`, `no-mutants`, `check-tool-versions`, `vet`, `lint`, `lint-gates`, `security`, `build`, `test` |
| `make ci-full` | `ci` plus every nested module, built, vetted and tested natively and built and vetted for five other platforms, the integration, netfault, errfs, mixed-wire-version, fuzz-seed and fuzz-mutation suites, and the FIPS checks |
| `make integration-test` | Multi-node integration suite in Docker |
| `make ci-integration` | The same suite on the host, as CI runs it |
| `make ci-netfault` | Network partitions between live replicas (`quicraft_netfault` tag) |
| `make ci-errfs` | Filesystem fault injection (`quicraft_errfs` tag) |
| `make ci-fuzz-seeds` | Every fuzz target against its seed corpus |
| `make fuzz-all` | Run the fuzzers |
| `make build-fips` / `make verify-fips` | FIPS 140-3 compile check, and the FIPS boundary under `GODEBUG=fips140=only` |
| `make bench` | Benchmarks for every package, one after another |
| `make bench-<pkg>` | Benchmarks for one package |
| `make bench-compare` | Interleaved comparison of the working tree with `origin/main`, with benchstat |
| `make bench-baseline` | Store a baseline of the working tree, or of the revision `BASELINE_REF` names |
| `make remote-<target> REMOTE_HOST=<host>` | Copy the tree without `.git` to another machine and run a target there |

`make ci` runs `go test` with no build tags, so it skips the integration,
fault-injection and fuzz suites. `make ci-full` is the local equivalent of the
CI workflow. Run it before opening a pull request.

The full suite runs under `-race` and starts multi-node QUIC clusters. On a
busy workstation the contention can expire the catch-up timeouts in the
snapshot tests, and those failures look like Raft bugs. If that happens, rerun
the package on an idle machine before you start debugging:

```sh
make remote-test-raft REMOTE_HOST=user@host
```

The remote host needs the Go version `go.mod` names in `~/sdk/go<version>`,
installed with `golang.org/dl`. Before a scanner target, run `make remote-tools
REMOTE_HOST=user@host` once. The copy has no `.git`, so a target that reads the
git repository (`test`, `ci`, `ci-full`) fails there; run those in a clone on
that host.

### Running the suites in the devcontainer

There is one devcontainer image definition, `build/docker/devcontainer/Dockerfile`
(the editor's `.devcontainer/devcontainer.json` builds its `dev` stage: the
toolchain plus gopls, with modules from the baked cache, then the public proxy).
`make docker-shell` opens a shell in the toolchain image with the network on;
like the editor, it fetches modules from the baked cache, then the public proxy.
`make docker-make` builds the toolchain image, copies the checkout into a
container of it and runs one make target there, `ci` unless you name another:

```sh
make docker-make                                   # make ci in the container
make docker-make DOCKER_MAKE_TARGET=test
DOCKER_HOST=ssh://user@bench-host.example make docker-make DOCKER_MAKE_TARGET=ci-full
make docker-clean                                  # remove this checkout's images
```

Building needs the `docker-buildx` plugin. The container has network access,
which the scanners in `make ci` need; `DOCKER_MAKE_NETWORK=none` runs a target
such as `test` offline on the modules baked into the image.

No credentials are needed. If your environment serves modules from a private
host, copy `.devcontainer/.env.example` to `.devcontainer/.env`, `chmod 600` it
and fill in the `GOPRIVATE` and `GIT_CONFIG_*` variables. The image builds
mount the file as a BuildKit secret for `go mod download` and never write it to
a layer. The editor's devcontainer always passes this file, so for the editor
create it even if it stays empty (`touch .devcontainer/.env`).

The copy carries `.git`, because the releasability gate in `make test` reads
the git index. Run it from a regular clone: in a `git
worktree`, `.git` is only a pointer to a path on your machine.

`make docker-make` bind-mounts nothing, so it works against a remote daemon
through `DOCKER_HOST`; `make docker-shell` bind-mounts the checkout. Images are
tagged by a hash of what they are built from, so checkouts that differ do not
overwrite each other's images, and identical ones share them.

## Code style

Follow *Effective Go*, and run `gofmt`. Local conventions:

- Every error a caller might branch on is a package-level sentinel or a typed
  error. `fmt.Errorf` is only used to wrap one with `%w`.
- Getters have no `Get` prefix: field `owner` gets `Owner()` and `SetOwner()`.
  `Host` follows the rule too (`ShardMembership`, `LeaderID`, `NoOPSession`);
  only `contrib/dragonboat` keeps Dragonboat's `Get`-prefixed names.
- Keep interfaces small and name them for what they do.
- Make the zero value useful. Where zero must mean "unset" rather than "off",
  use a pointer and say so in the doc comment (`BarrierConfig.NonceTracking`
  is a `*bool` so that nil means enabled).
- Comment the why: the reasoning, the rejected alternative, or the failure a
  line prevents. Before deleting code that looks unused, find out why it was
  written.

## Tests

Every change needs tests. Three rules matter more than the coverage number:

- **A regression test must fail before the fix.** Write the test, revert the
  fix, confirm it fails, then restore the fix. If you cannot make it fail, say
  so in the pull request.
- **Count passing tests; don't rely on the absence of failures.** A run that
  never compiled prints no `FAIL` lines either. Assert how many tests ran.
- **Test the failure paths.** The interesting bugs in a consensus engine are in
  crash recovery, partial writes, partitions and restarts. `test/errfs` fails
  filesystem operations under the WAL and LogDB, and `test/netfault` drops
  messages between replicas that keep running. A test that kills a process is
  not a partition test.

If you mutate production code to prove a test fails, restore it. `make ci` runs
`no-mutants`, which fails on an `if false {`, `MUTANT` or `MUTATION` left in a
non-test file.

`make coverage` holds the module and every package under `pkg/` to `COVER_MIN`
(91%); CI applies a 90% floor to both.
[docs/testing/overview.md](docs/testing/overview.md) describes the gates, and
[docs/testing/infrastructure.md](docs/testing/infrastructure.md) the suites
behind each build tag.

## Changes that need extra care

### Raft protocol

Raft's safety properties are not negotiable: election safety, leader
append-only, log matching, leader completeness and state machine safety. A
change that touches election, replication, membership or snapshot install must
say which properties it could affect and how it preserves them, citing the
[extended Raft paper](docs/references/raft.pdf) or the
[thesis](docs/references/OngaroPhD.pdf) by section where relevant.

The Porcupine linearizability suite (`test/integration/linearizability`) is a
backstop, not the argument. It asserts a minimum operation count as well as the
verdict, because an empty or one-sided history is trivially linearizable. It
does not check election safety: `TestLinearizability_4Node_ElectionSafety`
exercises churn, and the invariant itself is checked by
`TestElectionSafety_SpentTermCannotBeWonTwice` under `quicraft_netfault`.

### Wire and persisted formats

Read [docs/wire-protocol/engineering.md](docs/wire-protocol/engineering.md) and
[docs/compatibility/](docs/compatibility/architecture.md) first.

- **A wire layout change bumps `proto.WireVersion`.** A release that changes the
  layout of any type reachable from `MessageBatch` or `SnapshotChunk`,
  including the embedded persisted types, bumps it and sets
  `proto.PreviousWireVersion` to the value it replaced. A compile-time
  assertion covers the `Membership` part of that rule, and
  `scripts/check-wire-version.sh` refuses a release that breaks it.
- **No persisted layout changes in place.** A change bumps that format's own
  version, and the new build decodes both the old and the new layout. Keep the
  old golden fixture beside the new one, with a test that decodes it;
  `scripts/check-disk-format.sh` refuses a release without all of these. Each
  release opens the data directories of the release right before it. The rule
  covers directories written by v1.0.0-rc.2 or later; older ones are wiped and
  re-synced. The full rule is
  [format versioning](docs/compatibility/architecture.md#format-versioning).
- Every decoder refuses a version it does not read. Never parse one on a guess.
- If a change alters bytes, update the layout tables in the same commit. They
  are the specification an independent implementation is written against.
- `MarshalTo` must enforce the same limits as `UnmarshalFrom`. A codec that can
  write what it cannot read is a durability bug for anything persisted.

### The hot path

Benchmark any change to append, replicate or apply, and include the numbers.
Use `make bench-compare`, which interleaves the runs. A
before-run followed by an after-run on a machine with a `powersave` CPU
governor is not a measurement. See
[docs/testing/benchmarking.md](docs/testing/benchmarking.md).

### Public extension points

`logdb.LogDB`, `seal.Barrier` and the `pkg/sm` interfaces are implemented
outside this repository. Changing them, or what an implementation must persist
or guarantee, is a breaking change even when it compiles. Document the new
requirement and list it in the changelog as breaking.

## Pull requests

External pull requests are welcome. A maintainer reviews every pull request,
and nothing is merged without that review and a green CI run. Expect questions
on anything that touches the Raft protocol, a persisted format or the security
model.

- Branch from `main`, one logical change per pull request.
- Use [Conventional Commits](https://www.conventionalcommits.org/):
  `fix(raft):`, `feat(seal):`, `docs:`, `test:`, `ci:`, `build:`.
- Explain why, not only what. If you rejected an alternative, say which one and
  why.
- Add a changelog fragment, `changelog.d/<number>.md`, named for the issue or
  pull request: a heading such as `### Changed` or `### Fixed`, then bullets.
  The maintainer moves the fragments into `CHANGELOG.md` when cutting a
  release. Anything that changes behaviour, a signature or a byte layout is
  marked BREAKING, including changes that compile but break at run time.
- `make ci-full` must pass.

## Releasing

Maintainers cut releases with the Makefile recipe only, never with a hand-made
tag. The one automatic exception: after a green CI run for a push to `main`,
`.github/workflows/release-on-push.yml` runs the release gates on that commit
and, when they pass, tags it and publishes it as the next `vX.Y.Z-alpha`
pre-release. No alpha is cut by hand: `make release-alpha` refuses.

```bash
make release VERSION=vX.Y.Z
make release-candidate VERSION=vX.Y.Z-rc.N   # a release candidate, N >= 1
```

Run it on a clean `main` that equals the release remote's `main` and whose
`CHANGELOG.md` has a `## [X.Y.Z-rc.N]` (`[X.Y.Z]` for `make release`)
heading. `make release` and `make
release-candidate` first run the wire and disk format checks, and `make
release-candidate` also runs the upgrade test from the previous candidate.
`make release` also requires the newest candidate's record of a passed long
fault run, and that only `VERSION`, the changelog and `docs/` changed since.
The recipe writes `VERSION`, pins
`contrib/dragonboat/go.mod`'s `require github.com/jeremyhahn/go-quicraft` line
to the version being cut, commits both, creates the annotated root,
`test/performance/` and `contrib/dragonboat/` tags, verifies them, pushes the
commit and all three tags atomically, and reads the remote back. If any step
before the push fails, nothing is pushed.

`contrib/dragonboat` is a module of its own, so `go get
github.com/jeremyhahn/go-quicraft/contrib/dragonboat@vX.Y.Z-alpha` resolves the
`contrib/dragonboat/vX.Y.Z-alpha` tag. A consumer ignores the module's `replace
github.com/jeremyhahn/go-quicraft => ../..`, which stays for in-tree
development, and resolves the parent through its `require`, which the release
commit points at the same version. Between releases, and in an automatic alpha,
that `require` names the last release cut with the recipe; the `replace` keeps
the in-tree build on the working tree.

| Variable | Default | Meaning |
|---|---|---|
| `RELEASE_GIT` | `git` | The command every git write runs through. It is split on whitespace, so a signing wrapper can take leading arguments: `RELEASE_GIT='/path/to/wrapper project'` |
| `RELEASE_ALLOWED_SIGNERS` | `.release-allowed-signers` | A git allowed-signers file (`gpg.ssh.allowedSignersFile` format), relative to the checkout root |
| `RELEASE_REMOTE` | `dev` | The remote the release is pushed to |

With plain git, signing comes from your own configuration: `gpg.format=ssh`,
`user.signingkey`, `commit.gpgsign=true` and `tag.gpgsign=true`. Before
pushing, the recipe requires the release commit's author e-mail to be a
principal in the allowed-signers file (matched literally), and the commit and
every tag to carry SSH signatures that verify against a key the file lists for
that principal. A missing file stops the recipe before anything is written.
A maintainer whose key is not in the default file keeps their own and passes
it:

```bash
echo "you@example.org $(cat ~/.ssh/id_ed25519.pub)" > ~/release-signers
make release-candidate VERSION=vX.Y.Z-rc.N RELEASE_REMOTE=origin \
  RELEASE_ALLOWED_SIGNERS=$HOME/release-signers
```

`RELEASE_GIT` is trusted to authenticate and for nothing else. It runs the
writes and the push, because a signing wrapper is also what carries the push
credentials; every read is plain git. Before pushing, plain git resolves the
commit and its tag objects to object IDs and checks that the commit is
exactly the `VERSION` change and the `contrib/dragonboat` parent pin on top of
the `main` you started from and that
each tag targets it under its own name. The signatures are verified on those
IDs, and the push names those IDs, not refs. After the push, plain git reads
the remote back at the URL resolved before `RELEASE_GIT` first ran, and the
release fails unless `main` and every tag hold exactly the verified objects.
If that read-back fails after a successful push, something was published:
inspect the remote before announcing or re-running anything. Your plain git
must be able to read `RELEASE_REMOTE`; the duplicate-tag check needs that too.

## Documentation

Documentation in `docs/` is part of the change, not follow-up work.

- Verify against the code, not against another document. Rebuild a layout
  table from the `MarshalTo` body, check a signature with `go doc`, and confirm
  a default in `SetDefaults`, which wins over a field's doc comment when they
  disagree.
- If you cannot verify a claim, delete it rather than carry it forward.
- A documented `make` target must exist: `grep -n '^target-name:' Makefile`.

## License

By contributing you agree that your contributions are licensed under the
[Apache License 2.0](LICENSE).
