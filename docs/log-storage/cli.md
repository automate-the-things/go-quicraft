# Log Storage — CLI

> **Status: NORMATIVE** · Scope: go-quicraft `pkg/logdb`, `pkg/logdb/waldb`,
> `pkg/logdb/memdb` · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

**No CLI surface.** go-quicraft is a library and ships no binaries: there is no
top-level `cmd/` directory, and `make build` runs `go build ./...` and then the
same build in the FIPS variant. This feature is used through the Go API in
[api.md](api.md).

Two operations look like they should be commands and deliberately are not:

- **Repair.** `waldb.Repair` discards data. It takes an explicit shard, segment
  and clean-prefix offset and refuses anything else. A command that guessed
  those arguments would be the tool that turns a recoverable segment into a
  shorter log, so it stays a Go function that your own operator tooling
  wraps behind a confirmation.
- **Re-encryption.** `waldb.Reencrypt` needs a source and a destination barrier,
  each already unsealed with its own credentials. Getting those from a command
  line means a key-custody flow, which belongs to the layer that owns the keys.

go-quicraft ships no operator command over a data directory. Bootstrap, backup,
restore and recovery are Go calls your program makes:
[first run](user.md#first-run), [back up and restore](../multi-group-host/user.md#back-up-and-restore),
[recover a damaged segment](user.md#recover-a-damaged-segment).

## Build targets

| Target | Runs |
|---|---|
| `make test-waldb` | `go test ./pkg/logdb/waldb/...` |
| `make test-logdb` | `go test ./pkg/logdb/...` |
| `make bench-waldb` | the `waldb` benchmarks |
| `make fuzz-waldb` | the `waldb` fuzz targets (chunk, entry, state and bootstrap codecs, the address and removed maps, record and segment replay, the `WALFORMAT`, `COMPACTED` and `RETIRED` files) |
| `make ci-errfs` | the `test/errfs` fault-injection suite |
