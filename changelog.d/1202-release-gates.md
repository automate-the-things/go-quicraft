### Changed

- release: the fuzz gate in `release.yml` covers every package with a fuzz
  target except `./pkg/internal/rsm`, which has no mutation budget yet.
- release: a new process-crash gate runs `make test-clusterproof` and the
  `test/durable` suite, and `release-build` and `release` wait for it.
- build: the `./pkg/internal/rsm` fuzz test builds only under the
  `quicraft_fuzz` tag, and `make fuzz-all` runs it as `fuzz-rsm`.
- perf: `PERF_SYSTEMS` is space-separated everywhere it is set;
  `make perf-generate` and `run-remote.sh` pass it to `--systems` with commas.
