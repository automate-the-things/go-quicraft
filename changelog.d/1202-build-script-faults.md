### Fixed

- The benchmark comparison report names no winner when the best value is
  shared (#1202); it used to pick one of the equal systems at random. The
  terminal report prints `tie` for such a metric, and the speedup lines also
  when both metrics tie.
- `make bench-compare` and `make bench-baseline` record a tree with untracked
  Go or assembly files as dirty, since `go test -c` compiles them (#1202).
- The devcontainer image tags follow `tools/gotestsum/go.mod` and `go.sum`,
  and `make it-image` fails when git cannot list the image's inputs instead of
  printing a tag that no source change moves (#1202).
- `make remote-<target>` sends `build/docker` and the integration image tag,
  so `make remote-integration-test` can build its image (#1202).
- An `IT_TAG` given on the command line or in the environment is the
  integration image tag, on the remote host too; one in the environment used to
  stop make (#1202).
- `make remote-tools` fails when a scanner does not install (#1202).
