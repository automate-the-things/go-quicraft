# Builds and runs the QuicRaft vs Dragonboat benchmark from the repository root, e.g. make perf-run PERF_PROFILE=<name> PERF_SYSTEMS=quicraft,dragonboat.

FROM golang:1.27.4 AS builder

WORKDIR /build

# Copy the full go-quicraft source tree (build context = repo root).
COPY . /build/go-quicraft

WORKDIR /build/go-quicraft/test/performance/dragonboat

# Download dependencies using the committed go.mod/go.sum. No tidy: it would
# re-resolve dependencies at build time and break reproducibility.
RUN go mod download

# Compile the test binary with the benchmark build tag.
RUN CGO_ENABLED=1 go test -tags=benchmark -c -o /build/benchmark.test .

# ---------------------------------------------------------------------------
# Runtime stage
# ---------------------------------------------------------------------------
FROM debian:bookworm-slim

# APT_PROXY is the runner's apt cache, when it has one; the setting is removed
# in the same layer so it never stays in the image.
ARG APT_PROXY
RUN if [ -n "$APT_PROXY" ]; then echo "Acquire::http::Proxy \"$APT_PROXY\";" > /etc/apt/apt.conf.d/01proxy; fi && \
    apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates && \
    rm -f /etc/apt/apt.conf.d/01proxy && \
    rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/benchmark.test /usr/local/bin/benchmark.test

WORKDIR /tmp

# Run all benchmarks with 5 second minimum duration per benchmark.
ENTRYPOINT ["/usr/local/bin/benchmark.test"]
CMD ["-test.bench=.", "-test.run=^$", "-test.benchtime=5s", "-test.timeout=600s", "-test.v"]
