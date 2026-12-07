# OpenRaft benchmark image, built from the repository root by make perf-run.

FROM rust:1.100-bookworm AS builder

WORKDIR /src

# Copy only the openraft benchmark crate.  We do not need the rest of the
# repository for a pure Rust build.
COPY test/performance/openraft/ .

# Build the release binary.  Cargo resolves and fetches dependencies from
# crates.io on the first build, producing a lock file in the image layer.
RUN cargo build --release 2>&1

# ---------------------------------------------------------------------------
# Runtime stage - minimal Debian image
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

COPY --from=builder /src/target/release/openraft-bench /usr/local/bin/openraft-bench

ENTRYPOINT ["/usr/local/bin/openraft-bench"]
