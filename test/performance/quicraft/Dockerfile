FROM golang:1.27.5 AS builder
WORKDIR /src
COPY . .
WORKDIR /src/test/performance/quicraft
# go mod download keeps go.mod/go.sum verbatim; optional module credentials arrive as a BuildKit secret for this RUN only (see test/buildgates/module_download_test.go).
RUN --mount=type=secret,id=gomodauth --mount=type=secret,id=goproxy \
    set -eu; \
    GO_BUILD_PROXY="$(cat /run/secrets/goproxy 2>/dev/null || :)"; \
    GOPROXY="${GO_BUILD_PROXY:-https://proxy.golang.org}"; export GOPROXY; \
    if [ -s /run/secrets/gomodauth ]; then \
      set -a; . /run/secrets/gomodauth; set +a; \
      echo "==> go mod download: Gitea module credentials mounted"; \
    else \
      echo "==> go mod download: no module credentials mounted; github.com/jeremyhahn/* resolves from the public proxy only"; \
    fi; \
    go mod download

# The binary is stamped with the project's VERSION file, so a stored result
# names the release it measured.
RUN go test -c -tags=benchmark \
      -ldflags "-X github.com/jeremyhahn/go-quicraft/test/performance/benchutil.Version=$(cat /src/VERSION)" \
      -o /bench-quicraft .

FROM debian:bookworm-slim
# The runner's apt cache, when it has one, arrives as a BuildKit secret for
# this RUN only, so it never enters the image history; the setting is removed
# in the same layer so it never stays in the image.
RUN --mount=type=secret,id=apt_proxy \
    if [ -s /run/secrets/apt_proxy ]; then echo "Acquire::http::Proxy \"$(cat /run/secrets/apt_proxy)\";" > /etc/apt/apt.conf.d/01proxy; fi && \
    apt-get update && apt-get install -y --no-install-recommends ca-certificates && \
    rm -f /etc/apt/apt.conf.d/01proxy && rm -rf /var/lib/apt/lists/*
COPY --from=builder /bench-quicraft /usr/local/bin/bench-quicraft

# Host socket buffer limits are raised once for every engine by perfcompare
# (prepareHostNetwork), so this container needs no privileges of its own.
ENTRYPOINT ["/usr/local/bin/bench-quicraft"]
CMD ["-test.bench=.", "-test.run=^$", "-test.benchtime=5s", "-test.timeout=600s", "-test.v"]
