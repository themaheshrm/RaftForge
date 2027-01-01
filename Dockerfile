# syntax=docker/dockerfile:1
#
# raftkv node + raftctl CLI in one small image.
#
#   docker build -t raftkv .
#   docker run --rm raftkv --help
#
# The image runs as an unprivileged user and keeps its WAL in /data
# (declare a volume for it). Ports: 7000 gRPC (Raft, KV, Admin), 9000 HTTP
# (/metrics, /healthz, /readyz, /debug/pprof/).

ARG GO_VERSION=1.26

FROM --platform=$BUILDPLATFORM golang:${GO_VERSION} AS build
WORKDIR /src
# Dependencies first, so source edits do not invalidate the module cache.
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
ARG TARGETOS TARGETARCH
ARG VERSION=dev
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/ ./cmd/raftkv ./cmd/raftctl \
 && mkdir -p /out/data

# Static binaries need no libc; distroless has no shell, package manager or
# root user to exploit.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/raftkv /out/raftctl /usr/local/bin/
# A named volume mounted here inherits this ownership, so the nonroot user
# can write its WAL without a chown step.
COPY --from=build --chown=nonroot:nonroot /out/data /data
USER nonroot:nonroot
ENV RAFTKV_DATA_DIR=/data \
    RAFTKV_LISTEN=:7000 \
    RAFTKV_HTTP=:9000 \
    RAFTCTL_ENDPOINTS=localhost:7000
VOLUME ["/data"]
EXPOSE 7000 9000
# Healthy = the node answers its Admin API.
HEALTHCHECK --interval=5s --timeout=3s --start-period=5s --retries=3 \
    CMD ["raftctl", "--timeout", "2s", "status"]
ENTRYPOINT ["raftkv"]
