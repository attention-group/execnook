# syntax=docker/dockerfile:1
#
# Fixed sandbox file helper image (cmd/sandbox-fs).
#
# The worker runs this image as a KindFiles container through the same runtime
# profile as a user command: runsc, no network, the fixed non-root identity, a
# read-only root filesystem and the workspace as the only writable mount. The
# image therefore contains nothing but the statically linked helper binary. It
# never needs a shell, a package manager or CA certificates because all of its
# input and output travels over the container's stdin and stdout.
#
# Build from the repository root:
#
#   docker build --platform linux/amd64 -f images/sandbox-fs/Dockerfile -t execnook/sandbox-fs:1 .
#
# The Go toolchain tag is pinned to the module's go directive (go.mod), which
# was raised to 1.24 for os.Root.

FROM --platform=$BUILDPLATFORM golang:1.24.0-bookworm AS build
ARG TARGETOS=linux
ARG TARGETARCH=amd64
WORKDIR /src
COPY go.mod ./
COPY cmd/sandbox-fs ./cmd/sandbox-fs
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/sandbox-fs ./cmd/sandbox-fs

FROM scratch
COPY --from=build /out/sandbox-fs /sandbox-fs
USER 65532:65532
ENTRYPOINT ["/sandbox-fs"]
