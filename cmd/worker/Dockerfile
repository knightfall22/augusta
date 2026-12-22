# EXAMPLE ONLY: this is not a published image.
#
# An Augusta worker runs your own Processor, so each project builds its own
# worker image from its own module. Copy this file into your project and change
# WORKER_PKG to your worker's main package. The worker is configured at runtime
# through AUGUSTA_WORKER_* and the standard OTEL_* variables
# (see augusta.WorkerOptsFromEnv).
#
# To build the demo worker in this repository, from the repository root:
#
#   docker build -f cmd/worker/Dockerfile -t augusta-worker-example .

# The build stage always runs on the build machine's own platform
# (BUILDPLATFORM) and cross-compiles for the requested one (TARGETOS/TARGETARCH),
# so a multi-platform build such as --platform linux/amd64,linux/arm64 needs no
# CPU emulation. Requires BuildKit (`docker buildx`), which sets these
# automatically; the deprecated legacy builder fails on --platform=$BUILDPLATFORM.
FROM --platform=$BUILDPLATFORM golang:1.27.5 AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
ARG WORKER_PKG=./cmd/worker
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/worker "$WORKER_PKG"

FROM gcr.io/distroless/static:nonroot
COPY --from=build /out/worker /worker
USER nonroot:nonroot
ENTRYPOINT ["/worker"]
