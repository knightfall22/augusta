# Builds the scheduler or KMS image. Choose the binary with --build-arg CMD:
#
#   docker build --build-arg CMD=./cmd/scheduler -t augusta-scheduler .
#   docker build --build-arg CMD=./kms/cmd       -t augusta-kms .
#
# Both are configured at runtime through environment variables only:
# AUGUSTA_SCHEDULER_* / AUGUSTA_KMS_* and the standard OTEL_* variables.
# See .env.example.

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
ARG CMD
RUN test -n "$CMD" || (echo "Set --build-arg CMD=./cmd/scheduler or CMD=./kms/cmd" >&2 && exit 1)
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/app "$CMD"

FROM gcr.io/distroless/static:nonroot
COPY --from=build /out/app /app
USER nonroot:nonroot
ENTRYPOINT ["/app"]
