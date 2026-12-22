# syntax=docker/dockerfile:1.7
#
# The image of the Sous server. One binary does every job of the platform;
# the roles of a container are chosen where it is started:
#
#   docker run <image> --config /etc/sous/config.yaml                  (all in one)
#   docker run <image> --config /etc/sous/config.yaml --roles invoker
#
# A release builds it with VERSION, COMMIT and DATE, which cs-server
# --version reports; a local build reports "devel".
# The build stage runs on the machine that builds and compiles for the
# platform of the image, which is faster than emulating it.
FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS build
ARG TARGETOS=linux
ARG TARGETARCH
ARG VERSION=""
ARG COMMIT=""
ARG DATE=""
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    pkg=github.com/osvaldoandrade/sous/internal/version && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -buildvcs=false \
      -ldflags="-s -w -X $pkg.Version=${VERSION} -X $pkg.Commit=${COMMIT} -X $pkg.Date=${DATE}" \
      -o /out/cs-server ./cmd/cs-server

FROM gcr.io/distroless/static-debian12:nonroot
ARG VERSION=""
ARG COMMIT=""
LABEL org.opencontainers.image.title="cs-server" \
      org.opencontainers.image.description="The Sous server: control plane, HTTP gateway, invoker and Cadence poller in one binary" \
      org.opencontainers.image.source="https://github.com/osvaldoandrade/sous" \
      org.opencontainers.image.licenses="MIT" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${COMMIT}"
COPY --from=build /out/cs-server /app/cs-server
USER nonroot:nonroot
ENTRYPOINT ["/app/cs-server"]
