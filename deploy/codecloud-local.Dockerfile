# syntax=docker/dockerfile:1.7
#
# The image of the Sous server. One binary does every job of the platform;
# the roles of a container are chosen where it is started:
#
#   docker run <image> --config /etc/sous/config.yaml                  (all in one)
#   docker run <image> --config /etc/sous/config.yaml --roles invoker
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/cs-server ./cmd/cs-server

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/cs-server /app/cs-server
USER nonroot:nonroot
ENTRYPOINT ["/app/cs-server"]
