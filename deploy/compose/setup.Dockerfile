# syntax=docker/dockerfile:1.7
#
# The image of the two one-shot steps of the Compose stack. It runs
# hack/stack/stack.sh, the script of the process stack, so that both stacks
# create secrets, identities and configuration in the same way. The script
# needs tikti-bootstrap, built here from the Tikti release that the build
# context "tikti" names (see compose.yaml).
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY --from=tikti go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY --from=tikti . .
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -o /out/tikti-bootstrap ./cmd/tikti-bootstrap

FROM alpine:3.22
# /stack is the volume the steps write to. It belongs to the user that the
# services run as, so they can read what is written with mode 0600.
RUN apk add --no-cache bash curl findutils openssl python3 \
 && mkdir /stack && chown 65532:65532 /stack
COPY --from=build /out/tikti-bootstrap /usr/local/bin/tikti-bootstrap
COPY --from=tikti config/tikti.yaml /etc/sous-stack/tikti.yaml
COPY hack/stack/stack.sh hack/stack/versions.env /opt/sous/hack/stack/
COPY config.example.yaml /opt/sous/config.example.yaml
USER 65532:65532
ENTRYPOINT ["/opt/sous/hack/stack/stack.sh"]
