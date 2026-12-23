## Pinned to the patch go.mod names: a scan reads go.mod, the image ships the
## base, and a floating base makes them disagree silently (yarilo#1497).
## Dependabot moves it.
FROM golang:1.27.5-alpine3.25@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS builder

## A newer go.mod must fail the build, not fetch a toolchain.
ENV GOTOOLCHAIN=local
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG BUILD_VERSION=dev
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build \
    -ldflags="-s -w -X main.version=${BUILD_VERSION}" -trimpath \
    -o /out/yarilo-loadtest .

# Named so CI can rebuild it without its layer cache: a cached apk upgrade
# keeps the packages of its first build until the base digest moves.
FROM alpine:3.25@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e AS runtime
# Upgrade before adding anything: a fixed package reaches every branch as a
# patch, while the image under a minor tag lags behind it. Moving 3.23 -> 3.24
# did not close CVE-2026-14456 on its own -- pulling current packages at build
# time does, and without this the scan is red again the moment the tag is
# rebuilt. Same reason as the product image.
#
# hadolint ignore=DL3018,DL3019
RUN apk upgrade --no-cache && adduser -D -u 1000 loadtest
COPY --from=builder /out/yarilo-loadtest /usr/local/bin/yarilo-loadtest
USER 1000
ENTRYPOINT ["/usr/local/bin/yarilo-loadtest"]
