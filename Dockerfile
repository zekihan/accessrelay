FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine@sha256:116c17d8c68fa18fe4d06e6701246279c4640780f2b45d91282fa33b3bc8e3b1 AS build
ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags "-s -w -X main.version=$VERSION" -o /accessrelay ./cmd/accessrelay
ADD --checksum=sha256:52d4ccaecba4d17342f5c2eb7a89f1ba23b3218289d79f598497d0b36feeeaaf https://tar.goaccess.io/goaccess-1.13.1.tar.gz /goaccess-source.tar.gz
RUN chmod 0644 /goaccess-source.tar.gz && \
    tar -xOf /goaccess-source.tar.gz goaccess-1.13.1/COPYING > /GoAccess-MIT.txt

FROM docker.io/allinurl/goaccess:1.13.1@sha256:b0f7250bfbee86f96a11d16902b4d59c6e5ac5e84f34ac548c8bf5aa6159dfdb
RUN apk upgrade --no-cache musl musl-utils
COPY --from=build /accessrelay /accessrelay
COPY --from=build /goaccess-source.tar.gz /usr/share/accessrelay/goaccess/source-1.13.1.tar.gz
COPY --from=build /GoAccess-MIT.txt /usr/share/accessrelay/goaccess/LICENSE
COPY LICENSE NOTICE LICENSES /usr/share/accessrelay/licenses/
USER 1000:1000
ENV TZ=UTC
EXPOSE 8080 9090
ENTRYPOINT ["/accessrelay"]
CMD ["--config", "/config/accessrelay.json"]
LABEL org.opencontainers.image.source="https://github.com/zekihan/accessrelay" \
      org.opencontainers.image.licenses="AGPL-3.0-or-later AND MIT" \
      org.opencontainers.image.title="accessrelay" \
      org.opencontainers.image.description="Durable VictoriaLogs collection, GoAccess replay and report serving"
