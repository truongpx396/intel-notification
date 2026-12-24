# Service-mode container. Multi-stage so the runtime image carries no toolchain.
#
# Builds cmd/notifyd (T049a). Its environment is docs/configuration.md; the compose stack beside this
# file shows a working one, and creates the database role the service insists on (one with neither
# SUPERUSER nor BYPASSRLS).

# Pinned to the toolchain go.mod names, so the image builds what CI tests.
FROM golang:1.26.12-trixie AS build
WORKDIR /src
COPY go.* ./
RUN go mod download
COPY . .
# The release this image is, for the startup log and notify_build_info: docker build --build-arg VERSION=v1.2.3.
# Without it the Go command names the build from the checkout's tag or commit.
ARG VERSION=""
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.linkedVersion=${VERSION}" -o /out/notifyd ./cmd/notifyd

FROM gcr.io/distroless/static-debian13:nonroot
WORKDIR /
COPY --from=build /out/notifyd /notifyd
# The migrations are embedded in the binary: `notifyd migrate` applies them.
USER nonroot:nonroot
EXPOSE 8080 9090
# 8080 REST (recipient-facing), 9090 gRPC (producer-facing).
# The two are separate ports because they have different trust models: 9090 is a
# capability to send messages as your product and belongs on an internal network.
ENTRYPOINT ["/notifyd"]
