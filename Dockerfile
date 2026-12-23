FROM --platform=$BUILDPLATFORM golang:1.27 AS build
WORKDIR /src
COPY go.mod ./
COPY cmd cmd
COPY internal internal
ARG TARGETOS TARGETARCH VERSION=dev
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags "-s -w -X main.version=$VERSION" -o /out/tinydb ./cmd/tinydb && mkdir /out/data

FROM scratch
COPY --from=build /out/tinydb /tinydb
COPY --from=build --chown=65532:65532 /out/data /data
USER 65532
VOLUME /data
ENTRYPOINT ["/tinydb"]
