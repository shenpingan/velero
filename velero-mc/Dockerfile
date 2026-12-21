# Build from the repository root:
#   docker build -f velero-mc/Dockerfile -t velero-mc:latest .
FROM golang:1.27 AS build

ARG VERSION=dev
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath \
    -ldflags "-s -w -X github.com/velero-io/velero/pkg/multicluster/version.Version=${VERSION}" \
    -o /out/velero-mc ./cmd/velero-mc \
    && CGO_ENABLED=0 GOOS=linux go build -trimpath \
    -ldflags "-s -w -X github.com/velero-io/velero/pkg/multicluster/version.Version=${VERSION}" \
    -o /out/velero-mcctl ./cmd/velero-mcctl

FROM alpine:3.20

RUN apk add --no-cache ca-certificates \
    && adduser -D -u 65532 -H -s /sbin/nologin velero-mc

COPY --from=build /out/velero-mc /velero-mc
COPY --from=build /out/velero-mcctl /velero-mcctl

USER 65532:65532
ENTRYPOINT ["/velero-mc"]
