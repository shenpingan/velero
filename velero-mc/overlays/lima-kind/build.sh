#!/usr/bin/env bash
# Run on the Mac from the checkout shared with Lima.
set -euo pipefail
cd "$(dirname "$0")/../../.."
version=239d39c
out=${1:-../bin}
if ! git diff --quiet "$version" -- cmd/velero-mc cmd/velero-mcctl pkg/multicluster go.mod go.sum; then
  echo "Controller or CLI sources changed. Choose a new version and update the image tag before building." >&2
  exit 1
fi
mkdir -p "$out/linux-arm64"
flags="-s -w -X github.com/velero-io/velero/pkg/multicluster/version.Version=$version"
go build -buildvcs=false -ldflags "$flags" -o "$out/velero-mcctl" ./cmd/velero-mcctl
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -buildvcs=false -trimpath -ldflags "$flags" \
  -o "$out/linux-arm64/" ./cmd/velero-mc ./cmd/velero-mcctl
"$out/velero-mcctl" version
