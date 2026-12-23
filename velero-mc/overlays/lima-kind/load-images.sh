#!/usr/bin/env bash
# Run inside Lima. The two static executables are built on the host.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
bin=$(cd "$1" && pwd)
image=localhost/velero-mc:239d39c
store=chrislusf/seaweedfs:4.17
test "$(uname -m)" = aarch64
stage=$(mktemp -d)
trap 'rm -f "$stage/velero-mc" "$stage/velero-mcctl" "$stage/ca-certificates.crt"; rmdir "$stage"' EXIT
install -m 0755 "$bin/velero-mc" "$bin/velero-mcctl" "$stage/"
install -m 0644 /etc/ssl/certs/ca-certificates.crt "$stage/"
docker build --network=none --pull=false -t "$image" -f "$here/Dockerfile.local" "$stage"
test "$(docker run --rm --network none "$image" --version)" = 239d39c
docker image inspect "$store" >/dev/null 2>&1 || docker pull "$store"
docker image inspect --format '{{range .RepoDigests}}{{println .}}{{end}}' "$store" |
  grep -q '@sha256:186de7ef977a20343ee9a5544073f081976a29e2d29ecf8379891e7bf177fbe9$'
load_image() {
  local name=$1 ref=$2
  local node="$name-control-plane"
  test "$(kind get nodes --name "$name")" = "$node"
  # The store tag is a multi-platform index. Docker only has the arm64
  # layers, so kind's default --all-platforms import cannot read it.
  if [[ "$ref" == "$store" ]] || ! kind load docker-image "$ref" --name "$name"; then
    docker image save "$ref" | docker exec -i "$node" ctr -n k8s.io images import --platform linux/arm64 -
  fi
  docker exec "$node" crictl inspecti "$ref" | python3 -c 'import json,sys; print(sys.argv[1],json.load(sys.stdin)["status"]["repoTags"])' "$node"
}
load_image local-sandbox-1 "$image"
load_image local-sandbox-2 "$image"
load_image local-sandbox-1 "$store"
