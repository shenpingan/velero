#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
source ./contexts.sh
member apply -k member
master apply -f ../../deploy/namespace.yaml
master apply -f ../../deploy/crds
master wait --for=condition=Established --timeout=90s -f ../../deploy/crds
ip=$(docker inspect -f '{{.NetworkSettings.Networks.kind.IPAddress}}' local-sandbox-2-control-plane)
test -n "$ip"
member -n mc-access wait --for=jsonpath='{.data.token}' secret/mc-agentless-token --timeout=60s >/dev/null
member -n mc-access get secret mc-agentless-token -o json |
  python3 ./credentials.py member "$ip" |
  master apply --server-side --field-manager=mc-lima -f -
existing=$(master -n velero get secret mc-s3-credentials --ignore-not-found -o name)
if [[ -z "$existing" ]]; then
  python3 ./credentials.py storage | master create -f -
fi
master apply -k storage
master -n velero rollout status deployment/mc-s3 --timeout=120s
