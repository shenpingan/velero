#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
source ./contexts.sh
bash ./bootstrap.sh

weed_shell() {
  printf '%s\n' "$1" | master -n velero exec -i deploy/mc-s3 -- /usr/bin/weed shell -master=127.0.0.1:9333
}
if ! weed_shell 's3.bucket.list' | grep -Fq 'k8s-backups'; then
  weed_shell 's3.bucket.create -name k8s-backups -owner velero-mc'
fi
weed_shell 's3.bucket.list' | grep -F 'k8s-backups'

member apply -k demo
master apply -k master
master -n velero rollout status deployment/velero-mc --timeout=90s
master -n velero wait --for=condition=Ready managedclusters.mc.velero.io/sandbox-2 --timeout=100s
member -n mc-demo rollout status deployment/mc-web --timeout=90s
