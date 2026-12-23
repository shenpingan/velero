#!/usr/bin/env bash
# Default mode is read only. --restore-demo recreates only the 3 test objects.
set -euo pipefail
cli=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
mode=${2:-check}
[[ "$mode" == check || "$mode" == --restore-demo ]]
cd "$(dirname "$0")"
source ./contexts.sh
ctl() { "$cli" --context=kind-local-sandbox-1 --namespace=velero "$@"; }
request() { member get --raw /api/v1/namespaces/mc-demo/services/http:mc-web:80/proxy/; }
ids() {
  member -n mc-demo get cm/mc-page service/mc-web deployment/mc-web -o json |
    python3 -c 'import json,sys
for obj in json.load(sys.stdin)["items"]:
    assert obj["metadata"]["labels"]["velero-demo"]=="sandbox-2"
    print(obj["metadata"]["uid"])'
}
ctl cluster check sandbox-2
ctl schedule get sandbox-2-daily
member -n mc-demo rollout status deployment/mc-web --timeout=90s
before=$(request)
test "$before" = restored-by-velero-mc-239d39c
original=$(ids)
test "$(echo "$original" | wc -w)" -eq 3
point=$(ctl backup list --schedule sandbox-2-daily -o json | python3 -c '
import json,sys
items=[b for b in json.load(sys.stdin)["items"] if b.get("status",{}).get("phase")=="Completed"]
print(max(items,key=lambda b:(b["status"]["completionTimestamp"],b["metadata"]["name"]))["metadata"]["name"])')
ctl backup describe "$point"
ref=$(ctl backup get "$point" -o json | python3 -c '
import json,sys
b=json.load(sys.stdin)
a=json.loads(b["metadata"]["annotations"]["mc.velero.io/archive"])
assert a["cluster"]=="sandbox-2" and a["bucket"]=="k8s-backups" and a["uid"]==b["metadata"]["uid"]
print(a["objectKey"],a["sha256"])')
read -r key digest <<< "$ref"
master -n velero exec deploy/mc-s3 -- wget -qO- "http://127.0.0.1:8888/buckets/k8s-backups/$key" |
  python3 -c 'import hashlib,io,sys,tarfile,json
data=sys.stdin.buffer.read()
assert hashlib.sha256(data).hexdigest()==sys.argv[1]
expected={"Namespace":"mc-demo","Service":"mc-web","Deployment":"mc-web","ConfigMap":"mc-page"}
with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as tar:
    entries=[json.load(tar.extractfile(f)) for f in tar if f.name.startswith("resources/")]
assert len(entries)==4 and {x["kind"]:x["metadata"]["name"] for x in entries}==expected
assert all(x["metadata"].get("namespace","mc-demo")=="mc-demo" for x in entries)
assert next(x["data"]["index.html"] for x in entries if x["kind"]=="ConfigMap").strip()=="restored-by-velero-mc-239d39c"
if sys.argv[2]=="--restore-demo":
    assert set(sys.argv[3].split())=={x["metadata"]["uid"] for x in entries if x["kind"]!="Namespace"}, "run a new backup before another drill"
print("SHA-256 verified, 4 demo resources, no PV or PVC")' "$digest" "$mode" "$original"
if [[ "$mode" == --restore-demo ]]; then
  name=mc-drill-$(date -u +%Y%m%d%H%M%S)
  test "$original" = "$(ids)"
  member -n mc-demo delete deployment/mc-web service/mc-web configmap/mc-page --wait=true --timeout=60s
  ctl restore create "$name" --from-schedule sandbox-2-daily --wait --timeout 120s
  ctl restore logs "$name"
  ctl restore get "$name" -o json | python3 -c '
import sys,json
r=json.load(sys.stdin)
assert r["spec"]["backupName"]==sys.argv[1] and r["spec"]["cluster"]=="sandbox-2"
assert r["status"]["phase"]=="Completed" and r["status"]["progress"]["itemsRestored"]==3' "$point"
  member -n mc-demo rollout status deployment/mc-web --timeout=90s
  python3 -c 'import sys
a,b=map(str.split,sys.argv[1:])
assert len(b)==3 and set(a).isdisjoint(b)
print("Three object UIDs replaced")' "$original" "$(ids)"
fi
for i in {1..20}; do
  if [[ "$(request)" == "$before" ]]; then
    echo "HTTP response verified: $before"
    exit 0
  fi
  sleep 1
done
exit 1
