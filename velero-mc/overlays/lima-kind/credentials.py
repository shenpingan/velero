"""Render a Kubernetes Secret to a pipe, without writing secrets to disk."""
import base64
import json
import secrets
import sys


def render(name, values):
    data = {k: base64.b64encode(v.encode()).decode() for k, v in values.items()}
    json.dump({"apiVersion": "v1", "kind": "Secret", "type": "Opaque",
               "metadata": {"name": name, "namespace": "velero"}, "data": data},
              sys.stdout)


def storage():
    key = secrets.token_hex(10)
    secret = secrets.token_hex(20)
    cloud = f"[default]\naws_access_key_id = {key}\naws_secret_access_key = {secret}\n"
    config = {"identities": [{
        "name": "velero-mc",
        "credentials": [{"accessKey": key, "secretKey": secret}],
        "actions": [action + ":k8s-backups" for action in ("List", "Read", "Write", "Tagging")],
    }]}
    render("mc-s3-credentials", {"cloud": cloud, "s3.json": json.dumps(config)})


def kubeconfig(ip):
    data = json.load(sys.stdin)["data"]
    config = {
        "apiVersion": "v1", "kind": "Config", "current-context": "sandbox-2",
        "clusters": [{"name": "sandbox-2", "cluster": {
            "server": f"https://{ip}:6443",
            "tls-server-name": "local-sandbox-2-control-plane",
            "certificate-authority-data": data["ca.crt"],
        }}],
        "contexts": [{"name": "sandbox-2", "context": {
            "cluster": "sandbox-2", "user": "mc-agentless",
        }}],
        "users": [{"name": "mc-agentless", "user": {
            "token": base64.b64decode(data["token"]).decode(),
        }}],
    }
    render("mc-sandbox-2", {"kubeconfig": json.dumps(config)})


if __name__ == "__main__":
    if sys.stdout.isatty():
        raise SystemExit("Pipe the rendered Secret to kubectl")
    if sys.argv[1:] == ["storage"]:
        storage()
    elif len(sys.argv) == 3 and sys.argv[1] == "member":
        kubeconfig(sys.argv[2])
    else:
        raise SystemExit("expected storage or member IP")
