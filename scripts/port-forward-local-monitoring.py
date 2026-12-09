#!/usr/bin/env python3
"""Prepare Compose forwards and Pod scraping for the selected local cluster."""
import base64
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import ssl
import subprocess
import tempfile
import time

MONITORING = Path(__file__).resolve().parents[1] / "monitoring"


def output(*args):
    return subprocess.check_output(args, text=True).strip()


def scraper_credentials(kubectl, namespace):
    for attempt in range(30):
        secret = json.loads(output(*kubectl, "-n", namespace, "get", "secret",
                                   "prometheus-scraper-token", "-o", "json"))
        data = secret.get("data", {})
        if data.get("token") and data.get("ca.crt"):
            token = base64.b64decode(data["token"], validate=True)
            ca = base64.b64decode(data["ca.crt"], validate=True)
            ssl.create_default_context(cadata=ca.decode("ascii"))
            if not token.strip():
                raise ValueError("empty Prometheus token")
            return token, ca
        if attempt < 29:
            time.sleep(1)
    raise SystemExit("The selected cluster did not provision Prometheus credentials")


def prepare(directory, context, namespace):
    kubectl = ["kubectl", "--context", context]
    config = json.loads(output(*kubectl, "config", "view", "--minify", "--flatten", "--raw", "-o", "json"))
    cluster = config["clusters"][0]
    if cluster["name"] != "docker-desktop" and not cluster["name"].startswith("kind-"):
        raise SystemExit(f"Unsupported local cluster: {cluster['name']}")
    nodes = json.loads(output(*kubectl, "get", "nodes", "-l", "node-role.kubernetes.io/control-plane", "-o", "json"))
    if not nodes["items"]:
        raise SystemExit("No kind control-plane node found")
    node = sorted(n["metadata"]["name"] for n in nodes["items"])[0]
    address = node + ":6443"
    cluster["cluster"].update({"server": "https://" + address, "tls-server-name": "kubernetes"})
    config["contexts"][0]["context"]["namespace"] = namespace
    kubeconfig = directory / "kubeconfig"
    kubeconfig.write_text(json.dumps(config))
    # The unprivileged forwarder mounts this file from a mode-0700 directory.
    kubeconfig.chmod(0o444)

    rbac = (MONITORING / "prometheus/k8s-rbac.yaml").read_text().replace("namespace: iot", "namespace: " + json.dumps(namespace))
    subprocess.run([*kubectl, "apply", "-f", "-"], input=rbac, text=True, check=True)
    token, ca = scraper_credentials(kubectl, namespace)
    prom = directory / "prometheus"
    prom.mkdir()
    template = (MONITORING / "prometheus/prometheus.yml.in").read_text()
    (prom / "prometheus.yml").write_text(template.replace("__API_ADDRESS__", address).replace("__NAMESPACE__", json.dumps(namespace)))
    (prom / "token").write_bytes(token)
    (prom / "ca.crt").write_bytes(ca)
    # The parent is private on the host. Prometheus mounts only this subdirectory as nobody.
    prom.chmod(0o755)
    for file in prom.iterdir():
        file.chmod(0o644)


def main():
    os.umask(0o077)
    context = os.getenv("IOT_KUBE_CONTEXT") or output("kubectl", "config", "current-context")
    namespace = os.getenv("NAMESPACE", "iot")
    if len(namespace) > 63 or not re.fullmatch(r"[a-z0-9](?:[-a-z0-9]*[a-z0-9])?", namespace):
        raise SystemExit("Invalid Kubernetes namespace")
    runtime = MONITORING / "local"
    runtime.mkdir(exist_ok=True)
    compose = ["docker", "compose", "-f", str(MONITORING / "docker-compose.yml")]
    with (runtime / "lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        current = runtime / "current"
        generation = Path(tempfile.mkdtemp(prefix="config-", dir=runtime))
        try:
            prepare(generation, context, namespace)
            services = ["k8s-forward-management-api", "k8s-forward-emqx-listeners", "prometheus"]
            optional = "k8s-forward-ops-agent"
            active = output(*compose, "--profile", "ops-alerts", "ps", "--services", "--status", "running").splitlines()
            if optional in active or "ops-alerts" in os.getenv("COMPOSE_PROFILES", "").split(","):
                services.append(optional)
            pending = runtime / "next"
            pending.unlink(missing_ok=True)
            pending.symlink_to(generation.name)
            pending.replace(current)
        except BaseException:
            shutil.rmtree(generation)
            raise
        subprocess.run([*compose, "up", "-d", "--force-recreate", *services], check=True)
        for old in runtime.glob("config-*"):
            if old != generation:
                shutil.rmtree(old)
    print(f"Local monitoring configured for {context} / {namespace}. Management API forward: 18080.")


if __name__ == "__main__":
    main()
