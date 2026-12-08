#!/usr/bin/env python3
"""Create the local Generic firmware repository after Artifactory becomes healthy."""
import base64
import json
import os
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

REPOSITORY = "iot-firmware-release"


def main():
    env_file = Path(__file__).resolve().parents[1] / "monitoring/ota/local/compose.env"
    settings = dict(line.split("=", 1) for line in env_file.read_text().splitlines() if "=" in line)
    password = os.environ.get("JF_ADMIN_PASSWORD", settings["JF_ADMIN_PASSWORD"])
    port = int(os.environ.get("JF_ADMIN_PORT", settings.get("JF_ADMIN_PORT", "18082")))
    api = f"http://127.0.0.1:{port}/artifactory/api/"
    auth = base64.b64encode(f"admin:{password}".encode()).decode()
    headers = {"Authorization": f"Basic {auth}"}
    client = build_opener(ProxyHandler({}))
    with client.open(Request(api + "repositories", headers=headers), timeout=30) as response:
        repositories = json.load(response)
    for repo in repositories:
        if repo["key"] == REPOSITORY:
            if repo["type"] != "LOCAL" or repo["packageType"].lower() != "generic":
                raise SystemExit(f"{REPOSITORY} already exists with a different repository type")
            break
    else:
        data = f"localRepositories:\n  {REPOSITORY}:\n    type: generic\n".encode()
        request = Request(
            api + "system/configuration",
            data=data,
            method="PATCH",
            headers={**headers, "Content-Type": "application/yaml"},
        )
        with client.open(request, timeout=30):
            pass
    print(f"Local repository {REPOSITORY} is ready. For first-time user permissions see docs/ota.md.")


if __name__ == "__main__":
    try:
        main()
    except HTTPError as error:
        raise SystemExit(f"Local Artifactory setup failed with HTTP {error.code}") from error
