#!/usr/bin/env python3
"""Write the state of every OPA sidecar on this VM to a JSON file that Jenkins reads.

Installed on the webapp VM as /home/genome/opa-bundle-check/opa-bundle-status.py and run as genome
by the user units opa-bundle-status.{service,timer} (every 15 min). For each container named *-opa
that runs with --config-file, it records the pinned bundle version (opa-config.yaml), the
revision OPA actually serves, /health?bundles, and the download failures logged in the last
hour. Jenkins (ops_tools/opa_bundle_check.py) decides what is a problem. OPA is reachable only
inside its pod, so the HTTP calls go through a throwaway curl container in that pod.
"""
import json
import os
import re
import subprocess
import tempfile
import time

OUT = "/home/genome/jenkins-volume/jenkins-home/opa-bundle-status.json"
CURL = "docker.io/curlimages/curl:8.11.1"
RESOURCE = re.compile(r"^\s*resource:\s*\S+/([^/:\s]+):(\S+)\s*$", re.M)


def run(*args):
    # The VM's python3 is 3.6: no capture_output/text.
    return subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True, timeout=120)


def in_pod(pod, *curl_args):
    r = run("podman", "run", "--rm", "--pod", pod, CURL, "-s", "-m", "10", *curl_args)
    return r.stdout.strip()


def opa_state(name, pod):
    info = json.loads(run("podman", "inspect", name).stdout)[0]
    state = {"container": name, "pod": pod, "running": info["State"]["Running"]}
    config = next((m["Source"] for m in info["Mounts"] if m["Destination"] == "/config/opa.yaml"), None)
    if config is None:
        return None  # not a bundle-based OPA (e.g. --watch on copied files)
    with open(config) as f:
        m = RESOURCE.search(f.read())
    state["bundle"], state["pinned"] = (m.group(1), m.group(2)) if m else (None, None)
    state["revision"], state["health"] = None, None
    if state["running"] and state["pod"]:
        try:
            bundles = json.loads(in_pod(state["pod"], "http://127.0.0.1:8181/v1/data/system/bundles"))["result"]
            state["revision"] = bundles.get(state["bundle"], {}).get("manifest", {}).get("revision")
        except (ValueError, KeyError):
            pass
        code = in_pod(state["pod"], "-o", "/dev/null", "-w", "%{http_code}", "http://127.0.0.1:8181/health?bundles")
        state["health"] = int(code) if code.isdigit() else None
    logs = run("podman", "logs", "--since", "1h", name)
    state["failures_1h"] = (logs.stdout + logs.stderr).count("Bundle load failed")
    return state


def main():
    # podman 4.9: inspect has no pod name; ps fills PodName only with --pod.
    rows = run("podman", "ps", "-a", "--pod", "--filter", "name=-opa$", "--format", "{{.Names}} {{.PodName}}").stdout.splitlines()
    pairs = sorted((r.split() + [""])[:2] for r in rows if r.strip())
    opas = [s for s in (opa_state(n, p) for n, p in pairs) if s is not None]
    status = {"generated_epoch": int(time.time()), "host": os.uname().nodename, "opas": opas}
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(OUT))
    with os.fdopen(fd, "w") as f:
        json.dump(status, f, indent=1)
    os.chmod(tmp, 0o644)  # the jenkins user in its container must read it
    os.replace(tmp, OUT)  # atomic: Jenkins never reads a half-written file


if __name__ == "__main__":
    main()
