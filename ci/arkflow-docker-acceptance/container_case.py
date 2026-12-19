#!/usr/bin/env python3
"""Single-role entrypoint; Docker APIs remain outside all test containers."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import time

CASES = {"handoff", "interrupted"}
NODES = ("node-a", "node-b", "node-c")
ROLES = ("hub", *NODES)
BIN = Path("/opt/fixture/two_node_job_smoke")
FIXTURE = Path("/opt/fixture/split_acceptance.py")


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def wait_paths(paths, seconds, abort=None):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if abort is not None and abort.exists():
            raise RuntimeError("driver requested failure evidence")
        if all(p.is_file() for p in paths):
            return
        time.sleep(.1)
    raise TimeoutError(f"missing fixture files: {[p.name for p in paths if not p.is_file()]}")


def fixture(command, root, *args):
    argv = [sys.executable, str(FIXTURE), command, "--root", str(root)]
    if command != "verify":
        argv += ["--binary", str(BIN)]
    # Worker waits up to 120s for a command before its 190s execution budget.
    timeout = 120 + 190 + 30 if command == "worker" else 200
    return subprocess.check_output(argv + list(args), text=True, timeout=timeout)


def export(root):
    # No original topology.json: it contains disposable private fixture tokens.
    output = root.parent / "evidence.tar.gz"
    p = root / "topology.json"
    if p.is_file():
        value = json.loads(p.read_text())
        keys = ("mode", "case", "binary_sha256", "hub_kernel_sha256", "hub_netns", "hub", "nodes")
        (root / "topology-public.json").write_text(json.dumps({k: value[k] for k in keys}, sort_keys=True))
    accepted = {"hub.log", "finish.json", "verified.json", "docker-runtime-proof.json",
                "topology-public.json", "node-a.initial", "node-b.initial", "node-c.standby"}
    partial = output.with_suffix(".partial")
    with tarfile.open(partial, "x:gz") as tf:
        for p in sorted(root.iterdir()):
            if p.is_file() and (p.name in accepted or p.name.startswith(("agent-", "ready-", "launched-", "ended-"))):
                tf.add(p, arcname="topology.json" if p.name == "topology-public.json" else p.name)
        for p in sorted(root.glob("checkpoints/*/manifest.json")):
            tf.add(p, arcname=p.relative_to(root).as_posix())
    partial.replace(output)


def validate_proof(root, layout, proof):
    roles = proof["roles"]
    require(set(roles) == set(ROLES), "expected four Docker-inspected containers")
    require(proof["network"]["internal"] and proof["network"]["driver"] == "bridge",
            "expected a private internal Docker bridge")
    for field in ("id", "netns", "sandbox_id"):
        vals = {v[field] for v in roles.values()}
        require(len(vals) == 4 and all(vals), f"four different Docker {field}s required")
    require(len({v["volume"] for v in roles.values()}) == 1, "expected one shared checkpoint volume")
    require(roles["hub"]["netns"] == layout["hub_netns"], "Hub namespace differs from Docker exec")
    require(roles["hub"]["ip"] == layout["hub"]["ip"], "Hub network IP differs")
    for node in NODES:
        ready = json.loads((root / f"ready-{node}.json").read_text())
        require(roles[node]["ip"] == layout["nodes"][node]["ip"], f"{node} network IP differs")
        require(roles[node]["netns"] == ready["netns"], f"{node} namespace differs from Docker exec")


def main():
    os.umask(0o077)
    role = sys.argv[1]
    case = os.environ["ACCEPTANCE_CASE"]
    prefix = os.environ["ACCEPTANCE_PREFIX"]
    require(role in ROLES and case in CASES, "invalid fixture role or case")
    root = Path("/handoff") / case
    if role != "hub":
        wait_paths([root / "topology.json"], 60)
        print(fixture("worker", root, "--node", role), end="")
        return
    try:
        print(fixture("init", root, "--mode", "container", "--case", case,
                      "--hub-ip", prefix+".10", "--a-ip", prefix+".11",
                      "--b-ip", prefix+".12", "--c-ip", prefix+".13"), end="", flush=True)
        proof_path = root / "docker-runtime-proof.json"
        wait_paths([proof_path, *[root / f"ready-{n}.json" for n in NODES]], 60,
                   abort=root / "failure-export.request")
        validate_proof(root, json.loads((root/"topology.json").read_text()), json.loads(proof_path.read_text()))
        print(fixture("hub", root), end="", flush=True)
        wait_paths([root / f"ended-{n}.json" for n in NODES], 15)
        output = fixture("verify", root, "--require-container")
        (root / "verified.json").write_text(output)
        print(output, end="", flush=True)
    except Exception as original:
        if root.is_dir():
            # Preserve the cause even if collecting partial evidence also fails.
            try:
                finish_and_export(root)
            except (OSError, ValueError, KeyError, tarfile.TarError) as cleanup:
                print(f"failure evidence incomplete: {cleanup} (original: {original})", file=sys.stderr)
        raise
    else:
        export(root)


def finish_and_export(root, seconds=15):
    finish = root / "finish.json"
    if not finish.exists():
        tmp = root / ".aborted.tmp"
        tmp.write_text('{"returncode":1}\n')
        tmp.replace(finish)
    # Include issued starts as well as published launches to cover handoff races.
    ended = [root / f"ended-{n}.json" for n in NODES
             if any((root / f"{prefix}-{n}.json").exists() for prefix in ("start", "launched"))]
    if ended:
        try:
            wait_paths(ended, seconds)
        except TimeoutError as err:
            print(f"exporting partial worker diagnostics: {err}", file=sys.stderr)
    export(root)


if __name__ == "__main__":
    main()
