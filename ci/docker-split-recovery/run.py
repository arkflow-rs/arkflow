#!/usr/bin/env python3
"""Run one Compose case and collect bounded, sanitized Docker evidence."""
import argparse
from ipaddress import IPv4Address, IPv4Network
import json
import os
from pathlib import Path
import secrets
import signal
import subprocess
import sys

NODES = ("node-a", "node-b", "node-c")
ROLES = ("hub", *NODES)
HERE = Path(__file__).resolve().parent
NETWORKS = tuple(IPv4Network(n) for n in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"))


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def handoff_volume_name(mounts, role):
    shared = [m for m in mounts if m["Destination"] == "/handoff"]
    require(len(shared) == 1 and shared[0]["Type"] == "volume" and shared[0]["RW"] and
            all(m in shared or (m["Type"] == "tmpfs" and m["Destination"] == "/tmp")
                for m in mounts), f"unexpected mount on {role}")
    return shared[0]["Name"]


def run_case(args):
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    base = args.prefix
    ip = IPv4Address(base+".10")
    require(any(ip in net for net in NETWORKS), "fixture network must be RFC1918")
    project = "arkflowac-" + secrets.token_hex(6)
    env = dict(os.environ, ARKFLOW_ACCEPTANCE_IMAGE=args.image,
               ARKFLOW_CASE=args.case, ARKFLOW_PREFIX=base)
    compose = ["docker", "compose", "-f", str(HERE / "compose.yaml"), "-p", project]

    def run(*cmd, timeout=30, data=None, check=True):
        return subprocess.run(cmd, check=check, text=True, input=data, env=env,
                              capture_output=True, timeout=timeout)

    ids, attempted = {}, False
    try:
        config = run(*compose, "config", "--format", "json")
        (out / "compose-render.json").write_text(config.stdout)
        attempted = True
        run(*compose, "up", "-d", "--no-build", "--pull", "never", timeout=60)
        ids = {r: run(*compose, "ps", "-q", r).stdout.strip() for r in ROLES}
        require(len(set(ids.values())) == 4 and all(ids.values()), "four running Docker containers required")
        containers = json.loads(run("docker", "inspect", *ids.values()).stdout)
        by_id = {c["Id"]: c for c in containers}
        network = json.loads(run("docker", "network", "inspect", project + "_isolated").stdout)[0]
        require(network["Internal"] and network["Driver"] == "bridge", "not a private Docker bridge")
        require(set(network["Containers"]) == set(by_id), "unexpected private network participants")
        proof = {"network": {"id": network["Id"], "internal": True, "driver": network["Driver"]}, "roles": {}}
        volumes, images = set(), set()
        for role, short_id in ids.items():
            matches = [v for k, v in by_id.items() if k.startswith(short_id)]
            require(len(matches) == 1, f"unable to resolve container {role}")
            value = matches[0]
            host = value["HostConfig"]
            require(value["State"]["Running"] and not host["Privileged"] and
                    host["ReadonlyRootfs"] and not host.get("PortBindings") and "ALL" in host["CapDrop"]
                    and any(opt.startswith("no-new-privileges") for opt in host.get("SecurityOpt") or []),
                    f"unexpected runtime permissions or exposed ports on {role}")
            nets = value["NetworkSettings"]["Networks"]
            require(set(nets) == {network["Name"]}, f"unexpected network attachment on {role}")
            volume = handoff_volume_name(value["Mounts"], role)
            volumes.add(volume)
            images.add(value["Image"])
            proof["roles"][role] = {
                "id": value["Id"], "sandbox_id": value["NetworkSettings"]["SandboxID"],
                "ip": nets[network["Name"]]["IPAddress"], "volume": volume,
                "host_pid": value["State"]["Pid"],
                "netns": run("docker", "exec", short_id, "readlink", "/proc/self/ns/net").stdout.strip(),
            }
        require(len(images) == len(volumes) == 1, "fixture images or checkpoint volumes differ")
        proof["image"] = next(iter(images))
        (out / "docker-runtime-proof.json").write_text(json.dumps(proof, indent=2))
        installer = (
            "from pathlib import Path; import sys,time; "
            "p=Path(sys.argv[1]); "
            "d=time.monotonic()+15; "
            "exec('while not p.is_dir() and time.monotonic()<d:\\n time.sleep(.1)'); "
            "tmp=p/'.docker-proof.tmp'; tmp.write_text(sys.stdin.read()); tmp.replace(p/'docker-runtime-proof.json')"
        )
        run("docker", "exec", "-i", ids["hub"], "python3", "-c", installer,
            "/handoff/"+args.case, data=json.dumps(proof), timeout=22)
        status = run("docker", "wait", *ids.values(), timeout=230).stdout.split()
        require(status == ["0", "0", "0", "0"], f"Docker role exits do not all indicate success: {status}")
        print(f"{args.case}: four real Docker roles completed; manifest and PID-owned TCP evidence exported")
    except subprocess.CalledProcessError as e:
        (out / "docker-command-error.log").write_text((e.stdout or "")+"\n"+(e.stderr or ""))
        raise
    finally:
        if attempted:
            try:
                logs = run(*compose, "logs", "--no-color", check=False)
                (out / "compose.log").write_text(logs.stdout + logs.stderr)
                if ids.get("hub"):
                    cp = run("docker", "cp", f"{ids['hub']}:/handoff/evidence.tar.gz",
                             str(out / "fixture-evidence.tar.gz"), check=False)
                    if cp.returncode:
                        (out / "artifact-copy.log").write_text(cp.stderr)
            finally:
                cleanup = run(*compose, "down", "--volumes", "--timeout", "8", check=False, timeout=45)
            (out / "cleanup.log").write_text(cleanup.stdout + cleanup.stderr)
    require(cleanup.returncode == 0, "test's isolated Compose project did not clean up")
    require((out / "fixture-evidence.tar.gz").is_file(), "Docker completed without fixture evidence")


def interrupted(signum, _frame):
    raise InterruptedError(f"fixture runner received signal {signum}")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--case", choices=("handoff", "interrupted"), required=True)
    p.add_argument("--image", required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--prefix", default="172.29.248")
    try:
        run_case(p.parse_args())
    except (OSError, RuntimeError, subprocess.SubprocessError) as e:
        sys.exit(f"Docker split recovery failed: {e}")
