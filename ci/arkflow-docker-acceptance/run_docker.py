#!/usr/bin/env python3
"""Run one Compose case and collect bounded, sanitized Docker evidence."""
import argparse
from ipaddress import IPv4Address, IPv4Network
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys

NODES = ("node-a", "node-b", "node-c")
ROLES = ("hub", *NODES)
HERE = Path(__file__).resolve().parent
NETWORKS = tuple(IPv4Network(n) for n in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"))


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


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
                    host["ReadonlyRootfs"] and not host.get("PortBindings") and "ALL" in host["CapDrop"],
                    f"unexpected runtime permissions or exposed ports on {role}")
            nets = value["NetworkSettings"]["Networks"]
            require(set(nets) == {network["Name"]}, f"unexpected network attachment on {role}")
            mounts = value["Mounts"]
            shared = [m for m in mounts if m["Destination"] == "/handoff"]
            require(len(shared) == 1 and shared[0]["Type"] == "volume" and shared[0]["RW"] and
                    all(m in shared or (m["Type"] == "tmpfs" and m["Destination"] == "/tmp")
                        for m in mounts), f"unexpected mount on {role}")
            volume = shared[0]["Name"]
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
            teardown(run, compose, ids.get("hub"), out, project, args.case)
    require((out / "fixture-evidence.tar.gz").is_file(), "Docker completed without fixture evidence")


def teardown(run, compose, hub, out, project, case):
    # Diagnostics must not prevent other collection or replace the original error.
    errors = []

    def attempt(*cmd, timeout=30):
        try:
            r = run(*cmd, timeout=timeout, check=False)
            if r.returncode == 0:
                return r
            errors.append(f"{cmd[0]}: {r.stderr.strip()}")
        except (OSError, subprocess.SubprocessError) as err:
            errors.append(str(err))
        return None

    collected = False
    partial = out / ".fixture-evidence.partial"
    try:
        logs = attempt(*compose, "logs", "--no-color")
        if logs is not None:
            (out / "compose.log").write_text(logs.stdout + logs.stderr)
        if not hub:
            found = attempt(*compose, "ps", "-a", "-q", "hub")
            hub = found.stdout.strip() if found else ""
        if hub:
            src = f"{hub}:/handoff/evidence.tar.gz"
            cp = attempt("docker", "cp", src, str(partial))
            if cp is None:
                # Wake a Hub that is still waiting for proof. Its own exporter
                # applies the allowlist; never fall back to copying the raw volume.
                attempt("docker", "exec", hub, "touch", f"/handoff/{case}/failure-export.request",
                        timeout=5)
                attempt("docker", "wait", hub, timeout=25)
                cp = attempt("docker", "cp", src, str(partial))
            if cp is not None and partial.is_file():
                partial.replace(out / "fixture-evidence.tar.gz")
                collected = True
    except OSError as err:
        errors.append(str(err))
    finally:
        if not collected:
            msg = f"Fixture archive unavailable: keeping volume {project}_checkpoints if created."
            errors.append(msg)
            print(msg, file=sys.stderr)
        # Removing the containers does not remove the named volume without -v.
        attempt(*compose, "down", *(["--volumes"] if collected else []), "--timeout", "8", timeout=45)
        if errors:
            try:
                (out / "artifact-copy.log").write_text("\n".join(errors) + "\n")
            except OSError as err:
                print(f"Could not save collection log: {err}", file=sys.stderr)
        try:
            partial.unlink(missing_ok=True)
        except OSError as err:
            print(f"Could not discard partial archive: {err}", file=sys.stderr)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--case", choices=("handoff", "interrupted"), required=True)
    p.add_argument("--image", required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--prefix", default="172.29.248")
    run_case(p.parse_args())
