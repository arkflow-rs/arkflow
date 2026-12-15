"""Launch a new fleet for every stage. Never fall back from Docker to processes."""
from contextlib import ExitStack
from ipaddress import IPv4Address
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile

from fixture import TEST, collect, environment, seed, workdir

HERE = Path(__file__).resolve().parent


def processes(binary, request, out):
    """Linux loopback smoke with the same test binary and independent work directories."""
    with tempfile.TemporaryDirectory() as temp, ExitStack() as stack:
        root = Path(temp)
        config = seed(root, request)
        children = []
        try:
            for i in range(len(config["ips"])):
                home = workdir(root, config, i, root)
                log = stack.enter_context((out / f"worker-{i}.log").open("w"))
                children.append(subprocess.Popen(
                    [binary, *TEST], cwd=home, env=environment(root, config, i, "process"),
                    stdout=log, stderr=subprocess.STDOUT))
            for i, child in enumerate(children):
                if child.wait(timeout=150):
                    raise RuntimeError(f"worker {i} failed: see {out}")
            result = collect(root, request)
            result["pids"] = [c.pid for c in children]
            return result
        finally:
            for child in children:
                if child.poll() is None:
                    child.kill()
                    child.wait()


def inspect_fleet(containers, network, roles):
    """Require a private bridge, no host mounts, separate sandboxes and one fresh volume."""
    assert network["Driver"] == "bridge" and network["Internal"]
    assert set(network["Containers"]) == {c["Id"] for c in containers}
    by_role = {c["Config"]["Labels"]["com.docker.compose.service"]: c for c in containers}
    assert len(containers) == len(roles) and set(by_role) == set(roles)
    proof = {"network": network["Id"], "nodes": []}
    images, volumes = set(), set()
    for role in roles:
        c = by_role[role]
        host = c["HostConfig"]
        assert c["State"]["Running"] and c["Config"]["User"] == "10001:10001"
        assert host["ReadonlyRootfs"] and not host["Privileged"] and not host.get("PortBindings")
        assert "ALL" in host["CapDrop"] and not host.get("CapAdd")
        assert any(x.startswith("no-new-privileges") for x in host["SecurityOpt"])
        # Compose versions expose tmpfs under HostConfig or as a typed mount.
        assert "/tmp" in (host.get("Tmpfs") or {}) or any(
            m["Type"] == "tmpfs" and m["Destination"] == "/tmp" for m in c["Mounts"])
        peers = c["NetworkSettings"]["Networks"]
        assert set(peers) == {network["Name"]}
        endpoint = peers[network["Name"]]
        assert endpoint["NetworkID"] == network["Id"]
        ip = IPv4Address(endpoint["IPAddress"])
        assert ip.is_private and not ip.is_loopback
        mounts = [m for m in c["Mounts"] if (m["Type"], m["Destination"]) != ("tmpfs", "/tmp")]
        assert len(mounts) == 1 and mounts[0]["Type"] == "volume"
        assert mounts[0]["Destination"] == "/handoff" and mounts[0]["RW"]
        volumes.add(mounts[0]["Name"])
        images.add(c["Image"])
        proof["nodes"].append({"id": c["Id"], "ip": str(ip),
                               "sandbox": c["NetworkSettings"]["SandboxID"]})
    for key in ("id", "ip", "sandbox"):
        values = {n[key] for n in proof["nodes"]}
        assert all(values) and len(values) == len(roles), f"reused {key}"
    proof["volume"], = volumes
    proof["image"], = images
    return proof


def containers(image, request, out):
    project = "arkflow-cold-" + secrets.token_hex(6)
    env = dict(os.environ, ARKFLOW_COLD_IMAGE=image)
    compose = ["docker", "compose", "-f", str(HERE / "compose.yaml"), "-p", project]
    roles = [f"worker-{i}" for i in range(len(request["ips"]))]

    def run(*cmd, timeout=30, data=None, check=True):
        return subprocess.run(cmd, text=True, input=data, env=env, capture_output=True,
                              check=check, timeout=timeout)

    try:
        run(*compose, "up", "-d", "--no-build", "--pull", "never", *roles, timeout=60)
        ids = run(*compose, "ps", "-q", *roles).stdout.split()
        if len(ids) != len(roles):
            raise RuntimeError(f"expected {len(roles)} running workers, got {ids}")
        network, = json.loads(run("docker", "network", "inspect", project + "_isolated").stdout)
        proof = inspect_fleet(json.loads(run("docker", "inspect", *ids).stdout), network, roles)
        (out / "runtime.json").write_text(json.dumps(proof, indent=2))
        request["ips"] = [n["ip"] for n in proof["nodes"]]
        result = run("docker", "exec", "-i", proof["nodes"][0]["id"],
                     "python3", "-B", "/opt/fixture/fixture.py", "drive",
                     data=json.dumps(request), timeout=175)
        statuses = run("docker", "wait", *ids).stdout.split()
        if statuses != ["0"] * len(ids):
            raise RuntimeError(f"container exits: {statuses}")
        return dict(json.loads(result.stdout), docker=proof)
    except subprocess.CalledProcessError as err:
        (out / "docker-error.log").write_text(err.stderr or "")
        raise
    finally:
        try:
            logs = run(*compose, "logs", "--no-color", check=False)
            (out / "compose.log").write_text(logs.stdout + logs.stderr)
        finally:
            run(*compose, "down", "--volumes", "--timeout", "8", timeout=45)
