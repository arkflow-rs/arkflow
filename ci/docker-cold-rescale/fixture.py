"""Run the ignored Rust worker. The container never needs a Docker client."""
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tempfile
import time

ROOT = Path("/handoff")
TEST = ["--ignored", "--exact", "agent::cold_rescale::worker", "--nocapture"]
OBJECT = re.compile(
    r"checkpoints/cut-[0-2]/(?:manifest\.json|split-plan-v1-[23]-[0-9a-f]{64}/state-[0-9]+\.json)"
)


def seed(root, request):
    """A new empty volume per run. No KV directories, older cuts or partial manifests."""
    store = root / "store"
    store.mkdir()
    for name, data in request["objects"].items():
        if not OBJECT.fullmatch(name):
            raise ValueError(f"invalid checkpoint path: {name!r}")
        path = store / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data.encode())
    phase = root / f"phase-{request['epoch']}"
    phase.mkdir()
    (phase / "key").write_bytes(secrets.token_bytes(32))
    if request["missing"]:
        (phase / "missing-object").touch()
    incoming = {p.relative_to(store).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
                for p in store.rglob("*") if p.is_file()}
    config = {"ips": request["ips"], "epoch": request["epoch"], "incoming": incoming}
    (root / "go.tmp").write_text(json.dumps(config))
    (root / "go.tmp").rename(root / "go.json")
    return config


def workdir(root, config, part, parent):
    work = Path(tempfile.mkdtemp(prefix="worker-", dir=parent))
    first = {"directory": work.name, "entries": [p.name for p in work.iterdir()]}
    if first["entries"]:
        raise RuntimeError("work directory not empty")
    phase = root / f"phase-{config['epoch']}"
    (phase / f"work-{part}.json").write_text(json.dumps(first))
    return work


def environment(root, config, part, mode):
    return dict(os.environ, ARKFLOW_COLD_ROOT=str(root), ARKFLOW_COLD_MODE=mode,
                ARKFLOW_COLD_EPOCH=str(config["epoch"]), ARKFLOW_COLD_PART=str(part),
                ARKFLOW_COLD_WIDTH=str(len(config["ips"])), ARKFLOW_COLD_IPS=",".join(config["ips"]))


def collect(root, request):
    """Export evidence and just the aggregate cut. Never export the random phase key."""
    epoch = request["epoch"]
    store = root / "store"
    phase = root / f"phase-{epoch}"
    evidence = {p.stem: json.loads(p.read_bytes()) for p in phase.glob("*.json")}
    for name, raw in request["objects"].items():
        if (store / name).read_bytes() != raw.encode():
            raise RuntimeError(f"restoring modified checkpoint {name}")
    objects = {}
    cut = f"checkpoints/cut-{epoch}/manifest.json"
    if request["missing"]:
        if (store / cut).exists():
            raise RuntimeError("incomplete restore committed a new cut")
    else:
        objects[cut] = (store / cut).read_bytes().decode()
        for ref in json.loads(objects[cut])["state_snapshots"]:
            name = ref["uri"]
            if not OBJECT.fullmatch(name):
                raise ValueError(f"invalid snapshot path: {name!r}")
            objects[name] = (store / name).read_bytes().decode()
    incoming = json.loads((root / "go.json").read_bytes())["incoming"]
    return {"phase": evidence, "objects": objects, "incoming": incoming}


def wait(path, timeout, *, present=True):
    deadline = time.monotonic() + timeout
    while path.exists() != present:
        if time.monotonic() > deadline:
            raise TimeoutError(f"timed out waiting for {path.name}")
        time.sleep(0.05)


def drive():
    # Only runs in worker 0 after the external driver has inspected all nodes.
    request = json.load(sys.stdin)
    try:
        seed(ROOT, request)
        for i in range(len(request["ips"])):
            wait(ROOT / f"done-{i}", 155)
        result = collect(ROOT, request)
        with Path("/opt/fixture/arkflow_server").open("rb") as binary:
            result["binary_sha256"] = hashlib.file_digest(binary, "sha256").hexdigest()
        print(json.dumps(result), flush=True)
    finally:
        (ROOT / "release.tmp").write_text(str(os.getpid()))
        (ROOT / "release.tmp").rename(ROOT / "release")


def worker(part):
    wait(ROOT / "go.json", 80)
    config = json.loads((ROOT / "go.json").read_bytes())
    home = workdir(ROOT, config, part, "/tmp")
    result = subprocess.run(["/opt/fixture/arkflow_server", *TEST], cwd=home,
                            env=environment(ROOT, config, part, "docker"), timeout=150)
    (ROOT / f"done-{part}").touch()
    wait(ROOT / "release", 175)
    if part == 0:
        # Do not tear down this container while docker exec is still exporting.
        controller = int((ROOT / "release").read_text())
        wait(Path(f"/proc/{controller}"), 15, present=False)
    return result.returncode


if __name__ == "__main__":
    if sys.argv[1] == "drive":
        drive()
    else:
        sys.exit(worker(int(sys.argv[1])))
