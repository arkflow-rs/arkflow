#!/usr/bin/env python3
"""Container entrypoint for the opt-in split-recovery integration tests."""
import hashlib
import json
import os
import secrets
import socket
import subprocess
import sys
import tarfile
import time
from collections import Counter
from ipaddress import IPv4Address
from pathlib import Path

NODES = ("node-a", "node-b", "node-c")
ROLES = ("hub", *NODES)
SOURCES = ("source-a", "source-b")
BOOT_IDS = dict(zip(NODES, ("node-a.initial", "node-b.initial", "node-c.standby")))
CASES = {
    "handoff": ("spare_replaces_lost_owner_while_inputs_continue", "split-spare"),
    "interrupted": ("spare_recovery_ignores_interrupted_periodic_round", "split-spare-interrupted"),
}
DIRECTIONS = {
    ("node-a", "node-b"), ("node-b", "node-a"),
    ("node-b", "node-c"), ("node-c", "node-b"),
}
AGENT_TEST = "split_recovery::lost_split_source_restarts_survivor_from_one_committed_cut"
BINARY = Path("/opt/fixture/two_node_job_smoke")
BOOT_ID = Path("/proc/sys/kernel/random/boot_id")


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def load(path):
    return json.loads(path.read_text())


def put(path, value):
    pending = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with pending.open("x") as f:
        json.dump(value, f, sort_keys=True)
        f.write("\n")
    os.replace(pending, path)


def wait_paths(paths, seconds):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if all(p.is_file() for p in paths):
            return
        time.sleep(.05)
    raise TimeoutError(f"missing fixture files: {[p.name for p in paths if not p.is_file()]}")


def endpoint(layout, role):
    return layout["hub"] if role == "hub" else layout["nodes"][role]


def label(ep):
    return f"{ep['ip']}:{ep['port']}"


def namespace():
    return str(Path("/proc/self/ns/net").readlink())


def check_bind(ep):
    with socket.socket() as sock:
        sock.bind((ep["ip"], ep["port"]))


def configure(root, case, prefix):
    endpoints = {
        role: {"ip": str(IPv4Address(f"{prefix}.{10 + i}")), "port": 43100 + i}
        for i, role in enumerate(ROLES)
    }
    check_bind(endpoints["hub"])
    layout = {
        "mode": "container",
        "case": case,
        "binary_sha256": digest(BINARY),
        "hub_kernel_sha256": digest(BOOT_ID),
        "hub_netns": namespace(),
        "hub": endpoints["hub"],
        "nodes": {node: endpoints[node] for node in NODES},
        "state_root": f"/tmp/arkflow-split-recovery-{secrets.token_hex(12)}",
        "operator_token": secrets.token_urlsafe(32),
        "node_token": secrets.token_urlsafe(32),
        "data_plane_secret": secrets.token_urlsafe(32),
    }
    root.mkdir(mode=0o700, exist_ok=False)
    put(root / "topology.json", layout)
    return layout


def clean_env(layout):
    # No production ArkFlow settings, credentials or proxies are inherited.
    env = {
        k: v for k, v in os.environ.items()
        if not k.startswith("ARKFLOW_") and not k.lower().endswith("_proxy")
    }
    addresses = [layout["hub"]["ip"], *(v["ip"] for v in layout["nodes"].values())]
    env.update(RUST_BACKTRACE="1", TZ="UTC", NO_PROXY=",".join(addresses))
    return env


def wait_start(root, node):
    deadline = time.monotonic() + 120
    request = root / f"start-{node}.json"
    while time.monotonic() < deadline:
        if (root / "finish.json").exists():
            return None
        if request.is_file():
            return load(request)
        time.sleep(.025)
    raise TimeoutError(f"{node} never received a fixture start")


def decode_address(value):
    address, port = value.split(":")
    ip = socket.inet_ntoa(bytes.fromhex(address)[::-1])
    return f"{ip}:{int(port, 16)}"


def sockets(pid, node, layout):
    """Witness established data-plane connections owned by this Agent PID."""
    proc = Path(f"/proc/{pid}")
    inodes = set()
    try:
        for fd in (proc / "fd").iterdir():
            try:
                target = str(fd.readlink())
            except FileNotFoundError:
                continue
            if target.startswith("socket:["):
                inodes.add(target[8:-1])
        lines = (proc / "net" / "tcp").read_text().splitlines()[1:]
    except FileNotFoundError:
        return set()
    targets = {label(layout["nodes"][p]): p for p in NODES if p != node}
    observed = set()
    for row in lines:
        fields = row.split()
        if len(fields) > 9 and fields[3] == "01" and fields[9] in inodes:
            remote = decode_address(fields[2])
            if remote in targets:
                observed.add((node, targets[remote], decode_address(fields[1]), remote))
    return observed


def supervise(root, node, layout, env, boot):
    stop = root / f"stop-{node}.json"
    observed, visibility_errors = set(), set()
    reason = "unexpected-exit"
    with (root / f"agent-{node}.log").open("x") as log:
        proc = subprocess.Popen(
            [str(BINARY), "--exact", AGENT_TEST, "--nocapture"],
            env=env, stdout=log, stderr=subprocess.STDOUT,
        )
        deadline = time.monotonic() + 190
        try:
            put(root / f"launched-{node}.json", {
                "node_id": node, "boot_id": boot,
                "agent_pid": proc.pid, "fresh_local_state": True,
            })
            while proc.poll() is None:
                try:
                    observed.update(sockets(proc.pid, node, layout))
                except PermissionError as e:
                    visibility_errors.add(f"kernel socket inspection denied: {e.errno}")
                if stop.is_file():
                    reason = load(stop)["reason"]
                    require(reason in {"hard-kill", "shutdown"}, "unknown fixture stop reason")
                    if reason == "hard-kill":
                        proc.kill()
                    else:
                        proc.terminate()
                    break
                if (root / "finish.json").is_file():
                    reason = "controller-finished"
                    proc.terminate()
                    break
                if time.monotonic() >= deadline:
                    reason = "worker-budget"
                    proc.kill()
                    break
                time.sleep(.025)
        finally:
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
            put(root / f"ended-{node}.json", {
                "node_id": node, "agent_pid": proc.pid, "reason": reason,
                "returncode": proc.returncode, "observed_established": sorted(observed),
                "visibility_errors": sorted(visibility_errors),
            })
    require(reason in {"hard-kill", "shutdown", "controller-finished"},
            f"{node} stopped for {reason} (exit {proc.returncode})")


def worker(root, node):
    wait_paths([root / "topology.json"], 60)
    layout = load(root / "topology.json")
    require(digest(BINARY) == layout["binary_sha256"], "Agent executable differs from the Hub's")
    (root / f"worker-lock-{node}").mkdir()
    ep = endpoint(layout, node)
    check_bind(ep)
    put(root / f"ready-{node}.json", {
        "node_id": node, "endpoint": label(ep), "kernel_sha256": digest(BOOT_ID),
        "netns": namespace(), "binary_sha256": layout["binary_sha256"], "worker_pid": os.getpid(),
    })
    req = wait_start(root, node)
    if req is None:
        return
    boot, job, keys = req["boot_id"], req["job_id"], req["keys"]
    require(boot == BOOT_IDS[node] and job == CASES[layout["case"]][1] and keys == 3,
            "unknown fixture start")
    live_state = Path(layout["state_root"]) / "jobs" / job / f"node-{node}"
    require(not live_state.exists(), "Agent must start with fresh per-node live state")
    env = clean_env(layout)
    env.update(
        ARKFLOW_TEST_SPLIT_AGENT_BOOT=boot,
        ARKFLOW_TEST_SPLIT_JOB=job,
        ARKFLOW_TEST_SPLIT_KEYS=str(keys),
        ARKFLOW_TEST_SPLIT_ROOT=str(root),
        ARKFLOW_TEST_SPLIT_HUB=f"http://{label(layout['hub'])}",
        ARKFLOW_TEST_SPLIT_HOST=ep["ip"],
        ARKFLOW_TEST_SPLIT_PORT=str(ep["port"]),
        ARKFLOW_TEST_SPLIT_NODE_TOKEN=layout["node_token"],
        ARKFLOW_DATA_PLANE_SECRET=layout["data_plane_secret"],
    )
    supervise(root, node, layout, env, boot)


def validate_runtime(root, layout, proof):
    roles = proof["roles"]
    require(set(roles) == set(ROLES), "expected four Docker-inspected roles")
    require(proof["network"]["internal"] and proof["network"]["driver"] == "bridge",
            "expected a private internal Docker bridge")
    for field, name in (("id", "container IDs"), ("netns", "network namespaces"),
                        ("sandbox_id", "sandbox IDs")):
        values = {r[field] for r in roles.values()}
        require(len(values) == 4 and all(values), f"expected four different Docker {name}")
    require(len({r["volume"] for r in roles.values()}) == 1, "expected one shared checkpoint volume")
    require(roles["hub"]["netns"] == layout["hub_netns"], "Hub network namespace mismatch")
    require(roles["hub"]["ip"] == layout["hub"]["ip"], "Hub network IP mismatch")
    kernels, identities = {layout["hub_kernel_sha256"]}, set()
    for node in NODES:
        ready = load(root / f"ready-{node}.json")
        require(ready["node_id"] == node, "worker identity mismatch")
        require(ready["binary_sha256"] == layout["binary_sha256"], "different Agent executable")
        require(roles[node]["ip"] == layout["nodes"][node]["ip"], f"{node} network IP mismatch")
        require(roles[node]["netns"] == ready["netns"], f"{node} network namespace mismatch")
        identities.add((ready["netns"], ready["worker_pid"]))
        kernels.add(ready["kernel_sha256"])
    require(len(kernels) == 1 and len(identities) == 3, "expected three workers on one kernel")


def verify_recovery(result, manifest, case, pending_sealed):
    test, job = CASES[case]
    require(result["schema"] == 1 and result["job_id"] == job, f"unexpected {test} result")
    cut = result["committed_checkpoint"]
    require(result["recovery_generation"] == 2 and result["published_while_recovering"] == 18,
            "replacement generation and live input frontier were not observed")
    require(set(result["initial_assignment"].values()) == {"node-a", "node-b"},
            "unexpected initial owners")
    require(set(result["recovered_assignment"].values()) == {"node-b", "node-c"},
            "replacement did not take ownership")
    tasks = {f"{op}-{branch}-0" for op in ("source", "count", "sink") for branch in ("a", "b")}
    require(set(result["initial_assignment"]) == set(result["recovered_assignment"]) == tasks,
            "expected one owner for each of six tasks")
    require(manifest["checkpoint_id"] == cut and manifest["generation"] == 1
            and manifest["in_flight_barrier"] == {"checkpoint_id": cut, "generation": 1}
            and {task["task_id"] for task in manifest["task_attempts"]} == tasks,
            "not the same committed generation-one checkpoint")
    pending = result["interrupted_checkpoint"]
    if case == "interrupted":
        require(pending and pending != cut and not pending_sealed,
                "the interrupted checkpoint must be distinct and unsealed")
    else:
        require(pending is None, "ordinary handoff did not interrupt a checkpoint")
    outputs = {}
    expected = Counter({i: 1 + (8 <= i < 12) for i in range(24)})
    for source in SOURCES:
        positions = manifest["source_positions_by_task"][f"{source}-0"]
        require([p["offset"] for p in positions] == [8], f"{source}: wrong committed offset")
        prior = result["before_failure"][source]
        during = result["after_recovery"]["18"][source]
        final = result["after_recovery"]["24"][source]
        require([p["acknowledged"] for p in (prior, during, final)] == [12, 18, 24],
                f"{source}: incomplete input frontiers")
        require([p["restored"] for p in (prior, during, final)] == [[], [8], [8]],
                f"{source}: wrong restore offsets")
        baseline = [[i, i // 3 + 1] for i in range(12)]
        require(prior["rows"] == baseline, f"{source}: wrong pre-fault output")
        task = f"{source}-0"
        stayed = result["initial_assignment"][task] == result["recovered_assignment"][task]
        for output, frontier in ((during, 18), (final, 24)):
            replay = [[i, i // 3 + 1] for i in range(8, frontier)]
            require(output["rows"] == (baseline if stayed else []) + replay,
                    f"{source}: wrong keyed output at frontier {frontier}")
        counts = [v[1] for v in final["rows"][-3:]]
        require(counts == [8, 8, 8], f"{source}: incorrect keyed state")
        observed = final["rows"] if stayed else prior["rows"] + final["rows"]
        seen = Counter(row[0] for row in observed)
        require(seen == expected, f"{source}: unexpected output multiplicity {seen}")
        outputs[source] = {"offset": 8, "confirmed_through": 24, "unique": len(seen),
                           "writes": sum(seen.values()), "per_key": counts,
                           "replayed": sorted(k for k, count in seen.items() if count > 1)}
    return outputs


def verify(root, layout, proof):
    result = load(root / "recovery-result.json")
    committed = result["committed_checkpoint"]
    interrupted = result["interrupted_checkpoint"]
    manifest = load(root / "checkpoints" / committed / "manifest.json")
    pending_sealed = bool(interrupted and
                          (root / "checkpoints" / interrupted / "manifest.json").is_file())
    outputs = verify_recovery(result, manifest, layout["case"], pending_sealed)
    observed = set()
    for node in NODES:
        ready = load(root / f"ready-{node}.json")
        launched = load(root / f"launched-{node}.json")
        ended = load(root / f"ended-{node}.json")
        require(launched["node_id"] == ended["node_id"] == node, "Agent identity mismatch")
        require(launched["boot_id"] == BOOT_IDS[node] and launched["fresh_local_state"],
                f"{node} boot or local state invalid")
        require(launched["agent_pid"] == ended["agent_pid"] != ready["worker_pid"],
                f"{node} worker did not launch and reap its own Agent process")
        expected = "hard-kill" if node == "node-a" else "shutdown"
        require(ended["reason"] == expected, f"{node} unexpected stop: {ended['reason']}")
        if node == "node-a":
            require(ended["returncode"] == -9, "original Agent did not receive SIGKILL")
        for sender, dest, _, remote in ended["observed_established"]:
            require(sender == node and remote == label(layout["nodes"][dest]),
                    "invalid TCP witness")
            observed.add((sender, dest))
    require(DIRECTIONS <= observed, f"missing established shuffle directions: {DIRECTIONS - observed}")
    return {
        "scenario": layout["case"], "independent_kernels": 1,
        "network_namespaces": len({r["netns"] for r in proof["roles"].values()}),
        "tcp_directions": sorted(observed), "common_cut": committed,
        "interrupted_round": interrupted, "sources": outputs, "exactly_once": False,
    }


def export(root):
    # Never export topology.json: the live copy contains disposable tokens.
    p = root / "topology.json"
    if p.is_file():
        keys = ("mode", "case", "binary_sha256", "hub_kernel_sha256", "hub_netns", "hub", "nodes")
        layout = load(p)
        put(root / "topology-public.json", {k: layout[k] for k in keys})
    files = {"hub.log", "recovery-result.json", "finish.json", "verified.json",
             "docker-runtime-proof.json", "topology-public.json"}
    with tarfile.open(root.parent / "evidence.tar.gz", "x:gz") as archive:
        for p in sorted(root.iterdir()):
            if p.is_file() and (p.name in files or p.name.startswith(("agent-", "ready-", "launched-", "ended-"))):
                archive.add(p, arcname="topology.json" if p.name == "topology-public.json" else p.name)
        for p in sorted(root.glob("checkpoints/*/manifest.json")):
            archive.add(p, arcname=p.relative_to(root).as_posix())


def hub(root, case, prefix):
    status = None
    try:
        layout = configure(root, case, prefix)
        proof_path = root / "docker-runtime-proof.json"
        wait_paths([proof_path, *[root / f"ready-{n}.json" for n in NODES]], 60)
        proof = load(proof_path)
        validate_runtime(root, layout, proof)
        env = clean_env(layout)
        env["ARKFLOW_ACCEPTANCE_ROOT"] = str(root)
        with (root / "hub.log").open("x") as log:
            completed = subprocess.run(
                [str(BINARY), "--ignored", "--exact", f"split_handoff::{CASES[case][0]}",
                 "--test-threads=1", "--nocapture"],
                env=env, stdout=log, stderr=subprocess.STDOUT, timeout=180,
            )
            status = completed.returncode
        require(status == 0, f"Rust integration test exit {status}; inspect hub.log")
        wait_paths([root / f"ended-{n}.json" for n in NODES], 15)
        result = verify(root, layout, proof)
        put(root / "verified.json", result)
        print(json.dumps(result, sort_keys=True), flush=True)
    finally:
        if root.is_dir():
            put(root / "finish.json", {"returncode": status})
            export(root)


def main():
    os.umask(0o077)
    role, case = sys.argv[1], os.environ["ACCEPTANCE_CASE"]
    require(role in ROLES and case in CASES, "invalid fixture role or case")
    root = Path("/handoff") / case
    if role == "hub":
        hub(root, case, os.environ["ACCEPTANCE_PREFIX"])
    else:
        worker(root, role)


if __name__ == "__main__":
    main()
