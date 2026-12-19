#!/usr/bin/env python3
"""Private, opt-in ArkFlow recovery fixture control. No SSH or provisioning."""
import argparse
from collections import Counter
from hashlib import file_digest, sha256
from ipaddress import IPv4Address, IPv4Network
import errno
import json
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import sys
import time

NODES = ("node-a", "node-b", "node-c")
ROLES = ("hub", *NODES)
BOOT_IDS = dict(zip(NODES, ("node-a.initial", "node-b.initial", "node-c.standby")))
CASES = {
    "handoff": ("spare_replaces_lost_owner_while_inputs_continue", "split-spare"),
    "interrupted": ("spare_recovery_ignores_interrupted_periodic_round", "split-spare-interrupted"),
}
AGENT_TEST = "split_recovery::lost_split_source_restarts_survivor_from_one_committed_cut"
BOOT_FILE = Path("/proc/sys/kernel/random/boot_id")
PRIVATE_LANS = [IPv4Network(s) for s in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")]
FALLBACK = dict(zip(ROLES, ("127.42.0.10", "127.42.0.11", "127.42.0.12", "127.42.0.13")))


def digest(path):
    with path.open("rb") as handle:
        return file_digest(handle, sha256).hexdigest()


def load(path):
    return json.loads(path.read_text())


def put(path, value):
    pending = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with pending.open("x") as handle:
        json.dump(value, handle, sort_keys=True)
        handle.write("\n")
    os.replace(pending, path)


def checked(ok, message):
    if not ok:
        raise RuntimeError(message)


def endpoint(layout, role):
    return layout["hub"] if role == "hub" else layout["nodes"][role]


def label(ep):
    return f"{ep['ip']}:{ep['port']}"


def check_bind(ep):
    try:
        with socket.socket() as sock:
            sock.bind((ep["ip"], ep["port"]))
    except OSError as e:
        if e.errno == errno.EADDRINUSE:
            raise RuntimeError(
                f"preflight could not bind {label(ep)}; use a fresh unused four-port range "
                "(--port) for each run"
            ) from e
        raise


def configure(args):
    addresses = dict(zip(ROLES, (args.hub_ip, args.a_ip, args.b_ip, args.c_ip)))
    if args.mode == "local":
        addresses = {k: v or FALLBACK[k] for k, v in addresses.items()}
    checked(all(addresses.values()), "cross-host requires four explicitly supplied private IPs")
    ips = list(map(IPv4Address, addresses.values()))
    checked(len(set(ips)) == 4, "configure four different role addresses")
    checked(1024 <= args.port <= 65532, "invalid base port")
    for ip in ips:
        good = ip.is_loopback if args.mode == "local" else any(ip in lan for lan in PRIVATE_LANS)
        checked(good, f"{args.mode} address outside the allowed local/private IPv4 range: {ip}")
    binary = args.binary.resolve(strict=True)
    checked(binary.is_file() and os.access(binary, os.X_OK), "select the executable test artifact")
    endpoints = {role: {"ip": str(ip), "port": args.port + i}
                 for i, (role, ip) in enumerate(zip(ROLES, ips))}
    check_bind(endpoints["hub"])
    layout = {
        "mode": args.mode,
        "case": args.case,
        "binary_sha256": digest(binary),
        "hub_kernel_sha256": digest(BOOT_FILE),
        "hub_netns": str(Path("/proc/self/ns/net").readlink()),
        "hub": endpoints["hub"],
        "nodes": {node: endpoints[node] for node in NODES},
        "state_root": f"/tmp/arkflow-acceptance-live-{secrets.token_hex(12)}",
        "operator_token": secrets.token_urlsafe(32),
        "node_token": secrets.token_urlsafe(32),
        "data_plane_secret": secrets.token_urlsafe(32),
    }
    args.root.mkdir(mode=0o700, exist_ok=False)
    put(args.root / "topology.json", layout)
    print(f"created {args.mode} {args.case} run with 1 Hub + 3 agent roles; Hub={label(layout['hub'])}", flush=True)


def artifact(root, binary):
    layout = load(root / "topology.json")
    binary = binary.resolve(strict=True)
    checked(digest(binary) == layout["binary_sha256"], "test artifact must match the coordinator SHA-256")
    return layout, binary


def clean_env(layout):
    # Never use production connector, TLS, credentials or proxies from the operator shell.
    env = {k: v for k, v in os.environ.items()
           if not k.startswith("ARKFLOW_") and not k.lower().endswith("_proxy")}
    env.update(RUST_BACKTRACE="1", TZ="UTC",
               NO_PROXY=",".join([layout["hub"]["ip"], *[v["ip"] for v in layout["nodes"].values()]]))
    return env


def routing_snapshot(layout, role):
    # Read-only route inspection of declared test participants. This is
    # supplemental to the Agent-owned established socket observations.
    observed = {}
    for peer in ROLES:
        if peer == role:
            continue
        ip = endpoint(layout, peer)["ip"]
        try:
            routes = subprocess.run(["ip", "-j", "route", "get", ip], text=True,
                                    capture_output=True, check=True, timeout=2)
            row = json.loads(routes.stdout)[0]
            observed[peer] = {k: row[k] for k in ("dst", "gateway", "dev", "prefsrc") if k in row}
        except (OSError, ValueError, IndexError, subprocess.SubprocessError):
            observed[peer] = {"unavailable": True}
    return observed


def wait_command(root, node):
    until = time.monotonic() + 120
    request = root / f"start-{node}.json"
    while time.monotonic() < until:
        if (root / "finish.json").exists():
            return None
        if request.exists():
            return load(request)
        time.sleep(.025)
    raise RuntimeError(f"{node} waited 120s without a fixture start")


def decode_address(value):
    address, port = value.split(":")
    return f"{socket.inet_ntoa(bytes.fromhex(address)[::-1])}:{int(port, 16)}"


def sockets(pid, node, layout):
    """Observe only established sockets belonging to this exact Agent PID."""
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
    destinations = {label(layout["nodes"][p]): p for p in NODES if p != node}
    edges = set()
    for row in lines:
        s = row.split()
        if len(s) > 9 and s[3] == "01" and s[9] in inodes:
            remote = decode_address(s[2])
            if remote in destinations:
                edges.add((node, destinations[remote], decode_address(s[1]), remote))
    return edges


def worker(args):
    root, node = args.root, args.node
    layout, binary = artifact(root, args.binary)
    (root / f"worker-lock-{node}").mkdir()
    ep = endpoint(layout, node)
    check_bind(ep)
    put(root / f"ready-{node}.json", {
        "node_id": node,
        "endpoint": label(ep),
        "kernel_sha256": digest(BOOT_FILE),
        "netns": str(Path("/proc/self/ns/net").readlink()),
        "binary_sha256": layout["binary_sha256"],
        "worker_pid": os.getpid(),
        "routes": routing_snapshot(layout, node),
    })
    req = wait_command(root, node)
    if req is None:
        return
    boot, job, keys = req["boot_id"], req["job_id"], req["keys"]
    checked(boot == BOOT_IDS[node] and job == CASES[layout["case"]][1] and keys == 3,
            "refusing an unknown fixture start")
    node_state = Path(layout["state_root"]) / "jobs" / job / f"node-{node}"
    checked(not node_state.exists(), "worker starts only with fresh per-node live state")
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
    observed, visibility_errors = set(), set()
    stop = root / f"stop-{node}.json"
    reason = "unexpected-exit"
    with (root / f"agent-{node}.log").open("x") as log:
        proc = subprocess.Popen([str(binary), "--exact", AGENT_TEST, "--nocapture"],
                                env=env, stdout=log, stderr=subprocess.STDOUT)
        put(root / f"launched-{node}.json",
            {"node_id": node, "boot_id": boot, "agent_pid": proc.pid, "fresh_local_state": True})
        until = time.monotonic() + 190
        try:
            while proc.poll() is None:
                try:
                    observed.update(sockets(proc.pid, node, layout))
                except PermissionError as e:
                    visibility_errors.add(f"kernel socket inspection denied: {e.errno}")
                if stop.exists():
                    reason = load(stop)["reason"]
                    checked(reason in {"hard-kill", "shutdown"}, "unknown stop reason")
                    if reason == "hard-kill":
                        proc.kill()
                    else:
                        proc.terminate()
                    break
                if (root / "finish.json").exists():
                    reason = "controller-finished"
                    proc.terminate()
                    break
                if time.monotonic() >= until:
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
                "returncode": proc.returncode,
                "observed_established": sorted(observed),
                "visibility_errors": sorted(visibility_errors),
            })
    if reason not in {"hard-kill", "shutdown", "controller-finished"}:
        raise RuntimeError(f"{node}: {reason} (exit {proc.returncode})")


def hub(args):
    root = args.root
    layout, binary = artifact(root, args.binary)
    checked(digest(BOOT_FILE) == layout["hub_kernel_sha256"], "run this Hub on the host that initialized the run")
    check_bind(layout["hub"])
    (root / "hub-launch.lock").mkdir()
    code = None
    try:
        env = clean_env(layout)
        env["ARKFLOW_ACCEPTANCE_ROOT"] = str(root)
        test = f"split_handoff::{CASES[layout['case']][0]}"
        with (root / "hub.log").open("x") as log:
            # The checked-in Docker-only Hub cases are intentionally ignored by normal test runs.
            mode_args = ["--ignored"] if layout["mode"] == "container" else []
            code = subprocess.run([str(binary), *mode_args, "--exact", test, "--test-threads=1", "--nocapture"],
                                  env=env, stdout=log, stderr=subprocess.STDOUT, timeout=180).returncode
    finally:
        put(root / "finish.json", {"returncode": code, "hub_kernel_sha256": digest(BOOT_FILE),
                                  "routes": routing_snapshot(layout, "hub")})
    checked(code == 0, f"Hub integration test exit {code}; inspect hub.log")


def verify(args):
    root = args.root
    layout = load(root / "topology.json")
    checked(not args.require_cross_host or layout["mode"] == "cross-host",
            "cross-host evidence rejected: this run is explicitly single-host")
    checked(not args.require_container or layout["mode"] == "container",
            "container evidence rejected: use the Docker-inspected container mode")
    finish = load(root / "finish.json")
    checked(finish["returncode"] == 0, "the integration test did not pass")
    checked(finish["hub_kernel_sha256"] == layout["hub_kernel_sha256"], "Hub kernel identity changed")
    kernels = {finish["hub_kernel_sha256"]}
    namespaces = {layout["hub_netns"]}
    flows, pids, targets, routes = set(), [], {}, {"hub": finish["routes"]}
    for node in NODES:
        ready = load(root / f"ready-{node}.json")
        launch = load(root / f"launched-{node}.json")
        ended = load(root / f"ended-{node}.json")
        checked(ready["node_id"] == launch["node_id"] == ended["node_id"] == node, "role identity mismatch")
        checked(ready["binary_sha256"] == layout["binary_sha256"], "agent artifact changed")
        checked(ready["endpoint"] == label(layout["nodes"][node]), "agent endpoint changed")
        checked(launch["boot_id"] == BOOT_IDS[node] and launch["fresh_local_state"], "agent boot/state invalid")
        checked(launch["agent_pid"] == ended["agent_pid"] and ready["worker_pid"] != launch["agent_pid"],
                "worker did not launch and reap a separate Agent")
        expected = "hard-kill" if node == "node-a" else "shutdown"
        checked(ended["reason"] == expected, f"{node} stopped for unexpected reason: {ended['reason']}")
        if node == "node-a":
            checked(ended["returncode"] == -9, "the selected Agent did not receive SIGKILL")
        kernels.add(ready["kernel_sha256"])
        namespaces.add(ready["netns"])
        pids.append([ready["kernel_sha256"], ready["netns"], launch["agent_pid"]])
        targets[node] = ready["endpoint"]
        routes[node] = ready["routes"]
        for sender, dest, local, remote in ended["observed_established"]:
            checked(sender == node and remote == label(layout["nodes"][dest]), "incorrect TCP observation")
            # In a cross-host LAN run, reject a route originating from loopback.
            checked(layout["mode"] != "cross-host" or not IPv4Address(local.rsplit(":", 1)[0]).is_loopback,
                    "cross-host route observed from loopback")
            flows.add((sender, dest))
    checked(len({tuple(p) for p in pids}) == 3, "Agent processes were not independent")
    required_flows = {("node-a", "node-b"), ("node-b", "node-a"),
                      ("node-b", "node-c"), ("node-c", "node-b")}
    checked(required_flows <= flows, f"missing established per-process data-plane TCP connections: {required_flows - flows}")
    gateways = {f"{a}->{b}": routes[a][b]["gateway"] for a, b in sorted(required_flows)
                if routes[a].get(b, {}).get("gateway")}
    if args.require_routed:
        checked(layout["mode"] == "cross-host" and len(gateways) == len(required_flows),
                "routed mode requires a gateway route for all four observed shuffle directions")
    n = len(kernels)
    checked(n == (4 if layout["mode"] == "cross-host" else 1), "kernel evidence does not support the selected topology")
    if layout["mode"] == "container":
        checked(len(namespaces) == 4, "container mode requires 4 distinct network namespaces")
    text = (root / "hub.log").read_text()
    checked("test result: ok. 1 passed; 0 failed" in text, "libtest did not pass")
    checked("source frontier advanced 12→18" in text and "signal: 9 (SIGKILL)" in text, "failure and ingress gate missing")
    cut = re.search(r"sealed cut (\S+): generation 1, 6 tasks, both source offsets=8", text)
    selected = re.search(r"generation 2 assignments: (\{[^\n]+\}); both Agents use (\S+)", text)
    checked(cut and selected and cut[1] == selected[2], "not restored from a common completed cut")
    owners = json.loads(selected[1])
    checked(len(owners) == 6 and set(owners.values()) == {"node-b", "node-c"}, "invalid generation 2 owners")
    interrupted = None
    if layout["case"] == "interrupted":
        pending = re.search(r"periodic round (\S+) pending;", text)
        unsealed = re.search(r"interrupted round (\S+) unsealed; recovered from prior (\S+)", text)
        checked(pending and unsealed and pending[1] == unsealed[1] != cut[1] and unsealed[2] == cut[1],
                "incomplete checkpoint was not rejected")
        interrupted = pending[1]
    outputs = {}
    for source in ("source-a", "source-b"):
        rows = [json.loads(m) for m in re.findall(rf"^{source}: (\{{[^\n]+\}})$", text, re.M)]
        prior = [r for r in rows if r["acknowledged"] == 12 and not r["restored"]]
        final = [r for r in rows if r["acknowledged"] == 24]
        during = [r for r in rows if r["acknowledged"] == 18]
        checked(len(prior) == len(final) == len(during) == 1, f"{source}: missing cursor or frontier")
        checked(final[0]["restored"] == during[0]["restored"] == [8], f"{source}: incorrect restored offset")
        counts = [v[1] for v in final[0]["rows"][-3:]]
        checked(counts == [8, 8, 8], f"{source}: incorrect keyed state")
        seen = Counter(x[0] for x in (final[0]["rows"] if len(final[0]["rows"]) == 28
                                      else prior[0]["rows"] + final[0]["rows"]))
        expected = {i: 1 + (8 <= i < 12) for i in range(24)}
        checked(seen == expected, f"{source}: unexpected observed output multiplicity")
        outputs[source] = {"offset": 8, "confirmed_through": 24, "unique": 24, "writes": 28,
                           "per_key": counts, "replayed": [8, 9, 10, 11]}
    result = {"label": layout["mode"], "scenario": layout["case"], "hub": label(layout["hub"]),
              "agent_endpoints": targets, "independent_kernels": n,
              "network_namespaces": len(namespaces), "agent_pids": [p[2] for p in pids],
              "tcp_directions": sorted(flows), "shuffle_gateways": gateways,
              "common_cut": cut[1], "interrupted_round": interrupted,
              "sources": outputs, "exactly_once": False}
    print(json.dumps(result, sort_keys=True), flush=True)


def local(args):
    args.mode = "local"
    args.hub_ip = args.a_ip = args.b_ip = args.c_ip = None
    configure(args)
    children = []
    try:
        for node in NODES:
            children.append(subprocess.Popen([sys.executable, str(Path(__file__).resolve()),
                "worker", "--root", str(args.root), "--binary", str(args.binary), "--node", node]))
        hub(args)
    finally:
        for child in children:
            try:
                child.wait(timeout=10)
            except subprocess.TimeoutExpired:
                child.terminate()
                child.wait(timeout=4)
    checked(all(child.returncode == 0 for child in children), "portable worker failure")
    args.require_cross_host = False
    args.require_container = False
    args.require_routed = False
    verify(args)


def main():
    os.umask(0o077)
    p = argparse.ArgumentParser(description=__doc__)
    actions = p.add_subparsers(dest="action", required=True)
    for name, handler in (("init", configure), ("worker", worker), ("hub", hub), ("verify", verify), ("local", local)):
        q = actions.add_parser(name)
        q.set_defaults(handler=handler)
        q.add_argument("--root", type=Path, required=True)
        if name != "verify":
            q.add_argument("--binary", type=Path, required=True)
        if name in {"init", "local"}:
            q.add_argument("--case", choices=CASES, required=True)
            q.add_argument("--port", type=int, default=43100)
        if name == "init":
            q.add_argument("--mode", choices=("local", "cross-host", "container"), required=True)
            for role in ("hub", "a", "b", "c"):
                q.add_argument(f"--{role}-ip")
        if name == "worker":
            q.add_argument("--node", choices=NODES, required=True)
        if name == "verify":
            q.add_argument("--require-cross-host", action="store_true")
            q.add_argument("--require-container", action="store_true")
            q.add_argument("--require-routed", action="store_true")
    args = p.parse_args()
    checked(args.root.is_absolute(), "--root must be the same absolute path on all hosts")
    args.handler(args)


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, OSError, ValueError, subprocess.SubprocessError) as e:
        sys.exit(f"acceptance failed: {e}")
