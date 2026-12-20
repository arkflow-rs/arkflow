#!/usr/bin/env python3
"""Exercise real ArkFlow binaries against an isolated loopback Hub and SQLite.

Usage: python3 tools/control-plane-stream-restart.py \
       --engine target/debug/arkflow --hub target/debug/arkflow-server
"""

import argparse
import hashlib
import json
import os
import secrets
import socket
import sqlite3
import subprocess
import tempfile
import time
from contextlib import closing
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener


def loopback_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def until(probe, succeeds, label, timeout=22):
    deadline = time.monotonic() + timeout
    observed = None
    while time.monotonic() < deadline:
        try:
            observed = probe()
            if succeeds(observed):
                return observed
        except (URLError, OSError, TimeoutError):
            pass
        time.sleep(0.2)
    raise AssertionError(f"{label}: did not reach expected state: {observed}")


def stream_config(value):
    return {
        "id": "orders",
        "input": {
            "type": "generate",
            "context": json.dumps({"check_restart": True, "value": value}),
            "batch_size": 1,
            "interval": "300ms",
        },
        "pipeline": {"thread_num": 1, "processors": []},
        "output": {"type": "stdout"},
    }


class Lab:
    def __init__(self, args, directory):
        self.args = args
        self.dir = Path(directory)
        self.addr = f"127.0.0.1:{loopback_port()}"
        self.operator = secrets.token_urlsafe(32)
        self.enrollment = secrets.token_urlsafe(32)
        self.processes = {}
        self.opener = build_opener(ProxyHandler({}))
        hub_config = {"lease_ttl_ms": 6000, "poll_interval_ms": 200,
                      "observability": {"enabled": False}}
        self.write(self.dir / "hub.json", hub_config)

    @staticmethod
    def write(path, data):
        path.write_text(json.dumps(data, separators=(",", ":")), encoding="utf-8")

    def spawn(self, name, binary, config, env=None):
        node_dir = self.dir / (name + "-work")
        node_dir.mkdir(exist_ok=True)
        with (self.dir / (name + ".log")).open("ab", buffering=0) as log:
            self.processes[name] = subprocess.Popen(
                [binary, "--config", str(config)],
                stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                cwd=node_dir, env={
                    **{key: value for key, value in os.environ.items() if not key.startswith("ARKFLOW_")},
                    **(env or {}),
                },
            )

    def start_hub(self):
        self.spawn("hub", self.args.hub, self.dir / "hub.json", {
            "ARKFLOW_HUB_ADDRESS": self.addr,
            "ARKFLOW_HUB_STORAGE": str(self.dir / "hub.sqlite"),
            "ARKFLOW_OPERATOR_TOKEN": self.operator,
            "ARKFLOW_NODE_TOKEN": self.enrollment,
        })
        until(lambda: self.api("GET", "/liveness", root=True), bool, "Hub liveness")

    def start_agent(self, node):
        cfg = self.dir / (node + ".json")
        if not cfg.exists():
            self.write(cfg, {
                "logging": {"level": "info"},
                "health_check": {
                    "hub_urls": ["http://" + self.addr],
                    "node_id": node,
                    "node_token": self.enrollment,
                    "node_credential_file": str(self.dir / (node + ".credential")),
                    "agent_lease_ttl_ms": 4500,
                    "observability": {"enabled": False},
                },
                "streams": [stream_config(1)],
            })
        before = hashlib.sha256(cfg.read_bytes()).digest()
        self.spawn(node, self.args.engine, cfg)
        assert hashlib.sha256(cfg.read_bytes()).digest() == before

    def stop(self, node, hard=False):
        proc = self.processes.pop(node)
        if proc.poll() is None:
            proc.kill() if hard else proc.terminate()
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=3)

    def close(self):
        for name in reversed(tuple(self.processes)):
            self.stop(name)

    def api(self, method, resource, body=None, *, root=False, expected=None, **headers):
        address = "http://" + self.addr + ("" if root else "/api/v1") + resource
        try:
            with self.opener.open(Request(
                address, method=method,
                headers={"Authorization": "Bearer " + self.operator,
                         "Content-Type": "application/json", **headers},
                data=None if body is None else json.dumps(body).encode(),
            ), timeout=2) as response:
                if expected is not None:
                    assert response.status == expected, (resource, response.status)
                if root:
                    return response.status == 200
                return json.loads(response.read() or "{}")
        except HTTPError as err:
            if method == "GET" and err.code in (404, 503):
                return {}
            raise AssertionError(f"{method} {resource}: HTTP {err.code}") from err

    def rows(self, node):
        source = (self.dir / (node + ".log")).read_text(errors="replace")
        rows = []
        for line in source.splitlines():
            if line.startswith("{"):  # Filter only exact data rows, not diagnostics.
                try:
                    row = json.loads(line)
                except ValueError:
                    continue
                if row.get("check_restart") is True:
                    rows.append(row["value"])
        return rows

    def at_least_values(self, node, previous, value, count=4):
        rows = until(lambda: self.rows(node)[previous:],
                     lambda result: len(result) >= count,
                     f"{node} output {value}")
        assert all(row == value for row in rows), (node, rows)
        return rows

    def state(self, node):
        return self.api("GET", f"/nodes/{node}/streams/orders")

    def configure(self, node, value):
        return self.api("POST", f"/nodes/{node}/configuration/apply", {
            "format": "json", "content": json.dumps({"streams": [stream_config(value)]}),
        }, **{"x-config-version": f"restart-{value}"})["rollout_id"]

    def rollout(self, rid):
        return self.api("GET", "/rollouts/" + rid)

    def converged(self, rid):
        return until(lambda: self.rollout(rid),
                     lambda result: result.get("rollout", {}).get("state") == "converged",
                     "rollout convergence")


def stopped_stream(lab):
    lab.start_hub()
    lab.start_agent("A")
    lab.at_least_values("A", 0, 1)
    rid = lab.configure("A", 41)
    lab.converged(rid)
    until(lambda: lab.rows("A"), lambda x: x[-4:] == [41] * 4, "output under applied version")
    p = "/nodes/A/streams/orders/desired-state"
    lab.api("PUT", p, {"state": "stopped"}, expected=202, **{"Idempotency-Key": "stop-before-restart"})
    until(lambda: lab.state("A"), lambda x: x.get("state") == "stopped", "operator stop")
    n = len(lab.rows("A"))
    time.sleep(1)
    assert len(lab.rows("A")) == n

    lab.stop("hub", hard=True)
    lab.stop("A", hard=True)
    lab.start_agent("A")  # Exact same binary argv and YAML/JSON bytes as before.
    time.sleep(2.6)
    assert len(lab.rows("A")) == n, "cold Agent started output before the Hub was available"
    assert lab.processes["A"].poll() is None

    lab.start_hub()
    stopped = until(lambda: lab.state("A"), lambda x: x.get("state") == "stopped"
                    and x.get("observed_config_version") == "restart-41"
                    and x.get("desired", {}).get("state") == "stopped"
                    and x.get("convergence") == "in_sync", "fresh stopped and configured report")
    lab.api("PUT", p, {"state": "stopped"}, expected=202, **{"Idempotency-Key": "stop-before-restart"})
    time.sleep(2.4)
    assert len(lab.rows("A")) == n, "stopped output resumed after Agent registration"
    lab.api("PUT", p, {"state": "running"}, expected=202,
            **{"If-Match": f'"generation-{stopped["generation"]}"'})
    lab.at_least_values("A", n, 41)
    print("PASS: stopped before/during/after both restarts; explicit start emits only 41")


def publish_while_stopped(lab):
    lab.start_hub()
    lab.start_agent("A")
    lab.at_least_values("A", 0, 1)
    p = "/nodes/A/streams/orders/desired-state"
    lab.api("PUT", p, {"state": "stopped"}, expected=202,
            **{"Idempotency-Key": "stop-before-publish"})
    stopped = until(lambda: lab.state("A"),
                    lambda x: x.get("state") == "stopped" and x.get("convergence") == "in_sync",
                    "confirmed stop before publishing")
    generation = stopped["generation"]
    n = len(lab.rows("A"))

    def applied(value, state, expected_generation):
        snapshot = until(lambda: lab.state("A"),
                         lambda x: x.get("observed_config_version") == f"restart-{value}",
                         f"Agent applied version {value}")
        assert snapshot["state"] == snapshot["desired"]["state"] == state, snapshot
        assert snapshot["generation"] == snapshot["observed_generation"] == expected_generation, snapshot
        assert snapshot["convergence"] == "in_sync", snapshot

    rid = lab.configure("A", 42)
    done = lab.converged(rid)
    assert done["targets"][0]["state"] == "succeeded", done["targets"]
    applied(42, "stopped", generation)
    time.sleep(1)
    assert len(lab.rows("A")) == n, "publish implicitly started a stopped Stream"

    def confirmed_boot():
        # A GET immediately after SIGKILL could still reflect the old lease.
        uri = (lab.dir / "hub.sqlite").as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as db:
            row = db.execute(
                "SELECT boot_id FROM cp_stream_observed WHERE node_id = 'A' AND stream_id = 'orders' "
                "AND report_seq > 0 AND observed_generation = ? AND observed_state = 'stopped' "
                "AND applied_config_version = 'restart-42'", (generation,),
            ).fetchone()
            return row[0] if row else None

    previous = until(confirmed_boot, bool, "original Agent stopped receipt")
    lab.stop("A", hard=True)
    lab.start_agent("A")
    until(confirmed_boot, lambda boot: boot and boot != previous, "new Agent stopped receipt")
    applied(42, "stopped", generation)
    time.sleep(1)
    assert len(lab.rows("A")) == n, "Agent restart started a stopped Stream"
    lab.api("PUT", p, {"state": "running"}, expected=202,
            **{"If-Match": f'"generation-{generation}"'})
    lab.at_least_values("A", n, 42)
    started = until(lambda: lab.state("A"),
                    lambda x: x.get("state") == "running" and x.get("convergence") == "in_sync",
                    "confirmed explicit start")
    lab.converged(lab.configure("A", 43))
    applied(43, "running", started["generation"])
    until(lambda: lab.rows("A"), lambda x: x[-4:] == [43] * 4, "new running configuration")
    rollback = lab.api("POST", "/nodes/A/configuration/rollback/restart-42", expected=202)
    lab.converged(rollback["rollout_id"])
    applied(42, "running", started["generation"])
    until(lambda: lab.rows("A"), lambda x: x[-4:] == [42] * 4, "running rollback")
    print("PASS: stopped publish and restart emitted nothing; explicit start emitted 42, then 43, rollback 42")


def fleet(lab, hard):
    lab.start_hub()
    for node in ("A", "B", "C"):
        lab.start_agent(node)
        lab.at_least_values(node, 0, 1)
    lab.converged(lab.configure("C", 802))  # C stores the candidate; A/B still on 1.
    lab.api("POST", "/nodes/B/maintenance")
    rid = lab.api("POST", "/rollouts", {
        "node_ids": ["A", "B"], "batch_size": 1, "config_version": "restart-802",
    })["rollout_id"]
    until(lambda: lab.rollout(rid),
          lambda x: x.get("rollout", {}).get("current_batch") == 1
          and x["targets"][0]["state"] == "succeeded", "A applied; B held")
    until(lambda: lab.rows("A"), lambda x: x[-4:] == [802] * 4, "A actual first-batch output")
    lab.stop("A", hard=hard)
    n = len(lab.rows("A"))
    # Wait for the old process's lease to expire; before then the Hub cannot
    # distinguish a short network/heartbeat delay from a terminated process.
    def recognized_loss():
        page = lab.api("GET", "/nodes?page_size=20")
        nodes = {node["id"]: node for node in page.get("items", [])}
        a, b = nodes.get("A"), nodes.get("B", {})
        if b.get("state") != "online":
            return {}
        if a is None:
            return {"state": "not_registered"}
        expiry = a.get("lease_expires_at_ms")
        lag = int(time.time() * 1000) - expiry if isinstance(expiry, int) else -1
        return {"state": a["state"], "expired_ms": lag} if lag >= 0 else {}

    exit_mode = "SIGKILL" if hard else "SIGTERM"
    expired = until(recognized_loss, bool, "A lease expired, B remains online")
    print(exit_mode, "old Agent observation:", expired)
    lab.api("DELETE", "/nodes/B/maintenance")
    seen = until(lambda: lab.rollout(rid),
                 lambda x: len(x.get("targets", [])) == 2 and x["targets"][1]["state"] == "succeeded",
                 "B second batch completed")
    assert seen["rollout"]["state"] == "applying", seen["rollout"]
    until(lambda: lab.rows("B"), lambda x: x[-4:] == [802] * 4, "B actual second-batch output")
    lab.start_agent("A")
    lab.at_least_values("A", n, 802)
    done = lab.converged(rid)
    assert all(t["state"] == "succeeded" for t in done["targets"])
    print(f"PASS: rollout stayed applying after {exit_mode} and lease expiry; fresh A emits only 802")



def expected_version_drift(lab):
    lab.start_hub()
    for node in ("A","B","C"):
        lab.start_agent(node)
        lab.at_least_values(node,0,1)
    lab.converged(lab.configure("C",802))
    lab.api("POST","/nodes/B/maintenance")
    rid=lab.api("POST","/rollouts",{"node_ids":["A","B"],"batch_size":1,"config_version":"restart-802"})["rollout_id"]
    until(lambda:lab.rollout(rid),lambda x:x.get("rollout",{}).get("current_batch")==1 and x["targets"][0]["state"]=="succeeded","initial A update")
    until(lambda:lab.rows("A"),lambda x:x[-4:]==[802]*4,"A early 802 output")
    lab.converged(lab.configure("A",991))
    until(lambda:lab.rows("A"),lambda x:x[-4:]==[991]*4,"A replacement retained output")
    lab.api("DELETE","/nodes/B/maintenance")
    cut=until(lambda:lab.rollout(rid),lambda x:x.get("rollout",{}).get("state") in ("paused","converged"),"older rollout settles")
    assert cut["rollout"]["state"]=="paused",cut["rollout"]
    assert cut["rollout"]["current_batch"]==0,cut["rollout"]
    assert cut["targets"][0]["state"]=="failed",cut["targets"][0]
    assert cut["targets"][0]["observed_config_version"]=="restart-991",cut["targets"][0]
    assert cut["targets"][1]["state"]=="succeeded",cut["targets"][1]
    until(lambda:lab.rows("B"),lambda x:x[-4:]==[802]*4,"B actually emitted 802")
    assert lab.rows("A")[-4:]==[991]*4
    aid=cut["targets"][0]["attempt_id"]
    bid=cut["targets"][1]["attempt_id"]
    lab.api("POST","/rollouts/"+rid+"/actions",{"action":"resume"})
    done=lab.converged(rid)
    assert done["targets"][0]["attempt_id"]!=aid
    assert done["targets"][1]["attempt_id"]==bid
    until(lambda:lab.rows("A"),lambda x:x[-4:]==[802]*4,"A reverted to 802 only after explicit resume")
    print("PASS: wrong-version A paused older rollout while B really emitted 802; resume reapplied only A")


def running_through_hub_restart(lab):
    lab.start_hub()
    lab.start_agent("A")
    lab.at_least_values("A",0,1)
    lab.converged(lab.configure("A",71))
    until(lambda:lab.rows("A"), lambda x:x[-4:]==[71]*4, "A output under updated config")
    n=len(lab.rows("A"))
    lab.stop("hub",hard=True)
    during=lab.at_least_values("A",n,71,10)
    lab.start_hub()
    lab.at_least_values("A",n+len(during),71,10)
    until(lambda:lab.state("A"),lambda x:x.get("state")=="running"
              and x.get("observed_config_version")=="restart-71","running Agent restored its Hub session")
    assert set(lab.rows("A")[n:])=={71}
    print("PASS: an already-running Agent continued emitting only 71 through a Hub outage and reconnection",len(lab.rows("A")[n:]),"rows")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--engine", type=lambda path: Path(path).resolve(strict=True), required=True)
    p.add_argument("--hub", type=lambda path: Path(path).resolve(strict=True), required=True)
    scenarios = {
        "stopped": stopped_stream,
        "stopped-publish": publish_while_stopped,
        "fleet": lambda lab: fleet(lab, hard=True),
        "fleet-graceful": lambda lab: fleet(lab, hard=False),
        "version-drift": expected_version_drift,
        "hub-reconnect": running_through_hub_restart,
    }
    p.add_argument("--scenario", choices=("all", *scenarios), default="all")
    args = p.parse_args()
    cases = scenarios.values() if args.scenario == "all" else (scenarios[args.scenario],)
    for case in cases:
        with tempfile.TemporaryDirectory(prefix="arkflow-stream-restart-") as tmp:
            lab = Lab(args, tmp)
            try:
                case(lab)
            finally:
                lab.close()


if __name__ == "__main__":
    main()
