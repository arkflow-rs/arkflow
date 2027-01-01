"""Exercises the same CLI and stdio entry points launched by an operator/MCP host."""
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

SCRIPT = str(Path(__file__).with_name("arkflow_agent.py"))
SECRET = "test-only-operator-bearer"
API = "/api/v1"
INIT = {"protocolVersion": "2025-11-25", "capabilities": {},
        "clientInfo": {"name": "smoke", "version": "1"}}
APPROVAL = {"config_version": "hub-v2", "node_ids": ["node-a"], "batch_size": 1}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def handle_call(self):
        n = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(n)) if n else None
        self.server.calls.append((self.command, self.path, body))
        status = 200
        if self.headers.get("Authorization") != "Bearer " + SECRET:
            status, result = 403, {"code": "forbidden", "message": "private diagnostic"}
        elif self.path == API + "/status":
            result = {"state": "running", "version": "0.7.0", "secret": SECRET}
        elif self.path == API + "/nodes?page=99&page_size=25":
            result = {"page": 99, "page_size": 25, "total": 1, "items": [{"id": {"unexpected": True}}]}
        elif self.path.startswith(API + "/nodes?"):
            result = {"page": 1, "page_size": 25, "total": 1,
                      "items": [{"id": "node-a", "state": "online", "data_address": SECRET}]}
        elif self.path.startswith(API + "/jobs?"):
            result = {"page": 1, "page_size": 25, "total": 1, "items": [
                {"job_id": "orders", "desired_state": "running", "observed_state": "stopped", "spec_json": SECRET}]}
        elif self.path.endswith("/jobs/validate"):
            result = {"valid": True, "nodes": [], "plan": {"password": SECRET}, "warnings": ["No nodes selected"]}
        elif self.path.endswith("/configuration/validate"):
            status, result = 202, {"id": "op-1", "operation": "validate_configuration", "state": "queued"}
        elif self.path.endswith("configuration/diff?from=v1&to=v2"):
            status, result = 202, {"id": "op-2", "operation": "diff_configuration", "state": "queued"}
        elif self.path.endswith("/operations/op-1"):
            result = {"id": "op-1", "operation": "validate_configuration", "state": "succeeded",
                      "result": {"valid": False, "errors": [{"path": "streams[0]", "message": SECRET}]}}
        elif self.path.endswith("/operations/malformed"):
            result = {"id": "op-bad", "operation": "validate_configuration", "state": {"unexpected": True}}
        elif self.path.endswith("/operations/op-2"):
            result = {"id": "op-2", "operation": "diff_configuration", "state": "succeeded",
                      "result": {"from": "v1", "to": "v2", "changed": True, "draft": SECRET}}
        elif self.path.endswith("/config-approvals") and self.command == "POST":
            status, result = 201, {"request_id": "req", "status": "pending", "config_version_id": "hub-v2",
                                   "batch_size": 1, "targets": ["node-a"]}
        elif self.path.endswith("/config-approvals/req"):
            result = {"request_id": "req", "status": "approved", "rollout_id": "roll",
                      "config_version_id": "hub-v2", "targets": ["node-a"]}
        elif self.path.endswith("/rollouts/roll"):
            result = {"rollout": {"rollout_id": "roll", "config_version_id": "hub-v2", "state": "applying"},
                      "targets": [{"node_id": "node-a", "state": "applying", "observed_config_version": "hub-v1"}]}
        else:
            status, result = 404, {"code": "not_found"}
        data = json.dumps(result).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_POST = handle_call


class Entrypoints(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        cls.server.calls = []
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join()

    def launch(self, args, data, allow=False, token=SECRET):
        env = dict(os.environ, ARKFLOW_HUB_URL=f"http://127.0.0.1:{self.server.server_port}",
                   ARKFLOW_TOKEN=token, ARKFLOW_ALLOW_APPROVAL_REQUESTS="1" if allow else "0")
        p = subprocess.run([sys.executable, SCRIPT, *args], env=env, input=data, text=True,
                           capture_output=True, timeout=5)
        self.assertNotIn(SECRET, p.stdout + p.stderr)
        self.assertNotIn("Traceback", p.stderr)
        return p

    def call(self, name, args=None, ok=True, **options):
        p = self.launch(["call", name], json.dumps(args or {}), **options)
        self.assertEqual(p.returncode == 0, ok, p.stdout + p.stderr)
        return json.loads(p.stdout)

    def test_read_views_hide_configuration(self):
        self.assertEqual(self.call("fleet_status"), {"state": "running", "version": "0.7.0"})
        self.assertEqual(self.call("list_nodes")["items"], [{"id": "node-a", "state": "online"}])
        self.assertEqual(self.call("list_jobs", {"page": 1, "page_size": 5})["items"][0]["observed_state"], "stopped")
        self.assertEqual(self.server.calls[-1][1], API + "/jobs?page=1&page_size=5")

    def test_validate_and_diff_follow_operation_not_command(self):
        args = {"node_id": "node-a", "format": "yaml", "content": "streams: []"}
        op = self.call("validate_node_config", args)
        self.assertNotIn("result", op)
        self.assertEqual(self.call("get_operation", {"operation_id": op["id"]})["result"],
                         {"valid": False, "errors": [{"path": "streams[0]"}]})
        op = self.call("diff_node_config", {"node_id": "node-a", "from_version": "v1", "to_version": "v2"})
        self.assertTrue(self.call("get_operation", {"operation_id": op["id"]})["result"]["changed"])

    def test_unknown_validation_targets_and_permissions(self):
        result = self.call("validate_job", {"spec": {"id": "demo"}, "node_ids": ["unknown"]})
        self.assertTrue(result["valid"])
        self.assertFalse(result["all_requested_compatible"])
        self.assertEqual(result["missing_node_ids"], ["unknown"])
        denied = self.call("fleet_status", ok=False, token="wrong")["error"]
        self.assertEqual((denied["code"], denied["http_status"]), ("forbidden", 403))

    def test_pinned_request_not_rollout_success(self):
        start = len(self.server.calls)
        self.call("request_config_approval", APPROVAL, ok=False)
        self.call("request_config_approval", {**APPROVAL, "node_ids": []}, ok=False, allow=True)
        self.call("request_config_approval", {**APPROVAL, "approve": True}, ok=False, allow=True)
        self.assertEqual(len(self.server.calls), start)
        req = self.call("request_config_approval", APPROVAL, allow=True)
        self.assertEqual(req["status"], "pending")
        self.assertEqual(self.server.calls[start:], [("POST", API + "/config-approvals", APPROVAL)])
        # A different principal's decision is represented only by the next GET from the Hub.
        req = self.call("get_approval", {"request_id": req["request_id"]})
        rollout = self.call("get_rollout", {"rollout_id": req["rollout_id"]})
        self.assertEqual(rollout["rollout"]["state"], "applying")
        self.assertNotEqual(rollout["rollout"]["config_version_id"], rollout["targets"][0]["observed_config_version"])

    def test_stdio_lifecycle_discovery_and_failures(self):
        def msg(method, p, rid=None):
            return {"jsonrpc": "2.0", "method": method, "params": p, **({"id": rid} if rid is not None else {})}
        frames = [
            msg("initialize", INIT, 1), msg("notifications/initialized", {}),
            msg("tools/list", {}, 2), msg("tools/call", {"name": "fleet_status"}, 3),
            msg("tools/call", {"name": "list_nodes", "arguments": {"page": True}}, 4),
            msg("tools/call", {"name": "request_config_approval", "arguments": APPROVAL}, 5),
            msg("tools/call", {"name": "not_a_tool"}, 6),
            msg("tools/call", {"name": "fleet_status"}),  # Notifications must not dispatch.
            msg("ping", {}, 7),
            msg("tools/call", {"name": "get_operation", "arguments": {"operation_id": "malformed"}}, 8),
            msg("tools/call", {"name": "list_nodes", "arguments": {"page": 99}}, 9),
            msg("tools/call", {"name": "fleet_status"}, 10),
        ]
        start = len(self.server.calls)
        p = self.launch(["stdio"], "\n".join(map(json.dumps, frames)) + "\n")
        self.assertEqual(p.returncode, 0)
        replies = {m["id"]: m for m in map(json.loads, p.stdout.splitlines())}
        self.assertEqual(len(replies), 10)
        self.assertEqual(replies[1]["result"]["protocolVersion"], INIT["protocolVersion"])
        self.assertEqual(len(replies[2]["result"]["tools"]), 9)
        self.assertEqual(replies[3]["result"]["structuredContent"], json.loads(replies[3]["result"]["content"][0]["text"]))
        self.assertTrue(replies[4]["result"]["isError"])
        for rid in (5, 6):
            self.assertEqual(replies[rid]["error"]["code"], -32602)
        for rid in (8, 9):
            self.assertTrue(replies[rid]["result"]["isError"])
            self.assertEqual(replies[rid]["result"]["structuredContent"]["error"]["code"], "invalid_hub_response")
        self.assertFalse(replies[10]["result"]["isError"])
        self.assertEqual([p for _, p, _ in self.server.calls[start:]],
                         [API + "/status", API + "/operations/malformed", API + "/nodes?page=99&page_size=25",
                          API + "/status"])


if __name__ == "__main__":
    unittest.main()
