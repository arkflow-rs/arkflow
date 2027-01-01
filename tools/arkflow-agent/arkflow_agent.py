#!/usr/bin/env python3
"""Local JSON CLI and MCP stdio adapter. Python 3.11+, standard library only."""
from __future__ import annotations

import argparse
import json
import sys
from time import monotonic

from hub_client import Failure, HubClient, ID_PATTERN, MAX_BODY, dumps, invalid

VERSION = "2025-11-25"
FRAME_LIMIT = 2 * MAX_BODY + 65536  # Escaping a serialized candidate adds overhead.
ID = {"type": "string", "pattern": ID_PATTERN, "maxLength": 256}
IDS = {"type": "array", "items": ID, "minItems": 1, "maxItems": 256, "uniqueItems": True}
PAGE = {"page": {"type": "integer", "minimum": 1, "maximum": 2147483647, "default": 1},
        "page_size": {"type": "integer", "minimum": 1, "maximum": 100, "default": 25}}
WRITE = "request_config_approval"
# Only names in this fixed registry can ever dispatch a HubClient method.
TOOLS = {
    "fleet_status": ("Read the Hub's fleet status.", {}),
    "list_nodes": ("Read one page of registered nodes.", PAGE),
    "list_jobs": ("Read one page of job desired and observed state, without raw specs.", PAGE),
    "validate_node_config": ("Validate an explicit node's candidate without applying it. "
                             "Use the returned operation id with get_operation.", {
        "node_id": ID, "format": {"type": "string", "enum": ["yaml", "json", "toml"]},
        "content": {"type": "string", "minLength": 1}}),
    "validate_job": ("Validate a Job spec for explicit nodes. Check all_requested_compatible, "
                     "not valid alone. This does not start a job.", {
        "spec": {"type": "object"}, "node_ids": IDS}),
    "diff_node_config": ("Ask one node to compare two agent-local versions without applying changes. "
                         "Read the returned operation id for its report.", {
        "node_id": ID, "from_version": ID, "to_version": ID}),
    "get_operation": ("Read a Hub operation. For successful validation/diff, read result.", {
        "operation_id": ID}),
    WRITE: ("Submit an approval request only. Confirm the immutable Hub version, exact targets and "
            "batch size with the user first. A different principal must decide in the Hub; never retry on timeout.", {
        "config_version": ID, "node_ids": IDS, "batch_size": {"type": "integer", "minimum": 1, "maximum": 256}}),
    "get_approval": ("Read the request and rollout_id if assigned. Approval does not imply convergence.", {
        "request_id": ID}),
    "get_rollout": ("Read rollout state and each target's observed_config_version; do not infer application "
                    "from the requested version.", {"rollout_id": ID}),
}


def catalogue(client):
    return {name: {"name": name, "description": description,
                   "inputSchema": {"type": "object", "properties": props,
                                   "required": [k for k, v in props.items() if "default" not in v],
                                   "additionalProperties": False},
                   # Node config checks/diffs enqueue diagnostic operations; do not label them read-only.
                   "annotations": {"readOnlyHint": name not in (WRITE, "validate_node_config", "diff_node_config"),
                                   "destructiveHint": False,
                                   "idempotentHint": name not in (WRITE, "validate_node_config", "diff_node_config"),
                                   "openWorldHint": False}}
            for name, (description, props) in TOOLS.items()
            if name != WRITE or client.allow_approval_requests}


def invoke(client, tools, name, args):
    if not isinstance(name, str) or name not in tools:
        raise Failure("unknown_tool", "Unknown or disabled tool.")
    schema = tools[name]["inputSchema"]
    if (not isinstance(args, dict) or args.keys() - schema["properties"].keys()
            or set(schema["required"]) - args.keys()):
        raise invalid("Missing or unexpected tool arguments. Consult the tool's inputSchema.")
    return getattr(client, name)(**args)


class ProtocolError(Exception):
    pass


class Session:
    def __init__(self, client):
        self.client, self.tools, self.phase = client, catalogue(client), "new"
        self.credits, self.last_call = 30.0, monotonic()

    def result(self, method, p):
        if method == "ping":
            return {}
        if method == "initialize":
            if (self.phase != "new" or not isinstance(p.get("protocolVersion"), str)
                    or not isinstance(p.get("capabilities"), dict) or not isinstance(p.get("clientInfo"), dict)):
                raise ProtocolError(-32602, "Invalid initialization.")
            self.phase = "starting"
            return {"protocolVersion": VERSION, "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {"name": "arkflow-agent", "version": "0.1.0"}}
        if self.phase != "ready":
            raise ProtocolError(-32600, "Initialize the session first.")
        if method == "tools/list":
            if p.get("cursor") is not None:
                raise ProtocolError(-32602, "Unknown cursor.")
            return {"tools": list(self.tools.values())}
        if method != "tools/call":
            raise ProtocolError(-32601, "Method not found.")
        name, args = p.get("name"), p.get("arguments", {})
        if not isinstance(name, str) or name not in self.tools or not isinstance(args, dict):
            raise ProtocolError(-32602, "Unknown tool or malformed call.")
        try:
            now = monotonic()
            self.credits = min(30.0, self.credits + now - self.last_call)
            self.last_call = now
            if self.credits < 1:
                raise Failure("rate_limited", "Local call limit reached; wait before a new call.")
            self.credits -= 1
            value, failed = invoke(self.client, self.tools, name, args), False
        except Failure as exc:
            value, failed = {"error": exc.detail}, True
        return {"content": [{"type": "text", "text": dumps(value)}], "structuredContent": value, "isError": failed}

    def message(self, doc):
        rid = None
        try:
            if not isinstance(doc, dict) or doc.get("jsonrpc") != "2.0" or not isinstance(doc.get("method"), str):
                raise ProtocolError(-32600, "Invalid request.")
            if "id" not in doc:
                if doc["method"] == "notifications/initialized" and self.phase == "starting":
                    self.phase = "ready"
                return None  # Notifications never produce protocol replies or dispatch tool calls.
            if type(doc["id"]) not in (int, str):
                raise ProtocolError(-32600, "Invalid request id.")
            rid = doc["id"]
            params = doc.get("params", {})
            if not isinstance(params, dict):
                raise ProtocolError(-32602, "Expected object params.")
            return {"jsonrpc": "2.0", "id": rid, "result": self.result(doc["method"], params)}
        except ProtocolError as exc:
            return rpc_error(rid, *exc.args)


def rpc_error(rid, code, message):
    return {"jsonrpc": "2.0", "id": rid, "error": {"code": code, "message": message}}


def decode(data):
    def reject(_):
        raise ValueError()
    value = json.loads(data.decode("utf-8"), parse_constant=reject)
    # Lone escaped surrogates cannot be placed on a UTF-8 MCP wire.
    dumps(value).encode("utf-8")
    return value


def serve(client):
    session = Session(client)
    while raw := sys.stdin.buffer.readline(FRAME_LIMIT + 1):
        if len(raw) > FRAME_LIMIT:
            while raw and not raw.endswith(b"\n"):
                raw = sys.stdin.buffer.readline(FRAME_LIMIT + 1)
            response = rpc_error(None, -32600, "Message too large.")
        else:
            try:
                response = session.message(decode(raw))
            except (ValueError, RecursionError):
                response = rpc_error(None, -32700, "Invalid JSON.")
        if response is not None:
            print(dumps(response), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="mode", required=True)
    sub.add_parser("stdio", help="serve local MCP over newline-delimited JSON-RPC")
    sub.add_parser("list", help="describe available tools")
    sub.add_parser("call", help="call a tool with JSON arguments from stdin").add_argument("tool")
    args = parser.parse_args()
    try:
        client = HubClient.from_env()
        if args.mode == "stdio":
            serve(client)
        elif args.mode == "list":
            print(dumps({"tools": list(catalogue(client).values())}))
        else:
            body = sys.stdin.buffer.read(FRAME_LIMIT + 1)
            if len(body) > FRAME_LIMIT:
                raise invalid("Input too large.")
            try:
                params = decode(body) if body.strip() else {}
            except (ValueError, RecursionError):
                raise invalid("Expected UTF-8 JSON arguments.") from None
            print(dumps(invoke(client, catalogue(client), args.tool, params)))
        return 0
    except Failure as exc:
        print(dumps({"error": exc.detail}), file=sys.stderr if args.mode == "stdio" else sys.stdout)
        return 1


if __name__ == "__main__":
    sys.exit(main())
