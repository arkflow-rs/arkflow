"""Bounded operator client for ArkFlow Hub v1. No general HTTP interface is exported."""
from __future__ import annotations

import http.client
import json
import os
import re
import uuid
from typing import Any, TypedDict, TypeVar, Generic, cast
from urllib.parse import urlencode, urlsplit


class Failure(Exception):
    def __init__(self, code: str, message: str, **extra: Any):
        super().__init__(message)
        self.detail = {"code": code, "message": message, **extra}


def invalid(message: str) -> Failure:
    return Failure("invalid_argument", message)


def dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


class Fleet(TypedDict, total=False):
    version: str
    state: str
    uptime_seconds: int
    streams_total: int
    streams_running: int
    streams_failed: int
    approval_required: bool


class Node(TypedDict, total=False):
    id: str
    version: str
    state: str
    streams_total: int
    streams_running: int
    streams_failed: int
    last_seen_at_ms: int


class Job(TypedDict, total=False):
    job_id: str
    desired_state: str
    observed_state: str
    convergence: str
    generation: int
    version: int


T = TypeVar("T")


class Page(TypedDict, Generic[T]):
    page: int
    page_size: int
    total: int
    items: list[T]


MAX_BODY = 2 * 1024 * 1024
MAX_REPLY = 4 * 1024 * 1024
ID_PATTERN = r"^[A-Za-z0-9_:@-][A-Za-z0-9._:@-]{0,255}$"


def identifier(v: str) -> str:
    if not isinstance(v, str) or not re.fullmatch(ID_PATTERN, v):
        raise invalid("Expected one explicit resource ID (1–256 ASCII characters).")
    return v


def integer(v: int, lo: int, hi: int) -> int:
    if type(v) is not int or not lo <= v <= hi:
        raise invalid(f"Expected an integer in {lo}..{hi}.")
    return v


def targets(ids: list[str]) -> list[str]:
    if not isinstance(ids, list) or not 1 <= len(ids) <= 256:
        raise invalid("Provide 1–256 explicit node IDs.")
    for item in ids:
        identifier(item)
    if len(set(ids)) != len(ids):
        raise invalid("Duplicate node IDs are not allowed.")
    return ids


def bad_response() -> Failure:
    return Failure("invalid_hub_response", "Hub did not return the expected result.")


_NUMBERS = frozenset("""page page_size total uptime_seconds streams_total streams_running streams_failed
    last_seen_at_ms generation progress batch_size created_at_ms updated_at_ms expires_at_ms current_batch
    total_targets""".split())
_FLAGS = frozenset(("approval_required", "compatible", "changed", "valid"))


def view(obj: dict, keys: str, required: str = "", *, numeric_version: bool = False) -> dict:
    """Project known scalars only. A malformed response fails this call, not the MCP session."""
    if not isinstance(obj, dict) or any(obj.get(k) is None for k in required.split()):
        raise bad_response()
    result = {}
    for key in keys.split():
        if key not in obj:
            continue
        value = obj[key]
        numeric = key in _NUMBERS or (numeric_version and key == "version")
        expected = int if numeric else bool if key in _FLAGS else str
        if value is not None and type(value) is not expected:
            raise bad_response()
        result[key] = value
    return result


def rows(obj: dict, key: str) -> list[dict]:
    value = obj.get(key)
    if not isinstance(value, list) or not all(isinstance(x, dict) for x in value):
        raise bad_response()
    return value


def strings(value: Any) -> list[str]:
    if not isinstance(value, list) or not all(isinstance(x, str) for x in value):
        raise bad_response()
    return value


def operation(obj: dict) -> dict:
    data = view(obj, "id operation node_id state progress correlation_id", "id operation state")
    result = obj.get("result")
    if data["state"] == "succeeded":
        if data["operation"] in ("validate_configuration", "diff_configuration") and not isinstance(result, dict):
            raise Failure("missing_report", "Operation succeeded without a diagnostic report.")
        if data["operation"] == "validate_configuration":
            if type(result.get("valid")) is not bool:
                raise bad_response()
            data["result"] = {"valid": result["valid"], "errors":
                              [view(x, "path", "path") for x in rows(result, "errors")]}
        elif data["operation"] == "diff_configuration":
            if type(result.get("changed")) is not bool:
                raise bad_response()
            data["result"] = view(result, "from to changed from_format to_format", "from to changed")
    return data


def approval(obj: dict) -> dict:
    summary = view(obj, "request_id config_version_id batch_size requester_id status rollout_id "
                   "created_at_ms updated_at_ms expires_at_ms correlation_id", "request_id status")
    summary["targets"] = strings(obj.get("targets"))
    return summary


class HubClient:
    def __init__(self, origin: str, token: str, *, allow_approval_requests: bool = False, timeout: float = 10):
        try:
            url = urlsplit(origin)
            host, port = url.hostname, url.port
            local = host in ("127.0.0.1", "localhost", "::1")
            if (not host or url.scheme not in ("http", "https") or
                (url.scheme == "http" and not local) or url.username is not None or
                url.password is not None or url.path not in ("", "/") or url.query or url.fragment):
                raise ValueError()
            if not token or any(not 33 <= ord(c) <= 126 for c in token):
                raise ValueError()
        except ValueError:
            raise Failure("invalid_connection", "Set ARKFLOW_HUB_URL to an HTTPS origin "
                          "(HTTP only on loopback) and supply ARKFLOW_TOKEN through the environment.") from None
        self._scheme, self._host, self._port, self._token = url.scheme, host, port, token
        if not 0.1 <= timeout <= 30:
            raise invalid("ARKFLOW_TIMEOUT_SECONDS must be 0.1–30 seconds.")
        self._timeout = timeout
        self.allow_approval_requests = allow_approval_requests

    @classmethod
    def from_env(cls) -> HubClient:
        try:
            timeout = float(os.getenv("ARKFLOW_TIMEOUT_SECONDS", "10"))
        except ValueError:
            raise invalid("ARKFLOW_TIMEOUT_SECONDS must be 0.1–30 seconds.") from None
        return cls(os.getenv("ARKFLOW_HUB_URL", ""), os.getenv("ARKFLOW_TOKEN", ""), timeout=timeout,
                   allow_approval_requests=os.getenv("ARKFLOW_ALLOW_APPROVAL_REQUESTS") == "1")

    def _exchange(self, method: str, route: str, data: dict | None = None) -> dict:
        # One attempt; no proxy or redirect handling. Never replay even a POST on disconnect.
        body = dumps(data).encode("utf-8") if data is not None else None
        if body is not None and len(body) > MAX_BODY:
            raise invalid("Request body exceeds the Hub's 2 MiB limit.")
        correlation = "arkflow-client-" + uuid.uuid4().hex
        conn_type = http.client.HTTPSConnection if self._scheme == "https" else http.client.HTTPConnection
        conn = conn_type(self._host, self._port, timeout=self._timeout)
        try:
            conn.request(method, "/api/v1" + route, body, {
                "Authorization": "Bearer " + self._token, "Accept": "application/json",
                "Content-Type": "application/json", "X-Correlation-ID": correlation})
            res = conn.getresponse()
            payload = res.read(MAX_REPLY + 1)
            if not 200 <= res.status < 300:
                code = "hub_http_error"
                try:
                    doc = json.loads(payload) if len(payload) <= MAX_REPLY else None
                    c = doc.get("code") if isinstance(doc, dict) else None
                    if isinstance(c, str) and re.fullmatch(r"[a-z][a-z0-9_]{0,80}", c) and self._token not in c:
                        code = c
                except (ValueError, RecursionError):
                    pass
                raise Failure(code, "Hub denied access." if res.status in (401, 403)
                              else "Hub rejected the request.", http_status=res.status, correlation_id=correlation)
            if len(payload) > MAX_REPLY:
                raise Failure("response_too_large", "Hub result exceeded the 4 MiB local limit.",
                              correlation_id=correlation)
            doc = json.loads(payload)
            if not isinstance(doc, dict):
                raise bad_response()
            # If the Hub accidentally echoes the configured bearer in a diagnostic or ID,
            # do not pass it to either adapter. Unknown response fields are not projected.
            def mask(value):
                if isinstance(value, str):
                    return value.replace(self._token, "[redacted]")
                if isinstance(value, dict):
                    return {k: mask(v) for k, v in value.items()}
                if isinstance(value, list):
                    return [mask(v) for v in value]
                return value
            result = mask(doc)
            dumps(result).encode("utf-8")
            return result
        except (OSError, http.client.HTTPException):
            raise Failure("transport_error", "No confirmed response; inspect Hub state before repeating any request.",
                          correlation_id=correlation) from None
        except (ValueError, RecursionError):
            raise bad_response() from None
        finally:
            conn.close()

    def fleet_status(self) -> Fleet:
        return cast(Fleet, view(self._exchange("GET", "/status"), " ".join(Fleet.__annotations__), "state"))

    def _page(self, path: str, page: int, page_size: int, model: type, identity: str) -> dict:
        query = urlencode({"page": integer(page, 1, 2**31-1), "page_size": integer(page_size, 1, 100)})
        doc = self._exchange("GET", path + "?" + query)
        meta = view(doc, "page page_size total", "page page_size total")
        meta["items"] = [view(x, " ".join(model.__annotations__), identity, numeric_version=model is Job)
                         for x in rows(doc, "items")]
        return meta

    def list_nodes(self, page: int = 1, page_size: int = 25) -> Page[Node]:
        return cast(Page[Node], self._page("/nodes", page, page_size, Node, "id"))

    def list_jobs(self, page: int = 1, page_size: int = 25) -> Page[Job]:
        return cast(Page[Job], self._page("/jobs", page, page_size, Job, "job_id"))

    def validate_node_config(self, node_id: str, format: str, content: str) -> dict:
        if format not in ("yaml", "json", "toml") or not isinstance(content, str) or not content.strip():
            raise invalid("Supply a nonempty YAML, JSON, or TOML candidate.")
        return operation(self._exchange("POST", f"/nodes/{identifier(node_id)}/configuration/validate",
                                        {"format": format, "content": content}))

    def validate_job(self, spec: dict, node_ids: list[str]) -> dict:
        if not isinstance(spec, dict):
            raise invalid("spec must be a JSON object.")
        doc = self._exchange("POST", "/jobs/validate", {"spec": spec, "node_ids": targets(node_ids)})
        if type(doc.get("valid")) is not bool:
            raise bad_response()
        matrix = []
        for node in rows(doc, "nodes"):
            item = view(node, "node_id state compatible", "node_id compatible")
            if type(item.get("compatible")) is not bool or not isinstance(item.get("node_id"), str):
                raise bad_response()
            item["missing_capabilities"] = strings(node.get("missing_capabilities", []))
            matrix.append(item)
        missing = sorted(set(node_ids) - {item["node_id"] for item in matrix})
        return {"valid": doc["valid"], "nodes": matrix, "missing_node_ids": missing,
                "all_requested_compatible": doc["valid"] and not missing and all(x["compatible"] for x in matrix),
                "warnings": strings(doc.get("warnings", []))}

    def diff_node_config(self, node_id: str, from_version: str, to_version: str) -> dict:
        query = urlencode({"from": identifier(from_version), "to": identifier(to_version)})
        return operation(self._exchange("GET", f"/nodes/{identifier(node_id)}/configuration/diff?{query}"))

    def get_operation(self, operation_id: str) -> dict:
        return operation(self._exchange("GET", "/operations/" + identifier(operation_id)))

    def request_config_approval(self, config_version: str, node_ids: list[str], batch_size: int) -> dict:
        if not self.allow_approval_requests:
            raise Failure("approval_requests_disabled", "Submitting approval requests is disabled.")
        return approval(self._exchange("POST", "/config-approvals", {
            "config_version": identifier(config_version), "node_ids": targets(node_ids),
            "batch_size": integer(batch_size, 1, 256)}))

    def get_approval(self, request_id: str) -> dict:
        return approval(self._exchange("GET", "/config-approvals/" + identifier(request_id)))

    def get_rollout(self, rollout_id: str) -> dict:
        doc = self._exchange("GET", "/rollouts/" + identifier(rollout_id))
        return {"rollout": view(doc.get("rollout"), "rollout_id config_version_id state batch_size "
                                "current_batch total_targets updated_at_ms", "rollout_id state"),
                "targets": [view(t, "node_id state observed_config_version updated_at_ms", "node_id state")
                            for t in rows(doc, "targets")]}
