#!/usr/bin/env python3
"""Prove that a local WAL replays one unacknowledged record after process loss."""

import argparse
import json
import queue
import subprocess
import tempfile
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


def config(port, messages):
    return {
        "logging": {"level": "info"},
        "health_check": {"enabled": True, "address": "127.0.0.1:0"},
        "streams": [{
            "id": "wal_demo",
            "input": {"type": "memory", "messages": messages},
            "pipeline": {"processors": []},
            "durability": {"enabled": True, "path": "./wal", "sync": "per_entry"},
            "output": {
                "type": "http",
                "url": f"http://127.0.0.1:{port}/",
                "method": "POST",
                "timeout_ms": 60_000,
                "retry_count": 0,
            },
        }],
    }


def require_request(process, received):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        try:
            return received.get(timeout=0.1)
        except queue.Empty:
            if process.poll() is not None:
                raise RuntimeError(f"ArkFlow exited with code {process.returncode}")
    raise RuntimeError("Timed out waiting for the record at the local HTTP sink")


def verify(binary, directory):
    event_id = f"before-crash-{uuid.uuid4().hex}"
    payload = json.dumps({"id": event_id}).encode()
    received = queue.Queue()
    release_first_request = threading.Event()
    command = [str(binary), "--config", "durable.yaml"]

    class Sink(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            # Hold the first response so the producer cannot acknowledge it.
            if not release_first_request.is_set():
                received.put(body)
                release_first_request.wait(20)
                return
            self.send_response(204)
            self.end_headers()
            received.put(body)

        def log_message(self, *_args):
            pass

    def write_config(messages):
        # JSON is a YAML subset, avoiding a Python dependency just to emit YAML.
        (directory / "durable.yaml").write_text(
            json.dumps(config(server.server_port, messages)), encoding="utf-8"
        )

    with ThreadingHTTPServer(("127.0.0.1", 0), Sink) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            write_config([payload.decode()])
            subprocess.run([*command, "--validate"], cwd=directory, check=True, timeout=15)
            with (directory / "before.log").open("w") as logs:
                with subprocess.Popen(command, cwd=directory, stdout=logs, stderr=subprocess.STDOUT) as engine:
                    try:
                        if require_request(engine, received) != payload:
                            raise RuntimeError("First run sent the wrong payload")
                    finally:
                        engine.kill()  # This process was started by this script.
                        engine.wait(timeout=5)
            print(f"1. Sink saw {event_id}; only this ArkFlow process was killed before the HTTP response.")

            write_config([])
            release_first_request.set()
            with (directory / "after.log").open("w") as logs:
                with subprocess.Popen(command, cwd=directory, stdout=logs, stderr=subprocess.STDOUT) as engine:
                    try:
                        if require_request(engine, received) != payload:
                            raise RuntimeError("Second run did not replay the original payload")
                    finally:
                        engine.terminate()
                        try:
                            engine.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            engine.kill()
                            engine.wait(timeout=5)
            if "WAL recovery: replaying entries" not in (directory / "after.log").read_text(encoding="utf-8"):
                raise RuntimeError("Restart log did not confirm WAL replay")
            print(f"2. Restart with no fresh input replayed {event_id}; sink responded HTTP 204.")
        finally:
            release_first_request.set()
            server.shutdown()
            worker.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("arkflow", type=Path, help="path to the native arkflow executable")
    binary = parser.parse_args().arkflow.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="arkflow-wal-demo-") as name:
        directory = Path(name)
        try:
            verify(binary, directory)
        except (OSError, RuntimeError, subprocess.SubprocessError) as error:
            print(f"WAL replay verification failed: {error}", flush=True)
            for log in ("before.log", "after.log"):
                path = directory / log
                if path.exists():
                    print(f"--- {log} ---\n{path.read_text(encoding='utf-8')}")
            raise SystemExit(1) from error


if __name__ == "__main__":
    main()
