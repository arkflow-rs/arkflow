#!/usr/bin/env python3
"""Bounded, allowlisted Linux host telemetry for the non-publishing engine probe."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import threading
import time


BUILD = ("docker", "buildx", "build", "--progress=rawjson", "--platform=linux/amd64",
         "--file=docker/Dockerfile", "--output=type=cacheonly", ".")
MEM = {"MemAvailable": "available_ram_mib", "SwapFree": "free_swap_mib",
       "SwapTotal": "total_swap_mib"}


def sample(meminfo=Path("/proc/meminfo"), disk=os.statvfs):
    result = dict.fromkeys(MEM.values())
    try:
        for line in meminfo.read_text().splitlines():
            name, _, value = line.partition(":")
            fields = value.split()
            if name in MEM and len(fields) == 2 and fields[1] == "kB":
                result[MEM[name]] = int(fields[0]) // 1024
    except (OSError, ValueError):
        pass
    for label, path in (("root_free_mib", "/"), ("work_free_mib", "."), ("mnt_free_mib", "/mnt")):
        try:
            s = disk(path)
            result[label] = s.f_bavail * s.f_frsize // (1024 * 1024)
        except OSError:
            result[label] = None
    return result


def host_tools(proc=Path("/proc")):
    """Counts, not PIDs/command lines. This does not attribute a linker to any specific crate."""
    try:
        processes = [item for item in proc.iterdir() if item.name.isdecimal()]
    except OSError:
        processes = []
    seen = linked = compiled = denied = 0
    for process in processes:
        try:
            name = (process / "comm").read_text().strip()
        except FileNotFoundError:  # normal process turnover
            continue
        except (OSError, UnicodeError):
            denied += 1
            continue
        seen += 1
        linked += name in {"ld", "ld.lld", "rust-lld", "ld.bfd", "ld.gold", "mold"}
        compiled += name == "rustc"
    return {"visible_linker_count": linked if seen else None, "visible_rustc_count": compiled if seen else None,
            "unreadable_process_count": denied if processes else None}


def snapshot():
    return {**sample(), **host_tools()}


def transitions(line):
    # Only inspect vertex metadata, never emit raw logs, errors, commands or env.
    try:
        msg = json.loads(line)
    except (ValueError, UnicodeError):
        return
    if not isinstance(msg, dict):
        return
    for v in msg.get("vertexes") or msg.get("Vertexes") or []:
        if not isinstance(v, dict):
            continue
        # Older BuildKit clients serialized the Go field names with capitals.
        v = {str(k).lower(): val for k, val in v.items()}
        name = v.get("name")
        if not isinstance(name, str):
            continue
        if "cargo chef cook " in name:
            phase = "compile_dependencies"
        elif "cargo build --release" in name:
            phase = "compile_and_link_engine"
        elif name.startswith("exporting"):
            phase = "export_build_result"
        else:
            continue
        if v.get("error"):
            state = "error"
        elif v.get("skipped"):
            state = "skipped"
        elif v.get("completed"):
            state = "cached" if v.get("cached") else "completed"
        elif v.get("started"):
            state = "started"
        else:
            continue
        yield phase, state


def summarize(job, annotations, event, merge):
    """Classify one engine job using saved GitHub REST responses; no inference from missing logs."""
    steps = {s.get("name"): s for s in job.get("steps", [])}
    build = steps.get("Build and push Docker image by digest", {})
    upload = steps.get("Upload digest", {})
    lost = any("The hosted runner lost communication with the server." in str(a.get("message", ""))
               for a in annotations)
    success = job.get("conclusion") == "success"
    if success:
        outcome = "success"
    elif job.get("conclusion") == "failure" and lost:
        outcome = "runner_lost"
    elif build.get("conclusion") == "failure":
        outcome = "build_step_failed"
    else:
        outcome = "unknown"
    last = next((label for name, label in [
        ("Upload digest", "upload_digest"), ("Export digest", "export_digest"),
        ("Build and push Docker image by digest", "build"), ("Extract Docker metadata", "metadata"),
        ("Set up Docker Buildx", "buildx_setup"), ("Add swap for the release LTO link", "swap_setup"),
        ("Checkout repository", "checkout")] if steps.get(name, {}).get("conclusion") == "success"), None)
    return {"outcome": outcome, "last_successful_phase": last,
            "digest_upload": "not_applicable" if event == "pull_request" else upload.get("conclusion"),
            "release": "not_applicable" if event == "pull_request"
            else "skipped" if merge == "skipped" else "unknown", "root_cause": None}


def observe():
    start = time.monotonic()
    lock, stop = threading.Lock(), threading.Event()

    def emit(event, **fields):
        with lock:
            print(json.dumps({"elapsed_s": round(time.monotonic() - start, 2),
                              "event": event, **fields}), flush=True)

    def heartbeat():
        while not stop.wait(15):
            emit("heartbeat", **snapshot())

    emit("start", **snapshot())
    worker = threading.Thread(target=heartbeat, daemon=True)
    worker.start()
    try:
        try:
            p = subprocess.Popen(BUILD, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        except OSError:
            emit("could_not_start_build")
            return 127
        seen = set()
        with p:
            for line in p.stdout:
                for phase, state in transitions(line):
                    if (phase, state) not in seen:
                        seen.add((phase, state))
                        emit("vertex", phase=phase, state=state, **snapshot())
            rc = p.wait()
        emit("exit", code=rc, **snapshot())
        return rc if rc >= 0 else 128 - rc
    finally:
        stop.set()
        worker.join()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    modes.add_parser("sample")
    modes.add_parser("build")
    report = modes.add_parser("summarize", help="Summarize saved GitHub job and annotation JSON")
    report.add_argument("--job", required=True, type=Path)
    report.add_argument("--annotations", required=True, type=Path)
    report.add_argument("--event", required=True, choices=("push", "pull_request"))
    report.add_argument("--merge", choices=("skipped", "unknown"), default="unknown")
    args = parser.parse_args()
    if args.mode == "summarize":
        print(json.dumps(summarize(json.loads(args.job.read_text()), json.loads(args.annotations.read_text()),
                                   args.event, args.merge)))
    elif args.mode == "sample":
        print(json.dumps(snapshot()))
    else:
        raise SystemExit(observe())
