#!/usr/bin/env python3
"""Reconcile cold 2→3→2 against a separately computed oracle and a 2→2→2 control."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import signal

from transport import containers, processes

KEYS = 16


def owner(key, width):
    # Independent FNV-1a hash, then invert the integer key-group boundaries.
    value = 0xCBF29CE484222325
    for byte in key.to_bytes(8, "big", signed=True):
        value = ((value ^ byte) * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return ((value % KEYS + 1) * width - 1) // KEYS


def check_state(snapshot, counts, width, part):
    assert snapshot["format_version"] == 1
    actual = {}
    for entry in snapshot["entries"]:
        assert entry["namespace"] == f"job:cold-rescale:state:default:operator:agg:task:agg-{part}"
        assert entry["expires_at_ms"] is None
        raw = bytes(entry["key"])
        assert len(raw) == 11 and raw[:3] == b"i64", raw
        key = int.from_bytes(raw[3:], "big", signed=True)
        assert key not in actual, f"duplicate key {key} at {part}"
        actual[key] = json.loads(bytes(entry["value"]))
    expected = {k: v for k, v in counts.items() if v and owner(k, width) == part}
    assert actual == expected, (part, actual, expected)


def check_cut(objects, epoch, width, states):
    cut = f"cut-{epoch}"
    path = f"checkpoints/{cut}/manifest.json"
    manifest = json.loads(objects[path])
    assert manifest["job_id"] == "cold-rescale" and manifest["job_version"] == 1
    assert manifest["checkpoint_id"] == cut and manifest["generation"] == epoch + 1
    barrier = manifest["in_flight_barrier"]
    assert barrier["checkpoint_id"] == cut and barrier["generation"] == epoch + 1
    expected = {f"{op}-{part}": f"host-{epoch}-{part}"
                for op in ("source", "agg", "sink") for part in range(width)}
    for field in ("task_attempts", "state_snapshots"):
        refs = manifest[field]
        assert len(refs) == len(expected)
        assert {r["task_id"]: r["node_id"] for r in refs} == expected
    files = {path}
    for ref in manifest["state_snapshots"]:
        uri = ref["uri"]
        assert re.fullmatch(rf"checkpoints/{cut}/split-plan-v1-{width}-[0-9a-f]{{64}}/"
                            rf"state-{int(ref['checksum'])}\.json", uri)
        assert len(objects[uri].encode()) == ref["bytes"]
        assert json.loads(objects[uri]) == states[ref["node_id"]], uri
        files.add(uri)
    assert len(files) == width + 1 and files == set(objects)
    return {name: hashlib.sha256(data.encode()).hexdigest() for name, data in objects.items()}


def check_stage(result, epoch, width, before):
    phase = result["phase"]
    counts, expected = before.copy(), []
    for key in sorted(counts):
        for n in range(1 + (key + epoch) % 3):
            counts[key] += 1
            expected.append([key, epoch * 100 + 3 * key + n, counts[key]])
    assert phase["committed"] == {"cut": f"cut-{epoch}"}
    states, rows, sockets = {}, [], []
    for i in range(width):
        node = phase[f"bound-{i}"]
        target = phase[f"bound-{(i + width - 1) % width}"]
        connection = phase[f"tcp-{i}"]
        assert connection["peer"] == f"{target['ip']}:{target['port']}"
        assert connection["local"].split(":")[0] == node["ip"] and int(connection["inode"]) > 0
        sockets.append(connection)
        if epoch:
            assert phase[f"preflight-{i}"] is True
        assert phase[f"acked-{i}"] is True
        check_state(phase[f"restored-{i}"], before, width, i)
        snap = phase[f"snapshot-{i}"]
        check_state(snap["state"], counts, width, i)
        states[node["node"]] = snap["state"]
        assert all(owner(k, width) == i for k, _, _ in snap["rows"]), f"wrong sink owner {i}"
        rows.extend(snap["rows"])
    assert sorted(rows) == expected, (rows, expected)
    files = check_cut(result["objects"], epoch, width, states)
    return dict(width=width, rows=sorted(rows), counts=counts, tcp=sockets,
                owners={k: owner(k, width) for k in counts}, checkpoints=files)


def check_rejected(result, victim):
    phase = result["phase"]
    assert not result["objects"]
    assert set(phase) == {f"{kind}-{part}" for kind in ("preflight", "bound", "work", "rejected")
                          for part in range(3)}, "unexpected recovery or output evidence"
    rejected = []
    for part in range(3):
        assert phase[f"preflight-{part}"] is False
        record = phase[f"rejected-{part}"]
        assert "missing state snapshot" in record["error"] and victim in record["error"]
        assert record["tasks"] == 0 and record["read"] is False
        assert record["acked"] is False and record["rows"] == []
        rejected.append(record)
    return rejected


def stage(args, label, epoch, width, objects, missing=False):
    out = args.out / label
    out.mkdir()
    request = dict(epoch=epoch, ips=["127.0.0.1"] * width, objects=objects, missing=missing)
    if args.image:
        result = containers(args.image, request, out)
        assert result["binary_sha256"] == args.sha256, "wrong worker binary in image"
    else:
        result = processes(args.binary, request, out)
    assert result["incoming"] == {name: hashlib.sha256(raw.encode()).hexdigest()
                                  for name, raw in objects.items()}, "wrong checkpoint transfer"
    nodes = [result["phase"][f"bound-{i}"] for i in range(width)]
    for i, node in enumerate(nodes):
        assert node["node"] == f"host-{epoch}-{i}" and node["ip"] == request["ips"][i]
        assert node["fresh_work"] is True and node["port"] > 0
        assert result["phase"][f"work-{i}"]["entries"] == []
    if args.image:
        assert len({n["netns"] for n in nodes}) == width
    else:
        assert [n["pid"] for n in nodes] == result["pids"]
    (out / "evidence.json").write_text(json.dumps(result, indent=2) + "\n")
    return result


def run(args):
    mode = "docker" if args.image else "process"
    summary = {"mode": mode, "binary_sha256": args.sha256}
    for name, widths in (("control", [2, 2, 2]), ("roundtrip", [2, 3, 2])):
        stages, objects = [], {}
        counts = dict.fromkeys(range(KEYS), 0)
        for epoch, width in enumerate(widths):
            if name == "roundtrip" and epoch == 1:
                # Drop a whole physical snapshot, keeping all manifest references.
                broken = objects.copy()
                victim = next(uri for uri in broken if "/state-" in uri)
                del broken[victim]
                failed = stage(args, "missing-object", epoch, width, broken, missing=True)
                summary["missing_object"] = check_rejected(failed, victim)
                print("missing snapshot: 3/3 rejected before start; retrying a clean fleet", flush=True)
            result = stage(args, f"{name}-{epoch}", epoch, width, objects)
            data = check_stage(result, epoch, width, counts)
            counts, objects = data["counts"], result["objects"]
            moved = [k for k in counts if epoch and owner(k, widths[epoch - 1]) != owner(k, width)]
            assert len(moved) == (9 if epoch and widths[epoch - 1] != width else 0)
            stages.append(dict(data, changed_owner_keys=moved))
            print(f"{name}: epoch={epoch} width={width} changed_owner={len(moved)} "
                  f"rows={len(data['rows'])} cumulative={sum(counts.values())} exact", flush=True)
        assert counts == dict.fromkeys(range(KEYS), 6)
        summary[name] = stages
    for a, b in zip(summary["control"], summary["roundtrip"], strict=True):
        assert a["rows"] == b["rows"] and a["counts"] == b["counts"]
    workdirs = [value["directory"] for artifact in args.out.glob("*/evidence.json")
                for key, value in json.loads(artifact.read_bytes())["phase"].items()
                if key.startswith("work-")]
    assert len(workdirs) == len(set(workdirs)) == 16, "missing or reused work directory"
    if args.image:
        proofs = [json.loads(p.read_bytes()) for p in args.out.glob("*/runtime.json")]
        assert len({p["image"] for p in proofs}) == 1
        assert len({p["volume"] for p in proofs}) == len({p["network"] for p in proofs}) == 7
        assert len({n["id"] for p in proofs for n in p["nodes"]}) == 16
    (args.out / "report.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(f"PASS: {mode}; 96 exact rows per journey; 16 keys × 6; missing snapshot rejected 3/3")


def interrupted(signum, _frame):
    raise InterruptedError(f"fixture interrupted by signal {signum}")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Do not disable assertions (-O)")
    signal.signal(signal.SIGTERM, interrupted)
    parser = argparse.ArgumentParser(description=__doc__)
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--binary", type=Path, help="Linux loopback smoke only: arkflow_server test ELF")
    target.add_argument("--image", help="Run fresh fleets from this local Docker image")
    parser.add_argument("--sha256", help="expected worker ELF digest (required with --image)")
    parser.add_argument("--out", required=True, type=Path, help="new evidence directory")
    options = parser.parse_args()
    if options.binary:
        options.binary = options.binary.resolve(strict=True)
        digest = hashlib.sha256()
        with options.binary.open("rb") as binary:
            for block in iter(lambda: binary.read(1024 * 1024), b""):
                digest.update(block)
        options.sha256 = digest.hexdigest()
    elif not re.fullmatch("[a-f0-9]{64}", options.sha256 or ""):
        parser.error("--image requires --sha256 of the compiled test executable")
    options.out.mkdir(parents=True, mode=0o700)
    run(options)
