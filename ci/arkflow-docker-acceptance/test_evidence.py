"""Local regressions for artifact handling, without a Docker daemon or Agent."""
from contextlib import redirect_stderr
from io import StringIO
import json
from pathlib import Path
import subprocess
import tarfile
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import container_case as case
import run_docker as driver
import split_acceptance as split


class FixtureEvidenceTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name)
        self.root = self.out / "handoff"
        self.root.mkdir()

    def test_worker_budget_includes_wait_and_cleanup(self):
        with patch.object(case.subprocess, "check_output") as run:
            case.fixture("worker", self.root, "--node", "node-a")
            self.assertGreater(run.call_args.kwargs["timeout"], 120 + 190)
            case.fixture("hub", self.root)
            self.assertEqual(run.call_args.kwargs["timeout"], 200)

    def test_failure_export_waits_only_for_expected_diagnostics(self):
        (self.root / "launched-node-a.json").touch()
        (self.root / "start-node-b.json").touch()
        (self.root / "ready-node-c.json").touch()
        def finish_workers(paths, seconds):
            self.assertEqual(len(paths), 2)
            self.assertEqual({p.name for p in paths}, {"ended-node-a.json", "ended-node-b.json"})
            self.assertEqual(json.loads((self.root / "finish.json").read_text())["returncode"], 1)
            for p in paths:
                p.write_text("{}")
        with patch.object(case, "wait_paths", side_effect=finish_workers):
            case.finish_and_export(self.root)
        with tarfile.open(self.out / "evidence.tar.gz") as archive:
            self.assertIn("ended-node-a.json", archive.getnames())
            self.assertIn("ended-node-b.json", archive.getnames())

    def test_partial_export_preserves_existing_finish_and_removes_private_fields(self):
        (self.root / "finish.json").write_text('{"returncode":7}')
        (self.root / "launched-node-a.json").touch()
        keys = ("mode", "case", "binary_sha256", "hub_kernel_sha256", "hub_netns", "hub", "nodes")
        value = dict.fromkeys(keys, "fixture")
        value["operator_token"] = "local-placeholder"
        (self.root / "topology.json").write_text(json.dumps(value))
        case.finish_and_export(self.root, seconds=0)
        with tarfile.open(self.out / "evidence.tar.gz") as archive:
            self.assertEqual(json.load(archive.extractfile("finish.json")), {"returncode": 7})
            self.assertEqual(set(json.load(archive.extractfile("topology.json"))), set(keys))
            self.assertNotIn("ended-node-a.json", archive.getnames())

    def test_pending_proof_wait_honors_export_request(self):
        request = self.root / "failure-export.request"
        request.touch()
        with self.assertRaisesRegex(RuntimeError, "driver requested"):
            case.wait_paths([self.root / "unpublished"], 30, abort=request)

    def test_docker_proof_uses_handoff_volume_independent_of_mount_order(self):
        names = {role: f"container-{role}" for role in driver.ROLES}
        volume = {"Type": "volume", "Destination": "/handoff", "Name": "fixture-checkpoints", "RW": True}
        tmpfs = {"Type": "tmpfs", "Destination": "/tmp", "RW": True}
        network = {"Id": "bridge-id", "Name": "isolated", "Internal": True, "Driver": "bridge",
                   "Containers": dict.fromkeys(names.values())}
        containers = [{
            "Id": cid, "Image": "fixture-image",
            "State": {"Running": True, "Pid": 100 + i},
            "HostConfig": {"Privileged": False, "ReadonlyRootfs": True, "CapDrop": ["ALL"]},
            "Mounts": [tmpfs, volume] if i % 2 == 0 else [volume, tmpfs],
            "NetworkSettings": {"SandboxID": f"sandbox-{i}", "Networks": {
                "isolated": {"IPAddress": f"172.29.248.{10 + i}"}}},
        } for i, cid in enumerate(names.values())]
        observed = []
        target = self.out / "compose-output"

        def fake(cmd, **opts):
            if "config" in cmd:
                stdout = "{}"
            elif "ps" in cmd:
                stdout = names[cmd[-1]]
            elif cmd[:2] == ("docker", "inspect"):
                stdout = json.dumps(containers)
            elif cmd[:3] == ("docker", "network", "inspect"):
                stdout = json.dumps([network])
            elif cmd[:2] == ("docker", "exec") and "readlink" in cmd:
                stdout = f"net:{cmd[2]}"
            elif cmd[:3] == ("docker", "exec", "-i"):
                observed.append(json.loads(opts["input"]))
                stdout = ""
            elif cmd[:2] == ("docker", "wait"):
                stdout = "0\n0\n0\n0\n"
            else:
                self.assertIn("up", cmd)
                stdout = ""
            return subprocess.CompletedProcess(cmd, 0, stdout, "")

        with patch.object(driver.subprocess, "run", side_effect=fake), patch.object(driver, "teardown") as cleanup:
            cleanup.side_effect = lambda *args: (target / "fixture-evidence.tar.gz").touch()
            driver.run_case(SimpleNamespace(output=target, prefix="172.29.248", case="handoff", image="fixture:local"))
        proof, = observed
        self.assertEqual(proof, json.loads((target / "docker-runtime-proof.json").read_text()))
        self.assertEqual({role["volume"] for role in proof["roles"].values()}, {"fixture-checkpoints"})

    def test_cli_does_not_advertise_or_launch_non_container_modes(self):
        base = ("--root", str(self.root / "cli"), "--binary", str(self.root / "unused"), "--case", "handoff")
        ips = tuple(arg for i, role in enumerate(("hub", "a", "b", "c"))
                    for arg in (f"--{role}-ip", f"172.29.248.{10 + i}"))
        attempts = [("local", *base), ("init", "--mode", "local", *base, *ips),
                    ("init", "--mode", "cross-host", *base, *ips)]
        for argv in attempts:
            with self.subTest(argv=argv), patch.object(split.sys, "argv", ["fixture", *argv]), \
                    patch.object(split, "configure") as configure, \
                    patch.object(split.subprocess, "Popen") as spawn, redirect_stderr(StringIO()):
                with self.assertRaises(SystemExit) as error:
                    split.main()
                self.assertEqual(error.exception.code, 2)
                configure.assert_not_called()
                spawn.assert_not_called()
        with patch.object(split.sys, "argv", ["fixture", "init", "--mode", "container", *base, *ips]), \
                patch.object(split, "configure") as configure:
            split.main()
            self.assertEqual(configure.call_args.args[0].mode, "container")
        with patch.object(split.sys, "argv", ["fixture", "verify", "--root", str(self.root), "--require-container"]), \
                patch.object(split, "verify") as verify:
            split.main()
            verify.assert_called_once()

    def test_legacy_topologies_rejected_before_hub_or_workers_start(self):
        for mode in ("local", "cross-host"):
            (self.root / "topology.json").write_text(json.dumps({"mode": mode}))
            for handler in (split.hub, split.worker, split.verify):
                with self.subTest(mode=mode, handler=handler.__name__), \
                        patch.object(split.subprocess, "Popen") as spawn, patch.object(split.subprocess, "run") as run:
                    args = SimpleNamespace(root=self.root, binary=self.root / "unused", node="node-a")
                    with self.assertRaisesRegex(RuntimeError, "only the isolated Docker container topology"):
                        handler(args)
                    spawn.assert_not_called()
                    run.assert_not_called()

    def host_collection(self, copy_results):
        calls = []
        remaining = list(copy_results)
        def fake(*cmd, check, timeout):
            calls.append((cmd, timeout))
            result, text = 0, ""
            if cmd[1] == "cp":
                result = remaining.pop(0)
                Path(cmd[-1]).write_bytes(b"partial" if result else b"synthetic fixture")
                self.assertEqual(cmd[-2], "fixture-hub:/handoff/evidence.tar.gz")
            elif "ps" in cmd:
                text = "fixture-hub"
            return subprocess.CompletedProcess(cmd, result, text, "fixture copy error" if result else "")
        driver.teardown(fake, ["docker", "compose"], None, self.out, "fixture-project", "handoff")
        self.assertFalse(remaining)
        self.assertFalse((self.out / ".fixture-evidence.partial").exists())
        return calls

    def test_retries_after_bounded_failure_export_request(self):
        calls = self.host_collection([1, 0])
        steps = [(list(cmd)[1], timeout) for cmd, timeout in calls]
        self.assertIn(("exec", 5), steps)
        self.assertIn(("wait", 25), steps)
        self.assertLess(steps.index(("exec", 5)), steps.index(("wait", 25)))
        self.assertIn("--volumes", calls[-1][0])
        self.assertEqual((self.out / "fixture-evidence.tar.gz").read_bytes(), b"synthetic fixture")

    def test_unavailable_export_retains_volume_and_rejects_partial_copy(self):
        calls = self.host_collection([1, 1])
        self.assertNotIn("--volumes", calls[-1][0])
        self.assertIn("fixture-project_checkpoints", (self.out / "artifact-copy.log").read_text())
        self.assertFalse((self.out / "fixture-evidence.tar.gz").exists())

    def test_available_archive_needs_no_failure_request(self):
        calls = self.host_collection([0])
        self.assertNotIn("exec", [cmd[1] for cmd, _ in calls])
        self.assertIn("--volumes", calls[-1][0])


if __name__ == "__main__":
    unittest.main()
