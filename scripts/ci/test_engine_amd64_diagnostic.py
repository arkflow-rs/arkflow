import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from types import SimpleNamespace

import engine_amd64_diagnostic as diag


class DiagnosticTests(unittest.TestCase):
    def test_units_unknown_and_disk(self):
        class Source:
            def read_text(self):
                return "MemAvailable: 2048 kB\nSwapFree: 0 kB\nSwapTotal: 51 KiB"
        def disk(path):
            if path == "/mnt":
                raise FileNotFoundError
            return SimpleNamespace(f_bavail=10, f_frsize=1048576)
        self.assertEqual(diag.sample(Source(), disk), {"available_ram_mib": 2, "free_swap_mib": 0,
                         "total_swap_mib": None, "root_free_mib": 10, "mnt_free_mib": None, "work_free_mib": 10})

    def test_vertices(self):
        event = {"vertexes": [{"name": "RUN cargo chef cook --release", "completed": "T", "cached": True},
                              {"name": "RUN if ... && cargo build --release", "started": "T"},
                              {"name": "exporting image", "error": "sensitive detail"},
                              {"name": "RUN another thing", "started": "T"}],
                 "logs": [{"data": "private"}]}
        self.assertEqual(list(diag.transitions(json.dumps(event))), [
            ("compile_dependencies", "cached"), ("compile_and_link_engine", "started"),
            ("export_build_result", "error")])

    def test_older_schema_and_non_events(self):
        self.assertEqual(list(diag.transitions('{"Vertexes":[{"Name":"exporting layers","Completed":"T"}]}')),
                         [("export_build_result", "completed")])
        for item in ("not JSON", "null", "[]", '{"logs":[{"data":"do not print"}]}'):
            self.assertEqual(list(diag.transitions(item)), [])

    def test_cli(self):
        script = Path(diag.__file__).absolute()
        self.assertIn("available_ram_mib", json.loads(subprocess.check_output([sys.executable, script, "sample"])))
        with tempfile.TemporaryDirectory() as d:
            docker = Path(d, "docker")
            docker.write_text("#!/bin/sh\n" + "test \"$*\" = '" + " ".join(diag.BUILD[1:]) + "' || exit 22\n"
                              + "echo 'never-echo-this' >&2\n"
                              + """echo '{"vertexes":[{"name":"RUN cargo build --release","started":"T"}]}' >&2\n"""
                              + 'exit "$PROBE_TEST_EXIT"\n')
            docker.chmod(0o755)
            for rc in (0, 17):
                result = subprocess.run([sys.executable, script, "build"], capture_output=True, text=True,
                                        env={**os.environ, "PATH": d + ":" + os.environ["PATH"],
                                             "PROBE_TEST_EXIT": str(rc)}, check=False)
                self.assertEqual(result.returncode, rc)
                self.assertNotIn("never-echo-this", result.stdout + result.stderr)
                rows = [json.loads(line) for line in io.StringIO(result.stdout)]
                self.assertEqual([r["event"] for r in rows], ["start", "vertex", "exit"])
                self.assertEqual(rows[-1]["code"], rc)

    def test_summary_separates_runner_failure_and_skipped_publish(self):
        job = {"conclusion": "failure", "steps": [{"name": "Extract Docker metadata", "conclusion": "success"},
               {"name": "Build and push Docker image by digest", "status": "in_progress", "conclusion": None}]}
        ann = [{"message": "The hosted runner lost communication with the server."}]
        out = diag.summarize(job, ann, "push", "skipped")
        self.assertEqual((out["outcome"], out["last_successful_phase"], out["release"], out["root_cause"]),
                         ("runner_lost", "metadata", "skipped", None))
        self.assertEqual(diag.summarize(job, [], "push", "skipped")["outcome"], "unknown")
        job["steps"][-1]["conclusion"] = "failure"
        self.assertEqual(diag.summarize(job, [], "push", "skipped")["outcome"], "build_step_failed")
        job["conclusion"] = "success"
        job["steps"][-1]["conclusion"] = "success"
        out = diag.summarize(job, [], "pull_request", "skipped")
        self.assertEqual((out["outcome"], out["digest_upload"], out["release"]),
                         ("success", "not_applicable", "not_applicable"))

    def test_visible_process_counts(self):
        with tempfile.TemporaryDirectory() as d:
            proc = Path(d)
            for i, name in enumerate(["rustc", "rust-lld", "unrelated"]):
                (proc / str(i)).mkdir()
                (proc / str(i) / "comm").write_text(name)
            self.assertEqual(diag.host_tools(proc), {"visible_linker_count": 1,
                "visible_rustc_count": 1, "unreadable_process_count": 0})
            self.assertIsNone(diag.host_tools(proc / "missing")["visible_linker_count"])
