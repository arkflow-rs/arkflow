"""Run with python3 -m unittest discover -s ci/release; fixtures never publish."""
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

CHECK = Path(__file__).with_name("check-version.py").resolve()


class ReleaseVersionTest(unittest.TestCase):
    def check(self, tag, workspace, app, chart, agent=None):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "Cargo.toml").write_text(f'[workspace.package]\nversion = "{workspace}"\n')
            chart_path = root / "deploy/charts/arkflow/Chart.yaml"
            chart_path.parent.mkdir(parents=True)
            chart_path.write_text(f'version: {chart}\nappVersion: "{app}"\n')
            if agent is not None:
                # The ArkFlow Agent is an independent Cargo workspace under
                # tools/; its version rides the same release gate.
                agent_path = root / "tools/arkflow-agent/Cargo.toml"
                agent_path.parent.mkdir(parents=True)
                agent_path.write_text(f'[package]\nname = "arkflow-agent"\nversion = "{agent}"\n')
            return subprocess.run([sys.executable, CHECK, tag], cwd=root, capture_output=True)

    def test_tags(self):
        for expected, tag, workspace, app, chart, agent in [
            (True, "v0.7.0", "0.7.0", "0.7.0", "0.2.0", "0.7.0"),
            (True, "v0.8.0", "0.8.0", "0.8.0", "0.2.0", "0.8.0"),
            (True, "v0.7.0-rc.1", "0.7.0-rc.1", "0.7.0-rc.1", "0.2.0-rc.1", "0.7.0-rc.1"),
            (False, "v0.7.0", "0.6.0", "0.7.0", "0.2.0", "0.6.0"),
            (False, "v0.7.0", "0.7.0", "0.6.0", "0.2.0", "0.7.0"),
            (False, "v0.7.0-rc.1", "0.7.0-rc.1", "0.7.0-rc.1", "0.2.0", "0.7.0-rc.1"),
            (False, "v0.7.0", "0.7.0", "0.7.0", "0.2.0-rc.1", "0.7.0"),
            (False, "v0.7.0+build", "0.7.0+build", "0.7.0+build", "0.2.0", "0.7.0+build"),
            (False, "v0.7.0-rc.01", "0.7.0-rc.01", "0.7.0-rc.01", "0.2.0-rc.1", "0.7.0-rc.01"),
            (False, "main", "0.7.0", "0.7.0", "0.2.0", "0.7.0"),
        ]:
            with self.subTest(tag=tag, workspace=workspace, app=app, chart=chart, agent=agent):
                result = self.check(tag, workspace, app, chart, agent)
                self.assertEqual(result.returncode == 0, expected, result.stderr.decode())

    def test_agent_version_mismatch_blocks_the_release(self):
        result = self.check("v0.8.0", "0.8.0", "0.8.0", "0.2.0", "0.1.0")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("ArkFlow Agent version mismatch", result.stderr.decode())
        self.assertIn("0.1.0", result.stderr.decode())

    def test_missing_agent_manifest_blocks_the_release(self):
        # The agent's manifest is absent entirely: the gate must fail with an
        # actionable message instead of silently releasing without the agent.
        result = self.check("v0.8.0", "0.8.0", "0.8.0", "0.2.0", agent=None)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Missing tools/arkflow-agent/Cargo.toml", result.stderr.decode())
