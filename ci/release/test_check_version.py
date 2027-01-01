"""Run with python3 -m unittest discover -s ci/release; fixtures never publish."""
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

CHECK = Path(__file__).with_name("check-version.py").resolve()


class ReleaseVersionTest(unittest.TestCase):
    def check(self, tag, workspace, app, chart):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "Cargo.toml").write_text(f'[workspace.package]\nversion = "{workspace}"\n')
            chart_path = root / "deploy/charts/arkflow/Chart.yaml"
            chart_path.parent.mkdir(parents=True)
            chart_path.write_text(f'version: {chart}\nappVersion: "{app}"\n')
            return subprocess.run([sys.executable, CHECK, tag], cwd=root, capture_output=True)

    def test_tags(self):
        for expected, tag, workspace, app, chart in [
            (True, "v0.7.0", "0.7.0", "0.7.0", "0.2.0"),
            (True, "v0.7.0-rc.1", "0.7.0-rc.1", "0.7.0-rc.1", "0.2.0-rc.1"),
            (False, "v0.7.0", "0.6.0", "0.7.0", "0.2.0"),
            (False, "v0.7.0", "0.7.0", "0.6.0", "0.2.0"),
            (False, "v0.7.0-rc.1", "0.7.0-rc.1", "0.7.0-rc.1", "0.2.0"),
            (False, "v0.7.0", "0.7.0", "0.7.0", "0.2.0-rc.1"),
            (False, "v0.7.0+build", "0.7.0+build", "0.7.0+build", "0.2.0"),
            (False, "v0.7.0-rc.01", "0.7.0-rc.01", "0.7.0-rc.01", "0.2.0-rc.1"),
            (False, "main", "0.7.0", "0.7.0", "0.2.0"),
        ]:
            with self.subTest(tag=tag, workspace=workspace, app=app, chart=chart):
                result = self.check(tag, workspace, app, chart)
                self.assertEqual(result.returncode == 0, expected, result.stderr.decode())
