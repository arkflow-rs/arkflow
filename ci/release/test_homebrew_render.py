"""Renderer tests: fixtures never publish. Runs under
`python3 -m unittest discover -s ci/release`."""
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

RENDER = Path(__file__).with_name("render_homebrew.py").resolve()
TEMPLATE = Path(__file__).with_name("homebrew").joinpath("arkflow-agent.rb.in").resolve()

TARGETS = [
    "x86_64-unknown-linux-gnu",
    "aarch64-unknown-linux-gnu",
    "x86_64-apple-darwin",
    "aarch64-apple-darwin",
]
SHA = "a" * 64


class RenderHomebrewTest(unittest.TestCase):
    def render(self, dist: Path) -> subprocess.CompletedProcess:
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "arkflow-agent.rb"
            result = subprocess.run(
                [
                    sys.executable,
                    str(RENDER),
                    str(TEMPLATE),
                    str(output),
                    "0.8.0",
                    str(dist),
                ],
                capture_output=True,
                text=True,
            )
            self.rendered = output.read_text() if output.exists() else ""
            self.output_path = output
            return result

    def dist_with_checksums(self, missing: str | None = None) -> Path:
        dist = Path(tempfile.mkdtemp())
        for target in TARGETS:
            if target == missing:
                continue
            (dist / f"arkflow-agent-0.8.0-{target}.tar.gz.sha256").write_text(f"{SHA}  archive\n")
        return dist

    def test_renders_all_four_platforms(self):
        result = self.render(self.dist_with_checksums())
        self.assertEqual(result.returncode, 0, result.stderr)
        for target in TARGETS:
            self.assertIn(f"releases/download/v0.8.0/arkflow-agent-0.8.0-{target}.tar.gz", self.rendered)
            self.assertIn(f'@SHA256_{target}@"\n'.replace("@SHA256_" + target + "@", SHA), self.rendered)
        self.assertNotIn("@", self.rendered.replace("@", "", 0))
        # No unresolved placeholders survive.
        self.assertFalse(any(token.startswith("@") for token in self.rendered.split()))

    def test_missing_checksum_fails_closed(self):
        result = self.render(self.dist_with_checksums(missing="x86_64-apple-darwin"))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("missing release checksum file", result.stderr)

    def test_garbage_checksum_fails_closed(self):
        dist = self.dist_with_checksums()
        (dist / "arkflow-agent-0.8.0-x86_64-unknown-linux-gnu.tar.gz.sha256").write_text(
            "not-a-digest  archive\n"
        )
        result = self.render(dist)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("sha256 digest", result.stderr)


if __name__ == "__main__":
    unittest.main()
