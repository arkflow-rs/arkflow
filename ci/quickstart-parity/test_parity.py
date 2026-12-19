"""Offline checks for parity evidence; no external runtime or network needed."""
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import parity


class ParityChecks(unittest.TestCase):
    def test_optimized_cli_cannot_write_pass_report_for_wrong_output(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            binary = root / "synthetic-cli"
            binary.write_text("#!/bin/sh\necho synthetic-empty-output\n")
            binary.chmod(0o700)
            out = root / "evidence"
            cmd = [sys.executable, "-O", str(parity.ROOT / "parity.py"),
                   "--binary", str(binary), "--out", str(out)]
            r = subprocess.run(cmd, capture_output=True, text=True, timeout=20)
            self.assertNotEqual(r.returncode, 0)
            self.assertIn("ParityError", r.stderr)
            self.assertFalse((out / "native.json").exists())

    def test_browser_valid_rows_alone_cannot_pass(self):
        parity.equivalent(parity.GOLD, parity.GOLD)
        for status, errors in (("failed", ["TIMEOUT"]), ("succeeded", ["TIMEOUT"]),
                               ("running", []), ("failed", [])):
            with self.subTest(status=status, errors=errors), self.assertRaises(parity.ParityError):
                parity.verify_browser_outcome(status, errors, False)
        parity.verify_browser_outcome("succeeded", [], False)
        parity.verify_browser_outcome("failed", ["SOURCE_ERROR"], True)
        with self.assertRaises(parity.ParityError):
            parity.verify_browser_outcome("succeeded", [], True)

    def test_fingerprints_must_exist_and_match_in_each_case(self):
        js, wasm = parity.ASSETS
        first = {js: "js-A", wasm: "wasm-A"}
        parity.verify_assets(first, {})
        parity.verify_assets(first.copy(), first)
        for observed in ({}, {js: "js-A"}, {**first, wasm: "wasm-B"}, {**first, js: "js-B"}):
            with self.subTest(observed=observed), self.assertRaises(parity.ParityError):
                parity.verify_assets(observed, first)
