"""Local deterministic checks for the release packaging and ABI policy."""
import hashlib
import re
import tempfile
import os
import sys
import unittest
from pathlib import Path

from check_native_bundle import validate
from smoke_python_bundle import wait_for_result
from stage_python_runtime import download, LOCK, MARKER, verify_layout


class NativeBundlePolicyTest(unittest.TestCase):
    def test_reject_v070_linux_host_python_and_new_glibc(self):
        old = " 0x1 (NEEDED) Shared library: [libpython3.14.so.1.0]\n"
        with self.assertRaisesRegex(ValueError, "RPATH"):
            validate("Linux", old)
        reloc = " 0x1d (RUNPATH) Library runpath: [$ORIGIN/python/lib]\n"
        with self.assertRaisesRegex(ValueError, "bundled Python"):
            validate("Linux", old + reloc)
        good = old.replace("3.14", "3.13") + reloc
        validate("Linux", good)
        with self.assertRaisesRegex(ValueError, "RPATH"):
            validate("Linux", good.replace("$ORIGIN/python/lib", "/host/lib"))
        version = " 0x0010: Name: GLIBC_2.39 Flags: none Version: 9\n"
        validate("glibc", version)
        validate("glibc", version.replace("2.39", "2.9"))
        validate("glibc", version + version.replace("2.39", "2.43").replace("none", "WEAK"))
        with self.assertRaisesRegex(ValueError, "2.43"):
            validate("glibc", version + version.replace("2.39", "2.43"))
        with self.assertRaisesRegex(ValueError, "Missing"):
            validate("glibc", "missing version table")

    def test_reject_v070_darwin_host_framework(self):
        old = "./arkflow:\n\t/Library/Frameworks/Python.framework/Versions/3.15/Python (compatibility version 3.15.0, current version 3.15.0)\n"
        with self.assertRaisesRegex(ValueError, "bundled Python"):
            validate("macOS", old)
        good = old.replace("/Library/Frameworks/Python.framework/Versions/3.15/Python",
                           "@rpath/libpython3.13.dylib").replace("3.15.0", "3.13.0")
        validate("macOS", good)
        with self.assertRaisesRegex(ValueError, "bundled Python"):
            validate("macOS", good + old)
        path = "cmd LC_RPATH\n cmdsize 40\n path @executable_path/python/lib (offset 12)\n"
        validate("macOS-rpath", path)
        with self.assertRaisesRegex(ValueError, "LC_RPATH"):
            validate("macOS-rpath", path.replace("@executable_path/python/lib", "/host/lib"))

    def test_pin_and_layout(self):
        self.assertEqual(MARKER, f"CPython {LOCK['python_version']}\n")
        for target, asset in LOCK["targets"].items():
            with self.subTest(target=target):
                self.assertRegex(asset["python_sha256"], r"^[a-f0-9]{64}$")
                self.assertRegex(asset["wheel_sha256"], r"^[a-f0-9]{64}$")
                self.assertTrue(asset["wheel_url"].startswith("https://files.pythonhosted.org/"))
                self.assertIn(f"pyarrow-{LOCK['pyarrow_version']}-cp313-cp313-", asset["wheel_url"])
                with tempfile.TemporaryDirectory() as temp:
                    root = Path(temp)
                    with self.assertRaisesRegex(ValueError, "Incomplete"):
                        verify_layout(root, target)

    def test_checksum_rejected_before_extraction(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / "source"
            source.write_bytes(b"fixture")
            expected = hashlib.sha256(b"fixture").hexdigest()
            output = root / "verified"
            download(source.as_uri(), output, expected)
            self.assertEqual(output.read_bytes(), b"fixture")
            with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
                download(source.as_uri(), root / "invalid", "0" * 64)

    def test_daemon_smoke_stops_after_result(self):
        child = (
            "import signal,time,sys;"
            "signal.signal(signal.SIGTERM,lambda *_:sys.exit(0));"
            "print('{\"doubled\":42}',flush=True);"
            "time.sleep(30)"
        )
        with tempfile.TemporaryDirectory() as temp:
            wait_for_result([sys.executable, "-c", child], Path(temp),
                            os.environ.copy(), {"doubled": 42}, timeout=2)

    def test_daemon_smoke_missing_output_fails(self):
        with tempfile.TemporaryDirectory() as temp:
            with self.assertRaisesRegex(RuntimeError, "without expected output"):
                wait_for_result([sys.executable, "-c", "print('wrong')"],
                                Path(temp), os.environ.copy(), {"doubled": 42}, timeout=2)
