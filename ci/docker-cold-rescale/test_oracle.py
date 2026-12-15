"""Mutation tests over real worker artifacts, not a synthetic substitute for a run."""
import json
from pathlib import Path
import sys
import unittest

from run import KEYS, check_rejected, check_stage

EVIDENCE = None


@unittest.skipUnless(len(sys.argv) == 2 and Path(sys.argv[1], "report.json").is_file(),
                     "pass a completed cold-rescale evidence directory")
class OracleTests(unittest.TestCase):
    def setUp(self):
        self.good = json.loads((EVIDENCE / "roundtrip-1" / "evidence.json").read_bytes())
        self.bad = json.loads((EVIDENCE / "missing-object" / "evidence.json").read_bytes())
        self.before = {k: 1 + k % 3 for k in range(KEYS)}
        self.victim = next(uri for uri in json.loads(
            (EVIDENCE / "roundtrip-0" / "evidence.json").read_bytes())["objects"] if "/state-" in uri)

    def check(self):
        return check_stage(self.good, 1, 3, self.before)

    def test_unmodified_sample(self):
        self.assertEqual(len(self.check()["rows"]), 32)
        self.assertEqual(len(check_rejected(self.bad, self.victim)), 3)

    def test_balanced_duplicate_and_loss(self):
        rows = self.good["phase"]["snapshot-0"]["rows"]
        rows[-1] = rows[0].copy()
        with self.assertRaises(AssertionError):
            self.check()

    def test_unmodified_global_rows_but_wrong_sink_owner(self):
        phase = self.good["phase"]
        phase["snapshot-1"]["rows"].append(phase["snapshot-0"]["rows"].pop())
        with self.assertRaises(AssertionError):
            self.check()

    def test_duplicate_restored_key(self):
        entries = self.good["phase"]["restored-1"]["entries"]
        entries.append(entries[0])
        with self.assertRaises(AssertionError):
            self.check()

    def test_wrong_count_before_new_input(self):
        self.good["phase"]["restored-1"]["entries"][0]["value"] = list(b"100")
        with self.assertRaises(AssertionError):
            self.check()

    def test_tcp_points_to_self(self):
        node = self.good["phase"]["bound-1"]
        self.good["phase"]["tcp-1"]["peer"] = f"{node['ip']}:{node['port']}"
        with self.assertRaises(AssertionError):
            self.check()

    def test_unreferenced_object(self):
        self.good["objects"]["extra.json"] = "{}"
        with self.assertRaises(AssertionError):
            self.check()

    def test_missing_snapshot_must_be_the_specific_failure(self):
        self.bad["phase"]["rejected-2"]["error"] = "timed out"
        with self.assertRaises(AssertionError):
            check_rejected(self.bad, self.victim)

    def test_incomplete_cut_must_not_read(self):
        self.bad["phase"]["rejected-0"]["read"] = True
        with self.assertRaises(AssertionError):
            check_rejected(self.bad, self.victim)

    def test_incomplete_cut_must_not_emit(self):
        self.bad["phase"]["rejected-1"]["rows"] = [[1, 3, 1]]
        with self.assertRaises(AssertionError):
            check_rejected(self.bad, self.victim)


if __name__ == "__main__":
    if len(sys.argv) != 2 or not Path(sys.argv[1], "report.json").is_file():
        raise SystemExit("pass a completed cold-rescale evidence directory")
    EVIDENCE = Path(sys.argv[1])
    unittest.main(argv=[sys.argv[0]])
