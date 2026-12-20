"""Unit checks for the evidence verifier, not a substitute for the Docker cases."""
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from run import handoff_volume_name
from fixture import NODES, ROLES, put, validate_runtime, verify_recovery


def sample(case):
    checkpoint = "completed"
    initial = {
        f"{kind}-{branch}-0": ("node-a" if (branch == "a") != (kind == "count") else "node-b")
        for kind in ("source", "count", "sink") for branch in "ab"
    }
    recovered = {task: "node-c" if owner == "node-a" else owner
                 for task, owner in initial.items()}
    result = {
        "schema": 1,
        "job_id": "split-spare" if case == "handoff" else "split-spare-interrupted",
        "committed_checkpoint": checkpoint,
        "interrupted_checkpoint": None if case == "handoff" else "pending",
        "recovery_generation": 2, "published_while_recovering": 18,
        "initial_assignment": initial, "recovered_assignment": recovered,
        "before_failure": {}, "after_recovery": {"18": {}, "24": {}},
    }
    manifest = {
        "checkpoint_id": checkpoint, "generation": 1,
        "in_flight_barrier": {"checkpoint_id": checkpoint, "generation": 1},
        "task_attempts": [{"task_id": task} for task in sorted(initial)],
        "source_positions_by_task": {},
    }
    baseline = [[i, i // 3 + 1] for i in range(12)]
    for source in ("source-a", "source-b"):
        task = f"{source}-0"
        manifest["source_positions_by_task"][task] = [{"offset": 8}]
        result["before_failure"][source] = {
            "acknowledged": 12, "restored": [], "rows": baseline,
        }
        for limit in (18, 24):
            prefix = baseline if initial[task] == recovered[task] else []
            replay = [[i, i // 3 + 1] for i in range(8, limit)]
            result["after_recovery"][str(limit)][source] = {
                "acknowledged": limit, "restored": [8], "rows": prefix + replay,
            }
    return result, manifest


class RecoveryEvidenceTest(unittest.TestCase):
    def test_both_cases_report_duplicates_without_double_counting_state(self):
        for case in ("handoff", "interrupted"):
            with self.subTest(case=case):
                result, manifest = sample(case)
                verdict = verify_recovery(result, manifest, case, False)
                for observed in verdict.values():
                    self.assertEqual(observed["per_key"], [8, 8, 8])
                    self.assertEqual(observed["replayed"], [8, 9, 10, 11])
                    self.assertEqual((observed["unique"], observed["writes"]), (24, 28))

    def test_mismatched_source_offset_is_rejected(self):
        result, manifest = sample("handoff")
        result["after_recovery"]["18"]["source-a"]["restored"] = [12]
        with self.assertRaisesRegex(RuntimeError, "wrong restore offsets"):
            verify_recovery(result, manifest, "handoff", False)

    def test_earlier_row_double_apply_is_rejected_even_if_final_counts_match(self):
        result, manifest = sample("handoff")
        result["after_recovery"]["24"]["source-a"]["rows"][0][1] += 1
        with self.assertRaisesRegex(RuntimeError, "wrong keyed output"):
            verify_recovery(result, manifest, "handoff", False)

    def test_sealed_interrupted_round_is_rejected(self):
        result, manifest = sample("interrupted")
        with self.assertRaisesRegex(RuntimeError, "distinct and unsealed"):
            verify_recovery(result, manifest, "interrupted", True)

    def test_handoff_volume_evidence_is_independent_of_inspect_mount_order(self):
        volume = {"Destination": "/handoff", "Type": "volume", "RW": True, "Name": "checkpoints"}
        tmpfs = {"Destination": "/tmp", "Type": "tmpfs", "RW": True}
        for mounts in ([tmpfs, volume], [volume, tmpfs]):
            with self.subTest(first=mounts[0]["Destination"]):
                self.assertEqual(handoff_volume_name(mounts, "node-a"), "checkpoints")

    def test_same_namespace_cannot_pass_docker_gate(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            roles = {
                node: {"id": f"id-{i}", "sandbox_id": f"sandbox-{i}",
                       "netns": f"net:[{i}]", "ip": f"10.11.12.{i+10}", "volume": "test"}
                for i, node in enumerate(ROLES)
            }
            layout = {
                "hub_netns": roles["hub"]["netns"], "hub_kernel_sha256": "kernel",
                "binary_sha256": "binary", "hub": {"ip": roles["hub"]["ip"]},
                "nodes": {n: {"ip": roles[n]["ip"]} for n in NODES},
            }
            for node in NODES:
                put(root / f"ready-{node}.json", {
                    "node_id": node, "worker_pid": 7, "netns": roles[node]["netns"],
                    "kernel_sha256": "kernel", "binary_sha256": "binary",
                })
            proof = {"roles": roles, "network": {"internal": True, "driver": "bridge"}}
            validate_runtime(root, layout, proof)
            roles["node-c"]["netns"] = roles["node-b"]["netns"]
            with self.assertRaisesRegex(RuntimeError, "four different Docker network namespaces"):
                validate_runtime(root, layout, proof)


if __name__ == "__main__":
    unittest.main()
