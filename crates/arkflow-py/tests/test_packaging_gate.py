"""Wheel feature-set structural gate (design D8): the default (non-kafka)
wheel dependency graph must exclude the heavy connector families — the
Python twin of `build-feature-gating`'s cargo-tree assertion. Skipped when
cargo is unavailable (e.g. pure-Python CI runners without the toolchain)."""

import shutil
import subprocess

import pytest


def test_wheel_feature_tree_excludes_heavy_families():
    cargo = shutil.which("cargo")
    if cargo is None:
        pytest.skip("cargo not available")
    crate_dir = __file__.rsplit("/", 2)[0]
    result = subprocess.run(
        [cargo, "tree", "-p", "arkflow-py", "--locked"],
        cwd=crate_dir,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    tree = result.stdout
    # Heavy families that must stay out of the default wheel graph
    # (duckdb/ballista/hdfs/pulsar/mongodb/rdkafka per design D8).
    for forbidden in [
        "duckdb",
        "ballista",
        "hdfs-native-object-store",
        "pulsar",
        "mongodb",
        "rdkafka",
    ]:
        assert not any(
            line.strip().startswith(forbidden) or f" {forbidden} v" in line
            for line in tree.splitlines()
        ), f"{forbidden} must not appear in the arkflow-py dependency graph"


def test_kafka_feature_optional():
    cargo = shutil.which("cargo")
    if cargo is None:
        pytest.skip("cargo not available")
    crate_dir = __file__.rsplit("/", 2)[0]
    result = subprocess.run(
        [cargo, "tree", "-p", "arkflow-py", "--features", "kafka", "--locked"],
        cwd=crate_dir,
        capture_output=True,
        text=True,
    )
    # The opt-in kafka feature must at least RESOLVE (vendored rdkafka on the
    # wheel platforms); failure here is a packaging regression.
    assert result.returncode == 0, result.stderr[-2000:]
    assert "rdkafka" in result.stdout
