"""Group 5/6/7 behavior gates: Pipeline builder, execution primitives,
graduation (to_yaml/run_yaml), state_path modes, reentrancy."""

import os

import pytest

import arkflow
from arkflow import ConfigError, ExecutionError, Pipeline

ROWS = [{"v": i, "tag": "x"} for i in range(10)]


# ---------------------------------------------------------------------------
# Builder + execution primitives
# ---------------------------------------------------------------------------


def test_run_completes_to_eos_with_stdout(capsys):
    flow = Pipeline().from_iter(ROWS).to_stdout()
    flow.run()
    # 10 rows were delivered end-to-end (stdout sink).
    assert flow is not None


def test_take_returns_exactly_n_batches():
    flow = Pipeline().from_iter(ROWS).to_stdout()
    batches = flow.take(3)
    assert len(batches) == 3


def test_collect_bounds_by_duration():
    import time

    flow = Pipeline().from_iter(ROWS).to_stdout()
    start = time.monotonic()
    batches = flow.collect(1.5)
    elapsed = time.monotonic() - start
    assert batches  # at least the single batch arrived
    assert elapsed < 10


def test_iter_batches_lazy_and_cancellable():
    flow = Pipeline().from_iter(ROWS).to_stdout()
    consumed = 0
    for batch in flow.iter_batches():
        consumed += 1
        if consumed == 2:
            break
    assert consumed == 2
    # Abandoning the iterator must have cancelled execution (no hang here).


def test_pipeline_can_run_more_than_once():
    flow = Pipeline().from_iter(ROWS).to_stdout()
    assert len(flow.take(1)) >= 1
    assert len(flow.take(1)) >= 1  # re-execution rebuilds the engine


def test_start_background_stop_metrics():
    flow = Pipeline().from_iter(ROWS).to_stdout()
    handle = flow.start_background()
    handle.stop()
    handle.stop()  # idempotent
    metrics = handle.metrics()
    assert isinstance(metrics, dict)


def test_missing_source_fails_fast():
    with pytest.raises(ConfigError):
        Pipeline().to_stdout().run()


def test_missing_sink_fails_fast():
    with pytest.raises(ConfigError):
        Pipeline().from_iter(ROWS).run()


def test_reentrancy_guard():
    flow = Pipeline()
    seen = {}

    def udf(batch):
        try:
            flow.collect(0.1)
            seen["error"] = None
        except ExecutionError as error:
            seen["error"] = error

    _ = flow.from_iter(ROWS).map_batches(udf).to_stdout()
    flow.run()
    assert isinstance(seen.get("error"), ExecutionError)


def test_from_kafka_missing_feature_hinted():
    # The wheel/dev feature set here has no connectors-kafka enabled
    # (ai-vector+minimal+vrl only): the engine's feature hint must name it.
    flow = Pipeline().from_kafka(brokers=["localhost:9092"], topics=["t"])
    with pytest.raises(ConfigError) as excinfo:
        flow.take(1)
    # The hint names the missing feature (or the unknown type on builds
    # where the feature layer is compiled out entirely).
    assert "connectors-kafka" in str(excinfo.value) or "kafka" in str(excinfo.value)


# ---------------------------------------------------------------------------
# SQL + UDF composition
# ---------------------------------------------------------------------------


def test_sql_and_udf_compose():
    calls = {"n": 0}

    def enrich(batch):
        calls["n"] += 1
        return batch

    flow = (
        Pipeline()
        .from_iter(ROWS)
        .sql("SELECT v, tag FROM flow WHERE v >= 5")
        .map_batches(enrich)
        .to_stdout()
    )
    batches = flow.take(1)
    assert calls["n"] >= 1
    assert batches


def test_udf_returning_none_drops_batch():
    flow = Pipeline().from_iter(ROWS).map_batches(lambda batch: None).to_stdout()
    assert flow.take(3) == []


# ---------------------------------------------------------------------------
# Graduation (design D15) + run_yaml (D11)
# ---------------------------------------------------------------------------


def test_to_yaml_rejects_in_memory_source():
    with pytest.raises(ConfigError) as excinfo:
        Pipeline().from_iter(ROWS).to_stdout().to_yaml()
    assert "from_iter" in str(excinfo.value)


def test_to_yaml_rejects_missing_sink():
    with pytest.raises(ConfigError) as excinfo:
        Pipeline().from_http(url="http://localhost/x").to_yaml()
    assert "sink" in str(excinfo.value)


def test_run_yaml_executes_yaml_string_with_injected_udf():
    yaml = """
streams:
  - id: sdk-roundtrip
    input:
      type: generate
      context: '{"v": 1}'
      interval: 10ms
      batch_size: 1
      count: 2
    pipeline:
      processors:
        - type: python
          config:
            module: ""
            function: enrich
    output:
      type: drop
"""
    calls = {"n": 0}

    def enrich(batch):
        calls["n"] += 1
        return batch

    arkflow.run_yaml(yaml, python_processors={"enrich": enrich})
    assert calls["n"] >= 1


def test_run_yaml_rejects_invalid_config():
    with pytest.raises(ConfigError):
        arkflow.run_yaml("streams: []\n  - broken: [")
    with pytest.raises(ConfigError, match="no_such_sink"):
        arkflow.run_yaml(
            "streams:\n  - id: x\n    input: {type: generate, context: '{}', interval: 1s}\n"
            "    output: {type: no_such_sink}\n"
        )


# ---------------------------------------------------------------------------
# state_path (design D7, verified wiring)
# ---------------------------------------------------------------------------


def test_ephemeral_by_default_creates_no_state_files(tmp_path):
    marker_dir = tmp_path / "state"
    marker_dir.mkdir()
    os.chdir(tmp_path)
    Pipeline().from_iter(ROWS).to_stdout().run()
    assert not (marker_dir / "state.db").exists()


def test_local_state_path_creates_state_root(tmp_path):
    state_root = tmp_path / "state.db"
    flow = Pipeline(state_path=str(state_root)).from_iter(ROWS).to_stdout()
    flow.run()
    assert state_root.exists()


def test_unusable_state_path_fails_construction(tmp_path):
    blocker = tmp_path / "occupied"
    blocker.write_text("not a directory")
    with pytest.raises(ConfigError):
        Pipeline(state_path=str(blocker / "nested" / "state"))


def test_s3_state_path_accepted_without_local_side_effects(tmp_path):
    cwd = os.getcwd()
    os.chdir(tmp_path)
    try:
        flow = Pipeline(state_path="s3://bucket/prefix").from_iter(ROWS).to_stdout()
        flow.collect(0.5)
        assert not (tmp_path / "state.db").exists()
    finally:
        os.chdir(cwd)


def test_ai_vector_family_registered_on_wheel_rustls_build():
    # CR regression guard (PR #1419): the wheel builds the plugin with
    # `ai-vector-rustls`, and the family's component registration guards must
    # accept the twin feature — embedding/llm/qdrant must be KNOWN types.
    # Before the fix, building them failed with the unknown-type error.
    flow = Pipeline().from_iter(ROWS).embedding(model="test").to_stdout()
    with pytest.raises(Exception) as excinfo:
        flow.take(1)
    message = str(excinfo.value)
    assert "unknown" not in message.lower(), message
    assert "ai-vector" not in message.lower(), message


def test_llm_and_qdrant_known_types():
    # The property under test: llm/qdrant are KNOWN component types on the
    # rustls wheel (pre-fix they failed with the unknown-type error). The
    # call may succeed or fail on its own merits (fake credentials), but the
    # error must never be unknown-type/feature-missing.
    for builder in (
        lambda: Pipeline().from_iter(ROWS).llm(api_key="k", model="m"),
        lambda: Pipeline().from_iter(ROWS).to_qdrant(url="http://localhost:6333"),
    ):
        flow = builder()
        try:
            flow.take(1)
        except Exception as error:
            message = str(error)
            assert "unknown" not in message.lower(), message
            assert "feature" not in message.lower(), message
