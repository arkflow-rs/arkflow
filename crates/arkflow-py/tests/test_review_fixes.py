"""Review-fix regression gates: from_iter re-run semantics, iteration
completeness under cancellation-prone consumers, driver EOS/exception
delivery, early close on a full channel, `__meta_*` projection defaults,
and duration validation. Each test names the review finding it pins."""

import time

import pytest

import arkflow
from arkflow import ExecutionError, Pipeline

ROWS = [{"v": i} for i in range(50)]


def _frame_of(batch):
    polars = pytest.importorskip("polars")
    return polars.DataFrame(batch)


def _rows_of(batch):
    return _frame_of(batch).to_dicts()


def _columns_of(batch):
    return _frame_of(batch).columns


# ---------------------------------------------------------------------------
# from_iter re-run semantics (review #18)
# ---------------------------------------------------------------------------


def test_list_source_reruns_from_the_start():
    # from_iter binds the CONTAINER: a second execution of the same pipeline
    # re-iterates the list instead of reading an exhausted iterator (the old
    # code bound the iterator object and delivered ZERO rows on run #2).
    flow = Pipeline().from_iter(ROWS).to_stdout()
    first = flow.take(2)
    second = flow.take(2)
    assert first and second, "both executions must deliver batches"
    rows = _rows_of(second[0])
    assert rows and rows[0]["v"] == 0, "run #2 restarts at the first row"


def test_one_shot_generator_exhausts_naturally():
    # A generator's __iter__ returns itself: the re-run semantics must NOT
    # resurrect it — the second execution sees EOS.
    def once():
        yield from ROWS[:3]

    flow = Pipeline().from_iter(once()).to_stdout()
    assert len(flow.take(3)) == 3
    assert flow.take(3) == []


# ---------------------------------------------------------------------------
# Iteration completeness (review #10)
# ---------------------------------------------------------------------------


def test_take_delivers_every_row_exactly_once_in_order():
    # Overlapping pulls used to clobber the shared delivery slot and drop
    # rows (19/100 pipelines lost a row). The single-producer channel makes
    # the row stream exact.
    flow = Pipeline().from_iter(ROWS).to_stdout()
    batches = flow.take(len(ROWS))
    assert len(batches) == len(ROWS)
    values = [_rows_of(batch)[0]["v"] for batch in batches]
    assert values == list(range(len(ROWS)))


def test_repeat_pipelines_stay_complete():
    for _ in range(10):
        flow = Pipeline().from_iter(ROWS[:10]).to_stdout()
        batches = flow.take(10)
        assert len(batches) == 10


def test_slow_generator_does_not_deadlock():
    # A generator that sleeps releases the GIL; the old shared-iterator-lock
    # design could wedge a second pull against the lock. The dedicated pull
    # thread holds no Rust lock across __next__.
    def slow():
        for i in range(3):
            time.sleep(0.15)
            yield {"v": i}

    flow = Pipeline().from_iter(slow()).to_stdout()
    start = time.monotonic()
    batches = flow.take(3)
    elapsed = time.monotonic() - start
    assert len(batches) == 3
    assert elapsed < 10


# ---------------------------------------------------------------------------
# Lazy iterator EOS and error delivery (review #11)
# ---------------------------------------------------------------------------


def test_iter_batches_sees_eos_while_flow_is_alive():
    # Holding a flow reference used to keep the collector channel open
    # forever: next() hung past 5s after the last batch. The per-execution
    # channel guard disconnects the channel when the driver finishes.
    flow = Pipeline().from_iter(ROWS[:3]).to_stdout()
    batches = list(flow.iter_batches())
    assert len(batches) == 3


def test_iter_batches_raises_driver_errors():
    # A driver exception used to be logged and swallowed: the consumer hung.
    # It must surface as a Python exception on the next() that observes the
    # disconnect.
    flow = Pipeline().from_iter([{"v": 1}, "not-a-row", {"v": 3}]).to_stdout()
    iterator = flow.iter_batches()
    with pytest.raises(ExecutionError):
        while True:
            if next(iterator) is None:
                break


# ---------------------------------------------------------------------------
# Early close on a full channel (review #12)
# ---------------------------------------------------------------------------


def test_close_unwinds_a_full_channel_quickly():
    # 5000 rows saturate the bounded collector; reading ONE batch then
    # closing used to block the process past 6s on an uncancellable sync
    # send. Dropping the receiver disconnects the channel and unwinds it.
    flow = Pipeline().from_iter(ROWS * 100).to_stdout()
    iterator = flow.iter_batches()
    assert next(iterator) is not None
    start = time.monotonic()
    iterator.close()
    elapsed = time.monotonic() - start
    assert elapsed < 5, f"close took {elapsed:.2f}s on a saturated channel"


# ---------------------------------------------------------------------------
# Meta-column projection defaults (review #19)
# ---------------------------------------------------------------------------


def test_meta_columns_hidden_by_default_across_interfaces():
    source = [{"v": 1, "__meta_offset": 7}]
    flow = Pipeline().from_iter(source).to_stdout()
    batch = flow.take(1)[0]
    assert not [name for name in _columns_of(batch) if name.startswith("__meta_")]
    batch = flow.collect(1.0)[0]
    assert not [name for name in _columns_of(batch) if name.startswith("__meta_")]
    batch = next(iter(flow.iter_batches()))
    assert not [name for name in _columns_of(batch) if name.startswith("__meta_")]


def test_include_meta_opts_back_in():
    source = [{"v": 1, "__meta_offset": 7}]
    flow = Pipeline().from_iter(source).to_stdout()
    batch = flow.take(1, include_meta=True)[0]
    assert "__meta_offset" in _columns_of(batch)
    batch = flow.collect(1.0, include_meta=True)[0]
    assert "__meta_offset" in _columns_of(batch)
    batch = next(iter(flow.iter_batches(include_meta=True)))
    assert "__meta_offset" in _columns_of(batch)


# ---------------------------------------------------------------------------
# Duration validation (review #21)
# ---------------------------------------------------------------------------


def test_collect_rejects_nonfinite_and_nonpositive_durations():
    # NaN used to panic in Duration::from_secs_f64 and surface as
    # PanicException; non-finite and non-positive values now raise
    # ValueError.
    flow = Pipeline().from_iter(ROWS).to_stdout()
    for bad in (float("nan"), float("inf"), float("-inf"), 1e300, 0.0, -1.0):
        with pytest.raises(ValueError):
            flow.collect(bad)
