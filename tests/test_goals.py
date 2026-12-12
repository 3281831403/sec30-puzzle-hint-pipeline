"""Additional acceptance checks for sec30-puzzle-hint-pipeline.

These complement ``test_public.py`` and pin the goals the public checks never
touch: strict refusal with reason totals, byte and answer stability across
batch splits and shuffled probes, cache capacity semantics, invalidation on a
new ingest, the exact size budgets and memory.
"""

import random
import sys
import tracemalloc
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))

from corpus import (broken_requests, broken_rows, cell_count, exact_answers,
                    make_stream, quality)  # noqa: E402

import hintpipe  # noqa: E402
import hintpipe.index as index_module  # noqa: E402
from hintpipe import report as report_module  # noqa: E402

ACC_MIN = 0.95
SEED = 2309
NULL = object()


def _each_row_alone(feed, probes, chunk):
    pipe = hintpipe.Pipeline()
    for start in range(0, len(feed), chunk):
        pipe.ingest(feed[start:start + chunk])
    answers = pipe.query(probes)
    return answers, pipe.snapshot()


def test_batched_ingest_matches_whole_batch():
    feed, probes = make_stream(SEED + 61, 220, 110)
    whole = hintpipe.run(feed, probes)
    for chunk in (1, 7, 64):
        answers, snapshot = _each_row_alone(feed, probes, chunk)
        assert answers == whole["answers"], "chunk %d changed the answers" % chunk
        assert snapshot == whole["snapshot"], "chunk %d changed the bytes" % chunk


def test_shuffled_probes_change_nothing():
    feed, probes = make_stream(SEED + 74, 220, 110)
    wanted = exact_answers(feed, probes)
    forward = hintpipe.run(feed, probes, wanted)
    for seed in (1, 2, 3):
        order = list(probes)
        random.Random(seed).shuffle(order)
        other = hintpipe.run(feed, order, wanted)
        first = {hit["rid"]: hit for hit in forward["answers"]}
        second = {hit["rid"]: hit for hit in other["answers"]}
        assert first == second, "probe order changed the answers"
        assert forward["report"] == other["report"], "probe order changed the summary"


def test_dirty_rows_fully_refused():
    feed, probes = make_stream(SEED + 87, 180, 90)
    dirty = broken_rows(60)
    clean = hintpipe.run(feed, probes)
    mixed = hintpipe.run(feed[:30] + dirty + feed[30:], probes)
    assert mixed["report"][report_module.KEPT] == len(feed)
    assert mixed["report"][report_module.DISCARDED] == len(dirty)
    assert sum(mixed["report"][report_module.REASONS].values()) == len(dirty)
    assert mixed["snapshot"] == clean["snapshot"], "a refused row entered the bytes"
    assert mixed["answers"] == clean["answers"], "a refused row entered the answers"
    assert mixed["report"][report_module.KEYS_FIELD] == cell_count(feed)


def test_dirty_probes_fully_refused():
    feed, probes = make_stream(SEED + 90, 220, 110)
    dirty = broken_requests(24)
    pipe = hintpipe.Pipeline()
    pipe.ingest(feed)
    clean = pipe.query(probes)
    pipe2 = hintpipe.Pipeline()
    pipe2.ingest(feed)
    mixed = pipe2.query(probes[:40] + dirty + probes[40:])
    assert mixed == clean, "a refused probe changed the other answers"
    assert pipe2.metrics()["refused"] == len(dirty)


def test_duplicate_rid_refused():
    feed, _probes = make_stream(SEED + 103, 40, 0)
    pipe = hintpipe.Pipeline()
    pipe.ingest(feed)
    probe = {"rid": "q0000", "facet": "mechanism", "key": "logic", "want": 2}
    answers = pipe.query([probe, dict(probe), dict(probe, key="search")])
    assert len(answers) == 1, "a duplicate probe was answered"
    assert pipe.metrics()["refused"] == 2


def test_cache_capacity_semantics():
    feed, probes = make_stream(SEED + 116, 220, 110)
    for capacity, expected in ((0, 0), (1, 1), (5, 5), (36, 36)):
        pipe = hintpipe.Pipeline(capacity=capacity)
        pipe.ingest(feed)
        pipe.query(probes)
        distinct = len({(pr["facet"], pr["key"].strip().lower()) for pr in probes})
        assert len(pipe.cache.entries()) == min(expected, distinct)
        for kind, value, n, top in pipe.cache.entries():
            stat = pipe.index.examine(kind, value)
            assert (n, list(top)) == (stat["n"], list(stat["top"]))


def test_new_ingest_invalidates_store():
    feed, probes = make_stream(SEED + 129, 120, 60)
    pipe = hintpipe.Pipeline()
    pipe.ingest(feed)
    pipe.query(probes)
    assert pipe.cache.entries()
    extra, _ = make_stream(SEED + 130, 40, 0)
    extra = [dict(row, **{"hint": "x" + row["hint"]}) for row in extra]
    pipe.ingest(extra)
    for kind, value, n, top in pipe.cache.entries():
        stat = pipe.index.examine(kind, value)
        assert (n, list(top)) == (stat["n"], list(stat["top"])), (
            "stale counters survived a new ingest")


def test_index_dump_size_and_order():
    feed, _ = make_stream(SEED + 201, 680, 0)
    forward = hintpipe.run(feed, [])
    backward = hintpipe.run(list(reversed(feed)), [])
    shuffled = list(feed)
    random.Random(7).shuffle(shuffled)
    other = hintpipe.run(shuffled, [])
    assert forward["snapshot"] == backward["snapshot"]
    assert forward["snapshot"] == other["snapshot"]
    assert len(forward["snapshot"]) <= 398, "index encoding above 398 bytes"
    assert forward["report"][report_module.BYTES] == len(forward["snapshot"])


def test_summary_numbers_match_state():
    feed, probes = make_stream(SEED + 214, 220, 110)
    wanted = exact_answers(feed, probes)
    out = hintpipe.run(feed, probes, wanted)
    report = out["report"]
    assert set(report) == set(report_module.FIELDS)
    assert report[report_module.SEEN] == len(feed)
    assert report[report_module.PROBES] == len(probes)
    assert report[report_module.ANSWERED] == len(out["answers"])
    assert report[report_module.KEYS_FIELD] == cell_count(feed)
    assert report[report_module.BYTES] == len(out["snapshot"])
    _correct, accuracy = quality(out["answers"], wanted)
    assert report[report_module.MATCHED] == len(probes)
    assert report[report_module.SHARE] == accuracy == 1.0


def test_tenfold_memory_and_share():
    feed, probes = make_stream(2347, 6800, 1700)
    wanted = exact_answers(feed, probes)
    tracemalloc.start()
    try:
        out = hintpipe.run(feed, probes, wanted)
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak / 1024.0 <= 6361
    _correct, accuracy = quality(out["answers"], wanted)
    assert accuracy >= ACC_MIN
    assert out["report"][report_module.PROBE_COST] <= 1848
    assert out["report"][report_module.READS] <= 21
