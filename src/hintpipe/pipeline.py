"""Pipeline: the entry point wiring intake, counters, store, answering, summary.

Contract
--------
``Pipeline()``
    Empty model.
``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int}``
    Folds one batch into the model.
``Pipeline.query(requests) -> [answer, ...]``
    Returns one answer per accepted probe, in input order.
``Pipeline.snapshot() -> bytes``
    One byte string for the whole model state, independent of ingest order.
``Pipeline.metrics() -> dict``
    Counter mapping.
``Pipeline.report(truth=None) -> dict``
    Summary over the last answers.
``run(rows, requests, truth=None)``
    One-shot helper used by the checks and by ``tools/bench.py``.
"""

from __future__ import annotations

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

HEADER = b"HND1"  # kept for readers of the old container; snapshot is index-encoded


class Pipeline:
    """Model state for one batch."""

    def __init__(self, capacity=cache_module.DEFAULT_CAPACITY):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index, capacity)
        self._meter = {}
        self._answers = []
        self._refused = 0
        self._rejected = 0
        self._row_reasons = {}

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        rows = list(rows)
        batch = ingest.ingest_batch(rows, self._meter)
        for record in batch["accepted"]:
            self._index.add(record, self._meter)
        if batch["accepted"]:
            # A new hint changes the counters; counters kept from before it
            # must not answer probes again.
            self._cache.clear()
        ingest.bump(self._meter, "rows_seen", len(rows))
        ingest.bump(self._meter, "accepted", len(batch["accepted"]))
        ingest.bump(self._meter, "rejected", len(batch["rejected"]))
        self._rejected += len(batch["rejected"])
        for item in batch["rejected"]:
            reason = item["reason"]
            self._row_reasons[reason] = self._row_reasons.get(reason, 0) + 1
        return {"accepted": len(batch["accepted"]),
                "rejected": len(batch["rejected"])}

    def query(self, requests):
        requests = list(requests)
        batch = query_module.answer_batch(
            self._index, self._cache, requests, self._meter)
        self._answers = batch["answers"]
        ingest.bump(self._meter, "requests_seen", len(requests))
        ingest.bump(self._meter, "refused", batch["refused"])
        self._refused += batch["refused"]
        return self._answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        return self._index.dump()

    def report(self, truth=None):
        return report_module.build(
            self._answers, truth, self.metrics(),
            snapshot_bytes=len(self.snapshot()),
            rejected=self._rejected,
            reasons=self._row_reasons,
            refused=self._refused,
            keys=self._index.entries(),
        )


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = pipe.report(truth)
    return {"answers": answers, "report": summary, "snapshot": snapshot,
            "bytes": len(snapshot)}
