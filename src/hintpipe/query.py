"""Probe answering: turn probes into counted answers.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    One answer for one probe.
``answer_all(index, cache, requests, meter=None) -> [answer, ...]``
    One answer per probe, in input order.

Cost model
----------
Every probe costs one ``query_ops`` unit; a key not in the store costs one
more, because it is read once from the counters and kept for the next probe.
"""

from __future__ import annotations

from . import ingest
from .ingest import bump


def answer(index, cache, request, meter=None):
    """Answer one probe from the store, reading the counters on a miss."""
    field = request["facet"]
    value = request["key"]
    want = request["want"]
    stat = None
    if cache is not None:
        stat = cache.lookup(field, value, meter)
        if stat is None:
            bump(meter, "query_ops")
            stat = index.examine(field, value, meter)
            cache.store(field, value, stat, meter)
    else:
        bump(meter, "query_ops")
        stat = index.examine(field, value, meter)
    heads = list(stat["top"])
    return {"rid": request["rid"], "total": int(stat["n"]), "head": heads[:want]}


def answer_all(index, cache, requests, meter=None):
    """Answer every probe in input order."""
    return [answer(index, cache, request, meter) for request in requests]


def answer_batch(index, cache, requests, meter=None):
    """Validate, refuse and answer one batch of raw probes.

    Returns ``{"answers": [...], "refused": int}`` with one answer per
    accepted probe, in input order.
    """
    batch = ingest.request_batch(requests, meter)
    answers = [answer(index, cache, request, meter)
               for request in batch["accepted"]]
    return {"answers": answers, "refused": len(batch["rejected"])}
