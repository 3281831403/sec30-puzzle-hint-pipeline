"""Intake for the 谜题提示下发 pipeline.

Contract
--------
``SCHEMA``
    Record fields, in order: (`hint`, `mechanism`, `tier`, `steps`, `ambig`, `tokens`).
``FACETS``
    The queryable families: (`mechanism`, `tier`, `stepb`, `ambb`, `yldb`).
``normalize_record(raw, meter=None) -> dict``
    Copied record with the keys in :data:`SCHEMA`.
``normalize_request(raw, meter=None) -> dict``
    Copied probe with ``rid``, ``facet``, ``key`` and ``want``.
``ingest_batch(rows, meter=None)`` / ``request_batch(requests, meter=None)``
    Split one batch into the records that carry every field and the ones that
    do not, keeping the position of every refusal.

Cost model
----------
A field costs one ``ingest_ops`` unit.
"""

from __future__ import annotations

SCHEMA = ('hint', 'mechanism', 'tier', 'steps', 'ambig', 'tokens')
FACETS = ('mechanism', 'tier', 'stepb', 'ambb', 'yldb')
MAX_HEAD = 6
MAX_ID = 18
ID_FIELD = 'hint'
WORDS = ('mechanism', 'tier')
NUMBERS = ('steps', 'ambig', 'tokens')
LIMITS = {'steps': (0, 40), 'ambig': (0, 100), 'tokens': (1, 400)}



class Rejected(ValueError):
    """Raised when a raw 提示 cannot be read."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def normalize_record(raw, meter=None):
    """Fold one raw record, checking only that its numbers are in range."""
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops", len(SCHEMA))
        raise Rejected("not-a-mapping")
    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        value = raw[name]
        if name in WORDS:
            if not isinstance(value, str):
                raise Rejected("bad:" + name)
            value = value.strip().lower()
        elif name in NUMBERS:
            if isinstance(value, bool) or not isinstance(value, int):
                raise Rejected("bad:" + name)
            low, high = LIMITS[name]
            if not low <= value <= high:
                raise Rejected("bad:" + name)
        out[name] = value
    return out


def normalize_request(raw, meter=None):
    """Copy one raw probe field by field."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    return {
        "rid": raw.get("rid"),
        "facet": raw.get("facet"),
        "key": raw.get("key"),
        "want": raw.get("want"),
    }


def ingest_batch(rows, meter=None):
    """Read a batch of records, keeping the ones that carry every field."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def request_batch(requests, meter=None):
    """Read a batch of probes, keeping the ones that carry every field."""
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_request(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}
