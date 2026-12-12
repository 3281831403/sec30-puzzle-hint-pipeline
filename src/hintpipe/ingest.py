"""Intake for the 谜题提示下发 pipeline.

Contract
--------
``SCHEMA``
    Record fields, in order: (`hint`, `mechanism`, `tier`, `steps`, `ambig`, `tokens`).
``FACETS``
    The queryable families: (`mechanism`, `tier`, `stepb`, `ambb`, `yldb`).
``normalize_record(raw, meter=None) -> dict``
    Strict copy of one record, with words folded to lower case and numbers
    checked against their ranges.
``normalize_request(raw, meter=None) -> dict``
    Strict copy of one probe with ``rid``, ``facet``, ``key`` and ``want``.
``ingest_batch(rows, meter=None)`` / ``request_batch(requests, meter=None)``
    Split one batch into the records that carry every valid field and the
    ones that do not, keeping the position and reason of every refusal.

Cost model
----------
A field examined costs one ``ingest_ops`` unit.
"""

from __future__ import annotations

import re

SCHEMA = ('hint', 'mechanism', 'tier', 'steps', 'ambig', 'tokens')
FACETS = ('mechanism', 'tier', 'stepb', 'ambb', 'yldb')
MAX_HEAD = 6
MAX_ID = 18
ID_FIELD = 'hint'
WORDS = ('mechanism', 'tier')
NUMBERS = ('steps', 'ambig', 'tokens')
LIMITS = {'steps': (0, 40), 'ambig': (0, 100), 'tokens': (1, 400)}

#: Accepted values for the word families.  Anything else is a misspelling.
WORD_VALUES = {
    'mechanism': ('logic', 'search', 'pattern', 'timing', 'spatial'),
    'tier': ('nudge', 'detail', 'reveal'),
}

#: Accepted keys per facet.  ``None`` means "any value of that word family".
FACET_VALUES = {
    'mechanism': WORD_VALUES['mechanism'],
    'tier': WORD_VALUES['tier'],
    'stepb': ('s0', 's1', 's2', 's3'),
    'ambb': ('m0', 'm1', 'm2', 'm3'),
    'yldb': ('y0', 'y1', 'y2', 'y3'),
}

MAX_WANT = 6

_WORD_RE = re.compile(r'^[a-z]+$')
_ID_RE = re.compile(r'^[A-Za-z0-9_.:-]+$')


class Rejected(ValueError):
    """Raised when a raw 提示 or probe cannot be read."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _identifier(value):
    """True when ``value`` is a usable record identifier."""
    return (isinstance(value, str)
            and 0 < len(value) <= MAX_ID
            and _ID_RE.match(value) is not None)


def _word(value):
    """Fold one word family value, or raise."""
    if not isinstance(value, str):
        raise Rejected("bad")
    folded = value.strip().lower()
    if not _WORD_RE.match(folded):
        raise Rejected("bad")
    return folded


def _number(name, value):
    if isinstance(value, bool) or not isinstance(value, int):
        raise Rejected("shape:" + name)
    low, high = LIMITS[name]
    if not low <= value <= high:
        raise Rejected("range:" + name)
    return value


def normalize_record(raw, meter=None):
    """Fold one raw record, refusing anything that is not a valid hint."""
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops", len(SCHEMA))
        raise Rejected("shape")
    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        value = raw[name]
        if name == ID_FIELD:
            if not _identifier(value):
                raise Rejected("id")
            out[name] = value
        elif name in WORDS:
            try:
                folded = _word(value)
            except Rejected:
                raise Rejected("bad:" + name)
            if folded not in WORD_VALUES[name]:
                raise Rejected("bad:" + name)
            out[name] = folded
        elif name in NUMBERS:
            out[name] = _number(name, value)
        else:  # pragma: no cover - SCHEMA is closed
            out[name] = value
    return out


def normalize_request(raw, meter=None):
    """Fold one raw probe, refusing anything that is not a usable probe."""
    if not isinstance(raw, dict):
        raise Rejected("shape")
    for name in ('rid', 'facet', 'key', 'want'):
        if name not in raw:
            raise Rejected("missing:" + name)
    rid = raw['rid']
    if not _identifier(rid):
        raise Rejected("id")
    facet = raw['facet']
    if not isinstance(facet, str):
        raise Rejected("bad:facet")
    facet = facet.strip().lower()
    if facet not in FACETS:
        raise Rejected("bad:facet")
    key = raw['key']
    if not isinstance(key, str):
        raise Rejected("shape:key")
    key = key.strip().lower()
    if key not in FACET_VALUES[facet]:
        raise Rejected("bad:key")
    want = raw['want']
    if isinstance(want, bool) or not isinstance(want, int):
        raise Rejected("shape:want")
    if not 1 <= want <= MAX_WANT:
        raise Rejected("range:want")
    return {"rid": rid, "facet": facet, "key": key, "want": want}


def _reasons(rejected):
    out = {}
    for item in rejected:
        reason = item["reason"]
        out[reason] = out.get(reason, 0) + 1
    return out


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
    """Read a batch of probes, keeping the valid ones and refusing repeats."""
    accepted = []
    rejected = []
    seen = set()
    for position, raw in enumerate(requests):
        try:
            probe = normalize_request(raw, meter)
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
            continue
        if probe["rid"] in seen:
            rejected.append({"index": position, "reason": "duplicate:rid"})
            continue
        seen.add(probe["rid"])
        accepted.append(probe)
    return {"accepted": accepted, "rejected": rejected}
