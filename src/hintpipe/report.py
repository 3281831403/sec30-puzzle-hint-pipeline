"""Reporting: fold answers and counters into one summary mapping.

Contract
--------
``FIELDS``
    The eighteen names a summary carries, in order.
``digest(answers, metrics=None) -> str``
    Stable short fingerprint of one answer pass, independent of probe order.
``build(answers, truth=None, metrics=None, snapshot_bytes=0,
rejected=0, reasons=None, refused=0, keys=0) -> dict``
    Build the full summary for ``answers``.
"""

from __future__ import annotations

import hashlib
import json

FIELDS = ('offered', 'kept', 'dropped', 'dropped_by_reason', 'probes', 'answered',
          'refused', 'matched', 'match_share', 'intake_cost', 'index_cost',
          'probe_cost', 'reads', 'warm', 'cold', 'cells', 'digest', 'bytes')

SEEN = FIELDS[0]
KEPT = FIELDS[1]
DISCARDED = FIELDS[2]
REASONS = FIELDS[3]
PROBES = FIELDS[4]
ANSWERED = FIELDS[5]
REFUSED = FIELDS[6]
MATCHED = FIELDS[7]
SHARE = FIELDS[8]
INTAKE = FIELDS[9]
INDEX_COST = FIELDS[10]
PROBE_COST = FIELDS[11]
READS = FIELDS[12]
WARM = FIELDS[13]
COLD = FIELDS[14]
KEYS_FIELD = FIELDS[15]
DIGEST = FIELDS[16]
BYTES = FIELDS[17]


def digest(answers, metrics=None):
    """Fingerprint the answers in canonical order, not in probe order."""
    rows = sorted((str(hit["rid"]), int(hit["total"]),
                   tuple(hit["head"])) for hit in answers)
    payload = json.dumps(rows, ensure_ascii=False, separators=(",", ":"),
                         default=list).encode("utf-8")
    return hashlib.blake2b(payload, digest_size=8).hexdigest()


def build(answers, truth=None, metrics=None, snapshot_bytes=0, rejected=0,
          reasons=None, refused=0, keys=0):
    """Build the operational summary for ``answers``."""
    metrics = metrics or {}
    reasons = dict(reasons or {})
    matched = 0
    if truth is not None:
        for hit in answers:
            wanted = truth.get(hit.get("rid"))
            if wanted is None:
                continue
            if (int(hit["total"]) == int(wanted[0])
                    and list(hit["head"]) == list(wanted[1])):
                matched += 1
    answered = len(answers)
    share = (float(matched) / answered) if (truth is not None and answered) else 0.0
    offer = int(metrics.get("rows_seen", 0))
    summary = {
        SEEN: offer,
        KEPT: int(metrics.get("accepted", 0)),
        DISCARDED: int(rejected),
        REASONS: reasons,
        PROBES: int(metrics.get("requests_seen", 0)),
        ANSWERED: answered,
        REFUSED: int(refused),
        MATCHED: matched,
        SHARE: share,
        INTAKE: int(metrics.get("ingest_ops", 0)),
        INDEX_COST: int(metrics.get("index_ops", 0)),
        PROBE_COST: int(metrics.get("query_ops", 0)),
        READS: int(metrics.get("index_reads", 0)),
        WARM: int(metrics.get("cache_hits", 0)),
        COLD: int(metrics.get("cache_misses", 0)),
        KEYS_FIELD: int(keys),
        DIGEST: digest(answers, metrics),
        BYTES: int(snapshot_bytes),
    }
    # Re-insert in contract order so the mapping reads like :data:`FIELDS`.
    return {name: summary[name] for name in FIELDS}
