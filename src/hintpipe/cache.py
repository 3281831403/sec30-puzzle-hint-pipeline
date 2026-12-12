"""Bounded store in front of the counters.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Bounded, least-recently-used store of per-key counters bound to one index.
    A capacity of ``0`` disables the store; a capacity of ``1`` remembers only
    the most recent key.  The default keeps at most 36 live keys.
``lookup(kind, value, meter=None) -> {"n": int, "top": [str, ...]} | None``
    The stored counters, or ``None`` when the entry is absent.
``store(kind, value, stat, meter=None) -> None``
    Stores ``stat``, evicting the least recently used entry when full.
``peek(kind, value) -> dict | None``
    Reads without touching recency or metrics.
``clear() -> None``
``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries, in canonical order.
``dump() -> bytes``
    Order-independent encoding of :meth:`entries`.
"""

from __future__ import annotations

import zlib
from collections import OrderedDict

from .ingest import bump

DEFAULT_CAPACITY = 36
HEADER = b"HNC1"


class Cache:
    """Bounded store of per-key counters."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        if isinstance(capacity, bool) or not isinstance(capacity, int):
            raise ValueError("capacity must be an integer")
        if capacity < 0:
            raise ValueError("capacity must not be negative")
        self._capacity = capacity
        self._items = OrderedDict()

    @property
    def capacity(self):
        return self._capacity

    def __len__(self):
        return len(self._items)

    def lookup(self, kind, value, meter=None):
        bump(meter, "query_ops")
        if self._capacity == 0:
            bump(meter, "cache_misses")
            return None
        slot = self._items.get((kind, value))
        if slot is None:
            bump(meter, "cache_misses")
            return None
        self._items.move_to_end((kind, value))
        bump(meter, "cache_hits")
        return {"n": slot["n"], "top": list(slot["top"])}

    def store(self, kind, value, stat, meter=None):
        if self._capacity == 0:
            return
        key = (kind, value)
        self._items[key] = {"kind": kind, "n": int(stat["n"]),
                            "top": list(stat["top"])}
        self._items.move_to_end(key)
        while len(self._items) > self._capacity:
            self._items.popitem(last=False)

    def peek(self, kind, value):
        slot = self._items.get((kind, value))
        if slot is None:
            return None
        return {"n": slot["n"], "top": list(slot["top"])}

    def clear(self):
        self._items.clear()

    def entries(self):
        return [(kind, value, slot["n"], list(slot["top"]))
                for (kind, value), slot in self._items.items()]

    def dump(self, meter=None):
        payload = [[kind, value, n, top]
                   for kind, value, n, top in sorted(self.entries())]
        body = _encode(payload)
        return HEADER + zlib.compress(body, 9)


def _varint(value):
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _encode(payload):
    out = bytearray()
    out += _varint(len(payload))
    for kind, value, n, top in payload:
        for text in (kind, value):
            raw = text.encode("utf-8")
            out += _varint(len(raw))
            out += raw
        out += _varint(n)
        out += _varint(len(top))
        for rid in top:
            raw = rid.encode("utf-8")
            out += _varint(len(raw))
            out += raw
    return bytes(out)
