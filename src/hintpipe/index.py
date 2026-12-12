"""A few counters per family and value.

Contract
--------
``KINDS``
    The families this index counts.
``key_of(kind, record) -> str``
    The value one canonical record contributes to one family.
``TOP``
    Number of leading identifiers a key keeps.
``Index.add(record, meter=None) -> None``
    Keeps the record and folds it into the counters.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    Hit count and leading identifiers for that key.
``Index.entries() -> int`` / ``Index.keys() -> list``
    Number of stored keys and the key list, in canonical order.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Order-independent encoding of the whole stored state.

Cost model
----------
One key answered from the counters costs one ``index_reads`` unit; the
counters themselves are built once per record.
"""

from __future__ import annotations

import zlib

from .ingest import ID_FIELD, bump

KINDS = ('mechanism', 'tier', 'stepb', 'ambb', 'yldb')
TOP = 6
HEADER = b"HNP2"

BANDS = {
    'stepb': ('steps', (6, 16, 28), ('s0', 's1', 's2', 's3')),
    'ambb': ('ambig', (20, 45, 75), ('m0', 'm1', 'm2', 'm3')),
}
CMP_EDGES = (8, 30, 80)
CMP_CODES = ('y0', 'y1', 'y2', 'y3')
CMP_KIND = 'yldb'

#: Fixed family order used by the encoding.
KIND_ORDER = tuple(sorted(KINDS))


def _band(value, edges, codes):
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    rule = BANDS.get(kind)
    if rule is not None:
        source, edges, codes = rule
        return _band(int(record[source]), edges, codes)
    if kind == CMP_KIND:
        return _band(int((record['tokens'] * (record['ambig'] + 10)) // 100),
                     CMP_EDGES, CMP_CODES)
    return record[kind]


def _offer(top, rid):
    """Keep the leading identifiers, ascending, at most :data:`TOP`."""
    if rid in top:
        return
    top.append(rid)
    top.sort()
    if len(top) > TOP:
        del top[TOP:]


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._stats = {}

    def add(self, record, meter=None):
        bump(meter, "index_ops", len(KINDS))
        for kind in KINDS:
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                cell = [0, []]
                self._stats[(kind, value)] = cell
            cell[0] += 1
            _offer(cell[1], record[ID_FIELD])

    def examine(self, kind, value, meter=None):
        bump(meter, "index_reads")
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": cell[0], "top": list(cell[1])}

    def entries(self):
        return len(self._stats)

    def keys(self):
        """All ``(kind, value)`` keys, in canonical order."""
        return sorted(self._stats, key=lambda item: (item[0], item[1]))

    def dump(self, meter=None):
        """Order-independent encoding: each family is emitted by sorted key."""
        out = bytearray(HEADER)
        for kind in KIND_ORDER:
            values = sorted(value for (cell_kind, value) in self._stats
                            if cell_kind == kind)
            out += _varint(len(values))
            for value in values:
                n, top = self._stats[(kind, value)]
                out += _string(value)
                out += _varint(n)
                out += _varint(len(top))
                for rid in top:
                    out += _string(rid)
        # Every family block is a codec stream; the header stays readable and
        # the body is compressed as one unit so that the size is bounded.
        return HEADER + zlib.compress(bytes(out[len(HEADER):]), 9)

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        body = zlib.decompress(data[len(HEADER):])
        instance = cls()
        at = 0
        for kind in KIND_ORDER:
            count, at = _read_varint(body, at)
            for _ in range(count):
                value, at = _read_string(body, at)
                n, at = _read_varint(body, at)
                size, at = _read_varint(body, at)
                top = []
                for _ in range(size):
                    rid, at = _read_string(body, at)
                    top.append(rid)
                instance._stats[(kind, value)] = [n, top]
        return instance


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


def _read_varint(data, at):
    shift = 0
    value = 0
    while True:
        byte = data[at]
        at += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, at
        shift += 7


def _string(text):
    raw = text.encode("utf-8")
    return _varint(len(raw)) + raw


def _read_string(data, at):
    size, at = _read_varint(data, at)
    return data[at:at + size].decode("utf-8"), at + size
