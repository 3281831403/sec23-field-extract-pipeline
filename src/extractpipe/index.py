"""Per-key counters for every family a request can ask about.

All four families are filed — ``source``, ``field``, ``outcome`` and the
derived ``window`` — so every request is answered from the counters and
the three cross-sections can never disagree: they are read from the same
cells.  Each cell keeps the full match count plus the five smallest ids
in rank order, which is all an answer ever needs (``k`` is at most 5) and
keeps the stored state flat no matter how many rows were folded in.

A row whose id was already filed is folded in only once, so replaying a
batch never double-counts.  Cells are written out sorted by family and
value, and the id lists are kept sorted on insert, so the serialised
state does not depend on the order rows arrived in.

One unit is charged per record and filed family.
"""

from __future__ import annotations

import bisect
import json

from .ingest import bump

KINDS = ("source", "field", "outcome", "window")
TOP = 5
EXTRA = "share"
HEADER = b"EXT1"
WINDOW_STEP = 900
WINDOW_MOD = 6


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    if kind == "window":
        return "w" + str(record["ts"] // WINDOW_STEP % WINDOW_MOD)
    return record[kind]


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._cells = {}
        self._seen = set()
        self.total = 0

    def add(self, record, meter=None):
        bump(meter, "index_ops", len(KINDS))
        fid = record["fid"]
        if fid in self._seen:
            return
        self._seen.add(fid)
        self.total += 1
        for kind in KINDS:
            value = key_of(kind, record)
            cell = self._cells.get((kind, value))
            if cell is None:
                cell = [0, []]
                self._cells[(kind, value)] = cell
            cell[0] += 1
            top = cell[1]
            if len(top) < TOP or fid < top[-1]:
                bisect.insort(top, fid)
                del top[TOP:]

    def examine(self, kind, value, meter=None):
        bump(meter, "index_reads")
        cell = self._cells.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": cell[0], "top": list(cell[1])}

    def entries(self):
        return len(self._cells)

    def keys(self):
        return list(self._cells)

    def payload(self):
        """The stored state as plain data, fully sorted."""
        return {
            "total": self.total,
            "cells": [
                [kind, value, cell[0], list(cell[1])]
                for (kind, value), cell in sorted(self._cells.items())
            ],
        }

    def dump(self, meter=None):
        return HEADER + json.dumps(
            self.payload(), separators=(",", ":"), sort_keys=True
        ).encode("utf-8")

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        payload = json.loads(data[len(HEADER):].decode("utf-8"))
        instance = cls()
        instance.total = int(payload.get("total", 0))
        for kind, value, n, top in payload.get("cells", []):
            instance._cells[(kind, value)] = [int(n), list(top)]
        return instance
