"""Per-key counters for every request family.

Each accepted record contributes to one cell per family, so a cell holds the
exact set of rows a request over that ``(family, value)`` pair must rank.  The
derived window family is computed from the timestamp
(``"w" + ts // 900 % 6``); the other three keys are the canonical record
fields themselves.  Cell rank lists are kept in record id order and capped at
:data:`TOP`, since no request ever asks for more than ``MAX_K = 5`` rows.

Only the cells are retained: the raw records are never copied, which keeps
peak memory flat while a busy hour is replayed.  Serialisation is a compact,
fully sorted JSON document with no wall-clock fields, so the same corpus
dumps to the same bytes in every run regardless of arrival order.

Four units are charged per accepted record, one per filed family.
"""

from __future__ import annotations

import bisect
import json

from .ingest import bump, FAMILIES

TOP = 5
EXTRA = "share"
HEADER = b"EXT1"
WRITE_OPS = len(FAMILIES)


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    if kind == "window":
        return "w" + str(int(record["ts"]) // 900 % 6)
    return record[kind]


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        # (kind, value) -> [count, [fid, ...]]
        self._cells = {}
        self.total = 0

    def add(self, record, meter=None):
        self.total += 1
        bump(meter, "index_ops", WRITE_OPS)
        for kind in FAMILIES:
            key = (kind, key_of(kind, record))
            cell = self._cells.get(key)
            if cell is None:
                cell = [0, []]
                self._cells[key] = cell
            cell[0] += 1
            rank = record["fid"]
            # Keep the five smallest ids in sorted order so the stored state
            # never depends on the order rows arrived in.
            if rank not in cell[1]:
                bisect.insort(cell[1], rank)
                if len(cell[1]) > TOP:
                    cell[1].pop()

    def examine(self, kind, value, meter=None):
        """Return the live counter for one key, charging a counter read."""
        if meter is not None:
            bump(meter, "index_reads")
        cell = self._cells.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": cell[0], "top": list(cell[1])}

    def entries(self):
        return len(self._cells)

    def keys(self):
        return list(self._cells)

    def dump(self, meter=None):
        """Serialise the counters deterministically, sorted by key."""
        payload = {
            "total": self.total,
            "cells": [
                [kind, value, cell[0], cell[1]]
                for (kind, value), cell in sorted(self._cells.items())
            ],
        }
        return HEADER + json.dumps(
            payload, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        payload = json.loads(data[len(HEADER):].decode("utf-8"))
        instance = cls()
        for kind, value, n, top in payload.get("cells", []):
            instance._cells[(kind, value)] = [int(n), list(top)]
        instance.total = int(payload.get("total", 0))
        return instance
