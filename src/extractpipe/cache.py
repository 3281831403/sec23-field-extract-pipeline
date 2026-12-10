"""Bounded store for assembled counter readings.

The key of an entry is the full ``(family, value)`` pair: two families
that happen to share a value never share an entry, so a reading taken
from one cross-section can never be served for another.  The store is
bounded; when it is full the least recently used resident is dropped, so
a burst of distinct requests cannot grow it without bound and the hot
set stays resident.

Values are handed back exactly as they were stored, and every stored
reading always agrees with the counters it was taken from — a fresh
batch of rows invalidates the whole store (see :meth:`Pipeline.ingest`).
"""

from __future__ import annotations

import json
from collections import OrderedDict

from .ingest import bump

DEFAULT_CAPACITY = 28
HEADER = b"EXT1"


class Cache:
    """A small key/value store with a bounded resident count."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(0, int(capacity))
        self._items = OrderedDict()

    def lookup(self, kind, value, meter=None):
        key = (kind, value)
        slot = self._items.get(key)
        if slot is None:
            bump(meter, "cache_misses")
            return None
        self._items.move_to_end(key)
        bump(meter, "cache_hits")
        return slot["stat"]

    def store(self, kind, value, stat, meter=None):
        if self._capacity <= 0:
            return
        key = (kind, value)
        if key in self._items:
            self._items[key] = {"kind": kind, "stat": stat}
            self._items.move_to_end(key)
            return
        while len(self._items) >= self._capacity:
            self._items.popitem(last=False)
        self._items[key] = {"kind": kind, "stat": stat}

    def peek(self, kind, value):
        slot = self._items.get((kind, value))
        return None if slot is None else slot["stat"]

    def clear(self):
        self._items.clear()

    def entries(self):
        return [
            (slot["kind"], value, slot["stat"])
            for (kind, value), slot in self._items.items()
        ]

    def payload(self):
        """The stored entries as plain data, sorted by family and value."""
        return [
            [slot["kind"], value, slot["stat"]["n"], list(slot["stat"]["top"])]
            for (kind, value), slot in sorted(self._items.items())
        ]

    def dump(self, meter=None):
        return HEADER + json.dumps(
            self.payload(), separators=(",", ":")
        ).encode("utf-8")
