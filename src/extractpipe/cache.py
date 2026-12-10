"""Bounded store for assembled answers.

An entry is keyed by the full ``(family, value)`` pair, so the same value
asked about under two families can never collide.  The store holds at most
``capacity`` residents: when a new pair arrives at a full store the least
recently used entry is evicted, which makes repeated request batches cheap
(cache hits never touch the counter table) while a burst of distinct pairs
cannot grow the store without bound.  A capacity of zero keeps nothing at all.

A resident pair answers for the flat lookup unit; a miss is free here
because the counter read that fills the slot (and its fill unit) is charged
on the answer path.  Stored stats are handed back as copies so a caller
cannot drift the store away from the counters.
"""

from __future__ import annotations

import json

from .ingest import bump

DEFAULT_CAPACITY = 28
HEADER = b"EXT1"


class Cache:
    """A small key/value store with a bounded resident count and LRU order."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = int(capacity)
        # (kind, value) -> stat; insertion order doubles as LRU order
        self._items = {}

    def lookup(self, kind, value, meter=None):
        bump(meter, "query_ops")
        key = (kind, value)
        slot = self._items.get(key)
        if slot is None:
            bump(meter, "cache_misses")
            return None
        # Re-insert to mark the entry most recently used.
        self._items.pop(key)
        self._items[key] = slot
        bump(meter, "cache_hits")
        return {"n": slot["n"], "top": list(slot["top"])}

    def store(self, kind, value, stat, meter=None):
        key = (kind, value)
        snapshot = {"n": int(stat["n"]), "top": list(stat["top"])}
        if key in self._items:
            self._items.pop(key)
        else:
            while len(self._items) >= self._capacity:
                if not self._items:
                    return
                oldest = next(iter(self._items))
                self._items.pop(oldest)
        self._items[key] = snapshot

    def peek(self, kind, value):
        slot = self._items.get((kind, value))
        return None if slot is None else {"n": slot["n"], "top": list(slot["top"])}

    def clear(self):
        self._items.clear()

    def entries(self):
        """Resident ``(kind, value, stat)`` triples, sorted for stable dumps."""
        return [
            (kind, value, {"n": slot["n"], "top": list(slot["top"])})
            for (kind, value), slot in sorted(self._items.items())
        ]

    def dump(self, meter=None):
        payload = [
            [kind, value, slot["n"], slot["top"]]
            for (kind, value), slot in sorted(self._items.items())
        ]
        return HEADER + json.dumps(
            payload, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")
