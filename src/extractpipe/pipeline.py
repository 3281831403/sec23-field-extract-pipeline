"""End to end wiring of intake, counters, store, answers and summary.

The intake is fed one row at a time so a very large batch never has to be
materialised twice, which keeps peak memory flat when a busy hour is
replayed.  Folding a batch in invalidates the answer store, so a reading
is never served past the arrival of new rows; folding the same rows in
two batches lands on exactly the same state as folding them in at once.

``Pipeline()`` builds an empty model; ``ingest`` folds a batch in;
``query`` answers one batch; ``snapshot`` returns the stored state as
bytes; ``metrics`` returns the counters; ``report`` summarises the last
answers.  ``run`` does all of it in one call.
"""

from __future__ import annotations

import json

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

HEADER = b"EXT1"


class Pipeline:
    """Model state for one corpus."""

    def __init__(self):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index)
        self._meter = {}
        self._answers = []

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        accepted = 0
        rejected = 0
        for raw in rows:
            try:
                record = ingest.normalize_record(raw, self._meter)
            except ingest.Rejected:
                rejected += 1
                continue
            self._index.add(record, self._meter)
            accepted += 1
        if accepted:
            self._cache.clear()
        ingest.bump(self._meter, "rows_seen", accepted + rejected)
        ingest.bump(self._meter, "accepted", accepted)
        ingest.bump(self._meter, "rejected", rejected)
        return {"accepted": accepted, "rejected": rejected}

    def query(self, requests):
        requests = list(requests)
        self._answers = query_module.answer_all(self._index, self._cache, requests, self._meter)
        ingest.bump(self._meter, "queries_seen", len(requests))
        ingest.bump(self._meter, "queries_answered", len(self._answers))
        return self._answers

    def metrics(self):
        out = dict(self._meter)
        out["entries"] = self._index.entries()
        out["cache_entries"] = len(self._cache.entries())
        return out

    def snapshot(self):
        payload = {
            "index": self._index.payload(),
            "cache": self._cache.payload(),
        }
        return HEADER + json.dumps(
            payload, separators=(",", ":"), sort_keys=True
        ).encode("utf-8")

    def report(self, truth=None, snapshot_bytes=None):
        if snapshot_bytes is None:
            snapshot_bytes = len(self.snapshot())
        return report_module.build(self._answers, truth, self.metrics(), snapshot_bytes)


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one corpus."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    return {
        "answers": answers,
        "report": pipe.report(truth, len(snapshot)),
        "snapshot": snapshot,
        "bytes": len(snapshot),
    }
