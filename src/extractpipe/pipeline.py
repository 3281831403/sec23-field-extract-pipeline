"""End to end wiring of intake, counters, store, answers and summary.

The intake is fed one row at a time so a very large batch never has to be
materialised twice, which keeps peak memory flat when a busy hour is
replayed.

``Pipeline()`` builds an empty model; ``ingest`` folds a batch in and reports
the real accepted/refused split; ``query`` answers one batch and skips the
requests the strict reader refuses; ``snapshot`` returns the stored state as
compact, order-independent bytes; ``metrics`` returns the counters;
``report`` summarises the last answers.  ``run`` does all of it in one call.
"""

from __future__ import annotations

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
        rows = list(rows)
        accepted = 0
        rejected = 0
        ingest.bump(self._meter, "rows_seen", len(rows))
        for raw in rows:
            try:
                record = ingest.normalize_record(raw, self._meter)
            except ingest.Rejected:
                rejected += 1
                ingest.bump(self._meter, "rejected")
                continue
            self._index.add(record, self._meter)
            accepted += 1
            ingest.bump(self._meter, "accepted")
        return {"accepted": accepted, "rejected": rejected}

    def query(self, requests):
        rows = list(requests)
        ingest.bump(self._meter, "queries_seen", len(rows))
        self._answers = query_module.answer_all(
            self._index, self._cache, rows, self._meter
        )
        ingest.bump(self._meter, "queries_answered", len(self._answers))
        return self._answers

    def metrics(self):
        metrics = dict(self._meter)
        metrics["entries"] = self._index.entries()
        metrics["cache_entries"] = len(self._cache.entries())
        return metrics

    def snapshot(self):
        """Compact bytes covering counters, residents and the corpus size."""
        payload = {
            "total": self._index.total,
            "cells": self._index.dump()[len(HEADER):].decode("utf-8"),
            "cache": self._cache.dump()[len(HEADER):].decode("utf-8"),
        }
        body = ",".join(
            (
                '"total":' + str(payload["total"]),
                '"cells":' + payload["cells"],
                '"cache":' + payload["cache"],
            )
        )
        return HEADER + b"{" + body.encode("utf-8") + b"}"

    def report(self, truth=None):
        summary = report_module.build(self._answers, truth, self.metrics())
        summary["bytes"] = len(self.snapshot())
        return summary


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one corpus."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    return {
        "answers": answers,
        "report": pipe.report(truth),
        "snapshot": snapshot,
        "bytes": len(snapshot),
    }
