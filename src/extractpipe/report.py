"""Run summary.

The summary is the only thing most operators look at, so it stays small and
flat: every name in :data:`FIELDS` is always present, drawn from the run
counters with ``correct``/``accuracy`` filled in against the supplied truth.
When no truth is supplied the two quality fields report zero rather than a
guess.  Nothing here reads a clock, so the same run always produces the same
summary.
"""

from __future__ import annotations

import hashlib

FIELDS = (
    "rows_seen", "accepted", "rejected",
    "queries_seen", "queries_answered", "queries_rejected",
    "correct", "accuracy",
    "ingest_ops", "index_ops", "query_ops", "index_reads",
    "cache_hits", "cache_misses",
    "entries", "cache_entries",
    "digest",
)

COUNTERS = (
    "rows_seen", "accepted", "rejected",
    "queries_seen", "queries_answered", "queries_rejected",
    "correct",
    "ingest_ops", "index_ops", "query_ops", "index_reads",
    "cache_hits", "cache_misses",
    "entries", "cache_entries",
)


def _quality(hits, truth):
    """Count exact matches against ``qid -> (count, top, share)`` truth."""
    if not truth:
        return 0, 0.0
    correct = 0
    seen = 0
    for hit in hits:
        wanted = truth.get(hit["qid"])
        if wanted is None:
            continue
        seen += 1
        if (
            int(hit["count"]) == int(wanted[0])
            and list(hit["top"]) == list(wanted[1])
            and hit["share"] == wanted[2]
        ):
            correct += 1
    return correct, (correct / seen if seen else 0.0)


def build(hits, truth=None, metrics=None):
    """Collect the counters and quality fields for one run."""
    metrics = metrics or {}
    correct, accuracy = _quality(hits, truth)
    digest = hashlib.sha256(
        "".join(hit["qid"] for hit in hits).encode("utf-8")
    ).hexdigest()
    summary = {field: int(metrics.get(field, 0)) for field in COUNTERS}
    summary["correct"] = correct
    summary["accuracy"] = round(accuracy, 6)
    summary["digest"] = digest
    return summary
