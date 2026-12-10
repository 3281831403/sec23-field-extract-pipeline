"""Run summary.

The summary is the only thing most operators look at, so it stays small
and flat: the batch counters, the work meters, the table sizes, the
answer digest and the snapshot size.  Every field is derived from the
meters of the run itself, so the same batch always renders the same
summary — there is no wall clock reading in it.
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

EXTRA = "share"


def build(hits, truth=None, metrics=None, snapshot_bytes=0):
    """Collect the counters for a run."""
    metrics = metrics or {}
    correct = 0
    seen = 0
    if truth:
        for hit in hits:
            wanted = truth.get(hit["qid"])
            if wanted is None:
                continue
            seen += 1
            if (
                int(hit["count"]) == int(wanted[0])
                and list(hit["top"]) == list(wanted[1])
                and hit[EXTRA] == wanted[2]
            ):
                correct += 1
    accuracy = float(correct) / seen if seen else 0.0
    digest = hashlib.sha256(
        "".join(hit["qid"] for hit in hits).encode("utf-8")
    ).hexdigest()
    summary = {name: int(metrics.get(name, 0)) for name in COUNTERS if name != "correct"}
    summary["queries_answered"] = int(metrics.get("queries_answered", len(hits)))
    summary["correct"] = correct
    summary["accuracy"] = round(accuracy, 6)
    summary["digest"] = digest
    summary["bytes"] = int(snapshot_bytes)
    return summary
