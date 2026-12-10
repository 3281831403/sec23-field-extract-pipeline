"""Answering requests from the counters, through the bounded store.

Every request is first checked against the store; a resident entry is
served as-is, and only a miss touches the counter table and then files
the reading for the next request.  A request that cannot be split is
refused on its own — it costs the batch nothing and never stops the
requests behind it.

One unit is charged per answered request, plus two more on a store miss
for the counter read it performs.
"""

from __future__ import annotations

from . import ingest
from .ingest import bump

EXTRA = "share"


def answer(index, cache, query, total, meter=None):
    """Answer one canonical request."""
    bump(meter, "query_ops")
    stat = cache.lookup(query["field"], query["value"], meter)
    if stat is None:
        stat = index.examine(query["field"], query["value"], meter)
        bump(meter, "query_ops", 2)
        cache.store(query["field"], query["value"], stat, meter)
    return {
        "qid": query["qid"],
        "count": int(stat["n"]),
        "top": list(stat["top"])[: query["k"]],
        EXTRA: round(stat["n"] / total, 6) if total else 0.0,
    }


def answer_all(index, cache, requests, meter=None):
    """Answer every well-formed request in input order."""
    answers = []
    total = index.total
    for raw in requests:
        try:
            query = ingest.normalize_query(raw)
        except ingest.Rejected:
            bump(meter, "queries_rejected")
            continue
        answers.append(answer(index, cache, query, total, meter))
    return answers
