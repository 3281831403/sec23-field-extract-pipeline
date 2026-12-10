"""Answering requests through the bounded store and the counter table.

Each request is canonicalised first, so casing and padding on the incoming
value never change the answer.  A canonical request is served from the cache
when its ``(family, value)`` pair is resident; otherwise one counter read
fills the slot and the answer is assembled from that stat.  A repeat request
therefore costs only the flat lookup unit, while a first-time request adds
the counter read plus one slot-fill unit.  A request that fails
canonicalisation is refused individually: it answers nothing and never
disturbs the answers around it.

The answer carries the match count, the first ``k`` ranked ids, and the
share of the whole corpus the matching rows represent (rounded to six
digits).  Every produced hit has exactly ``qid``, ``count``, ``top`` and
``share``.
"""

from __future__ import annotations

from .ingest import bump, normalize_query, Rejected


def answer(index, cache, request, meter=None):
    """Answer one raw request, or refuse it with ``None``."""
    try:
        query = normalize_query(request, meter)
    except Rejected:
        bump(meter, "queries_rejected")
        return None

    kind = query["field"]
    value = query["value"]
    size = query["k"]

    stat = cache.lookup(kind, value, meter)
    if stat is None:
        bump(meter, "query_ops")
        stat = index.examine(kind, value, meter)
        cache.store(kind, value, stat, meter)

    total = index.total
    share = round(stat["n"] / total, 6) if total else 0.0
    return {
        "qid": query["qid"],
        "count": int(stat["n"]),
        "top": list(stat["top"])[:size],
        "share": share,
    }


def answer_all(index, cache, requests, meter=None):
    """Answer every well formed request in input order, refusing the rest."""
    hits = []
    for request in requests:
        hit = answer(index, cache, request, meter)
        if hit is not None:
            hits.append(hit)
    return hits
