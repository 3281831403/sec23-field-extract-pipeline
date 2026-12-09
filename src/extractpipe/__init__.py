"""字段抽取 pipeline package.

Stages talk to each other through plain mappings.  The shapes below are part of
the public contract and must stay stable:

    Record = "{"fid": str, "ts": int, "source": str, "field": str, "outcome": str, "engine": str, "matches": int}"
    Query  = {"qid": str, "field": str, "value": str, "k": int}
    Hit    = {"qid": str, "count": int, "top": [str, ...], "share": ...}
    State  = see :mod:`extractpipe.pipeline`

Work is accounted in abstract units in a plain mapping: ``ingest_ops``,
``index_ops``, ``query_ops``, ``index_reads``, ``cache_hits``, ``cache_misses``
plus the batch counters.  Every stage charges the meter it was handed and never
module level state, so the same batch always reports the same numbers.
"""

from . import cache, index, ingest, pipeline, query, report
from .pipeline import Pipeline, run

__all__ = [
    "Pipeline", "run", "cache", "index", "ingest", "pipeline", "query", "report",
]

__version__ = "1"
