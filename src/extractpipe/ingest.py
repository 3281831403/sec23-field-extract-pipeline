"""Intake: split raw rows and raw requests into fields, refusing the junk.

Intake is strict: a row is kept only when all seven names are present and
every value sits inside its documented envelope, and a request is kept only
when its four names are present and well formed.  Anything else is refused
whole — a refused row or request leaves no state behind and never reaches
the counters.  Text values are canonicalised (stripped, lowercased where
the family is case-insensitive) so the same logical value always lands on
the same counter key.

One unit is charged for the mapping check and one per schema field
examined, including the field a row fails on.
"""

from __future__ import annotations

import re

SCHEMA = ("fid", "ts", "source", "field", "outcome", "engine", "matches")
FAMILIES = ("source", "field", "outcome", "window")

FIELD_VOCAB = ("title", "price", "author", "date", "stock", "brand", "sku", "rating", "review", "tags")
OUTCOME_VOCAB = ("ok", "empty", "conflict", "missing")
ENGINE_VOCAB = ("css", "xpath", "regex")

MAX_K = 5
NUM_MIN = 0
NUM_MAX = 20
MAX_TS = 4102444800

_TOKEN = re.compile(r"[A-Za-z0-9_-]{1,32}")


class Rejected(ValueError):
    """Raised when a raw row or a raw request cannot be split."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _token(value):
    """Return the stripped text, refusing anything outside the token envelope."""
    if not isinstance(value, str):
        raise Rejected("not-text")
    text = value.strip()
    if _TOKEN.fullmatch(text) is None:
        raise Rejected("bad-token:" + text[:16])
    return text


def _vocab(value, vocab, name):
    text = _token(value).lower()
    if text not in vocab:
        raise Rejected("bad-" + name + ":" + text)
    return text


def _integer(value, low, high, name):
    if isinstance(value, bool) or not isinstance(value, int):
        raise Rejected("bad-" + name)
    if not low <= value <= high:
        raise Rejected("bad-" + name)
    return value


def normalize_record(raw, meter=None):
    """Split one raw row into its documented names, canonicalised."""
    bump(meter, "ingest_ops")
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        value = raw[name]
        if name == "fid":
            out[name] = _token(value)
        elif name == "ts":
            out[name] = _integer(value, 1, MAX_TS, "ts")
        elif name == "source":
            out[name] = _token(value).lower()
        elif name == "field":
            out[name] = _vocab(value, FIELD_VOCAB, "field")
        elif name == "outcome":
            out[name] = _vocab(value, OUTCOME_VOCAB, "outcome")
        elif name == "engine":
            out[name] = _vocab(value, ENGINE_VOCAB, "engine")
        else:
            out[name] = _integer(value, NUM_MIN, NUM_MAX, "matches")
    return out


def normalize_query(raw, meter=None):
    """Check that a raw request carries four well-formed names."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    for name in ("qid", "field", "value", "k"):
        if name not in raw:
            raise Rejected("missing:" + name)
    qid = raw["qid"]
    if not isinstance(qid, str) or not qid.strip():
        raise Rejected("bad-qid")
    field = raw["field"]
    if not isinstance(field, str):
        raise Rejected("bad-field")
    field = field.strip().lower()
    if field not in FAMILIES:
        raise Rejected("bad-field:" + field)
    value = _token(raw["value"]).lower()
    k = _integer(raw["k"], 1, MAX_K, "k")
    return {"qid": qid.strip(), "field": field, "value": value, "k": k}


def ingest_batch(rows, meter=None):
    """Keep every row that splits, in arrival order."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def query_batch(requests, meter=None):
    """Keep every request that carries four well-formed names."""
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_query(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}
