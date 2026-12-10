"""Intake: split raw rows and raw requests into canonical fields.

The reader is strict on purpose.  A row is accepted only when it is a mapping
carrying the seven documented names with values inside the documented edges:
identifiers are short tokens made of letters, digits and underscores, the
timestamp and the match count are real ``int`` values (booleans are refused)
inside their ranges, and the categorical values belong to their vocabularies.
Text is stripped and folded to lower case on the way in, so the same page
presented twice always lands as the same record.  A request is held to the
same standard: known family, value from that family's pool, ``k`` in
``1..MAX_K``.  Anything else raises :class:`Rejected` and leaves no state.

One unit is charged for the mapping check and one per schema field examined,
so an accepted row always costs eight units and a refused row stops paying at
the first field that fails.
"""

from __future__ import annotations

SCHEMA = ("fid", "ts", "source", "field", "outcome", "engine", "matches")
FAMILIES = ("source", "field", "outcome", "window")

SOURCE_VOCAB = (
    "src01", "src02", "src03", "src04", "src05", "src06", "src07", "src08",
    "src09", "src10", "src11", "src12", "src13", "src14", "src15", "src16",
)
FIELD_VOCAB = (
    "title", "price", "author", "date", "stock",
    "brand", "sku", "rating", "review", "tags",
)
OUTCOME_VOCAB = ("ok", "empty", "conflict", "missing")
ENGINE_VOCAB = ("css", "xpath", "regex")
WINDOW_VOCAB = ("w0", "w1", "w2", "w3", "w4", "w5")

ENUMS = {
    "field": FIELD_VOCAB,
    "outcome": OUTCOME_VOCAB,
    "engine": ENGINE_VOCAB,
}
POOLS = {
    "source": SOURCE_VOCAB,
    "field": FIELD_VOCAB,
    "outcome": OUTCOME_VOCAB,
    "window": WINDOW_VOCAB,
}

MAX_K = 5
MAX_TS = 4102444800
NUM_MIN = 0
NUM_MAX = 20
MAX_TOKEN = 32

_ALLOWED_CHARS = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_"
)


class Rejected(ValueError):
    """Raised when a raw row or a raw request cannot be split."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _is_int(value):
    """``bool`` is an ``int`` in Python, but a flag is not a number here."""
    return isinstance(value, int) and not isinstance(value, bool)


def _text(raw, meter, label):
    """Read one stripped string field, refusing non-strings."""
    bump(meter, "ingest_ops")
    if not isinstance(raw, str):
        raise Rejected(label + ":not-text")
    return raw.strip()


def _identifier(raw, meter, label):
    text = _text(raw, meter, label)
    if (not text or len(text) > MAX_TOKEN
            or any(ch not in _ALLOWED_CHARS for ch in text)):
        raise Rejected(label + ":bad-token")
    return text


def _enum(raw, meter, label, vocab):
    text = _text(raw, meter, label).lower()
    if text not in vocab:
        raise Rejected(label + ":unknown")
    return text


def normalize_record(raw, meter=None):
    """Split one raw row into its documented names or refuse it."""
    bump(meter, "ingest_ops")
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")

    out = {}

    if "fid" not in raw:
        bump(meter, "ingest_ops")
        raise Rejected("missing:fid")
    out["fid"] = _identifier(raw["fid"], meter, "fid")

    if "ts" not in raw:
        bump(meter, "ingest_ops")
        raise Rejected("missing:ts")
    bump(meter, "ingest_ops")
    ts = raw["ts"]
    if not _is_int(ts) or ts < 1 or ts > MAX_TS:
        raise Rejected("ts:out-of-range")
    out["ts"] = ts

    if "source" not in raw:
        bump(meter, "ingest_ops")
        raise Rejected("missing:source")
    source = _text(raw["source"], meter, "source").lower()
    if not source or len(source) > MAX_TOKEN or source not in SOURCE_VOCAB:
        raise Rejected("source:unknown")
    out["source"] = source

    if "field" not in raw:
        bump(meter, "ingest_ops")
        raise Rejected("missing:field")
    out["field"] = _enum(raw["field"], meter, "field", FIELD_VOCAB)

    if "outcome" not in raw:
        bump(meter, "ingest_ops")
        raise Rejected("missing:outcome")
    out["outcome"] = _enum(raw["outcome"], meter, "outcome", OUTCOME_VOCAB)

    if "engine" not in raw:
        bump(meter, "ingest_ops")
        raise Rejected("missing:engine")
    out["engine"] = _enum(raw["engine"], meter, "engine", ENGINE_VOCAB)

    if "matches" not in raw:
        bump(meter, "ingest_ops")
        raise Rejected("missing:matches")
    bump(meter, "ingest_ops")
    matches = raw["matches"]
    if not _is_int(matches) or matches < NUM_MIN or matches > NUM_MAX:
        raise Rejected("matches:out-of-range")
    out["matches"] = matches

    return out


def normalize_query(raw, meter=None):
    """Canonicalise one request or refuse it.

    Normalisation itself rides on the request's lookup unit; no extra work is
    charged here so a refused request cannot skew the request counters.
    """
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    for name in ("qid", "field", "value", "k"):
        if name not in raw:
            raise Rejected("missing:" + name)

    qid = raw["qid"]
    if not isinstance(qid, str):
        raise Rejected("qid:not-text")
    qid = qid.strip()
    if not qid:
        raise Rejected("qid:empty")

    field = raw["field"]
    if not isinstance(field, str):
        raise Rejected("field:not-text")
    field = field.strip().lower()
    if field not in FAMILIES:
        raise Rejected("field:unknown")

    value = raw["value"]
    if not isinstance(value, str):
        raise Rejected("value:not-text")
    value = value.strip().lower()
    if not value or value not in POOLS[field]:
        raise Rejected("value:unknown")

    k = raw["k"]
    if not _is_int(k) or k < 1 or k > MAX_K:
        raise Rejected("k:out-of-range")

    return {"qid": qid, "field": field, "value": value, "k": k}


def ingest_batch(rows, meter=None):
    """Split a batch, keeping accepted records and refusal reasons apart."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def query_batch(requests, meter=None):
    """Split a request batch the same way :func:`ingest_batch` splits rows."""
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_query(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}
