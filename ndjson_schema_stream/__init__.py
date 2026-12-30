"""Constant-memory streaming NDJSON/JSONL validator, deduplicator, and repair toolkit."""

from .ops import (
    CompactDigestSet,
    StreamDefect,
    StreamReport,
    canonicalize_record,
    dedup_stream,
    repair_stream,
    validate_stream,
)
from .schema import validate_record

__all__ = [
    "CompactDigestSet",
    "StreamDefect",
    "StreamReport",
    "canonicalize_record",
    "validate_record",
    "validate_stream",
    "dedup_stream",
    "repair_stream",
]
__version__ = "0.1.0"
