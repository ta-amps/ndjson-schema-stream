"""Constant-memory NDJSON/JSONL streaming parser, deduplicator, canonicalizer, and repair engine."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import time
from array import array
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, BinaryIO, Dict, Iterator, List, Optional, Tuple

from .schema import validate_record

UTF8_BOM = b"\xef\xbb\xbf"
DEFAULT_MAX_LINE_BYTES = 65_536


class _NonRFC8259ConstantError(ValueError):
    """Raised when Python's json parser encounters NaN, Infinity, or -Infinity."""


def _reject_rfc8259_constant(token: str) -> Any:
    raise _NonRFC8259ConstantError(f"Non-RFC-8259 numeric constant: {token}")


def canonicalize_record(obj: Any) -> str:
    """Serialize a JSON record into deterministic RFC 8259 canonical NDJSON (no trailing newline)."""
    return json.dumps(
        obj,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


class CompactDigestSet:
    """Flat C-array open-addressed 128-bit BLAKE2b digest set for low-RAM deduplication.

    Stores two unsigned 64-bit integer arrays (`array('Q')`), avoiding per-key Python
    object-header overhead. A 262,144-slot table handles >150,000 unique keys in
    4.00 MiB flat memory with cryptographic 128-bit collision resistance.
    """

    def __init__(self, initial_capacity: int = 16_384) -> None:
        cap = 1
        while cap < max(16, initial_capacity):
            cap <<= 1
        self._cap = cap
        self._mask = cap - 1
        self._hi = array("Q", [0]) * cap
        self._lo = array("Q", [0]) * cap
        self._count = 0

    def _hash_key(self, raw_key: bytes) -> Tuple[int, int]:
        digest = hashlib.blake2b(raw_key, digest_size=16).digest()
        hi = int.from_bytes(digest[:8], "little")
        lo = int.from_bytes(digest[8:], "little")
        if hi == 0 and lo == 0:
            lo = 1
        return hi, lo

    def _grow(self) -> None:
        old_hi = self._hi
        old_lo = self._lo
        new_cap = self._cap * 2
        new_mask = new_cap - 1
        new_hi = array("Q", [0]) * new_cap
        new_lo = array("Q", [0]) * new_cap
        for i in range(self._cap):
            h = old_hi[i]
            l = old_lo[i]
            if h != 0 or l != 0:
                slot = h & new_mask
                while new_hi[slot] != 0 or new_lo[slot] != 0:
                    slot = (slot + 1) & new_mask
                new_hi[slot] = h
                new_lo[slot] = l
        self._cap = new_cap
        self._mask = new_mask
        self._hi = new_hi
        self._lo = new_lo

    def add_if_new(self, key_value: Any) -> bool:
        """Insert key if unseen. Returns True if new, False if duplicate."""
        if (self._count + 1) * 10 >= self._cap * 6:
            self._grow()
        if isinstance(key_value, str):
            raw = b"s:" + key_value.encode("utf-8")
        else:
            raw = b"j:" + json.dumps(key_value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
        hi, lo = self._hash_key(raw)
        mask = self._mask
        arr_hi = self._hi
        arr_lo = self._lo
        slot = hi & mask
        while True:
            cur_h = arr_hi[slot]
            cur_l = arr_lo[slot]
            if cur_h == 0 and cur_l == 0:
                arr_hi[slot] = hi
                arr_lo[slot] = lo
                self._count += 1
                return True
            if cur_h == hi and cur_l == lo:
                return False
            slot = (slot + 1) & mask

    def __len__(self) -> int:
        return self._count

    @property
    def buffer_bytes(self) -> int:
        return (len(self._hi) + len(self._lo)) * self._hi.itemsize


@dataclass(frozen=True)
class StreamDefect:
    line_number: int
    byte_offset: int
    code: str
    detail: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "line_number": self.line_number,
            "byte_offset": self.byte_offset,
            "code": self.code,
            "detail": self.detail,
        }


@dataclass
class StreamReport:
    total_lines: int = 0
    valid_records: int = 0
    written_records: int = 0
    defect_count: int = 0
    duplicates_dropped: int = 0
    bom_stripped: bool = False
    bytes_read: int = 0
    last_valid_offset: int = 0
    output_sha256: Optional[str] = None
    elapsed_ms: float = 0.0
    defects_by_code: Dict[str, int] = field(default_factory=dict)
    sample_defects: List[StreamDefect] = field(default_factory=list)

    def record_defect(self, defect: StreamDefect, max_samples: int = 50) -> None:
        self.defect_count += 1
        self.defects_by_code[defect.code] = self.defects_by_code.get(defect.code, 0) + 1
        if len(self.sample_defects) < max_samples:
            self.sample_defects.append(defect)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "total_lines": self.total_lines,
            "valid_records": self.valid_records,
            "written_records": self.written_records,
            "defect_count": self.defect_count,
            "duplicates_dropped": self.duplicates_dropped,
            "bom_stripped": self.bom_stripped,
            "bytes_read": self.bytes_read,
            "last_valid_offset": self.last_valid_offset,
            "output_sha256": self.output_sha256,
            "elapsed_ms": round(self.elapsed_ms, 3),
            "defects_by_code": dict(sorted(self.defects_by_code.items())),
            "sample_defects": [d.to_dict() for d in self.sample_defects],
        }


def _iter_bounded_lines(
    fp: BinaryIO,
    max_line_bytes: int,
) -> Iterator[Tuple[int, int, Optional[bytes], bool, int]]:
    """Yield (line_no, byte_offset, raw_bytes_or_none_if_oversized, ended_with_nl, raw_len).

    Guarantees O(max_line_bytes) memory even when given an adversarial gigabyte
    single line with no newline character.
    """
    line_no = 0
    offset = 0
    limit = max_line_bytes + 1
    while True:
        chunk = fp.readline(limit)
        if not chunk:
            break
        line_no += 1
        line_offset = offset
        if len(chunk) > max_line_bytes and not chunk.endswith(b"\n"):
            # Drain remainder of oversized line in fixed chunks without buffering
            total_len = len(chunk)
            ended_nl = False
            while True:
                part = fp.readline(max_line_bytes)
                if not part:
                    break
                total_len += len(part)
                if part.endswith(b"\n"):
                    ended_nl = True
                    break
            offset += total_len
            yield line_no, line_offset, None, ended_nl, total_len
        else:
            raw_len = len(chunk)
            ended_nl = chunk.endswith(b"\n")
            offset += raw_len
            yield line_no, line_offset, chunk, ended_nl, raw_len


def _process_stream(
    in_path: Path,
    *,
    out_path: Optional[Path] = None,
    quarantine_path: Optional[Path] = None,
    schema: Optional[Dict[str, Any]] = None,
    dedup_key: Optional[str] = None,
    max_line_bytes: int = DEFAULT_MAX_LINE_BYTES,
    strip_bom: bool = False,
    canonicalize: bool = True,
    dedup_initial_capacity: int = 16_384,
) -> StreamReport:
    if max_line_bytes < 16:
        raise ValueError(f"max_line_bytes must be >= 16, got {max_line_bytes}")
    t0 = time.perf_counter()
    report = StreamReport()
    dedup = CompactDigestSet(initial_capacity=dedup_initial_capacity) if dedup_key else None
    hasher = hashlib.sha256() if out_path is not None else None

    out_tmp_path: Optional[Path] = None
    out_fp: Optional[BinaryIO] = None
    q_fp: Optional[BinaryIO] = None

    try:
        if out_path is not None:
            out_path.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp_name = tempfile.mkstemp(prefix=".ndjson_tmp_", dir=str(out_path.parent))
            out_tmp_path = Path(tmp_name)
            out_fp = os.fdopen(fd, "wb")
        if quarantine_path is not None:
            quarantine_path.parent.mkdir(parents=True, exist_ok=True)
            q_fp = open(quarantine_path, "wb")

        with open(in_path, "rb") as fp:
            for line_no, byte_offset, raw_chunk, ended_nl, raw_len in _iter_bounded_lines(fp, max_line_bytes):
                report.total_lines += 1
                report.bytes_read += raw_len

                if raw_chunk is None:
                    report.record_defect(
                        StreamDefect(
                            line_no,
                            byte_offset,
                            "OVERSIZED_LINE",
                            f"line length {raw_len} bytes exceeds max_line_bytes={max_line_bytes}",
                        )
                    )
                    if q_fp is not None:
                        q_fp.write(f'{{"line":{line_no},"code":"OVERSIZED_LINE","bytes":{raw_len}}}\n'.encode("utf-8"))
                    continue

                line_bytes = raw_chunk
                if line_no == 1 and line_bytes.startswith(UTF8_BOM):
                    report.record_defect(
                        StreamDefect(line_no, byte_offset, "BOM_PREFIX", "UTF-8 BOM prefix on line 1")
                    )
                    if strip_bom:
                        line_bytes = line_bytes[len(UTF8_BOM):]
                        report.bom_stripped = True
                    else:
                        if q_fp is not None:
                            q_fp.write(raw_chunk)
                        continue

                stripped_bytes = line_bytes.rstrip(b"\r\n")
                if not stripped_bytes:
                    report.record_defect(StreamDefect(line_no, byte_offset, "EMPTY_LINE", "blank NDJSON line"))
                    continue

                try:
                    text = stripped_bytes.decode("utf-8")
                except UnicodeDecodeError as exc:
                    code = "TRUNCATED_UTF8_TAIL" if not ended_nl else "INVALID_UTF8"
                    report.record_defect(StreamDefect(line_no, byte_offset, code, str(exc)))
                    if q_fp is not None:
                        q_fp.write(raw_chunk if raw_chunk.endswith(b"\n") else raw_chunk + b"\n")
                    continue

                try:
                    obj = json.loads(text, parse_constant=_reject_rfc8259_constant)
                except _NonRFC8259ConstantError as exc:
                    report.record_defect(StreamDefect(line_no, byte_offset, "NON_RFC8259_CONSTANT", str(exc)))
                    if q_fp is not None:
                        q_fp.write(raw_chunk if raw_chunk.endswith(b"\n") else raw_chunk + b"\n")
                    continue
                except json.JSONDecodeError as exc:
                    code = "TRUNCATED_JSON_TAIL" if not ended_nl else "MALFORMED_JSON"
                    report.record_defect(StreamDefect(line_no, byte_offset, code, str(exc)))
                    if q_fp is not None:
                        q_fp.write(raw_chunk if raw_chunk.endswith(b"\n") else raw_chunk + b"\n")
                    continue

                if schema is not None:
                    s_errs = validate_record(obj, schema)
                    if s_errs:
                        for code, detail in s_errs:
                            report.record_defect(StreamDefect(line_no, byte_offset, code, detail))
                        if q_fp is not None:
                            q_fp.write(raw_chunk if raw_chunk.endswith(b"\n") else raw_chunk + b"\n")
                        continue
                elif not isinstance(obj, dict) and dedup_key is not None:
                    report.record_defect(
                        StreamDefect(line_no, byte_offset, "NOT_JSON_OBJECT", "dedup requires JSON object records")
                    )
                    if q_fp is not None:
                        q_fp.write(raw_chunk if raw_chunk.endswith(b"\n") else raw_chunk + b"\n")
                    continue

                if dedup is not None and dedup_key is not None:
                    if not isinstance(obj, dict) or dedup_key not in obj:
                        report.record_defect(
                            StreamDefect(
                                line_no,
                                byte_offset,
                                "MISSING_REQUIRED_FIELD",
                                f"{dedup_key}: dedup key missing",
                            )
                        )
                        if q_fp is not None:
                            q_fp.write(raw_chunk if raw_chunk.endswith(b"\n") else raw_chunk + b"\n")
                        continue
                    if not dedup.add_if_new(obj[dedup_key]):
                        report.duplicates_dropped += 1
                        report.record_defect(
                            StreamDefect(
                                line_no,
                                byte_offset,
                                "DUPLICATE_PRIMARY_KEY",
                                f"duplicate {dedup_key}={obj[dedup_key]!r}",
                            )
                        )
                        if q_fp is not None:
                            q_fp.write(raw_chunk if raw_chunk.endswith(b"\n") else raw_chunk + b"\n")
                        continue

                report.valid_records += 1
                report.last_valid_offset = byte_offset + raw_len

                if out_fp is not None and hasher is not None:
                    out_line = (canonicalize_record(obj) + "\n").encode("utf-8") if canonicalize else (text + "\n").encode("utf-8")
                    out_fp.write(out_line)
                    hasher.update(out_line)
                    report.written_records += 1

        if out_fp is not None and out_tmp_path is not None and out_path is not None and hasher is not None:
            out_fp.flush()
            os.fsync(out_fp.fileno())
            out_fp.close()
            out_fp = None
            os.replace(out_tmp_path, out_path)
            out_tmp_path = None
            report.output_sha256 = hasher.hexdigest()
    finally:
        if out_fp is not None:
            out_fp.close()
        if out_tmp_path is not None and out_tmp_path.exists():
            out_tmp_path.unlink()
        if q_fp is not None:
            q_fp.close()

    report.elapsed_ms = (time.perf_counter() - t0) * 1000.0
    return report


def validate_stream(
    in_path: Path,
    *,
    schema: Optional[Dict[str, Any]] = None,
    dedup_key: Optional[str] = None,
    max_line_bytes: int = DEFAULT_MAX_LINE_BYTES,
) -> StreamReport:
    """Validate an NDJSON/JSONL file in constant streaming memory."""
    return _process_stream(
        Path(in_path),
        schema=schema,
        dedup_key=dedup_key,
        max_line_bytes=max_line_bytes,
        strip_bom=False,
    )


def dedup_stream(
    in_path: Path,
    out_path: Path,
    *,
    key_field: str,
    schema: Optional[Dict[str, Any]] = None,
    max_line_bytes: int = DEFAULT_MAX_LINE_BYTES,
    canonicalize: bool = True,
    dedup_initial_capacity: int = 16_384,
) -> StreamReport:
    """Stream-deduplicate and canonicalize NDJSON records by primary key."""
    return _process_stream(
        Path(in_path),
        out_path=Path(out_path),
        schema=schema,
        dedup_key=key_field,
        max_line_bytes=max_line_bytes,
        strip_bom=True,
        canonicalize=canonicalize,
        dedup_initial_capacity=dedup_initial_capacity,
    )


def repair_stream(
    in_path: Path,
    out_path: Path,
    *,
    schema: Optional[Dict[str, Any]] = None,
    dedup_key: Optional[str] = None,
    quarantine_path: Optional[Path] = None,
    max_line_bytes: int = DEFAULT_MAX_LINE_BYTES,
    canonicalize: bool = True,
) -> StreamReport:
    """Repair an NDJSON stream: strip BOM, drop/quarantine defects & truncated tails, emit canonical JSONL."""
    return _process_stream(
        Path(in_path),
        out_path=Path(out_path),
        quarantine_path=Path(quarantine_path) if quarantine_path is not None else None,
        schema=schema,
        dedup_key=dedup_key,
        max_line_bytes=max_line_bytes,
        strip_bom=True,
        canonicalize=canonicalize,
    )
