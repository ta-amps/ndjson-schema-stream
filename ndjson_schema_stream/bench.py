"""Live 100,000-record streaming memory/throughput benchmark & 7-defect catch matrix."""

from __future__ import annotations

import gc
import json
import tempfile
import time
import tracemalloc
from pathlib import Path
from typing import Any, Dict

from .ops import UTF8_BOM, dedup_stream, repair_stream, validate_stream

BENCH_SCHEMA: Dict[str, Any] = {
    "required": ["event_id", "ts_ms", "service", "status", "latency_ms", "tags"],
    "properties": {
        "event_id": {"type": "string", "min_length": 4, "max_length": 64},
        "ts_ms": {"type": "integer", "minimum": 0},
        "service": {"type": "string", "enum": ["ingest", "billing", "auth", "search"]},
        "status": {"type": "integer", "minimum": 100, "maximum": 599},
        "latency_ms": {"type": "number", "minimum": 0.0},
        "tags": {"type": "array", "items": {"type": "string"}},
    },
    "additional_properties": True,
}


def _generate_ndjson_fixture(path: Path, count: int) -> int:
    services = ("ingest", "billing", "auth", "search")
    statuses = (200, 201, 204, 429, 503)
    with open(path, "wb") as fp:
        for i in range(count):
            rec = {
                "event_id": f"evt_{i:07d}",
                "ts_ms": 1735516800000 + i * 10,
                "service": services[i & 3],
                "status": statuses[i % 5],
                "latency_ms": round(1.25 + (i % 97) * 0.37, 2),
                "region": "us-east-1" if (i & 1) == 0 else "eu-west-1",
                "tags": ["prod", f"shard-{i % 16}", "v2"],
                "payload": f"telemetry-span-batch-{i:07d}-checksum-{(i * 2654435761) & 0xFFFFFFFF:08x}",
            }
            fp.write((json.dumps(rec, separators=(",", ":")) + "\n").encode("utf-8"))
    return path.stat().st_size


def _run_planted_defect_matrix(tmpdir: Path) -> Dict[str, Any]:
    corrupt_path = tmpdir / "planted_defects.ndjson"
    repaired_path = tmpdir / "repaired.ndjson"
    quarantine_path = tmpdir / "quarantine.ndjson"

    with open(corrupt_path, "wb") as fp:
        # Defect 1: UTF-8 BOM prefix on line 1 (with valid record after BOM so repair rescues it!)
        first = json.dumps(
            {
                "event_id": "evt_0000",
                "ts_ms": 1735516800000,
                "service": "ingest",
                "status": 200,
                "latency_ms": 4.2,
                "tags": ["prod"],
            },
            separators=(",", ":"),
        ).encode("utf-8")
        fp.write(UTF8_BOM + first + b"\n")

        # 999 clean records
        for i in range(1, 1000):
            rec = {
                "event_id": f"evt_{i:04d}",
                "ts_ms": 1735516800000 + i,
                "service": "billing",
                "status": 200,
                "latency_ms": 2.5,
                "tags": ["prod"],
            }
            fp.write((json.dumps(rec, separators=(",", ":")) + "\n").encode("utf-8"))

        # Defect 2: Non-RFC-8259 NaN and Infinity constants
        fp.write(
            b'{"event_id":"evt_nan","ts_ms":1735516809000,"service":"auth","status":200,"latency_ms":NaN,"tags":["bad"]}\n'
        )
        fp.write(
            b'{"event_id":"evt_inf","ts_ms":1735516809001,"service":"auth","status":200,"latency_ms":Infinity,"tags":["bad"]}\n'
        )

        # Defect 3: Duplicate primary key (repeats evt_0042)
        fp.write(
            b'{"event_id":"evt_0042","ts_ms":1735516809002,"service":"billing","status":200,"latency_ms":2.5,"tags":["dup"]}\n'
        )

        # Defect 4: Missing required schema field (missing latency_ms)
        fp.write(
            b'{"event_id":"evt_missing","ts_ms":1735516809003,"service":"search","status":200,"tags":["bad"]}\n'
        )

        # Defect 5: Wrong field type (Python bool-is-int trap: status=true for integer field)
        fp.write(
            b'{"event_id":"evt_bool_int","ts_ms":1735516809004,"service":"ingest","status":true,"latency_ms":1.5,"tags":["bad"]}\n'
        )

        # Defect 6: Oversized line exceeding max_line_bytes=4096
        oversized_pad = "x" * 5000
        fp.write(
            (
                '{"event_id":"evt_huge","ts_ms":1735516809005,"service":"ingest","status":200,'
                f'"latency_ms":1.0,"tags":["big"],"pad":"{oversized_pad}"}}\n'
            ).encode("utf-8")
        )

        # Defect 7: Truncated multi-byte UTF-8 sequence at EOF (mid-write crash)
        fp.write(b'{"event_id":"evt_trunc","ts_ms":1735516809006,"service":"ingest","note":"euro \xe2\x82')

    val_report = validate_stream(
        corrupt_path,
        schema=BENCH_SCHEMA,
        dedup_key="event_id",
        max_line_bytes=4096,
    )

    expected_codes = [
        "BOM_PREFIX",
        "NON_RFC8259_CONSTANT",
        "DUPLICATE_PRIMARY_KEY",
        "MISSING_REQUIRED_FIELD",
        "WRONG_FIELD_TYPE",
        "OVERSIZED_LINE",
        "TRUNCATED_UTF8_TAIL",
    ]
    caught = {code: val_report.defects_by_code.get(code, 0) > 0 for code in expected_codes}
    caught_count = sum(1 for ok in caught.values() if ok)

    rep_report = repair_stream(
        corrupt_path,
        repaired_path,
        schema=BENCH_SCHEMA,
        dedup_key="event_id",
        quarantine_path=quarantine_path,
        max_line_bytes=4096,
        canonicalize=True,
    )
    post_verify = validate_stream(
        repaired_path,
        schema=BENCH_SCHEMA,
        dedup_key="event_id",
        max_line_bytes=4096,
    )

    return {
        "planted_classes": len(expected_codes),
        "caught_classes": caught_count,
        "catch_rate_pct": round((caught_count / len(expected_codes)) * 100.0, 2),
        "defects_by_code": val_report.defects_by_code,
        "repaired_records_written": rep_report.written_records,
        "repaired_bom_stripped": rep_report.bom_stripped,
        "post_repair_defect_count": post_verify.defect_count,
        "post_repair_valid_records": post_verify.valid_records,
    }


def run_benchmark(records: int = 100_000) -> Dict[str, Any]:
    """Run live 100,000-record peak-RSS/tracemalloc, throughput, and defect-catch benchmark."""
    with tempfile.TemporaryDirectory(prefix="ndjson_bench_") as td:
        tmpdir = Path(td)
        data_path = tmpdir / "events.ndjson"
        dedup_out = tmpdir / "events_dedup.ndjson"

        file_bytes = _generate_ndjson_fixture(data_path, records)

        # 1. Production throughput (un-instrumented wall-clock)
        t0 = time.perf_counter()
        with open(data_path, "r", encoding="utf-8") as fp:
            loaded_fast = [json.loads(line) for line in fp]
        naive_ms = (time.perf_counter() - t0) * 1000.0
        naive_count = len(loaded_fast)
        del loaded_fast
        gc.collect()

        val_report = validate_stream(data_path, schema=BENCH_SCHEMA, max_line_bytes=65_536)
        dedup_report = dedup_stream(
            data_path,
            dedup_out,
            key_field="event_id",
            schema=BENCH_SCHEMA,
            max_line_bytes=65_536,
            canonicalize=True,
            dedup_initial_capacity=262_144,
        )

        # 2. Exact peak memory via tracemalloc (measured separately so hook overhead does not distort throughput)
        gc.collect()
        tracemalloc.start()
        with open(data_path, "r", encoding="utf-8") as fp:
            loaded_mem = [json.loads(line) for line in fp]
        _, naive_peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        del loaded_mem
        gc.collect()

        tracemalloc.start()
        validate_stream(data_path, schema=BENCH_SCHEMA, max_line_bytes=65_536)
        _, stream_val_peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        gc.collect()

        tracemalloc.start()
        dedup_stream(
            data_path,
            dedup_out,
            key_field="event_id",
            schema=BENCH_SCHEMA,
            max_line_bytes=65_536,
            canonicalize=True,
            dedup_initial_capacity=262_144,
        )
        _, stream_dedup_peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        # 4. Planted 7-defect catch & repair verification
        defect_matrix = _run_planted_defect_matrix(tmpdir)

        naive_peak_mib = naive_peak_bytes / (1024.0 * 1024.0)
        val_peak_mib = stream_val_peak_bytes / (1024.0 * 1024.0)
        dedup_peak_mib = stream_dedup_peak_bytes / (1024.0 * 1024.0)

        val_records_per_sec = records / (val_report.elapsed_ms / 1000.0)
        dedup_records_per_sec = records / (dedup_report.elapsed_ms / 1000.0)

        return {
            "records": records,
            "file_bytes": file_bytes,
            "file_mib": round(file_bytes / (1024.0 * 1024.0), 2),
            "naive_list_load": {
                "loaded_records": naive_count,
                "elapsed_ms": round(naive_ms, 3),
                "peak_tracemalloc_mib": round(naive_peak_mib, 3),
                "records_per_sec": round(records / (naive_ms / 1000.0), 1),
            },
            "streaming_validate": {
                "valid_records": val_report.valid_records,
                "defect_count": val_report.defect_count,
                "elapsed_ms": round(val_report.elapsed_ms, 3),
                "peak_tracemalloc_mib": round(val_peak_mib, 4),
                "records_per_sec": round(val_records_per_sec, 1),
                "memory_reduction_ratio": round(naive_peak_bytes / max(1, stream_val_peak_bytes), 1),
            },
            "streaming_dedup_canonicalize": {
                "written_records": dedup_report.written_records,
                "duplicates_dropped": dedup_report.duplicates_dropped,
                "elapsed_ms": round(dedup_report.elapsed_ms, 3),
                "peak_tracemalloc_mib": round(dedup_peak_mib, 3),
                "records_per_sec": round(dedup_records_per_sec, 1),
                "memory_reduction_ratio": round(naive_peak_bytes / max(1, stream_dedup_peak_bytes), 1),
            },
            "planted_defect_matrix": defect_matrix,
        }
