"""Command-line interface for ndjson-schema-stream."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from .bench import run_benchmark
from .ops import DEFAULT_MAX_LINE_BYTES, dedup_stream, repair_stream, validate_stream


def _load_schema(path: Optional[Path]) -> Optional[Dict[str, Any]]:
    if path is None:
        return None
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError("Schema file must contain a JSON object")
    return data


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ndjson-schema-stream",
        description="Constant-memory streaming NDJSON/JSONL validator, deduplicator, canonicalizer & repair CLI.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_val = sub.add_parser("validate", help="Stream-validate NDJSON against strict RFC 8259 & optional schema")
    p_val.add_argument("input", type=Path)
    p_val.add_argument("--schema", type=Path, default=None)
    p_val.add_argument("--dedup-key", default=None)
    p_val.add_argument("--max-line-bytes", type=int, default=DEFAULT_MAX_LINE_BYTES)
    p_val.add_argument("--json", action="store_true", dest="as_json")

    p_ded = sub.add_parser("dedup", help="Stream-deduplicate and canonicalize NDJSON by primary key")
    p_ded.add_argument("input", type=Path)
    p_ded.add_argument("-o", "--output", type=Path, required=True)
    p_ded.add_argument("--key", required=True, help="Primary key field name")
    p_ded.add_argument("--schema", type=Path, default=None)
    p_ded.add_argument("--max-line-bytes", type=int, default=DEFAULT_MAX_LINE_BYTES)
    p_ded.add_argument("--no-canonicalize", action="store_true")
    p_ded.add_argument("--json", action="store_true", dest="as_json")

    p_rep = sub.add_parser("repair", help="Strip BOM, drop/quarantine defects & truncated tails, emit canonical NDJSON")
    p_rep.add_argument("input", type=Path)
    p_rep.add_argument("-o", "--output", type=Path, required=True)
    p_rep.add_argument("--quarantine", type=Path, default=None)
    p_rep.add_argument("--schema", type=Path, default=None)
    p_rep.add_argument("--dedup-key", default=None)
    p_rep.add_argument("--max-line-bytes", type=int, default=DEFAULT_MAX_LINE_BYTES)
    p_rep.add_argument("--no-canonicalize", action="store_true")
    p_rep.add_argument("--json", action="store_true", dest="as_json")

    p_bench = sub.add_parser("bench", help="Run live 100,000-record streaming memory & defect-catch benchmark")
    p_bench.add_argument("--records", type=int, default=100_000)
    p_bench.add_argument("--json", action="store_true", dest="as_json")

    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "validate":
        rep = validate_stream(
            args.input,
            schema=_load_schema(args.schema),
            dedup_key=args.dedup_key,
            max_line_bytes=args.max_line_bytes,
        )
        print(json.dumps(rep.to_dict(), indent=2) if args.as_json else _fmt_report("validate", rep.to_dict()))
        return 0 if rep.defect_count == 0 else 2

    if args.command == "dedup":
        rep = dedup_stream(
            args.input,
            args.output,
            key_field=args.key,
            schema=_load_schema(args.schema),
            max_line_bytes=args.max_line_bytes,
            canonicalize=not args.no_canonicalize,
        )
        print(json.dumps(rep.to_dict(), indent=2) if args.as_json else _fmt_report("dedup", rep.to_dict()))
        return 0

    if args.command == "repair":
        rep = repair_stream(
            args.input,
            args.output,
            schema=_load_schema(args.schema),
            dedup_key=args.dedup_key,
            quarantine_path=args.quarantine,
            max_line_bytes=args.max_line_bytes,
            canonicalize=not args.no_canonicalize,
        )
        print(json.dumps(rep.to_dict(), indent=2) if args.as_json else _fmt_report("repair", rep.to_dict()))
        return 0

    if args.command == "bench":
        res = run_benchmark(records=args.records)
        if args.as_json:
            print(json.dumps(res, indent=2))
        else:
            sv = res["streaming_validate"]
            sd = res["streaming_dedup_canonicalize"]
            nv = res["naive_list_load"]
            dm = res["planted_defect_matrix"]
            print(
                f"Records: {res['records']} ({res['file_mib']} MiB)\n"
                f"  naive list load:   {nv['peak_tracemalloc_mib']} MiB peak ({nv['records_per_sec']} rec/s)\n"
                f"  stream validate:   {sv['peak_tracemalloc_mib']} MiB peak ({sv['memory_reduction_ratio']}x less RAM, {sv['records_per_sec']} rec/s)\n"
                f"  stream dedup+canon:{sd['peak_tracemalloc_mib']} MiB peak ({sd['memory_reduction_ratio']}x less RAM, {sd['records_per_sec']} rec/s)\n"
                f"  defect matrix:     {dm['caught_classes']}/{dm['planted_classes']} ({dm['catch_rate_pct']}%) caught, "
                f"post-repair defects={dm['post_repair_defect_count']}"
            )
        return 0

    return 2


def _fmt_report(action: str, d: Dict[str, Any]) -> str:
    return (
        f"{action}: lines={d['total_lines']} valid={d['valid_records']} "
        f"written={d['written_records']} defects={d['defect_count']} "
        f"dups={d['duplicates_dropped']} ({d['elapsed_ms']} ms)"
    )
