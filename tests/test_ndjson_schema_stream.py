"""Comprehensive unit tests for ndjson-schema-stream."""

from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from ndjson_schema_stream import (
    CompactDigestSet,
    canonicalize_record,
    dedup_stream,
    repair_stream,
    validate_record,
    validate_stream,
)
from ndjson_schema_stream.bench import BENCH_SCHEMA, run_benchmark
from ndjson_schema_stream.cli import main as cli_main
from ndjson_schema_stream.ops import UTF8_BOM


class TestSchemaAndCanonicalization(unittest.TestCase):
    def test_strict_type_distinguishes_bool_from_int(self) -> None:
        schema = {
            "required": ["id", "count", "score"],
            "properties": {
                "id": {"type": "string", "min_length": 2},
                "count": {"type": "integer", "minimum": 0},
                "score": {"type": "number", "maximum": 100.0},
            },
            "additional_properties": False,
        }
        self.assertEqual(validate_record({"id": "k1", "count": 5, "score": 9.5}, schema), [])

        # Python bool is a subclass of int; schema validator must reject True for integer & number
        errs_int = validate_record({"id": "k1", "count": True, "score": 9.5}, schema)
        self.assertEqual(errs_int[0][0], "WRONG_FIELD_TYPE")
        errs_num = validate_record({"id": "k1", "count": 5, "score": False}, schema)
        self.assertEqual(errs_num[0][0], "WRONG_FIELD_TYPE")

        errs_missing = validate_record({"id": "k1"}, schema)
        self.assertEqual([c for c, _ in errs_missing], ["MISSING_REQUIRED_FIELD", "MISSING_REQUIRED_FIELD"])

        errs_extra = validate_record({"id": "k1", "count": 1, "score": 1.0, "extra": 1}, schema)
        self.assertEqual(errs_extra[0][0], "ADDITIONAL_PROPERTY")

    def test_canonicalize_is_key_order_invariant_and_blocks_nan(self) -> None:
        a = canonicalize_record({"b": 2, "a": 1, "nested": {"z": True, "m": None}})
        b = canonicalize_record({"nested": {"m": None, "z": True}, "a": 1, "b": 2})
        self.assertEqual(a, b)
        self.assertEqual(a, '{"a":1,"b":2,"nested":{"m":null,"z":true}}')
        with self.assertRaises(ValueError):
            canonicalize_record({"bad": float("nan")})

    def test_compact_digest_set_grows_and_deduplicates_exactly(self) -> None:
        ds = CompactDigestSet(initial_capacity=32)
        for i in range(500):
            self.assertTrue(ds.add_if_new(f"id_{i}"))
        for i in range(500):
            self.assertFalse(ds.add_if_new(f"id_{i}"))
        self.assertEqual(len(ds), 500)


class TestStreamingDefectsAndRepair(unittest.TestCase):
    def test_all_seven_defect_classes_and_full_repair(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            src = root / "dirty.ndjson"
            out = root / "clean.ndjson"
            quar = root / "quarantine.ndjson"

            with open(src, "wb") as fp:
                # 1. BOM prefix on valid line 1
                fp.write(
                    UTF8_BOM
                    + b'{"event_id":"e001","ts_ms":1,"service":"ingest","status":200,"latency_ms":1.1,"tags":["a"]}\n'
                )
                # Valid line 2
                fp.write(
                    b'{"tags":["b"],"latency_ms":2.2,"status":201,"service":"auth","ts_ms":2,"event_id":"e002"}\n'
                )
                # 2. Non-RFC-8259 NaN and -Infinity
                fp.write(
                    b'{"event_id":"e003","ts_ms":3,"service":"auth","status":200,"latency_ms":NaN,"tags":[]}\n'
                )
                fp.write(
                    b'{"event_id":"e004","ts_ms":4,"service":"auth","status":200,"latency_ms":-Infinity,"tags":[]}\n'
                )
                # 3. Duplicate primary key
                fp.write(
                    b'{"event_id":"e002","ts_ms":5,"service":"auth","status":201,"latency_ms":2.2,"tags":["dup"]}\n'
                )
                # 4. Missing required field
                fp.write(b'{"event_id":"e006","ts_ms":6,"service":"billing","status":200,"tags":[]}\n')
                # 5. Wrong field type (bool as int)
                fp.write(
                    b'{"event_id":"e007","ts_ms":7,"service":"billing","status":true,"latency_ms":1.0,"tags":[]}\n'
                )
                # 6. Oversized line > 512 bytes
                fp.write(
                    (
                        '{"event_id":"e008","ts_ms":8,"service":"search","status":200,"latency_ms":1.0,'
                        f'"tags":[],"blob":"{"A" * 800}"}}\n'
                    ).encode("utf-8")
                )
                # 7. Truncated multi-byte UTF-8 sequence at EOF
                fp.write(b'{"event_id":"e009","note":"cut \xf0\x9f\x9a')

            rep_val = validate_stream(src, schema=BENCH_SCHEMA, dedup_key="event_id", max_line_bytes=512)
            for code in (
                "BOM_PREFIX",
                "NON_RFC8259_CONSTANT",
                "DUPLICATE_PRIMARY_KEY",
                "MISSING_REQUIRED_FIELD",
                "WRONG_FIELD_TYPE",
                "OVERSIZED_LINE",
                "TRUNCATED_UTF8_TAIL",
            ):
                self.assertGreater(rep_val.defects_by_code.get(code, 0), 0, msg=f"Missed {code}")

            rep_fix = repair_stream(
                src,
                out,
                schema=BENCH_SCHEMA,
                dedup_key="event_id",
                quarantine_path=quar,
                max_line_bytes=512,
                canonicalize=True,
            )
            self.assertTrue(rep_fix.bom_stripped)
            self.assertEqual(rep_fix.written_records, 2)
            self.assertIsNotNone(rep_fix.output_sha256)

            # Verify canonicalized sorted keys and 0 defects on repaired file
            lines = out.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 2)
            self.assertTrue(lines[1].startswith('{"event_id":"e002"'))
            post = validate_stream(out, schema=BENCH_SCHEMA, dedup_key="event_id", max_line_bytes=512)
            self.assertEqual(post.defect_count, 0)
            self.assertEqual(post.valid_records, 2)
            self.assertGreater(quar.stat().st_size, 0)

    def test_oversized_line_without_newline_is_bounded(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "no_nl.ndjson"
            p.write_bytes(b'{"k":"' + (b"z" * 10_000))
            rep = validate_stream(p, max_line_bytes=256)
            self.assertEqual(rep.defects_by_code.get("OVERSIZED_LINE"), 1)
            self.assertEqual(rep.valid_records, 0)

    def test_dedup_stream_and_cli_exit_codes(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            src = root / "in.ndjson"
            out = root / "dedup.ndjson"
            schema_file = root / "schema.json"
            schema_file.write_text(json.dumps(BENCH_SCHEMA), encoding="utf-8")

            src.write_text(
                '{"event_id":"evt_01","ts_ms":1,"service":"ingest","status":200,"latency_ms":1.0,"tags":[]}\n'
                '{"event_id":"evt_01","ts_ms":2,"service":"ingest","status":200,"latency_ms":1.0,"tags":[]}\n'
                '{"event_id":"evt_02","ts_ms":3,"service":"search","status":200,"latency_ms":3.0,"tags":[]}\n',
                encoding="utf-8",
            )

            buf = io.StringIO()
            with redirect_stdout(buf):
                rc_val = cli_main(["validate", str(src), "--schema", str(schema_file), "--dedup-key", "event_id", "--json"])
            self.assertEqual(rc_val, 2)
            self.assertEqual(json.loads(buf.getvalue())["defects_by_code"]["DUPLICATE_PRIMARY_KEY"], 1)

            rep_ded = dedup_stream(src, out, key_field="event_id", schema=BENCH_SCHEMA)
            self.assertEqual(rep_ded.written_records, 2)
            self.assertEqual(rep_ded.duplicates_dropped, 1)

            buf2 = io.StringIO()
            with redirect_stdout(buf2):
                rc_clean = cli_main(["validate", str(out), "--schema", str(schema_file), "--dedup-key", "event_id", "--json"])
            self.assertEqual(rc_clean, 0)

    def test_small_benchmark_smoke(self) -> None:
        res = run_benchmark(records=2000)
        self.assertEqual(res["streaming_validate"]["defect_count"], 0)
        self.assertEqual(res["streaming_dedup_canonicalize"]["written_records"], 2000)
        self.assertEqual(res["planted_defect_matrix"]["catch_rate_pct"], 100.0)
        self.assertEqual(res["planted_defect_matrix"]["post_repair_defect_count"], 0)
        self.assertGreater(res["streaming_validate"]["memory_reduction_ratio"], 5.0)


if __name__ == "__main__":
    unittest.main()
