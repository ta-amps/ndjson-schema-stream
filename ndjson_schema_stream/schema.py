"""Zero-dependency strict schema validation for JSONL/NDJSON object records."""

from __future__ import annotations

import math
import re
from typing import Any, Dict, List, Tuple


def _matches_type(value: Any, expected: str) -> bool:
    if expected == "string":
        return isinstance(value, str)
    if expected == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if expected == "number":
        return (
            isinstance(value, (int, float))
            and not isinstance(value, bool)
            and math.isfinite(float(value))
        )
    if expected == "boolean":
        return isinstance(value, bool)
    if expected == "array":
        return isinstance(value, list)
    if expected == "object":
        return isinstance(value, dict)
    if expected == "null":
        return value is None
    raise ValueError(f"Unsupported schema type: {expected!r}")


def _validate_value(
    value: Any,
    rule: Dict[str, Any],
    path: str,
    errors: List[Tuple[str, str]],
) -> None:
    if value is None:
        if rule.get("nullable", False):
            return
        expected = rule.get("type")
        if expected == "null" or (isinstance(expected, list) and "null" in expected):
            return
        errors.append(("WRONG_FIELD_TYPE", f"{path}: expected {expected!r}, got null"))
        return

    expected = rule.get("type")
    if expected is not None:
        allowed_types = expected if isinstance(expected, list) else [expected]
        if not any(_matches_type(value, t) for t in allowed_types):
            errors.append(
                ("WRONG_FIELD_TYPE", f"{path}: expected {expected!r}, got {type(value).__name__}")
            )
            return

    if "enum" in rule and value not in rule["enum"]:
        errors.append(("ENUM_MISMATCH", f"{path}: value {value!r} not in enum"))

    if isinstance(value, str):
        min_len = rule.get("min_length")
        max_len = rule.get("max_length")
        if min_len is not None and len(value) < min_len:
            errors.append(("LENGTH_VIOLATION", f"{path}: length {len(value)} < min_length {min_len}"))
        if max_len is not None and len(value) > max_len:
            errors.append(("LENGTH_VIOLATION", f"{path}: length {len(value)} > max_length {max_len}"))
        pattern = rule.get("pattern")
        if pattern is not None and re.search(pattern, value) is None:
            errors.append(("PATTERN_MISMATCH", f"{path}: does not match pattern {pattern!r}"))

    if isinstance(value, (int, float)) and not isinstance(value, bool):
        minimum = rule.get("minimum")
        maximum = rule.get("maximum")
        if minimum is not None and value < minimum:
            errors.append(("RANGE_VIOLATION", f"{path}: {value} < minimum {minimum}"))
        if maximum is not None and value > maximum:
            errors.append(("RANGE_VIOLATION", f"{path}: {value} > maximum {maximum}"))

    if isinstance(value, list):
        item_rule = rule.get("items")
        if isinstance(item_rule, dict):
            for idx, item in enumerate(value):
                _validate_value(item, item_rule, f"{path}[{idx}]", errors)

    if isinstance(value, dict):
        _validate_object(value, rule, path, errors)


def _validate_object(
    obj: Dict[str, Any],
    schema: Dict[str, Any],
    prefix: str,
    errors: List[Tuple[str, str]],
) -> None:
    required = schema.get("required") or []
    for field in required:
        if field not in obj:
            full = f"{prefix}.{field}" if prefix else field
            errors.append(("MISSING_REQUIRED_FIELD", f"{full}: required field missing"))

    props = schema.get("properties") or {}
    for field, rule in props.items():
        if field in obj:
            full = f"{prefix}.{field}" if prefix else field
            _validate_value(obj[field], rule, full, errors)

    if schema.get("additional_properties") is False:
        allowed_keys = set(props.keys())
        for key in obj:
            if key not in allowed_keys:
                full = f"{prefix}.{key}" if prefix else key
                errors.append(("ADDITIONAL_PROPERTY", f"{full}: unexpected field"))


def validate_record(obj: Any, schema: Dict[str, Any]) -> List[Tuple[str, str]]:
    """Validate a single parsed JSON record against a schema dictionary.

    Returns a list of (error_code, detail_message) tuples; empty list means valid.
    """
    if not isinstance(obj, dict):
        return [("NOT_JSON_OBJECT", f"expected top-level object, got {type(obj).__name__}")]
    errors: List[Tuple[str, str]] = []
    _validate_object(obj, schema, "", errors)
    return errors
