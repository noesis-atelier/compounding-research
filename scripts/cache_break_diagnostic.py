"""Evidence-only >1,024-token prefix-rewrite cache-break diagnostic (pure stdlib)."""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, NoReturn

BREAK_TOKENS: Final[int] = 1024
EVIDENCE_MODE: Final[str] = "diagnostic_only_no_vendor_savings_claimed"
SOURCE_BINDING_SHA256: Final[str] = (
    "713925b08f5a94d975f3f17eeba817db758b999bce6d14390fc520d22bcdc58a"
)
_REQUIRED_TOKEN_FIELDS: Final[tuple[str, ...]] = (
    "input_tokens",
    "cache_read_input_tokens",
    "cache_creation_input_tokens",
    "output_tokens",
)
_JSONL_SUFFIXES: Final[frozenset[str]] = frozenset({".jsonl", ".ndjson"})


def _require_nonneg_int(value: Any, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{field_name} must be a non-negative integer, got {value!r}")
    return value


def _require_bool(value: Any, field_name: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"{field_name} must be a boolean, got {value!r}")
    return value


def _validate_turn_id(value: Any) -> str | int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, str | int):
        raise ValueError(f"turn_id must be a string, integer, or None, got {value!r}")
    return value


def _reject_json_constant(token: str) -> NoReturn:
    raise ValueError(f"Non-standard JSON constant is not allowed: {token!r}")


@dataclass(frozen=True)
class TurnUsage:
    """Validated per-turn token usage record for prefix-rewrite cache-break analysis."""

    input_tokens: int
    cache_read_input_tokens: int
    cache_creation_input_tokens: int
    output_tokens: int
    post_compact: bool = False
    turn_id: str | int | None = None

    def __post_init__(self) -> None:
        _require_nonneg_int(self.input_tokens, "input_tokens")
        _require_nonneg_int(self.cache_read_input_tokens, "cache_read_input_tokens")
        _require_nonneg_int(self.cache_creation_input_tokens, "cache_creation_input_tokens")
        _require_nonneg_int(self.output_tokens, "output_tokens")
        _require_bool(self.post_compact, "post_compact")
        _validate_turn_id(self.turn_id)

    @property
    def prompt_tokens(self) -> int:
        return self.input_tokens + self.cache_read_input_tokens + self.cache_creation_input_tokens


def parse_turn_record(record: TurnUsage | Mapping[str, Any]) -> TurnUsage:
    """Validate and coerce one raw turn mapping or TurnUsage record fail-closed."""
    if isinstance(record, TurnUsage):
        return record
    if not isinstance(record, Mapping):
        raise ValueError(f"Turn record must be a mapping, got {type(record).__name__}")
    missing = [field for field in _REQUIRED_TOKEN_FIELDS if field not in record]
    if missing:
        raise ValueError(f"Turn record missing required field(s): {', '.join(missing)}")
    return TurnUsage(
        input_tokens=_require_nonneg_int(record["input_tokens"], "input_tokens"),
        cache_read_input_tokens=_require_nonneg_int(
            record["cache_read_input_tokens"], "cache_read_input_tokens"
        ),
        cache_creation_input_tokens=_require_nonneg_int(
            record["cache_creation_input_tokens"], "cache_creation_input_tokens"
        ),
        output_tokens=_require_nonneg_int(record["output_tokens"], "output_tokens"),
        post_compact=_require_bool(record.get("post_compact", False), "post_compact"),
        turn_id=_validate_turn_id(record.get("turn_id")),
    )


def _linear_percentile(sorted_values: Sequence[float], quantile: float) -> float:
    """Compute deterministic linear-interpolated quantile (R type-7) over sorted non-empty data."""
    n = len(sorted_values)
    if n == 1:
        return sorted_values[0]
    pos = quantile * (n - 1)
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return sorted_values[lo]
    return sorted_values[lo] + (pos - lo) * (sorted_values[hi] - sorted_values[lo])


def analyze_cache_breaks(
    turns: Iterable[TurnUsage | Mapping[str, Any]],
    *,
    break_threshold_tokens: int = BREAK_TOKENS,
) -> dict[str, Any]:
    """Compute deterministic prefix-rewrite cache-break and hit-ratio diagnostics."""
    threshold = _require_nonneg_int(break_threshold_tokens, "break_threshold_tokens")
    validated = [parse_turn_record(row) for row in turns]

    total_input = 0
    total_cache_read = 0
    total_cache_creation = 0
    total_output = 0
    hit_ratios: list[float] = []

    for turn in validated:
        total_input += turn.input_tokens
        total_cache_read += turn.cache_read_input_tokens
        total_cache_creation += turn.cache_creation_input_tokens
        total_output += turn.output_tokens
        prompt = turn.prompt_tokens
        if prompt > 0:
            hit_ratios.append(turn.cache_read_input_tokens / prompt)

    post_compact_excluded = 0
    cache_break_turn_indices: list[int] = []
    max_rewritten_tokens = 0

    for idx in range(1, len(validated)):
        prev_turn = validated[idx - 1]
        curr_turn = validated[idx]
        rewritten_tokens = max(0, prev_turn.prompt_tokens - curr_turn.cache_read_input_tokens)
        if rewritten_tokens > max_rewritten_tokens:
            max_rewritten_tokens = rewritten_tokens
        if curr_turn.post_compact:
            post_compact_excluded += 1
            continue
        if rewritten_tokens > threshold:
            cache_break_turn_indices.append(idx)

    if hit_ratios:
        sorted_ratios = sorted(hit_ratios)
        median_hit_ratio: float | None = _linear_percentile(sorted_ratios, 0.5)
        p90_hit_ratio: float | None = _linear_percentile(sorted_ratios, 0.9)
    else:
        median_hit_ratio = None
        p90_hit_ratio = None

    turns_total = len(validated)
    return {
        "break_threshold_tokens": threshold,
        "turns_total": turns_total,
        "evaluated_transitions": max(0, turns_total - 1),
        "post_compact_excluded": post_compact_excluded,
        "cache_break_count": len(cache_break_turn_indices),
        "cache_break_turn_indices": cache_break_turn_indices,
        "max_rewritten_tokens": max_rewritten_tokens,
        "median_hit_ratio": median_hit_ratio,
        "p90_hit_ratio": p90_hit_ratio,
        "total_input_tokens": total_input,
        "total_cache_read_input_tokens": total_cache_read,
        "total_cache_creation_input_tokens": total_cache_creation,
        "total_output_tokens": total_output,
        "evidence_mode": EVIDENCE_MODE,
        "source_binding_sha256": SOURCE_BINDING_SHA256,
    }


def _parse_jsonl_lines(lines: Sequence[str]) -> list[TurnUsage]:
    records: list[TurnUsage] = []
    for line_no, raw_line in enumerate(lines, start=1):
        try:
            item = json.loads(raw_line, parse_constant=_reject_json_constant)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid JSON on line {line_no}: {exc}") from exc
        if not isinstance(item, dict):
            raise ValueError(f"JSONL line {line_no} must decode to a JSON object")
        records.append(parse_turn_record(item))
    return records


def load_turn_records(path: Path) -> list[TurnUsage]:
    """Load and validate ordered turn records from a JSON or JSONL file fail-closed."""
    try:
        text = path.read_text(encoding="utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError(f"Input file is not valid UTF-8: {exc}") from exc

    non_empty_lines = [line for line in text.splitlines() if line.strip()]
    if path.suffix.lower() in _JSONL_SUFFIXES:
        return _parse_jsonl_lines(non_empty_lines)

    if not text.strip():
        raise ValueError("JSON input file is empty")

    try:
        parsed = json.loads(text, parse_constant=_reject_json_constant)
    except json.JSONDecodeError as exc:
        if len(non_empty_lines) > 1:
            return _parse_jsonl_lines(non_empty_lines)
        raise ValueError(f"Invalid JSON input: {exc}") from exc

    raw_rows: Any
    if isinstance(parsed, list):
        raw_rows = parsed
    elif isinstance(parsed, dict) and isinstance(parsed.get("turns"), list):
        raw_rows = parsed["turns"]
    else:
        raise ValueError("JSON input must be a list of turn objects or an object with 'turns' list")

    return [parse_turn_record(row) for row in raw_rows]


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint printing canonical JSON cache-break diagnostic output."""
    parser = argparse.ArgumentParser(
        description="Evidence-only >1,024-token prefix-rewrite cache-break diagnostic."
    )
    parser.add_argument("input_path", type=Path, help="Path to JSON or JSONL turn-usage file.")
    parser.add_argument(
        "--break-tokens",
        type=int,
        default=BREAK_TOKENS,
        help=f"Prefix-rewrite threshold in tokens (default: {BREAK_TOKENS}).",
    )
    args = parser.parse_args(argv)
    try:
        turns = load_turn_records(args.input_path)
        summary = analyze_cache_breaks(turns, break_threshold_tokens=args.break_tokens)
    except (OSError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(summary, indent=2, sort_keys=True, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
