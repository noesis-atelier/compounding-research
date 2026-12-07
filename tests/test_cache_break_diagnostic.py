"""Deterministic unit tests for the Track 5a prefix-rewrite cache-break diagnostic."""

from __future__ import annotations

import ast
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
from scripts.cache_break_diagnostic import (
    BREAK_TOKENS,
    EVIDENCE_MODE,
    SOURCE_BINDING_SHA256,
    TurnUsage,
    analyze_cache_breaks,
    load_turn_records,
    main,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPT_PATH = REPO_ROOT / "scripts" / "cache_break_diagnostic.py"
EXPECTED_BINDING_SHA256 = "713925b08f5a94d975f3f17eeba817db758b999bce6d14390fc520d22bcdc58a"


def _turn(
    *,
    input_tokens: int = 0,
    cache_read_input_tokens: int = 0,
    cache_creation_input_tokens: int = 0,
    output_tokens: int = 0,
    post_compact: bool = False,
    turn_id: str | int | None = None,
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "input_tokens": input_tokens,
        "cache_read_input_tokens": cache_read_input_tokens,
        "cache_creation_input_tokens": cache_creation_input_tokens,
        "output_tokens": output_tokens,
    }
    if post_compact:
        row["post_compact"] = True
    if turn_id is not None:
        row["turn_id"] = turn_id
    return row


def test_module_imports_only_stdlib_without_network_or_subprocess() -> None:
    tree = ast.parse(SCRIPT_PATH.read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split(".", 1)[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module.split(".", 1)[0])
    assert imported <= sys.stdlib_module_names
    forbidden = {"socket", "urllib", "http", "subprocess", "ssl", "ftplib", "smtplib"}
    assert imported.isdisjoint(forbidden)


def test_constants_and_metadata_match_track4_binding() -> None:
    assert BREAK_TOKENS == 1024
    assert EVIDENCE_MODE == "diagnostic_only_no_vendor_savings_claimed"
    assert SOURCE_BINDING_SHA256 == EXPECTED_BINDING_SHA256


def test_exact_threshold_boundary_1024_not_break_and_1025_is_break() -> None:
    # Turn 0 prompt_tokens = 2000 + 3000 + 1000 = 6000
    # Turn 1 cache_read = 4976 -> rewritten = 6000 - 4976 = 1024 (NOT a cache break)
    # Turn 1 prompt_tokens = 500 + 4976 + 524 = 6000
    # Turn 2 cache_read = 4975 -> rewritten = 6000 - 4975 = 1025 (IS a cache break)
    turns = [
        _turn(
            input_tokens=2000,
            cache_read_input_tokens=3000,
            cache_creation_input_tokens=1000,
            output_tokens=150,
            turn_id="t0",
        ),
        _turn(
            input_tokens=500,
            cache_read_input_tokens=4976,
            cache_creation_input_tokens=524,
            output_tokens=200,
            turn_id="t1",
        ),
        _turn(
            input_tokens=600,
            cache_read_input_tokens=4975,
            cache_creation_input_tokens=425,
            output_tokens=250,
            turn_id="t2",
        ),
    ]

    summary = analyze_cache_breaks(turns)

    assert summary["break_threshold_tokens"] == 1024
    assert summary["turns_total"] == 3
    assert summary["evaluated_transitions"] == 2
    assert summary["post_compact_excluded"] == 0
    assert summary["cache_break_count"] == 1
    assert summary["cache_break_turn_indices"] == [2]
    assert summary["max_rewritten_tokens"] == 1025
    assert summary["total_input_tokens"] == 3100
    assert summary["total_cache_read_input_tokens"] == 12951
    assert summary["total_cache_creation_input_tokens"] == 1949
    assert summary["total_output_tokens"] == 600
    assert summary["evidence_mode"] == "diagnostic_only_no_vendor_savings_claimed"
    assert summary["source_binding_sha256"] == EXPECTED_BINDING_SHA256


def test_post_compact_exclusion_and_subsequent_turn_normal_evaluation() -> None:
    # Turn 0 prompt_tokens = 10000
    # Turn 1 cache_read = 1000 -> rewritten = 9000 (> 1024) with post_compact=True (excluded)
    # Turn 1 prompt_tokens = 4000
    # Turn 2 cache_read = 2500 -> rewritten = 1500 (> 1024) with post_compact=False (flagged)
    # Turn 2 prompt_tokens = 3000
    # Turn 3 cache_read = 2800 -> rewritten = 200 (<= 1024) (not flagged)
    turns = [
        _turn(input_tokens=2000, cache_read_input_tokens=7000, cache_creation_input_tokens=1000),
        _turn(
            input_tokens=1000,
            cache_read_input_tokens=1000,
            cache_creation_input_tokens=2000,
            post_compact=True,
        ),
        _turn(input_tokens=300, cache_read_input_tokens=2500, cache_creation_input_tokens=200),
        _turn(input_tokens=100, cache_read_input_tokens=2800, cache_creation_input_tokens=100),
    ]

    summary = analyze_cache_breaks(turns)

    assert summary["turns_total"] == 4
    assert summary["evaluated_transitions"] == 3
    assert summary["post_compact_excluded"] == 1
    assert summary["cache_break_count"] == 1
    assert summary["cache_break_turn_indices"] == [2]
    assert summary["max_rewritten_tokens"] == 9000


def test_post_compact_on_first_turn_does_not_count_as_transition_exclusion() -> None:
    turns = [
        _turn(input_tokens=1000, post_compact=True),
        _turn(input_tokens=100, cache_read_input_tokens=1000),
    ]
    summary = analyze_cache_breaks(turns)
    assert summary["evaluated_transitions"] == 1
    assert summary["post_compact_excluded"] == 0
    assert summary["cache_break_count"] == 0
    assert summary["max_rewritten_tokens"] == 0


def test_rewritten_tokens_clamps_negative_delta_to_zero() -> None:
    turns = [
        _turn(input_tokens=500),
        _turn(input_tokens=100, cache_read_input_tokens=2000),
    ]
    summary = analyze_cache_breaks(turns)
    assert summary["max_rewritten_tokens"] == 0
    assert summary["cache_break_count"] == 0
    assert summary["cache_break_turn_indices"] == []


def test_hit_ratio_median_and_p90_analytic_expectations() -> None:
    # 5 turns with prompt_tokens == 1000 and hit ratios [0.0, 0.25, 0.5, 0.75, 1.0].
    # One zero-prompt turn must be excluded from hit-ratio quantiles.
    turns = [
        _turn(input_tokens=1000, cache_read_input_tokens=0),
        _turn(input_tokens=250, cache_read_input_tokens=750),
        _turn(input_tokens=0, cache_read_input_tokens=0, output_tokens=50),
        _turn(input_tokens=500, cache_read_input_tokens=500),
        _turn(input_tokens=0, cache_read_input_tokens=1000),
        _turn(input_tokens=750, cache_read_input_tokens=250),
    ]

    summary = analyze_cache_breaks(turns)

    # Linear-interpolated quantiles (R type-7):
    #   median (q=0.5, pos=2.0) = 0.5
    #   p90    (q=0.9, pos=3.6) = 0.75 + 0.6 * (1.0 - 0.75) = 0.9
    assert summary["median_hit_ratio"] == pytest.approx(0.5, abs=1e-12)
    assert summary["p90_hit_ratio"] == pytest.approx(0.9, abs=1e-12)
    assert summary["total_output_tokens"] == 50


def test_hit_ratio_even_sample_count_median_and_p90() -> None:
    # Sorted ratios: [0.1, 0.3, 0.7, 0.9]
    # median (q=0.5, pos=1.5) = 0.5
    # p90    (q=0.9, pos=2.7) = 0.7 + 0.7 * (0.9 - 0.7) = 0.84
    turns = [
        _turn(input_tokens=900, cache_read_input_tokens=100),
        _turn(input_tokens=700, cache_read_input_tokens=300),
        _turn(input_tokens=300, cache_read_input_tokens=700),
        _turn(input_tokens=100, cache_read_input_tokens=900),
    ]
    summary = analyze_cache_breaks(turns)
    assert summary["median_hit_ratio"] == pytest.approx(0.5, abs=1e-12)
    assert summary["p90_hit_ratio"] == pytest.approx(0.84, abs=1e-12)


def test_empty_single_turn_and_zero_prompt_edge_cases() -> None:
    empty = analyze_cache_breaks([])
    assert empty == {
        "break_threshold_tokens": 1024,
        "turns_total": 0,
        "evaluated_transitions": 0,
        "post_compact_excluded": 0,
        "cache_break_count": 0,
        "cache_break_turn_indices": [],
        "max_rewritten_tokens": 0,
        "median_hit_ratio": None,
        "p90_hit_ratio": None,
        "total_input_tokens": 0,
        "total_cache_read_input_tokens": 0,
        "total_cache_creation_input_tokens": 0,
        "total_output_tokens": 0,
        "evidence_mode": "diagnostic_only_no_vendor_savings_claimed",
        "source_binding_sha256": EXPECTED_BINDING_SHA256,
    }

    single = analyze_cache_breaks(
        [
            TurnUsage(
                input_tokens=200,
                cache_read_input_tokens=800,
                cache_creation_input_tokens=0,
                output_tokens=42,
                turn_id=0,
            )
        ]
    )
    assert single["turns_total"] == 1
    assert single["evaluated_transitions"] == 0
    assert single["cache_break_count"] == 0
    assert single["max_rewritten_tokens"] == 0
    assert single["median_hit_ratio"] == pytest.approx(0.8, abs=1e-12)
    assert single["p90_hit_ratio"] == pytest.approx(0.8, abs=1e-12)
    assert single["total_output_tokens"] == 42

    zero_prompt = analyze_cache_breaks([_turn(output_tokens=10), _turn(output_tokens=20)])
    assert zero_prompt["turns_total"] == 2
    assert zero_prompt["evaluated_transitions"] == 1
    assert zero_prompt["median_hit_ratio"] is None
    assert zero_prompt["p90_hit_ratio"] is None
    assert zero_prompt["total_output_tokens"] == 30


@pytest.mark.parametrize(
    "bad_turn",
    [
        _turn(input_tokens=-1),
        _turn(cache_read_input_tokens=-5),
        _turn(cache_creation_input_tokens=-1),
        _turn(output_tokens=-1),
        {
            "input_tokens": True,
            "cache_read_input_tokens": 0,
            "cache_creation_input_tokens": 0,
            "output_tokens": 0,
        },
        {
            "input_tokens": 0,
            "cache_read_input_tokens": False,
            "cache_creation_input_tokens": 0,
            "output_tokens": 0,
        },
        {
            "input_tokens": 1.5,
            "cache_read_input_tokens": 0,
            "cache_creation_input_tokens": 0,
            "output_tokens": 0,
        },
        {
            "input_tokens": "10",
            "cache_read_input_tokens": 0,
            "cache_creation_input_tokens": 0,
            "output_tokens": 0,
        },
        {"input_tokens": 0, "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0},
        {"input_tokens": 0, "cache_read_input_tokens": 0, "output_tokens": 0},
        {
            "input_tokens": 0,
            "cache_read_input_tokens": 0,
            "cache_creation_input_tokens": 0,
            "output_tokens": 0,
            "post_compact": 1,
        },
        {
            "input_tokens": 0,
            "cache_read_input_tokens": 0,
            "cache_creation_input_tokens": 0,
            "output_tokens": 0,
            "turn_id": True,
        },
        "not-a-mapping",
    ],
)
def test_fail_closed_validation_rejects_malformed_turns(bad_turn: Any) -> None:
    with pytest.raises(ValueError):
        analyze_cache_breaks([bad_turn])


def test_direct_turn_usage_dataclass_validates_fail_closed() -> None:
    with pytest.raises(ValueError):
        TurnUsage(
            input_tokens=-1,
            cache_read_input_tokens=0,
            cache_creation_input_tokens=0,
            output_tokens=0,
        )
    with pytest.raises(ValueError):
        TurnUsage(
            input_tokens=True,
            cache_read_input_tokens=0,
            cache_creation_input_tokens=0,
            output_tokens=0,
        )


@pytest.mark.parametrize("bad_threshold", [-1, True, False, 1024.5, "1024"])
def test_fail_closed_validation_rejects_invalid_threshold(bad_threshold: Any) -> None:
    with pytest.raises(ValueError):
        analyze_cache_breaks([], break_threshold_tokens=bad_threshold)


def test_load_turn_records_supports_json_list_wrapped_dict_and_jsonl(tmp_path: Path) -> None:
    rows = [
        _turn(input_tokens=2000, output_tokens=50, turn_id="t0"),
        _turn(input_tokens=500, cache_read_input_tokens=900, output_tokens=75, turn_id="t1"),
    ]

    list_file = tmp_path / "turns.json"
    list_file.write_text(json.dumps(rows), encoding="utf-8")
    assert len(load_turn_records(list_file)) == 2

    wrapped_file = tmp_path / "session.json"
    wrapped_file.write_text(json.dumps({"turns": rows}), encoding="utf-8")
    assert len(load_turn_records(wrapped_file)) == 2

    jsonl_file = tmp_path / "turns.jsonl"
    jsonl_file.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
    assert len(load_turn_records(jsonl_file)) == 2

    empty_jsonl = tmp_path / "empty.jsonl"
    empty_jsonl.write_text("\n", encoding="utf-8")
    assert load_turn_records(empty_jsonl) == []


@pytest.mark.parametrize(
    ("filename", "payload"),
    [
        ("broken.json", "{not valid json"),
        ("empty.json", "   \n  "),
        ("scalar.json", "42"),
        ("wrong_obj.json", '{"events": []}'),
        (
            "nan.json",
            '[{"input_tokens": NaN, "cache_read_input_tokens": 0, '
            '"cache_creation_input_tokens": 0, "output_tokens": 0}]',
        ),
        (
            "bad_jsonl.jsonl",
            '{"input_tokens": 1, "cache_read_input_tokens": 0, '
            '"cache_creation_input_tokens": 0, "output_tokens": 0}\nnot-json\n',
        ),
        ("non_obj.jsonl", "[1, 2, 3]\n"),
    ],
)
def test_load_turn_records_fail_closed_on_invalid_json(
    tmp_path: Path, filename: str, payload: str
) -> None:
    bad_file = tmp_path / filename
    bad_file.write_text(payload, encoding="utf-8")
    with pytest.raises(ValueError):
        load_turn_records(bad_file)


def test_cli_round_trip_canonical_json_and_error_exit_code(tmp_path: Path) -> None:
    input_file = tmp_path / "session.jsonl"
    turns = [
        _turn(
            input_tokens=1500,
            cache_read_input_tokens=500,
            cache_creation_input_tokens=500,
            output_tokens=100,
        ),
        _turn(
            input_tokens=400,
            cache_read_input_tokens=1475,
            cache_creation_input_tokens=100,
            output_tokens=120,
        ),
    ]
    input_file.write_text("\n".join(json.dumps(r) for r in turns) + "\n", encoding="utf-8")

    proc = subprocess.run(
        [sys.executable, str(SCRIPT_PATH), str(input_file)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    parsed = json.loads(proc.stdout)
    expected_canonical = json.dumps(parsed, indent=2, sort_keys=True, allow_nan=False) + "\n"
    assert proc.stdout == expected_canonical
    assert parsed["cache_break_count"] == 1
    assert parsed["cache_break_turn_indices"] == [1]
    assert parsed["max_rewritten_tokens"] == 1025
    assert parsed["evidence_mode"] == "diagnostic_only_no_vendor_savings_claimed"
    assert parsed["source_binding_sha256"] == EXPECTED_BINDING_SHA256

    custom_proc = subprocess.run(
        [sys.executable, str(SCRIPT_PATH), str(input_file), "--break-tokens", "1025"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert custom_proc.returncode == 0, custom_proc.stderr
    custom_parsed = json.loads(custom_proc.stdout)
    assert custom_parsed["break_threshold_tokens"] == 1025
    assert custom_parsed["cache_break_count"] == 0

    bad_file = tmp_path / "invalid.json"
    bad_file.write_text(
        json.dumps([_turn(input_tokens=-5)]),
        encoding="utf-8",
    )
    bad_proc = subprocess.run(
        [sys.executable, str(SCRIPT_PATH), str(bad_file)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert bad_proc.returncode != 0
    assert bad_proc.stderr.strip()

    assert main([str(input_file), "--break-tokens", "-1"]) != 0
    assert main([str(tmp_path / "missing.json")]) != 0
