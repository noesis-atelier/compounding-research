"""Exercise the research export through its stdin/stdout CLI."""

import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "export_conviction_rank.py"
WALL = 1_792_108_799_999_999_999
DAY_NS = 86_400 * 10**9
SIGNAL = {
    "symbol": "QQQ",
    "as_of_ns": WALL,
    "sec_accepted_ns": WALL,
    "entry_price": "100.00",
    "research_conviction_score": "88.01234567890123456789",
}
# A complete Noesis catalyst factor: the pinned upstream model accepts it on a signal.
CATALYST = {
    "symbol": "QQQ",
    "as_of_ns": WALL,
    "known_at_ns": WALL - 1,
    "long_incentive_score": "100",
    "short_incentive_score": "0",
    "net_directional_bias": "1",
    "auto_leverage_multiplier_cap": "2.00",
    "binary_event_haircut": "0",
    "event_blackout_active": False,
    "trailing_tightness_mult": "1.00",
}
REFUSAL = "Set MAC_BROKER_PORTS=0 for the read-only research export."
# The tier0.conviction-universe-rank.v1 wire shape: every key, with the JSON type of its value.
# Captured from the exporter at Noesis a93c4782 and again at b7ee85e5; the two outputs were
# byte-identical. Decimal fields travel as strings.
RISK_KERNEL_SHA256 = "ad8071dcd4196c4c529c02107114ebfdda6692bc9d7c220031f1b19ea3e4d847"
NULL = type(None)
COST_MODEL_SHAPE = {
    "leverage_stage": str,
    "leverage_factor": str,
    "is_leveraged_or_inverse": bool,
    "annual_expense_rate": str,
    "annual_margin_rate": str,
    "annual_short_borrow_rate": str,
    "realized_vol_annual": str,
    "hold_days_estimate": int,
    "daily_expense_bps": str,
    "daily_vol_decay_bps": str,
    "daily_financing_bps": str,
    "daily_short_borrow_bps": str,
    "total_daily_drag_bps": str,
    "total_holding_drag_bps": str,
    "total_holding_drag_fraction": str,
}
LEVERAGE_RESOLUTION_SHAPE = {
    "underlying_symbol": str,
    "resolved_symbol": str,
    "resolved_exchange": str,
    "requested_side": str,
    "effective_side": str,
    "leverage_stage": str,
    "is_leveraged_or_inverse": bool,
    "leverage_factor": str,
    "delevered_by_regime_or_crash": bool,
    "delever_reason": NULL,  # null on an entry that was not delevered
    "base_trailing_pct": str,
    "beta_scaled_trailing_pct": str,
    "rule_612_stop_price": str,
    "rule_612_stop_distance_pct": str,
    "daily_drawdown_fuse_pct": str,
    "exit_rate_reserve_fraction": str,
    "entry_allowed": bool,
    "blocked_reason": NULL,  # null on an allowed entry
    "sized_shares": int,
    "unprotected_shares_count": int,
    "cost_model": COST_MODEL_SHAPE,
}
ENTRY_SHAPE = {
    "rank": int,
    "symbol": str,
    "resolved_symbol": str,
    "tv_symbol": str,
    "potential_category": str,
    "archetype": str,
    "thesis_horizon": str,
    "research_conviction_score": str,
    "scanner_score": str,
    "blended_score": str,
    "as_of_ns": int,
    "sec_accepted_ns": int,
    "leverage_resolution": LEVERAGE_RESOLUTION_SHAPE,
}
RANK_SHAPE = {
    "schema_version": str,
    "generated_at_ns": int,
    "prewall_cutoff_date": str,
    "enforce_prewall": bool,
    "paper_only": bool,
    "live_execution_enabled": bool,
    "risk_kernel_sha256": str,
    "rule_612_max_stop_loss_pct": str,
    "daily_drawdown_fuse_pct": str,
    "exit_rate_reserve_fraction": str,
    "unprotected_shares_count": int,
    "ranked_count": int,
    "entries": [ENTRY_SHAPE],
}
# Malformed, and one day past the wall: pinned Noesis reads this variable while it is imported.
BAD_ENV_CUTOFFS = ["not-a-date", "2026-10-16"]
NON_CANONICAL = "Value error, Non-canonical cutoff date refused: use exactly YYYY-MM-DD"
# ASCII space, tab and newline, then a no-break space and an em space: pinned Noesis trims all five.
PADDINGS = [" {} ", "\t{}", "{}\n", "\u00a0{}\u00a0", "{}\u2003"]
# A cutoff day with a timestamp it admits: the wall, and the last nanosecond of the day before.
IN_WALL = [("2026-10-15", WALL), ("2026-10-14", WALL - DAY_NS)]


def export(
    raw: str,
    ports: str | None = "0",
    extra_env: dict[str, str] | None = None,
    script: Path = SCRIPT,
) -> subprocess.CompletedProcess[str]:
    uv = shutil.which("uv")
    assert uv
    env = {k: os.environ[k] for k in ("PATH", "HOME", "UV_CACHE_DIR") if k in os.environ}
    if ports is not None:
        env["MAC_BROKER_PORTS"] = ports
    env |= extra_env or {}
    return subprocess.run(
        [uv, "run", "--locked", "--script", str(script)],
        input=raw,
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )


def test_export_preserves_decimal_and_noesis_rank_at_inclusive_wall() -> None:
    lower = SIGNAL | {"symbol": "SPY", "research_conviction_score": "10"}
    # An unquoted JSON decimal must reach Pydantic without a binary-float round trip.
    raw = json.dumps([lower, SIGNAL]).replace(
        '"88.01234567890123456789"', "88.01234567890123456789"
    )
    result = export(raw)
    assert result.returncode == 0, result.stderr
    payload = json.loads(result.stdout)
    assert payload["schema_version"] == "tier0.conviction-universe-rank.v1"
    assert payload["generated_at_ns"] == WALL
    assert payload["enforce_prewall"] and payload["paper_only"]
    assert not payload["live_execution_enabled"]
    assert payload["ranked_count"] == 2
    first, second = payload["entries"]
    assert [(first["rank"], first["symbol"]), (second["rank"], second["symbol"])] == [
        (1, "QQQ"),
        (2, "SPY"),
    ]
    assert first["research_conviction_score"] == "88.01234567890123456789"
    assert first["sec_accepted_ns"] == WALL
    assert first["leverage_resolution"]["unprotected_shares_count"] == 0


def assert_shape(value: object, shape: object, where: str) -> None:
    """Require the exact key set and the exact JSON type at every level; a bool is not an int."""
    if isinstance(shape, dict):
        assert isinstance(value, dict), where
        assert set(value) == set(shape), f"{where}: {sorted(set(value) ^ set(shape))}"
        for key, expected in shape.items():
            assert_shape(value[key], expected, f"{where}.{key}")
    elif isinstance(shape, list):
        assert isinstance(value, list) and value, where
        for index, item in enumerate(value):
            assert_shape(item, shape[0], f"{where}[{index}]")
    else:
        assert type(value) is shape, f"{where}: {type(value).__name__}"


def test_export_output_has_the_pinned_wire_shape() -> None:
    lower = SIGNAL | {"symbol": "SPY", "research_conviction_score": "10"}
    result = export(json.dumps([lower, SIGNAL]))
    assert result.returncode == 0, result.stderr
    payload = json.loads(result.stdout)
    assert_shape(payload, RANK_SHAPE, "rank")
    assert payload["ranked_count"] == len(payload["entries"]) == 2
    assert payload["risk_kernel_sha256"] == RISK_KERNEL_SHA256


def test_export_accepts_json_integers_for_integer_fields() -> None:
    result = export(json.dumps([SIGNAL | {"hold_days_estimate": 2, "unprotected_shares_count": 0}]))
    assert result.returncode == 0, result.stderr
    (entry,) = json.loads(result.stdout)["entries"]
    assert entry["leverage_resolution"]["cost_model"]["hold_days_estimate"] == 2
    assert entry["leverage_resolution"]["unprotected_shares_count"] == 0


@pytest.mark.parametrize(
    ("changes", "error"),
    [
        ({"sec_accepted_ns": WALL, "as_of_ns": WALL - 1}, "lookahead"),
        ({"as_of_ns": WALL + 1}, "Post-wall"),
        ({"prewall_cutoff_date": "2026-10-16"}, "Post-wall"),
        ({"prewall_cutoff_date": "2026-10-14"}, "Post-wall"),
        ({"sec_accepted_ns": None}, "sec_accepted_ns"),
        ({"enforce_prewall": False}, "enforce_prewall"),
        ({"paper_only": False}, "paper_only"),
        ({"live_execution_enabled": True}, "live_execution_enabled"),
        ({"unknown_field": "sensitive-value"}, "unknown_field"),
        # Whitespace padding must never carry a post-wall cutoff date through.
        ({"prewall_cutoff_date": "2026-10-16 "}, f"1.prewall_cutoff_date {NON_CANONICAL}"),
        # A catalyst factor has no SEC timestamp, yet it would re-rank and re-lever the row.
        ({"catalyst_factor": CATALYST}, "catalyst_factor Input should be None"),
    ],
)
def test_export_rejects_entire_batch(changes: dict, error: str) -> None:
    result = export(json.dumps([SIGNAL, SIGNAL | changes]))
    assert result.returncode != 0 and not result.stdout
    assert error in result.stderr
    assert "sensitive-value" not in result.stderr


@pytest.mark.parametrize(("day", "ns"), IN_WALL)
def test_export_accepts_canonical_cutoff_dates(day: str, ns: int) -> None:
    # Control for the refusals below: each in-wall day passes when written exactly as YYYY-MM-DD.
    row = SIGNAL | {"as_of_ns": ns, "sec_accepted_ns": ns, "prewall_cutoff_date": day}
    result = export(json.dumps([row]))
    assert result.returncode == 0, result.stderr
    (entry,) = json.loads(result.stdout)["entries"]
    assert entry["as_of_ns"] == ns


@pytest.mark.parametrize(("day", "ns"), [*IN_WALL, ("2026-10-16", WALL), ("2026-10-14", WALL)])
@pytest.mark.parametrize("padding", PADDINGS)
def test_export_refuses_padded_cutoff_dates(padding: str, day: str, ns: int) -> None:
    # Deliberately stricter than pinned Noesis, which would trim the padding and accept the
    # in-wall days. The exporter refuses the padded form before Noesis sees it.
    row = SIGNAL | {"as_of_ns": ns, "sec_accepted_ns": ns}
    result = export(json.dumps([SIGNAL, row | {"prewall_cutoff_date": padding.format(day)}]))
    assert result.returncode != 0 and not result.stdout
    assert f"1.prewall_cutoff_date {NON_CANONICAL}" in result.stderr.splitlines()


def test_catalyst_fixture_is_accepted_without_the_guard(tmp_path: Path) -> None:
    # Positive control for the refusal of CATALYST. A throwaway copy of the exporter without its
    # catalyst_factor line accepts the fixture, so that line is what refuses it, and the factor
    # changes the result. The copy keeps the port check and every other validation.
    source = SCRIPT.read_text(encoding="utf-8")
    guard = [line for line in source.splitlines(keepends=True) if "catalyst_factor: None" in line]
    assert len(guard) == 1
    unguarded = tmp_path / SCRIPT.name
    unguarded.write_text(source.replace(guard[0], ""), encoding="utf-8")
    shutil.copy(f"{SCRIPT}.lock", f"{unguarded}.lock")
    plain = export(json.dumps([SIGNAL]), script=unguarded)
    with_factor = export(json.dumps([SIGNAL | {"catalyst_factor": CATALYST}]), script=unguarded)
    assert plain.returncode == 0, plain.stderr
    assert plain.stdout == export(json.dumps([SIGNAL])).stdout
    assert with_factor.returncode == 0, with_factor.stderr
    assert json.loads(with_factor.stdout)["ranked_count"] == 1
    assert with_factor.stdout != plain.stdout


def test_export_treats_null_catalyst_factor_as_no_factor() -> None:
    # Only a factor object is refused. An explicit null carries no factor, like an omitted key.
    omitted = export(json.dumps([SIGNAL]))
    explicit_null = export(json.dumps([SIGNAL | {"catalyst_factor": None}]))
    assert omitted.returncode == 0, omitted.stderr
    assert explicit_null.returncode == 0, explicit_null.stderr
    assert explicit_null.stdout == omitted.stdout


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("as_of_ns", str(WALL)),
        ("as_of_ns", float(WALL)),
        ("as_of_ns", True),
        ("sec_accepted_ns", str(WALL)),
        ("sec_accepted_ns", float(WALL)),
        ("sec_accepted_ns", True),
        ("hold_days_estimate", "5"),
        ("hold_days_estimate", 5.0),
        ("hold_days_estimate", True),
        ("unprotected_shares_count", "0"),
        ("unprotected_shares_count", 0.0),
        ("unprotected_shares_count", False),
    ],
)
def test_export_requires_json_integers_for_integer_fields(field: str, value: object) -> None:
    # Lax validation would coerce each of these to an integer instead of refusing it.
    result = export(json.dumps([SIGNAL, SIGNAL | {field: value}]))
    assert result.returncode != 0 and not result.stdout
    assert f"1.{field} Input should be a valid integer" in result.stderr.splitlines()


@pytest.mark.parametrize("ports", [None, "1"])
def test_export_requires_zero_broker_ports(ports: str | None) -> None:
    result = export(json.dumps([SIGNAL]), ports)
    assert result.returncode != 0 and not result.stdout
    assert "MAC_BROKER_PORTS" in result.stderr


@pytest.mark.parametrize("ports", [None, "1"])
@pytest.mark.parametrize("cutoff", BAD_ENV_CUTOFFS)
def test_export_checks_broker_ports_before_noesis_runs(ports: str | None, cutoff: str) -> None:
    # If any Noesis module were imported before the port check, its error would replace the refusal.
    result = export(json.dumps([SIGNAL]), ports, {"TIER0_PREWALL_CUTOFF": cutoff})
    assert result.returncode != 0 and not result.stdout
    assert REFUSAL in result.stderr.splitlines()
    assert "Traceback" not in result.stderr and cutoff not in result.stderr


@pytest.mark.parametrize("cutoff", BAD_ENV_CUTOFFS)
def test_export_fails_closed_on_invalid_environment_cutoff(cutoff: str) -> None:
    # Control for the test above: with zero ports, the same values do abort the Noesis import.
    result = export(json.dumps([SIGNAL]), extra_env={"TIER0_PREWALL_CUTOFF": cutoff})
    assert result.returncode != 0 and not result.stdout
    assert cutoff in result.stderr and REFUSAL not in result.stderr
