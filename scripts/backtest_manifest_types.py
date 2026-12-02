"""Shared bounded types, immutable caps, consumer config, and stricter-wins helpers."""

from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import UTC, date, datetime
from decimal import Decimal, DecimalException
from types import MappingProxyType
from typing import Annotated, Any, Literal

import pydantic as pd

from sota_convergence.contracts import GateStatus

PREWALL_CUTOFF_DATE = "2026-10-15"
PREWALL_WALL_NS = 1_792_108_799_999_999_999
HOLDOUT_MIN_MEAN_BPS_2X = 0.0
MAX_MANIFEST_BYTES = 16 * 1024 * 1024
VERDICT_SCHEMA_VERSION = "compounding.backtest-verdict.v1"
IMMUTABLE_MAX_STOP_FRAC = 0.02
IMMUTABLE_MAX_DRAWDOWN_ABS_PCT = 1.50
MAX_GROUPS = 64
MAX_CELLS = 10_000
MAX_TRIALS = 1_000_000_000
MAX_NS = 9_999_999_999_999_999_999
MAX_STAT_ABS = 1e12
_DATE_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")

PASS, FAIL, DISCARD = GateStatus.PASS, GateStatus.FAIL, GateStatus.DISCARD_INSUFFICIENT_EVIDENCE


def ns_to_utc_date(ts_ns: int) -> date:
    return datetime.fromtimestamp(ts_ns // 1_000_000_000, tz=UTC).date()


def _iso_date(value: str) -> str:
    if not _DATE_RE.fullmatch(value):
        raise ValueError("Date must be canonical YYYY-MM-DD")
    date.fromisoformat(value)
    return value


def _non_empty(value: str) -> str:
    if (
        not value.strip()
        or len(value) > 256
        or any(bad in value for bad in ("/", "\\", "..", "\x00"))
    ):
        raise ValueError("Identifier must be non-empty, <= 256 chars, and free of path separators")
    return value


def _stop_dist(value: str | float) -> str | float:
    if isinstance(value, str):
        if len(value) > 64:
            raise ValueError("stop_distance string exceeds 64 chars")
        try:
            dec = Decimal(value)
        except DecimalException as exc:
            raise ValueError("stop_distance string must be a finite Decimal") from exc
        if not dec.is_finite() or dec < 0 or dec > Decimal("1000000000"):
            raise ValueError("stop_distance string must be finite and within [0, 1e9]")
    elif value < 0 or value > 1e9:
        raise ValueError("stop_distance must be within [0, 1e9]")
    return value


Hex64 = Annotated[str, pd.Field(pattern=r"^[0-9a-f]{64}$")]
Hex40 = Annotated[str, pd.Field(pattern=r"^[0-9a-f]{40}$")]
NonEmpty = Annotated[str, pd.Field(min_length=1, max_length=256), pd.AfterValidator(_non_empty)]
IsoDate = Annotated[str, pd.AfterValidator(_iso_date)]
IsoTs = Annotated[str, pd.AfterValidator(lambda v: (datetime.fromisoformat(v), v)[1])]
StopDist = Annotated[str | float, pd.AfterValidator(_stop_dist)]
NonNegInt = Annotated[int, pd.Field(ge=0, le=MAX_TRIALS)]
PosInt = Annotated[int, pd.Field(ge=1, le=MAX_TRIALS)]
TimestampNs = Annotated[int, pd.Field(ge=1, le=MAX_NS)]
PrewallNs = Annotated[int, pd.Field(ge=1, le=PREWALL_WALL_NS)]
DurationNs = Annotated[int, pd.Field(ge=0, le=MAX_NS)]
BoundedFloat = Annotated[float, pd.Field(ge=-MAX_STAT_ABS, le=MAX_STAT_ABS)]
NonNegFloat = Annotated[float, pd.Field(ge=0.0, le=MAX_STAT_ABS)]
PosFloat = Annotated[float, pd.Field(gt=0.0, le=MAX_STAT_ABS)]
Prob = Annotated[float, pd.Field(ge=0.0, le=1.0)]
OpenProb = Annotated[float, pd.Field(gt=0.0, lt=1.0)]
UpperProb = Annotated[float, pd.Field(gt=0.0, le=1.0)]
_StopMax = Annotated[float, pd.Field(gt=0.0, le=IMMUTABLE_MAX_STOP_FRAC)]
_DdMax = Annotated[float, pd.Field(gt=0.0, le=IMMUTABLE_MAX_DRAWDOWN_ABS_PCT)]


class ManifestRejectionError(ValueError):
    """Fail-closed pre-check, digest, schema, or aggregate-only admission refusal."""


class StrictModel(pd.BaseModel):
    model_config = pd.ConfigDict(
        strict=True, extra="forbid", frozen=True, allow_inf_nan=False, populate_by_name=True
    )


# Paired verdict wire types for the aggregate blocks emitted by sc() and agg().
VerdictStatus = Literal["PASS", "FAIL", "DISCARD_INSUFFICIENT_EVIDENCE"]


class ScoreVerdict(StrictModel):
    status: VerdictStatus
    # Preserve exact integer nanoseconds when a receipt encodes them as JSON integers.
    observed: float | int | None
    effective_threshold: float | int | None
    threshold_source: str
    notes: str


class GateResult(ScoreVerdict):
    gate_id: str
    subchecks: dict[str, ScoreVerdict] = pd.Field(min_length=1)


class PairedHoldout(ScoreVerdict):
    observed_min_ts_ns: TimestampNs | None
    disjoint_prewall: bool
    paired_verified: bool
    holdout_manifest_sha256: Hex64
    pair_errors: list[str]
    holdout_gates: dict[str, GateResult] | None


class StressVerdict(StrictModel):
    status: VerdictStatus | Literal["UNAVAILABLE_NO_FIT_VINTAGE"]
    judged: bool
    notes: str


class RatchetScores(StrictModel):
    baseline_score: float
    candidate_score: float
    metric: Literal["early_entry_control.early_oos_mean_bps_2x_vs_control_mean_bps_2x"]
    comparator: Literal[">"]


class AdvisoryFlags(StrictModel):
    fit_keep_verified: bool
    export_eligible: bool
    paired_admission_passed: bool


class EarlyEntryVerdict(ScoreVerdict):
    early_oos_mean_bps_2x: BoundedFloat | None = None
    control_mean_bps_2x: BoundedFloat | None = None


class PairedCell(AdvisoryFlags):
    cell_id: NonEmpty
    definition_id: NonEmpty
    definition_source_sha256: Hex64
    definition_params_sha256: Hex64
    kind: Literal["IGNITION", "REVERSAL"]
    direction: Literal["LONG", "SHORT", "COMBINED"]
    trigger_timeframe: NonEmpty
    gates: dict[str, GateResult]
    unknown_producer_gates: dict[str, bool]
    early_entry: EarlyEntryVerdict
    vol_gating_ablation: ScoreVerdict
    stress_regimes: StressVerdict
    holdout: PairedHoldout
    ratchet_scores: RatchetScores | None
    cell_admitted: bool


def _freeze_map(v: Mapping[str, Any]) -> Mapping[str, Any]:
    return MappingProxyType(dict(v))


def _empty_map() -> Mapping[str, Any]:
    return MappingProxyType({})


_Kind = Literal["IGNITION", "REVERSAL"]
_Dir = Literal["LONG", "SHORT", "COMBINED"]
CellBinding = tuple[NonEmpty, Hex64, Hex64, NonEmpty, _Kind, _Dir]
_FM = (pd.AfterValidator(_freeze_map), pd.PlainSerializer(dict))
_FrozenBindings = Annotated[Mapping[NonEmpty, CellBinding], *_FM]
_FrozenUnused = Annotated[Mapping[str, tuple[str, ...]], *_FM]


class ConsumerConfig(StrictModel):
    _prereg_enforced: bool = pd.PrivateAttr(default=False)
    expected_prereg_sha256: Hex64 | None = None
    expected_study_id: NonEmpty | None = None
    expected_git_commit: Hex40 | None = None
    expected_catalog_snapshot_sha256: Hex64 | None = None
    expected_risk_kernel_sha256: Hex64 | None = None
    expected_cell_ids: tuple[NonEmpty, ...] = pd.Field(default=(), max_length=MAX_CELLS)
    expected_cell_bindings: _FrozenBindings = pd.Field(default_factory=_empty_map)
    expected_fit_start_ns: TimestampNs | None = None
    expected_fit_end_ns: TimestampNs | None = None
    expected_holdout_start_ns: TimestampNs | None = None
    expected_holdout_end_ns: TimestampNs | None = None
    expected_wall_ns: PrewallNs | None = None
    expected_reconciled_trials: PosInt | None = pd.Field(
        default=None,
        validation_alias=pd.AliasChoices("expected_reconciled_trials", "expected_trials"),
    )
    prereg_unused_inputs: _FrozenUnused = pd.Field(default_factory=_empty_map)
    n_trials_floor: PosInt = 172
    cpcv_min_samples: Annotated[int, pd.Field(ge=16, le=MAX_TRIALS)] = 16
    cpcv_min_oos_paths: PosInt = 16
    cpcv_min_samples_scope: NonEmpty = "total_input_trades"
    cpcv_p05_min_bps: BoundedFloat = 0.0
    dsr_min: Prob = 0.95
    pbo_max: UpperProb = 0.50
    sr_trials_std_min: NonNegFloat = 0.05
    spa_alpha: OpenProb = 0.05
    hac_t_min: NonNegFloat = 3.0
    doubleml_ate_min: BoundedFloat = 0.0
    doubleml_p_max: OpenProb = 0.05
    mapie_min_coverage: Prob = 0.90
    cost_bps_per_side_1x_min: NonNegFloat = 4.0
    min_mean_bps_2x: BoundedFloat = 0.0
    l1_coverage_min: Prob = 0.95
    short_borrow_bps_min: NonNegFloat = 0.0
    rule612_stop_frac_max: _StopMax = IMMUTABLE_MAX_STOP_FRAC
    session_drawdown_abs_max_pct: _DdMax = IMMUTABLE_MAX_DRAWDOWN_ABS_PCT
    control_entry_delay_bars: PosInt | None = None
    control_entry_delay_seconds: PosInt | None = None
    early_entry_hac_t_min: NonNegFloat = 2.0
    require_early_entry: bool = True
    require_vol_gating_ablation: bool = True
    stress_min_mean_bps_2x: BoundedFloat = 0.0
    holdout_min_trades: PosInt = 16
    holdout_min_mean_bps_2x: BoundedFloat = HOLDOUT_MIN_MEAN_BPS_2X

    def model_copy(self, **kw: Any) -> ConsumerConfig:
        cp = super().model_copy(**kw)
        cp._prereg_enforced = False
        return cp


def _rbound(c: float, p: float | None, gt: bool) -> tuple[float, str, bool]:
    if p is None:
        return float(c), "missing_producer_threshold", False
    if (c > p) if gt else (c < p):
        return float(c), "consumer", True
    return (
        (float(p), "producer", True) if ((p > c) if gt else (p < c)) else (float(c), "both", True)
    )


def rmin(consumer: float, producer: float | None) -> tuple[float, str, bool]:
    return _rbound(consumer, producer, True)


def rmax(consumer: float, producer: float | None) -> tuple[float, str, bool]:
    return _rbound(consumer, producer, False)


def sc(st: GateStatus, obs: float | None, thr: float | None, src: str, note: str) -> dict[str, Any]:
    d = {"status": st.value, "observed": obs, "effective_threshold": thr}
    return d | {"threshold_source": src, "notes": note}


def chk(ok: bool, obs: float | None, thr: float | None, src: str, note: str) -> dict[str, Any]:
    return sc(PASS if ok else FAIL, obs, thr, src, note)


def chk_req(
    ok: bool, prod_ok: bool, obs: float | None, thr: float | None, src: str, note: str
) -> dict[str, Any]:
    if not ok:
        return sc(FAIL, obs, thr, src, note)
    nt = note if prod_ok else f"Missing producer threshold ({note})"
    return sc(PASS if prod_ok else DISCARD, obs, thr, src, nt)


def agg(gid: str, cks: dict[str, dict[str, Any]], pg: dict[str, bool], pri: str) -> dict[str, Any]:
    fails = [k for k, v in cks.items() if v["status"] == FAIL.value]
    discs = [k for k, v in cks.items() if v["status"] == DISCARD.value]
    if fails:
        gov, st, note = cks[fails[0]], FAIL, "; ".join(f"{k}: {cks[k]['notes']}" for k in fails)
    elif discs:
        gov, st, note = cks[discs[0]], DISCARD, "; ".join(f"{k}: {cks[k]['notes']}" for k in discs)
    elif pg.get(gid) is False:
        gov, st, note = cks[pri], DISCARD, f"Producer vetoed {gid}."
    else:
        gov, st, note = cks[pri], PASS, "All criteria satisfied."
    d = {"gate_id": gid, "status": st.value, "observed": gov["observed"], "notes": note}
    e = {
        "effective_threshold": gov["effective_threshold"],
        "threshold_source": gov["threshold_source"],
    }
    return d | e | {"subchecks": cks}


_FRK_1 = ("bars", "rows", "ohlcv", "ticks", "trades", "candles", "quotes", "filings")
_FRK_2 = ("market_rows", "trade_rows", "bar_rows", "order_book", "l1_quotes", "l2_book")
FORBIDDEN_ROW_KEYS = frozenset((*_FRK_1, *_FRK_2, "sec_filings", "return_series", "returns"))
_R1 = (("o", "h", "l", "c"), ("open", "high", "low", "close"), ("symbol", "t_ns"))
_R2 = (("symbol", "price", "size"), ("symbol", "sec_accepted_ns"), ("symbol", "bar_date"))
RAW_ROW_SIGNATURES = tuple(frozenset(s) for s in (*_R1, *_R2))
