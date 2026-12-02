"""Strict offline Pydantic v2 wire schema for ADR-0011 backtest manifests."""

from __future__ import annotations

import re
from datetime import date, datetime
from decimal import Decimal, DecimalException
from typing import Annotated, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

PREWALL_CUTOFF_DATE = "2026-10-15"
PREWALL_WALL_NS = 1_792_108_799_999_999_999
MAX_MANIFEST_BYTES = 16 * 1024 * 1024
VERDICT_SCHEMA_VERSION = "compounding.backtest-verdict.v1"
_DATE_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")


def _iso_date(value: str) -> str:
    if not _DATE_RE.fullmatch(value):
        raise ValueError("Date must be canonical YYYY-MM-DD")
    date.fromisoformat(value)
    return value


def _stop_dist(value: str | float) -> str | float:
    if isinstance(value, str):
        try:
            dec = Decimal(value)
        except DecimalException as exc:
            raise ValueError("stop_distance string must be a finite Decimal") from exc
        if not dec.is_finite() or dec < 0:
            raise ValueError("stop_distance string must be finite and >= 0")
    elif value < 0:
        raise ValueError("stop_distance must be >= 0")
    return value


Hex64 = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
Hex40 = Annotated[str, Field(pattern=r"^[0-9a-f]{40}$")]
NonEmpty = Annotated[str, Field(min_length=1)]
IsoDate = Annotated[str, AfterValidator(_iso_date)]
IsoTs = Annotated[str, AfterValidator(lambda v: (datetime.fromisoformat(v), v)[1])]
StopDist = Annotated[str | float, AfterValidator(_stop_dist)]
NonNegInt = Annotated[int, Field(ge=0)]
PosInt = Annotated[int, Field(gt=0)]
NonNegFloat = Annotated[float, Field(ge=0)]
PosFloat = Annotated[float, Field(gt=0)]
Prob = Annotated[float, Field(ge=0, le=1)]
OpenProb = Annotated[float, Field(gt=0, lt=1)]
UpperProb = Annotated[float, Field(gt=0, le=1)]


class ManifestRejectionError(ValueError):
    """Fail-closed pre-check, digest, schema, or aggregate-only admission refusal."""


class StrictModel(BaseModel):
    model_config = ConfigDict(
        strict=True, extra="forbid", frozen=True, allow_inf_nan=False, populate_by_name=True
    )


class CausalityCounts(StrictModel):
    eligible: NonNegInt
    checked: NonNegInt
    violations: NonNegInt


class CausalityAudit(StrictModel):
    bar_close: CausalityCounts | None = None
    finra_t1_lag: CausalityCounts | None = None
    sec_acceptance: CausalityCounts | None = None


class SplitConfig(StrictModel):
    n_groups: Annotated[int, Field(ge=2)]
    n_test_groups: PosInt
    purge_observations: NonNegInt
    embargo_observations: NonNegInt
    fit_start_ns: PosInt
    fit_end_ns: PosInt
    holdout_start_ns: PosInt | None = None
    holdout_end_ns: PosInt | None = None
    wall_ns: PosInt

    @model_validator(mode="after")
    def _validate_bounds(self) -> SplitConfig:
        if self.n_test_groups >= self.n_groups or self.fit_start_ns >= self.fit_end_ns:
            raise ValueError("Invalid CPCV group counts or fit window bounds")
        if (self.holdout_start_ns is None) != (self.holdout_end_ns is None):
            raise ValueError("holdout_start_ns and holdout_end_ns must both be set or both null")
        return self


class CostTierEvidence(StrictModel):
    cost_multiplier: PosFloat
    cost_bps_per_side: NonNegFloat
    cost_bps_round_trip: NonNegFloat
    n_trades: NonNegInt
    mean_bps: float
    cpcv_oos_mean_bps: float
    cpcv_splits: NonNegInt
    cpcv_oos_paths: NonNegInt
    cpcv_min_samples: NonNegInt | None = None
    cpcv_min_samples_scope: str | None = None
    cpcv_oos_splits_min_bps: float
    cpcv_oos_splits_p05_bps: float
    cpcv_oos_splits_median_bps: float
    embargo_min_ns: NonNegInt | None = None
    label_horizon_ns: NonNegInt | None = None
    refit_per_fold: bool | None = None
    params_fitted: bool = True
    dsr: float | None = None
    pbo: float | None = None
    min_trl: PosFloat | None = None
    min_trl_unit: str | None = None
    track_length: NonNegInt | None = None
    sharpe: float | None = None
    sharpe_unit: str | None = None
    sr_trials_std: NonNegFloat | None = None
    dsr_trial_variance_source: str | None = None
    hac_t: float | None = None
    hac_t_raw: float | None = None
    hlz_t_hurdle: NonNegFloat | None = None
    hac_lags: int | None = None
    spa_p: float | None = None
    spa_p_upper: float | None = None
    spa_n_models: PosInt | None = None
    absent_raw_gate1: bool = False
    queue_model: str | None = None
    l1_coverage: float | None = None
    borrow_cost_bps: float | None = None
    locate_model: str | None = None
    stop_distance: StopDist | None = None
    stop_distance_unit: str | None = None
    stop_frac: float | None = None
    max_session_drawdown_pct: float | None = None
    rule612_quantized: bool | None = None


class DoubleMlEvidence(StrictModel):
    ate: float
    p_value: float
    ci_lower: float | None = None


class MapieEvidence(StrictModel):
    empirical_coverage: float
    target_coverage: float


class HansenSpaHacEvidence(StrictModel):
    doubleml: DoubleMlEvidence | None = None
    mapie: MapieEvidence | None = None


class ShadowBlock(StrictModel):
    harmful_shift_detected: bool = False
    mapie: MapieEvidence | None = None


class EarlyEntryControl(StrictModel):
    status: Literal["COMPUTED", "NOT_COMPUTED"]
    delay_bars: PosInt | None = None
    control_mean_bps_2x: float | None = None
    edge_vs_control_hac_t: float | None = None
    trigger_precision: float | None = None


class VolGatingAblation(StrictModel):
    status: Literal["COMPUTED", "NOT_COMPUTED"]
    vol_surface_arbitrage_free: bool | None = None
    baseline_brier: float | None = None
    gated_brier: float | None = None
    baseline_crps: float | None = None
    gated_crps: float | None = None


class StressRegimes(StrictModel):
    status: Literal["COMPUTED", "UNAVAILABLE_NO_FIT_VINTAGE"]
    vixcls_ge_30_mean_bps_2x: float | None = None
    bamlh0a0hym2_ge_6_mean_bps_2x: float | None = None


class HoldoutEvidence(StrictModel):
    prereg_sha256: Hex64
    start_ns: PosInt
    end_ns: PosInt
    n_trades: NonNegInt
    mean_bps_2x: float
    holdout_manifest_sha256: Hex64 | None = None


class JointSpaTier(StrictModel):
    spa_n_models: PosInt
    cell_ids: list[NonEmpty] = Field(min_length=1)
    spa_panel_unit: NonEmpty
    spa_n_dates: PosInt
    spa_p_consistent: float
    spa_p_upper: float
    spa_alpha: OpenProb


class JointSpaByTier(StrictModel):
    tier_1x: JointSpaTier = Field(alias="1x")
    tier_2x: JointSpaTier = Field(alias="2x")


class ProducerThresholds(StrictModel):
    cpcv_min_samples: PosInt | None = None
    cpcv_min_oos_paths: PosInt | None = None
    dsr_min: Prob | None = None
    pbo_max: UpperProb | None = None
    spa_alpha: OpenProb | None = None
    hac_t_min: NonNegFloat | None = None
    cost_bps_per_side_1x_min: NonNegFloat | None = None
    l1_coverage_min: Prob | None = None
    rule612_stop_frac_max: UpperProb | None = None
    session_drawdown_abs_max_pct: PosFloat | None = None
    doubleml_p_max: OpenProb | None = None
    mapie_min_coverage: Prob | None = None


class CellEvidence(StrictModel):
    cell_id: NonEmpty
    definition_id: NonEmpty
    definition_source_sha256: Hex64
    definition_params_sha256: Hex64
    truth_definition_id: str | None = None
    truth_definition_sha256: Hex64 | None = None
    kind: Literal["IGNITION", "REVERSAL"]
    direction: Literal["LONG", "SHORT", "COMBINED"]
    trigger_timeframe: NonEmpty
    bar_source: NonEmpty
    all_triggers_scored: bool
    min_input_ts_ns: PosInt | None = None
    max_input_ts_ns: PosInt
    max_label_end_ns: PosInt
    source_end_date: IsoDate | None = None
    label_end_date: IsoDate | None = None
    causality: CausalityAudit | None = None
    tier_1x: CostTierEvidence = Field(alias="1x")
    tier_2x: CostTierEvidence = Field(alias="2x")
    hansen_spa_and_newey_west_hac: HansenSpaHacEvidence | None = None
    early_entry_control: EarlyEntryControl | None = None
    vol_gating_ablation: VolGatingAblation | None = None
    stress_regimes: StressRegimes | None = None
    holdout: HoldoutEvidence | None = None
    producer_gates: dict[str, bool] = Field(default_factory=dict)


class BacktestManifest(StrictModel):
    schema_version: Literal[
        "tier0.unified-sota-backtest-manifest.v1", "tier0.unified-sota-backtest-manifest.v2"
    ]
    compounding_run_id: NonEmpty
    study_id: NonEmpty
    generated_at_utc: IsoTs
    git_commit: Hex40
    prereg_sha256: Hex64
    dataset_digest: Hex64
    catalog_snapshot_sha256: Hex64 | None = None
    risk_kernel_sha256: Hex64
    cost_table_sha256: Hex64
    split_config: SplitConfig
    n_trials_cumulative: PosInt
    window: Literal["FIT", "HOLDOUT"]
    synthetic: bool
    promotion_eligible: bool
    live_execution_enabled: bool
    broker_ports_open: NonNegInt
    harmful_shift_detected: bool = False
    shadow: ShadowBlock | None = None
    holdout_rows_accessed: NonNegInt
    parent_manifest_sha256: Hex64 | None = None
    universe_selected_at_ns: PosInt | None = None
    thresholds: ProducerThresholds | None = None
    joint_spa: JointSpaByTier | None = None
    cells: list[CellEvidence] = Field(min_length=1)

    @model_validator(mode="after")
    def _validate_manifest_invariants(self) -> BacktestManifest:
        if len({c.cell_id for c in self.cells}) != len(self.cells):
            raise ValueError("Duplicate cell_id values are forbidden")
        if self.window == "HOLDOUT" and self.parent_manifest_sha256 is None:
            raise ValueError("HOLDOUT manifest requires parent_manifest_sha256")
        return self
