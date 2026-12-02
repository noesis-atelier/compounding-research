"""Strict offline Pydantic v2 wire schema for ADR-0011 backtest manifests."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import AliasChoices, Field, model_validator

try:
    import scripts.backtest_manifest_types as tm
except ModuleNotFoundError:  # pragma: no cover - direct script execution
    import backtest_manifest_types as tm

PREWALL_CUTOFF_DATE = tm.PREWALL_CUTOFF_DATE
PREWALL_WALL_NS = tm.PREWALL_WALL_NS
MAX_MANIFEST_BYTES = tm.MAX_MANIFEST_BYTES
VERDICT_SCHEMA_VERSION = tm.VERDICT_SCHEMA_VERSION
IMMUTABLE_MAX_STOP_FRAC = tm.IMMUTABLE_MAX_STOP_FRAC
IMMUTABLE_MAX_DRAWDOWN_ABS_PCT = tm.IMMUTABLE_MAX_DRAWDOWN_ABS_PCT
ManifestRejectionError = tm.ManifestRejectionError
StrictModel = tm.StrictModel


class CausalityCounts(StrictModel):
    eligible: tm.NonNegInt | None = None
    checked: tm.NonNegInt | None = None
    violations: tm.NonNegInt | None = None


class CausalityAudit(StrictModel):
    bar_close: CausalityCounts | None = None
    finra_t1_lag: CausalityCounts | None = None
    sec_acceptance: CausalityCounts | None = None


class SplitConfig(StrictModel):
    n_groups: Annotated[int, Field(ge=2, le=tm.MAX_GROUPS)]
    n_test_groups: Annotated[int, Field(ge=1, le=tm.MAX_GROUPS)]
    purge_observations: tm.NonNegInt
    embargo_observations: tm.NonNegInt
    fit_start_ns: tm.TimestampNs
    fit_end_ns: tm.TimestampNs
    holdout_start_ns: tm.TimestampNs | None = None
    holdout_end_ns: tm.TimestampNs | None = None
    wall_ns: tm.TimestampNs
    fit_start_date: tm.IsoDate | None = None
    fit_end_date: tm.IsoDate | None = None
    holdout_start_date: tm.IsoDate | None = None
    holdout_end_date: tm.IsoDate | None = None

    @model_validator(mode="after")
    def _validate_bounds(self) -> SplitConfig:
        if self.n_test_groups >= self.n_groups or self.fit_start_ns >= self.fit_end_ns:
            raise ValueError("Invalid CPCV group counts or fit window bounds")
        if (self.holdout_start_ns is None) != (self.holdout_end_ns is None):
            raise ValueError("holdout_start_ns and holdout_end_ns must both be set or both null")
        return self


class CostTierEvidence(StrictModel):
    cost_multiplier: tm.PosFloat
    cost_bps_per_side: tm.NonNegFloat
    cost_bps_round_trip: tm.NonNegFloat
    n_trades: tm.NonNegInt
    mean_bps: tm.BoundedFloat
    cpcv_oos_mean_bps: tm.BoundedFloat
    cpcv_splits: tm.NonNegInt
    cpcv_oos_paths: tm.NonNegInt
    cpcv_min_samples: tm.NonNegInt | None = None
    cpcv_min_samples_scope: str | None = None
    cpcv_oos_splits_min_bps: tm.BoundedFloat
    cpcv_oos_splits_p05_bps: tm.BoundedFloat
    cpcv_oos_splits_median_bps: tm.BoundedFloat
    embargo_min_ns: tm.DurationNs | None = None
    label_horizon_ns: tm.DurationNs | None = None
    refit_per_fold: bool | None = None
    params_fitted: bool = True
    dsr: tm.BoundedFloat | None = None
    pbo: tm.BoundedFloat | None = None
    min_trl: tm.PosFloat | None = None
    min_trl_unit: str | None = None
    track_length: tm.NonNegInt | None = None
    sharpe: tm.BoundedFloat | None = None
    sharpe_unit: str | None = None
    sr_trials_std: tm.NonNegFloat | None = None
    dsr_trial_variance_source: str | None = None
    hac_t: tm.BoundedFloat | None = None
    hac_t_raw: tm.BoundedFloat | None = None
    hlz_t_hurdle: tm.NonNegFloat | None = None
    hac_lags: Annotated[int, Field(ge=-1000, le=tm.MAX_TRIALS)] | None = None
    spa_p: tm.BoundedFloat | None = None
    spa_p_upper: tm.BoundedFloat | None = None
    spa_n_models: tm.PosInt | None = None
    absent_raw_gate1: bool = False
    queue_model: str | None = None
    l1_coverage: tm.BoundedFloat | None = None
    borrow_cost_bps: tm.BoundedFloat | None = None
    locate_model: str | None = None
    entry_price: tm.PosFloat | None = None
    stop_distance: tm.StopDist | None = Field(
        default=None, validation_alias=AliasChoices("stop_distance", "stop_distance_dollars")
    )
    stop_distance_unit: str | None = None
    stop_frac: tm.BoundedFloat | None = None
    max_session_drawdown_pct: tm.BoundedFloat | None = None
    rule612_quantized: bool | None = None


class DoubleMlEvidence(StrictModel):
    ate: tm.BoundedFloat
    p_value: tm.BoundedFloat
    ci_lower: tm.BoundedFloat | None = None


class MapieEvidence(StrictModel):
    empirical_coverage: tm.BoundedFloat
    target_coverage: tm.BoundedFloat


class HansenSpaHacEvidence(StrictModel):
    doubleml: DoubleMlEvidence | None = None
    mapie: MapieEvidence | None = None


class ShadowBlock(StrictModel):
    harmful_shift_detected: bool = False
    mapie: MapieEvidence | None = None


class EarlyEntryControl(StrictModel):
    status: Literal["COMPUTED", "NOT_COMPUTED"]
    delay_bars: tm.NonNegInt | None = Field(
        default=None, validation_alias=AliasChoices("delay_bars", "control_delay_bars")
    )
    delay_seconds: tm.NonNegInt | None = Field(
        default=None, validation_alias=AliasChoices("delay_seconds", "control_delay_seconds")
    )
    early_oos_mean_bps_2x: tm.BoundedFloat | None = None
    control_mean_bps_2x: tm.BoundedFloat | None = None
    edge_vs_control_hac_t: tm.BoundedFloat | None = None
    trigger_precision: tm.BoundedFloat | None = None


class VolGatingAblation(StrictModel):
    status: Literal["COMPUTED", "NOT_COMPUTED"]
    vol_surface_arbitrage_free: bool | None = None
    baseline_brier: tm.BoundedFloat | None = None
    gated_brier: tm.BoundedFloat | None = None
    baseline_crps: tm.BoundedFloat | None = None
    gated_crps: tm.BoundedFloat | None = None
    baseline_log_loss: tm.BoundedFloat | None = None
    gated_log_loss: tm.BoundedFloat | None = None


class StressRegimes(StrictModel):
    status: Literal["COMPUTED", "UNAVAILABLE_NO_FIT_VINTAGE"]
    vixcls_ge_30_mean_bps_2x: tm.BoundedFloat | None = None
    bamlh0a0hym2_ge_6_mean_bps_2x: tm.BoundedFloat | None = None


class HoldoutEvidence(StrictModel):
    prereg_sha256: tm.Hex64
    start_ns: tm.TimestampNs
    end_ns: tm.TimestampNs
    n_trades: tm.NonNegInt
    mean_bps_2x: tm.BoundedFloat
    holdout_manifest_sha256: tm.Hex64 | None = None


class JointSpaTier(StrictModel):
    spa_n_models: tm.PosInt
    cell_ids: list[tm.NonEmpty] = Field(min_length=1, max_length=tm.MAX_CELLS)
    spa_panel_unit: Literal["ET_TRADE_DATE"]
    spa_n_dates: tm.PosInt
    spa_p_consistent: tm.BoundedFloat
    spa_p_upper: tm.BoundedFloat
    spa_alpha: tm.OpenProb


class JointSpaByTier(StrictModel):
    tier_1x: JointSpaTier = Field(alias="1x")
    tier_2x: JointSpaTier = Field(alias="2x")


class ProducerThresholds(StrictModel):
    cpcv_min_samples: tm.PosInt | None = None
    cpcv_min_oos_paths: tm.PosInt | None = None
    dsr_min: tm.Prob | None = None
    pbo_max: tm.UpperProb | None = None
    spa_alpha: tm.OpenProb | None = None
    hac_t_min: tm.NonNegFloat | None = None
    cost_bps_per_side_1x_min: tm.NonNegFloat | None = None
    l1_coverage_min: tm.Prob | None = None
    rule612_stop_frac_max: tm.UpperProb | None = None
    session_drawdown_abs_max_pct: tm.PosFloat | None = None
    doubleml_p_max: tm.OpenProb | None = None
    mapie_min_coverage: tm.Prob | None = None


class CellEvidence(StrictModel):
    cell_id: tm.NonEmpty
    definition_id: tm.NonEmpty
    definition_source_sha256: tm.Hex64
    definition_params_sha256: tm.Hex64
    truth_definition_id: tm.NonEmpty | None = None
    truth_definition_sha256: tm.Hex64 | None = None
    kind: Literal["IGNITION", "REVERSAL"]
    direction: Literal["LONG", "SHORT", "COMBINED"]
    trigger_timeframe: tm.NonEmpty
    bar_source: tm.NonEmpty
    all_triggers_scored: bool
    min_input_ts_ns: tm.TimestampNs | None = None
    min_label_start_ns: tm.TimestampNs | None = Field(
        default=None, validation_alias=AliasChoices("min_label_start_ns", "label_start_ns")
    )
    max_input_ts_ns: tm.TimestampNs
    max_label_end_ns: tm.TimestampNs
    source_start_date: tm.IsoDate | None = None
    source_end_date: tm.IsoDate | None = None
    label_start_date: tm.IsoDate | None = None
    label_end_date: tm.IsoDate | None = None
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
    compounding_run_id: tm.NonEmpty
    study_id: tm.NonEmpty
    generated_at_utc: tm.IsoTs
    git_commit: tm.Hex40
    prereg_sha256: tm.Hex64
    dataset_digest: tm.Hex64
    catalog_snapshot_sha256: tm.Hex64 | None = None
    risk_kernel_sha256: tm.Hex64
    cost_table_sha256: tm.Hex64
    split_config: SplitConfig
    registered_cell_ids: list[tm.NonEmpty] | None = Field(
        default=None, min_length=1, max_length=tm.MAX_CELLS
    )
    n_trials_cumulative: tm.PosInt
    mlflow_reconciled_trials: tm.PosInt | None = None
    window: Literal["FIT", "HOLDOUT"]
    synthetic: bool
    promotion_eligible: bool
    live_execution_enabled: bool
    broker_ports_open: tm.NonNegInt
    harmful_shift_detected: bool = False
    shadow: ShadowBlock | None = None
    holdout_rows_accessed: tm.NonNegInt
    parent_manifest_sha256: tm.Hex64 | None = Field(
        default=None,
        validation_alias=AliasChoices("parent_manifest_sha256", "parent_fit_manifest_sha256"),
    )
    universe_selected_at_ns: tm.TimestampNs | None = None
    thresholds: ProducerThresholds | None = None
    joint_spa: JointSpaByTier | None = None
    cells: list[CellEvidence] = Field(min_length=1, max_length=tm.MAX_CELLS)

    @model_validator(mode="after")
    def _validate_manifest_invariants(self) -> BacktestManifest:
        if len({c.cell_id for c in self.cells}) != len(self.cells):
            raise ValueError("Duplicate cell_id values are forbidden")
        if self.registered_cell_ids is not None and len(set(self.registered_cell_ids)) != len(
            self.registered_cell_ids
        ):
            raise ValueError("Duplicate registered_cell_ids are forbidden")
        if self.window == "HOLDOUT" and self.parent_manifest_sha256 is None:
            raise ValueError("HOLDOUT manifest requires parent_manifest_sha256")
        return self


class PairedVerdict(tm.AdvisoryFlags):
    schema_version: Literal["compounding.backtest-verdict.v1"]
    manifest_sha256: tm.Hex64
    holdout_manifest_sha256: tm.Hex64
    prereg_sha256: tm.Hex64
    prereg_enforced: bool = False
    compounding_run_id: tm.NonEmpty
    study_id: tm.NonEmpty
    git_commit: tm.Hex40
    n_trials_cumulative: tm.PosInt
    window: Literal["FIT+HOLDOUT"]
    advisory_only: bool
    paired_holdout_verified: bool
    fit_overall_admitted: bool
    holdout_overall_admitted: bool
    overall_admitted: bool
    ineligibility_reasons: list[str]
    export_block_reasons: list[str]
    cells: list[tm.PairedCell] = Field(min_length=1, max_length=tm.MAX_CELLS)
