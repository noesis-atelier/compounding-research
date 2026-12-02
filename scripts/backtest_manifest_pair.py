"""Internal paired FIT + HOLDOUT cross-manifest evaluator (ADR-0011:53)."""

from __future__ import annotations

from typing import Any

try:
    import scripts.backtest_manifest_schema as sm
    import scripts.backtest_manifest_types as tm
except ModuleNotFoundError:  # pragma: no cover - direct script execution
    import backtest_manifest_schema as sm
    import backtest_manifest_types as tm

__all__: list[str] = []
_DISJOINT_ERRORS = frozenset(
    (
        "holdout_interval_not_preregistered_in_fit",
        "holdout_interval_not_disjoint_prewall",
        "holdout_fit_split_mismatch",
        "holdout_split_differs_from_fit_prereg",
        "holdout_split_dates_mismatch",
        "holdout_start_ns_mismatch_config",
        "holdout_end_ns_mismatch_config",
        "holdout_cell_missing_start_timestamps",
        "holdout_cell_timestamps_not_disjoint",
        "holdout_cell_dates_not_disjoint",
    )
)


def _manifest_pair_errors(
    fm: sm.BacktestManifest,
    fit_sha: str,
    hm: sm.BacktestManifest,
    hold_v: dict[str, Any],
    cfg: tm.ConsumerConfig,
) -> list[str]:
    fsp, hsp = fm.split_config, hm.split_config
    errs: list[str] = []
    if hm.parent_manifest_sha256 != fit_sha:
        errs.append("holdout_parent_manifest_sha256_mismatch")
    if hm.prereg_sha256 != fm.prereg_sha256:
        errs.append("holdout_prereg_sha256_mismatch")
    if hm.study_id != fm.study_id:
        errs.append("holdout_study_id_mismatch")
    if hm.risk_kernel_sha256 != fm.risk_kernel_sha256:
        errs.append("holdout_risk_kernel_sha256_mismatch")
    if hm.cost_table_sha256 != fm.cost_table_sha256:
        errs.append("holdout_cost_table_sha256_mismatch")
    if {c.cell_id for c in hm.cells} != {c.cell_id for c in fm.cells}:
        errs.append("holdout_cell_set_mismatch")
    if set(hm.registered_cell_ids or ()) != set(fm.registered_cell_ids or ()):
        errs.append("holdout_registered_cell_ids_mismatch")
    if hold_v["ineligibility_reasons"]:
        errs.append("holdout_manifest_ineligible")
    fit_has_h = fsp.holdout_start_ns is not None and fsp.holdout_end_ns is not None
    if not fit_has_h:
        errs.append("holdout_interval_not_preregistered_in_fit")
    hs, he = hsp.holdout_start_ns, hsp.holdout_end_ns
    eff_wall = min(
        tm.PREWALL_WALL_NS,
        cfg.expected_wall_ns if cfg.expected_wall_ns is not None else tm.PREWALL_WALL_NS,
    )
    if hs is None or he is None or not (fsp.fit_end_ns < hs <= he <= eff_wall):
        errs.append("holdout_interval_not_disjoint_prewall")
    if hsp.fit_start_ns != fsp.fit_start_ns or hsp.fit_end_ns != fsp.fit_end_ns:
        errs.append("holdout_fit_split_mismatch")
    if fit_has_h and (hs != fsp.holdout_start_ns or he != fsp.holdout_end_ns):
        errs.append("holdout_split_differs_from_fit_prereg")
    if (
        fsp.holdout_start_date is not None and hsp.holdout_start_date != fsp.holdout_start_date
    ) or (fsp.holdout_end_date is not None and hsp.holdout_end_date != fsp.holdout_end_date):
        errs.append("holdout_split_dates_mismatch")
    if cfg.expected_holdout_start_ns is not None and hs != cfg.expected_holdout_start_ns:
        errs.append("holdout_start_ns_mismatch_config")
    if cfg.expected_holdout_end_ns is not None and he != cfg.expected_holdout_end_ns:
        errs.append("holdout_end_ns_mismatch_config")
    return errs


def _cell_pair_errors(
    fc: sm.CellEvidence,
    hc: sm.CellEvidence | None,
    hv: dict[str, Any] | None,
    hs: int | None,
    he: int | None,
    latest_fit_ns: int,
    base_errs: list[str],
) -> list[str]:
    errs = list(base_errs)
    if hc is None or hv is None:
        errs.append("missing_cell_in_holdout_manifest")
        return errs
    if fc.truth_definition_sha256 is None or hc.truth_definition_sha256 is None:
        errs.append("missing_truth_definition_sha256")
    if (
        hc.definition_id != fc.definition_id
        or hc.definition_source_sha256 != fc.definition_source_sha256
        or hc.definition_params_sha256 != fc.definition_params_sha256
        or hc.truth_definition_id != fc.truth_definition_id
        or hc.truth_definition_sha256 != fc.truth_definition_sha256
        or hc.bar_source != fc.bar_source
        or hc.kind != fc.kind
        or hc.direction != fc.direction
        or hc.trigger_timeframe != fc.trigger_timeframe
    ):
        errs.append("holdout_cell_identity_mismatch")
    fec, hec = fc.early_entry_control, hc.early_entry_control
    if (fec is not None and fec.status == "COMPUTED") or (
        hec is not None and hec.status == "COMPUTED"
    ):
        same_delay = (
            fec is not None
            and hec is not None
            and fec.status == hec.status == "COMPUTED"
            and fec.delay_bars == hec.delay_bars
            and fec.delay_seconds == hec.delay_seconds
        )
        if not same_delay:
            errs.append("holdout_cell_delay_mismatch")
    if hc.min_input_ts_ns is None or hc.min_label_start_ns is None:
        errs.append("holdout_cell_missing_start_timestamps")
    else:
        order_ok = (
            hs is not None
            and he is not None
            and hs <= hc.min_input_ts_ns <= hc.max_input_ts_ns <= he
            and hs <= hc.min_label_start_ns <= hc.max_label_end_ns <= he
            and (fc.min_input_ts_ns is None or fc.min_input_ts_ns <= fc.max_input_ts_ns)
            and (fc.min_label_start_ns is None or fc.min_label_start_ns <= fc.max_label_end_ns)
        )
        hold_min_ns = min(hc.min_input_ts_ns, hc.min_label_start_ns)
        if not order_ok or hold_min_ns <= latest_fit_ns:
            errs.append("holdout_cell_timestamps_not_disjoint")
    if None in (
        fc.source_end_date,
        fc.label_end_date,
        hc.source_start_date,
        hc.label_start_date,
    ) or max(str(fc.source_end_date), str(fc.label_end_date)) >= min(
        str(hc.source_start_date), str(hc.label_start_date)
    ):
        errs.append("holdout_cell_dates_not_disjoint")
    if not hv["cell_admitted"] or hv["holdout"]["status"] != tm.PASS.value:
        errs.append("holdout_cell_not_admitted")
    if hv["early_entry"]["status"] != tm.PASS.value:
        errs.append("holdout_early_entry_not_passed")
    return errs


def _evaluate_paired_verdict(
    fm: sm.BacktestManifest,
    fit_v: dict[str, Any],
    fit_sha: str,
    hm: sm.BacktestManifest,
    hold_v: dict[str, Any],
    hold_sha: str,
    cfg: tm.ConsumerConfig,
) -> dict[str, Any]:
    if fm.window != "FIT" or hm.window != "HOLDOUT":
        raise tm.ManifestRejectionError(
            "Paired verification requires window=FIT and window=HOLDOUT."
        )
    m_errs = _manifest_pair_errors(fm, fit_sha, hm, hold_v, cfg)
    f_cells = {c.cell_id: c for c in fm.cells}
    latest_fit_ns = max(max(c.max_input_ts_ns, c.max_label_end_ns) for c in fm.cells)
    h_cells = {c.cell_id: c for c in hm.cells}
    hv_cells = {c["cell_id"]: c for c in hold_v["cells"]}
    hs, he = hm.split_config.holdout_start_ns, hm.split_config.holdout_end_ns

    paired_cells: list[dict[str, Any]] = []
    for fv in fit_v["cells"]:
        cid = fv["cell_id"]
        hv = hv_cells.get(cid)
        hc = h_cells.get(cid)
        c_errs = _cell_pair_errors(f_cells[cid], hc, hv, hs, he, latest_fit_ns, m_errs)
        fit_pit_ok = fv["gates"]["pit_causal_wall_2026_10_15"]["status"] == tm.PASS.value
        hold_pit_ok = (
            hv is not None and hv["gates"]["pit_causal_wall_2026_10_15"]["status"] == tm.PASS.value
        )
        if not fit_pit_ok:
            c_errs.append("fit_pit_not_passed")
        if hv is not None and not hold_pit_ok:
            c_errs.append("holdout_pit_not_passed")
        dp_ok = (
            hv is not None
            and bool(hv["holdout"].get("disjoint_prewall"))
            and fit_pit_ok
            and hold_pit_ok
            and not (set(c_errs) & _DISJOINT_ERRORS)
        )
        cell_pair_ok = (not c_errs) and dp_ok
        cell_paired_passed = (
            cell_pair_ok and fv["cell_admitted"] and fv["early_entry"]["status"] == tm.PASS.value
        )
        cell_out = dict(fv)
        cell_out["holdout"] = {
            **(hv["holdout"] if hv is not None else fv["holdout"]),
            "status": tm.PASS.value if cell_pair_ok else tm.FAIL.value,
            "disjoint_prewall": dp_ok,
            "paired_verified": cell_pair_ok,
            "holdout_manifest_sha256": hold_sha,
            "observed_min_ts_ns": (
                min(hc.min_input_ts_ns, hc.min_label_start_ns)
                if hc and hc.min_input_ts_ns is not None and hc.min_label_start_ns is not None
                else None
            ),
            "pair_errors": c_errs,
            "holdout_gates": hv["gates"] if hv is not None else None,
        }
        cell_out["paired_admission_passed"] = cell_paired_passed
        cell_out["fit_keep_verified"] = False
        cell_out["export_eligible"] = False
        paired_cells.append(cell_out)

    paired_ok = (not m_errs) and all(c["holdout"]["paired_verified"] for c in paired_cells)
    overall_admitted = fit_v["overall_admitted"] and hold_v["overall_admitted"] and paired_ok
    paired_admission_passed = overall_admitted and all(
        c["paired_admission_passed"] for c in paired_cells
    )
    export_blocks = list(m_errs)
    if not paired_admission_passed and not export_blocks:
        export_blocks.append("cell_paired_admission_failed")
    export_blocks.append("fit_keep_not_verified_in_s3_advisory_mode")
    return {
        **fit_v,
        "holdout_manifest_sha256": hold_sha,
        "paired_holdout_verified": paired_ok,
        "paired_admission_passed": paired_admission_passed,
        "fit_keep_verified": False,
        "window": "FIT+HOLDOUT",
        "fit_overall_admitted": fit_v["overall_admitted"],
        "holdout_overall_admitted": hold_v["overall_admitted"],
        "overall_admitted": overall_admitted,
        "export_eligible": False,
        "ineligibility_reasons": sorted(
            set(fit_v["ineligibility_reasons"]) | set(hold_v["ineligibility_reasons"])
        ),
        "export_block_reasons": export_blocks,
        "cells": paired_cells,
    }
