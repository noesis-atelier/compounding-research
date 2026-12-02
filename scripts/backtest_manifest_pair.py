"""Paired FIT + HOLDOUT cross-manifest export eligibility verifier (ADR-0011:53)."""

from __future__ import annotations

from typing import Any

try:
    import scripts.backtest_manifest_schema as sm
    import scripts.backtest_manifest_types as tm
except ModuleNotFoundError:  # pragma: no cover - direct script execution
    import backtest_manifest_schema as sm
    import backtest_manifest_types as tm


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
    if {c.cell_id for c in hm.cells} != {c.cell_id for c in fm.cells}:
        errs.append("holdout_cell_set_mismatch")
    if set(hm.registered_cell_ids or ()) != set(fm.registered_cell_ids or ()):
        errs.append("holdout_registered_cell_ids_mismatch")
    if hold_v["ineligibility_reasons"]:
        errs.append("holdout_manifest_ineligible")
    hs, he = hsp.holdout_start_ns, hsp.holdout_end_ns
    if hs is None or he is None or not (fsp.fit_end_ns < hs <= he <= tm.PREWALL_WALL_NS):
        errs.append("holdout_interval_not_disjoint_prewall")
    if hsp.fit_start_ns != fsp.fit_start_ns or hsp.fit_end_ns != fsp.fit_end_ns:
        errs.append("holdout_fit_split_mismatch")
    if fsp.holdout_start_ns is not None and (
        hs != fsp.holdout_start_ns or he != fsp.holdout_end_ns
    ):
        errs.append("holdout_split_differs_from_fit_prereg")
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
    base_errs: list[str],
) -> list[str]:
    errs = list(base_errs)
    if hc is None or hv is None:
        errs.append("missing_cell_in_holdout_manifest")
        return errs
    if (
        hc.definition_id != fc.definition_id
        or hc.definition_source_sha256 != fc.definition_source_sha256
        or hc.definition_params_sha256 != fc.definition_params_sha256
        or hc.kind != fc.kind
        or hc.direction != fc.direction
        or hc.trigger_timeframe != fc.trigger_timeframe
    ):
        errs.append("holdout_cell_identity_mismatch")
    if (
        hs is None
        or he is None
        or hc.min_input_ts_ns is None
        or hc.min_input_ts_ns < hs
        or hc.min_input_ts_ns <= max(fc.max_input_ts_ns, fc.max_label_end_ns)
        or max(hc.max_input_ts_ns, hc.max_label_end_ns) > he
    ):
        errs.append("holdout_cell_timestamps_not_disjoint")
    if (
        fc.source_end_date is not None
        and hc.source_start_date is not None
        and hc.source_start_date <= fc.source_end_date
    ) or (
        fc.label_end_date is not None
        and hc.label_start_date is not None
        and hc.label_start_date <= fc.label_end_date
    ):
        errs.append("holdout_cell_dates_not_disjoint")
    if not hv["cell_admitted"] or hv["holdout"]["status"] != tm.PASS.value:
        errs.append("holdout_cell_not_admitted")
    if hv["early_entry"]["status"] != tm.PASS.value:
        errs.append("holdout_early_entry_not_passed")
    return errs


def evaluate_paired_verdict(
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
    h_cells = {c.cell_id: c for c in hm.cells}
    hv_cells = {c["cell_id"]: c for c in hold_v["cells"]}
    hs, he = hm.split_config.holdout_start_ns, hm.split_config.holdout_end_ns

    paired_cells: list[dict[str, Any]] = []
    for fv in fit_v["cells"]:
        cid = fv["cell_id"]
        hv = hv_cells.get(cid)
        c_errs = _cell_pair_errors(f_cells[cid], h_cells.get(cid), hv, hs, he, m_errs)
        cell_pair_ok = not c_errs
        exp_ok = (
            cell_pair_ok and fv["cell_admitted"] and fv["early_entry"]["status"] == tm.PASS.value
        )
        cell_out = dict(fv)
        cell_out["holdout"] = {
            **(hv["holdout"] if hv is not None else fv["holdout"]),
            "status": tm.PASS.value if cell_pair_ok else tm.FAIL.value,
            "paired_verified": cell_pair_ok,
            "holdout_manifest_sha256": hold_sha,
            "pair_errors": c_errs,
            "holdout_gates": hv["gates"] if hv is not None else None,
        }
        cell_out["export_eligible"] = exp_ok
        paired_cells.append(cell_out)

    paired_ok = (not m_errs) and all(c["holdout"]["paired_verified"] for c in paired_cells)
    overall_admitted = fit_v["overall_admitted"] and hold_v["overall_admitted"] and paired_ok
    export_eligible = overall_admitted and all(c["export_eligible"] for c in paired_cells)
    return {
        **fit_v,
        "holdout_manifest_sha256": hold_sha,
        "paired_holdout_verified": paired_ok,
        "window": "FIT+HOLDOUT",
        "fit_overall_admitted": fit_v["overall_admitted"],
        "holdout_overall_admitted": hold_v["overall_admitted"],
        "overall_admitted": overall_admitted,
        "export_eligible": export_eligible,
        "ineligibility_reasons": sorted(
            set(fit_v["ineligibility_reasons"]) | set(hold_v["ineligibility_reasons"])
        ),
        "export_block_reasons": (
            m_errs if m_errs else ([] if export_eligible else ["cell_not_export_eligible"])
        ),
        "cells": paired_cells,
    }
