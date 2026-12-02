"""ADR-0011 early-entry, vol-gating, stress, holdout, local port & per-cell verdict evaluator."""

from __future__ import annotations

from typing import Any

from sota_convergence.contracts import ConvergenceTrack
from sota_convergence.tracks import TRACK_REGISTRY

try:
    import scripts.backtest_manifest_gates as gm
    import scripts.backtest_manifest_pit as pitm
    import scripts.backtest_manifest_schema as sm
    import scripts.backtest_manifest_stats as stm
    import scripts.backtest_manifest_types as tm
except ModuleNotFoundError:  # pragma: no cover - direct script execution
    import backtest_manifest_gates as gm
    import backtest_manifest_pit as pitm
    import backtest_manifest_schema as sm
    import backtest_manifest_stats as stm
    import backtest_manifest_types as tm

_TRADING_GATES = TRACK_REGISTRY[ConvergenceTrack.TRADING].mandatory_gates
PASS, FAIL, DISCARD = tm.PASS, tm.FAIL, tm.DISCARD


def valid_pass_measurement(check: str, score: tm.ScoreVerdict) -> bool:
    """Check the observable portion of an S3 PASS against its reported effective threshold."""
    x, limit = score.observed, score.effective_threshold
    if check == "prewall_bounds" and not (type(x) is int and type(limit) is int):
        return False
    if score.status != "PASS":
        return True
    if x is None or limit is None or score.threshold_source not in ("consumer", "producer", "both"):
        return False
    if check in ("bar_close", "finra_t1_lag", "sec_acceptance", "local_and_manifest_ports"):
        return x == limit == 0
    if check in ("raw_gate1", "quantized"):
        return x == limit == 1
    if check in ("pbo", "doubleml", "joint_spa"):
        return 0 <= x < limit <= 1 and (check == "pbo" or limit < 1)
    if check == "holdout":
        return x > limit >= tm.HOLDOUT_MIN_MEAN_BPS_2X
    if check in ("net_expectancy_2x", "oos_p05"):
        return x > limit
    if check == "vol_gating_ablation":
        return x > limit == 0
    if check in ("dsr", "l1_coverage", "mapie"):
        return 0 <= limit <= x <= 1
    if check == "rule612_stop":
        return 0 < x <= limit <= tm.IMMUTABLE_MAX_STOP_FRAC
    if check == "drawdown_fuse":
        return 0 <= x <= limit <= tm.IMMUTABLE_MAX_DRAWDOWN_ABS_PCT and limit > 0
    if check == "prewall_bounds":
        return 1 <= x <= limit <= tm.PREWALL_WALL_NS
    if check in ("cpcv_structure", "n_trials_cumulative"):
        return x.is_integer() and x == limit and x > 0
    if check in ("oos_paths", "samples"):
        floor = 16 if check == "samples" else 1
        return x.is_integer() and limit.is_integer() and floor <= limit <= x
    if check in ("min_trl", "embargo"):
        # S3 compares each tier separately, then reports min(observed) and max(required).
        return x.is_integer() and x > 0 and limit > 0 and (check == "min_trl" or limit.is_integer())
    if check == "newey_west_hac":
        return 0 < limit <= x
    if check in ("cost_tier_parity", "short_borrow", "sr_trials_std", "early_entry"):
        return 0 <= limit <= x
    return False


def valid_holdout_expectancy(holdout: tm.ScoreVerdict, net: tm.ScoreVerdict) -> bool:
    """Require the S3 floor, mean > floor, and mean >= the reported min(mean, CPCV mean)."""
    mean, floor = holdout.observed, holdout.effective_threshold
    minimum, net_floor = net.observed, net.effective_threshold
    return (
        mean is not None
        and minimum is not None
        and mean >= minimum
        and floor is not None
        and net_floor is not None
        and mean > floor == pitm.holdout_mean_floor(floor, net_floor)
    )


def _eval_early_entry(c: sm.CellEvidence, cfg: tm.ConsumerConfig) -> dict[str, Any]:
    ec, thr = c.early_entry_control, cfg.early_entry_hac_t_min
    min_exp = max(0.0, cfg.min_mean_bps_2x)
    em = {
        "early_oos_mean_bps_2x": ec.early_oos_mean_bps_2x if ec is not None else None,
        "control_mean_bps_2x": ec.control_mean_bps_2x if ec is not None else None,
    }
    if not c.all_triggers_scored:
        res = tm.sc(FAIL, 0.0, 1.0, "consumer", "all_triggers_scored=False")
    elif ec is None:
        res = tm.sc(DISCARD, None, thr, "consumer", "Early-entry missing")
    elif (ec.delay_bars is not None and ec.delay_bars <= 0) or (
        ec.delay_seconds is not None and ec.delay_seconds <= 0
    ):
        res = tm.sc(FAIL, 0.0, 1.0, "consumer", "Non-positive control delay")
    elif (
        cfg.control_entry_delay_bars is not None
        and ec.delay_bars is not None
        and ec.delay_bars != cfg.control_entry_delay_bars
    ) or (
        cfg.control_entry_delay_seconds is not None
        and ec.delay_seconds is not None
        and ec.delay_seconds != cfg.control_entry_delay_seconds
    ):
        res = tm.sc(FAIL, 0.0, 1.0, "consumer", "Supplied control delay disagrees with config")
    elif ec.trigger_precision is not None and not (0.0 <= ec.trigger_precision <= 1.0):
        res = tm.sc(FAIL, ec.trigger_precision, 1.0, "consumer", "trigger_precision out of [0,1]")
    elif ec.early_oos_mean_bps_2x is not None and ec.early_oos_mean_bps_2x <= min_exp:
        res = tm.sc(
            FAIL, ec.early_oos_mean_bps_2x, min_exp, "consumer", "Non-positive matched OOS mean"
        )
    elif (
        ec.early_oos_mean_bps_2x is not None
        and ec.control_mean_bps_2x is not None
        and ec.early_oos_mean_bps_2x <= ec.control_mean_bps_2x
    ):
        res = tm.sc(
            FAIL, ec.early_oos_mean_bps_2x, ec.control_mean_bps_2x, "consumer", "Early <= control"
        )
    elif ec.edge_vs_control_hac_t is not None and ec.edge_vs_control_hac_t < thr:
        res = tm.sc(FAIL, ec.edge_vs_control_hac_t, thr, "consumer", "Edge HAC t below hurdle")
    elif ec.status == "NOT_COMPUTED":
        res = tm.sc(DISCARD, None, thr, "consumer", "Early-entry NOT_COMPUTED")
    elif (ec.delay_bars is None and ec.delay_seconds is None) or None in (
        ec.early_oos_mean_bps_2x,
        ec.control_mean_bps_2x,
        ec.edge_vs_control_hac_t,
    ):
        res = tm.sc(DISCARD, None, thr, "consumer", "Missing matched OOS early-entry comparator")
    else:
        d_ok = (
            cfg.control_entry_delay_bars is None or ec.delay_bars == cfg.control_entry_delay_bars
        ) and (
            cfg.control_entry_delay_seconds is None
            or ec.delay_seconds == cfg.control_entry_delay_seconds
        )
        tv = float(ec.edge_vs_control_hac_t or 0.0)
        res = tm.chk(d_ok, tv, thr, "consumer", "Matched OOS early-entry vs delayed comparator")
    return {**res, **em}


def _eval_vol_gating(c: sm.CellEvidence) -> dict[str, Any]:
    vg = c.vol_gating_ablation
    if vg is None:
        return tm.sc(DISCARD, None, 0.0, "consumer", "Vol-gating missing")
    scores = (
        vg.baseline_brier,
        vg.gated_brier,
        vg.baseline_crps,
        vg.gated_crps,
        vg.baseline_log_loss,
        vg.gated_log_loss,
    )
    if any(v is not None and v < 0.0 for v in scores):
        bad = next(v for v in scores if v is not None and v < 0.0)
        return tm.sc(FAIL, bad, 0.0, "consumer", "Negative proper score")
    if vg.vol_surface_arbitrage_free is False:
        return tm.sc(FAIL, 0.0, 1.0, "consumer", "Vol surface not arbitrage-free")
    pairs = (
        (vg.baseline_brier, vg.gated_brier, "Brier"),
        (vg.baseline_crps, vg.gated_crps, "CRPS"),
        (vg.baseline_log_loss, vg.gated_log_loss, "log_loss"),
    )
    for base, gated, label in pairs:
        if base is not None and gated is not None and (base - gated) <= 0.0:
            return tm.sc(FAIL, base - gated, 0.0, "consumer", f"{label} did not improve")
    if vg.status == "NOT_COMPUTED":
        return tm.sc(DISCARD, None, 0.0, "consumer", "Vol-gating NOT_COMPUTED")
    if (vg.baseline_log_loss is None) != (vg.gated_log_loss is None):
        return tm.sc(DISCARD, None, 0.0, "consumer", "Incomplete log_loss pair")
    if None in (
        vg.vol_surface_arbitrage_free,
        vg.baseline_brier,
        vg.gated_brier,
        vg.baseline_crps,
        vg.gated_crps,
    ):
        return tm.sc(DISCARD, None, 0.0, "consumer", "Incomplete vol-gating")
    bi = float(vg.baseline_brier or 0.0) - float(vg.gated_brier or 0.0)
    return tm.sc(PASS, bi, 0.0, "consumer", "Vol-gating")


def _eval_stress(c: sm.CellEvidence, cfg: tm.ConsumerConfig) -> dict[str, Any]:
    sr = c.stress_regimes
    if sr is None:
        return {"status": DISCARD.value, "judged": False, "notes": "Missing stress_regimes block."}
    vals = [
        v for v in (sr.vixcls_ge_30_mean_bps_2x, sr.bamlh0a0hym2_ge_6_mean_bps_2x) if v is not None
    ]
    if sr.status == "UNAVAILABLE_NO_FIT_VINTAGE":
        if vals:
            return {
                "status": FAIL.value,
                "judged": True,
                "notes": "Contradictory metrics supplied under UNAVAILABLE_NO_FIT_VINTAGE.",
            }
        return {
            "status": "UNAVAILABLE_NO_FIT_VINTAGE",
            "judged": False,
            "notes": "ALFRED vintage unavailable.",
        }
    if any(v < cfg.stress_min_mean_bps_2x for v in vals):
        return {"status": FAIL.value, "judged": len(vals) == 2, "notes": "Stress below minimum."}
    if len(vals) < 2:
        return {"status": DISCARD.value, "judged": False, "notes": "Incomplete stress metrics."}
    return {"status": PASS.value, "judged": True, "notes": "Stress regimes evaluated."}


def evaluate_cell_verdict(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: tm.ConsumerConfig, ineligible: list[str]
) -> dict[str, Any]:
    mac_ok = (not m.live_execution_enabled) and m.broker_ports_open == 0
    mac_sc = tm.chk(mac_ok, float(m.broker_ports_open), 0.0, "consumer", "MAC_BROKER_PORTS=0")
    gate_map = {
        "pit_causal_wall_2026_10_15": pitm.eval_pit_gate(m, c, cfg),
        "hftbacktest_1x_2x_cost_parity": gm.eval_costs_gate(m, c, cfg),
        "cpcv_min_16_samples": gm.eval_cpcv_gate(m, c, cfg),
        "dsr_pbo_mintrl_true_trial_n": gm.eval_dsr_pbo_gate(m, c, cfg),
        "hansen_spa_and_newey_west_hac": stm.eval_spa_hac_gate(m, c, cfg),
        "decimal_rule612_and_drawdown_invariants": stm.eval_risk_gate(m, c, cfg),
        "mac_broker_ports_zero": tm.agg(
            "mac_broker_ports_zero",
            {"local_and_manifest_ports": mac_sc},
            c.producer_gates,
            "local_and_manifest_ports",
        ),
    }
    ordered = {gid: gate_map[gid] for gid in _TRADING_GATES}
    pit_st = ordered["pit_causal_wall_2026_10_15"]["status"]
    ee, vol, stress = _eval_early_entry(c, cfg), _eval_vol_gating(c), _eval_stress(c, cfg)
    holdout = pitm.eval_holdout(m, c, cfg, pit_st)
    unk_pg = {k: v for k, v in sorted(c.producer_gates.items()) if k not in _TRADING_GATES}
    all_7 = all(g["status"] == PASS.value for g in ordered.values())
    ee_ok = ee["status"] == PASS.value if cfg.require_early_entry else ee["status"] != FAIL.value
    vol_ok = (
        vol["status"] == PASS.value
        if cfg.require_vol_gating_ablation
        else vol["status"] != FAIL.value
    )
    stress_ok = stress["status"] in (PASS.value, "UNAVAILABLE_NO_FIT_VINTAGE")
    admitted = (not ineligible) and (not unk_pg) and all_7 and ee_ok and vol_ok and stress_ok
    if m.window == "HOLDOUT":
        admitted = admitted and holdout["status"] == PASS.value
    ec = c.early_entry_control
    cand = ec.early_oos_mean_bps_2x if ec is not None else None
    base = ec.control_mean_bps_2x if ec is not None else None
    ratchet_ok = (
        admitted
        and ee["status"] == PASS.value
        and ordered["hansen_spa_and_newey_west_hac"]["status"] == PASS.value
        and cand is not None
        and base is not None
        and cand > max(0.0, cfg.min_mean_bps_2x)
        and cand > base
    )
    r_scores = (
        {
            "baseline_score": base,
            "candidate_score": cand,
            "metric": "early_entry_control.early_oos_mean_bps_2x_vs_control_mean_bps_2x",
            "comparator": ">",
        }
        if ratchet_ok
        else None
    )
    return {
        "cell_id": c.cell_id,
        "definition_id": c.definition_id,
        "definition_source_sha256": c.definition_source_sha256,
        "definition_params_sha256": c.definition_params_sha256,
        "kind": c.kind,
        "direction": c.direction,
        "trigger_timeframe": c.trigger_timeframe,
        "gates": ordered,
        "unknown_producer_gates": unk_pg,
        "early_entry": ee,
        "vol_gating_ablation": vol,
        "stress_regimes": stress,
        "holdout": holdout,
        "ratchet_scores": r_scores,
        "cell_admitted": admitted,
        "paired_admission_passed": False,
        "fit_keep_verified": False,
        "export_eligible": False,
    }
