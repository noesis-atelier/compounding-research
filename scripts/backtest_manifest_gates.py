"""Core ADR-0011 TRADING gate evaluators: PIT causality, 1x/2x costs, CPCV, and DSR/PBO/MinTRL."""

from __future__ import annotations

import math
from typing import Annotated, Any

from pydantic import Field

from sota_convergence.contracts import GateStatus

try:
    import scripts.backtest_manifest_schema as sm
except ModuleNotFoundError:  # pragma: no cover - direct script execution
    import backtest_manifest_schema as sm

PASS, FAIL, DISCARD = GateStatus.PASS, GateStatus.FAIL, GateStatus.DISCARD_INSUFFICIENT_EVIDENCE
_VALID_VAR_SOURCES = frozenset(("caller", "empirical_trials"))


class ConsumerConfig(sm.StrictModel):
    expected_prereg_sha256: sm.Hex64 | None = None
    expected_study_id: sm.NonEmpty | None = None
    expected_git_commit: sm.Hex40 | None = None
    expected_risk_kernel_sha256: sm.Hex64 | None = None
    expected_cell_ids: tuple[sm.NonEmpty, ...] = ()
    prereg_unused_inputs: dict[str, tuple[str, ...]] = Field(default_factory=dict)
    n_trials_floor: sm.PosInt = 172
    cpcv_min_samples: Annotated[int, Field(ge=16)] = 16
    cpcv_min_oos_paths: sm.PosInt = 16
    cpcv_min_samples_scope: sm.NonEmpty = "total_input_trades"
    cpcv_p05_min_bps: float = 0.0
    dsr_min: sm.Prob = 0.95
    pbo_max: sm.UpperProb = 0.50
    sr_trials_std_min: sm.NonNegFloat = 0.05
    spa_alpha: sm.OpenProb = 0.05
    hac_t_min: sm.NonNegFloat = 3.0
    doubleml_ate_min: float = 0.0
    doubleml_p_max: sm.OpenProb = 0.05
    mapie_min_coverage: sm.Prob = 0.90
    cost_bps_per_side_1x_min: sm.NonNegFloat = 4.0
    min_mean_bps_2x: float = 0.0
    l1_coverage_min: sm.Prob = 0.95
    short_borrow_bps_min: sm.NonNegFloat = 0.0
    rule612_stop_frac_max: sm.UpperProb = 0.02
    session_drawdown_abs_max_pct: sm.PosFloat = 1.50
    control_entry_delay_bars: sm.PosInt | None = None
    early_entry_hac_t_min: sm.NonNegFloat = 2.0
    require_early_entry: bool = True
    require_vol_gating_ablation: bool = True
    stress_min_mean_bps_2x: float = 0.0
    holdout_min_trades: sm.PosInt = 16
    holdout_min_mean_bps_2x: float = 0.0
    ratchet_baseline_score: float = 0.0


def rmin(consumer: float, producer: float | None) -> tuple[float, str]:
    if producer is None or consumer > producer:
        return float(consumer), "consumer"
    return (float(producer), "producer") if producer > consumer else (float(consumer), "both")


def rmax(consumer: float, producer: float | None) -> tuple[float, str]:
    if producer is None or consumer < producer:
        return float(consumer), "consumer"
    return (float(producer), "producer") if producer < consumer else (float(consumer), "both")


def sc(st: GateStatus, obs: float | None, thr: float | None, src: str, note: str) -> dict[str, Any]:
    return {
        "status": st.value,
        "observed": obs,
        "effective_threshold": thr,
        "threshold_source": src,
        "notes": note,
    }


def chk(ok: bool, obs: float | None, thr: float | None, src: str, note: str) -> dict[str, Any]:
    return sc(PASS if ok else FAIL, obs, thr, src, note)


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
    return {
        "gate_id": gid,
        "status": st.value,
        "observed": gov["observed"],
        "effective_threshold": gov["effective_threshold"],
        "threshold_source": gov["threshold_source"],
        "notes": note,
        "subchecks": cks,
    }


def eval_pit_gate(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: ConsumerConfig
) -> dict[str, Any]:
    sp, wall, cut = m.split_config, sm.PREWALL_WALL_NS, sm.PREWALL_CUTOFF_DATE
    hs, he, mx = sp.holdout_start_ns, sp.holdout_end_ns, max(c.max_input_ts_ns, c.max_label_end_ns)
    is_f, is_h, us = m.window == "FIT", m.window == "HOLDOUT", m.universe_selected_at_ns
    rules = (
        (sp.wall_ns > wall or sp.fit_end_ns > wall, "split exceeds wall"),
        (hs is not None and he is not None and not (sp.fit_end_ns < hs <= he <= wall), "holdout"),
        (mx > wall, "cell exceeds wall"),
        (is_f and mx > sp.fit_end_ns, "FIT > fit_end"),
        (is_f and m.holdout_rows_accessed > 0, "FIT accessed holdout"),
        (is_h and (hs is None or he is None), "HOLDOUT missing bounds"),
        (is_h and he is not None and mx > he, "HOLDOUT > end"),
        (
            is_h and hs is not None and c.min_input_ts_ns is not None and c.min_input_ts_ns < hs,
            "overlap",
        ),
        (c.source_end_date is not None and c.source_end_date > cut, f"source_end_date > {cut}"),
        (c.label_end_date is not None and c.label_end_date > cut, f"label_end_date > {cut}"),
        (us is not None and us > sp.fit_start_ns, "universe lookahead"),
        (c.truth_definition_id is not None and c.truth_definition_id == c.definition_id, "truth"),
    )
    bad = [msg for violated, msg in rules if violated]
    bst = FAIL if bad else (DISCARD if is_h and c.min_input_ts_ns is None else PASS)
    bnote = "; ".join(bad) if bad else ("Missing min_input_ts_ns" if bst == DISCARD else "OK")
    cks = {"prewall_bounds": sc(bst, float(mx), float(wall), "consumer", bnote)}
    ui = cfg.prereg_unused_inputs
    unused = set(ui.get("*", ())) | set(ui.get(c.cell_id, ()))
    for name in ("bar_close", "finra_t1_lag", "sec_acceptance"):
        cnt = getattr(c.causality, name) if c.causality is not None else None
        if cnt is None:
            cks[name] = sc(DISCARD, None, 0.0, "consumer", f"Missing {name}")
        elif cnt.violations > 0:
            cks[name] = sc(FAIL, float(cnt.violations), 0.0, "consumer", "Violations > 0")
        elif cnt.checked > cnt.eligible:
            cks[name] = sc(FAIL, float(cnt.checked), float(cnt.eligible), "consumer", "ch>el")
        elif cnt.checked < cnt.eligible:
            cks[name] = sc(DISCARD, float(cnt.checked), float(cnt.eligible), "consumer", "partial")
        elif cnt.eligible == 0 and name not in unused:
            cks[name] = sc(DISCARD, 0.0, 1.0, "consumer", "Zero eligible unattested")
        else:
            cks[name] = sc(PASS, 0.0, 0.0, "consumer", "Zero violations")
    return agg("pit_causal_wall_2026_10_15", cks, c.producer_gates, "prewall_bounds")


def eval_costs_gate(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: ConsumerConfig
) -> dict[str, Any]:
    t1, t2, pt = c.tier_1x, c.tier_2x, m.thresholds
    c_min, c_src = rmin(cfg.cost_bps_per_side_1x_min, pt.cost_bps_per_side_1x_min if pt else None)
    l1_min, l1_src = rmin(cfg.l1_coverage_min, pt.l1_coverage_min if pt else None)
    cks: dict[str, dict[str, Any]] = {}
    if t1.absent_raw_gate1 or t2.absent_raw_gate1:
        cks["raw_gate1"] = sc(FAIL, 1.0, 0.0, "consumer", "absent_raw_gate1=True")
    elif None in (t1.queue_model, t2.queue_model):
        cks["raw_gate1"] = sc(DISCARD, None, 1.0, "consumer", "Missing queue_model")
    else:
        ok_q = t1.queue_model == t2.queue_model == "RiskAdverseQueueModel"
        cks["raw_gate1"] = chk(ok_q, 1.0 if ok_q else 0.0, 1.0, "consumer", "RiskAdverseQueueModel")
    if t1.l1_coverage is None or t2.l1_coverage is None:
        cks["l1_coverage"] = sc(DISCARD, None, l1_min, l1_src, "Missing l1_coverage")
    else:
        cov = min(t1.l1_coverage, t2.l1_coverage)
        cks["l1_coverage"] = chk(0.0 <= cov <= 1.0 and cov >= l1_min, cov, l1_min, l1_src, "L1 cov")
    p_ok = (
        abs(t1.cost_multiplier - 1.0) <= 1e-6
        and abs(t2.cost_multiplier - 2.0) <= 1e-6
        and t1.cost_bps_per_side >= c_min
        and abs(t2.cost_bps_per_side - 2.0 * t1.cost_bps_per_side) <= 1e-6
        and t1.cost_bps_round_trip >= 2.0 * t1.cost_bps_per_side - 1e-6
        and t2.cost_bps_round_trip >= 2.0 * t2.cost_bps_per_side - 1e-6
        and t1.n_trades == t2.n_trades
        and t2.mean_bps <= t1.mean_bps + 1e-6
    )
    cks["cost_tier_parity"] = chk(p_ok, t1.cost_bps_per_side, c_min, c_src, "1x/2x parity")
    e_min, e_obs = cfg.min_mean_bps_2x, min(t2.mean_bps, t2.cpcv_oos_mean_bps)
    e_ok = t1.mean_bps > e_min and e_obs > e_min
    cks["net_expectancy_2x"] = chk(e_ok, e_obs, e_min, "consumer", "2x exp")
    if c.direction in ("SHORT", "COMBINED"):
        b_min, locs = cfg.short_borrow_bps_min, {t1.locate_model, t2.locate_model}
        if None in (t1.borrow_cost_bps, t2.borrow_cost_bps) or locs & {None, "UNMODELED"}:
            cks["short_borrow"] = sc(DISCARD, None, b_min, "consumer", "Unmodeled SHORT borrow")
        else:
            b = min(float(t1.borrow_cost_bps or 0.0), float(t2.borrow_cost_bps or 0.0))
            cks["short_borrow"] = chk(b >= b_min, b, b_min, "consumer", "SHORT borrow")
    return agg("hftbacktest_1x_2x_cost_parity", cks, c.producer_gates, "cost_tier_parity")


def _q_ord(t: sm.CostTierEvidence) -> bool:
    return t.cpcv_oos_splits_min_bps <= t.cpcv_oos_splits_p05_bps <= t.cpcv_oos_splits_median_bps


def eval_cpcv_gate(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: ConsumerConfig
) -> dict[str, Any]:
    t1, t2, sp, pt = c.tier_1x, c.tier_2x, m.split_config, m.thresholds
    es = math.comb(sp.n_groups, sp.n_test_groups)
    ep = math.comb(sp.n_groups - 1, sp.n_test_groups - 1)
    ps = float(pt.cpcv_min_samples) if pt and pt.cpcv_min_samples is not None else None
    pp = float(pt.cpcv_min_oos_paths) if pt and pt.cpcv_min_oos_paths is not None else None
    s_min, s_src = rmin(float(cfg.cpcv_min_samples), ps)
    p_min, p_src = rmin(float(cfg.cpcv_min_oos_paths), pp)
    ok_s = (
        t1.cpcv_splits == t2.cpcv_splits == es
        and t1.cpcv_oos_paths == t2.cpcv_oos_paths == ep
        and _q_ord(t1)
        and _q_ord(t2)
    )
    p_obs = min(t1.cpcv_oos_paths, t2.cpcv_oos_paths)
    p05, p05_m = t2.cpcv_oos_splits_p05_bps, cfg.cpcv_p05_min_bps
    cks: dict[str, dict[str, Any]] = {
        "cpcv_structure": chk(ok_s, float(t2.cpcv_splits), float(es), "consumer", "Splits"),
        "oos_paths": chk(p_obs >= p_min, float(p_obs), p_min, p_src, "OOS paths"),
        "oos_p05": chk(p05 > p05_m, p05, p05_m, "consumer", "2x p05"),
    }
    if (
        t1.cpcv_min_samples_scope != cfg.cpcv_min_samples_scope
        or t2.cpcv_min_samples_scope != cfg.cpcv_min_samples_scope
    ):
        cks["samples"] = sc(DISCARD, None, s_min, s_src, "Bad sample scope")
    else:
        n_obs = min(t1.n_trades, t2.n_trades)
        cks["samples"] = chk(n_obs >= s_min, float(n_obs), s_min, s_src, "Samples")
    if None in (t1.embargo_min_ns, t1.label_horizon_ns, t2.embargo_min_ns, t2.label_horizon_ns):
        cks["embargo"] = sc(DISCARD, None, None, "consumer", "Missing embargo/horizon")
    else:
        e1, h1 = int(t1.embargo_min_ns or 0), int(t1.label_horizon_ns or 0)
        e2, h2 = int(t2.embargo_min_ns or 0), int(t2.label_horizon_ns or 0)
        ok_e = h1 > 0 and h2 > 0 and e1 >= h1 and e2 >= h2
        cks["embargo"] = chk(ok_e, float(min(e1, e2)), float(max(h1, h2)), "consumer", "Embargo")
    if any(t.params_fitted and t.refit_per_fold is not True for t in (t1, t2)):
        cks["refit_per_fold"] = sc(DISCARD, 0.0, 1.0, "consumer", "refit_per_fold required")
    return agg("cpcv_min_16_samples", cks, c.producer_gates, "samples")


def eval_dsr_pbo_gate(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: ConsumerConfig
) -> dict[str, Any]:
    t1, t2, pt = c.tier_1x, c.tier_2x, m.thresholds
    d_min, d_src = rmin(cfg.dsr_min, pt.dsr_min if pt else None)
    p_max, p_src = rmax(cfg.pbo_max, pt.pbo_max if pt else None)
    nf = max(cfg.n_trials_floor, len(m.cells))
    st_n = PASS if m.n_trials_cumulative >= nf else DISCARD
    cks = {
        "n_trials_cumulative": sc(st_n, float(m.n_trials_cumulative), float(nf), "consumer", "N")
    }
    if None in (t1.dsr, t2.dsr) or t1.sharpe_unit != "PER_TRADE" or t2.sharpe_unit != "PER_TRADE":
        cks["dsr"] = sc(DISCARD, None, d_min, d_src, "Missing DSR/unit")
    else:
        d1, d2 = float(t1.dsr or 0.0), float(t2.dsr or 0.0)
        obs = min(d1, d2)
        if not (0.0 <= d1 <= 1.0 and 0.0 <= d2 <= 1.0) or d2 > d1 + 1e-6:
            cks["dsr"] = sc(FAIL, obs, d_min, d_src, "DSR bounds/monotonicity")
        else:
            cks["dsr"] = chk(obs >= d_min, obs, d_min, d_src, "DSR")
    if t1.pbo is None or t2.pbo is None:
        cks["pbo"] = sc(DISCARD, None, p_max, p_src, "Missing PBO")
    else:
        obs = max(t1.pbo, t2.pbo)
        ok_p = 0.0 <= t1.pbo <= 1.0 and 0.0 <= t2.pbo <= 1.0 and obs < p_max
        cks["pbo"] = chk(ok_p, obs, p_max, p_src, "PBO < max")
    u_trl = t1.min_trl_unit == t2.min_trl_unit == "TRADE_OBSERVATIONS"
    if None in (t1.min_trl, t2.min_trl, t1.track_length, t2.track_length) or not u_trl:
        cks["min_trl"] = sc(DISCARD, None, None, "consumer", "Missing MinTRL/unit")
    else:
        r1, r2 = float(t1.min_trl or 0.0), float(t2.min_trl or 0.0)
        l1, l2 = int(t1.track_length or 0), int(t2.track_length or 0)
        cks["min_trl"] = chk(
            l1 >= r1 and l2 >= r2, float(min(l1, l2)), max(r1, r2), "consumer", "TRL"
        )
    v_min = cfg.sr_trials_std_min
    u_var = {t1.dsr_trial_variance_source, t2.dsr_trial_variance_source} <= _VALID_VAR_SOURCES
    if None in (t1.sr_trials_std, t2.sr_trials_std) or not u_var:
        cks["sr_trials_std"] = sc(DISCARD, None, v_min, "consumer", "Missing/fallback variance")
    else:
        obs = min(float(t1.sr_trials_std or 0.0), float(t2.sr_trials_std or 0.0))
        cks["sr_trials_std"] = chk(obs >= v_min, obs, v_min, "consumer", "Trial Sharpe std")
    return agg("dsr_pbo_mintrl_true_trial_n", cks, c.producer_gates, "dsr")
