"""Core ADR-0011 TRADING gate evaluators: PIT causality, 1x/2x costs, CPCV, and DSR/PBO/MinTRL."""

from __future__ import annotations

import math
from typing import Any

try:
    import scripts.backtest_manifest_schema as sm
    import scripts.backtest_manifest_types as tm
except ModuleNotFoundError:  # pragma: no cover - direct script execution
    import backtest_manifest_schema as sm
    import backtest_manifest_types as tm

PASS, FAIL, DISCARD = tm.PASS, tm.FAIL, tm.DISCARD
_VALID_VAR_SOURCES = frozenset(("caller", "empirical_trials"))


def _pit_violations(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: tm.ConsumerConfig
) -> list[str]:
    sp, wall, cut = m.split_config, tm.PREWALL_WALL_NS, tm.PREWALL_CUTOFF_DATE
    hs, he = sp.holdout_start_ns, sp.holdout_end_ns
    mx = max(c.max_input_ts_ns, c.max_label_end_ns)
    is_f, is_h, us = m.window == "FIT", m.window == "HOLDOUT", m.universe_selected_at_ns
    dts = (c.source_start_date, c.source_end_date, c.label_start_date, c.label_end_date)
    sp_dts = (sp.fit_start_date, sp.fit_end_date, sp.holdout_start_date, sp.holdout_end_date)
    rules = (
        (sp.wall_ns > wall or sp.fit_end_ns > wall, "split > wall"),
        (hs is not None and he is not None and not (sp.fit_end_ns < hs <= he <= wall), "holdout"),
        (bool(sp.fit_start_date and sp.fit_end_date and sp.fit_start_date > sp.fit_end_date), "fd"),
        (
            bool(
                sp.holdout_start_date
                and sp.holdout_end_date
                and sp.holdout_start_date > sp.holdout_end_date
            ),
            "hd",
        ),
        (
            bool(
                sp.fit_end_date
                and sp.holdout_start_date
                and sp.fit_end_date >= sp.holdout_start_date
            ),
            "f>=h",
        ),
        (any(d is not None and d > cut for d in sp_dts), "split date > cut"),
        (
            cfg.expected_fit_start_ns is not None and sp.fit_start_ns != cfg.expected_fit_start_ns,
            "fs",
        ),
        (cfg.expected_fit_end_ns is not None and sp.fit_end_ns != cfg.expected_fit_end_ns, "fe"),
        (cfg.expected_holdout_start_ns is not None and hs != cfg.expected_holdout_start_ns, "hs"),
        (cfg.expected_holdout_end_ns is not None and he != cfg.expected_holdout_end_ns, "he"),
        (cfg.expected_wall_ns is not None and sp.wall_ns != cfg.expected_wall_ns, "wall bind"),
        (mx > wall, "cell > wall"),
        (
            c.min_input_ts_ns is not None
            and c.min_input_ts_ns > min(c.max_input_ts_ns, c.max_label_end_ns),
            "min>max",
        ),
        (is_f and mx > sp.fit_end_ns, "FIT > fit_end"),
        (
            is_f and c.min_input_ts_ns is not None and c.min_input_ts_ns < sp.fit_start_ns,
            "FIT < start",
        ),
        (is_f and m.holdout_rows_accessed > 0, "FIT accessed holdout"),
        (is_h and (hs is None or he is None), "HOLDOUT missing bounds"),
        (is_h and he is not None and mx > he, "HOLDOUT > end"),
        (
            is_h and hs is not None and c.min_input_ts_ns is not None and c.min_input_ts_ns < hs,
            "ov",
        ),
        (
            bool(
                c.source_start_date
                and c.source_end_date
                and c.source_start_date > c.source_end_date
            ),
            "src_dt",
        ),
        (
            bool(c.label_start_date and c.label_end_date and c.label_start_date > c.label_end_date),
            "lbl_dt",
        ),
        (any(d is not None and d > cut for d in dts), f"date > {cut}"),
        (us is not None and us > sp.fit_start_ns, "universe lookahead"),
        (c.truth_definition_id is not None and c.truth_definition_id == c.definition_id, "truth"),
    )
    return [msg for violated, msg in rules if violated]


def eval_pit_gate(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: tm.ConsumerConfig
) -> dict[str, Any]:
    wall = tm.PREWALL_WALL_NS
    mx = max(c.max_input_ts_ns, c.max_label_end_ns)
    dts = (c.source_start_date, c.source_end_date, c.label_start_date, c.label_end_date)
    bad = _pit_violations(m, c, cfg)
    miss = c.min_input_ts_ns is None or any(d is None for d in dts)
    bst = FAIL if bad else (DISCARD if miss else PASS)
    bnote = "; ".join(bad) if bad else ("Missing chronological bounds" if miss else "OK")
    cks = {"prewall_bounds": tm.sc(bst, float(mx), float(wall), "consumer", bnote)}
    ui = cfg.prereg_unused_inputs
    unused = set(ui.get("*", ())) | set(ui.get(c.cell_id, ()))
    for name in ("bar_close", "finra_t1_lag", "sec_acceptance"):
        cnt = getattr(c.causality, name) if c.causality is not None else None
        if cnt is None:
            cks[name] = tm.sc(DISCARD, None, 0.0, "consumer", f"Missing {name}")
        elif cnt.violations is not None and cnt.violations > 0:
            cks[name] = tm.sc(FAIL, float(cnt.violations), 0.0, "consumer", "Violations > 0")
        elif cnt.eligible is None or cnt.checked is None or cnt.violations is None:
            cks[name] = tm.sc(DISCARD, None, 0.0, "consumer", "Partial causality counts")
        elif cnt.checked > cnt.eligible:
            cks[name] = tm.sc(FAIL, float(cnt.checked), float(cnt.eligible), "consumer", "ch>el")
        elif cnt.checked < cnt.eligible:
            cks[name] = tm.sc(
                DISCARD, float(cnt.checked), float(cnt.eligible), "consumer", "partial"
            )
        elif cnt.eligible == 0 and name not in unused:
            cks[name] = tm.sc(DISCARD, 0.0, 1.0, "consumer", "Zero eligible unattested")
        else:
            cks[name] = tm.sc(PASS, 0.0, 0.0, "consumer", "Zero violations")
    return tm.agg("pit_causal_wall_2026_10_15", cks, c.producer_gates, "prewall_bounds")


def eval_costs_gate(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: tm.ConsumerConfig
) -> dict[str, Any]:
    t1, t2, pt = c.tier_1x, c.tier_2x, m.thresholds
    c_min, c_src, c_pok = tm.rmin(
        cfg.cost_bps_per_side_1x_min, pt.cost_bps_per_side_1x_min if pt else None
    )
    l1_min, l1_src, l1_pok = tm.rmin(cfg.l1_coverage_min, pt.l1_coverage_min if pt else None)
    cks: dict[str, dict[str, Any]] = {}
    if t1.absent_raw_gate1 or t2.absent_raw_gate1:
        cks["raw_gate1"] = tm.sc(FAIL, 1.0, 0.0, "consumer", "absent_raw_gate1=True")
    elif None in (t1.queue_model, t2.queue_model):
        cks["raw_gate1"] = tm.sc(DISCARD, None, 1.0, "consumer", "Missing queue_model")
    else:
        ok_q = t1.queue_model == t2.queue_model == "RiskAdverseQueueModel"
        cks["raw_gate1"] = tm.chk(ok_q, 1.0 if ok_q else 0.0, 1.0, "consumer", "QueueModel")
    l1s = (t1.l1_coverage, t2.l1_coverage)
    if any(v is not None and not (0.0 <= v <= 1.0) for v in l1s):
        bad_v = next(v for v in l1s if v is not None and not (0.0 <= v <= 1.0))
        cks["l1_coverage"] = tm.sc(FAIL, bad_v, l1_min, l1_src, "L1 coverage out of [0,1]")
    elif t1.l1_coverage is None or t2.l1_coverage is None:
        cks["l1_coverage"] = tm.sc(DISCARD, None, l1_min, l1_src, "Missing l1_coverage")
    else:
        cov = min(t1.l1_coverage, t2.l1_coverage)
        cks["l1_coverage"] = tm.chk_req(cov >= l1_min, l1_pok, cov, l1_min, l1_src, "L1 cov")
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
    cks["cost_tier_parity"] = tm.chk_req(p_ok, c_pok, t1.cost_bps_per_side, c_min, c_src, "1x/2x")
    e_min, e_obs = cfg.min_mean_bps_2x, min(t2.mean_bps, t2.cpcv_oos_mean_bps)
    cks["net_expectancy_2x"] = tm.chk(
        t1.mean_bps > e_min and e_obs > e_min, e_obs, e_min, "consumer", "2x"
    )
    if c.direction in ("SHORT", "COMBINED"):
        b_min, lm1, lm2 = cfg.short_borrow_bps_min, t1.locate_model, t2.locate_model
        if (lm1 is not None and not lm1.strip()) or (lm2 is not None and not lm2.strip()):
            cks["short_borrow"] = tm.sc(FAIL, None, b_min, "consumer", "Empty locate_model")
        elif None in (t1.borrow_cost_bps, t2.borrow_cost_bps, lm1, lm2) or "UNMODELED" in (
            str(lm1).strip().upper(),
            str(lm2).strip().upper(),
        ):
            cks["short_borrow"] = tm.sc(DISCARD, None, b_min, "consumer", "Unmodeled SHORT borrow")
        else:
            b = min(float(t1.borrow_cost_bps or 0.0), float(t2.borrow_cost_bps or 0.0))
            cks["short_borrow"] = tm.chk(b >= b_min, b, b_min, "consumer", "SHORT borrow")
    return tm.agg("hftbacktest_1x_2x_cost_parity", cks, c.producer_gates, "cost_tier_parity")


def _q_ord(t: sm.CostTierEvidence) -> bool:
    return t.cpcv_oos_splits_min_bps <= t.cpcv_oos_splits_p05_bps <= t.cpcv_oos_splits_median_bps


def eval_cpcv_gate(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: tm.ConsumerConfig
) -> dict[str, Any]:
    t1, t2, sp, pt = c.tier_1x, c.tier_2x, m.split_config, m.thresholds
    es = math.comb(sp.n_groups, sp.n_test_groups)
    ep = math.comb(sp.n_groups - 1, sp.n_test_groups - 1)
    t1s, t2s = t1.cpcv_min_samples, t2.cpcv_min_samples
    tier_min = max((v for v in (t1s, t2s) if v is not None), default=None)
    pt_s = pt.cpcv_min_samples if pt else None
    prod_s = max(pt_s, tier_min) if (pt_s is not None and tier_min is not None) else pt_s
    ps_flt = float(prod_s) if prod_s is not None else None
    s_min, s_src, s_pok = tm.rmin(float(cfg.cpcv_min_samples), ps_flt)
    eff_s = max(s_min, float(tier_min)) if tier_min is not None else s_min
    pp = float(pt.cpcv_min_oos_paths) if pt and pt.cpcv_min_oos_paths is not None else None
    p_min, p_src, p_pok = tm.rmin(float(cfg.cpcv_min_oos_paths), pp)
    ok_s = (
        t1.cpcv_splits == t2.cpcv_splits == es
        and t1.cpcv_oos_paths == t2.cpcv_oos_paths == ep
        and _q_ord(t1)
        and _q_ord(t2)
    )
    p_obs, p05, p05_m = (
        min(t1.cpcv_oos_paths, t2.cpcv_oos_paths),
        t2.cpcv_oos_splits_p05_bps,
        cfg.cpcv_p05_min_bps,
    )
    cks: dict[str, dict[str, Any]] = {
        "cpcv_structure": tm.chk(ok_s, float(t2.cpcv_splits), float(es), "consumer", "Splits"),
        "oos_paths": tm.chk_req(p_obs >= p_min, p_pok, float(p_obs), p_min, p_src, "OOS paths"),
        "oos_p05": tm.chk(p05 > p05_m, p05, p05_m, "consumer", "2x p05"),
    }
    if t1s is not None and t2s is not None and t1s != t2s:
        cks["samples"] = tm.sc(
            FAIL, float(t2s), float(t1s), "producer", "Tier min_samples mismatch"
        )
    elif (
        t1.cpcv_min_samples_scope != cfg.cpcv_min_samples_scope
        or t2.cpcv_min_samples_scope != cfg.cpcv_min_samples_scope
    ):
        cks["samples"] = tm.sc(DISCARD, None, eff_s, s_src, "Bad sample scope")
    else:
        n_obs = min(t1.n_trades, t2.n_trades)
        pok = s_pok and ((t1s is None) == (t2s is None))
        cks["samples"] = tm.chk_req(n_obs >= eff_s, pok, float(n_obs), eff_s, s_src, "Samples")
    if None in (t1.embargo_min_ns, t1.label_horizon_ns, t2.embargo_min_ns, t2.label_horizon_ns):
        cks["embargo"] = tm.sc(DISCARD, None, None, "consumer", "Missing embargo/horizon")
    else:
        e1, h1 = int(t1.embargo_min_ns or 0), int(t1.label_horizon_ns or 0)
        e2, h2 = int(t2.embargo_min_ns or 0), int(t2.label_horizon_ns or 0)
        ok_e = h1 > 0 and h2 > 0 and e1 >= h1 and e2 >= h2
        cks["embargo"] = tm.chk(ok_e, float(min(e1, e2)), float(max(h1, h2)), "consumer", "Embargo")
    if any(t.params_fitted and t.refit_per_fold is not True for t in (t1, t2)):
        cks["refit_per_fold"] = tm.sc(DISCARD, 0.0, 1.0, "consumer", "refit_per_fold required")
    return tm.agg("cpcv_min_16_samples", cks, c.producer_gates, "samples")


def eval_dsr_pbo_gate(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: tm.ConsumerConfig
) -> dict[str, Any]:
    t1, t2, pt = c.tier_1x, c.tier_2x, m.thresholds
    d_min, d_src, d_pok = tm.rmin(cfg.dsr_min, pt.dsr_min if pt else None)
    p_max, p_src, p_pok = tm.rmax(cfg.pbo_max, pt.pbo_max if pt else None)
    m_rec, c_rec = m.mlflow_reconciled_trials, cfg.expected_reconciled_trials
    reg_len = len(m.registered_cell_ids) if m.registered_cell_ids else 0
    nf = max(cfg.n_trials_floor, len(m.cells), reg_len, m_rec or 0, c_rec or 0)
    under = (
        (m_rec is not None and m.n_trials_cumulative < m_rec)
        or (c_rec is not None and m.n_trials_cumulative < c_rec)
        or (m_rec is not None and c_rec is not None and m_rec != c_rec)
    )
    n_obs = float(m.n_trials_cumulative)
    if under:
        n_ck = tm.sc(FAIL, n_obs, float(nf), "consumer", "Trial reconciliation mismatch")
    elif m_rec is None:
        n_ck = tm.sc(DISCARD, n_obs, float(nf), "consumer", "Missing mlflow_reconciled_trials")
    else:
        n_ck = tm.sc(
            PASS if m.n_trials_cumulative >= nf else DISCARD, n_obs, float(nf), "consumer", "N"
        )
    cks = {"n_trials_cumulative": n_ck}
    if None in (t1.dsr, t2.dsr) or t1.sharpe_unit != "PER_TRADE" or t2.sharpe_unit != "PER_TRADE":
        cks["dsr"] = tm.sc(DISCARD, None, d_min, d_src, "Missing DSR/unit")
    else:
        d1, d2 = float(t1.dsr or 0.0), float(t2.dsr or 0.0)
        obs = min(d1, d2)
        if not (0.0 <= d1 <= 1.0 and 0.0 <= d2 <= 1.0) or d2 > d1 + 1e-6:
            cks["dsr"] = tm.sc(FAIL, obs, d_min, d_src, "DSR bounds/monotonicity")
        else:
            cks["dsr"] = tm.chk_req(obs >= d_min, d_pok, obs, d_min, d_src, "DSR")
    if t1.pbo is None or t2.pbo is None:
        cks["pbo"] = tm.sc(DISCARD, None, p_max, p_src, "Missing PBO")
    else:
        obs = max(t1.pbo, t2.pbo)
        ok_p = 0.0 <= t1.pbo <= 1.0 and 0.0 <= t2.pbo <= 1.0 and obs < p_max
        cks["pbo"] = tm.chk_req(ok_p, p_pok, obs, p_max, p_src, "PBO < max")
    u_trl = t1.min_trl_unit == t2.min_trl_unit == "TRADE_OBSERVATIONS"
    if None in (t1.min_trl, t2.min_trl, t1.track_length, t2.track_length) or not u_trl:
        cks["min_trl"] = tm.sc(DISCARD, None, None, "consumer", "Missing MinTRL/unit")
    else:
        r1, r2 = float(t1.min_trl or 0.0), float(t2.min_trl or 0.0)
        l1, l2 = int(t1.track_length or 0), int(t2.track_length or 0)
        cks["min_trl"] = tm.chk(
            l1 >= r1 and l2 >= r2, float(min(l1, l2)), max(r1, r2), "consumer", "TRL"
        )
    v_min = cfg.sr_trials_std_min
    u_var = {t1.dsr_trial_variance_source, t2.dsr_trial_variance_source} <= _VALID_VAR_SOURCES
    if None in (t1.sr_trials_std, t2.sr_trials_std) or not u_var:
        cks["sr_trials_std"] = tm.sc(DISCARD, None, v_min, "consumer", "Missing/fallback variance")
    else:
        obs = min(float(t1.sr_trials_std or 0.0), float(t2.sr_trials_std or 0.0))
        cks["sr_trials_std"] = tm.chk(obs >= v_min, obs, v_min, "consumer", "Trial Sharpe std")
    return tm.agg("dsr_pbo_mintrl_true_trial_n", cks, c.producer_gates, "dsr")
