"""Core ADR-0011 TRADING gate evaluators: 1x/2x costs, CPCV, and DSR/PBO/MinTRL."""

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


def _rbound(c: float, p: float | None, gt: bool) -> tuple[float, str, bool]:
    if p is None:
        return float(c), "missing_producer_threshold", False
    if (c > p) if gt else (c < p):
        return float(c), "consumer", True
    return (float(p), "producer", True) if p != c else (float(c), "both", True)


def rmin(c: float, p: float | None) -> tuple[float, str, bool]:
    return _rbound(c, p, True)


def rmax(c: float, p: float | None) -> tuple[float, str, bool]:
    return _rbound(c, p, False)


def agg(gid: str, cks: dict[str, dict[str, Any]], pg: dict[str, bool], pri: str) -> dict[str, Any]:
    fails = [k for k, v in cks.items() if v["status"] == FAIL.value]
    discs = [k for k, v in cks.items() if v["status"] == DISCARD.value]
    if fails or discs:
        ks, st = (fails, FAIL) if fails else (discs, DISCARD)
        gov, note = cks[ks[0]], "; ".join(f"{k}: {cks[k]['notes']}" for k in ks)
    elif pg.get(gid) is False:
        gov, st, note = cks[pri], DISCARD, f"Producer vetoed {gid}."
    else:
        gov, st, note = cks[pri], PASS, "All criteria satisfied."
    d = {"gate_id": gid, "status": st.value, "observed": gov["observed"], "notes": note}
    e = {"effective_threshold": gov["effective_threshold"], "subchecks": cks}
    return d | e | {"threshold_source": gov["threshold_source"]}


def eval_costs_gate(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: tm.ConsumerConfig
) -> dict[str, Any]:
    t1, t2, pt = c.tier_1x, c.tier_2x, m.thresholds
    c_min, c_src, c_pok = rmin(
        cfg.cost_bps_per_side_1x_min, pt.cost_bps_per_side_1x_min if pt else None
    )
    l1_min, l1_src, l1_pok = rmin(cfg.l1_coverage_min, pt.l1_coverage_min if pt else None)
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
    return agg("hftbacktest_1x_2x_cost_parity", cks, c.producer_gates, "cost_tier_parity")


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
    s_min, s_src, s_pok = rmin(float(cfg.cpcv_min_samples), ps_flt)
    eff_s = max(s_min, float(tier_min)) if tier_min is not None else s_min
    pp = float(pt.cpcv_min_oos_paths) if pt and pt.cpcv_min_oos_paths is not None else None
    p_min, p_src, p_pok = rmin(float(cfg.cpcv_min_oos_paths), pp)
    ok_s = (
        t1.cpcv_splits == t2.cpcv_splits == es
        and t1.cpcv_oos_paths == t2.cpcv_oos_paths == ep
        and _q_ord(t1)
        and _q_ord(t2)
    )
    p_obs = min(t1.cpcv_oos_paths, t2.cpcv_oos_paths)
    p05, p05_m = t2.cpcv_oos_splits_p05_bps, cfg.cpcv_p05_min_bps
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
    return agg("cpcv_min_16_samples", cks, c.producer_gates, "samples")


def eval_dsr_pbo_gate(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: tm.ConsumerConfig
) -> dict[str, Any]:
    t1, t2, pt = c.tier_1x, c.tier_2x, m.thresholds
    d_min, d_src, d_pok = rmin(cfg.dsr_min, pt.dsr_min if pt else None)
    p_max, p_src, p_pok = rmax(cfg.pbo_max, pt.pbo_max if pt else None)
    m_rec, c_rec = m.mlflow_reconciled_trials, cfg.expected_reconciled_trials
    reg_len = len(m.registered_cell_ids) if m.registered_cell_ids else 0
    nf = max(cfg.n_trials_floor, len(m.cells), reg_len, m_rec or 0, c_rec or 0)
    n_obs = float(m.n_trials_cumulative)
    under = (m_rec is not None and m.n_trials_cumulative < m_rec) or (
        c_rec is not None and m.n_trials_cumulative < c_rec
    )
    if under:
        n_ck = tm.sc(FAIL, n_obs, float(nf), "consumer", "Under-reported n_trials_cumulative")
    elif m_rec is None or c_rec is None:
        n_ck = tm.sc(
            DISCARD, n_obs, float(nf), "consumer", "Missing reconciled or expected trial count"
        )
    elif not (m.n_trials_cumulative == m_rec == c_rec):
        n_ck = tm.sc(
            DISCARD, n_obs, float(nf), "consumer", "Trial count mismatch vs reconciliation"
        )
    elif m.n_trials_cumulative < nf:
        n_ck = tm.sc(DISCARD, n_obs, float(nf), "consumer", "n_trials_cumulative below floor")
    else:
        n_ck = tm.sc(PASS, n_obs, float(nf), "consumer", "Exact 3-way reconciled N")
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
    return agg("dsr_pbo_mintrl_true_trial_n", cks, c.producer_gates, "dsr")
