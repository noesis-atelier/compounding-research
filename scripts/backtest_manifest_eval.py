"""ADR-0011 SPA/HAC/DoubleML/MAPIE, risk, local port, early-entry, holdout & cell evaluation."""

from __future__ import annotations

from statistics import NormalDist
from typing import Any

from sota_convergence.contracts import ConvergenceTrack
from sota_convergence.tracks import TRACK_REGISTRY

try:
    import scripts.backtest_manifest_gates as gm
    import scripts.backtest_manifest_schema as sm
except ModuleNotFoundError:  # pragma: no cover - direct script execution
    import backtest_manifest_gates as gm
    import backtest_manifest_schema as sm

_TRADING_GATES = TRACK_REGISTRY[ConvergenceTrack.TRADING].mandatory_gates
PASS, FAIL, DISCARD = gm.PASS, gm.FAIL, gm.DISCARD


def _eval_spa_hac(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: gm.ConsumerConfig
) -> dict[str, Any]:
    t1, t2, pt = c.tier_1x, c.tier_2x, m.thresholds
    k_cells = max(len(m.cells), len(cfg.expected_cell_ids))
    p_alpha = pt.spa_alpha if pt else None
    if m.joint_spa is not None:
        ja = min(m.joint_spa.tier_1x.spa_alpha, m.joint_spa.tier_2x.spa_alpha)
        p_alpha = ja if p_alpha is None else min(p_alpha, ja)
    spa_a, spa_src = gm.rmax(cfg.spa_alpha, p_alpha)
    cks: dict[str, dict[str, Any]] = {}
    if m.joint_spa is None:
        cks["joint_spa"] = gm.sc(DISCARD, None, spa_a, spa_src, "Missing joint_spa")
    else:
        j1, j2 = m.joint_spa.tier_1x, m.joint_spa.tier_2x
        s1, s2 = set(j1.cell_ids), set(j2.cell_ids)
        cov_ok = (
            min(j1.spa_n_models, j2.spa_n_models, len(s1), len(s2)) >= k_cells
            and c.cell_id in s1
            and c.cell_id in s2
        )
        if not cov_ok:
            obs_k = float(min(j1.spa_n_models, j2.spa_n_models))
            cks["joint_spa"] = gm.sc(DISCARD, obs_k, float(k_cells), "consumer", "spa_n_models < K")
        else:
            p_ok = (
                0.0 <= j1.spa_p_consistent <= j1.spa_p_upper <= 1.0
                and 0.0 <= j2.spa_p_consistent <= j2.spa_p_upper <= 1.0
            )
            p_obs = max(j1.spa_p_upper, j2.spa_p_upper)
            ok = p_ok and p_obs < spa_a and max(j1.spa_p_consistent, j2.spa_p_consistent) < spa_a
            cks["joint_spa"] = gm.chk(ok, p_obs, spa_a, spa_src, "Joint SPA")

    n_eff = max(cfg.n_trials_floor, m.n_trials_cumulative)
    hlz_c = NormalDist().inv_cdf(1.0 - 0.00135 / max(1, n_eff))
    ph = [
        v for v in (pt.hac_t_min if pt else None, t1.hlz_t_hurdle, t2.hlz_t_hurdle) if v is not None
    ]
    hac_min, hac_src = gm.rmin(max(cfg.hac_t_min, hlz_c), max(ph) if ph else None)
    if None in (t1.hac_t, t2.hac_t, t1.hac_lags, t2.hac_lags):
        cks["newey_west_hac"] = gm.sc(DISCARD, None, hac_min, hac_src, "Missing HAC/lags")
    else:
        h1, h2 = float(t1.hac_t or 0.0), float(t2.hac_t or 0.0)
        raw_ok = (
            (t1.hac_t_raw is None or abs(h1 - round(t1.hac_t_raw, 4)) <= 1e-4)
            and (t2.hac_t_raw is None or abs(h2 - round(t2.hac_t_raw, 4)) <= 1e-4)
            and int(t1.hac_lags or 0) >= 1
            and int(t2.hac_lags or 0) >= 1
        )
        obs = min(h1, h2)
        cks["newey_west_hac"] = gm.chk(
            raw_ok and obs >= hac_min, obs, hac_min, hac_src, "HAC vs HLZ"
        )

    hs = c.hansen_spa_and_newey_west_hac
    dml, mp = (hs.doubleml, hs.mapie) if hs is not None else (None, None)
    dml_p, dml_src = gm.rmax(cfg.doubleml_p_max, pt.doubleml_p_max if pt else None)
    if dml is None:
        cks["doubleml"] = gm.sc(DISCARD, None, dml_p, dml_src, "Missing DoubleML")
    else:
        ok = 0.0 <= dml.p_value <= 1.0 and dml.ate > cfg.doubleml_ate_min and dml.p_value < dml_p
        cks["doubleml"] = gm.chk(ok, dml.p_value, dml_p, dml_src, "DoubleML")

    m_min, m_src = gm.rmin(cfg.mapie_min_coverage, pt.mapie_min_coverage if pt else None)
    if mp is None:
        cks["mapie"] = gm.sc(DISCARD, None, m_min, m_src, "Missing MAPIE")
    else:
        ecov, esrc = (
            (m_min, m_src) if m_min >= mp.target_coverage else (mp.target_coverage, "producer")
        )
        ok = (
            0.0 <= mp.empirical_coverage <= 1.0
            and 0.0 < mp.target_coverage < 1.0
            and mp.empirical_coverage >= ecov
        )
        cks["mapie"] = gm.chk(ok, mp.empirical_coverage, ecov, esrc, "MAPIE")
    return gm.agg("hansen_spa_and_newey_west_hac", cks, c.producer_gates, "joint_spa")


def _eval_risk(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: gm.ConsumerConfig
) -> dict[str, Any]:
    t1, t2, pt = c.tier_1x, c.tier_2x, m.thresholds
    s_max, s_src = gm.rmax(cfg.rule612_stop_frac_max, pt.rule612_stop_frac_max if pt else None)
    d_max, d_src = gm.rmax(
        cfg.session_drawdown_abs_max_pct, pt.session_drawdown_abs_max_pct if pt else None
    )
    cks: dict[str, dict[str, Any]] = {}
    if cfg.expected_risk_kernel_sha256 and m.risk_kernel_sha256 != cfg.expected_risk_kernel_sha256:
        cks["risk_kernel"] = gm.sc(FAIL, 0.0, 1.0, "consumer", "risk_kernel_sha256 mismatch")
    if (
        None in (t1.stop_frac, t2.stop_frac)
        or t1.stop_distance_unit != "USD_PER_SHARE"
        or t2.stop_distance_unit != "USD_PER_SHARE"
    ):
        cks["rule612_stop"] = gm.sc(DISCARD, None, s_max, s_src, "Missing stop/unit")
    else:
        f1, f2 = float(t1.stop_frac or 0.0), float(t2.stop_frac or 0.0)
        cks["rule612_stop"] = gm.chk(
            min(f1, f2) > 0.0 and max(f1, f2) <= s_max, max(f1, f2), s_max, s_src, "Rule-612"
        )
    if t1.max_session_drawdown_pct is None or t2.max_session_drawdown_pct is None:
        cks["drawdown_fuse"] = gm.sc(DISCARD, None, d_max, d_src, "Missing drawdown")
    else:
        s_ok = t1.max_session_drawdown_pct <= 0.0 and t2.max_session_drawdown_pct <= 0.0
        dd = max(abs(t1.max_session_drawdown_pct), abs(t2.max_session_drawdown_pct))
        cks["drawdown_fuse"] = gm.chk(s_ok and dd <= d_max, dd, d_max, d_src, "Drawdown fuse")
    if t1.rule612_quantized is False or t2.rule612_quantized is False:
        cks["quantized"] = gm.sc(FAIL, 0.0, 1.0, "consumer", "Not quantized")
    elif None in (t1.rule612_quantized, t2.rule612_quantized):
        cks["quantized"] = gm.sc(DISCARD, None, 1.0, "consumer", "Missing quantized flag")
    return gm.agg("decimal_rule612_and_drawdown_invariants", cks, c.producer_gates, "rule612_stop")


def _eval_early_entry(c: sm.CellEvidence, cfg: gm.ConsumerConfig) -> dict[str, Any]:
    ec, thr = c.early_entry_control, cfg.early_entry_hac_t_min
    if ec is None or ec.status == "NOT_COMPUTED":
        return gm.sc(DISCARD, None, thr, "consumer", "Early-entry NOT_COMPUTED")
    if None in (ec.control_mean_bps_2x, ec.edge_vs_control_hac_t, ec.delay_bars):
        return gm.sc(DISCARD, None, thr, "consumer", "Incomplete early-entry")
    d_ok = cfg.control_entry_delay_bars is None or ec.delay_bars == cfg.control_entry_delay_bars
    tv, cm = float(ec.edge_vs_control_hac_t or 0.0), float(ec.control_mean_bps_2x or 0.0)
    ok = c.all_triggers_scored and d_ok and c.tier_2x.mean_bps > cm and tv >= thr
    return gm.chk(ok, tv, thr, "consumer", "Delayed-entry comparison")


def _eval_vol_gating(c: sm.CellEvidence) -> dict[str, Any]:
    vg = c.vol_gating_ablation
    if vg is None or vg.status == "NOT_COMPUTED":
        return gm.sc(DISCARD, None, 0.0, "consumer", "Vol-gating NOT_COMPUTED")
    if None in (
        vg.vol_surface_arbitrage_free,
        vg.baseline_brier,
        vg.gated_brier,
        vg.baseline_crps,
        vg.gated_crps,
    ):
        return gm.sc(DISCARD, None, 0.0, "consumer", "Incomplete vol-gating")
    bi = float(vg.baseline_brier or 0.0) - float(vg.gated_brier or 0.0)
    ci = float(vg.baseline_crps or 0.0) - float(vg.gated_crps or 0.0)
    return gm.chk(
        bool(vg.vol_surface_arbitrage_free) and bi > 0.0 and ci > 0.0,
        bi,
        0.0,
        "consumer",
        "Vol-gating",
    )


def _eval_stress(c: sm.CellEvidence, cfg: gm.ConsumerConfig) -> dict[str, Any]:
    sr = c.stress_regimes
    if sr is None or sr.status == "UNAVAILABLE_NO_FIT_VINTAGE":
        return {
            "status": "UNAVAILABLE_NO_FIT_VINTAGE",
            "judged": False,
            "notes": "ALFRED vintage unavailable.",
        }
    if sr.vixcls_ge_30_mean_bps_2x is None or sr.bamlh0a0hym2_ge_6_mean_bps_2x is None:
        return {"status": DISCARD.value, "judged": False, "notes": "Incomplete stress metrics."}
    ok = (
        min(sr.vixcls_ge_30_mean_bps_2x, sr.bamlh0a0hym2_ge_6_mean_bps_2x)
        >= cfg.stress_min_mean_bps_2x
    )
    return {
        "status": (PASS if ok else FAIL).value,
        "judged": True,
        "notes": "Stress regimes evaluated.",
    }


def _eval_holdout(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: gm.ConsumerConfig
) -> dict[str, Any]:
    h, sp, wall, thr = c.holdout, m.split_config, sm.PREWALL_WALL_NS, cfg.holdout_min_mean_bps_2x
    if h is None and m.window == "HOLDOUT":
        hs, he = sp.holdout_start_ns, sp.holdout_end_ns
        dp = (
            hs is not None
            and he is not None
            and sp.fit_end_ns < hs <= he <= wall
            and c.min_input_ts_ns is not None
            and c.min_input_ts_ns >= hs
            and c.max_label_end_ns <= he
        )
        ok = dp and c.tier_2x.n_trades >= cfg.holdout_min_trades and c.tier_2x.mean_bps > thr
        return {
            **gm.chk(ok, c.tier_2x.mean_bps, thr, "consumer", "HOLDOUT"),
            "disjoint_prewall": dp,
        }
    if h is None:
        return {
            **gm.sc(DISCARD, None, thr, "consumer", "Holdout missing"),
            "disjoint_prewall": False,
        }
    dp = sp.fit_end_ns < h.start_ns <= h.end_ns <= wall
    ok = (
        dp
        and h.prereg_sha256 == m.prereg_sha256
        and h.n_trades >= cfg.holdout_min_trades
        and h.mean_bps_2x > thr
    )
    return {**gm.chk(ok, h.mean_bps_2x, thr, "consumer", "Holdout"), "disjoint_prewall": dp}


def evaluate_cell_verdict(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: gm.ConsumerConfig, ineligible: list[str]
) -> dict[str, Any]:
    mac_ok = (not m.live_execution_enabled) and m.broker_ports_open == 0
    mac_sc = gm.chk(mac_ok, float(m.broker_ports_open), 0.0, "consumer", "MAC_BROKER_PORTS=0")
    gate_map = {
        "pit_causal_wall_2026_10_15": gm.eval_pit_gate(m, c, cfg),
        "hftbacktest_1x_2x_cost_parity": gm.eval_costs_gate(m, c, cfg),
        "cpcv_min_16_samples": gm.eval_cpcv_gate(m, c, cfg),
        "dsr_pbo_mintrl_true_trial_n": gm.eval_dsr_pbo_gate(m, c, cfg),
        "hansen_spa_and_newey_west_hac": _eval_spa_hac(m, c, cfg),
        "decimal_rule612_and_drawdown_invariants": _eval_risk(m, c, cfg),
        "mac_broker_ports_zero": gm.agg(
            "mac_broker_ports_zero",
            {"local_and_manifest_ports": mac_sc},
            c.producer_gates,
            "local_and_manifest_ports",
        ),
    }
    ordered = {gid: gate_map[gid] for gid in _TRADING_GATES}
    ee, vol, stress, holdout = (
        _eval_early_entry(c, cfg),
        _eval_vol_gating(c),
        _eval_stress(c, cfg),
        _eval_holdout(m, c, cfg),
    )
    all_7 = all(g["status"] == PASS.value for g in ordered.values())
    ee_ok = ee["status"] == PASS.value if cfg.require_early_entry else ee["status"] != FAIL.value
    vol_ok = (
        vol["status"] == PASS.value
        if cfg.require_vol_gating_ablation
        else vol["status"] != FAIL.value
    )
    admitted = (
        (not ineligible)
        and all_7
        and ee_ok
        and vol_ok
        and stress["status"] != FAIL.value
        and c.tier_2x.cpcv_oos_splits_p05_bps > cfg.ratchet_baseline_score
    )
    export_ok = admitted and ee["status"] == PASS.value and holdout["status"] == PASS.value
    r_scores = (
        {
            "baseline_score": cfg.ratchet_baseline_score,
            "candidate_score": c.tier_2x.cpcv_oos_splits_p05_bps,
            "metric": "tier_2x.cpcv_oos_splits_p05_bps",
            "comparator": ">",
        }
        if admitted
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
        "early_entry": ee,
        "vol_gating_ablation": vol,
        "stress_regimes": stress,
        "holdout": holdout,
        "ratchet_scores": r_scores,
        "cell_admitted": admitted,
        "export_eligible": export_ok,
    }
