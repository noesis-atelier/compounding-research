"""ADR-0011 statistical & risk gates: Joint SPA/HAC/DoubleML/MAPIE and Rule-612/drawdown."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from statistics import NormalDist
from typing import Any

try:
    import scripts.backtest_manifest_gates as gm
    import scripts.backtest_manifest_schema as sm
    import scripts.backtest_manifest_types as tm
except ModuleNotFoundError:  # pragma: no cover - direct script execution
    import backtest_manifest_gates as gm
    import backtest_manifest_schema as sm
    import backtest_manifest_types as tm

PASS, FAIL, DISCARD = tm.PASS, tm.FAIL, tm.DISCARD


def _active_window_span_days(m: sm.BacktestManifest) -> int | None:
    sp = m.split_config
    spans: list[int] = []
    if m.window == "FIT":
        spans.append(
            (tm.ns_to_utc_date(sp.fit_end_ns) - tm.ns_to_utc_date(sp.fit_start_ns)).days + 1
        )
        if sp.fit_start_date and sp.fit_end_date:
            spans.append(
                (date.fromisoformat(sp.fit_end_date) - date.fromisoformat(sp.fit_start_date)).days
                + 1
            )
    else:
        if sp.holdout_start_ns is not None and sp.holdout_end_ns is not None:
            spans.append(
                (tm.ns_to_utc_date(sp.holdout_end_ns) - tm.ns_to_utc_date(sp.holdout_start_ns)).days
                + 1
            )
        if sp.holdout_start_date and sp.holdout_end_date:
            spans.append(
                (
                    date.fromisoformat(sp.holdout_end_date)
                    - date.fromisoformat(sp.holdout_start_date)
                ).days
                + 1
            )
    if all(c.source_start_date and c.source_end_date for c in m.cells):
        c_min = min(date.fromisoformat(str(c.source_start_date)) for c in m.cells)
        c_max = max(date.fromisoformat(str(c.source_end_date)) for c in m.cells)
        spans.append((c_max - c_min).days + 1)
    return min(spans) if spans else None


def is_rule612_quantized(
    stop_distance: str | float,
    entry_price: float | None = None,
    stop_frac: float | None = None,
    stop_cap: float | None = None,
) -> bool:
    dec = Decimal(stop_distance) if isinstance(stop_distance, str) else Decimal(str(stop_distance))
    if not dec.is_finite() or dec <= 0:
        return False
    if entry_price is None:
        if (dec % Decimal("0.0001")) != Decimal("0"):
            return False
        if (dec % Decimal("0.01")) == Decimal("0"):
            return True
        if stop_cap is not None and dec >= Decimal(str(stop_cap)):
            return False
        return stop_frac is None or dec < Decimal(str(stop_frac)) + Decimal("0.002")
    ep_dec = Decimal(str(entry_price))
    tick = Decimal("0.0001") if ep_dec < Decimal("1.00") else Decimal("0.01")
    if (dec % tick) != Decimal("0"):
        return False
    implied = dec / ep_dec
    if stop_cap is not None and implied > Decimal(str(stop_cap)):
        return False
    return stop_frac is None or abs(implied - Decimal(str(stop_frac))) <= Decimal("0.002")


def eval_spa_hac_gate(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: tm.ConsumerConfig
) -> dict[str, Any]:
    t1, t2, pt = c.tier_1x, c.tier_2x, m.thresholds
    pt_a = pt.spa_alpha if pt else None
    j_a = min(m.joint_spa.tier_1x.spa_alpha, m.joint_spa.tier_2x.spa_alpha) if m.joint_spa else None
    eff_pa = min(pt_a, j_a) if (pt_a is not None and j_a is not None) else pt_a
    spa_a, spa_src, spa_pok = gm.rmax(cfg.spa_alpha, eff_pa)
    cks: dict[str, dict[str, Any]] = {}
    m_reg = set(m.registered_cell_ids) if m.registered_cell_ids is not None else None
    c_reg = set(cfg.expected_cell_ids) if cfg.expected_cell_ids else None
    present = {cell.cell_id for cell in m.cells}
    if m_reg is not None and c.cell_id not in m_reg:
        cks["joint_spa"] = tm.sc(FAIL, 0.0, float(len(m_reg)), "consumer", "Unregistered cell_id")
    elif m.joint_spa is None:
        cks["joint_spa"] = tm.sc(DISCARD, None, spa_a, spa_src, "Missing joint_spa")
    elif m_reg is None:
        cks["joint_spa"] = tm.sc(DISCARD, None, spa_a, spa_src, "Missing registered_cell_ids")
    elif c_reg is None and len(m_reg) < 2:
        cks["joint_spa"] = tm.sc(DISCARD, 1.0, 2.0, "consumer", "Single-cell prereg required")
    else:
        reg = c_reg if c_reg is not None else m_reg
        j1, j2 = m.joint_spa.tier_1x, m.joint_spa.tier_2x
        s1, s2, k_cells = set(j1.cell_ids), set(j2.cell_ids), len(reg)
        cnt_ok = j1.spa_n_models == len(s1) == len(j1.cell_ids) and j2.spa_n_models == len(
            s2
        ) == len(j2.cell_ids)
        span = _active_window_span_days(m)
        max_d = max(j1.spa_n_dates, j2.spa_n_dates)
        if not cnt_ok:
            cks["joint_spa"] = tm.sc(
                FAIL, float(j2.spa_n_models), float(k_cells), "consumer", "SPA count"
            )
        elif span is not None and (span < 1 or max_d > span):
            cks["joint_spa"] = tm.sc(
                FAIL, float(max_d), float(max(0, span)), "consumer", "spa_n_dates > window span"
            )
        elif span is None:
            cks["joint_spa"] = tm.sc(DISCARD, float(max_d), None, "consumer", "Missing window span")
        elif not (s1 <= present and s2 <= present):
            cks["joint_spa"] = tm.sc(
                DISCARD, float(len(present)), float(k_cells), "consumer", "SPA cell missing"
            )
        elif min(j1.spa_n_models, j2.spa_n_models) < k_cells or not (reg <= s1 and reg <= s2):
            obs_k = float(min(j1.spa_n_models, j2.spa_n_models))
            cks["joint_spa"] = tm.sc(DISCARD, obs_k, float(k_cells), "consumer", "spa_n_models < K")
        else:
            p_ok = (
                0.0 <= j1.spa_p_consistent <= j1.spa_p_upper <= 1.0
                and 0.0 <= j2.spa_p_consistent <= j2.spa_p_upper <= 1.0
            )
            p_obs = max(j1.spa_p_upper, j2.spa_p_upper)
            lim = min(spa_a, j_a) if j_a is not None else spa_a
            ok = p_ok and p_obs < lim and max(j1.spa_p_consistent, j2.spa_p_consistent) < lim
            cks["joint_spa"] = tm.chk_req(ok, spa_pok, p_obs, spa_a, spa_src, "Joint SPA")

    n_eff = max(
        cfg.n_trials_floor,
        m.n_trials_cumulative,
        m.mlflow_reconciled_trials or 0,
        cfg.expected_reconciled_trials or 0,
        len(m.cells),
    )
    hlz_c = NormalDist().inv_cdf(1.0 - 0.00135 / max(1, n_eff))
    pt_h = pt.hac_t_min if pt else None
    ph = [v for v in (pt_h, t1.hlz_t_hurdle, t2.hlz_t_hurdle) if v is not None]
    hac_min, hac_src, hac_pok = gm.rmin(
        max(cfg.hac_t_min, hlz_c), max(ph) if pt_h is not None else None
    )
    eff_hac = max(hac_min, max(ph)) if ph else hac_min
    if None in (t1.hac_t, t2.hac_t, t1.hac_lags, t2.hac_lags):
        cks["newey_west_hac"] = tm.sc(DISCARD, None, eff_hac, hac_src, "Missing HAC/lags")
    else:
        h1, h2 = float(t1.hac_t or 0.0), float(t2.hac_t or 0.0)
        raw_ok = (
            (t1.hac_t_raw is None or abs(h1 - round(t1.hac_t_raw, 4)) <= 1e-4)
            and (t2.hac_t_raw is None or abs(h2 - round(t2.hac_t_raw, 4)) <= 1e-4)
            and int(t1.hac_lags or 0) >= 1
            and int(t2.hac_lags or 0) >= 1
        )
        obs = min(h1, h2)
        cks["newey_west_hac"] = tm.chk_req(
            raw_ok and obs >= eff_hac, hac_pok, obs, eff_hac, hac_src, "HAC"
        )

    hs = c.hansen_spa_and_newey_west_hac
    dml, mp = (hs.doubleml, hs.mapie) if hs is not None else (None, None)
    dml_p, dml_src, dml_pok = gm.rmax(cfg.doubleml_p_max, pt.doubleml_p_max if pt else None)
    if dml is None:
        cks["doubleml"] = tm.sc(DISCARD, None, dml_p, dml_src, "Missing DoubleML")
    else:
        ok = 0.0 <= dml.p_value <= 1.0 and dml.ate > cfg.doubleml_ate_min and dml.p_value < dml_p
        cks["doubleml"] = tm.chk_req(ok, dml_pok, dml.p_value, dml_p, dml_src, "DoubleML")

    m_min, m_src, m_pok = gm.rmin(cfg.mapie_min_coverage, pt.mapie_min_coverage if pt else None)
    if mp is None:
        cks["mapie"] = tm.sc(DISCARD, None, m_min, m_src, "Missing MAPIE")
    else:
        ecov, esrc = (
            (m_min, m_src) if m_min >= mp.target_coverage else (mp.target_coverage, "producer")
        )
        ok = (
            0.0 <= mp.empirical_coverage <= 1.0
            and 0.0 < mp.target_coverage < 1.0
            and mp.empirical_coverage >= ecov
        )
        cks["mapie"] = tm.chk_req(ok, m_pok, mp.empirical_coverage, ecov, esrc, "MAPIE")
    return gm.agg("hansen_spa_and_newey_west_hac", cks, c.producer_gates, "joint_spa")


def eval_risk_gate(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: tm.ConsumerConfig
) -> dict[str, Any]:
    t1, t2, pt = c.tier_1x, c.tier_2x, m.thresholds
    c_stop = min(tm.IMMUTABLE_MAX_STOP_FRAC, cfg.rule612_stop_frac_max)
    c_dd = min(tm.IMMUTABLE_MAX_DRAWDOWN_ABS_PCT, cfg.session_drawdown_abs_max_pct)
    s_max, s_src, s_pok = gm.rmax(c_stop, pt.rule612_stop_frac_max if pt else None)
    d_max, d_src, d_pok = gm.rmax(c_dd, pt.session_drawdown_abs_max_pct if pt else None)
    cks: dict[str, dict[str, Any]] = {}
    if cfg.expected_risk_kernel_sha256 and m.risk_kernel_sha256 != cfg.expected_risk_kernel_sha256:
        cks["risk_kernel"] = tm.sc(FAIL, 0.0, 1.0, "consumer", "risk_kernel_sha256 mismatch")
    if (
        None in (t1.stop_frac, t2.stop_frac)
        or t1.stop_distance_unit != "USD_PER_SHARE"
        or t2.stop_distance_unit != "USD_PER_SHARE"
    ):
        cks["rule612_stop"] = tm.sc(DISCARD, None, s_max, s_src, "Missing stop/unit")
    else:
        f1, f2 = float(t1.stop_frac or 0.0), float(t2.stop_frac or 0.0)
        cks["rule612_stop"] = tm.chk_req(
            min(f1, f2) > 0.0 and max(f1, f2) <= s_max, s_pok, max(f1, f2), s_max, s_src, "Rule-612"
        )
    if t1.max_session_drawdown_pct is None or t2.max_session_drawdown_pct is None:
        cks["drawdown_fuse"] = tm.sc(DISCARD, None, d_max, d_src, "Missing drawdown")
    else:
        s_ok = t1.max_session_drawdown_pct <= 0.0 and t2.max_session_drawdown_pct <= 0.0
        dd = max(abs(t1.max_session_drawdown_pct), abs(t2.max_session_drawdown_pct))
        cks["drawdown_fuse"] = tm.chk_req(s_ok and dd <= d_max, d_pok, dd, d_max, d_src, "Drawdown")
    q1_bad = t1.stop_distance is not None and not is_rule612_quantized(
        t1.stop_distance, t1.entry_price, t1.stop_frac, s_max
    )
    q2_bad = t2.stop_distance is not None and not is_rule612_quantized(
        t2.stop_distance, t2.entry_price, t2.stop_frac, s_max
    )
    if t1.rule612_quantized is False or t2.rule612_quantized is False:
        cks["quantized"] = tm.sc(FAIL, 0.0, 1.0, "consumer", "rule612_quantized=False")
    elif q1_bad or q2_bad:
        cks["quantized"] = tm.sc(
            FAIL, 0.0, s_max, s_src, "stop_distance violates Rule-612 tick or stop cap"
        )
    elif None in (
        t1.rule612_quantized,
        t2.rule612_quantized,
        t1.stop_distance,
        t2.stop_distance,
        t1.entry_price,
        t2.entry_price,
    ):
        cks["quantized"] = tm.sc(
            DISCARD, None, 1.0, "consumer", "Missing stop_distance, entry_price, or quantized"
        )
    else:
        cks["quantized"] = tm.sc(PASS, 1.0, 1.0, "consumer", "Rule-612 tick verified")
    return gm.agg("decimal_rule612_and_drawdown_invariants", cks, c.producer_gates, "rule612_stop")
