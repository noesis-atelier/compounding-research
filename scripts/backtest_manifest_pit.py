"""ADR-0011 Gate 1 & holdout evaluator: pre-wall bounds, split membership & PIT causality."""

from __future__ import annotations

from typing import Any

try:
    import scripts.backtest_manifest_schema as sm
    import scripts.backtest_manifest_types as tm
except ModuleNotFoundError:  # pragma: no cover - direct script execution
    import backtest_manifest_schema as sm
    import backtest_manifest_types as tm

PASS, FAIL, DISCARD = tm.PASS, tm.FAIL, tm.DISCARD


def _active_split_dates(m: sm.BacktestManifest) -> tuple[str | None, str | None]:
    sp = m.split_config
    if m.window == "FIT":
        ns_s, ns_e = (
            tm.ns_to_utc_date(sp.fit_start_ns).isoformat(),
            tm.ns_to_utc_date(sp.fit_end_ns).isoformat(),
        )
        s_d = max(sp.fit_start_date, ns_s) if sp.fit_start_date else ns_s
        e_d = min(sp.fit_end_date, ns_e) if sp.fit_end_date else ns_e
        return s_d, e_d
    hs, he = sp.holdout_start_ns, sp.holdout_end_ns
    ns_s = tm.ns_to_utc_date(hs).isoformat() if hs is not None else None
    ns_e = tm.ns_to_utc_date(he).isoformat() if he is not None else None
    s_d = (
        max(sp.holdout_start_date, ns_s)
        if sp.holdout_start_date and ns_s
        else (sp.holdout_start_date or ns_s)
    )
    e_d = (
        min(sp.holdout_end_date, ns_e)
        if sp.holdout_end_date and ns_e
        else (sp.holdout_end_date or ns_e)
    )
    return s_d, e_d


def _present_ts_violations(m: sm.BacktestManifest, c: sm.CellEvidence, eff_wall: int) -> list[str]:
    sp = m.split_config
    si, ei = c.min_input_ts_ns, c.max_input_ts_ns
    sl, el = c.min_label_start_ns, c.max_label_end_ns
    present = tuple(t for t in (si, ei, sl, el) if t is not None)
    errs: list[str] = []
    if any(t > eff_wall for t in present):
        errs.append("cell > effective wall")
    if si is not None and si > ei:
        errs.append("src_start > src_end")
    if sl is not None and sl > el:
        errs.append("lbl_start > lbl_end")
    if m.window == "FIT":
        if any(t < sp.fit_start_ns or t > sp.fit_end_ns for t in present):
            errs.append("FIT ts outside fit window")
    else:
        hs, he = sp.holdout_start_ns, sp.holdout_end_ns
        if hs is None or he is None:
            errs.append("HOLDOUT missing bounds")
        if hs is not None and any(t < hs for t in present):
            errs.append("HOLDOUT ts < holdout_start")
        if he is not None and any(t > he for t in present):
            errs.append("HOLDOUT ts > holdout_end")
    return errs


def _pit_violations(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: tm.ConsumerConfig
) -> tuple[list[str], int]:
    sp, abs_wall, abs_cut = m.split_config, tm.PREWALL_WALL_NS, tm.PREWALL_CUTOFF_DATE
    cfg_wall = cfg.expected_wall_ns if cfg.expected_wall_ns is not None else abs_wall
    eff_wall = min(abs_wall, cfg_wall, sp.wall_ns)
    eff_cut = min(abs_cut, tm.ns_to_utc_date(eff_wall).isoformat())
    hs, he = sp.holdout_start_ns, sp.holdout_end_ns
    is_f, us = m.window == "FIT", m.universe_selected_at_ns
    dts = (c.source_start_date, c.source_end_date, c.label_start_date, c.label_end_date)
    sp_dts = (sp.fit_start_date, sp.fit_end_date, sp.holdout_start_date, sp.holdout_end_date)
    act_s, act_e = _active_split_dates(m)
    date_oob = any(
        d is not None and ((act_s is not None and d < act_s) or (act_e is not None and d > act_e))
        for d in dts
    )
    rules = (
        (
            sp.wall_ns > abs_wall or sp.fit_end_ns > eff_wall or sp.fit_start_ns > sp.fit_end_ns,
            "split > wall",
        ),
        (
            (hs is not None and (hs <= sp.fit_end_ns or hs > eff_wall))
            or (he is not None and (he <= sp.fit_end_ns or he > eff_wall))
            or (hs is not None and he is not None and hs > he),
            "holdout",
        ),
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
        (any(d is not None and d > eff_cut for d in sp_dts), f"split date > {eff_cut}"),
        (
            cfg.expected_fit_start_ns is not None and sp.fit_start_ns != cfg.expected_fit_start_ns,
            "fs",
        ),
        (cfg.expected_fit_end_ns is not None and sp.fit_end_ns != cfg.expected_fit_end_ns, "fe"),
        (cfg.expected_holdout_start_ns is not None and hs != cfg.expected_holdout_start_ns, "hs"),
        (cfg.expected_holdout_end_ns is not None and he != cfg.expected_holdout_end_ns, "he"),
        (cfg.expected_wall_ns is not None and sp.wall_ns != cfg.expected_wall_ns, "wall bind"),
        (is_f and m.holdout_rows_accessed > 0, "FIT accessed holdout"),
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
        (any(d is not None and d > eff_cut for d in dts), f"date > {eff_cut}"),
        (date_oob, "cell date outside active split window"),
        (us is not None and us > sp.fit_start_ns, "universe lookahead"),
        (c.truth_definition_id is not None and c.truth_definition_id == c.definition_id, "truth"),
    )
    errs = [msg for violated, msg in rules if violated]
    errs.extend(_present_ts_violations(m, c, eff_wall))
    return errs, eff_wall


def eval_pit_gate(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: tm.ConsumerConfig
) -> dict[str, Any]:
    mx = max(c.max_input_ts_ns, c.max_label_end_ns)
    dts = (c.source_start_date, c.source_end_date, c.label_start_date, c.label_end_date)
    bad, eff_wall = _pit_violations(m, c, cfg)
    miss = (
        c.min_input_ts_ns is None
        or (m.window == "HOLDOUT" and c.min_label_start_ns is None)
        or any(d is None for d in dts)
    )
    bst = FAIL if bad else (DISCARD if miss else PASS)
    bnote = "; ".join(bad) if bad else ("Missing chronological bounds" if miss else "OK")
    cks: dict[str, dict[str, Any]] = {
        "prewall_bounds": tm.sc(bst, float(mx), float(eff_wall), "consumer", bnote)
    }
    if m.catalog_snapshot_sha256 is None:
        cks["catalog_snapshot"] = tm.sc(
            DISCARD, None, 1.0, "consumer", "Missing catalog_snapshot_sha256"
        )
    if c.truth_definition_sha256 is None:
        cks["truth_definition"] = tm.sc(
            DISCARD, None, 1.0, "consumer", "Missing truth_definition_sha256"
        )
    ui = cfg.prereg_unused_inputs
    unused = set(ui.get("*", ())) | set(ui.get(c.cell_id, ()))
    for name in ("bar_close", "finra_t1_lag", "sec_acceptance"):
        cnt = getattr(c.causality, name) if c.causality is not None else None
        if cnt is None:
            cks[name] = tm.sc(DISCARD, None, 0.0, "consumer", f"Missing {name}")
        elif cnt.violations is not None and cnt.violations > 0:
            cks[name] = tm.sc(FAIL, float(cnt.violations), 0.0, "consumer", "Violations > 0")
        elif cnt.eligible is not None and cnt.checked is not None and cnt.checked > cnt.eligible:
            cks[name] = tm.sc(FAIL, float(cnt.checked), float(cnt.eligible), "consumer", "ch>el")
        elif cnt.eligible is None or cnt.checked is None or cnt.violations is None:
            cks[name] = tm.sc(DISCARD, None, 0.0, "consumer", "Partial causality counts")
        elif cnt.checked < cnt.eligible:
            cks[name] = tm.sc(
                DISCARD, float(cnt.checked), float(cnt.eligible), "consumer", "partial"
            )
        elif cnt.eligible == 0 and name not in unused:
            cks[name] = tm.sc(DISCARD, 0.0, 1.0, "consumer", "Zero eligible unattested")
        else:
            cks[name] = tm.sc(PASS, 0.0, 0.0, "consumer", "Zero violations")
    return tm.agg("pit_causal_wall_2026_10_15", cks, c.producer_gates, "prewall_bounds")


def eval_holdout(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: tm.ConsumerConfig, pit_st: str
) -> dict[str, Any]:
    sp, wall, thr = m.split_config, tm.PREWALL_WALL_NS, cfg.holdout_min_mean_bps_2x
    eff_wall = min(
        wall, cfg.expected_wall_ns if cfg.expected_wall_ns is not None else wall, sp.wall_ns
    )
    pit_ok, pit_fail = pit_st == PASS.value, pit_st == FAIL.value
    if m.window == "HOLDOUT":
        hs, he = sp.holdout_start_ns, sp.holdout_end_ns
        bounds_ok = hs is not None and he is not None and sp.fit_end_ns < hs <= he <= eff_wall
        ts_errs = _present_ts_violations(m, c, eff_wall)
        has_starts = c.min_input_ts_ns is not None and c.min_label_start_ns is not None
        dp = pit_ok and bounds_ok and not ts_errs and has_starts
        m_fail = (
            pit_fail
            or not bounds_ok
            or bool(ts_errs)
            or c.tier_2x.n_trades < cfg.holdout_min_trades
            or c.tier_2x.mean_bps <= thr
        )
        st = FAIL if m_fail else (PASS if dp else DISCARD)
        return {
            **tm.sc(st, c.tier_2x.mean_bps, thr, "consumer", "HOLDOUT"),
            "disjoint_prewall": dp,
            "paired_verified": False,
        }
    h = c.holdout
    if h is None:
        return {
            **tm.sc(DISCARD, None, thr, "consumer", "Requires paired HOLDOUT manifest"),
            "disjoint_prewall": False,
            "paired_verified": False,
        }
    h_bounds_ok = sp.fit_end_ns < h.start_ns <= h.end_ns <= eff_wall
    dp = pit_ok and h_bounds_ok
    h_fail = (
        pit_fail
        or not h_bounds_ok
        or h.prereg_sha256 != m.prereg_sha256
        or h.n_trades < cfg.holdout_min_trades
        or h.mean_bps_2x <= thr
    )
    st, note = (
        (FAIL, "Invalid holdout") if h_fail else (DISCARD, "Advisory only; paired HOLDOUT required")
    )
    return {
        **tm.sc(st, h.mean_bps_2x, thr, "consumer", note),
        "disjoint_prewall": dp,
        "paired_verified": False,
    }
