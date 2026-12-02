"""ADR-0011 Gate 1 & holdout evaluator: pre-wall bounds, split membership & PIT causality."""

from __future__ import annotations

from datetime import date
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
_EPOCH = date(1970, 1, 1)
_DAY_NS = 86_400_000_000_000


def _date_start_ns(d_str: str) -> int:
    return (date.fromisoformat(d_str) - _EPOCH).days * _DAY_NS


def _date_end_ns(d_str: str) -> int:
    return _date_start_ns(d_str) + _DAY_NS - 1


def _effective_wall(m: sm.BacktestManifest, cfg: tm.ConsumerConfig) -> tuple[int, str]:
    abs_wall = tm.PREWALL_WALL_NS
    cfg_wall = cfg.expected_wall_ns if cfg.expected_wall_ns is not None else abs_wall
    eff_wall = min(abs_wall, cfg_wall, m.split_config.wall_ns)
    eff_cut = min(tm.PREWALL_CUTOFF_DATE, tm.ns_to_utc_date(eff_wall).isoformat())
    return eff_wall, eff_cut


def _window_bounds(
    s_ns: int | None,
    e_ns: int | None,
    s_dt: str | None,
    e_dt: str | None,
    eff_wall: int,
    eff_cut: str,
) -> tuple[int | None, int, str | None, str]:
    s_ns_v = [v for v in (s_ns, _date_start_ns(s_dt) if s_dt else None) if v is not None]
    e_ns_v = [v for v in (e_ns, _date_end_ns(e_dt) if e_dt else None, eff_wall) if v is not None]
    ns_s = tm.ns_to_utc_date(s_ns).isoformat() if s_ns is not None else None
    ns_e = tm.ns_to_utc_date(e_ns).isoformat() if e_ns is not None else None
    s_dt_v = [v for v in (s_dt, ns_s) if v]
    e_dt_v = [v for v in (e_dt, ns_e, eff_cut) if v]
    return (
        max(s_ns_v) if s_ns_v else None,
        min(e_ns_v),
        max(s_dt_v) if s_dt_v else None,
        min(e_dt_v),
    )


def _split_bounds(
    sp: sm.SplitConfig, eff_wall: int, eff_cut: str
) -> tuple[tuple[int, int, str, str], tuple[int | None, int, str | None, str]]:
    fs, fe, fsd, fed = _window_bounds(
        sp.fit_start_ns, sp.fit_end_ns, sp.fit_start_date, sp.fit_end_date, eff_wall, eff_cut
    )
    hold = _window_bounds(
        sp.holdout_start_ns,
        sp.holdout_end_ns,
        sp.holdout_start_date,
        sp.holdout_end_date,
        eff_wall,
        eff_cut,
    )
    return (int(fs or sp.fit_start_ns), fe, str(fsd), fed), hold


def _holdout_split_invalid(
    sp: sm.SplitConfig,
    fit_b: tuple[int, int, str, str],
    hold_b: tuple[int | None, int, str | None, str],
    eff_wall: int,
    *,
    require_end: bool,
) -> bool:
    _, fit_e_ns, _, fit_e_dt = fit_b
    hold_s_ns, hold_e_ns, hold_s_dt, hold_e_dt = hold_b
    hs, he = sp.holdout_start_ns, sp.holdout_end_ns
    has_end = require_end or he is not None or sp.holdout_end_date is not None
    return (
        (hs is not None and hs > eff_wall)
        or (he is not None and he > eff_wall)
        or (hold_s_ns is not None and (hold_s_ns > hold_e_ns or hold_s_ns <= fit_e_ns))
        or (hold_s_dt is not None and (hold_s_dt > hold_e_dt or hold_s_dt <= fit_e_dt))
        or (has_end and (hold_e_ns <= fit_e_ns or hold_e_dt <= fit_e_dt))
    )


def _present_bound_violations(
    m: sm.BacktestManifest, c: sm.CellEvidence, eff_wall: int, eff_cut: str
) -> list[str]:
    fit_b, hold_b = _split_bounds(m.split_config, eff_wall, eff_cut)
    fit_e_ns, fit_e_dt = fit_b[1], fit_b[3]
    eff_s_ns, eff_e_ns, eff_s_dt, eff_e_dt = fit_b if m.window == "FIT" else hold_b
    si, ei = c.min_input_ts_ns, c.max_input_ts_ns
    sl, el = c.min_label_start_ns, c.max_label_end_ns
    ts_present = tuple(t for t in (si, ei, sl, el) if t is not None)
    dts = (c.source_start_date, c.source_end_date, c.label_start_date, c.label_end_date)
    dt_present = tuple(d for d in dts if d is not None)
    errs: list[str] = []
    if (eff_s_ns is not None and eff_s_ns > eff_e_ns) or (
        eff_s_dt is not None and eff_s_dt > eff_e_dt
    ):
        errs.append("contradictory active window bounds")
    if si is not None and si > ei:
        errs.append("src_start > src_end")
    if sl is not None and sl > el:
        errs.append("lbl_start > lbl_end")
    if c.source_start_date and c.source_end_date and c.source_start_date > c.source_end_date:
        errs.append("src_dt")
    if c.label_start_date and c.label_end_date and c.label_start_date > c.label_end_date:
        errs.append("lbl_dt")
    if eff_s_ns is not None and any(t < eff_s_ns for t in ts_present):
        errs.append("ts < active window start")
    if any(t > eff_e_ns for t in ts_present):
        errs.append("ts > active window end")
    if eff_s_dt is not None and any(d < eff_s_dt for d in dt_present):
        errs.append("date < active window start")
    if any(d > eff_e_dt for d in dt_present):
        errs.append("date > active window end")
    if m.window == "HOLDOUT":
        if any(t <= _date_end_ns(fit_e_dt) for t in ts_present):
            errs.append("HOLDOUT ts <= effective fit_end")
        if any(_date_start_ns(d) <= fit_e_ns for d in dt_present):
            errs.append("HOLDOUT date <= effective fit_end")
    return errs


def _pit_violations(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: tm.ConsumerConfig
) -> tuple[list[str], int]:
    sp, abs_wall = m.split_config, tm.PREWALL_WALL_NS
    eff_wall, eff_cut = _effective_wall(m, cfg)
    fit_b, hold_b = _split_bounds(sp, eff_wall, eff_cut)
    fit_s_ns, fit_e_ns, fit_s_dt, fit_e_dt = fit_b
    hs, he = sp.holdout_start_ns, sp.holdout_end_ns
    is_f, us = m.window == "FIT", m.universe_selected_at_ns
    sp_dts = (sp.fit_start_date, sp.fit_end_date, sp.holdout_start_date, sp.holdout_end_date)
    rules = (
        (
            sp.wall_ns > abs_wall or sp.fit_end_ns > eff_wall or sp.fit_start_ns > sp.fit_end_ns,
            "split > wall",
        ),
        (fit_s_ns > fit_e_ns or fit_s_dt > fit_e_dt, "contradictory FIT bounds"),
        (
            _holdout_split_invalid(sp, fit_b, hold_b, eff_wall, require_end=not is_f),
            "invalid HOLDOUT split",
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
        (us is not None and us > sp.fit_start_ns, "universe lookahead"),
        (c.truth_definition_id is not None and c.truth_definition_id == c.definition_id, "truth"),
    )
    errs = [msg for violated, msg in rules if violated]
    errs.extend(_present_bound_violations(m, c, eff_wall, eff_cut))
    return errs, eff_wall


def eval_pit_gate(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: tm.ConsumerConfig
) -> dict[str, Any]:
    sp = m.split_config
    mx = max(c.max_input_ts_ns, c.max_label_end_ns)
    dts = (c.source_start_date, c.source_end_date, c.label_start_date, c.label_end_date)
    bad, eff_wall = _pit_violations(m, c, cfg)
    miss = (
        c.min_input_ts_ns is None
        or (
            m.window == "HOLDOUT"
            and (
                c.min_label_start_ns is None
                or sp.holdout_start_ns is None
                or sp.holdout_end_ns is None
            )
        )
        or any(d is None for d in dts)
    )
    bst = FAIL if bad else (DISCARD if miss else PASS)
    bnote = "; ".join(bad) if bad else ("Missing chronological bounds" if miss else "OK")
    cks: dict[str, dict[str, Any]] = {"prewall_bounds": tm.sc(bst, mx, eff_wall, "consumer", bnote)}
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
    return gm.agg("pit_causal_wall_2026_10_15", cks, c.producer_gates, "prewall_bounds")


def holdout_mean_floor(holdout_floor: float, net_floor: float) -> float:
    return max(tm.HOLDOUT_MIN_MEAN_BPS_2X, holdout_floor, net_floor)


def eval_holdout(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: tm.ConsumerConfig, pit_st: str
) -> dict[str, Any]:
    sp = m.split_config
    thr = holdout_mean_floor(cfg.holdout_min_mean_bps_2x, cfg.min_mean_bps_2x)
    eff_wall, eff_cut = _effective_wall(m, cfg)
    fit_b, hold_b = _split_bounds(sp, eff_wall, eff_cut)
    fit_e_dt, (hold_s_ns, hold_e_ns, _, _) = fit_b[3], hold_b
    pit_ok, pit_fail = pit_st == PASS.value, pit_st == FAIL.value
    if m.window == "HOLDOUT":
        has_split = sp.holdout_start_ns is not None and sp.holdout_end_ns is not None
        split_bad = _holdout_split_invalid(sp, fit_b, hold_b, eff_wall, require_end=True)
        b_errs = _present_bound_violations(m, c, eff_wall, eff_cut)
        has_starts = c.min_input_ts_ns is not None and c.min_label_start_ns is not None
        dp = pit_ok and has_split and not split_bad and not b_errs and has_starts
        m_fail = (
            pit_fail
            or split_bad
            or bool(b_errs)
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
    h_bounds_ok = _date_end_ns(fit_e_dt) < h.start_ns <= h.end_ns <= hold_e_ns and (
        hold_s_ns is None or h.start_ns >= hold_s_ns
    )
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
