"""ADR-0011 Gate 1 evaluator: pre-wall bounds, split membership & PIT causality."""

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
    if hs is None or he is None:
        return sp.holdout_start_date, sp.holdout_end_date
    ns_s, ns_e = tm.ns_to_utc_date(hs).isoformat(), tm.ns_to_utc_date(he).isoformat()
    s_d = max(sp.holdout_start_date, ns_s) if sp.holdout_start_date else ns_s
    e_d = min(sp.holdout_end_date, ns_e) if sp.holdout_end_date else ns_e
    return s_d, e_d


def _pit_violations(
    m: sm.BacktestManifest, c: sm.CellEvidence, cfg: tm.ConsumerConfig
) -> tuple[list[str], int]:
    sp, abs_wall, abs_cut = m.split_config, tm.PREWALL_WALL_NS, tm.PREWALL_CUTOFF_DATE
    cfg_wall = cfg.expected_wall_ns if cfg.expected_wall_ns is not None else abs_wall
    eff_wall = min(abs_wall, cfg_wall, sp.wall_ns)
    eff_cut = min(abs_cut, tm.ns_to_utc_date(eff_wall).isoformat())
    hs, he = sp.holdout_start_ns, sp.holdout_end_ns
    si, sl = c.min_input_ts_ns, c.min_label_start_ns
    ei, el = c.max_input_ts_ns, c.max_label_end_ns
    mx = max(ei, el)
    is_f, is_h, us = m.window == "FIT", m.window == "HOLDOUT", m.universe_selected_at_ns
    dts = (c.source_start_date, c.source_end_date, c.label_start_date, c.label_end_date)
    sp_dts = (sp.fit_start_date, sp.fit_end_date, sp.holdout_start_date, sp.holdout_end_date)
    act_s, act_e = _active_split_dates(m)
    date_oob = (
        act_s is not None
        and act_e is not None
        and any(d is not None and (d < act_s or d > act_e) for d in dts)
    )
    rules = (
        (sp.wall_ns > abs_wall or sp.fit_end_ns > eff_wall, "split > wall"),
        (
            hs is not None and he is not None and not (sp.fit_end_ns < hs <= he <= eff_wall),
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
        (mx > eff_wall, "cell > effective wall"),
        (si is not None and (si > ei or si > eff_wall), "src_start > src_end/wall"),
        (sl is not None and (sl > el or sl > eff_wall), "lbl_start > lbl_end/wall"),
        (is_f and mx > sp.fit_end_ns, "FIT > fit_end"),
        (is_f and si is not None and si < sp.fit_start_ns, "FIT src < start"),
        (is_f and sl is not None and (sl < sp.fit_start_ns or sl > sp.fit_end_ns), "FIT lbl oob"),
        (is_f and m.holdout_rows_accessed > 0, "FIT accessed holdout"),
        (is_h and (hs is None or he is None), "HOLDOUT missing bounds"),
        (is_h and he is not None and mx > he, "HOLDOUT > end"),
        (
            is_h
            and hs is not None
            and si is not None
            and (si < hs or (he is not None and si > he)),
            "src ov",
        ),
        (
            is_h
            and hs is not None
            and sl is not None
            and (sl < hs or (he is not None and sl > he)),
            "lbl ov",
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
        (any(d is not None and d > eff_cut for d in dts), f"date > {eff_cut}"),
        (date_oob, "cell date outside active split window"),
        (us is not None and us > sp.fit_start_ns, "universe lookahead"),
        (c.truth_definition_id is not None and c.truth_definition_id == c.definition_id, "truth"),
    )
    return [msg for violated, msg in rules if violated], eff_wall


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
