"""Mathematical invariant & strict Marimo tests for ADR-0006 and ADR-0007 notebooks."""

from __future__ import annotations

import dataclasses
import json
import math
import os
import shutil
import stat
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

import numpy as np
import pytest
from notebooks import options_volatility_design as ovd
from notebooks import trading_research_incentives as tri
from notebooks import trading_tri_lane_research as ttl

REPO_ROOT = Path(__file__).resolve().parents[1]


def _make_writable(root: Path) -> None:
    for current, dirs, files in os.walk(root):
        cur = Path(current)
        cur.chmod(cur.stat().st_mode | stat.S_IWUSR | stat.S_IXUSR)
        for name in (*dirs, *files):
            item = cur / name
            if not item.is_symlink():
                item.chmod(item.stat().st_mode | stat.S_IWUSR)


@pytest.mark.parametrize(
    "notebook_rel",
    [
        "notebooks/trading_research_incentives.py",
        "notebooks/options_volatility_design.py",
        "notebooks/trading_tri_lane_research.py",
    ],
)
def test_research_notebooks_pass_marimo_strict_and_run_offline(
    notebook_rel: str, tmp_path: Path
) -> None:
    marimo_bin = Path(sys.executable).with_name("marimo")
    nb_path = REPO_ROOT / notebook_rel
    assert nb_path.is_file()

    env = dict(os.environ)
    env["XDG_CONFIG_HOME"] = str(tmp_path / "xdg-config")
    env["XDG_CACHE_HOME"] = str(tmp_path / "xdg-cache")
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["MAC_BROKER_PORTS"] = "0"

    chk = subprocess.run(
        [str(marimo_bin), "check", "--strict", str(nb_path)],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert chk.returncode == 0, chk.stderr or chk.stdout

    run = subprocess.run(
        [sys.executable, str(nb_path)],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert run.returncode == 0, run.stderr or run.stdout


def test_adr0006_preregistration_envelope_verifies_and_fails_closed_on_mutation(
    tmp_path: Path,
) -> None:
    envelope = tri.build_preregistration_envelope(REPO_ROOT)
    assert envelope["valid"] is True
    assert envelope["violations"] == []
    assert envelope["pit_cutoff"] == "2026-10-15"
    assert envelope["mac_broker_ports"] == 0
    assert envelope["broker_ports_clear"] is True
    assert len(envelope["envelope_sha256"]) == 64
    assert tri.verify_preregistration_envelope(envelope, REPO_ROOT) == []

    # Post-wall PIT cutoff and non-zero broker port must fail closed
    post_wall = tri.build_preregistration_envelope(REPO_ROOT, pit_cutoff="2026-10-16")
    assert post_wall["valid"] is False
    assert any("2026-10-15" in v for v in post_wall["violations"])

    nonzero_ports = tri.build_preregistration_envelope(REPO_ROOT, mac_broker_ports=1)
    assert nonzero_ports["valid"] is False
    assert any("MAC_BROKER_PORTS" in v for v in nonzero_ports["violations"])

    # Mid-campaign mutation in a writable copy must fail closed
    mirror = tmp_path / "repo"
    for rel in (
        "topics/trading-research-incentives/README.md",
        "topics/trading-research-incentives/topic.toml",
        "docs/adr/ADR-0006-trading-research-incentives-and-proper-scoring.md",
        "evals/convergence_eval.py",
    ):
        dst = mirror / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REPO_ROOT / rel, dst)
    _make_writable(mirror)

    mirror_env = tri.build_preregistration_envelope(mirror)
    assert tri.verify_preregistration_envelope(mirror_env, mirror) == []
    readme = mirror / "topics/trading-research-incentives/README.md"
    readme.write_text(
        readme.read_text(encoding="utf-8") + "\n<!-- tampered -->\n", encoding="utf-8"
    )
    tamper_violations = tri.verify_preregistration_envelope(mirror_env, mirror)
    assert any("Mid-campaign mutation" in v for v in tamper_violations)


def test_adr0006_dsr_monotonically_decreases_and_mintrl_increases_with_trial_n() -> None:
    trial_grid = (1, 2, 10, 50, tri.TIER0_HLZ_TRIALS_BASELINE, 500, 1000, 5000)
    dsrs: list[float] = []
    hurdles: list[float] = []
    mintrls: list[float] = []

    for n_trials in trial_grid:
        res = tri.deflated_sharpe_ratio(
            observed_sr=0.20,
            num_obs=504,
            num_trials=n_trials,
            skewness=-0.25,
            kurtosis=4.2,
            sr_std=0.04,
        )
        mtrl = tri.minimum_track_record_length(
            observed_sr=0.20,
            num_trials=n_trials,
            confidence=0.95,
            skewness=-0.25,
            kurtosis=4.2,
            sr_std=0.04,
        )
        dsrs.append(res["dsr"])
        hurdles.append(res["sr0_hurdle"])
        mintrls.append(mtrl)

    # Hurdle SR0 strictly rises with N; DSR strictly falls with N; MinTRL strictly rises
    for idx in range(len(trial_grid) - 1):
        assert hurdles[idx + 1] > hurdles[idx]
        assert dsrs[idx + 1] < dsrs[idx]
        assert mintrls[idx + 1] > mintrls[idx]

    # When observed_sr <= sr0_hurdle, MinTRL must be infinite
    impossible = tri.minimum_track_record_length(
        observed_sr=0.05, num_trials=tri.TIER0_HLZ_TRIALS_BASELINE, sr_std=0.05
    )
    assert math.isinf(impossible)

    # Negative skew / fat tails increase Sharpe standard error and reduce DSR
    gauss_dsr = tri.deflated_sharpe_ratio(
        0.22, num_obs=504, num_trials=172, skewness=0.0, kurtosis=3.0, sr_std=0.04
    )
    fat_tail_dsr = tri.deflated_sharpe_ratio(
        0.22, num_obs=504, num_trials=172, skewness=-1.0, kurtosis=7.0, sr_std=0.04
    )
    assert fat_tail_dsr["se_sr"] > gauss_dsr["se_sr"]
    assert fat_tail_dsr["dsr"] < gauss_dsr["dsr"]


def test_adr0006_proper_scoring_brier_and_crps_strict_minimum_at_true_law() -> None:
    report = tri.verify_proper_scoring_propriety(seed=42, n_samples=40_000)
    assert report["brier_proper"] is True
    assert report["crps_proper"] is True
    assert report["crps"]["true_distribution"] == pytest.approx(
        report["theoretical_true_crps"], rel=2e-2
    )

    # Analytical Brier minimum at p == p_true
    rng = np.random.default_rng(123)
    p_true = 0.68
    y_bin = rng.binomial(1, p_true, size=50_000).astype(float)
    brier_at_true = tri.brier_score(np.full_like(y_bin, p_true), y_bin)
    for bad_p in (0.45, 0.58, 0.78, 0.90):
        assert tri.brier_score(np.full_like(y_bin, bad_p), y_bin) > brier_at_true

    # Analytical Gaussian CRPS minimum at (mu_true, sigma_true)
    mu_true, sigma_true = -0.001, 0.02
    y_norm = rng.normal(mu_true, sigma_true, size=50_000)
    crps_at_true = float(np.mean(tri.gaussian_crps(y_norm, mu_true, sigma_true)))
    for bad_mu, bad_sig in (
        (mu_true + 0.01, sigma_true),
        (mu_true - 0.01, sigma_true),
        (mu_true, 0.5 * sigma_true),
        (mu_true, 1.7 * sigma_true),
    ):
        assert float(np.mean(tri.gaussian_crps(y_norm, bad_mu, bad_sig))) > crps_at_true

    # Fail closed on out-of-domain inputs
    with pytest.raises(ValueError, match="within"):
        tri.brier_score(np.array([1.2]), np.array([1.0]))
    with pytest.raises(ValueError, match="binary"):
        tri.brier_score(np.array([0.5]), np.array([0.5]))
    with pytest.raises(ValueError, match="strictly positive"):
        tri.gaussian_crps(np.array([0.0]), 0.0, 0.0)


def test_adr0006_triple_barrier_meta_labeling_and_alfred_regime_stress() -> None:
    _, defs = tri.app.run()
    meta = defs["meta_check"]
    assert meta["side_flips"] == 0
    assert meta["rule612_stop_compliant"] is True
    assert meta["max_stop_pct"] <= tri.RULE612_STOP_CAP_PCT
    assert meta["purge_leakage_count"] == 0
    assert meta["meta_precision"] > meta["base_precision"]

    with pytest.raises(ValueError, match="0.02"):
        tri.triple_barrier_labels(
            np.array([100.0, 101.0, 99.0, 102.0]),
            np.array([1, 1, -1, 1]),
            np.array([0.01, 0.01, 0.01, 0.01]),
            max_stop_pct=0.05,
        )

    # ALFRED regime stress scorecard catches calm-carry collapse and passes resilient returns
    n = 120
    idx = np.arange(n)
    vix = np.where(idx >= 90, 35.0, 16.0)
    oas = np.where(idx >= 90, 6.8, 3.4)
    jitter = 0.0008 * np.sin(idx)
    calm_carry = np.where(idx >= 90, -0.012, 0.002) + jitter
    resilient = np.where(idx >= 90, 0.0025, 0.0015) + jitter

    trap_card = tri.evaluate_regime_stress_scorecard(calm_carry, vix, oas)
    assert trap_card["regimes"]["CALM"]["mean_bps"] > 0.0
    assert trap_card["regimes"]["VIXCLS_GE_30"]["n_obs"] == 30
    assert trap_card["regimes"]["BAMLH0A0HYM2_GE_6"]["n_obs"] == 30
    assert trap_card["stress_gate_passed"] is False

    resilient_card = tri.evaluate_regime_stress_scorecard(resilient, vix, oas)
    assert resilient_card["stress_gate_passed"] is True


def test_adr0007_ssvi_static_no_arbitrage_passes_valid_and_fails_closed_on_injected_arb() -> None:
    k_grid = np.linspace(-0.40, 0.40, 41)
    maturities = np.array([30.0 / 365.0, 90.0 / 365.0, 180.0 / 365.0, 365.0 / 365.0])
    atm_vols = np.array([0.22, 0.21, 0.205, 0.20])

    surface = ovd.build_ssvi_surface(k_grid, maturities, atm_vols, rhos=-0.35, eta=0.85, gamma=0.5)
    valid = ovd.verify_static_no_arbitrage(k_grid, maturities, surface["w_surface"])
    assert valid["passed"] is True
    assert valid["positivity_ok"] is True
    assert valid["calendar_ok"] is True
    assert valid["butterfly_ok"] is True
    assert valid["violations"] == []

    # Analytical Durrleman g(k) matches grid-evaluated interior minimum closely
    ana_min_g = min(
        float(np.min(ovd.ssvi_durrleman_g(k_grid[1:-1], float(th), float(rh), float(ph))))
        for th, rh, ph in zip(surface["thetas"], surface["rhos"], surface["phis"], strict=True)
    )
    assert valid["min_durrleman_g"] == pytest.approx(ana_min_g, rel=5e-3)

    # 1. Inject calendar arbitrage (invert T2 slice below T1 slice) -> must fail closed
    cal_arb = surface["w_surface"].copy()
    cal_arb[1, :] = cal_arb[0, :] * 0.85
    cal_report = ovd.verify_static_no_arbitrage(k_grid, maturities, cal_arb)
    assert cal_report["passed"] is False
    assert cal_report["calendar_ok"] is False
    assert any("Calendar arbitrage" in v for v in cal_report["violations"])

    # 2. Inject butterfly arbitrage (local negative convexity spike) -> must fail closed
    bfly_arb = surface["w_surface"].copy()
    mid = k_grid.size // 2
    bfly_arb[2, mid] += 0.025
    bfly_report = ovd.verify_static_no_arbitrage(k_grid, maturities, bfly_arb)
    assert bfly_report["passed"] is False
    assert bfly_report["butterfly_ok"] is False
    assert any("Durrleman butterfly" in v for v in bfly_report["violations"])

    # 3. Extreme SSVI curvature violating Gatheral's butterfly bound -> must fail closed
    extreme = ovd.build_ssvi_surface(k_grid, maturities, atm_vols, rhos=-0.85, eta=4.5, gamma=0.5)
    extreme_report = ovd.verify_static_no_arbitrage(k_grid, maturities, extreme["w_surface"])
    assert extreme_report["passed"] is False
    assert extreme_report["butterfly_ok"] is False

    # 4. Non-positive total variance -> must fail closed
    neg_var = surface["w_surface"].copy()
    neg_var[0, 0] = -0.001
    neg_report = ovd.verify_static_no_arbitrage(k_grid, maturities, neg_var)
    assert neg_report["passed"] is False
    assert neg_report["positivity_ok"] is False


@pytest.mark.parametrize("option_type", ["call", "put"])
@pytest.mark.parametrize("strike", [90.0, 100.0, 112.0])
def test_adr0007_analytical_first_and_second_order_greeks_match_finite_differences(
    option_type: ovd.OptionKind, strike: float
) -> None:
    spot, maturity, rate, div_yield, vol = 100.0, 0.55, 0.045, 0.018, 0.24
    ana = ovd.bs_greeks(spot, strike, maturity, rate, div_yield, vol, option_type)
    fd = ovd.finite_difference_greeks(spot, strike, maturity, rate, div_yield, vol, option_type)

    for greek in ("price", "delta", "gamma", "vega", "theta", "vanna", "charm", "volga"):
        assert ana[greek] == pytest.approx(fd[greek], rel=1e-4, abs=1e-5), (
            f"{option_type} K={strike} {greek}: ana={ana[greek]} vs fd={fd[greek]}"
        )


def test_adr0007_put_call_parity_and_2d_stress_tcbbo_drawdown_fuse() -> None:
    # Exact put-call parity across prices and Greeks
    spot, strike, maturity, rate, div_yield, vol = 100.0, 102.0, 0.5, 0.045, 0.015, 0.23
    c = ovd.bs_greeks(spot, strike, maturity, rate, div_yield, vol, "call")
    p = ovd.bs_greeks(spot, strike, maturity, rate, div_yield, vol, "put")
    assert c["price"] - p["price"] == pytest.approx(
        spot * math.exp(-div_yield * maturity) - strike * math.exp(-rate * maturity), abs=1e-10
    )
    assert c["delta"] - p["delta"] == pytest.approx(math.exp(-div_yield * maturity), abs=1e-10)
    for shared in ("gamma", "vega", "vanna", "volga"):
        assert c[shared] == pytest.approx(p[shared], abs=1e-10)

    # Notebook's default defined-risk iron condor clears 2D stress and 2x tcbbo within -1.50% fuse
    _, defs = ovd.app.run()
    stress = defs["stress"]
    tcbbo = defs["tcbbo"]
    assert len(stress["grid_rows"]) == 49
    assert stress["worst_pnl_pct"] <= stress["cvar_pct"]
    assert stress["fuse_compliant"] is True
    assert tcbbo["cost_2x_usd"] > tcbbo["cost_1x_usd"] > 0.0
    assert tcbbo["mac_broker_ports_zero"] is True
    assert tcbbo["budget_passed"] is True

    # Oversized short straddle breaching -1.50% session drawdown fuse must fail closed
    naked_straddle = (
        ovd.OptionLeg(
            "put", strike=100.0, maturity=30.0 / 365.0, quantity=-10.0, bid=2.5, ask=2.6, iv=0.22
        ),
        ovd.OptionLeg(
            "call", strike=100.0, maturity=30.0 / 365.0, quantity=-10.0, bid=2.5, ask=2.6, iv=0.22
        ),
    )
    bad_stress = ovd.evaluate_spot_vol_stress_grid(
        naked_straddle, spot=100.0, rate=0.045, div_yield=0.015, nav=250_000.0
    )
    assert bad_stress["fuse_compliant"] is False
    assert bad_stress["worst_pnl_pct"] < ovd.SESSION_DRAWDOWN_FUSE_PCT
    bad_budget = ovd.evaluate_multileg_tcbbo_budget(
        naked_straddle,
        expected_gross_edge_usd=1000.0,
        nav=250_000.0,
        worst_grid_pnl_pct=bad_stress["worst_pnl_pct"],
    )
    assert bad_budget["budget_passed"] is False

    # Wide illiquid spread wiped out at 2x tcbbo must fail closed
    thin_edge_budget = ovd.evaluate_multileg_tcbbo_budget(
        defs["iron_condor"],
        expected_gross_edge_usd=50.0,
        nav=250_000.0,
        worst_grid_pnl_pct=stress["worst_pnl_pct"],
    )
    assert thin_edge_budget["net_edge_1x_usd"] > 0.0
    assert thin_edge_budget["net_edge_2x_usd"] < 0.0
    assert thin_edge_budget["budget_passed"] is False

    with pytest.raises(ValueError, match="Post-wall PIT"):
        ovd.evaluate_multileg_tcbbo_budget(
            defs["iron_condor"],
            expected_gross_edge_usd=180.0,
            nav=250_000.0,
            worst_grid_pnl_pct=stress["worst_pnl_pct"],
            pit_cutoff="2026-10-16",
        )


def test_adr0006_crossval_proper_scoring_against_scoringrules() -> None:
    sr = pytest.importorskip("scoringrules")
    rng = np.random.default_rng(2026)

    # Vectorized Gaussian CRPS cross-validation vs scoringrules.crps_normal
    y_norm = rng.normal(0.002, 0.025, size=5_000)
    mu_arr = rng.normal(0.0, 0.01, size=5_000)
    sigma_arr = rng.uniform(0.005, 0.08, size=5_000)
    ours_crps_vec = tri.gaussian_crps(y_norm, mu_arr, sigma_arr)
    upstream_crps_vec = np.asarray(sr.crps_normal(y_norm, mu_arr, sigma_arr), dtype=float)
    assert float(np.max(np.abs(ours_crps_vec - upstream_crps_vec))) <= 1e-10

    # Scalar parameter broadcast Gaussian CRPS cross-validation
    ours_crps_scalar = tri.gaussian_crps(y_norm, 0.001, 0.02)
    upstream_crps_scalar = np.asarray(sr.crps_normal(y_norm, 0.001, 0.02), dtype=float)
    assert float(np.max(np.abs(ours_crps_scalar - upstream_crps_scalar))) <= 1e-10

    # Brier score cross-validation vs scoringrules.brier_score (obs, fct argument order)
    probs = rng.uniform(0.01, 0.99, size=5_000)
    outcomes = rng.binomial(1, probs).astype(float)
    ours_brier = tri.brier_score(probs, outcomes)
    upstream_brier = float(np.mean(np.asarray(sr.brier_score(outcomes, probs), dtype=float)))
    assert abs(ours_brier - upstream_brier) <= 1e-10


def test_adr0007_crossval_bs_price_and_greeks_against_quantlib() -> None:
    ql = pytest.importorskip("QuantLib")
    day_count = ql.Actual365Fixed()
    calendar = ql.NullCalendar()
    eval_date = ql.Date(15, 10, 2026)
    ql.Settings.instance().evaluationDate = eval_date

    grid: tuple[tuple[float, float, int, float, float, float], ...] = (
        (100.0, 90.0, 45, 0.045, 0.015, 0.26),
        (100.0, 100.0, 180, 0.045, 0.018, 0.24),
        (100.0, 112.0, 365, 0.050, 0.020, 0.21),
        (250.0, 240.0, 90, 0.035, 0.000, 0.32),
    )
    for opt_kind in ("call", "put"):
        ql_type = ql.Option.Call if opt_kind == "call" else ql.Option.Put
        for spot, strike, days, rate, div_yield, vol in grid:
            maturity = days / 365.0
            option = ql.VanillaOption(
                ql.PlainVanillaPayoff(ql_type, strike),
                ql.EuropeanExercise(eval_date + days),
            )
            process = ql.BlackScholesMertonProcess(
                ql.QuoteHandle(ql.SimpleQuote(spot)),
                ql.YieldTermStructureHandle(ql.FlatForward(eval_date, div_yield, day_count)),
                ql.YieldTermStructureHandle(ql.FlatForward(eval_date, rate, day_count)),
                ql.BlackVolTermStructureHandle(
                    ql.BlackConstantVol(eval_date, calendar, vol, day_count)
                ),
            )
            option.setPricingEngine(ql.AnalyticEuropeanEngine(process))

            ours_price = ovd.bs_price(spot, strike, maturity, rate, div_yield, vol, opt_kind)
            ours_greeks = ovd.bs_greeks(spot, strike, maturity, rate, div_yield, vol, opt_kind)
            ql_ref = {
                "price": float(option.NPV()),
                "delta": float(option.delta()),
                "gamma": float(option.gamma()),
                "vega": float(option.vega()),
                "theta": float(option.theta()),
            }
            assert abs(ours_price - ql_ref["price"]) <= 1e-6
            for metric, ref_val in ql_ref.items():
                assert abs(ours_greeks[metric] - ref_val) <= 1e-6, (
                    f"QuantLib mismatch {opt_kind} K={strike} T={days}d {metric}: "
                    f"ours={ours_greeks[metric]} vs ql={ref_val}"
                )


def test_adr0007_crossval_bs_and_implied_vol_roundtrip_against_pyvolr() -> None:
    pyvolr = pytest.importorskip("pyvolr")
    grid: tuple[tuple[float, float, float, float, float, float], ...] = (
        (100.0, 90.0, 45.0 / 365.0, 0.045, 0.015, 0.26),
        (100.0, 100.0, 180.0 / 365.0, 0.045, 0.018, 0.24),
        (100.0, 112.0, 1.0, 0.050, 0.020, 0.21),
        (250.0, 240.0, 90.0 / 365.0, 0.035, 0.000, 0.32),
    )
    for opt_kind in ("call", "put"):
        flag = "c" if opt_kind == "call" else "p"
        for spot, strike, maturity, rate, div_yield, vol in grid:
            ours_price = ovd.bs_price(spot, strike, maturity, rate, div_yield, vol, opt_kind)
            ours_greeks = ovd.bs_greeks(spot, strike, maturity, rate, div_yield, vol, opt_kind)

            pv_price = float(pyvolr.bs.price(flag, spot, strike, maturity, rate, vol, q=div_yield))
            assert abs(ours_price - pv_price) <= 1e-6

            recovered_iv = float(
                pyvolr.bs.implied_vol(
                    ours_price,
                    flag,
                    spot,
                    strike,
                    maturity,
                    rate,
                    q=div_yield,
                    on_error="raise",
                )
            )
            assert abs(vol - recovered_iv) <= 1e-6

            roundtrip_price = ovd.bs_price(
                spot, strike, maturity, rate, div_yield, recovered_iv, opt_kind
            )
            assert abs(ours_price - roundtrip_price) <= 1e-6

            pv_greeks = pyvolr.bs.greeks(flag, spot, strike, maturity, rate, vol, q=div_yield)
            for metric in ("delta", "gamma", "vega", "theta"):
                assert abs(ours_greeks[metric] - float(pv_greeks[metric])) <= 1e-6, (
                    f"pyvolr mismatch {opt_kind} K={strike} {metric}: "
                    f"ours={ours_greeks[metric]} vs pyvolr={pv_greeks[metric]}"
                )


def test_adr0010_tri_lane_preregistration_envelope_and_mutation_fail_closed(
    tmp_path: Path,
) -> None:
    envelope = ttl.build_tri_lane_preregistration_envelope(REPO_ROOT)
    assert envelope["valid"] is True
    assert envelope["violations"] == []
    assert envelope["pit_cutoff"] == "2026-10-15"
    assert envelope["mac_broker_ports"] == 0
    assert envelope["broker_ports_clear"] is True
    assert len(envelope["envelope_sha256"]) == 64
    assert ttl.verify_tri_lane_preregistration_envelope(envelope, REPO_ROOT) == []

    post_wall = ttl.build_tri_lane_preregistration_envelope(REPO_ROOT, pit_cutoff="2026-10-16")
    assert post_wall["valid"] is False
    assert any("2026-10-15" in v for v in post_wall["violations"])

    nonzero_ports = ttl.build_tri_lane_preregistration_envelope(REPO_ROOT, mac_broker_ports=1)
    assert nonzero_ports["valid"] is False
    assert any("MAC_BROKER_PORTS" in v for v in nonzero_ports["violations"])

    mirror = tmp_path / "tri_lane_mirror"
    tracked = [
        "docs/adr/ADR-0010-tri-lane-trading-research-technical-market-incentive-and-non-market.md",
        "evals/convergence_eval.py",
        "scripts/export_conviction_rank.py",
    ]
    for slug in ttl.TRI_LANE_TOPICS:
        tracked.extend([f"topics/{slug}/README.md", f"topics/{slug}/topic.toml"])
    for rel in tracked:
        dst = mirror / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REPO_ROOT / rel, dst)
    _make_writable(mirror)

    mirror_env = ttl.build_tri_lane_preregistration_envelope(mirror)
    assert ttl.verify_tri_lane_preregistration_envelope(mirror_env, mirror) == []
    tampered = mirror / "topics/trading-non-market-catalysts/topic.toml"
    tampered.write_text(tampered.read_text(encoding="utf-8") + "\n# tampered\n", encoding="utf-8")
    tamper_violations = ttl.verify_tri_lane_preregistration_envelope(mirror_env, mirror)
    assert any("Mid-campaign mutation" in v for v in tamper_violations)


def test_adr0010_tri_lane_pit_guards_vol_gating_ablation_and_conviction_export() -> None:
    _, defs = ttl.app.run()
    ablation = defs["ablation_report"]
    assert ablation["monotonic_brier_improved"] is True
    assert ablation["monotonic_crps_improved"] is True
    assert ablation["stress_crps_improved"] is True
    assert ablation["orthogonal"] is True

    # Matrix profile causal discord z-score must spike on an injected tail anomaly
    rng = np.random.default_rng(77)
    base_series = np.sin(np.linspace(0.0, 12.0 * math.pi, 80)) + rng.normal(0.0, 0.02, size=80)
    calm_discord = ttl.matrix_profile_discord_zscore(base_series, window=8)
    spiked = base_series.copy()
    spiked[-4] += 5.0
    spiked[-2] -= 5.0
    anomaly_discord = ttl.matrix_profile_discord_zscore(spiked, window=8)
    assert anomaly_discord > calm_discord

    valid_rec = defs["sample_records"][0]
    valid_scores = ttl.compute_lane_scores(valid_rec)
    assert valid_scores["gate_multiplier"] == 1.0
    assert 50.0 < valid_scores["conviction_0_100"] <= 95.0

    # Fail-closed PIT and causal bar guards
    lookahead_rec = dataclasses.replace(valid_rec, sec_accepted_ns=valid_rec.as_of_ns + 1)
    with pytest.raises(ValueError, match="SEC lookahead"):
        ttl.validate_pit_record(lookahead_rec)

    post_wall_rec = dataclasses.replace(valid_rec, as_of_ns=ttl.PIT_WALL_NS + 1)
    with pytest.raises(ValueError, match="Post-wall PIT"):
        ttl.validate_pit_record(post_wall_rec)

    uncausal_bar_rec = dataclasses.replace(valid_rec, bar_close_ns=valid_rec.t_ns + 59_000_000_000)
    with pytest.raises(ValueError, match="Uncausal bar"):
        ttl.validate_pit_record(uncausal_bar_rec)

    with pytest.raises(ValueError, match="MAC_BROKER_PORTS"):
        ttl.validate_pit_record(valid_rec, mac_broker_ports=1)

    # ADR-0007 vol-regime gating must fail closed (gate_multiplier == 0.0) on arb or fuse breach
    for bad_rec in (
        dataclasses.replace(valid_rec, surface_calendar_ok=False),
        dataclasses.replace(valid_rec, surface_min_durrleman_g=-0.01),
        dataclasses.replace(valid_rec, stressed_grid_pnl_pct=-0.02),
        dataclasses.replace(valid_rec, stop_loss_pct=0.03),
    ):
        gated = ttl.compute_lane_scores(bad_rec)
        assert gated["gate_multiplier"] == 0.0
        assert gated["conviction_0_100"] == pytest.approx(50.0)

    # Emitted ConvictionSignalInput records must contain exact keys with Decimal strings
    emitted = defs["conviction_records"]
    assert len(emitted) == 3
    for item in emitted:
        assert set(item) == {
            "symbol",
            "sec_accepted_ns",
            "as_of_ns",
            "entry_price",
            "research_conviction_score",
        }
        assert 0 < item["sec_accepted_ns"] <= item["as_of_ns"] <= ttl.PIT_WALL_NS
        assert isinstance(item["entry_price"], str)
        assert isinstance(item["research_conviction_score"], str)
        assert Decimal(item["entry_price"]) > Decimal("0")
        assert Decimal(item["research_conviction_score"]) > Decimal("0")

    # End-to-end check against scripts/export_conviction_rank.py (tier0.conviction-universe-rank.v1)
    uv_bin = shutil.which("uv")
    assert uv_bin is not None
    env = {k: os.environ[k] for k in ("PATH", "HOME", "UV_CACHE_DIR") if k in os.environ}
    env["MAC_BROKER_PORTS"] = "0"
    proc = subprocess.run(
        [
            uv_bin,
            "run",
            "--locked",
            "--script",
            str(REPO_ROOT / "scripts/export_conviction_rank.py"),
        ],
        input=json.dumps(emitted),
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    rank_payload = json.loads(proc.stdout)
    assert rank_payload["schema_version"] == "tier0.conviction-universe-rank.v1"
    assert rank_payload["ranked_count"] == 3
    assert rank_payload["enforce_prewall"] is True
    assert rank_payload["paper_only"] is True
    assert rank_payload["live_execution_enabled"] is False
