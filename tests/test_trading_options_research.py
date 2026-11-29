"""Mathematical invariant & strict Marimo tests for ADR-0006 and ADR-0007 notebooks."""

from __future__ import annotations

import math
import os
import shutil
import stat
import subprocess
import sys
from pathlib import Path

import numpy as np
import pytest
from notebooks import options_volatility_design as ovd
from notebooks import trading_research_incentives as tri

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
