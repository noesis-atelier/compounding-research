import marimo

__generated_with = "0.26.0"
app = marimo.App(width="medium")

with app.setup:
    import math
    import os
    from dataclasses import dataclass
    from datetime import date
    from typing import Any, Literal

    import marimo as mo
    import numpy as np
    import polars as pl
    from scipy.stats import norm

    from sota_convergence.definitions import broker_ports_clear

    PIT_WALL_DATE = date(2026, 10, 15)
    SESSION_DRAWDOWN_FUSE_PCT = -0.015
    OptionKind = Literal["call", "put"]


@app.class_definition
@dataclass(frozen=True)
class OptionLeg:
    """Immutable option leg contract for multi-leg Greeks, stress, and tcbbo budgets."""

    option_type: OptionKind
    strike: float
    maturity: float
    quantity: float
    bid: float
    ask: float
    iv: float
    contract_multiplier: float = 100.0
    fee_per_contract: float = 0.65


@app.function
def ssvi_power_law_phi(theta: float, eta: float = 0.9, gamma: float = 0.5) -> float:
    """Gatheral-Jacquier (2014) power-law curvature phi(theta)."""
    if theta <= 0.0 or eta <= 0.0 or not (0.0 < gamma <= 0.5):
        raise ValueError("Require theta > 0, eta > 0, and 0 < gamma <= 0.5")
    return float(eta / ((theta**gamma) * ((1.0 + theta) ** (1.0 - gamma))))


@app.function
def ssvi_total_variance(
    k: np.ndarray,
    theta: float,
    rho: float,
    phi: float,
) -> np.ndarray:
    """Evaluate SSVI / eSSVI total implied variance w(k, T) on log-moneyness k = ln(K / F_T)."""
    k_arr = np.asarray(k, dtype=float)
    if theta <= 0.0 or phi <= 0.0 or not (-1.0 < rho < 1.0):
        raise ValueError("Require theta > 0, phi > 0, and -1 < rho < 1")
    u = phi * k_arr + rho
    return 0.5 * theta * (1.0 + rho * phi * k_arr + np.sqrt(u * u + (1.0 - rho * rho)))


@app.function
def ssvi_durrleman_g(
    k: np.ndarray,
    theta: float,
    rho: float,
    phi: float,
) -> np.ndarray:
    """Exact analytical Durrleman butterfly density function g(k) for an SSVI/eSSVI slice."""
    k_arr = np.asarray(k, dtype=float)
    w = ssvi_total_variance(k_arr, theta, rho, phi)
    u = phi * k_arr + rho
    rad = np.sqrt(u * u + (1.0 - rho * rho))
    w_p = 0.5 * theta * phi * (rho + u / rad)
    w_pp = 0.5 * theta * (phi**2) * (1.0 - rho * rho) / (rad**3)
    term1 = (1.0 - (k_arr * w_p) / (2.0 * w)) ** 2
    term2 = 0.25 * (w_p**2) * (1.0 / w + 0.25)
    return term1 - term2 + 0.5 * w_pp


@app.function
def build_ssvi_surface(
    k_grid: np.ndarray,
    maturities: np.ndarray,
    atm_vols: np.ndarray,
    *,
    rhos: np.ndarray | float = -0.35,
    eta: float = 0.9,
    gamma: float = 0.5,
    phis: np.ndarray | None = None,
) -> dict[str, Any]:
    """Construct SSVI / eSSVI total-variance surface matrix w(T_j, k_i)."""
    k_arr = np.asarray(k_grid, dtype=float)
    t_arr = np.asarray(maturities, dtype=float)
    v_arr = np.asarray(atm_vols, dtype=float)
    if t_arr.ndim != 1 or t_arr.shape != v_arr.shape or t_arr.size < 2:
        raise ValueError("maturities and atm_vols must be matching 1D arrays (len >= 2)")
    thetas = (v_arr**2) * t_arr
    rho_arr = np.broadcast_to(np.asarray(rhos, dtype=float), t_arr.shape)
    phi_arr = (
        np.asarray(phis, dtype=float)
        if phis is not None
        else np.array([ssvi_power_law_phi(float(th), eta=eta, gamma=gamma) for th in thetas])
    )
    w_surface = np.vstack(
        [
            ssvi_total_variance(k_arr, float(th), float(rh), float(ph))
            for th, rh, ph in zip(thetas, rho_arr, phi_arr, strict=True)
        ]
    )
    return {
        "k_grid": k_arr,
        "maturities": t_arr,
        "thetas": thetas,
        "rhos": rho_arr,
        "phis": phi_arr,
        "w_surface": w_surface,
    }


@app.function
def verify_static_no_arbitrage(
    k_grid: np.ndarray,
    maturities: np.ndarray,
    w_surface: np.ndarray,
    *,
    tol: float = 1e-10,
) -> dict[str, Any]:
    """Fail-closed static no-arbitrage verifier: calendar monotonicity + Durrleman g(k) >= 0."""
    k = np.asarray(k_grid, dtype=float)
    t = np.asarray(maturities, dtype=float)
    w = np.asarray(w_surface, dtype=float)
    violations: list[str] = []
    if k.ndim != 1 or k.size < 3 or np.any(np.diff(k) <= 0.0):
        raise ValueError("k_grid must be strictly increasing with >= 3 strikes")
    if t.ndim != 1 or t.size < 2 or np.any(t <= 0.0) or np.any(np.diff(t) <= 0.0):
        raise ValueError("maturities must be strictly increasing positive values (len >= 2)")
    if w.shape != (t.size, k.size):
        raise ValueError(f"w_surface shape {w.shape} != {(t.size, k.size)}")

    positivity_ok = bool(np.all(np.isfinite(w)) and np.all(w > 0.0))
    if not positivity_ok:
        violations.append("Total implied variance w(k, T) must be finite and strictly positive")

    dw_dt_step = np.diff(w, axis=0)
    min_calendar_dw = float(np.min(dw_dt_step))
    calendar_ok = bool(np.isfinite(min_calendar_dw) and min_calendar_dw >= -tol)
    if not calendar_ok:
        violations.append(f"Calendar arbitrage detected: min dw/dT step = {min_calendar_dw:.6e}")

    # 3-point Lagrange interior derivatives supporting uniform or non-uniform moneyness grids
    h_l = k[1:-1] - k[:-2]
    h_r = k[2:] - k[1:-1]
    w_l, w_c, w_r = w[:, :-2], w[:, 1:-1], w[:, 2:]
    w_p = (
        -w_l * h_r / (h_l * (h_l + h_r))
        + w_c * (h_r - h_l) / (h_l * h_r)
        + w_r * h_l / (h_r * (h_l + h_r))
    )
    w_pp = 2.0 * (w_l / (h_l * (h_l + h_r)) - w_c / (h_l * h_r) + w_r / (h_r * (h_l + h_r)))
    k_mid = k[1:-1][None, :]
    g_grid = (
        (1.0 - (k_mid * w_p) / (2.0 * w_c)) ** 2 - 0.25 * (w_p**2) * (1.0 / w_c + 0.25) + 0.5 * w_pp
    )
    min_durrleman_g = float(np.min(g_grid))
    butterfly_ok = bool(np.isfinite(min_durrleman_g) and min_durrleman_g >= -tol)
    if not butterfly_ok:
        violations.append(
            f"Durrleman butterfly arbitrage detected: min g(k) = {min_durrleman_g:.6e}"
        )

    return {
        "passed": positivity_ok and calendar_ok and butterfly_ok,
        "positivity_ok": positivity_ok,
        "calendar_ok": calendar_ok,
        "butterfly_ok": butterfly_ok,
        "min_calendar_dw": min_calendar_dw,
        "min_durrleman_g": min_durrleman_g,
        "violations": violations,
    }


@app.function
def bs_price(
    spot: float,
    strike: float,
    maturity: float,
    rate: float,
    div_yield: float,
    vol: float,
    option_type: OptionKind = "call",
) -> float:
    """Analytical Black-Scholes-Merton European option price."""
    if spot <= 0.0 or strike <= 0.0 or maturity <= 0.0 or vol <= 0.0:
        raise ValueError("spot, strike, maturity, and vol must be strictly positive")
    if option_type not in ("call", "put"):
        raise ValueError(f"Unsupported option_type: {option_type!r}")
    sqrt_t = math.sqrt(maturity)
    d1 = (math.log(spot / strike) + (rate - div_yield + 0.5 * vol * vol) * maturity) / (
        vol * sqrt_t
    )
    d2 = d1 - vol * sqrt_t
    df_q = math.exp(-div_yield * maturity)
    df_r = math.exp(-rate * maturity)
    if option_type == "call":
        return float(spot * df_q * norm.cdf(d1) - strike * df_r * norm.cdf(d2))
    return float(strike * df_r * norm.cdf(-d2) - spot * df_q * norm.cdf(-d1))


@app.function
def bs_greeks(
    spot: float,
    strike: float,
    maturity: float,
    rate: float,
    div_yield: float,
    vol: float,
    option_type: OptionKind = "call",
) -> dict[str, float]:
    """Analytical BS 1st+2nd-order Greeks (Delta/Gamma/Vega/Theta/Vanna/Charm/Volga)."""
    price = bs_price(spot, strike, maturity, rate, div_yield, vol, option_type)
    sqrt_t = math.sqrt(maturity)
    d1 = (math.log(spot / strike) + (rate - div_yield + 0.5 * vol * vol) * maturity) / (
        vol * sqrt_t
    )
    d2 = d1 - vol * sqrt_t
    df_q = math.exp(-div_yield * maturity)
    df_r = math.exp(-rate * maturity)
    pdf_d1 = float(norm.pdf(d1))
    cdf_d1 = float(norm.cdf(d1))
    cdf_d2 = float(norm.cdf(d2))

    gamma = df_q * pdf_d1 / (spot * vol * sqrt_t)
    vega = spot * df_q * pdf_d1 * sqrt_t
    vanna = -df_q * pdf_d1 * d2 / vol
    volga = vega * d1 * d2 / vol
    charm_core = (
        df_q
        * pdf_d1
        * (2.0 * (rate - div_yield) * maturity - d2 * vol * sqrt_t)
        / (2.0 * maturity * vol * sqrt_t)
    )
    if option_type == "call":
        delta = df_q * cdf_d1
        theta = (
            -(spot * df_q * pdf_d1 * vol) / (2.0 * sqrt_t)
            - rate * strike * df_r * cdf_d2
            + div_yield * spot * df_q * cdf_d1
        )
        charm = div_yield * df_q * cdf_d1 - charm_core
    else:
        delta = df_q * (cdf_d1 - 1.0)
        theta = (
            -(spot * df_q * pdf_d1 * vol) / (2.0 * sqrt_t)
            + rate * strike * df_r * float(norm.cdf(-d2))
            - div_yield * spot * df_q * float(norm.cdf(-d1))
        )
        charm = -div_yield * df_q * float(norm.cdf(-d1)) - charm_core
    return {
        "price": price,
        "delta": delta,
        "gamma": gamma,
        "vega": vega,
        "theta": theta,
        "vanna": vanna,
        "charm": charm,
        "volga": volga,
    }


@app.function
def finite_difference_greeks(
    spot: float,
    strike: float,
    maturity: float,
    rate: float,
    div_yield: float,
    vol: float,
    option_type: OptionKind = "call",
    *,
    h_spot_rel: float = 1e-4,
    h_vol: float = 1e-4,
    h_t: float = 1e-5,
) -> dict[str, float]:
    """Central finite-difference Greeks computed strictly from bs_price."""
    hs = spot * h_spot_rel
    p0 = bs_price(spot, strike, maturity, rate, div_yield, vol, option_type)
    p_sp = bs_price(spot + hs, strike, maturity, rate, div_yield, vol, option_type)
    p_sm = bs_price(spot - hs, strike, maturity, rate, div_yield, vol, option_type)
    p_vp = bs_price(spot, strike, maturity, rate, div_yield, vol + h_vol, option_type)
    p_vm = bs_price(spot, strike, maturity, rate, div_yield, vol - h_vol, option_type)
    p_tp = bs_price(spot, strike, maturity + h_t, rate, div_yield, vol, option_type)
    p_tm = bs_price(spot, strike, maturity - h_t, rate, div_yield, vol, option_type)

    p_sp_vp = bs_price(spot + hs, strike, maturity, rate, div_yield, vol + h_vol, option_type)
    p_sp_vm = bs_price(spot + hs, strike, maturity, rate, div_yield, vol - h_vol, option_type)
    p_sm_vp = bs_price(spot - hs, strike, maturity, rate, div_yield, vol + h_vol, option_type)
    p_sm_vm = bs_price(spot - hs, strike, maturity, rate, div_yield, vol - h_vol, option_type)

    p_sp_tp = bs_price(spot + hs, strike, maturity + h_t, rate, div_yield, vol, option_type)
    p_sp_tm = bs_price(spot + hs, strike, maturity - h_t, rate, div_yield, vol, option_type)
    p_sm_tp = bs_price(spot - hs, strike, maturity + h_t, rate, div_yield, vol, option_type)
    p_sm_tm = bs_price(spot - hs, strike, maturity - h_t, rate, div_yield, vol, option_type)

    return {
        "price": p0,
        "delta": (p_sp - p_sm) / (2.0 * hs),
        "gamma": (p_sp - 2.0 * p0 + p_sm) / (hs * hs),
        "vega": (p_vp - p_vm) / (2.0 * h_vol),
        "theta": -(p_tp - p_tm) / (2.0 * h_t),
        "vanna": (p_sp_vp - p_sp_vm - p_sm_vp + p_sm_vm) / (4.0 * hs * h_vol),
        "charm": -(p_sp_tp - p_sp_tm - p_sm_tp + p_sm_tm) / (4.0 * hs * h_t),
        "volga": (p_vp - 2.0 * p0 + p_vm) / (h_vol * h_vol),
    }


@app.function
def portfolio_greeks(
    legs: tuple[OptionLeg, ...],
    spot: float,
    rate: float,
    div_yield: float,
) -> dict[str, float]:
    """Aggregate contract-scaled 1st + 2nd-order Black-Scholes Greeks across all legs."""
    if not legs:
        raise ValueError("Require non-empty legs")
    keys = ("price", "delta", "gamma", "vega", "theta", "vanna", "charm", "volga")
    totals = dict.fromkeys(keys, 0.0)
    for leg in legs:
        g = bs_greeks(spot, leg.strike, leg.maturity, rate, div_yield, leg.iv, leg.option_type)
        scale = leg.quantity * leg.contract_multiplier
        for k in keys:
            totals[k] += scale * g[k]
    return totals


@app.function
def evaluate_spot_vol_stress_grid(
    legs: tuple[OptionLeg, ...],
    spot: float,
    rate: float,
    div_yield: float,
    nav: float,
    *,
    spot_shocks: tuple[float, ...] = (-0.15, -0.10, -0.05, 0.0, 0.05, 0.10, 0.15),
    vol_shocks: tuple[float, ...] = (-0.10, -0.05, 0.0, 0.05, 0.10, 0.15, 0.20),
    cvar_tail_fraction: float = 0.10,
    drawdown_fuse_pct: float = SESSION_DRAWDOWN_FUSE_PCT,
) -> dict[str, Any]:
    """Revalue multi-leg options over [-15%, +15%] spot x [-10vol, +20vol] IV stress grid."""
    if not legs or nav <= 0.0:
        raise ValueError("Require non-empty legs and nav > 0")
    base_val = sum(
        leg.quantity
        * leg.contract_multiplier
        * bs_price(spot, leg.strike, leg.maturity, rate, div_yield, leg.iv, leg.option_type)
        for leg in legs
    )
    rows: list[dict[str, float]] = []
    pnl_pcts: list[float] = []
    for ds in spot_shocks:
        s_shocked = spot * (1.0 + ds)
        for dv in vol_shocks:
            stressed_val = sum(
                leg.quantity
                * leg.contract_multiplier
                * bs_price(
                    s_shocked,
                    leg.strike,
                    leg.maturity,
                    rate,
                    div_yield,
                    max(leg.iv + dv, 0.02),
                    leg.option_type,
                )
                for leg in legs
            )
            pnl_usd = stressed_val - base_val
            pnl_pct = pnl_usd / nav
            pnl_pcts.append(pnl_pct)
            rows.append(
                {
                    "spot_shock_pct": ds * 100.0,
                    "vol_shock_pts": dv * 100.0,
                    "pnl_usd": pnl_usd,
                    "pnl_pct_nav": pnl_pct * 100.0,
                }
            )
    sorted_pcts = np.sort(np.asarray(pnl_pcts, dtype=float))
    tail_k = max(1, int(math.ceil(cvar_tail_fraction * sorted_pcts.size)))
    worst_pnl_pct = float(sorted_pcts[0])
    cvar_pct = float(np.mean(sorted_pcts[:tail_k]))
    stressed_margin_util = min(1.0, max(0.0, -worst_pnl_pct / abs(drawdown_fuse_pct)))
    return {
        "base_value_usd": base_val,
        "worst_pnl_pct": worst_pnl_pct,
        "cvar_pct": cvar_pct,
        "stressed_margin_util": stressed_margin_util,
        "fuse_compliant": worst_pnl_pct >= drawdown_fuse_pct,
        "grid_rows": rows,
    }


@app.function
def evaluate_multileg_tcbbo_budget(
    legs: tuple[OptionLeg, ...],
    expected_gross_edge_usd: float,
    nav: float,
    worst_grid_pnl_pct: float,
    *,
    pit_cutoff: str = "2026-10-15",
    drawdown_fuse_pct: float = SESSION_DRAWDOWN_FUSE_PCT,
) -> dict[str, Any]:
    """Enforce 1x/2x OPRA.PILLAR tcbbo crossing costs, -1.50% fuse & MAC_BROKER_PORTS=0."""
    if not legs or nav <= 0.0:
        raise ValueError("Require non-empty legs and nav > 0")
    if date.fromisoformat(pit_cutoff) > PIT_WALL_DATE:
        raise ValueError(f"Post-wall PIT cutoff forbidden: {pit_cutoff}")
    spread_1x = 0.0
    fees = 0.0
    for leg in legs:
        if leg.ask < leg.bid or leg.bid < 0.0:
            raise ValueError(f"Invalid tcbbo quote: bid={leg.bid}, ask={leg.ask}")
        contracts = abs(leg.quantity)
        spread_1x += contracts * leg.contract_multiplier * (leg.ask - leg.bid)
        fees += 2.0 * contracts * leg.fee_per_contract
    cost_1x_usd = spread_1x + fees
    cost_2x_usd = 2.0 * spread_1x + fees
    cost_1x_pct = cost_1x_usd / nav
    cost_2x_pct = cost_2x_usd / nav
    net_edge_1x = expected_gross_edge_usd - cost_1x_usd
    net_edge_2x = expected_gross_edge_usd - cost_2x_usd
    stressed_dd_2x_pct = worst_grid_pnl_pct - cost_2x_pct
    mac_ports_env = int(os.environ.get("MAC_BROKER_PORTS", "0"))
    ports_ok = mac_ports_env == 0 and broker_ports_clear()
    passed = net_edge_2x > 0.0 and stressed_dd_2x_pct >= drawdown_fuse_pct and ports_ok
    return {
        "cost_1x_usd": cost_1x_usd,
        "cost_2x_usd": cost_2x_usd,
        "cost_1x_pct": cost_1x_pct,
        "cost_2x_pct": cost_2x_pct,
        "net_edge_1x_usd": net_edge_1x,
        "net_edge_2x_usd": net_edge_2x,
        "stressed_dd_2x_pct": stressed_dd_2x_pct,
        "drawdown_fuse_pct": drawdown_fuse_pct,
        "mac_broker_ports_zero": ports_ok,
        "budget_passed": passed,
    }


@app.cell
def _():
    k_grid = np.linspace(-0.35, 0.35, 29)
    maturities = np.array([30.0 / 365.0, 90.0 / 365.0, 180.0 / 365.0, 365.0 / 365.0])
    atm_vols = np.array([0.22, 0.21, 0.205, 0.20])
    surface = build_ssvi_surface(k_grid, maturities, atm_vols, rhos=-0.35, eta=0.85, gamma=0.5)
    arb_report = verify_static_no_arbitrage(k_grid, maturities, surface["w_surface"])
    surface_df = pl.DataFrame(
        [
            {
                "maturity_days": round(float(t) * 365.0, 1),
                "theta_atm": round(float(th), 5),
                "rho": round(float(rh), 3),
                "phi": round(float(ph), 4),
                "min_analytical_g": round(
                    float(np.min(ssvi_durrleman_g(k_grid, float(th), float(rh), float(ph)))), 5
                ),
            }
            for t, th, rh, ph in zip(
                surface["maturities"],
                surface["thetas"],
                surface["rhos"],
                surface["phis"],
                strict=True,
            )
        ]
    )
    mo.vstack(
        [
            mo.md("# ADR-0007: Arbitrage-Free Options Design, SSVI Surface & Higher-Order Greeks"),
            mo.md(
                f"**Static No-Arbitrage Passed:** `{arb_report['passed']}` | "
                f"**Min Calendar dW:** `{arb_report['min_calendar_dw']:.6f}` | "
                f"**Min Durrleman g(k):** `{arb_report['min_durrleman_g']:.6f}`"
            ),
            mo.ui.table(surface_df),
        ]
    )
    return arb_report, surface, surface_df


@app.cell
def _():
    ana_call = bs_greeks(100.0, 102.0, 0.5, 0.045, 0.015, 0.24, "call")
    fd_call = finite_difference_greeks(100.0, 102.0, 0.5, 0.045, 0.015, 0.24, "call")
    greek_rows = [
        {
            "greek": name,
            "analytical": round(ana_call[name], 6),
            "finite_diff": round(fd_call[name], 6),
            "abs_err": round(abs(ana_call[name] - fd_call[name]), 8),
        }
        for name in ("delta", "gamma", "vega", "theta", "vanna", "charm", "volga")
    ]
    greeks_df = pl.DataFrame(greek_rows)
    mo.vstack(
        [
            mo.md("## Analytical 1st & 2nd-Order Greeks vs Central Finite Differences"),
            mo.ui.table(greeks_df),
        ]
    )
    return ana_call, fd_call, greeks_df


@app.cell
def _():
    # Defined-risk iron condor sized strictly inside tier0-quant's -1.50% session drawdown fuse
    iron_condor = (
        OptionLeg(
            "put", strike=90.0, maturity=45.0 / 365.0, quantity=2.0, bid=0.58, ask=0.62, iv=0.26
        ),
        OptionLeg(
            "put", strike=95.0, maturity=45.0 / 365.0, quantity=-2.0, bid=1.52, ask=1.56, iv=0.24
        ),
        OptionLeg(
            "call", strike=105.0, maturity=45.0 / 365.0, quantity=-2.0, bid=1.34, ask=1.38, iv=0.21
        ),
        OptionLeg(
            "call", strike=110.0, maturity=45.0 / 365.0, quantity=2.0, bid=0.44, ask=0.48, iv=0.20
        ),
    )
    nav = 250_000.0
    port_greeks = portfolio_greeks(iron_condor, spot=100.0, rate=0.045, div_yield=0.015)
    stress = evaluate_spot_vol_stress_grid(
        iron_condor, spot=100.0, rate=0.045, div_yield=0.015, nav=nav
    )
    tcbbo = evaluate_multileg_tcbbo_budget(
        iron_condor,
        expected_gross_edge_usd=180.0,
        nav=nav,
        worst_grid_pnl_pct=stress["worst_pnl_pct"],
    )
    summary_df = pl.DataFrame(
        [
            {"metric": "Portfolio Delta ($/pt)", "value": round(port_greeks["delta"], 4)},
            {"metric": "Portfolio Vanna", "value": round(port_greeks["vanna"], 4)},
            {"metric": "Portfolio Charm", "value": round(port_greeks["charm"], 4)},
            {"metric": "Portfolio Volga", "value": round(port_greeks["volga"], 4)},
            {
                "metric": "Worst 2D Grid PnL (% NAV)",
                "value": round(stress["worst_pnl_pct"] * 100.0, 4),
            },
            {"metric": "Tail 10% CVaR (% NAV)", "value": round(stress["cvar_pct"] * 100.0, 4)},
            {"metric": "1x tcbbo Cost (USD)", "value": round(tcbbo["cost_1x_usd"], 2)},
            {"metric": "2x tcbbo Cost (USD)", "value": round(tcbbo["cost_2x_usd"], 2)},
            {"metric": "Net Edge @ 2x tcbbo (USD)", "value": round(tcbbo["net_edge_2x_usd"], 2)},
            {
                "metric": "Stressed DD @ 2x (% NAV)",
                "value": round(tcbbo["stressed_dd_2x_pct"] * 100.0, 4),
            },
            {
                "metric": "Session Fuse Limit (% NAV)",
                "value": round(SESSION_DRAWDOWN_FUSE_PCT * 100.0, 2),
            },
        ]
    )
    mo.vstack(
        [
            mo.md(
                "## 2D Spot-Vol Stress Grid & Multi-Leg 1x/2x `tcbbo` Budget "
                f"(Fuse compliant: `{stress['fuse_compliant']}` | "
                f"Budget passed: `{tcbbo['budget_passed']}` | "
                f"MAC_BROKER_PORTS=0: `{tcbbo['mac_broker_ports_zero']}`)"
            ),
            mo.ui.table(summary_df),
        ]
    )
    return iron_condor, port_greeks, stress, summary_df, tcbbo


if __name__ == "__main__":
    app.run()
