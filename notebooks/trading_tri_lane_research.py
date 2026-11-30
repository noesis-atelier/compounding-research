import marimo

__generated_with = "0.26.0"
app = marimo.App(width="medium")

with app.setup:
    import hashlib
    import json
    import math
    import os
    import tomllib
    from dataclasses import dataclass
    from datetime import date
    from decimal import Decimal
    from pathlib import Path
    from typing import Any

    import marimo as mo
    import numpy as np
    import polars as pl
    from scipy.stats import norm

    from sota_convergence.definitions import broker_ports_clear

    PIT_WALL_DATE = date(2026, 10, 15)
    PIT_WALL_NS = 1_792_108_799_999_999_999
    CAUSAL_BAR_LAG_NS = 60_000_000_000
    RULE612_STOP_CAP_PCT = 0.02
    SESSION_DRAWDOWN_FUSE_PCT = -0.015
    TRI_LANE_TOPICS = (
        "trading-technical-microstructure",
        "trading-market-incentives",
        "trading-non-market-catalysts",
    )


@app.class_definition
@dataclass(frozen=True)
class TriLaneSignalInput:
    """Immutable pre-wall research record spanning T1 microstructure, T2 flows & T3 catalysts."""

    symbol: str
    t_ns: int
    bar_close_ns: int
    sec_accepted_ns: int
    as_of_ns: int
    entry_price: float
    # T1: Technical & Microstructure
    mom_z: float
    climax_rev_z: float
    matrix_profile_discord_z: float
    changepoint_flag: int
    queue_adverse_selection: float
    opra_iv_skew_z: float
    # T2: Market-Incentive & Structural Flows
    short_squeeze_asym: float
    leveraged_etf_eod_flow: float
    dealer_gex_vanna_charm: float
    buyback_blackout_tilt: float
    earnings_revision_drift: float
    seasonality_cascade_tilt: float
    # T3: Non-Market / Causal Fundamental & Exogenous Catalysts
    edgar_8k_surprise: float
    form4_insider_cluster: float
    activist_13d_tilt: float
    s3_atm_dilution_penalty: float
    alfred_vixcls: float
    alfred_hy_oas: float
    exogenous_catalyst_score: float
    # ADR-0007 Options Vol-Surface & Risk Perimeter
    surface_calendar_ok: bool = True
    surface_min_durrleman_g: float = 0.25
    stressed_grid_pnl_pct: float = -0.008
    stop_loss_pct: float = 0.015


@app.function
def sha256_file(path: Path) -> str:
    """Return hex SHA-256 digest of a file."""
    return hashlib.sha256(path.read_bytes()).hexdigest()


@app.function
def build_tri_lane_preregistration_envelope(
    repo_root: Path,
    *,
    pit_cutoff: str = "2026-10-15",
    mac_broker_ports: int | None = None,
) -> dict[str, Any]:
    """Build ADR-0006 SHA-256 pre-registration envelope across all three ADR-0010 lanes."""
    cutoff_dt = date.fromisoformat(pit_cutoff)
    env_ports = (
        mac_broker_ports
        if mac_broker_ports is not None
        else int(os.environ.get("MAC_BROKER_PORTS", "0"))
    )
    tracked_rel_paths = [
        "docs/adr/ADR-0010-tri-lane-trading-research-technical-market-incentive-and-non-market.md",
        "evals/convergence_eval.py",
        "scripts/export_conviction_rank.py",
    ]
    for slug in TRI_LANE_TOPICS:
        tracked_rel_paths.append(f"topics/{slug}/README.md")
        tracked_rel_paths.append(f"topics/{slug}/topic.toml")

    file_digests: dict[str, str] = {}
    for rel in sorted(tracked_rel_paths):
        target = repo_root / rel
        if not target.is_file():
            raise FileNotFoundError(f"Missing pre-registered tri-lane artifact: {rel}")
        file_digests[rel] = sha256_file(target)

    topic_gov: dict[str, dict[str, Any]] = {}
    violations: list[str] = []
    for slug in TRI_LANE_TOPICS:
        cfg = tomllib.loads((repo_root / "topics" / slug / "topic.toml").read_text("utf-8"))
        gov = cfg.get("governance", {})
        topic_gov[slug] = {
            "pit_cutoff": str(gov.get("pit_cutoff", "")),
            "mac_broker_ports": int(gov.get("mac_broker_ports", -1)),
            "pre_register_sha256_required": bool(gov.get("pre_register_sha256_required", False)),
            "immutable_oracle_required": bool(gov.get("immutable_oracle_required", False)),
            "noesis_conviction_schema": str(gov.get("noesis_conviction_schema", "")),
        }
        if topic_gov[slug]["pit_cutoff"] != "2026-10-15":
            violations.append(f"{slug}: governance.pit_cutoff != '2026-10-15'")
        if topic_gov[slug]["mac_broker_ports"] != 0:
            violations.append(f"{slug}: governance.mac_broker_ports != 0")
        if not topic_gov[slug]["pre_register_sha256_required"]:
            violations.append(f"{slug}: pre_register_sha256_required is False")
        if not topic_gov[slug]["immutable_oracle_required"]:
            violations.append(f"{slug}: immutable_oracle_required is False")
        if topic_gov[slug]["noesis_conviction_schema"] != "tier0.conviction-universe-rank.v1":
            violations.append(f"{slug}: unexpected noesis_conviction_schema")

    canonical_payload = {
        "adr": "ADR-0010",
        "topics": list(TRI_LANE_TOPICS),
        "pit_cutoff": pit_cutoff,
        "mac_broker_ports": env_ports,
        "topic_governance": topic_gov,
        "files_sha256": file_digests,
    }
    raw = json.dumps(canonical_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    envelope_sha256 = hashlib.sha256(raw).hexdigest()
    ports_clear = broker_ports_clear()
    if cutoff_dt > PIT_WALL_DATE:
        violations.append(f"PIT cutoff {pit_cutoff} exceeds pre-wall ceiling 2026-10-15")
    if env_ports != 0 or not ports_clear:
        violations.append(f"MAC_BROKER_PORTS must equal 0 (got {env_ports})")
    return {
        **canonical_payload,
        "broker_ports_clear": ports_clear,
        "envelope_sha256": envelope_sha256,
        "violations": violations,
        "valid": len(violations) == 0,
    }


@app.function
def verify_tri_lane_preregistration_envelope(
    envelope: dict[str, Any], repo_root: Path
) -> list[str]:
    """Fail closed if PIT cutoff, broker isolation, or any tracked file mutated."""
    violations: list[str] = []
    pit_cutoff = str(envelope.get("pit_cutoff", ""))
    try:
        if date.fromisoformat(pit_cutoff) > PIT_WALL_DATE:
            violations.append(f"Post-wall PIT cutoff forbidden: {pit_cutoff}")
    except ValueError:
        violations.append(f"Invalid PIT cutoff date: {pit_cutoff!r}")
    if int(envelope.get("mac_broker_ports", -1)) != 0 or not broker_ports_clear():
        violations.append("MAC_BROKER_PORTS=0 invariant violated")
    digests = envelope.get("files_sha256", {})
    if not isinstance(digests, dict) or not digests:
        return [*violations, "Missing files_sha256 map in envelope"]
    for rel, expected_digest in sorted(digests.items()):
        path = repo_root / rel
        if not path.is_file():
            violations.append(f"Missing tracked file: {rel}")
        elif sha256_file(path) != expected_digest:
            violations.append(f"Mid-campaign mutation detected in {rel}")
    return violations


@app.function
def validate_pit_record(
    record: TriLaneSignalInput,
    *,
    mac_broker_ports: int | None = None,
) -> None:
    """Fail closed on lookahead, post-wall timestamps, uncausal bars, or broker exposure."""
    env_ports = (
        mac_broker_ports
        if mac_broker_ports is not None
        else int(os.environ.get("MAC_BROKER_PORTS", "0"))
    )
    if env_ports != 0 or not broker_ports_clear():
        raise ValueError("MAC_BROKER_PORTS must be 0 with zero open broker ports")
    if not record.symbol or not record.symbol.strip():
        raise ValueError("symbol must be non-empty")
    if record.sec_accepted_ns <= 0 or record.as_of_ns <= 0 or record.t_ns <= 0:
        raise ValueError("All UTC nanosecond timestamps must be strictly positive")
    if record.sec_accepted_ns > record.as_of_ns:
        raise ValueError(
            f"SEC lookahead violation for {record.symbol}: "
            f"sec_accepted_ns={record.sec_accepted_ns} > as_of_ns={record.as_of_ns}"
        )
    if record.as_of_ns > PIT_WALL_NS:
        raise ValueError(
            f"Post-wall PIT violation for {record.symbol}: "
            f"as_of_ns={record.as_of_ns} > {PIT_WALL_NS}"
        )
    if record.bar_close_ns < record.t_ns + CAUSAL_BAR_LAG_NS:
        raise ValueError(
            f"Uncausal bar alignment for {record.symbol}: "
            f"bar_close_ns={record.bar_close_ns} < t_ns + 60s"
        )
    if record.bar_close_ns > record.as_of_ns:
        raise ValueError(
            f"Future bar leakage for {record.symbol}: bar_close_ns={record.bar_close_ns} > as_of_ns"
        )
    if not math.isfinite(record.entry_price) or record.entry_price <= 0.0:
        raise ValueError(f"entry_price must be finite and > 0 for {record.symbol}")


@app.function
def matrix_profile_discord_zscore(series: np.ndarray, window: int = 8) -> float:
    """Compute causal z-normalized Euclidean matrix-profile discord score at latest window."""
    arr = np.asarray(series, dtype=float)
    if arr.ndim != 1 or window < 3 or arr.size < 3 * window:
        raise ValueError("series must be 1D with length >= 3 * window and window >= 3")

    def _znorm(sub: np.ndarray) -> np.ndarray:
        sd = float(np.std(sub))
        return (sub - float(np.mean(sub))) / sd if sd > 1e-12 else np.zeros_like(sub)

    query = _znorm(arr[-window:])
    # Exclude self-match trivial zone via causal offset >= window
    history_end = arr.size - 2 * window + 1
    dists = [
        float(np.linalg.norm(query - _znorm(arr[idx : idx + window]))) for idx in range(history_end)
    ]
    min_dist = min(dists)
    return float((min_dist - float(np.mean(dists))) / (float(np.std(dists)) + 1e-12))


@app.function
def compute_lane_scores(record: TriLaneSignalInput) -> dict[str, float]:
    """Compute orthogonal Lane T1, T2, and T3 alpha scores plus ADR-0007 vol-regime gating."""
    validate_pit_record(record)

    # Lane T1: Causal momentum, climax reversal, matrix-profile discord, changepoint & queue
    t1_raw = (
        0.38 * record.mom_z
        - 0.25 * record.climax_rev_z
        + 0.22 * record.matrix_profile_discord_z * (1.0 + 0.20 * float(record.changepoint_flag))
        + 0.15 * record.opra_iv_skew_z
    )
    queue_retention = max(0.20, 1.0 - max(0.0, min(0.80, record.queue_adverse_selection)))
    t1_score = t1_raw * queue_retention

    # Lane T2: Market-incentive & structural participant flows
    t2_score = (
        0.28 * record.short_squeeze_asym
        + 0.22 * record.leveraged_etf_eod_flow
        + 0.24 * record.dealer_gex_vanna_charm
        + 0.10 * record.buyback_blackout_tilt
        + 0.18 * record.earnings_revision_drift
        + 0.12 * record.seasonality_cascade_tilt
    )

    # Lane T3: Non-market PIT SEC EDGAR, ALFRED macro/policy & exogenous catalysts
    macro_tilt = -0.10 * max(0.0, record.alfred_vixcls - 30.0) / 10.0 - 0.12 * max(
        0.0, record.alfred_hy_oas - 6.0
    )
    t3_score = (
        0.34 * record.edgar_8k_surprise
        + 0.24 * record.form4_insider_cluster
        + 0.18 * record.activist_13d_tilt
        - 0.30 * max(0.0, record.s3_atm_dilution_penalty)
        + 0.28 * record.exogenous_catalyst_score
        + macro_tilt
    )

    # ADR-0007 static no-arbitrage + 2nd-order Greek / drawdown fuse gating
    gate_multiplier = 1.0
    if (
        not record.surface_calendar_ok
        or record.surface_min_durrleman_g < 0.0
        or record.stressed_grid_pnl_pct < SESSION_DRAWDOWN_FUSE_PCT
        or record.stop_loss_pct > RULE612_STOP_CAP_PCT
        or record.stop_loss_pct <= 0.0
    ):
        gate_multiplier = 0.0
    elif record.alfred_vixcls >= 30.0 or record.alfred_hy_oas >= 6.0:
        gate_multiplier = 0.65
    elif record.alfred_vixcls >= 22.0:
        gate_multiplier = 0.85

    fused_raw = 0.30 * t1_score + 0.35 * t2_score + 0.35 * t3_score
    gated_signal = fused_raw * gate_multiplier
    conviction_0_100 = 50.0 + 45.0 * math.tanh(gated_signal / 1.5)
    return {
        "t1_score": t1_score,
        "t2_score": t2_score,
        "t3_score": t3_score,
        "gate_multiplier": gate_multiplier,
        "fused_raw": fused_raw,
        "gated_signal": gated_signal,
        "conviction_0_100": conviction_0_100,
    }


@app.function
def brier_score(probs: np.ndarray, outcomes: np.ndarray) -> float:
    """Strictly proper Brier score for binary directional event calibration."""
    p = np.asarray(probs, dtype=float)
    y = np.asarray(outcomes, dtype=float)
    if p.size == 0 or p.shape != y.shape:
        raise ValueError("probs and outcomes must be non-empty arrays of identical shape")
    if np.any(~np.isfinite(p)) or np.any(p < 0.0) or np.any(p > 1.0):
        raise ValueError("probs must be finite and within [0, 1]")
    if np.any(~np.isin(y, (0.0, 1.0))):
        raise ValueError("outcomes must be binary in {0, 1}")
    return float(np.mean((p - y) ** 2))


@app.function
def gaussian_crps(
    observations: np.ndarray,
    mu: np.ndarray | float,
    sigma: np.ndarray | float,
) -> np.ndarray:
    """Exact analytical Continuous Ranked Probability Score (CRPS) for Normal(mu, sigma^2)."""
    y = np.asarray(observations, dtype=float)
    m = np.broadcast_to(np.asarray(mu, dtype=float), y.shape)
    s = np.broadcast_to(np.asarray(sigma, dtype=float), y.shape)
    if y.size == 0 or np.any(~np.isfinite(y)) or np.any(~np.isfinite(m)):
        raise ValueError("observations and mu must be finite and non-empty")
    if np.any(~np.isfinite(s)) or np.any(s <= 0.0):
        raise ValueError("sigma must be finite and strictly positive")
    z = (y - m) / s
    return s * (z * (2.0 * norm.cdf(z) - 1.0) + 2.0 * norm.pdf(z) - 1.0 / math.sqrt(math.pi))


@app.function
def evaluate_tri_lane_ablation(
    *,
    seed: int = 20261015,
    n_obs: int = 1200,
) -> dict[str, Any]:
    """Run offline proper-scoring ablation (Brier & CRPS) across T1 vs T1+T2 vs T1+T2+T3."""
    rng = np.random.default_rng(seed)
    t1 = rng.normal(0.0, 1.0, size=n_obs)
    t2 = rng.normal(0.0, 1.0, size=n_obs)
    t3 = rng.normal(0.0, 1.0, size=n_obs)
    vix = np.where(rng.uniform(size=n_obs) < 0.22, rng.uniform(30.0, 42.0, size=n_obs), 17.5)
    hy_oas = np.where(vix >= 30.0, rng.uniform(6.0, 8.0, size=n_obs), 3.6)

    # True causal DGP with orthogonal T1 + T2 + T3 components and vol-regime dispersion
    sigma_true = np.where((vix >= 30.0) | (hy_oas >= 6.0), 0.018, 0.010)
    mu_true = 0.0022 * t1 + 0.0032 * t2 + 0.0040 * t3
    forward_ret = mu_true + rng.normal(0.0, sigma_true)
    y_bin = (forward_ret > 0.0).astype(float)

    def _prob_from_mu(mu_hat: np.ndarray, scale: np.ndarray) -> np.ndarray:
        return np.clip(norm.cdf(mu_hat / scale), 1e-4, 1.0 - 1e-4)

    mu_t1 = 0.0022 * t1
    mu_t12 = 0.0022 * t1 + 0.0032 * t2
    mu_t123 = mu_true
    sig_t1 = np.sqrt(sigma_true**2 + (0.0032**2) + (0.0040**2))
    sig_t12 = np.sqrt(sigma_true**2 + (0.0040**2))
    sig_t123 = sigma_true

    ablation = {
        "T1": {
            "brier": brier_score(_prob_from_mu(mu_t1, sig_t1), y_bin),
            "crps": float(np.mean(gaussian_crps(forward_ret, mu_t1, sig_t1))),
        },
        "T1+T2": {
            "brier": brier_score(_prob_from_mu(mu_t12, sig_t12), y_bin),
            "crps": float(np.mean(gaussian_crps(forward_ret, mu_t12, sig_t12))),
        },
        "T1+T2+T3": {
            "brier": brier_score(_prob_from_mu(mu_t123, sig_t123), y_bin),
            "crps": float(np.mean(gaussian_crps(forward_ret, mu_t123, sig_t123))),
        },
    }
    corr_t1_t2 = float(np.corrcoef(t1, t2)[0, 1])
    corr_t1_t3 = float(np.corrcoef(t1, t3)[0, 1])
    corr_t2_t3 = float(np.corrcoef(t2, t3)[0, 1])
    stress_mask = (vix >= 30.0) | (hy_oas >= 6.0)
    stress_crps_t1 = float(
        np.mean(gaussian_crps(forward_ret[stress_mask], mu_t1[stress_mask], sig_t1[stress_mask]))
    )
    stress_crps_t123 = float(
        np.mean(
            gaussian_crps(forward_ret[stress_mask], mu_t123[stress_mask], sig_t123[stress_mask])
        )
    )
    monotonic_brier = (
        ablation["T1+T2+T3"]["brier"] < ablation["T1+T2"]["brier"] < ablation["T1"]["brier"]
    )
    monotonic_crps = (
        ablation["T1+T2+T3"]["crps"] < ablation["T1+T2"]["crps"] < ablation["T1"]["crps"]
    )
    return {
        "n_obs": n_obs,
        "ablation": ablation,
        "monotonic_brier_improved": monotonic_brier,
        "monotonic_crps_improved": monotonic_crps,
        "stress_crps_t1": stress_crps_t1,
        "stress_crps_t123": stress_crps_t123,
        "stress_crps_improved": stress_crps_t123 < stress_crps_t1,
        "cross_lane_correlations": {
            "T1_T2": corr_t1_t2,
            "T1_T3": corr_t1_t3,
            "T2_T3": corr_t2_t3,
        },
        "orthogonal": max(abs(corr_t1_t2), abs(corr_t1_t3), abs(corr_t2_t3)) < 0.15,
    }


@app.function
def emit_conviction_signal_records(
    records: list[TriLaneSignalInput],
    *,
    mac_broker_ports: int | None = None,
) -> list[dict[str, Any]]:
    """Emit strict ConvictionSignalInput-compatible Decimal-string JSON objects."""
    if not records:
        raise ValueError("records must be non-empty")
    env_ports = (
        mac_broker_ports
        if mac_broker_ports is not None
        else int(os.environ.get("MAC_BROKER_PORTS", "0"))
    )
    if env_ports != 0 or not broker_ports_clear():
        raise ValueError("MAC_BROKER_PORTS=0 required to emit conviction records")
    emitted: list[dict[str, Any]] = []
    for rec in records:
        validate_pit_record(rec, mac_broker_ports=env_ports)
        scores = compute_lane_scores(rec)
        price_dec = Decimal(str(round(rec.entry_price, 6))).quantize(Decimal("0.0001"))
        score_dec = Decimal(f"{scores['conviction_0_100']:.8f}").quantize(Decimal("0.00000001"))
        emitted.append(
            {
                "symbol": rec.symbol,
                "sec_accepted_ns": int(rec.sec_accepted_ns),
                "as_of_ns": int(rec.as_of_ns),
                "entry_price": str(price_dec),
                "research_conviction_score": str(score_dec),
            }
        )
    return emitted


@app.cell
def _():
    repo_root = Path(__file__).resolve().parents[1]
    envelope = build_tri_lane_preregistration_envelope(repo_root)
    envelope_violations = verify_tri_lane_preregistration_envelope(envelope, repo_root)
    mo.vstack(
        [
            mo.md(
                "# ADR-0010: Tri-Lane Trading Research "
                "(T1 Microstructure + T2 Incentives + T3 PIT Catalysts)"
            ),
            mo.md(
                f"**Pre-Registration Envelope SHA-256:** `{envelope['envelope_sha256']}` | "
                f"**PIT Cutoff:** `{envelope['pit_cutoff']}` | "
                f"**MAC_BROKER_PORTS:** `{envelope['mac_broker_ports']}` | "
                f"**Violations:** `{len(envelope_violations)}`"
            ),
            mo.ui.table(
                pl.DataFrame(
                    [{"file": k, "sha256": v[:16]} for k, v in envelope["files_sha256"].items()]
                )
            ),
        ]
    )
    return envelope, envelope_violations, repo_root


@app.cell
def _():
    ablation_report = evaluate_tri_lane_ablation(seed=20261015, n_obs=1200)
    ablation_df = pl.DataFrame(
        [
            {
                "model": name,
                "brier_score": round(vals["brier"], 6),
                "gaussian_crps": round(vals["crps"], 6),
            }
            for name, vals in ablation_report["ablation"].items()
        ]
    )
    mo.vstack(
        [
            mo.md(
                "## Strictly Proper Scoring Ablation (`T1` vs `T1+T2` vs `T1+T2+T3`) "
                f"(Monotonic Brier: `{ablation_report['monotonic_brier_improved']}` | "
                f"Monotonic CRPS: `{ablation_report['monotonic_crps_improved']}` | "
                f"Orthogonal: `{ablation_report['orthogonal']}`)"
            ),
            mo.ui.table(ablation_df),
        ]
    )
    return ablation_df, ablation_report


@app.cell
def _():
    sample_records = [
        TriLaneSignalInput(
            symbol="NVDA",
            t_ns=PIT_WALL_NS - 120_000_000_000,
            bar_close_ns=PIT_WALL_NS - 60_000_000_000,
            sec_accepted_ns=PIT_WALL_NS - 3_600_000_000_000,
            as_of_ns=PIT_WALL_NS,
            entry_price=136.45,
            mom_z=1.35,
            climax_rev_z=-0.20,
            matrix_profile_discord_z=1.10,
            changepoint_flag=1,
            queue_adverse_selection=0.18,
            opra_iv_skew_z=0.65,
            short_squeeze_asym=0.90,
            leveraged_etf_eod_flow=0.75,
            dealer_gex_vanna_charm=0.80,
            buyback_blackout_tilt=0.10,
            earnings_revision_drift=0.95,
            seasonality_cascade_tilt=0.25,
            edgar_8k_surprise=1.15,
            form4_insider_cluster=0.60,
            activist_13d_tilt=0.30,
            s3_atm_dilution_penalty=0.0,
            alfred_vixcls=18.5,
            alfred_hy_oas=3.4,
            exogenous_catalyst_score=0.95,
        ),
        TriLaneSignalInput(
            symbol="QQQ",
            t_ns=PIT_WALL_NS - 120_000_000_000,
            bar_close_ns=PIT_WALL_NS - 60_000_000_000,
            sec_accepted_ns=PIT_WALL_NS - 1_800_000_000_000,
            as_of_ns=PIT_WALL_NS,
            entry_price=492.12,
            mom_z=0.85,
            climax_rev_z=0.10,
            matrix_profile_discord_z=0.65,
            changepoint_flag=0,
            queue_adverse_selection=0.12,
            opra_iv_skew_z=0.40,
            short_squeeze_asym=0.30,
            leveraged_etf_eod_flow=0.95,
            dealer_gex_vanna_charm=0.65,
            buyback_blackout_tilt=0.05,
            earnings_revision_drift=0.50,
            seasonality_cascade_tilt=0.35,
            edgar_8k_surprise=0.45,
            form4_insider_cluster=0.20,
            activist_13d_tilt=0.0,
            s3_atm_dilution_penalty=0.0,
            alfred_vixcls=24.0,
            alfred_hy_oas=4.1,
            exogenous_catalyst_score=0.55,
        ),
        TriLaneSignalInput(
            symbol="SPY",
            t_ns=PIT_WALL_NS - 120_000_000_000,
            bar_close_ns=PIT_WALL_NS - 60_000_000_000,
            sec_accepted_ns=PIT_WALL_NS - 7_200_000_000_000,
            as_of_ns=PIT_WALL_NS,
            entry_price=581.75,
            mom_z=0.40,
            climax_rev_z=0.35,
            matrix_profile_discord_z=0.30,
            changepoint_flag=0,
            queue_adverse_selection=0.15,
            opra_iv_skew_z=-0.25,
            short_squeeze_asym=0.15,
            leveraged_etf_eod_flow=0.55,
            dealer_gex_vanna_charm=0.40,
            buyback_blackout_tilt=0.0,
            earnings_revision_drift=0.30,
            seasonality_cascade_tilt=0.20,
            edgar_8k_surprise=0.20,
            form4_insider_cluster=0.10,
            activist_13d_tilt=0.0,
            s3_atm_dilution_penalty=0.05,
            alfred_vixcls=31.5,
            alfred_hy_oas=6.2,
            exogenous_catalyst_score=0.25,
        ),
    ]
    conviction_records = emit_conviction_signal_records(sample_records)
    conviction_df = pl.DataFrame(conviction_records)
    mo.vstack(
        [
            mo.md(
                "## Fail-Closed `ConvictionSignalInput` Export Records "
                "(`tier0.conviction-universe-rank.v1`)"
            ),
            mo.ui.table(conviction_df),
        ]
    )
    return conviction_df, conviction_records, sample_records


if __name__ == "__main__":
    app.run()
