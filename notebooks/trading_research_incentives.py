import marimo

__generated_with = "0.26.0"
app = marimo.App(width="medium")

with app.setup:
    import hashlib
    import json
    import math
    import os
    import tomllib
    from datetime import date
    from pathlib import Path
    from typing import Any

    import marimo as mo
    import numpy as np
    import polars as pl
    from scipy.stats import norm

    from sota_convergence.definitions import broker_ports_clear

    EULER_MASCHERONI = 0.5772156649015329
    PIT_WALL_DATE = date(2026, 10, 15)
    TIER0_HLZ_TRIALS_BASELINE = 172
    RULE612_STOP_CAP_PCT = 0.02


@app.function
def sha256_file(path: Path) -> str:
    """Return hex SHA-256 digest of a file."""
    return hashlib.sha256(path.read_bytes()).hexdigest()


@app.function
def build_preregistration_envelope(
    repo_root: Path,
    topic_slug: str = "trading-research-incentives",
    *,
    pit_cutoff: str = "2026-10-15",
    mac_broker_ports: int | None = None,
) -> dict[str, Any]:
    """Build deterministic SHA-256 pre-registration envelope for Track A research."""
    cutoff_dt = date.fromisoformat(pit_cutoff)
    env_ports = (
        mac_broker_ports
        if mac_broker_ports is not None
        else int(os.environ.get("MAC_BROKER_PORTS", "0"))
    )
    topic_dir = repo_root / "topics" / topic_slug
    tracked_rel_paths = (
        f"topics/{topic_slug}/README.md",
        f"topics/{topic_slug}/topic.toml",
        "docs/adr/ADR-0006-trading-research-incentives-and-proper-scoring.md",
        "evals/convergence_eval.py",
    )
    file_digests: dict[str, str] = {}
    for rel in tracked_rel_paths:
        target = repo_root / rel
        if not target.is_file():
            raise FileNotFoundError(f"Missing pre-registered artifact: {rel}")
        file_digests[rel] = sha256_file(target)

    topic_cfg = tomllib.loads((topic_dir / "topic.toml").read_text(encoding="utf-8"))
    gov = topic_cfg.get("governance", {})
    canonical_payload = {
        "topic": topic_slug,
        "pit_cutoff": pit_cutoff,
        "mac_broker_ports": env_ports,
        "governance": {
            "pit_cutoff": str(gov.get("pit_cutoff", "")),
            "mac_broker_ports": int(gov.get("mac_broker_ports", -1)),
            "pre_register_sha256_required": bool(gov.get("pre_register_sha256_required", False)),
            "immutable_oracle_required": bool(gov.get("immutable_oracle_required", False)),
            "monotonic_trial_n_incl_crashes": bool(
                gov.get("monotonic_trial_n_incl_crashes", False)
            ),
        },
        "files_sha256": file_digests,
    }
    raw = json.dumps(canonical_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    envelope_sha256 = hashlib.sha256(raw).hexdigest()
    ports_clear = broker_ports_clear()
    violations: list[str] = []
    if cutoff_dt > PIT_WALL_DATE:
        violations.append(f"PIT cutoff {pit_cutoff} exceeds pre-wall ceiling 2026-10-15")
    if env_ports != 0 or not ports_clear:
        violations.append(
            f"MAC_BROKER_PORTS must equal 0 with closed broker ports (got {env_ports})"
        )
    if canonical_payload["governance"]["pit_cutoff"] != "2026-10-15":
        violations.append("topic.toml governance.pit_cutoff != '2026-10-15'")
    if not canonical_payload["governance"]["pre_register_sha256_required"]:
        violations.append("topic.toml governance.pre_register_sha256_required is False")
    if not canonical_payload["governance"]["immutable_oracle_required"]:
        violations.append("topic.toml governance.immutable_oracle_required is False")
    return {
        **canonical_payload,
        "broker_ports_clear": ports_clear,
        "envelope_sha256": envelope_sha256,
        "violations": violations,
        "valid": len(violations) == 0,
    }


@app.function
def verify_preregistration_envelope(envelope: dict[str, Any], repo_root: Path) -> list[str]:
    """Fail closed if any pre-registered artifact or governance invariant mutated."""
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
        violations.append("Missing files_sha256 map in envelope")
        return violations
    for rel, expected_digest in sorted(digests.items()):
        path = repo_root / rel
        if not path.is_file():
            violations.append(f"Missing tracked file: {rel}")
        elif sha256_file(path) != expected_digest:
            violations.append(f"Mid-campaign mutation detected in {rel}")
    return violations


@app.function
def expected_max_sharpe(num_trials: int, sr_std: float = 1.0) -> float:
    """Bailey & Lopez de Prado (2014) expected maximum Sharpe across N trials."""
    if num_trials < 1:
        raise ValueError("num_trials must be >= 1")
    if not math.isfinite(sr_std) or sr_std <= 0.0:
        raise ValueError("sr_std must be finite and > 0")
    if num_trials == 1:
        return 0.0
    z1 = float(norm.ppf(1.0 - 1.0 / num_trials))
    z2 = float(norm.ppf(1.0 - 1.0 / (num_trials * math.e)))
    return sr_std * ((1.0 - EULER_MASCHERONI) * z1 + EULER_MASCHERONI * z2)


@app.function
def deflated_sharpe_ratio(
    observed_sr: float,
    num_obs: int,
    num_trials: int,
    *,
    skewness: float = 0.0,
    kurtosis: float = 3.0,
    sr_std: float = 0.15,
) -> dict[str, float]:
    """Compute Bailey & Lopez de Prado Deflated Sharpe Ratio (DSR) and benchmark SR0."""
    if num_obs <= 1:
        raise ValueError("num_obs must be > 1")
    if num_trials < 1:
        raise ValueError("num_trials must be >= 1")
    sr0 = expected_max_sharpe(num_trials, sr_std=sr_std)
    var_factor = 1.0 - skewness * observed_sr + ((kurtosis - 1.0) / 4.0) * (observed_sr**2)
    if not math.isfinite(var_factor) or var_factor <= 0.0:
        raise ValueError(f"Non-positive Sharpe variance factor: {var_factor}")
    se_sr = math.sqrt(var_factor / (num_obs - 1))
    z_score = (observed_sr - sr0) / se_sr
    return {
        "observed_sr": observed_sr,
        "sr0_hurdle": sr0,
        "se_sr": se_sr,
        "z_score": z_score,
        "dsr": float(norm.cdf(z_score)),
    }


@app.function
def minimum_track_record_length(
    observed_sr: float,
    num_trials: int,
    *,
    confidence: float = 0.95,
    skewness: float = 0.0,
    kurtosis: float = 3.0,
    sr_std: float = 0.15,
) -> float:
    """Minimum Track Record Length (MinTRL) needed for DSR >= confidence."""
    if not (0.5 < confidence < 1.0):
        raise ValueError("confidence must be in (0.5, 1.0)")
    sr0 = expected_max_sharpe(num_trials, sr_std=sr_std)
    if observed_sr <= sr0:
        return math.inf
    var_factor = 1.0 - skewness * observed_sr + ((kurtosis - 1.0) / 4.0) * (observed_sr**2)
    if not math.isfinite(var_factor) or var_factor <= 0.0:
        raise ValueError(f"Non-positive Sharpe variance factor: {var_factor}")
    z_alpha = float(norm.ppf(confidence))
    return 1.0 + var_factor * ((z_alpha / (observed_sr - sr0)) ** 2)


@app.function
def brier_score(probs: np.ndarray, outcomes: np.ndarray) -> float:
    """Strictly proper Brier score for binary event probabilities."""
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
def verify_proper_scoring_propriety(
    *,
    seed: int = 42,
    n_samples: int = 25_000,
) -> dict[str, Any]:
    """Empirically verify Brier and Gaussian CRPS achieve unique minimum at true law."""
    rng = np.random.default_rng(seed)
    p_true = rng.uniform(0.15, 0.85, size=n_samples)
    y_bin = rng.binomial(1, p_true).astype(float)
    brier_models = {
        "true_calibrated": brier_score(p_true, y_bin),
        "overconfident": brier_score(np.clip(0.5 + 1.6 * (p_true - 0.5), 0.01, 0.99), y_bin),
        "underconfident": brier_score(0.5 + 0.4 * (p_true - 0.5), y_bin),
        "biased_plus_12pct": brier_score(np.clip(p_true + 0.12, 0.01, 0.99), y_bin),
    }

    mu_true = 0.0005
    sigma_true = 0.015
    y_cont = rng.normal(mu_true, sigma_true, size=n_samples)
    crps_models = {
        "true_distribution": float(np.mean(gaussian_crps(y_cont, mu_true, sigma_true))),
        "overconfident_half_vol": float(np.mean(gaussian_crps(y_cont, mu_true, 0.5 * sigma_true))),
        "underconfident_wide_vol": float(np.mean(gaussian_crps(y_cont, mu_true, 1.8 * sigma_true))),
        "mean_biased": float(
            np.mean(gaussian_crps(y_cont, mu_true + 0.6 * sigma_true, sigma_true))
        ),
    }
    brier_winner = min(brier_models, key=brier_models.__getitem__)
    crps_winner = min(crps_models, key=crps_models.__getitem__)
    return {
        "brier": brier_models,
        "crps": crps_models,
        "theoretical_true_crps": sigma_true / math.sqrt(math.pi),
        "brier_proper": brier_winner == "true_calibrated",
        "crps_proper": crps_winner == "true_distribution",
    }


@app.function
def triple_barrier_labels(
    prices: np.ndarray,
    primary_side: np.ndarray,
    sigma: np.ndarray,
    *,
    pt_mult: float = 1.5,
    sl_mult: float = 1.0,
    max_holding_bars: int = 5,
    max_stop_pct: float = RULE612_STOP_CAP_PCT,
) -> list[dict[str, Any]]:
    """Construct Rule-612-capped triple-barrier labels with explicit exit-bar spans."""
    px = np.asarray(prices, dtype=float)
    side = np.asarray(primary_side, dtype=int)
    vol = np.asarray(sigma, dtype=float)
    if not (px.ndim == 1 and px.shape == side.shape == vol.shape and px.size > 2):
        raise ValueError("prices, primary_side, and sigma must be matching 1D arrays (len > 2)")
    if max_holding_bars < 1 or max_stop_pct <= 0.0 or max_stop_pct > RULE612_STOP_CAP_PCT:
        raise ValueError("max_holding_bars >= 1 and 0 < max_stop_pct <= 0.02 required")
    records: list[dict[str, Any]] = []
    n = px.size
    for idx in range(n - 1):
        s_i = int(side[idx])
        if s_i not in (-1, 1):
            continue
        pt_lim = max(pt_mult * float(vol[idx]), 1e-4)
        sl_lim = min(max(sl_mult * float(vol[idx]), 1e-4), max_stop_pct)
        end_idx = min(idx + max_holding_bars, n - 1)
        hit = "VERTICAL"
        exit_idx = end_idx
        realized = s_i * (float(px[end_idx]) / float(px[idx]) - 1.0)
        for j in range(idx + 1, end_idx + 1):
            r_j = s_i * (float(px[j]) / float(px[idx]) - 1.0)
            if r_j >= pt_lim:
                hit, exit_idx, realized = "PT", j, r_j
                break
            if r_j <= -sl_lim:
                hit, exit_idx, realized = "SL", j, r_j
                break
        records.append(
            {
                "entry_idx": idx,
                "exit_idx": exit_idx,
                "primary_side": s_i,
                "pt_pct": pt_lim,
                "stop_pct": sl_lim,
                "barrier": hit,
                "realized_ret": realized,
                "meta_label": 1 if realized > 0.0 else 0,
            }
        )
    return records


@app.function
def meta_labeling_separation_check(
    labels: list[dict[str, Any]],
    meta_probs: np.ndarray,
    *,
    prob_threshold: float = 0.55,
    embargo_bars: int = 2,
) -> dict[str, Any]:
    """Verify primary-side invariance, meta-sizing lift, and purged split separation."""
    probs = np.asarray(meta_probs, dtype=float)
    if len(labels) == 0 or probs.size != len(labels):
        raise ValueError("labels and meta_probs must have identical non-zero length")
    if np.any(~np.isfinite(probs)) or np.any(probs < 0.0) or np.any(probs > 1.0):
        raise ValueError("meta_probs must lie in [0, 1]")
    y_true = np.array([float(r["meta_label"]) for r in labels], dtype=float)
    sides = np.array([int(r["primary_side"]) for r in labels], dtype=int)
    rets = np.array([float(r["realized_ret"]) for r in labels], dtype=float)

    bet_sizes = np.where(probs >= prob_threshold, np.clip(2.0 * probs - 1.0, 0.0, 1.0), 0.0)
    sized_positions = sides * bet_sizes
    side_flips = int(np.sum((sized_positions != 0.0) & (np.sign(sized_positions) != sides)))
    taken_mask = bet_sizes > 0.0
    base_precision = float(np.mean(y_true))
    meta_precision = float(np.mean(y_true[taken_mask])) if np.any(taken_mask) else 0.0
    base_mean_ret = float(np.mean(rets))
    meta_mean_ret = float(np.mean(rets * bet_sizes))

    split_bar = int(labels[len(labels) // 2]["entry_idx"])
    train_spans = [r for r in labels if int(r["exit_idx"]) < split_bar - embargo_bars]
    test_spans = [r for r in labels if int(r["entry_idx"]) >= split_bar]
    purge_leakage = sum(
        1
        for tr in train_spans
        for te in test_spans
        if int(tr["exit_idx"]) + embargo_bars >= int(te["entry_idx"])
    )
    return {
        "n_events": len(labels),
        "side_flips": side_flips,
        "max_stop_pct": max(float(r["stop_pct"]) for r in labels),
        "rule612_stop_compliant": all(
            float(r["stop_pct"]) <= RULE612_STOP_CAP_PCT + 1e-12 for r in labels
        ),
        "base_precision": base_precision,
        "meta_precision": meta_precision,
        "base_mean_ret": base_mean_ret,
        "meta_mean_ret": meta_mean_ret,
        "meta_brier": brier_score(probs, y_true),
        "purged_train_count": len(train_spans),
        "purged_test_count": len(test_spans),
        "purge_leakage_count": purge_leakage,
    }


@app.function
def evaluate_regime_stress_scorecard(
    returns: np.ndarray,
    vixcls: np.ndarray,
    hy_oas: np.ndarray,
    *,
    vix_threshold: float = 30.0,
    hy_oas_threshold: float = 6.0,
    max_stress_drawdown: float = -0.10,
) -> dict[str, Any]:
    """Stratify out-of-sample returns across ALFRED PIT VIXCLS and BAMLH0A0HYM2 stress regimes."""
    r = np.asarray(returns, dtype=float)
    vix = np.asarray(vixcls, dtype=float)
    oas = np.asarray(hy_oas, dtype=float)
    if not (r.ndim == 1 and r.shape == vix.shape == oas.shape and r.size >= 10):
        raise ValueError("returns, vixcls, and hy_oas must be matching 1D arrays (len >= 10)")

    def _slice_stats(mask: np.ndarray) -> dict[str, float | int]:
        sub = r[mask]
        if sub.size < 2:
            return {"n_obs": int(sub.size), "mean_bps": 0.0, "ann_sharpe": 0.0, "max_dd": 0.0}
        eq = np.cumprod(1.0 + sub)
        dd = float(np.min(eq / np.maximum.accumulate(eq) - 1.0))
        sd = float(np.std(sub, ddof=1))
        sharpe = (float(np.mean(sub)) / sd * math.sqrt(252.0)) if sd > 1e-12 else 0.0
        return {
            "n_obs": int(sub.size),
            "mean_bps": float(np.mean(sub) * 1e4),
            "ann_sharpe": sharpe,
            "max_dd": dd,
        }

    masks = {
        "CALM": (vix < vix_threshold) & (oas < hy_oas_threshold),
        "VIXCLS_GE_30": vix >= vix_threshold,
        "BAMLH0A0HYM2_GE_6": oas >= hy_oas_threshold,
        "JOINT_STRESS": (vix >= vix_threshold) | (oas >= hy_oas_threshold),
    }
    regimes = {name: _slice_stats(mask) for name, mask in masks.items()}
    joint = regimes["JOINT_STRESS"]
    stress_gate_passed = (
        int(joint["n_obs"]) >= 5
        and float(joint["ann_sharpe"]) > 0.0
        and float(joint["max_dd"]) >= max_stress_drawdown
    )
    return {"regimes": regimes, "stress_gate_passed": stress_gate_passed}


@app.cell
def _():
    repo_root = Path(__file__).resolve().parents[1]
    envelope = build_preregistration_envelope(repo_root)
    envelope_violations = verify_preregistration_envelope(envelope, repo_root)
    mo.vstack(
        [
            mo.md("# ADR-0006: Trading Research Incentives & Strictly Proper Scoring"),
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
    trial_counts = (1, 10, 50, TIER0_HLZ_TRIALS_BASELINE, 500, 1000)
    dsr_rows = []
    for n_trials in trial_counts:
        stats = deflated_sharpe_ratio(
            observed_sr=0.18,
            num_obs=504,
            num_trials=n_trials,
            skewness=-0.35,
            kurtosis=4.5,
            sr_std=0.05,
        )
        min_trl = minimum_track_record_length(
            observed_sr=0.18,
            num_trials=n_trials,
            confidence=0.95,
            skewness=-0.35,
            kurtosis=4.5,
            sr_std=0.05,
        )
        dsr_rows.append(
            {
                "cumulative_N": n_trials,
                "sr0_hurdle": round(stats["sr0_hurdle"], 4),
                "dsr": round(stats["dsr"], 4),
                "min_trl_obs": round(min_trl, 1) if math.isfinite(min_trl) else float("inf"),
            }
        )
    dsr_df = pl.DataFrame(dsr_rows)
    mo.vstack(
        [
            mo.md(
                "## Deflated Sharpe Ratio & MinTRL Sweep "
                f"(highlighting `tier0-quant` `hlz_trials_logged = {TIER0_HLZ_TRIALS_BASELINE}`)"
            ),
            mo.ui.table(dsr_df),
        ]
    )
    return (dsr_df,)


@app.cell
def _():
    propriety = verify_proper_scoring_propriety(seed=42, n_samples=25_000)
    scoring_rows = [
        {"rule": "Brier", "model": k, "score": round(v, 6)} for k, v in propriety["brier"].items()
    ] + [{"rule": "CRPS", "model": k, "score": round(v, 6)} for k, v in propriety["crps"].items()]
    scoring_df = pl.DataFrame(scoring_rows)
    mo.vstack(
        [
            mo.md(
                "## Strictly Proper Scoring Propriety Verification "
                f"(Brier proper: `{propriety['brier_proper']}` | "
                f"CRPS proper: `{propriety['crps_proper']}`)"
            ),
            mo.ui.table(scoring_df),
        ]
    )
    return propriety, scoring_df


@app.cell
def _():
    rng = np.random.default_rng(7)
    n_bars = 240
    vix_series = np.where(np.arange(n_bars) % 60 >= 45, 34.0, 17.5)
    hy_oas_series = np.where(np.arange(n_bars) % 80 >= 65, 6.8, 3.6)
    bar_sigma = np.where((vix_series >= 30.0) | (hy_oas_series >= 6.0), 0.018, 0.008)
    raw_rets = rng.normal(0.0006, bar_sigma)
    prices = 100.0 * np.cumprod(1.0 + raw_rets)
    primary_side = np.where(np.arange(n_bars) % 3 == 0, -1, 1)
    labels = triple_barrier_labels(prices, primary_side, bar_sigma)
    y_vec = np.array([float(r["meta_label"]) for r in labels])
    meta_probs = np.clip(0.35 + 0.40 * y_vec + rng.normal(0.0, 0.08, size=len(labels)), 0.05, 0.95)
    meta_check = meta_labeling_separation_check(labels, meta_probs)
    stress_scorecard = evaluate_regime_stress_scorecard(raw_rets, vix_series, hy_oas_series)
    regime_df = pl.DataFrame([{"regime": k, **v} for k, v in stress_scorecard["regimes"].items()])
    mo.vstack(
        [
            mo.md(
                "## Triple-Barrier, Meta-Labeling & ALFRED Regime Stress Scorecard "
                f"(Side flips: `{meta_check['side_flips']}` | "
                f"Purge leakage: `{meta_check['purge_leakage_count']}` | "
                f"Stress gate passed: `{stress_scorecard['stress_gate_passed']}`)"
            ),
            mo.ui.table(regime_df),
        ]
    )
    return meta_check, regime_df, stress_scorecard


if __name__ == "__main__":
    app.run()
