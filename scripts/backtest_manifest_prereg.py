"""Pinned trading_prereg.v1.json loader, stricter-wins merger & verified paired receipt selector."""

from __future__ import annotations

import hashlib
import hmac
import re
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from sota_convergence.contracts import VerifiedPairedReceipt
from sota_convergence.manifest import load_sealed_prereg_sha256

try:
    import scripts.backtest_manifest_io as iom
    import scripts.backtest_manifest_types as tm
except ModuleNotFoundError:  # pragma: no cover - direct script execution
    import backtest_manifest_io as iom
    import backtest_manifest_types as tm

__all__ = ["load_prereg_config", "select_verified_trading_receipt"]

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_VPR_KEYS = tuple(
    k for k in VerifiedPairedReceipt.model_fields if k not in ("baseline_score", "candidate_score")
)
_MIN_F = frozenset(
    (
        "n_trials_floor",
        "cpcv_min_samples",
        "cpcv_min_oos_paths",
        "cpcv_p05_min_bps",
        "dsr_min",
        "sr_trials_std_min",
        "hac_t_min",
        "doubleml_ate_min",
        "mapie_min_coverage",
        "cost_bps_per_side_1x_min",
        "min_mean_bps_2x",
        "l1_coverage_min",
        "short_borrow_bps_min",
        "early_entry_hac_t_min",
        "stress_min_mean_bps_2x",
        "holdout_min_trades",
        "holdout_min_mean_bps_2x",
    )
)
_MAX_F = frozenset(
    (
        "pbo_max",
        "spa_alpha",
        "doubleml_p_max",
        "rule612_stop_frac_max",
        "session_drawdown_abs_max_pct",
    )
)
_BOOL_OR_F = frozenset(("require_early_entry", "require_vol_gating_ablation"))


def load_prereg_config(
    prereg_path: Path, *, override_config: tm.ConsumerConfig | None = None
) -> tuple[tm.ConsumerConfig, str]:
    """Load canonical trading_prereg.v1.json, compute raw SHA-256, and merge stricter overrides."""
    iom.require_mac_broker_ports_zero()
    raw = iom.read_regular_file_bytes(prereg_path)
    prereg_sha = hashlib.sha256(raw).hexdigest()
    data = iom.parse_strict_json_object(raw)
    if data.get("schema_version") != "tier0.compounding-trading-prereg.v1":
        raise tm.ManifestRejectionError("Unsupported prereg schema_version.")
    fw, hw = data.get("fit_window"), data.get("holdout_window")
    ec, strats = data.get("early_entry_control"), data.get("strategies")
    cells, cc = data.get("registered_cells"), data.get("consumer_config")
    if (
        not isinstance(fw, dict)
        or not isinstance(hw, dict)
        or not isinstance(ec, dict)
        or not isinstance(strats, dict)
        or not isinstance(cc, dict)
        or not isinstance(cells, list)
        or not cells
    ):
        raise tm.ManifestRejectionError("Malformed preregistration contract structure.")
    exp_strats: dict[str, tuple[str, str, str]] = {}
    for sid, spec in strats.items():
        if not isinstance(spec, dict):
            raise tm.ManifestRejectionError(f"Malformed strategy pin: {sid}")
        exp_strats[str(sid)] = (
            str(spec.get("definition_source_sha256", "")),
            str(spec.get("definition_params_sha256", "")),
            str(spec.get("trigger_timeframe", "")),
        )
    pins: dict[str, Any] = {
        "expected_prereg_sha256": prereg_sha,
        "expected_wall_ns": data.get("cutoff_end_ns"),
        "expected_fit_start_ns": fw.get("start_ns_inclusive"),
        "expected_fit_end_ns": fw.get("end_ns_inclusive"),
        "expected_holdout_start_ns": hw.get("start_ns_inclusive"),
        "expected_holdout_end_ns": hw.get("end_ns_inclusive"),
        "expected_cell_ids": tuple(cells),
        "control_entry_delay_bars": ec.get("control_delay_bars"),
    }
    cfg_d: dict[str, Any] = dict(cc)
    if isinstance(cfg_d.get("expected_cell_ids"), list):
        cfg_d["expected_cell_ids"] = tuple(cfg_d["expected_cell_ids"])
    for k, val in pins.items():
        if k in cfg_d and cfg_d[k] != val:
            raise tm.ManifestRejectionError(f"Prereg consumer_config contradicts pinned {k}.")
        cfg_d[k] = val
    cfg_d["expected_strategies"] = exp_strats
    try:
        base = tm.ConsumerConfig.model_validate(cfg_d)
    except ValidationError as exc:
        raise tm.ManifestRejectionError(f"Preregistration validation failed: {exc}") from exc
    if override_config is None:
        return base, prereg_sha
    merged = base.model_dump()
    for f in override_config.model_fields_set:
        bv, ov = getattr(base, f), getattr(override_config, f)
        if f in _MIN_F:
            merged[f] = max(bv, ov)
        elif f in _MAX_F:
            merged[f] = min(bv, ov)
        elif f in _BOOL_OR_F:
            merged[f] = bool(bv or ov)
        elif f == "prereg_unused_inputs":
            merged[f] = {
                k: tuple(sorted(set(bv.get(k, ())) | set(ov.get(k, ())))) for k in set(bv) | set(ov)
            }
        else:
            if bv not in (None, (), {}) and ov != bv:
                raise tm.ManifestRejectionError(f"Config overrides pinned prereg field: {f}")
            if ov not in (None, (), {}):
                merged[f] = ov
    try:
        return tm.ConsumerConfig.model_validate(merged), prereg_sha
    except ValidationError as exc:
        raise tm.ManifestRejectionError(f"Merged prereg config validation failed: {exc}") from exc


def select_verified_trading_receipt(
    receipts_dir: Path | None = None, *, expected_prereg_sha256: str | None = None
) -> tuple[VerifiedPairedReceipt | None, str]:
    """Fail-closed selector returning one S4-verified admitted paired receipt or None."""
    from scripts.backtest_receipt_store import _scan_receipts

    _, rows, scores, rejected = _scan_receipts(receipts_dir)
    if rejected:
        return None, f"Rejected receipt(s) in store: {rejected[0]['reason']}"
    if not rows:
        return None, "No verified paired receipts present."
    pin = (
        expected_prereg_sha256
        if expected_prereg_sha256 is not None
        else load_sealed_prereg_sha256()
    )
    if not isinstance(pin, str) or not _HEX64_RE.fullmatch(pin):
        return None, "Missing or invalid expected prereg_sha256 pin."
    if any(not hmac.compare_digest(str(r["prereg_sha256"]), pin) for r in rows):
        return None, "Receipt prereg_sha256 mismatch."
    admitted = [
        VerifiedPairedReceipt.model_validate(
            {
                **{k: r[k] for k in _VPR_KEYS},
                "baseline_score": scores[r["receipt_file"]][0],
                "candidate_score": scores[r["receipt_file"]][1],
            }
        )
        for r in rows
        if r["receipt_file"] in scores
    ]
    if not admitted:
        return None, "No admitted paired receipts found."
    best = max(
        admitted,
        key=lambda r: (r.candidate_score - r.baseline_score, r.candidate_score, r.receipt_file),
    )
    return best, f"Verified S3+S4 paired receipt {best.receipt_file}"
