"""Pinned trading_prereg.v1.json loader, stricter-wins merger & verified paired receipt selector."""

from __future__ import annotations

import hashlib
import hmac
import re
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from sota_convergence.contracts import VerifiedPairedReceipt, _mint_verified_receipt
from sota_convergence.manifest import load_sealed_prereg_sha256

try:
    import scripts.backtest_manifest_io as iom
    import scripts.backtest_manifest_types as tm
except ModuleNotFoundError:  # pragma: no cover - direct script execution
    import backtest_manifest_io as iom
    import backtest_manifest_types as tm

__all__ = ["load_prereg_config", "select_verified_trading_receipt"]

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_CELL_RE = re.compile(r"^legs\.(ignition|reversal)\.(long|short|combined)$")
_KIND_STRAT = {
    "ignition": "noesis.playback.mtf_ignition.v1",
    "reversal": "noesis.playback.mtf_reversal.v1",
}
_VPR_KEYS = tuple(
    k
    for k in VerifiedPairedReceipt.model_fields
    if k not in ("baseline_score", "candidate_score", "prereg_enforced")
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


def _build_cell_bindings(
    cells: list[Any], strats: dict[str, Any]
) -> dict[str, tuple[str, str, str, str, str, str]]:
    exp_strats: dict[str, tuple[str, str, str]] = {}
    for sid, spec in strats.items():
        if not isinstance(spec, dict):
            raise tm.ManifestRejectionError(f"Malformed strategy pin: {sid}")
        exp_strats[str(sid)] = (
            str(spec.get("definition_source_sha256", "")),
            str(spec.get("definition_params_sha256", "")),
            str(spec.get("trigger_timeframe", "")),
        )
    bindings: dict[str, tuple[str, str, str, str, str, str]] = {}
    for raw_cid in cells:
        if not isinstance(raw_cid, str) or not (m := _CELL_RE.fullmatch(raw_cid)):
            raise tm.ManifestRejectionError(f"Unsupported registered cell_id: {raw_cid!r}")
        kind_l, dir_l = m.group(1), m.group(2)
        sid = _KIND_STRAT[kind_l]
        if sid not in exp_strats:
            raise tm.ManifestRejectionError(f"Missing strategy pin {sid} for cell {raw_cid}.")
        src_sha, params_sha, tf = exp_strats[sid]
        bindings[raw_cid] = (sid, src_sha, params_sha, tf, kind_l.upper(), dir_l.upper())
    return bindings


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
    bindings = _build_cell_bindings(cells, strats)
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
    if isinstance(cfg_d.get("prereg_unused_inputs"), dict):
        cfg_d["prereg_unused_inputs"] = {
            k: tuple(v) if isinstance(v, list) else v
            for k, v in cfg_d["prereg_unused_inputs"].items()
        }
    for k, val in pins.items():
        if k in cfg_d and cfg_d[k] != val:
            raise tm.ManifestRejectionError(f"Prereg consumer_config contradicts pinned {k}.")
        cfg_d[k] = val
    cfg_d["expected_cell_bindings"] = bindings
    try:
        base = tm.ConsumerConfig.model_validate(cfg_d)
    except ValidationError as exc:
        raise tm.ManifestRejectionError(f"Preregistration validation failed: {exc}") from exc
    if override_config is None:
        base._prereg_enforced = True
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
            for ck, vals in ov.items():
                allowed = set(bv.get("*", ())) | (set() if ck == "*" else set(bv.get(ck, ())))
                if (ck not in bv and "*" not in bv) or not set(vals) <= allowed:
                    raise tm.ManifestRejectionError(
                        f"Config adds prereg_unused_inputs exemption not in prereg: {ck}"
                    )
            merged[f] = {k: tuple(sorted(set(v))) for k, v in ov.items() if v} if ov else bv
        else:
            if bv not in (None, (), {}) and ov != bv:
                raise tm.ManifestRejectionError(f"Config overrides pinned prereg field: {f}")
            if ov not in (None, (), {}):
                merged[f] = ov
    try:
        out = tm.ConsumerConfig.model_validate(merged)
    except ValidationError as exc:
        raise tm.ManifestRejectionError(f"Merged prereg config validation failed: {exc}") from exc
    out._prereg_enforced = True
    return out, prereg_sha


def select_verified_trading_receipt(
    receipts_dir: Path | None = None,
    *,
    expected_prereg_sha256: str | None = None,
    expected_study_id: str | None = None,
) -> tuple[VerifiedPairedReceipt | None, str]:
    """Fail-closed selector requiring 0 rejected files and exactly 1 admitted prereg receipt."""
    from scripts.backtest_receipt_store import _scan_receipts

    _, rows, meta, rejected = _scan_receipts(receipts_dir)
    if rejected:
        return None, f"Rejected receipt(s) in store: {rejected[0]['reason']}"
    if not rows:
        return None, "No verified paired receipts present."
    if len(rows) != 1:
        return None, f"Expected exactly 1 verified paired receipt, found {len(rows)}."
    sealed = load_sealed_prereg_sha256()
    if not isinstance(sealed, str) or not _HEX64_RE.fullmatch(sealed):
        return None, "Missing or invalid sealed prereg_sha256."
    if expected_prereg_sha256 is not None and (
        not isinstance(expected_prereg_sha256, str)
        or not hmac.compare_digest(expected_prereg_sha256, sealed)
    ):
        return None, "Expected prereg_sha256 mismatches sealed manifest."
    row = rows[0]
    if not hmac.compare_digest(str(row["prereg_sha256"]), sealed):
        return None, "Receipt prereg_sha256 mismatch."
    prereg_enforced, study_id, scores = meta[row["receipt_file"]]
    if not prereg_enforced:
        return None, "Receipt missing prereg_enforced=True."
    if expected_study_id is not None and study_id != expected_study_id:
        return None, "Receipt study_id mismatch."
    if not row["paired_admission_passed"] or scores is None:
        return None, "Paired receipt did not pass S4 admission."
    rec = _mint_verified_receipt(
        {
            **{k: row[k] for k in _VPR_KEYS},
            "prereg_enforced": True,
            "baseline_score": scores[0],
            "candidate_score": scores[1],
        }
    )
    return rec, f"Verified S3+S4 paired receipt {rec.receipt_file}"
