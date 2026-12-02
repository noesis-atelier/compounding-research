"""Pinned trading_prereg.v1.json loader, stricter-wins merger & live S3+S4 promotion verifier."""

from __future__ import annotations

import hashlib
import hmac
import os
import re
import stat
from itertools import islice
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from sota_convergence.contracts import VerifiedPairedReceipt, _sign_receipt
from sota_convergence.manifest import load_sealed_prereg_sha256

try:
    import scripts.backtest_manifest_io as iom
    import scripts.backtest_manifest_types as tm
except ModuleNotFoundError:  # pragma: no cover - direct script execution
    import backtest_manifest_io as iom
    import backtest_manifest_types as tm

__all__ = ["load_prereg_config", "select_promotion_receipt", "select_verified_trading_receipt"]

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_CELL_RE = re.compile(r"^legs\.(ignition|reversal)\.(long|short|combined)$")
_KIND_STRAT = {
    "ignition": "noesis.playback.mtf_ignition.v1",
    "reversal": "noesis.playback.mtf_reversal.v1",
}
_BUNDLE_FILES = ["fit_manifest.json", "holdout_manifest.json"]
_BUNDLE_LABEL = "fit_manifest.json+holdout_manifest.json"
_VPR_KEYS = tuple(
    k
    for k in VerifiedPairedReceipt.model_fields
    if k not in ("baseline_score", "candidate_score", "prereg_enforced")
)
_MN1 = ("n_trials_floor", "cpcv_min_samples", "cpcv_min_oos_paths", "cpcv_p05_min_bps", "dsr_min")
_MN2 = ("sr_trials_std_min", "hac_t_min", "doubleml_ate_min", "mapie_min_coverage")
_MN3 = ("l1_coverage_min", "cost_bps_per_side_1x_min", "min_mean_bps_2x", "short_borrow_bps_min")
_MN4 = ("early_entry_hac_t_min", "stress_min_mean_bps_2x", "holdout_min_trades")
_MIN_F = frozenset((*_MN1, *_MN2, *_MN3, *_MN4, "holdout_min_mean_bps_2x"))
_MX1 = ("pbo_max", "spa_alpha", "doubleml_p_max", "rule612_stop_frac_max")
_MAX_F = frozenset((*_MX1, "session_drawdown_abs_max_pct"))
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


def _parse_prereg_bytes(
    raw: bytes,
    *,
    expected_reconciled_trials: int | None = None,
    expected_study_id: str | None = None,
) -> tuple[tm.ConsumerConfig, str]:
    prereg_sha = hashlib.sha256(raw).hexdigest()
    data = iom.parse_strict_json_object(raw)
    if data.get("schema_version") != "tier0.compounding-trading-prereg.v1":
        raise tm.ManifestRejectionError("Unsupported prereg schema_version.")
    fw, hw, ec = data.get("fit_window"), data.get("holdout_window"), data.get("early_entry_control")
    strats, cells, cc = (
        data.get("strategies"),
        data.get("registered_cells"),
        data.get("consumer_config"),
    )
    if not (
        all(isinstance(x, dict) for x in (fw, hw, ec, strats, cc))
        and isinstance(cells, list)
        and cells
    ):
        raise tm.ManifestRejectionError("Malformed preregistration contract structure.")
    assert isinstance(fw, dict) and isinstance(hw, dict) and isinstance(ec, dict)  # noqa: S101
    assert isinstance(strats, dict) and isinstance(cc, dict)  # noqa: S101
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
    if isinstance(raw_u := cfg_d.get("prereg_unused_inputs"), dict):
        cfg_d["prereg_unused_inputs"] = {
            k: tuple(v) if isinstance(v, list) else v for k, v in raw_u.items()
        }
    for k, val in pins.items():
        if k in cfg_d and cfg_d[k] != val:
            raise tm.ManifestRejectionError(f"Prereg consumer_config contradicts pinned {k}.")
        cfg_d[k] = val
    cfg_d["expected_cell_bindings"] = bindings
    if expected_reconciled_trials is not None:
        cfg_d["expected_reconciled_trials"] = expected_reconciled_trials
    if expected_study_id is not None:
        cfg_d["expected_study_id"] = expected_study_id
    try:
        base = tm.ConsumerConfig.model_validate(cfg_d)
    except ValidationError as exc:
        raise tm.ManifestRejectionError(f"Preregistration validation failed: {exc}") from exc
    base._prereg_sig = tm._sign_prereg_config(base)
    return base, prereg_sha


def load_prereg_config(
    prereg_path: Path, *, override_config: tm.ConsumerConfig | None = None
) -> tuple[tm.ConsumerConfig, str]:
    """Load canonical trading_prereg.v1.json, compute raw SHA-256, and merge stricter overrides."""
    iom.require_mac_broker_ports_zero()
    base, prereg_sha = _parse_prereg_bytes(iom.read_regular_file_bytes(prereg_path))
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
            for ck, vals in ov.items():
                allowed = set(bv.get("*", ())) | (set() if ck == "*" else set(bv.get(ck, ())))
                if (ck not in bv and "*" not in bv) or not set(vals) <= allowed:
                    raise tm.ManifestRejectionError(
                        f"Config adds prereg_unused_inputs exemption not in prereg: {ck}"
                    )
            merged[f] = {k: tuple(sorted(set(v))) for k, v in ov.items() if v} if ov else dict(bv)
        else:
            if bv not in (None, (), {}) and ov != bv:
                raise tm.ManifestRejectionError(f"Config overrides pinned prereg field: {f}")
            if ov not in (None, (), {}):
                merged[f] = ov
    try:
        out = tm.ConsumerConfig.model_validate(merged)
    except ValidationError as exc:
        raise tm.ManifestRejectionError(f"Merged prereg config validation failed: {exc}") from exc
    out._prereg_sig = tm._sign_prereg_config(out)
    return out, prereg_sha


def _read_dir_file(dir_fd: int, name: str) -> bytes:
    fflags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    ffd = os.open(name, fflags, dir_fd=dir_fd)
    try:
        st = os.fstat(ffd)
        if not stat.S_ISREG(st.st_mode) or st.st_size > tm.MAX_MANIFEST_BYTES:
            raise tm.ManifestRejectionError(f"Invalid source manifest file: {name}")
    except BaseException:
        os.close(ffd)
        raise
    with os.fdopen(ffd, "rb") as fh:
        raw = fh.read(tm.MAX_MANIFEST_BYTES + 1)
    if len(raw) > tm.MAX_MANIFEST_BYTES:
        raise tm.ManifestRejectionError(f"Source manifest exceeds max bytes: {name}")
    return raw


def _read_source_bundle(bundle_dir: Path) -> tuple[bytes, bytes] | tuple[None, str]:
    from scripts.backtest_receipt_store import _directory

    path = bundle_dir.absolute()
    bad_env = any(p.casefold().startswith(".env") for p in path.parts)
    if not bundle_dir.name or "\x00" in str(path) or ".." in path.parts or bad_env:
        return None, "Unsafe paired manifest bundle directory."
    try:
        with _directory(path) as fd:
            with os.scandir(fd) as it:
                batch = list(islice(it, 4))
            if not batch:
                return None, "No paired manifest bundle present."
            if sorted(e.name for e in batch) != _BUNDLE_FILES or not all(
                e.is_file(follow_symlinks=False) for e in batch
            ):
                return None, "Unsigned verdicts are advisory-only; exact FIT+HOLDOUT bundle needed."
            return _read_dir_file(fd, _BUNDLE_FILES[0]), _read_dir_file(fd, _BUNDLE_FILES[1])
    except FileNotFoundError:
        return None, "No paired manifest bundle present."
    except (OSError, tm.ManifestRejectionError) as exc:
        return None, f"Paired manifest bundle rejected: {exc}"


def select_verified_trading_receipt(
    receipts_dir: Path | None = None,
    repo_root: Path | None = None,
    *,
    expected_fit_sha256: str | None = None,
    expected_holdout_sha256: str | None = None,
    expected_prereg_sha256: str | None = None,
    expected_study_id: str | None = None,
    expected_reconciled_trials: int | None = None,
) -> tuple[VerifiedPairedReceipt | None, str]:
    """Verify paired source FIT+HOLDOUT manifests live in-process against external SHA-256 pins."""
    if os.getenv("MAC_BROKER_PORTS") != "0":
        return None, "mac_broker_ports_guard_failed"
    fit_pin, hold_pin = expected_fit_sha256, expected_holdout_sha256
    ok_pins = all(isinstance(x, str) and _HEX64_RE.fullmatch(x) for x in (fit_pin, hold_pin))
    if not ok_pins or not isinstance(fit_pin, str) or not isinstance(hold_pin, str):
        return None, "Missing or invalid expected FIT/HOLDOUT SHA-256 pins."
    if hmac.compare_digest(fit_pin, hold_pin):
        return None, "Expected FIT and HOLDOUT SHA-256 pins must differ."
    t_exp = expected_reconciled_trials
    if isinstance(t_exp, bool) or (t_exp is not None and (not isinstance(t_exp, int) or t_exp < 1)):
        return None, "Invalid expected_reconciled_trials."
    root = repo_root or Path(__file__).resolve().parents[1]
    try:
        prereg_raw = iom.read_regular_file_bytes(root / "configs/trading_prereg.v1.json")
        m_doc = iom.parse_strict_json_object(
            iom.read_regular_file_bytes(root / "SOTA_CONVERGENCE_MANIFEST.json")
        )
    except (OSError, ValueError, TypeError, RecursionError) as exc:
        return None, f"Sealed pre-registration unreadable: {exc}"
    actual = hashlib.sha256(prereg_raw).hexdigest()
    inp = m_doc.get("inputs_sha256")
    s_pin = inp.get("trading_prereg_v1") if isinstance(inp, dict) else None
    sealed = load_sealed_prereg_sha256() if repo_root is None else load_sealed_prereg_sha256(root)
    ok_s = (
        isinstance(s_pin, str)
        and bool(_HEX64_RE.fullmatch(s_pin))
        and hmac.compare_digest(actual, s_pin)
    )
    if not ok_s or not isinstance(sealed, str) or not hmac.compare_digest(actual, sealed):
        return None, "Missing or mismatched sealed prereg_sha256."
    if expected_prereg_sha256 is not None and (
        not isinstance(expected_prereg_sha256, str)
        or not hmac.compare_digest(expected_prereg_sha256, actual)
    ):
        return None, "Expected prereg_sha256 mismatches sealed manifest."
    b_dir = receipts_dir or Path(
        os.getenv("COMPOUNDING_RECEIPTS_DIR") or (root / "artifacts/backtest_receipts")
    )
    bundle = _read_source_bundle(b_dir)
    if bundle[0] is None:
        return None, str(bundle[1])
    fit_raw, hold_raw = bundle
    from scripts.backtest_receipt_store import validate_paired_verdict
    from scripts.verify_backtest_manifest import verify_paired_manifest_bytes

    try:
        cfg, _ = _parse_prereg_bytes(
            prereg_raw, expected_reconciled_trials=t_exp, expected_study_id=expected_study_id
        )
        verdict = verify_paired_manifest_bytes(
            fit_raw, fit_sha256=fit_pin, holdout_bytes=hold_raw, holdout_sha256=hold_pin, config=cfg
        )
        row, (enforced, study_id, scores) = validate_paired_verdict(verdict, _BUNDLE_LABEL)
    except (OSError, ValueError, TypeError, RecursionError) as exc:
        return None, f"Live S3+S4 verification failed: {exc}"
    ok_v = (
        enforced
        and hmac.compare_digest(str(row["prereg_sha256"]), actual)
        and hmac.compare_digest(str(row["fit_manifest_sha256"]), fit_pin)
        and hmac.compare_digest(str(row["holdout_manifest_sha256"]), hold_pin)
        and (expected_study_id is None or study_id == expected_study_id)
        and bool(row["paired_admission_passed"])
        and not row["export_eligible"]
    )
    if not ok_v or scores is None or scores[1] <= max(0.0, scores[0]):
        return None, "Paired source manifests did not pass live S3+S4 admission."
    data = {k: row[k] for k in _VPR_KEYS} | {"prereg_enforced": True, "baseline_score": scores[0]}
    rec = VerifiedPairedReceipt.model_validate(data | {"candidate_score": scores[1]})
    rec._sig = _sign_receipt(rec)
    return rec, f"Verified live S3+S4 paired manifests ({fit_pin[:12]}:{hold_pin[:12]})"


select_promotion_receipt = select_verified_trading_receipt
