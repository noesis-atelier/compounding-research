"""Offline SHA-256-pinned ADR-0011 backtest manifest verifier and CLI."""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import sys
from pathlib import Path
from typing import Any

from pydantic import ValidationError

try:
    import scripts.backtest_manifest_eval as em
    import scripts.backtest_manifest_io as iom
    import scripts.backtest_manifest_pair as pm
    import scripts.backtest_manifest_prereg as prm
    import scripts.backtest_manifest_schema as sm
    import scripts.backtest_manifest_types as tm
except ModuleNotFoundError:  # pragma: no cover - direct script execution
    import backtest_manifest_eval as em
    import backtest_manifest_io as iom
    import backtest_manifest_pair as pm
    import backtest_manifest_prereg as prm
    import backtest_manifest_schema as sm
    import backtest_manifest_types as tm

ConsumerConfig = tm.ConsumerConfig
ManifestRejectionError = tm.ManifestRejectionError
IMMUTABLE_MAX_STOP_FRAC = tm.IMMUTABLE_MAX_STOP_FRAC
IMMUTABLE_MAX_DRAWDOWN_ABS_PCT = tm.IMMUTABLE_MAX_DRAWDOWN_ABS_PCT
PREWALL_WALL_NS = tm.PREWALL_WALL_NS
VERDICT_SCHEMA_VERSION = tm.VERDICT_SCHEMA_VERSION
load_consumer_config = iom.load_consumer_config
load_prereg_config = prm.load_prereg_config
load_verifier_config = iom.load_verifier_config

__all__ = [
    "ConsumerConfig",
    "IMMUTABLE_MAX_DRAWDOWN_ABS_PCT",
    "IMMUTABLE_MAX_STOP_FRAC",
    "ManifestRejectionError",
    "PREWALL_WALL_NS",
    "VERDICT_SCHEMA_VERSION",
    "load_consumer_config",
    "load_prereg_config",
    "load_verifier_config",
    "main",
    "verify_manifest_bytes",
    "verify_manifest_file",
    "verify_paired_manifest_bytes",
    "verify_paired_manifest_files",
    "verify_paired_manifests",
]


def _verify_bytes_and_parse(
    raw_bytes: bytes, *, expected_sha256: str, max_bytes: int = tm.MAX_MANIFEST_BYTES
) -> tuple[dict[str, Any], str]:
    iom.require_mac_broker_ports_zero()
    pin = iom.validate_hex64(expected_sha256, "expected SHA-256 pin")
    if type(raw_bytes) is not bytes:
        raise tm.ManifestRejectionError("Manifest input must be exact bytes.")
    if len(raw_bytes) > max_bytes:
        raise tm.ManifestRejectionError(f"Payload size {len(raw_bytes)} exceeds max {max_bytes}.")
    actual = hashlib.sha256(raw_bytes).hexdigest()
    if not hmac.compare_digest(actual, pin):
        raise tm.ManifestRejectionError(f"SHA-256 digest mismatch: expected {pin}, got {actual}.")
    payload = iom.parse_strict_json_object(raw_bytes)
    iom.reject_raw_market_rows(payload)
    return payload, actual


def _evaluate_manifest_payload(
    payload: dict[str, Any], *, verified_sha256: str, config: tm.ConsumerConfig | None = None
) -> tuple[sm.BacktestManifest, dict[str, Any]]:
    try:
        manifest = sm.BacktestManifest.model_validate(payload)
    except ValidationError as exc:
        raise tm.ManifestRejectionError(f"Manifest schema validation failed: {exc}") from exc
    cfg = config or tm.ConsumerConfig()
    for c_attr, m_attr in (
        ("expected_prereg_sha256", "prereg_sha256"),
        ("expected_study_id", "study_id"),
        ("expected_git_commit", "git_commit"),
        ("expected_catalog_snapshot_sha256", "catalog_snapshot_sha256"),
    ):
        if (exp := getattr(cfg, c_attr)) and getattr(manifest, m_attr) != exp:
            raise tm.ManifestRejectionError(f"Manifest {m_attr} does not match consumer config.")
    if cfg.expected_cell_ids:
        exp_c = set(cfg.expected_cell_ids)
        if {c.cell_id for c in manifest.cells} != exp_c or (
            manifest.registered_cell_ids is not None and set(manifest.registered_cell_ids) != exp_c
        ):
            raise tm.ManifestRejectionError("Manifest cell_ids do not match pre-registered cells.")
    if cfg.expected_cell_bindings:
        for cell in manifest.cells:
            obs = (
                cell.definition_id,
                cell.definition_source_sha256,
                cell.definition_params_sha256,
                cell.trigger_timeframe,
                cell.kind,
                cell.direction,
            )
            if cfg.expected_cell_bindings.get(cell.cell_id) != obs:
                raise tm.ManifestRejectionError(
                    f"Manifest cell binding mismatch for {cell.cell_id}."
                )
    prereg_enforced = bool(
        tm.is_prereg_enforced(cfg)
        and cfg.expected_prereg_sha256
        and cfg.expected_cell_ids
        and cfg.expected_cell_bindings
        and cfg.expected_fit_start_ns is not None
        and cfg.expected_fit_end_ns is not None
        and cfg.expected_holdout_start_ns is not None
        and cfg.expected_holdout_end_ns is not None
        and cfg.expected_wall_ns is not None
        and (
            cfg.control_entry_delay_bars is not None or cfg.control_entry_delay_seconds is not None
        )
    )
    ineligible = [
        tag
        for cond, tag in (
            (manifest.synthetic, "synthetic_manifest"),
            (not manifest.promotion_eligible, "producer_not_promotion_eligible"),
            (
                manifest.harmful_shift_detected
                or (manifest.shadow is not None and manifest.shadow.harmful_shift_detected),
                "harmful_shift_detected",
            ),
            (manifest.catalog_snapshot_sha256 is None, "missing_catalog_snapshot_sha256"),
            (manifest.registered_cell_ids is None, "missing_registered_cell_ids"),
        )
        if cond
    ]
    cells = [
        em.evaluate_cell_verdict(manifest, cell, cfg, ineligible)
        for cell in sorted(manifest.cells, key=lambda c: c.cell_id)
    ]
    verdict = {
        "schema_version": tm.VERDICT_SCHEMA_VERSION,
        "manifest_sha256": verified_sha256,
        "holdout_manifest_sha256": None,
        "paired_holdout_verified": False,
        "paired_admission_passed": False,
        "fit_keep_verified": False,
        "prereg_sha256": manifest.prereg_sha256,
        "prereg_enforced": prereg_enforced,
        "compounding_run_id": manifest.compounding_run_id,
        "study_id": manifest.study_id,
        "git_commit": manifest.git_commit,
        "n_trials_cumulative": manifest.n_trials_cumulative,
        "window": manifest.window,
        "advisory_only": True,
        "overall_admitted": (not ineligible) and all(c["cell_admitted"] for c in cells),
        "export_eligible": False,
        "ineligibility_reasons": ineligible,
        "export_block_reasons": [
            "requires_paired_holdout_admission",
            "fit_keep_not_verified_in_s3_advisory_mode",
        ],
        "cells": cells,
    }
    return manifest, verdict


def verify_manifest_bytes(
    raw_bytes: bytes,
    *,
    expected_sha256: str,
    config: tm.ConsumerConfig | None = None,
    max_bytes: int = tm.MAX_MANIFEST_BYTES,
) -> dict[str, Any]:
    payload, actual = _verify_bytes_and_parse(
        raw_bytes, expected_sha256=expected_sha256, max_bytes=max_bytes
    )
    return _evaluate_manifest_payload(payload, verified_sha256=actual, config=config)[1]


def verify_manifest_file(
    manifest_path: Path,
    *,
    expected_sha256: str,
    config: tm.ConsumerConfig | None = None,
    max_bytes: int = tm.MAX_MANIFEST_BYTES,
) -> dict[str, Any]:
    iom.require_mac_broker_ports_zero()
    iom.validate_hex64(expected_sha256, "expected SHA-256 pin")
    raw = iom.read_regular_file_bytes(manifest_path, max_bytes=max_bytes)
    return verify_manifest_bytes(
        raw, expected_sha256=expected_sha256, config=config, max_bytes=max_bytes
    )


def verify_paired_manifest_bytes(
    fit_bytes: bytes,
    *,
    fit_sha256: str,
    holdout_bytes: bytes,
    holdout_sha256: str,
    config: tm.ConsumerConfig | None = None,
    max_bytes: int = tm.MAX_MANIFEST_BYTES,
) -> dict[str, Any]:
    cfg = config or tm.ConsumerConfig()
    fit_p, fit_sha = _verify_bytes_and_parse(
        fit_bytes, expected_sha256=fit_sha256, max_bytes=max_bytes
    )
    h_p, h_sha = _verify_bytes_and_parse(
        holdout_bytes, expected_sha256=holdout_sha256, max_bytes=max_bytes
    )
    fm, fit_v = _evaluate_manifest_payload(fit_p, verified_sha256=fit_sha, config=cfg)
    hm, hold_v = _evaluate_manifest_payload(h_p, verified_sha256=h_sha, config=cfg)
    return pm._evaluate_paired_verdict(fm, fit_v, fit_sha, hm, hold_v, h_sha, cfg)


def verify_paired_manifests(
    fit_path: Path,
    *,
    fit_sha256: str,
    holdout_path: Path,
    holdout_sha256: str,
    config: tm.ConsumerConfig | None = None,
    max_bytes: int = tm.MAX_MANIFEST_BYTES,
) -> dict[str, Any]:
    iom.require_mac_broker_ports_zero()
    iom.validate_hex64(fit_sha256, "FIT SHA-256 pin")
    iom.validate_hex64(holdout_sha256, "HOLDOUT SHA-256 pin")
    fit_raw = iom.read_regular_file_bytes(fit_path, max_bytes=max_bytes)
    hold_raw = iom.read_regular_file_bytes(holdout_path, max_bytes=max_bytes)
    return verify_paired_manifest_bytes(
        fit_raw,
        fit_sha256=fit_sha256,
        holdout_bytes=hold_raw,
        holdout_sha256=holdout_sha256,
        config=config,
        max_bytes=max_bytes,
    )


verify_paired_manifest_files = verify_paired_manifests


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify ADR-0011 backtest manifest(s) offline.")
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--expected-sha256", required=True)
    parser.add_argument("--holdout-manifest", type=Path, default=None)
    parser.add_argument("--holdout-sha256", default=None)
    parser.add_argument("--prereg-file", type=Path, default=None)
    parser.add_argument("--config", type=Path, default=None)
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args(argv)
    try:
        iom.require_mac_broker_ports_zero()
        if (args.holdout_manifest is None) != (args.holdout_sha256 is None):
            raise tm.ManifestRejectionError(
                "Both --holdout-manifest and --holdout-sha256 must be provided together."
            )
        over = iom.load_consumer_config(args.config) if args.config is not None else None
        cfg = (
            load_prereg_config(args.prereg_file, override_config=over)[0]
            if args.prereg_file
            else over
        )
        if args.holdout_manifest is not None:
            verdict = verify_paired_manifests(
                args.manifest,
                fit_sha256=args.expected_sha256,
                holdout_path=args.holdout_manifest,
                holdout_sha256=str(args.holdout_sha256),
                config=cfg,
            )
        else:
            verdict = verify_manifest_file(
                args.manifest, expected_sha256=args.expected_sha256, config=cfg
            )
        serialized = json.dumps(verdict, indent=2, sort_keys=True) + "\n"
        if args.output is not None:
            inps = tuple(
                p
                for p in (args.manifest, args.holdout_manifest, args.prereg_file, args.config)
                if p
            )
            iom.write_output_atomic(args.output, serialized, forbidden_inputs=inps)
        else:
            sys.stdout.write(serialized)
    except tm.ManifestRejectionError as exc:
        print(f"[REFUSED] {exc}", file=sys.stderr)
        return 2
    return 0 if verdict["overall_admitted"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
