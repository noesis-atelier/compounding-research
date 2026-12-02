"""Offline SHA-256-pinned ADR-0011 backtest manifest verifier and CLI."""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import re
import stat
import sys
from pathlib import Path
from typing import Any

from pydantic import ValidationError

try:
    import scripts.backtest_manifest_eval as em
    import scripts.backtest_manifest_gates as gm
    import scripts.backtest_manifest_schema as sm
except ModuleNotFoundError:  # pragma: no cover - direct script execution
    import backtest_manifest_eval as em
    import backtest_manifest_gates as gm
    import backtest_manifest_schema as sm

ConsumerConfig = gm.ConsumerConfig
ManifestRejectionError = sm.ManifestRejectionError
PREWALL_WALL_NS = sm.PREWALL_WALL_NS
VERDICT_SCHEMA_VERSION = sm.VERDICT_SCHEMA_VERSION

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_FORBIDDEN_ROW_KEYS = frozenset(
    [
        "bars",
        "rows",
        "ohlcv",
        "ticks",
        "trades",
        "candles",
        "quotes",
        "filings",
        "market_rows",
        "trade_rows",
        "bar_rows",
        "order_book",
        "l1_quotes",
        "l2_book",
        "sec_filings",
        "return_series",
        "returns",
    ]
)
_RAW_ROW_SIGNATURES = (
    frozenset(("o", "h", "l", "c")),
    frozenset(("open", "high", "low", "close")),
    frozenset(("symbol", "t_ns")),
    frozenset(("symbol", "price", "size")),
    frozenset(("symbol", "sec_accepted_ns")),
    frozenset(("symbol", "bar_date")),
)


def _require_mac_broker_ports_zero() -> None:
    if os.environ.get("MAC_BROKER_PORTS") != "0":
        raise sm.ManifestRejectionError("MAC_BROKER_PORTS must be explicitly set to '0'.")


def _validate_hex64(value: str, label: str = "SHA-256 digest") -> str:
    if not isinstance(value, str) or not _HEX64_RE.fullmatch(value):
        raise sm.ManifestRejectionError(f"Invalid {label}: expected 64 lowercase hex characters.")
    return value


def _read_regular_file_bytes(path: Path, *, max_bytes: int = sm.MAX_MANIFEST_BYTES) -> bytes:
    if path.is_symlink():
        raise sm.ManifestRejectionError(f"Refusing symlink path: {path}")
    try:
        lst = os.lstat(path)
    except OSError as exc:
        raise sm.ManifestRejectionError(f"Cannot access file {path}: {exc}") from exc
    if stat.S_ISLNK(lst.st_mode):
        raise sm.ManifestRejectionError(f"Refusing symlink path: {path}")
    if not stat.S_ISREG(lst.st_mode):
        raise sm.ManifestRejectionError(f"Path must be a regular file: {path}")
    if lst.st_size > max_bytes:
        raise sm.ManifestRejectionError(f"File size {lst.st_size} exceeds max size {max_bytes}.")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        raise sm.ManifestRejectionError(f"Refused opening {path}: {exc}") from exc
    with os.fdopen(fd, "rb") as fh:
        if not stat.S_ISREG(os.fstat(fh.fileno()).st_mode):
            raise sm.ManifestRejectionError(f"Opened descriptor is not a regular file: {path}")
        raw = fh.read(max_bytes + 1)
    if len(raw) > max_bytes:
        raise sm.ManifestRejectionError(f"File exceeded max size {max_bytes} bytes during read.")
    return raw


def _parse_strict_json_object(raw: bytes) -> dict[str, Any]:
    def _reject_const(token: str) -> Any:
        raise sm.ManifestRejectionError(f"Non-finite JSON constant refused: {token}")

    def _no_dups(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for k, v in pairs:
            if k in out:
                raise sm.ManifestRejectionError(f"Duplicate JSON key refused: {k!r}")
            out[k] = v
        return out

    try:
        parsed = json.loads(
            raw.decode("utf-8"), parse_constant=_reject_const, object_pairs_hook=_no_dups
        )
    except sm.ManifestRejectionError:
        raise
    except (UnicodeDecodeError, ValueError) as exc:
        raise sm.ManifestRejectionError(f"Malformed JSON payload: {exc}") from exc
    if not isinstance(parsed, dict):
        raise sm.ManifestRejectionError("Manifest JSON root must be a JSON object.")
    return parsed


def _reject_raw_market_rows(obj: Any, depth: int = 0) -> None:
    if depth > 32:
        raise sm.ManifestRejectionError("JSON nesting depth exceeds limit (32).")
    if isinstance(obj, dict):
        for k, v in obj.items():
            if isinstance(k, str) and k.lower() in _FORBIDDEN_ROW_KEYS:
                raise sm.ManifestRejectionError(
                    f"Embedded raw market/filing row key refused: {k!r}"
                )
            _reject_raw_market_rows(v, depth + 1)
    elif isinstance(obj, list):
        for item in obj:
            if isinstance(item, dict):
                lkeys = {str(k).lower() for k in item}
                if any(sig <= lkeys for sig in _RAW_ROW_SIGNATURES):
                    raise sm.ManifestRejectionError("Embedded raw market/filing row array refused.")
            _reject_raw_market_rows(item, depth + 1)


def load_consumer_config(path: Path) -> gm.ConsumerConfig:
    data = _parse_strict_json_object(_read_regular_file_bytes(path))
    if isinstance(data.get("expected_cell_ids"), list):
        data["expected_cell_ids"] = tuple(data["expected_cell_ids"])
    if isinstance(data.get("prereg_unused_inputs"), dict):
        data["prereg_unused_inputs"] = {
            k: tuple(v) if isinstance(v, list) else v
            for k, v in data["prereg_unused_inputs"].items()
        }
    try:
        return gm.ConsumerConfig.model_validate(data)
    except ValidationError as exc:
        raise sm.ManifestRejectionError(f"Consumer config validation failed: {exc}") from exc


def verify_manifest_payload(
    payload: dict[str, Any],
    *,
    manifest_sha256: str,
    config: gm.ConsumerConfig | None = None,
) -> dict[str, Any]:
    _require_mac_broker_ports_zero()
    digest = _validate_hex64(manifest_sha256, "manifest SHA-256")
    if not isinstance(payload, dict):
        raise sm.ManifestRejectionError("Manifest payload must be a JSON object.")
    _reject_raw_market_rows(payload)
    try:
        manifest = sm.BacktestManifest.model_validate(payload)
    except ValidationError as exc:
        raise sm.ManifestRejectionError(f"Manifest schema validation failed: {exc}") from exc

    cfg = config or gm.ConsumerConfig()
    if cfg.expected_prereg_sha256 and manifest.prereg_sha256 != cfg.expected_prereg_sha256:
        raise sm.ManifestRejectionError("Manifest prereg_sha256 does not match consumer config.")
    if cfg.expected_study_id and manifest.study_id != cfg.expected_study_id:
        raise sm.ManifestRejectionError("Manifest study_id does not match consumer config.")
    if cfg.expected_git_commit and manifest.git_commit != cfg.expected_git_commit:
        raise sm.ManifestRejectionError("Manifest git_commit does not match consumer config.")
    if cfg.expected_cell_ids and {c.cell_id for c in manifest.cells} != set(cfg.expected_cell_ids):
        raise sm.ManifestRejectionError("Manifest cell_ids do not match pre-registered cells.")

    ineligible: list[str] = []
    if manifest.synthetic:
        ineligible.append("synthetic_manifest")
    if not manifest.promotion_eligible:
        ineligible.append("producer_not_promotion_eligible")
    if manifest.harmful_shift_detected or (
        manifest.shadow is not None and manifest.shadow.harmful_shift_detected
    ):
        ineligible.append("harmful_shift_detected")

    cells = [
        em.evaluate_cell_verdict(manifest, cell, cfg, ineligible)
        for cell in sorted(manifest.cells, key=lambda c: c.cell_id)
    ]
    overall_admitted = (not ineligible) and all(c["cell_admitted"] for c in cells)
    export_eligible = overall_admitted and all(c["export_eligible"] for c in cells)
    return {
        "schema_version": sm.VERDICT_SCHEMA_VERSION,
        "manifest_sha256": digest,
        "prereg_sha256": manifest.prereg_sha256,
        "compounding_run_id": manifest.compounding_run_id,
        "study_id": manifest.study_id,
        "git_commit": manifest.git_commit,
        "n_trials_cumulative": manifest.n_trials_cumulative,
        "window": manifest.window,
        "advisory_only": True,
        "overall_admitted": overall_admitted,
        "export_eligible": export_eligible,
        "ineligibility_reasons": ineligible,
        "cells": cells,
    }


def verify_manifest_file(
    manifest_path: Path,
    *,
    expected_sha256: str,
    config: gm.ConsumerConfig | None = None,
    max_bytes: int = sm.MAX_MANIFEST_BYTES,
) -> dict[str, Any]:
    _require_mac_broker_ports_zero()
    pin = _validate_hex64(expected_sha256, "expected SHA-256 pin")
    raw = _read_regular_file_bytes(manifest_path, max_bytes=max_bytes)
    actual = hashlib.sha256(raw).hexdigest()
    if not hmac.compare_digest(actual, pin):
        raise sm.ManifestRejectionError(f"SHA-256 digest mismatch: expected {pin}, got {actual}.")
    return verify_manifest_payload(
        _parse_strict_json_object(raw), manifest_sha256=actual, config=config
    )


def _write_output(out_path: Path, content: str) -> None:
    if out_path.is_symlink():
        raise sm.ManifestRejectionError(f"Refusing symlink output path: {out_path}")
    if out_path.exists() and not stat.S_ISREG(os.lstat(out_path).st_mode):
        raise sm.ManifestRejectionError(f"Output path must be a regular file: {out_path}")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(content, encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify an ADR-0011 backtest manifest offline.")
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--expected-sha256", required=True)
    parser.add_argument("--config", type=Path, default=None)
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args(argv)
    try:
        _require_mac_broker_ports_zero()
        cfg = load_consumer_config(args.config) if args.config is not None else None
        verdict = verify_manifest_file(
            args.manifest, expected_sha256=args.expected_sha256, config=cfg
        )
        serialized = json.dumps(verdict, indent=2, sort_keys=True) + "\n"
        if args.output is not None:
            _write_output(args.output, serialized)
        else:
            sys.stdout.write(serialized)
    except sm.ManifestRejectionError as exc:
        print(f"[REFUSED] {exc}", file=sys.stderr)
        return 2
    return 0 if verdict["overall_admitted"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
