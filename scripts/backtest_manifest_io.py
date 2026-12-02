"""Fail-closed I/O, MAC_BROKER_PORTS guard, strict JSON, raw-row scan & atomic output writer."""

from __future__ import annotations

import json
import os
import re
import stat
import sys
from pathlib import Path
from typing import Any

from pydantic import ValidationError

try:
    import scripts.backtest_manifest_types as tm
except ModuleNotFoundError:  # pragma: no cover - direct script execution
    import backtest_manifest_types as tm

_REPO_ROOT = Path(__file__).resolve().parents[1]
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_DARWIN_ROOT_NAMES = frozenset(("tmp", "var", "etc"))
_PROTECTED_FILENAMES = frozenset(
    (
        "SOTA_CONVERGENCE_MANIFEST.json",
        "UPSTREAM_SKILLS_LOCK.json",
        "upstream-map.toml",
        "UPSTREAM.md",
        "pyproject.toml",
        "uv.lock",
        "AGENTS.md",
        "CLAUDE.md",
        "GEMINI.md",
    )
)
_PROTECTED_REPO_DIRS = frozenset(("src", "scripts", "docs", "rules", "tests", "artifacts", ".git"))
_FORBIDDEN_ROW_KEYS = frozenset(
    (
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
    )
)
_RAW_ROW_SIGNATURES = (
    frozenset(("o", "h", "l", "c")),
    frozenset(("open", "high", "low", "close")),
    frozenset(("symbol", "t_ns")),
    frozenset(("symbol", "price", "size")),
    frozenset(("symbol", "sec_accepted_ns")),
    frozenset(("symbol", "bar_date")),
)


def require_mac_broker_ports_zero() -> None:
    if os.environ.get("MAC_BROKER_PORTS") != "0":
        raise tm.ManifestRejectionError("MAC_BROKER_PORTS must be explicitly set to '0'.")


def validate_hex64(value: str, label: str = "SHA-256 digest") -> str:
    if not isinstance(value, str) or not _HEX64_RE.fullmatch(value):
        raise tm.ManifestRejectionError(f"Invalid {label}: expected 64 lowercase hex characters.")
    return value


def _is_darwin_root_private_link(ancestor: Path) -> bool:
    if sys.platform != "darwin" or ancestor.parent != Path("/"):
        return False
    if ancestor.name not in _DARWIN_ROOT_NAMES:
        return False
    try:
        return os.readlink(ancestor) == f"private/{ancestor.name}"
    except OSError:
        return False


def check_no_symlink_ancestors(path: Path) -> None:
    abs_path = Path(os.path.abspath(str(path)))
    if abs_path.is_symlink():
        raise tm.ManifestRejectionError(f"Refusing symlink path: {path}")
    for ancestor in abs_path.parents:
        if ancestor.is_symlink() and not _is_darwin_root_private_link(ancestor):
            raise tm.ManifestRejectionError(f"Refusing symlink ancestor {ancestor} in path: {path}")


def read_regular_file_bytes(path: Path, *, max_bytes: int = tm.MAX_MANIFEST_BYTES) -> bytes:
    check_no_symlink_ancestors(path)
    try:
        lst = os.lstat(path)
    except OSError as exc:
        raise tm.ManifestRejectionError(f"Cannot access file {path}: {exc}") from exc
    if stat.S_ISLNK(lst.st_mode):
        raise tm.ManifestRejectionError(f"Refusing symlink path: {path}")
    if not stat.S_ISREG(lst.st_mode):
        raise tm.ManifestRejectionError(f"Path must be a regular file: {path}")
    if lst.st_size > max_bytes:
        raise tm.ManifestRejectionError(f"File size {lst.st_size} exceeds max size {max_bytes}.")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        raise tm.ManifestRejectionError(f"Refused opening {path}: {exc}") from exc
    with os.fdopen(fd, "rb") as fh:
        if not stat.S_ISREG(os.fstat(fh.fileno()).st_mode):
            raise tm.ManifestRejectionError(f"Opened descriptor is not a regular file: {path}")
        raw = fh.read(max_bytes + 1)
    if len(raw) > max_bytes:
        raise tm.ManifestRejectionError(f"File exceeded max size {max_bytes} bytes during read.")
    return raw


def parse_strict_json_object(raw: bytes) -> dict[str, Any]:
    def _reject_const(token: str) -> Any:
        raise tm.ManifestRejectionError(f"Non-finite JSON constant refused: {token}")

    def _no_dups(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for k, v in pairs:
            if k in out:
                raise tm.ManifestRejectionError(f"Duplicate JSON key refused: {k!r}")
            out[k] = v
        return out

    try:
        parsed = json.loads(
            raw.decode("utf-8"), parse_constant=_reject_const, object_pairs_hook=_no_dups
        )
    except tm.ManifestRejectionError:
        raise
    except (UnicodeDecodeError, ValueError) as exc:
        raise tm.ManifestRejectionError(f"Malformed JSON payload: {exc}") from exc
    if not isinstance(parsed, dict):
        raise tm.ManifestRejectionError("Manifest JSON root must be a JSON object.")
    return parsed


def reject_raw_market_rows(obj: Any, depth: int = 0) -> None:
    if depth > 32:
        raise tm.ManifestRejectionError("JSON nesting depth exceeds limit (32).")
    if isinstance(obj, dict):
        for k, v in obj.items():
            if isinstance(k, str) and k.lower() in _FORBIDDEN_ROW_KEYS:
                raise tm.ManifestRejectionError(
                    f"Embedded raw market/filing row key refused: {k!r}"
                )
            reject_raw_market_rows(v, depth + 1)
    elif isinstance(obj, list):
        for item in obj:
            if isinstance(item, dict):
                lkeys = {str(k).lower() for k in item}
                if any(sig <= lkeys for sig in _RAW_ROW_SIGNATURES):
                    raise tm.ManifestRejectionError("Embedded raw market/filing row array refused.")
            reject_raw_market_rows(item, depth + 1)


def _check_not_protected_output(out_path: Path, forbidden_inputs: tuple[Path, ...]) -> None:
    target = Path(os.path.abspath(str(out_path)))
    resolved_target = target.parent.resolve() / target.name
    for inp in forbidden_inputs:
        if resolved_target == inp.resolve():
            raise tm.ManifestRejectionError(f"Refusing to overwrite input path: {out_path}")
    parts = resolved_target.parts
    if ".git" in parts or resolved_target.name in _PROTECTED_FILENAMES:
        raise tm.ManifestRejectionError(f"Refusing protected output path: {out_path}")
    for i in range(len(parts) - 1):
        if parts[i] == "artifacts" and parts[i + 1] in ("memory", "receipts"):
            raise tm.ManifestRejectionError(f"Refusing protected ledger path: {out_path}")
    try:
        rel = resolved_target.relative_to(_REPO_ROOT)
    except ValueError:
        return
    if rel.parts and rel.parts[0] in _PROTECTED_REPO_DIRS:
        raise tm.ManifestRejectionError(f"Refusing protected repository path: {out_path}")


def write_output_atomic(
    out_path: Path, content: str, *, forbidden_inputs: tuple[Path, ...] = ()
) -> None:
    check_no_symlink_ancestors(out_path)
    _check_not_protected_output(out_path, forbidden_inputs)
    try:
        out_path.parent.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise tm.ManifestRejectionError(f"Refused creating output dir {out_path}: {exc}") from exc
    check_no_symlink_ancestors(out_path)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(out_path, flags, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(content)
    except OSError as exc:
        raise tm.ManifestRejectionError(f"Refused writing output {out_path}: {exc}") from exc


def load_consumer_config(path: Path) -> tm.ConsumerConfig:
    require_mac_broker_ports_zero()
    data = parse_strict_json_object(read_regular_file_bytes(path))
    if isinstance(data.get("expected_cell_ids"), list):
        data["expected_cell_ids"] = tuple(data["expected_cell_ids"])
    if isinstance(data.get("prereg_unused_inputs"), dict):
        data["prereg_unused_inputs"] = {
            k: tuple(v) if isinstance(v, list) else v
            for k, v in data["prereg_unused_inputs"].items()
        }
    try:
        return tm.ConsumerConfig.model_validate(data)
    except ValidationError as exc:
        raise tm.ManifestRejectionError(f"Consumer config validation failed: {exc}") from exc


load_verifier_config = load_consumer_config
