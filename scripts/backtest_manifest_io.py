"""Fail-closed I/O, MAC_BROKER_PORTS guard, strict JSON, raw-row scan & dir_fd atomic writer."""

from __future__ import annotations

import json
import os
import re
import stat
import sys
from contextlib import suppress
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
_PROTECTED_FILENAMES_LOWER = frozenset(
    (
        "sota_convergence_manifest.json",
        "upstream_skills_lock.json",
        "upstream-map.toml",
        "upstream.md",
        "pyproject.toml",
        "uv.lock",
        "agents.md",
        "claude.md",
        "gemini.md",
    )
)
_PROTECTED_REPO_DIRS = frozenset(
    ("src", "scripts", "docs", "rules", "tests", "artifacts", "templates", "docker", ".git")
)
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
    if type(raw) is not bytes:
        raise tm.ManifestRejectionError("Manifest payload input must be exact bytes.")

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


def _check_not_protected_output(
    out_path: Path, forbidden_inputs: tuple[Path, ...], parent_fd: int | None = None
) -> None:
    target = Path(os.path.abspath(str(out_path)))
    resolved = target.parent.resolve() / target.name
    par_st = os.fstat(parent_fd) if parent_fd is not None else None
    for inp in forbidden_inputs:
        if resolved == inp.resolve():
            raise tm.ManifestRejectionError(f"Refusing to overwrite input path: {out_path}")
        if par_st is not None and inp.name == target.name:
            with suppress(OSError):
                ist = os.stat(inp.parent)
                if (ist.st_dev, ist.st_ino) == (par_st.st_dev, par_st.st_ino):
                    raise tm.ManifestRejectionError(f"Refusing input directory target: {out_path}")
    parts = tuple(p.lower() for p in resolved.parts)
    if ".git" in parts or resolved.name.lower() in _PROTECTED_FILENAMES_LOWER:
        raise tm.ManifestRejectionError(f"Refusing protected output path: {out_path}")
    for i in range(len(parts) - 1):
        if parts[i] == "artifacts" and parts[i + 1] in ("memory", "receipts"):
            raise tm.ManifestRejectionError(f"Refusing protected ledger path: {out_path}")
    if par_st is not None:
        for d in _PROTECTED_REPO_DIRS:
            with suppress(OSError):
                dst = os.stat(_REPO_ROOT / d)
                if (dst.st_dev, dst.st_ino) == (par_st.st_dev, par_st.st_ino):
                    raise tm.ManifestRejectionError(f"Refusing protected dir inode: {out_path}")
    try:
        rel = resolved.relative_to(_REPO_ROOT)
    except ValueError:
        return
    if rel.parts and rel.parts[0].lower() in _PROTECTED_REPO_DIRS:
        raise tm.ManifestRejectionError(f"Refusing protected repository path: {out_path}")


def _open_dir_component(cur_fd: int, part: str, *, create: bool) -> int:
    dflags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_NOFOLLOW", 0)
    try:
        return os.open(part, dflags, dir_fd=cur_fd)
    except FileNotFoundError:
        if not create:
            raise
        with suppress(FileExistsError):
            os.mkdir(part, 0o700, dir_fd=cur_fd)
        return os.open(part, dflags, dir_fd=cur_fd)


def write_output_atomic(
    out_path: Path, content: str, *, forbidden_inputs: tuple[Path, ...] = ()
) -> None:
    check_no_symlink_ancestors(out_path)
    _check_not_protected_output(out_path, forbidden_inputs)
    abs_path = Path(os.path.abspath(str(out_path)))
    parts = abs_path.parts
    if len(parts) < 2 or parts[-1] in ("", ".", ".."):
        raise tm.ManifestRejectionError(f"Invalid output path: {out_path}")
    leaf = parts[-1]
    cur_fd = os.open(parts[0], os.O_RDONLY | os.O_DIRECTORY)
    cur_path = Path(parts[0])
    try:
        for idx, part in enumerate(parts[1:-1]):
            next_path = cur_path / part
            try:
                if idx == 0 and _is_darwin_root_private_link(next_path):
                    priv_fd = _open_dir_component(cur_fd, "private", create=False)
                    os.close(cur_fd)
                    cur_fd = priv_fd
                    nxt_fd = _open_dir_component(cur_fd, part, create=False)
                    cur_path = Path("/private") / part
                else:
                    nxt_fd = _open_dir_component(cur_fd, part, create=True)
                    cur_path = next_path
            except OSError as exc:
                raise tm.ManifestRejectionError(
                    f"Refused output ancestor {next_path}: {exc}"
                ) from exc
            os.close(cur_fd)
            cur_fd = nxt_fd
        _check_not_protected_output(cur_path / leaf, forbidden_inputs, parent_fd=cur_fd)
        fflags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        try:
            leaf_fd = os.open(leaf, fflags, 0o600, dir_fd=cur_fd)
        except OSError as exc:
            raise tm.ManifestRejectionError(f"Refused writing output {out_path}: {exc}") from exc
        try:
            with os.fdopen(leaf_fd, "w", encoding="utf-8") as fh:
                fh.write(content)
                fh.flush()
        except OSError as exc:
            with suppress(OSError):
                os.unlink(leaf, dir_fd=cur_fd)
            raise tm.ManifestRejectionError(f"Failed writing output {out_path}: {exc}") from exc
    finally:
        os.close(cur_fd)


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
