"""Fail-closed I/O, MAC_BROKER_PORTS guard, strict JSON, raw-row scan & dir_fd atomic writer."""

from __future__ import annotations

import errno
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
_REPO_ROOT_CF = tuple(p.casefold() for p in _REPO_ROOT.parts)
_HEX64_RE, _DARWIN_ROOT_NAMES = re.compile(r"^[0-9a-f]{64}$"), frozenset(("tmp", "var", "etc"))
_PF1 = ("sota_convergence_manifest.json", "upstream_skills_lock.json", "upstream-map.toml")
_PF2 = ("upstream.md", "pyproject.toml", "uv.lock", "agents.md", "claude.md", "gemini.md")
_PROTECTED_FILENAMES_CF = frozenset((*_PF1, *_PF2, "trading_prereg.v1.json"))
_PDIRS = ("src", "scripts", "docs", "rules", "tests", "artifacts", "templates", "docker", ".git")
_PROTECTED_REPO_DIRS = frozenset((*_PDIRS, "configs"))


def require_mac_broker_ports_zero() -> None:
    if os.environ.get("MAC_BROKER_PORTS") != "0":
        raise tm.ManifestRejectionError("MAC_BROKER_PORTS must be explicitly set to '0'.")


def validate_hex64(value: str, label: str = "SHA-256 digest") -> str:
    if not isinstance(value, str) or not _HEX64_RE.fullmatch(value):
        raise tm.ManifestRejectionError(f"Invalid {label}: expected 64 lowercase hex characters.")
    return value


def is_darwin_root_private_link(ancestor: Path) -> bool:
    if (
        sys.platform != "darwin"
        or ancestor.parent != Path("/")
        or ancestor.name not in _DARWIN_ROOT_NAMES
    ):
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
        if ancestor.is_symlink() and not is_darwin_root_private_link(ancestor):
            raise tm.ManifestRejectionError(f"Refusing symlink ancestor {ancestor} in path: {path}")


def _raise_open_err(path: Path, exc: OSError) -> None:
    msg = "Refusing symlink path" if exc.errno == errno.ELOOP else "Refused opening"
    raise tm.ManifestRejectionError(f"{msg} {path}: {exc}") from exc


def read_regular_file_bytes(path: Path, *, max_bytes: int = tm.MAX_MANIFEST_BYTES) -> bytes:
    if "\x00" in str(path) or ".." in path.parts:
        raise tm.ManifestRejectionError(f"Refusing unsafe path traversal or NUL byte: {path}")
    abs_path = path.absolute()
    parts = abs_path.parts
    bad_p = len(parts) < 2 or not abs_path.name or "\x00" in str(abs_path) or ".." in parts
    if bad_p or any(p.casefold().startswith(".env") for p in parts):
        raise tm.ManifestRejectionError(f"Refusing unsafe or .env* path: {path}")
    check_no_symlink_ancestors(path)
    fflags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    cur_fd = os.open(parts[0], os.O_RDONLY | os.O_DIRECTORY)
    try:
        for idx, part in enumerate(parts[1:-1]):
            try:
                if idx == 0 and is_darwin_root_private_link(Path(parts[0]) / part):
                    pfd = _open_dir_component(cur_fd, "private", create=False)
                    os.close(cur_fd)
                    cur_fd = pfd
                nxt = _open_dir_component(cur_fd, part, create=False)
            except OSError as exc:
                _raise_open_err(path, exc)
            os.close(cur_fd)
            cur_fd = nxt
        try:
            fd = os.open(parts[-1], fflags, dir_fd=cur_fd)
        except OSError as exc:
            _raise_open_err(path, exc)
    finally:
        os.close(cur_fd)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_size > max_bytes:
            raise tm.ManifestRejectionError(f"Must be regular file (size <= {max_bytes}): {path}")
    except BaseException:
        os.close(fd)
        raise
    with os.fdopen(fd, "rb") as fh:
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


_FRK_1 = ("bars", "rows", "ohlcv", "ticks", "trades", "candles", "quotes", "filings")
_FRK_2 = ("market_rows", "trade_rows", "bar_rows", "order_book", "l1_quotes", "l2_book")
FORBIDDEN_ROW_KEYS = frozenset((*_FRK_1, *_FRK_2, "sec_filings", "return_series", "returns"))
_R1 = (("o", "h", "l", "c"), ("open", "high", "low", "close"), ("symbol", "t_ns"))
_R2 = (("symbol", "price", "size"), ("symbol", "sec_accepted_ns"), ("symbol", "bar_date"))
RAW_ROW_SIGNATURES = tuple(frozenset(s) for s in (*_R1, *_R2))


def reject_raw_market_rows(obj: Any, depth: int = 0) -> None:
    if depth > 32:
        raise tm.ManifestRejectionError("JSON nesting depth exceeds limit (32).")
    if isinstance(obj, dict):
        for k, v in obj.items():
            if isinstance(k, str) and k.lower() in FORBIDDEN_ROW_KEYS:
                raise tm.ManifestRejectionError(
                    f"Embedded raw market/filing row key refused: {k!r}"
                )
            reject_raw_market_rows(v, depth + 1)
    elif isinstance(obj, list):
        for item in obj:
            if isinstance(item, dict):
                lkeys = {str(k).lower() for k in item}
                if any(sig <= lkeys for sig in RAW_ROW_SIGNATURES):
                    raise tm.ManifestRejectionError("Embedded raw market/filing row array refused.")
            reject_raw_market_rows(item, depth + 1)


def _protected_dir_inodes() -> set[tuple[int, int]]:
    inodes: set[tuple[int, int]] = set()
    extras = (_REPO_ROOT / "artifacts/memory", _REPO_ROOT / "artifacts/receipts")
    for p in [*(_REPO_ROOT / d for d in _PROTECTED_REPO_DIRS), *extras]:
        try:
            st = os.stat(p)
        except FileNotFoundError:
            continue
        except OSError as exc:
            raise tm.ManifestRejectionError(f"Cannot stat protected directory {p}: {exc}") from exc
        inodes.add((st.st_dev, st.st_ino))
    return inodes


def _check_path_parts_safe(path: Path, out_path: Path, *, check_leaf_name: bool) -> None:
    parts = tuple(p.casefold() for p in path.parts)
    if ".git" in parts:
        raise tm.ManifestRejectionError(f"Refusing protected .git output path: {out_path}")
    if check_leaf_name and parts and parts[-1] in _PROTECTED_FILENAMES_CF:
        raise tm.ManifestRejectionError(f"Refusing protected output filename: {out_path}")
    for i in range(len(parts) - 1):
        if parts[i] == "artifacts" and parts[i + 1] in ("memory", "receipts"):
            raise tm.ManifestRejectionError(f"Refusing protected ledger path: {out_path}")
    n = len(_REPO_ROOT_CF)
    if len(parts) > n and parts[:n] == _REPO_ROOT_CF and parts[n] in _PROTECTED_REPO_DIRS:
        raise tm.ManifestRejectionError(f"Refusing protected repository path: {out_path}")


def _check_fd_safe(dir_fd: int, cur: Path, prot: set[tuple[int, int]], out: Path) -> None:
    st = os.fstat(dir_fd)
    if (st.st_dev, st.st_ino) in prot:
        raise tm.ManifestRejectionError(f"Refusing protected directory inode: {out}")
    _check_path_parts_safe(cur, out, check_leaf_name=False)


def _check_not_input_path(target: Path, forbidden: tuple[Path, ...], pfd: int | None) -> None:
    res_cf = tuple(p.casefold() for p in (target.parent.resolve() / target.name).parts)
    par_st = os.fstat(pfd) if pfd is not None else None
    for inp in forbidden:
        if res_cf == tuple(p.casefold() for p in inp.resolve().parts):
            raise tm.ManifestRejectionError(f"Refusing to overwrite input path: {target}")
        if par_st is not None and inp.name.casefold() == target.name.casefold():
            try:
                ist = os.stat(inp.parent)
            except FileNotFoundError:
                continue
            except OSError as exc:
                raise tm.ManifestRejectionError(f"Cannot stat {inp.parent}: {exc}") from exc
            if (ist.st_dev, ist.st_ino) == (par_st.st_dev, par_st.st_ino):
                raise tm.ManifestRejectionError(f"Refusing input directory target: {target}")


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
    abs_path = Path(os.path.abspath(str(out_path)))
    parts = abs_path.parts
    if len(parts) < 2 or parts[-1] in ("", ".", ".."):
        raise tm.ManifestRejectionError(f"Invalid output path: {out_path}")
    resolved = abs_path.parent.resolve() / abs_path.name
    _check_path_parts_safe(resolved, out_path, check_leaf_name=True)
    _check_not_input_path(abs_path, forbidden_inputs, None)
    prot_inodes, leaf = _protected_dir_inodes(), parts[-1]
    cur_fd, cur_path = os.open(parts[0], os.O_RDONLY | os.O_DIRECTORY), Path(parts[0])
    try:
        for idx, part in enumerate(parts[1:-1]):
            _check_fd_safe(cur_fd, cur_path, prot_inodes, out_path)
            next_path = cur_path / part
            _check_path_parts_safe(next_path, out_path, check_leaf_name=False)
            try:
                if idx == 0 and is_darwin_root_private_link(next_path):
                    pfd = _open_dir_component(cur_fd, "private", create=False)
                    os.close(cur_fd)
                    cur_fd, cur_path = pfd, Path("/private") / part
                    nxt_fd = _open_dir_component(cur_fd, part, create=False)
                else:
                    nxt_fd, cur_path = _open_dir_component(cur_fd, part, create=True), next_path
            except OSError as exc:
                raise tm.ManifestRejectionError(
                    f"Refused output ancestor {next_path}: {exc}"
                ) from exc
            os.close(cur_fd)
            cur_fd = nxt_fd
            _check_fd_safe(cur_fd, cur_path, prot_inodes, out_path)
        _check_path_parts_safe(cur_path / leaf, out_path, check_leaf_name=True)
        _check_not_input_path(cur_path / leaf, forbidden_inputs, cur_fd)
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
    if isinstance(raw_u := data.get("prereg_unused_inputs"), dict):
        data["prereg_unused_inputs"] = {
            k: tuple(v) if isinstance(v, list) else v for k, v in raw_u.items()
        }
    try:
        return tm.ConsumerConfig.model_validate(data)
    except ValidationError as exc:
        raise tm.ManifestRejectionError(f"Consumer config validation failed: {exc}") from exc


load_verifier_config = load_consumer_config
