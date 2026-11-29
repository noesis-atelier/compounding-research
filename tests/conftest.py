"""Shared pytest fixtures for read-only sandbox and cross-workspace safety."""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]


def _default_tier0_blocked_by_sandbox() -> bool:
    """Return True when default sibling noesis exists but is unreadable under RO sandbox."""
    if os.environ.get("NOESIS_ROOT", "").strip():
        return False
    sibling = REPO_ROOT.parent / "noesis"
    try:
        if not sibling.is_dir():
            return False
        probe = sibling / "src" / "tier0_sota" / "discovery.py"
        if probe.is_file():
            with probe.open("r", encoding="utf-8") as fh:
                fh.read(1)
    except OSError:
        return True
    return False


@pytest.fixture(autouse=True, scope="session")
def _guard_sandbox_blocked_noesis(
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[None]:
    """Fail-closed guard so Dagster tests do not crash when macOS RO sandbox blocks noesis."""
    if not _default_tier0_blocked_by_sandbox():
        yield
        return
    absent_path = tmp_path_factory.mktemp("sandbox-blocked-tier0") / "absent"
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("NOESIS_ROOT", str(absent_path))
        yield
