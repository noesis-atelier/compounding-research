"""Shared pytest fixtures for read-only sandbox and cross-workspace safety."""

from __future__ import annotations

import os
import subprocess
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def telemetry_env(tmp_path: Path) -> Callable[..., list[str]]:
    """Capture exports at a command boundary without launching scanners or portals."""
    result = tmp_path / "telemetry-settings"
    for command in ("uv", "lsof"):
        probe = tmp_path / command
        probe.write_text(
            "#!/bin/sh\n"
            'printf "%s\\n" "$MLFLOW_DISABLE_TELEMETRY" "$DAGSTER_DISABLE_TELEMETRY" '
            '"$TRIVY_DISABLE_TELEMETRY" "$TRIVY_SKIP_VERSION_CHECK" > "$PROBE_RESULT"\nexit 2\n'
        )
        probe.chmod(0o755)
    env = os.environ | {
        "HOME": str(tmp_path),
        "PATH": f"{tmp_path}:{os.environ['PATH']}",
        "PROBE_RESULT": str(result),
        "MLFLOW_DISABLE_TELEMETRY": "false",
        "TRIVY_DISABLE_TELEMETRY": "false",
        "TRIVY_SKIP_VERSION_CHECK": "false",
    }
    env.pop("DAGSTER_DISABLE_TELEMETRY", None)

    def capture(root: Path, *args: str) -> list[str]:
        result.unlink(missing_ok=True)
        subprocess.run(args, cwd=root, env=env, check=False, capture_output=True, timeout=15)
        return result.read_text().splitlines()

    return capture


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
