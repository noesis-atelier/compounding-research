"""Smoke tests for shared sota_lab_runner and ADR-0009 reusable security workflow."""

from __future__ import annotations

import pathlib

from sota_lab_runner import main, run_campaign, run_private_lab_campaign


def test_shared_lab_runner_exports_and_ci_pin() -> None:
    assert callable(main)
    assert callable(run_campaign)
    assert callable(run_private_lab_campaign)
    wf = (
        pathlib.Path(__file__).resolve().parents[1] / ".github" / "workflows" / "tier0-security.yml"
    )
    text = wf.read_text(encoding="utf-8")
    assert "noesis-atelier/.github/.github/workflows/_tier0-security-gate.yml@" in text
    assert "permissions: {}" in text
