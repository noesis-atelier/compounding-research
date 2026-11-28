"""Tests for privacy-isolated general-research workspace generator and templates."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import shutil
import subprocess
import tomllib
from pathlib import Path

import pytest
import yaml
from scripts.isolate_workspace import compute_ports, provision_workspace

from sota_convergence.lanes import load_and_validate_orca

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_compute_ports_rejects_zero_and_collisions() -> None:
    for bad_offset in (0, -5, 549, 786, 788, 56001):
        with pytest.raises(ValueError):
            compute_ports(bad_offset)
    ports = compute_ports(400)
    assert ports["zensical"] == 8410
    assert ports["mlflow"] == 5450
    assert ports["dagster"] == 3400
    assert ports["optuna"] == 8480
    assert ports["inspect"] == 7975
    assert ports["marimo"] == 3118
    assert ports["xerj"] == 9600


def test_provision_workspace_validates_slug_and_nonempty_dest(tmp_path: Path) -> None:
    dest = tmp_path / "existing"
    dest.mkdir()
    (dest / "keep.txt").write_text("occupied", encoding="utf-8")
    with pytest.raises(FileExistsError):
        provision_workspace(
            slug="valid-lab",
            offset=450,
            title="Valid Lab",
            focus="Testing",
            initial_topic="baseline-probe",
            cluster="test-cluster",
            dest=dest,
            sync_env=False,
            init_git=False,
        )
    for bad_slug in ("ab", "Bad_Slug", "123lab"):
        with pytest.raises(ValueError):
            provision_workspace(
                slug=bad_slug,
                offset=450,
                title="Bad",
                focus="Testing",
                initial_topic="baseline-probe",
                cluster="test-cluster",
                dest=tmp_path / "unused",
                sync_env=False,
                init_git=False,
            )


def test_provision_isolated_workspace_end_to_end_without_network(tmp_path: Path) -> None:
    priv_root = tmp_path / "private-research"
    dest = priv_root / "test-isolated-lab"
    try:
        info = provision_workspace(
            slug="test-isolated-lab",
            offset=450,
            title="Test Isolated Lab",
            focus="Autonomous general research isolation test.",
            initial_topic="isolated-baseline",
            cluster="isolated-cluster",
            dest=dest,
            sync_env=False,
            init_git=True,
            register_orca=False,
        )
        assert info["port_offset"] == 450
        assert (priv_root.stat().st_mode & 0o777) == 0o700
        assert (dest.stat().st_mode & 0o777) == 0o700
        assert ((dest / "artifacts").stat().st_mode & 0o777) == 0o700

        git_bin = shutil.which("git")
        assert git_bin is not None
        remotes = subprocess.run(
            [git_bin, "-C", str(dest), "remote"], capture_output=True, text=True, check=True
        )
        assert remotes.stdout.strip() == ""
        status = subprocess.run(
            [git_bin, "-C", str(dest), "status", "--short"],
            capture_output=True,
            text=True,
            check=True,
        )
        assert status.stdout.strip() == ""
        pre_push = dest / ".git" / "hooks" / "pre-push"
        assert os.access(pre_push, os.X_OK)
        push_blk = subprocess.run([str(pre_push)], capture_output=True, text=True, check=False)
        assert push_blk.returncode != 0

        dag_cfg = yaml.safe_load((dest / "dagster_home" / "dagster.yaml").read_text("utf-8"))
        assert dag_cfg["telemetry"]["enabled"] is False

        lock = json.loads((dest / "UPSTREAM_SKILLS_LOCK.json").read_text("utf-8"))
        assert lock["skills_count"] == 14
        expected_sha = hashlib.sha256(
            json.dumps(lock["skills"], sort_keys=True).encode()
        ).hexdigest()
        assert lock["lock_sha256"] == expected_sha
        locked_names = {s["skill"] for s in lock["skills"]}
        assert "-".join(("tier0", "quant", "falsification")) not in locked_names

        mcp_cfg = json.loads((dest / ".mcp.json").read_text("utf-8"))
        cbm_env = mcp_cfg["mcpServers"]["codebase-memory"]["env"]
        xerj_env = mcp_cfg["mcpServers"]["xerj"]["env"]
        assert Path(cbm_env["CBM_ALLOWED_ROOT"]).resolve() == dest.resolve()
        assert cbm_env["CBM_RUNTIME_DIR"].startswith(f"{Path('/', 'tmp')}/cbm-")
        assert xerj_env["XERJ_URL"] == f"http://127.0.0.1:{9200 + 450}"
        assert xerj_env["XERJ_NO_AUTOSTART"] == "1"
        assert xerj_env["XERJ_DISABLE_FEEDBACK"] == "true"

        for rel in (
            ".codex/config.toml",
            "opencode.json",
            ".gemini/settings.json",
            ".agents/mcp_config.json",
            "scripts/env.sh",
            "scripts/launch_lanes.sh",
        ):
            assert (dest / rel).is_file(), f"Missing {rel}"

        for rel in (".gemini/settings.json", ".agents/mcp_config.json"):
            servers = json.loads((dest / rel).read_text("utf-8"))["mcpServers"]
            assert "codebase-memory" not in servers
            assert Path(servers["codebase-memory-mcp"]["env"]["CBM_ALLOWED_ROOT"]).resolve() == (
                dest.resolve()
            )

        cfg = tomllib.loads((dest / "workspace.toml").read_text("utf-8"))
        audit_spec = importlib.util.spec_from_file_location(
            "isolated_audit", dest / "scripts" / "workspace_audit.py"
        )
        assert audit_spec is not None and audit_spec.loader is not None
        audit_mod = importlib.util.module_from_spec(audit_spec)
        audit_spec.loader.exec_module(audit_mod)
        assert audit_mod.run_audit(dest) == []

        summary, lane_v = load_and_validate_orca(
            dest, upstream_cfg=cfg, compose_cfg=audit_mod.compose_cfg_from_ports(cfg)
        )
        assert lane_v == []
        assert len(summary["lane_ids"]) == 3
        assert (dest / "topics" / "isolated-baseline" / "topic.toml").is_file()
    finally:
        cbm_rt = info["cbm_runtime_dir"] if "info" in locals() else None
        if cbm_rt and Path(cbm_rt).exists():
            shutil.rmtree(cbm_rt, ignore_errors=True)
