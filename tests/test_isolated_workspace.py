"""Tests for privacy-isolated general-research workspace generator and templates."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import shutil
import stat
import subprocess
import tomllib
from pathlib import Path

import pytest
import yaml
from scripts.isolate_workspace import compute_ports, provision_workspace

from sota_convergence.lanes import load_and_validate_orca, validate_orca_yaml_schema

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
        assert lock["skills_count"] == 4
        expected_sha = hashlib.sha256(
            json.dumps(lock["skills"], sort_keys=True).encode()
        ).hexdigest()
        assert lock["lock_sha256"] == expected_sha
        for sk in lock["skills"]:
            skill_file = dest / sk["source_rel_path"]
            assert skill_file.is_file()
            assert hashlib.sha256(skill_file.read_bytes()).hexdigest() == sk["skill_sha256"]

        # Verify deduplicated codebase-memory-mcp across ALL 5 MCP configs
        mcp_cfg = json.loads((dest / ".mcp.json").read_text("utf-8"))
        assert "codebase-memory" not in mcp_cfg["mcpServers"]
        cbm_env = mcp_cfg["mcpServers"]["codebase-memory-mcp"]["env"]
        xerj_env = mcp_cfg["mcpServers"]["xerj"]["env"]
        assert Path(cbm_env["CBM_ALLOWED_ROOT"]).resolve() == dest.resolve()
        assert cbm_env["CBM_RUNTIME_DIR"].startswith(f"{Path('/', 'tmp')}/cbm-")
        assert xerj_env["XERJ_URL"] == f"http://127.0.0.1:{9200 + 450}"
        assert xerj_env["XERJ_NO_AUTOSTART"] == "1"
        assert xerj_env["XERJ_DISABLE_FEEDBACK"] == "true"

        for rel in (
            "orca.yaml",
            "convergence-lanes.yaml",
            ".codex/config.toml",
            "opencode.json",
            ".gemini/settings.json",
            ".agents/mcp_config.json",
            "scripts/env.sh",
            "scripts/launch_lanes.sh",
        ):
            assert (dest / rel).is_file(), f"Missing {rel}"

        codex_cfg = tomllib.loads((dest / ".codex" / "config.toml").read_text("utf-8"))
        assert codex_cfg["features"]["multi_agent_v2"] is True
        assert "codebase-memory" not in codex_cfg["mcp_servers"]
        assert "codebase-memory-mcp" in codex_cfg["mcp_servers"]

        oc_cfg = json.loads((dest / "opencode.json").read_text("utf-8"))
        assert oc_cfg["model"] == "anthropic/claude-opus-5-5"
        assert "codebase-memory" not in oc_cfg["mcp"]
        assert "codebase-memory-mcp" in oc_cfg["mcp"]

        for rel in (".gemini/settings.json", ".agents/mcp_config.json"):
            servers = json.loads((dest / rel).read_text("utf-8"))["mcpServers"]
            assert "codebase-memory" not in servers
            assert Path(servers["codebase-memory-mcp"]["env"]["CBM_ALLOWED_ROOT"]).resolve() == (
                dest.resolve()
            )

        assert validate_orca_yaml_schema(dest) == []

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

        # Verify launch_lanes.sh with stubbed Orca 1.4.280 binary (MODE=workers & MODE=agents)
        stub_bin = tmp_path / "stub_bin"
        stub_bin.mkdir()
        log_file = tmp_path / "orca_invocations.log"
        orca_stub = stub_bin / "orca"
        orca_stub.write_text(
            "#!/usr/bin/env bash\n"
            f'printf "%s\\n" "$*" >> "{log_file}"\n'
            'if [[ "$1" == "orchestration" && "$2" == "run-create" ]]; then\n'
            '  printf \'{"ok":true,"result":{"runId":"run-stub-123"}}\\n\'\n'
            "else\n"
            "  printf '{\"ok\":true}\\n'\n"
            "fi\n",
            encoding="utf-8",
        )
        orca_stub.chmod(orca_stub.stat().st_mode | stat.S_IXUSR)

        env = dict(os.environ)
        env["PATH"] = f"{stub_bin}:{env.get('PATH', '')}"
        bash_bin = shutil.which("bash")
        assert bash_bin is not None

        w_proc = subprocess.run(
            [bash_bin, str(dest / "scripts" / "launch_lanes.sh"), "--mode", "workers"],
            cwd=dest,
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        assert "run-stub-123" in w_proc.stdout
        calls = log_file.read_text(encoding="utf-8").splitlines()
        run_create = [c for c in calls if "run-create" in c]
        assert len(run_create) == 1
        assert "--objective" in run_create[0]
        assert "--title" not in run_create[0]
        dispatches = [c for c in calls if "worker-start" in c]
        assert len(dispatches) == 3
        assert all("--run run-stub-123" in d for d in dispatches)
        assert any("--agent claude" in d and "--model claude-fable-5-2" in d for d in dispatches)
        assert any("--agent codex" in d and "--model gpt-6.2-astra" in d for d in dispatches)
        assert any(
            "--agent antigravity" in d and "--model gemini-4-neon-xhigh" in d for d in dispatches
        )

        a_proc = subprocess.run(
            [bash_bin, str(dest / "scripts" / "launch_lanes.sh"), "--mode", "agents"],
            cwd=dest,
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        assert a_proc.returncode == 0
        agent_calls = log_file.read_text(encoding="utf-8").splitlines()
        assert any(
            "agent launch" in c
            and "--agent antigravity" in c
            and "--model gemini-4-neon-xhigh" in c
            for c in agent_calls
        )
    finally:
        if dest.exists():
            for current, dirs, files in os.walk(dest):
                cur = Path(current)
                cur.chmod(cur.stat().st_mode | stat.S_IWUSR | stat.S_IXUSR)
                for name in (*dirs, *files):
                    item = cur / name
                    if not item.is_symlink():
                        item.chmod(item.stat().st_mode | stat.S_IWUSR)
        cbm_rt = info["cbm_runtime_dir"] if "info" in locals() else None
        if cbm_rt and Path(cbm_rt).exists():
            shutil.rmtree(cbm_rt, ignore_errors=True)
