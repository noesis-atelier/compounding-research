"""Tests for privacy-isolated general-research workspace generator and templates."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
import tomllib
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import yaml
from scripts.isolate_workspace import compute_ports, provision_workspace

from sota_convergence.contracts import ConvergenceTrack, MemoryKind, MemoryRecord, RatchetAction
from sota_convergence.lanes import load_and_validate_orca, validate_orca_yaml_schema
from sota_convergence.ratchet import DualMemoryLedger

REPO_ROOT = Path(__file__).resolve().parents[1]


def _make_tree_writable(root: Path) -> None:
    if not root.exists():
        return
    for current, dirs, files in os.walk(root):
        cur = Path(current)
        try:
            cur.chmod(cur.stat().st_mode | stat.S_IWUSR | stat.S_IXUSR)
        except FileNotFoundError:
            continue
        for name in (*dirs, *files):
            item = cur / name
            try:
                if not item.is_symlink():
                    item.chmod(item.stat().st_mode | stat.S_IWUSR)
            except FileNotFoundError:
                continue


def _opt_values(tokens: list[str], flag: str) -> list[str]:
    assert not any(tok.startswith(f"{flag}=") for tok in tokens), (
        f"Unexpected inline option form for {flag} in {tokens!r}"
    )
    vals: list[str] = []
    for i, tok in enumerate(tokens):
        if tok == flag:
            assert i + 1 < len(tokens), f"Missing value for {flag} in {tokens!r}"
            vals.append(tokens[i + 1])
    return vals


def _assert_flag_absent(tokens: list[str], flag: str) -> None:
    assert not any(tok == flag or tok.startswith(f"{flag}=") for tok in tokens), (
        f"Unexpected forbidden option {flag} in {tokens!r}"
    )
    assert _opt_values(tokens, flag) == []


def test_assert_flag_absent_rejects_all_title_forms_and_accepts_valid_run_create() -> None:
    valid_argv = [
        "orchestration",
        "run-create",
        "--environment",
        "local",
        "--objective",
        "test-isolated-lab :: isolated-baseline",
        "--json",
    ]
    assert _opt_values(valid_argv, "--objective") == ["test-isolated-lab :: isolated-baseline"]
    _assert_flag_absent(valid_argv, "--title")

    for forbidden_argv in (
        [*valid_argv, "--title"],
        [*valid_argv, "--title", "Legacy Title"],
        [*valid_argv, "--title=Legacy Title"],
        [*valid_argv, "--title="],
    ):
        with pytest.raises(AssertionError):
            _assert_flag_absent(forbidden_argv, "--title")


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


def test_provision_isolated_workspace_end_to_end_without_network(
    tmp_path: Path, telemetry_env: Callable[..., list[str]]
) -> None:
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
        git_env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")} | {
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_TERMINAL_PROMPT": "0",
            "HOME": str(tmp_path),
            "XDG_CONFIG_HOME": str(tmp_path),
        }
        remotes = subprocess.run(
            [git_bin, "-C", str(dest), "remote"],
            env=git_env,
            capture_output=True,
            text=True,
            check=True,
        )
        assert remotes.stdout.strip() == ""
        status = subprocess.run(
            [git_bin, "-C", str(dest), "status", "--short"],
            env=git_env,
            capture_output=True,
            text=True,
            check=True,
        )
        assert status.stdout.strip() == ""
        for name in ("CLAUDE.md", "GEMINI.md"):
            assert (dest / name).read_bytes() == b"@AGENTS.md\n"
        agents_text = (dest / "AGENTS.md").read_text("utf-8")
        assert len(agents_text.splitlines()) <= 45
        assert len(agents_text) <= 1600
        assert "<!--" not in agents_text
        assert not (dest / ".claude/rules").exists()
        pre_push = dest / ".git" / "hooks" / "pre-push"
        assert os.access(pre_push, os.X_OK)
        push_blk = subprocess.run([str(pre_push)], capture_output=True, text=True, check=False)
        assert push_blk.returncode != 0

        dag_cfg = yaml.safe_load((dest / "dagster_home" / "dagster.yaml").read_text("utf-8"))
        assert dag_cfg["telemetry"]["enabled"] is False
        for entry in (
            ("bash", "-c", ". ./scripts/env.sh && uv"),
            ("bash", "scripts/check.sh"),
            ("bash", "scripts/workspace_host.sh", "start"),
            ("make", "-e", "eval"),
            ("make", "-e", "campaign"),
            ("make", "-e", "materialize"),
        ):
            assert telemetry_env(dest, *entry)[:2] == ["true", "1"], entry
        docs_cfg = tomllib.loads((dest / "zensical.toml").read_text("utf-8"))
        assert docs_cfg["project"]["theme"]["font"] is False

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
        cbm_rt_path = Path(cbm_env["CBM_RUNTIME_DIR"])
        assert cbm_rt_path.parent.resolve() == Path(tempfile.gettempdir()).resolve()
        assert cbm_rt_path.name.startswith("cbm-")
        assert xerj_env["XERJ_URL"] == f"http://127.0.0.1:{9200 + 450}"
        assert xerj_env["XERJ_NO_AUTOSTART"] == "1"
        assert xerj_env["XERJ_DISABLE_FEEDBACK"] == "true"

        for rel in (
            "orca.yaml",
            "convergence-lanes.yaml",
            ".claude/settings.json",
            ".codex/config.toml",
            "opencode.json",
            ".gemini/settings.json",
            ".agents/mcp_config.json",
            "scripts/env.sh",
            "scripts/launch_lanes.sh",
        ):
            assert (dest / rel).is_file(), f"Missing {rel}"

        claude_cfg = json.loads((dest / ".claude" / "settings.json").read_text("utf-8"))
        assert claude_cfg["fastMode"] is False
        assert "hooks" not in claude_cfg

        codex_cfg = tomllib.loads((dest / ".codex" / "config.toml").read_text("utf-8"))
        assert codex_cfg["model"] == "gpt-6.2-sol"
        assert codex_cfg["model_reasoning_effort"] == "high"
        assert codex_cfg["service_tier"] == "default"
        assert codex_cfg["features"]["fast_mode"] is False
        assert codex_cfg["features"]["multi_agent_v2"] is True
        assert "codebase-memory" not in codex_cfg["mcp_servers"]
        assert "codebase-memory-mcp" in codex_cfg["mcp_servers"]

        iso_lanes = yaml.safe_load((dest / "convergence-lanes.yaml").read_text("utf-8"))
        assert iso_lanes["agents"]["codex"]["model"] == "gpt-6.2-sol"
        assert iso_lanes["agents"]["codex"]["reasoning_effort"] == "high"
        assert iso_lanes["agents"]["codex"]["service_tier"] == "default"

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

        orig_agents = (dest / "AGENTS.md").read_text("utf-8")
        try:
            for bad_agents in (
                "# Rules\n<!-- hidden -->\n",
                "x" * 1601,
                "\n".join(f"line {i}" for i in range(46)) + "\n",
            ):
                (dest / "AGENTS.md").write_text(bad_agents, encoding="utf-8")
                assert any("AGENTS.md" in err for err in audit_mod.run_audit(dest))
        finally:
            (dest / "AGENTS.md").write_text(orig_agents, encoding="utf-8")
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
            f"{shlex.quote(sys.executable)} -c "
            "'import json, sys; "
            'fh = open(sys.argv[1], "a", encoding="utf-8"); '
            'fh.write(json.dumps(sys.argv[2:]) + "\\n"); fh.close()\' '
            f'{shlex.quote(str(log_file))} "$@"\n'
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
        calls = [json.loads(line) for line in log_file.read_text(encoding="utf-8").splitlines()]
        run_create = [c for c in calls if c[:2] == ["orchestration", "run-create"]]
        assert len(run_create) == 1
        assert len(_opt_values(run_create[0], "--objective")) == 1
        _assert_flag_absent(run_create[0], "--title")
        dispatches = [c for c in calls if c[:2] == ["orchestration", "worker-start"]]
        assert len(dispatches) == 3
        assert all(_opt_values(d, "--run") == ["run-stub-123"] for d in dispatches)
        expected_lane_opts = [
            (["claude"], ["claude-fable-5-2"], ["xhigh"]),
            (["codex"], ["gpt-6.2-sol"], ["high"]),
            (["antigravity"], ["gemini-4-neon-xhigh"], ["xhigh"]),
        ]
        assert [
            (_opt_values(d, "--agent"), _opt_values(d, "--model"), _opt_values(d, "--effort"))
            for d in dispatches
        ] == expected_lane_opts

        a_proc = subprocess.run(
            [bash_bin, str(dest / "scripts" / "launch_lanes.sh"), "--mode", "agents"],
            cwd=dest,
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        assert a_proc.returncode == 0
        agent_calls = [
            json.loads(line) for line in log_file.read_text(encoding="utf-8").splitlines()
        ]
        launches = [c for c in agent_calls if c[:2] == ["agent", "launch"]]
        assert len(launches) == 3
        assert [
            (_opt_values(c, "--agent"), _opt_values(c, "--model"), _opt_values(c, "--effort"))
            for c in launches
        ] == expected_lane_opts
    finally:
        _make_tree_writable(dest)
        cbm_rt = info["cbm_runtime_dir"] if "info" in locals() else None
        if cbm_rt and Path(cbm_rt).exists():
            shutil.rmtree(cbm_rt, ignore_errors=True)


def test_provision_workspace_respects_custom_tmpdir_and_never_touches_root_tmp(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    custom_tmp = tmp_path / "sandbox-tmpdir"
    custom_tmp.mkdir()
    dest = tmp_path / "private-research" / "tmpdir-lab"

    # Compute the legacy /tmp path to ensure it is never created under custom TMPDIR
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.mkdir()
    dest_real = dest.resolve()
    hash8 = hashlib.sha256(str(dest_real).encode("utf-8")).hexdigest()[:8]
    forbidden_root_tmp = Path("/", "tmp", f"cbm-tmpdir-lab-{hash8}")
    assert not forbidden_root_tmp.exists()

    # 1. In-process verification with TMPDIR + cleared tempfile.tempdir cache
    monkeypatch.setenv("TMPDIR", str(custom_tmp))
    monkeypatch.setenv("TEMP", str(custom_tmp))
    monkeypatch.setenv("TMP", str(custom_tmp))
    monkeypatch.setattr(tempfile, "tempdir", None)

    sub_dest = tmp_path / "private-research" / "cli-tmpdir-lab"
    try:
        info = provision_workspace(
            slug="tmpdir-lab",
            offset=460,
            title="Tmpdir Lab",
            focus="Verify Seatbelt TMPDIR containment.",
            initial_topic="tmpdir-baseline",
            cluster="isolated-cluster",
            dest=dest,
            sync_env=False,
            init_git=False,
            register_orca=False,
        )
        cbm_rt = Path(info["cbm_runtime_dir"])
        assert cbm_rt.is_dir()
        assert (cbm_rt.stat().st_mode & 0o777) == 0o700
        assert cbm_rt.parent.resolve() == custom_tmp.resolve()
        assert cbm_rt.name == f"cbm-tmpdir-lab-{hash8}"
        assert not forbidden_root_tmp.exists()

        for rel in (".mcp.json", ".gemini/settings.json", ".agents/mcp_config.json"):
            servers = json.loads((dest / rel).read_text(encoding="utf-8"))["mcpServers"]
            rt = Path(servers["codebase-memory-mcp"]["env"]["CBM_RUNTIME_DIR"])
            assert rt.resolve() == cbm_rt.resolve()

        audit_spec = importlib.util.spec_from_file_location(
            "isolated_audit_tmpdir", dest / "scripts" / "workspace_audit.py"
        )
        assert audit_spec is not None and audit_spec.loader is not None
        audit_mod = importlib.util.module_from_spec(audit_spec)
        audit_spec.loader.exec_module(audit_mod)
        assert audit_mod.run_audit(dest) == []

        # 2. Fresh-process CLI verification with custom TMPDIR (no monkeypatching)
        sub_tmp = tmp_path / "cli-tmpdir"
        sub_tmp.mkdir()
        env = {
            **os.environ,
            "TMPDIR": str(sub_tmp),
            "TEMP": str(sub_tmp),
            "TMP": str(sub_tmp),
        }
        proc = subprocess.run(
            [
                sys.executable,
                str(REPO_ROOT / "scripts" / "isolate_workspace.py"),
                "--slug",
                "cli-tmpdir-lab",
                "--offset",
                "461",
                "--dest",
                str(sub_dest),
                "--no-sync",
                "--no-init-git",
            ],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr
        cli_info = json.loads(proc.stdout)
        cli_rt = Path(cli_info["cbm_runtime_dir"])
        assert cli_rt.is_dir()
        assert cli_rt.parent.resolve() == sub_tmp.resolve()
        cli_hash8 = hashlib.sha256(str(sub_dest.resolve()).encode("utf-8")).hexdigest()[:8]
        assert not Path("/", "tmp", f"cbm-cli-tmpdir-{cli_hash8}").exists()
    finally:
        for tree in (dest, sub_dest):
            _make_tree_writable(tree)


def test_provision_workspace_git_init_isolates_host_home_and_gitconfig(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    poisoned_home = tmp_path / "poisoned-home"
    poisoned_home.mkdir()
    (poisoned_home / ".gitconfig").write_text(
        "[commit]\n\tgpgsign = true\n"
        "[gpg]\n\tprogram = /nonexistent/gpg-binary\n"
        "[core]\n\thooksPath = /nonexistent/hooks-dir\n"
        "[user]\n\tname = Host Leak\n\temail = host@leak.invalid\n",
        encoding="utf-8",
    )
    poisoned_home.chmod(0o555)

    scratch_tmp = tmp_path / "scratch-tmp"
    scratch_tmp.mkdir()
    dest = tmp_path / "private-research" / "git-iso-lab"

    monkeypatch.setenv("HOME", str(poisoned_home))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(poisoned_home / "xdg"))
    monkeypatch.setenv("GIT_DIR", str(tmp_path / "nonexistent-git-dir"))
    monkeypatch.setenv("GIT_WORK_TREE", str(tmp_path / "nonexistent-work-tree"))
    monkeypatch.setenv("TMPDIR", str(scratch_tmp))
    monkeypatch.setenv("TEMP", str(scratch_tmp))
    monkeypatch.setenv("TMP", str(scratch_tmp))
    monkeypatch.setattr(tempfile, "tempdir", None)

    try:
        info = provision_workspace(
            slug="git-iso-lab",
            offset=462,
            title="Git Iso Lab",
            focus="Verify git init/add/commit ignores host HOME, gitconfig, and GIT_* env.",
            initial_topic="git-iso-baseline",
            cluster="isolated-cluster",
            dest=dest,
            sync_env=False,
            init_git=True,
            register_orca=False,
        )
        git_bin = shutil.which("git")
        assert git_bin is not None
        iso_env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")} | {
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": os.devnull,
            "HOME": str(scratch_tmp),
            "XDG_CONFIG_HOME": str(scratch_tmp),
        }
        author = subprocess.run(
            [git_bin, "-C", str(dest), "log", "-1", "--format=%an <%ae>"],
            env=iso_env,
            capture_output=True,
            text=True,
            check=True,
        )
        assert author.stdout.strip() == "Isolated Researcher <local@isolated.invalid>"
        status = subprocess.run(
            [git_bin, "-C", str(dest), "status", "--short"],
            env=iso_env,
            capture_output=True,
            text=True,
            check=True,
        )
        assert status.stdout.strip() == ""
    finally:
        poisoned_home.chmod(0o755)
        _make_tree_writable(dest)
        cbm_rt = info["cbm_runtime_dir"] if "info" in locals() else None
        if cbm_rt and Path(cbm_rt).exists():
            shutil.rmtree(cbm_rt, ignore_errors=True)


def test_make_tree_writable_tolerates_missing_root_and_transient_files(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _make_tree_writable(tmp_path / "does-not-exist")

    root = tmp_path / "tree"
    sub = root / ".git" / "objects" / "17"
    sub.mkdir(parents=True)
    kept = root / "readonly.txt"
    kept.write_text("keep", encoding="utf-8")
    kept.chmod(0o444)

    real_walk = os.walk

    def walk_with_phantom(top: str | os.PathLike[str]):
        for current, dirs, files in real_walk(top):
            if Path(current) == sub:
                yield current, dirs, [*files, "vanished-loose-object"]
            else:
                yield current, dirs, files

    monkeypatch.setattr(os, "walk", walk_with_phantom)
    _make_tree_writable(root)
    assert kept.stat().st_mode & stat.S_IWUSR


def _run_isolated_workbench_app(dest: Path) -> dict[str, Any]:
    driver = (
        "import json, sys\n"
        "from notebooks import workbench\n"
        "outputs, defs = workbench.app.run()\n"
        "texts = [getattr(o, 'text', str(o)) for o in outputs if o is not None]\n"
        "mem_df = defs['mem_df']\n"
        "print(json.dumps({\n"
        "  'texts': texts,\n"
        "  'height': mem_df.height,\n"
        "  'record_ids': mem_df['record_id'].to_list(),\n"
        "  'outcomes': mem_df['outcome'].to_list(),\n"
        "  'sandbox_probe': defs['sandbox_probe'],\n"
        "}))\n"
    )
    env = {
        **os.environ,
        "PYTHONPATH": f"{dest}:{REPO_ROOT / 'src'}",
        "MAC_BROKER_PORTS": "0",
    }
    proc = subprocess.run(
        [sys.executable, "-c", driver],
        cwd=dest,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(proc.stdout)


def test_isolated_workspace_workbench_honest_empty_state_and_populated_memory(
    tmp_path: Path,
) -> None:
    dest = tmp_path / "private-research" / "empty-wb-lab"
    try:
        info = provision_workspace(
            slug="empty-wb-lab",
            offset=465,
            title="Empty Workbench Lab",
            focus="Verify honest empty dual-memory state in isolated workbench.",
            initial_topic="empty-wb-probe",
            cluster="isolated-cluster",
            dest=dest,
            sync_env=False,
            init_git=False,
            register_orca=False,
        )
        wb_file = dest / "notebooks" / "workbench.py"
        wb_src = wb_file.read_text(encoding="utf-8")
        assert "MemoryKind" not in wb_src
        assert "'KEEP' AS outcome" not in wb_src

        marimo_bin = Path(sys.executable).with_name("marimo")
        chk = subprocess.run(
            [str(marimo_bin), "check", "--strict", str(wb_file)],
            cwd=dest,
            env={
                **os.environ,
                "XDG_CONFIG_HOME": str(tmp_path / "xdg-cfg"),
                "XDG_CACHE_HOME": str(tmp_path / "xdg-cache"),
            },
            capture_output=True,
            text=True,
            check=False,
        )
        assert chk.returncode == 0, chk.stderr or chk.stdout

        # 1. Fresh empty workspace: 0 records, no invented KEEP, no table, zero trading surface.
        empty_res = _run_isolated_workbench_app(dest)
        assert empty_res["height"] == 0
        assert empty_res["sandbox_probe"] == 29
        empty_texts = [str(t) for t in empty_res["texts"]]
        rendered_empty = "\n".join(empty_texts)
        assert "KEEP" not in rendered_empty
        assert "Backtest Receipts" not in rendered_empty
        mem_view = next(t for t in empty_texts if "Private Dual Memory" in t)
        assert "0 dual-memory records" in mem_view
        assert "<marimo-table" not in mem_view

        # 2. Blank-only JSONL + external symlinked JSONL stay empty and never leak target payload.
        mem_dir = dest / "artifacts" / "memory"
        (mem_dir / "blank.jsonl").write_text("\n   \t\n", encoding="utf-8")
        ext_target = tmp_path / "outside_secret.jsonl"
        ext_target.write_text(
            json.dumps(
                {
                    "record_id": "SYMLINK_LEAK",
                    "kind": "IDEATION",
                    "track": "GENERAL_RESEARCH",
                    "outcome": "KEEP",
                    "correlation_cluster": "leak",
                    "hypothesis_summary": "Should never be read via symlink",
                }
            )
            + "\n",
            encoding="utf-8",
        )
        (mem_dir / "linked.jsonl").symlink_to(ext_target)
        blank_res = _run_isolated_workbench_app(dest)
        assert blank_res["height"] == 0
        blank_texts = [str(t) for t in blank_res["texts"]]
        rendered_blank = "\n".join(blank_texts)
        assert "KEEP" not in rendered_blank
        assert "SYMLINK_LEAK" not in rendered_blank
        blank_mem_view = next(t for t in blank_texts if "Private Dual Memory" in t)
        assert "0 dual-memory records" in blank_mem_view
        assert "<marimo-table" not in blank_mem_view

        # 3. Populated dual-memory ledger renders real records in a table.
        ledger = DualMemoryLedger(mem_dir)
        ledger.append(
            MemoryRecord(
                record_id="iso-exp-1",
                kind=MemoryKind.EXPERIMENTATION,
                track=ConvergenceTrack.GENERAL_RESEARCH,
                hypothesis_summary="Populated isolated workbench memory record",
                outcome=RatchetAction.REVERT,
                fingerprint_tags=("iso", "wb"),
                correlation_cluster="isolated-cluster",
            )
        )
        pop_res = _run_isolated_workbench_app(dest)
        assert pop_res["height"] == 1
        assert pop_res["record_ids"] == ["iso-exp-1"]
        assert pop_res["outcomes"] == ["REVERT"]
        pop_texts = [str(t) for t in pop_res["texts"]]
        pop_mem_view = next(t for t in pop_texts if "Private Dual Memory" in t)
        assert "<marimo-table" in pop_mem_view
        assert "iso-exp-1" in pop_mem_view
        assert "0 dual-memory records" not in pop_mem_view
    finally:
        _make_tree_writable(dest)
        cbm_rt = info["cbm_runtime_dir"] if "info" in locals() else None
        if cbm_rt and Path(cbm_rt).exists():
            shutil.rmtree(cbm_rt, ignore_errors=True)
