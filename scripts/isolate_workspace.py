"""Provision a privacy-isolated SOTA general-research convergence workspace."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import tempfile
import tomllib
from pathlib import Path
from typing import Any

_SLUG_RE = re.compile(r"^[a-z][a-z0-9-]{2,40}$")
_BROKER_PORTS = {4000 + 1, 4000 + 2, 7490 + 6, 7490 + 7, 8790 + 6, 8790 + 8}
_TRADING_SKILLS = {
    "backtest-expert",
    "ml4t-cpcv",
    "ml4t-deflated-sharpe",
    "ml4t-point-in-time",
    "-".join(("tier0", "quant", "falsification")),
}
_BASE_PORTS: dict[str, int] = {
    "zensical": 8010,
    "mlflow": 5050,
    "dagster": 3000,
    "optuna": 8080,
    "inspect": 7575,
    "marimo": 2718,
    "xerj": 9200,
}


def _mkdir700(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    os.chmod(path, stat.S_IRWXU)
    return path


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def compute_ports(offset: int) -> dict[str, int]:
    """Compute and validate pairwise disjoint loopback ports for an isolated workspace."""
    if offset < 1 or offset > 56000:
        raise ValueError(f"--offset must be in 1..56000 (got {offset})")
    ports = {svc: base + offset for svc, base in _BASE_PORTS.items()}
    blocked = _BROKER_PORTS | {5000, 7000, 9000 + 200, 9749}
    seen: set[int] = set()
    for svc, port in ports.items():
        if port in blocked or not (1024 <= port <= 65535) or port in seen:
            raise ValueError(f"Port {port} for {svc} collides or is reserved")
        seen.add(port)
    return ports


def _resolve_cbm_bin() -> str:
    if mise := shutil.which("mise"):
        proc = subprocess.run(  # noqa: S603
            [mise, "which", "codebase-memory-mcp"], capture_output=True, text=True, check=False
        )
        if proc.returncode == 0 and proc.stdout.strip():
            return proc.stdout.strip()
    return shutil.which("codebase-memory-mcp") or "codebase-memory-mcp"


def _resolve_xerj_bin() -> str:
    if found := shutil.which("xerj"):
        return found
    cand = Path.home() / ".local" / "bin" / "xerj"
    return str(cand) if cand.is_file() else "xerj"


def _format_workspace_toml(meta: dict[str, Any], planes: dict[str, Any]) -> str:
    s = json.dumps
    body = [
        'schema_version = "1.0.0"',
        "",
        "[workspace]",
        *(f"{k} = {s(meta[k])}" for k in ("slug", "title", "focus", "initial_topic", "cluster")),
        f"cbm_runtime_dir = {s(meta['cbm_rt'])}",
        "",
        "[privacy]",
        "isolated = true",
        "shared_xerj = false",
        "local_only_git = true",
        "telemetry = false",
        "broker_surface = false",
        'filesystem_mode = "0700"',
        f"port_offset = {meta['offset']}",
        "",
        "[ports]",
        *(f"{svc} = {port}" for svc, port in meta["ports"].items()),
        "",
    ]
    for pid in sorted(planes):
        entry = planes[pid]
        body += [
            f"[planes.{pid}]",
            f"name = {s(str(entry['name']))}",
            f"winners = {s(list(entry.get('winners', [])))}",
            f"rejected_overlaps = {s(list(entry.get('rejected_overlaps', [])))}",
            f"upgrade_triggers = {s(list(entry.get('upgrade_triggers', [])))}",
            "",
        ]
    return "\n".join(body)


def _filtered_skills_lock(repo_root: Path) -> str:
    raw = json.loads((repo_root / "UPSTREAM_SKILLS_LOCK.json").read_text(encoding="utf-8"))
    skills = [sk for sk in raw.get("skills", []) if str(sk.get("skill", "")) not in _TRADING_SKILLS]
    payload = {
        "schema": "isolated.general-skills-lock.v1",
        "generated_from": "sota-research-convergence/UPSTREAM_SKILLS_LOCK.json",
        "policy": "UPSTREAM_FIRST_ISOLATED_GENERAL_RESEARCH",
        "skills_count": len(skills),
        "skills": skills,
        "lock_sha256": hashlib.sha256(json.dumps(skills, sort_keys=True).encode()).hexdigest(),
    }
    return json.dumps(payload, indent=2) + "\n"


def _render_templates(
    tmpl_root: Path, dest: Path, repl: dict[str, str], initial_topic: str
) -> None:
    pattern = re.compile("|".join(re.escape(k) for k in sorted(repl, key=len, reverse=True)))
    for src in sorted(tmpl_root.rglob("*.tmpl")):
        rel_str = src.relative_to(tmpl_root).as_posix().removesuffix(".tmpl")
        if rel_str.startswith("topics/initial/"):
            rel_str = rel_str.replace("topics/initial/", f"topics/{initial_topic}/", 1)
        out = dest / rel_str
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(
            pattern.sub(lambda m: repl[m.group(0)], src.read_text("utf-8")), encoding="utf-8"
        )


def _run(cmd: list[str], *, cwd: Path | None = None, env: dict[str, str] | None = None) -> None:
    proc = subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, text=True, check=False)  # noqa: S603
    if proc.returncode != 0:
        raise RuntimeError(
            f"Command failed ({' '.join(cmd)}): {(proc.stderr or proc.stdout).strip()}"
        )


def _render_repl(meta: dict[str, Any], dest_real: Path, repo_root: Path) -> dict[str, str]:
    port_keys = {f"{{{{{svc.upper()}_PORT}}}}": str(port) for svc, port in meta["ports"].items()}
    return {
        "{{WORKSPACE_SLUG}}": meta["slug"],
        "{{PY_PACKAGE_NAME}}": meta["slug"].replace("-", "_"),
        "{{WORKSPACE_TITLE}}": meta["title"],
        "{{WORKSPACE_FOCUS}}": meta["focus"],
        "{{WORKSPACE_ROOT}}": str(dest_real),
        "{{CONVERGENCE_REPO}}": str(repo_root.resolve()),
        "{{INITIAL_TOPIC}}": meta["initial_topic"],
        "{{CLUSTER}}": meta["cluster"],
        "{{PORT_OFFSET}}": str(meta["offset"]),
        "{{CBM_RUNTIME_DIR}}": meta["cbm_rt"],
        "{{CBM_BIN}}": _resolve_cbm_bin(),
        "{{XERJ_BIN}}": _resolve_xerj_bin(),
        **port_keys,
    }


def _isolated_git_env(base_env: dict[str, str], git_home: Path) -> dict[str, str]:
    env = {k: v for k, v in base_env.items() if not k.startswith("GIT_")}
    env.update(
        {
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_TERMINAL_PROMPT": "0",
            "HOME": str(git_home),
            "XDG_CONFIG_HOME": str(git_home),
        }
    )
    return env


def _init_private_git(dest_real: Path, slug: str, clean_env: dict[str, str]) -> None:
    if not (git_bin := shutil.which("git")):
        raise RuntimeError("git binary missing from PATH")
    with tempfile.TemporaryDirectory(prefix="sota-git-") as git_home_str:
        git_env = _isolated_git_env(clean_env, Path(git_home_str))
        _run([git_bin, "init", "-b", "main"], cwd=dest_real, env=git_env)
        pre_push = dest_real / ".git" / "hooks" / "pre-push"
        pre_push.write_text(
            "#!/usr/bin/env bash\n"
            'echo "[PRIVACY BLOCK] Outbound git push is forbidden in this isolated lab." >&2\n'
            "exit 1\n",
            encoding="utf-8",
        )
        os.chmod(pre_push, stat.S_IRWXU)
        _run(
            [git_bin, "-C", str(dest_real), "config", "user.name", "Isolated Researcher"],
            env=git_env,
        )
        _run(
            [git_bin, "-C", str(dest_real), "config", "user.email", "local@isolated.invalid"],
            env=git_env,
        )
        _run(
            [git_bin, "-C", str(dest_real), "config", "commit.gpgsign", "false"],
            env=git_env,
        )
        _run([git_bin, "add", "-A"], cwd=dest_real, env=git_env)
        _run(
            [git_bin, "commit", "-m", f"chore: initialize isolated convergence lab ({slug})"],
            cwd=dest_real,
            env=git_env,
        )


def provision_workspace(
    *,
    slug: str,
    offset: int,
    title: str,
    focus: str,
    initial_topic: str,
    cluster: str,
    dest: Path,
    sync_env: bool = True,
    init_git: bool = True,
    register_orca: bool = False,
) -> dict[str, Any]:
    """Create and configure a privacy-isolated general-research convergence workspace."""
    if not _SLUG_RE.fullmatch(slug) or not _SLUG_RE.fullmatch(initial_topic):
        raise ValueError(f"Invalid slug/topic format: slug={slug!r} topic={initial_topic!r}")
    ports = compute_ports(offset)
    repo_root = _repo_root()
    tmpl_root = repo_root / "templates" / "isolated_workspace"
    if not tmpl_root.is_dir():
        raise FileNotFoundError(f"Missing template directory: {tmpl_root}")
    if dest.exists() and any(dest.iterdir()):
        raise FileExistsError(f"Destination {dest} already exists and is non-empty")

    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.parent.name == "private-research":
        os.chmod(dest.parent, stat.S_IRWXU)
    dest_real = _mkdir700(dest).resolve()

    hash8 = hashlib.sha256(str(dest_real).encode("utf-8")).hexdigest()[:8]
    cbm_rt = str(_mkdir700(Path(tempfile.gettempdir()) / f"cbm-{slug[:10]}-{hash8}"))
    meta = {
        "slug": slug,
        "title": title,
        "focus": focus,
        "offset": offset,
        "initial_topic": initial_topic,
        "cluster": cluster,
        "cbm_rt": cbm_rt,
        "ports": ports,
    }
    _render_templates(tmpl_root, dest_real, _render_repl(meta, dest_real, repo_root), initial_topic)

    upstream_map = tomllib.loads((repo_root / "upstream-map.toml").read_text(encoding="utf-8"))
    (dest_real / "workspace.toml").write_text(
        _format_workspace_toml(meta, upstream_map.get("planes", {})), encoding="utf-8"
    )
    (dest_real / "UPSTREAM_SKILLS_LOCK.json").write_text(
        _filtered_skills_lock(repo_root), encoding="utf-8"
    )
    src_skills = repo_root / ".agents" / "skills"
    if src_skills.is_dir():
        dst_skills = dest_real / ".agents" / "skills"
        dst_skills.mkdir(parents=True, exist_ok=True)
        for skill_dir in sorted(src_skills.iterdir()):
            if skill_dir.is_dir() and skill_dir.name not in _TRADING_SKILLS:
                shutil.copytree(skill_dir, dst_skills / skill_dir.name, dirs_exist_ok=True)

    art = _mkdir700(dest_real / "artifacts")
    art_subs = "hosts memory inspect-logs xerj-data xerj-home xerj-autoindex-state cbm-cache"
    for s in art_subs.split():
        _mkdir700(art / s)
    dag_home = _mkdir700(dest_real / "dagster_home")
    (dag_home / "dagster.yaml").write_text("telemetry:\n  enabled: false\n", encoding="utf-8")
    for sh_file in (dest_real / "scripts").glob("*.sh"):
        os.chmod(sh_file, stat.S_IRWXU)

    clean_env = {k: v for k, v in os.environ.items() if k != "VIRTUAL_ENV"} | {"DO_NOT_TRACK": "1"}
    if sync_env:
        uv_bin = shutil.which("uv")
        if not uv_bin:
            raise RuntimeError("uv binary missing from PATH")
        _run([uv_bin, "sync"], cwd=dest_real, env=clean_env)
    if init_git:
        _init_private_git(dest_real, slug, clean_env)
    if register_orca:
        orca_bin = shutil.which("orca")
        if not orca_bin:
            raise RuntimeError("orca CLI missing from PATH")
        _run(
            [orca_bin, "repo", "add", "--path", str(dest_real), "--kind", "git", "--json"],
            env=clean_env,
        )

    return {
        "slug": slug,
        "workspace_root": str(dest_real),
        "port_offset": offset,
        "ports": ports,
        "cbm_runtime_dir": cbm_rt,
        "git_remotes": 0,
        "orca_registered": register_orca,
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Create a privacy-isolated general convergence lab.")
    p.add_argument("--slug", required=True)
    p.add_argument("--offset", type=int, required=True)
    p.add_argument("--title", default="")
    p.add_argument("--focus", default="General-purpose SOTA autonomous research.")
    p.add_argument("--initial-topic", default="baseline-probe")
    p.add_argument("--cluster", default="general-research")
    p.add_argument("--dest", default="")
    p.add_argument("--sync", dest="sync_env", action=argparse.BooleanOptionalAction, default=True)
    p.add_argument(
        "--init-git", dest="init_git", action=argparse.BooleanOptionalAction, default=True
    )
    p.add_argument("--register-orca", action="store_true")
    a = p.parse_args(argv)
    dest = Path(a.dest) if a.dest.strip() else _repo_root().parent / "private-research" / a.slug
    res = provision_workspace(
        slug=a.slug,
        offset=a.offset,
        title=a.title.strip() or a.slug.replace("-", " ").title(),
        focus=a.focus,
        initial_topic=a.initial_topic,
        cluster=a.cluster,
        dest=dest,
        sync_env=a.sync_env,
        init_git=a.init_git,
        register_orca=a.register_orca,
    )
    print(json.dumps(res, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
