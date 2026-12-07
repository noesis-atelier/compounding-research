"""Automated R2 tests for orca.yaml multi-model lanes, DAGs, skills, frameworks & hosts."""

from __future__ import annotations

import json
import os
import shutil
import stat
import tomllib
from pathlib import Path
from typing import Any

import pytest
import yaml

from sota_convergence.lanes import load_and_validate_orca, validate_orca_yaml_schema

REPO_ROOT = Path(__file__).resolve().parents[1]


def _make_tree_writable(root: Path) -> None:
    for current, dirs, files in os.walk(root):
        cur = Path(current)
        cur.chmod(cur.stat().st_mode | stat.S_IWUSR | stat.S_IXUSR)
        for name in (*dirs, *files):
            item = cur / name
            if not item.is_symlink():
                item.chmod(item.stat().st_mode | stat.S_IWUSR)


def _copy_orca_workspace(tmp_path: Path) -> Path:
    tmp_path.mkdir(parents=True, exist_ok=True)
    for rel in (
        "orca.yaml",
        "convergence-lanes.yaml",
        "upstream-map.toml",
        "UPSTREAM_SKILLS_LOCK.json",
    ):
        shutil.copy2(REPO_ROOT / rel, tmp_path / rel)
    shutil.copytree(REPO_ROOT / "docker", tmp_path / "docker")
    shutil.copytree(REPO_ROOT / "rules", tmp_path / "rules")
    shutil.copytree(REPO_ROOT / ".agents", tmp_path / ".agents")
    _make_tree_writable(tmp_path)
    return tmp_path


def _mutate_orca(tmp_path: Path, mutator: Any) -> list[str]:
    root = _copy_orca_workspace(tmp_path)
    lanes_path = root / "convergence-lanes.yaml"
    orca = yaml.safe_load(lanes_path.read_text(encoding="utf-8"))
    mutator(orca)
    lanes_path.write_text(yaml.safe_dump(orca, sort_keys=False), encoding="utf-8")
    _, violations = load_and_validate_orca(root)
    return violations


def test_orca_lanes_valid_resolution_and_topological_order() -> None:
    summary, violations = load_and_validate_orca(REPO_ROOT)
    assert violations == []
    assert summary["lane_count"] == 4
    assert summary["topological_order"] == [
        "lane-1-literature-memory",
        "lane-2-evolution-sandbox",
        "lane-3-trading-falsification",
        "lane-4-architecture-adr-gates",
    ]
    assert summary["stage_order"] == [
        "literature-and-world-model",
        "evolution-and-reflective-eval",
        "trading-prewall-falsification",
        "architecture-adr-and-supply-chain",
    ]


def test_orca_lanes_parameterized_compose_ports_compatible() -> None:
    compose = yaml.safe_load((REPO_ROOT / "docker" / "compose.convergence.yml").read_text("utf-8"))
    compose["services"]["optuna-dashboard"]["ports"] = [
        "127.0.0.1:${CONVERGENCE_OPTUNA_PORT:-8080}:8080"
    ]
    compose["services"]["inspect-view"]["ports"] = [
        "127.0.0.1:${CONVERGENCE_INSPECT_PORT:-7575}:7575"
    ]
    summary, violations = load_and_validate_orca(REPO_ROOT, compose_cfg=compose)
    assert violations == []
    assert summary["lane_count"] == 4


def test_orca_rejects_lane_cycle(tmp_path: Path) -> None:
    def _mut(orca: dict[str, Any]) -> None:
        orca["lanes"][3]["produces_for"] = ["lane-1-literature-memory"]
        orca["lanes"][0]["consumes_from"] = ["lane-4-architecture-adr-gates"]

    violations = _mutate_orca(tmp_path, _mut)
    assert any("Cycle in lane DAG" in v for v in violations)


def test_orca_rejects_stage_cycle(tmp_path: Path) -> None:
    def _mut(orca: dict[str, Any]) -> None:
        orca["orchestration"]["dag"][0]["needs"] = ["architecture-adr-and-supply-chain"]

    violations = _mutate_orca(tmp_path, _mut)
    assert any("Cycle in stage DAG" in v for v in violations)


def test_orca_rejects_asymmetric_edges(tmp_path: Path) -> None:
    def _mut(orca: dict[str, Any]) -> None:
        orca["lanes"][1]["consumes_from"] = []

    violations = _mutate_orca(tmp_path, _mut)
    assert any("Asymmetric" in v for v in violations)


def test_orca_rejects_primary_equals_reviewer(tmp_path: Path) -> None:
    def _mut(orca: dict[str, Any]) -> None:
        orca["lanes"][0]["models"]["reviewer"] = orca["lanes"][0]["models"]["primary"]

    violations = _mutate_orca(tmp_path, _mut)
    assert any("models.primary == models.reviewer" in v for v in violations)


def test_orca_rejects_agent_equals_review_agent(tmp_path: Path) -> None:
    def _mut(orca: dict[str, Any]) -> None:
        orca["lanes"][0]["review_agent"] = orca["lanes"][0]["agent"]

    violations = _mutate_orca(tmp_path, _mut)
    assert any("agent == review_agent" in v for v in violations)


def test_orca_rejects_same_chain_head(tmp_path: Path) -> None:
    def _mut(orca: dict[str, Any]) -> None:
        orca["lanes"][0]["review_chain"][0] = orca["lanes"][0]["author_chain"][0]

    violations = _mutate_orca(tmp_path, _mut)
    assert any("same chain[0]" in v for v in violations)


def test_orca_rejects_chain_head_mismatch_against_agent_and_review_agent(tmp_path: Path) -> None:
    def _mut_mismatch(orca: dict[str, Any]) -> None:
        orca["lanes"][0]["agent"] = "claude"
        orca["lanes"][0]["review_agent"] = "opencode"
        orca["lanes"][0]["author_chain"] = ["codex", "claude"]
        orca["lanes"][0]["review_chain"] = ["claude", "opencode"]

    violations = _mutate_orca(tmp_path / "mismatch", _mut_mismatch)
    assert any("chain[0]" in v for v in violations)

    def _mut_author_diff(orca: dict[str, Any]) -> None:
        orca["lanes"][0]["author_chain"] = ["codex", "claude"]

    v_author = _mutate_orca(tmp_path / "author_diff", _mut_author_diff)
    assert any("chain[0]" in v for v in v_author)


@pytest.mark.parametrize("bad_fallback", ["", "   ", [], None, {}, [""], [None]])
def test_orca_rejects_empty_fallback(tmp_path: Path, bad_fallback: Any) -> None:
    def _mut(orca: dict[str, Any]) -> None:
        orca["lanes"][0]["models"]["fallback"] = bad_fallback

    violations = _mutate_orca(tmp_path, _mut)
    assert any("empty models.fallback" in v for v in violations)


def test_orca_accepts_list_fallback(tmp_path: Path) -> None:
    def _mut(orca: dict[str, Any]) -> None:
        orca["lanes"][0]["models"]["fallback"] = [
            "antigravity:gemini-4-neon-xhigh",
            "codex:gpt-6.2-sol",
        ]

    assert _mutate_orca(tmp_path, _mut) == []


def test_orca_rejects_missing_lane_rule(tmp_path: Path) -> None:
    def _mut(orca: dict[str, Any]) -> None:
        orca["lanes"][0]["lane_rule"] = "rules/MISSING.md"

    violations = _mutate_orca(tmp_path, _mut)
    assert any("missing lane_rule" in v for v in violations)


def test_orca_rejects_unknown_skill(tmp_path: Path) -> None:
    def _mut(orca: dict[str, Any]) -> None:
        orca["lanes"][0]["skills"].append("unknown-skill")

    violations = _mutate_orca(tmp_path, _mut)
    assert any("invalid skills" in v for v in violations)


def test_orca_rejects_rejected_framework_overlap(tmp_path: Path) -> None:
    banned_fw = "wan" + "db"

    def _mut(orca: dict[str, Any]) -> None:
        orca["lanes"][0]["active_sota_frameworks"].append(banned_fw)
        orca["lanes"][1]["conditional_sota_frameworks"].append(
            {"framework": banned_fw, "plane": "P6", "trigger": "invalid"}
        )

    violations = _mutate_orca(tmp_path, _mut)
    assert any("invalid active_sota" in v for v in violations)
    assert any("invalid conditional_sota" in v for v in violations)


def test_orca_rejects_invalid_handoff_gate(tmp_path: Path) -> None:
    def _mut(orca: dict[str, Any]) -> None:
        orca["lanes"][0]["handoff_gate"] = "pit_causal_wall_2026_10_15"

    violations = _mutate_orca(tmp_path, _mut)
    assert any("invalid handoff_gate" in v for v in violations)


def test_orca_rejects_unknown_research_host(tmp_path: Path) -> None:
    def _mut(orca: dict[str, Any]) -> None:
        orca["lanes"][1]["research_hosts"].append("optuna:8080")

    violations = _mutate_orca(tmp_path, _mut)
    assert any("unknown research_hosts" in v for v in violations)


@pytest.mark.parametrize("bad_ports", [4002, False, 0.0, "0", None])
def test_orca_rejects_nonzero_or_bool_mac_broker_ports(tmp_path: Path, bad_ports: Any) -> None:
    def _mut(orca: dict[str, Any]) -> None:
        orca["topology"]["mac_broker_ports"] = bad_ports

    violations = _mutate_orca(tmp_path, _mut)
    assert any("topology.mac_broker_ports must be 0" in v for v in violations)


def test_orca_rejects_trading_without_gated_by(tmp_path: Path) -> None:
    def _mut(orca: dict[str, Any]) -> None:
        orca["lanes"][2].pop("gated_by", None)

    violations = _mutate_orca(tmp_path, _mut)
    assert any("TRADING requires gated_by" in v for v in violations)


@pytest.mark.parametrize("mode", ["missing", "empty", "duplicate_stage"])
def test_orca_rejects_missing_empty_or_duplicate_stage_dag(tmp_path: Path, mode: str) -> None:
    def _mut(orca: dict[str, Any]) -> None:
        if mode == "missing":
            orca["orchestration"].pop("dag", None)
        elif mode == "empty":
            orca["orchestration"]["dag"] = []
        else:
            orca["orchestration"]["dag"].append(
                {
                    "stage": orca["orchestration"]["dag"][0]["stage"],
                    "lanes": ["lane-1-literature-memory"],
                    "needs": [],
                }
            )

    violations = _mutate_orca(tmp_path, _mut)
    assert any("orchestration.dag" in v or "duplicate stage" in v.lower() for v in violations)


@pytest.mark.parametrize("lock_val", [None, ""])
def test_orca_enforces_fail_closed_skills_lock_when_omitted_or_absent(
    tmp_path: Path, lock_val: Any
) -> None:
    root = _copy_orca_workspace(tmp_path)
    (root / "UPSTREAM_SKILLS_LOCK.json").unlink()
    lanes_path = root / "convergence-lanes.yaml"
    orca = yaml.safe_load(lanes_path.read_text(encoding="utf-8"))
    if lock_val is None:
        orca.pop("upstream_skills_lock", None)
    else:
        orca["upstream_skills_lock"] = lock_val
    orca["lanes"][0]["skills"].append("hallucinated-skill")
    lanes_path.write_text(yaml.safe_dump(orca, sort_keys=False), encoding="utf-8")
    _, violations = load_and_validate_orca(root)
    assert any("upstream_skills_lock" in v for v in violations)


def test_orca_rejects_model_collusion_whitespace_cross_swap_and_unknown_agents(
    tmp_path: Path,
) -> None:
    # Same vendor different model
    v1 = _mutate_orca(
        tmp_path / "c1",
        lambda o: o["lanes"][0]["models"].__setitem__("reviewer", "claude:other-model"),
    )
    assert any("models.primary == models.reviewer" in v for v in v1)

    # Whitespace-padded model
    v2 = _mutate_orca(
        tmp_path / "c2",
        lambda o: o["lanes"][0]["models"].__setitem__(
            "reviewer", o["lanes"][0]["models"]["primary"] + "   "
        ),
    )
    assert any("models.primary == models.reviewer" in v for v in v2)

    # Cross-swapped models vs agent/review_agent
    def _swap(o: dict[str, Any]) -> None:
        o["lanes"][0]["models"]["primary"] = "opencode:m1"
        o["lanes"][0]["models"]["reviewer"] = "claude:m2"

    v3 = _mutate_orca(tmp_path / "c3", _swap)
    assert any("models.primary == models.reviewer" in v for v in v3)

    # Unknown agent prefixes in models.* and fallback (str & list)
    def _unk_str(o: dict[str, Any]) -> None:
        o["lanes"][0]["models"]["secondary"] = "ghost1:m1"
        o["lanes"][0]["models"]["fallback"] = "ghost2:m2"

    v4 = _mutate_orca(tmp_path / "c4", _unk_str)
    assert any("unknown agents" in v for v in v4)

    v5 = _mutate_orca(
        tmp_path / "c5",
        lambda o: o["lanes"][0]["models"].__setitem__(
            "fallback", ["antigravity:gemini-4-neon-xhigh", "ghost3:m3"]
        ),
    )
    assert any("unknown agents" in v for v in v5)

    # Missing primary / reviewer and colon-suffixed review_agent
    v6 = _mutate_orca(
        tmp_path / "c6",
        lambda o: o["lanes"][0]["models"].__setitem__("primary", ""),
    )
    assert any("models.primary == models.reviewer" in v for v in v6)
    v7 = _mutate_orca(
        tmp_path / "c7",
        lambda o: o["lanes"][0].__setitem__("review_agent", "claude:sub"),
    )
    assert any("agent == review_agent" in v for v in v7)


def test_orca_rejects_stage_vs_lane_dag_contradictions_and_multi_stage_lane(
    tmp_path: Path,
) -> None:
    def _rev(o: dict[str, Any]) -> None:
        dag = o["orchestration"]["dag"]
        dag[0]["needs"] = [dag[1]["stage"]]
        dag[1]["needs"] = []

    v_rev = _mutate_orca(tmp_path / "rev", _rev)
    assert any("contradicts produces_for" in v for v in v_rev)

    def _empty_needs(o: dict[str, Any]) -> None:
        for stg in o["orchestration"]["dag"]:
            stg["needs"] = []

    v_empty = _mutate_orca(tmp_path / "empty", _empty_needs)
    assert any("contradicts produces_for" in v for v in v_empty)

    def _multi_stage(o: dict[str, Any]) -> None:
        o["orchestration"]["dag"][1]["lanes"].append("lane-1-literature-memory")

    v_multi = _mutate_orca(tmp_path / "multi", _multi_stage)
    assert any("multiple stages" in v for v in v_multi)


def test_orca_handles_malformed_types_empty_hosts_missing_trigger_and_slug_overlaps(
    tmp_path: Path,
) -> None:
    v_lane = _mutate_orca(tmp_path / "t1", lambda o: o["lanes"].append("not-a-dict"))
    assert any("Non-dict lane" in v for v in v_lane)

    v_fw = _mutate_orca(
        tmp_path / "t2",
        lambda o: o["lanes"][0]["active_sota_frameworks"].append({"bad": "dict"}),
    )
    assert any("invalid active_sota" in v for v in v_fw)

    v_cf = _mutate_orca(
        tmp_path / "t3",
        lambda o: o["lanes"][0]["conditional_sota_frameworks"].append("not-a-dict"),
    )
    assert any("invalid conditional_sota" in v for v in v_cf)

    v_trig = _mutate_orca(
        tmp_path / "t4",
        lambda o: o["lanes"][0]["conditional_sota_frameworks"][0].__setitem__("trigger", ""),
    )
    assert any("invalid conditional_sota" in v for v in v_trig)

    v_hosts = _mutate_orca(
        tmp_path / "t5",
        lambda o: o["lanes"][0].__setitem__("research_hosts", []),
    )
    assert any("unknown research_hosts" in v for v in v_hosts)

    banned_slug = f"{'wan'}{'db'}/{'wan'}{'db'}"
    for idx, slug in enumerate((banned_slug, "microsoft/RD-Agent")):
        v_slug = _mutate_orca(
            tmp_path / f"slug{idx}",
            lambda o, s=slug: o["lanes"][0]["conditional_sota_frameworks"].append(
                {"framework": s, "plane": "P6", "trigger": "invalid"}
            ),
        )
        assert any("invalid conditional_sota" in v for v in v_slug)


def test_orca_supports_compose_tcp_udp_port_suffix() -> None:
    compose = yaml.safe_load((REPO_ROOT / "docker" / "compose.convergence.yml").read_text("utf-8"))
    compose["services"]["mlflow"]["ports"] = ["127.0.0.1:${CONVERGENCE_MLFLOW_PORT:-5000}:5000/tcp"]
    compose["services"]["optuna-dashboard"]["ports"] = [
        "127.0.0.1:${CONVERGENCE_OPTUNA_PORT:-8080}:8080/udp"
    ]
    summary, violations = load_and_validate_orca(REPO_ROOT, compose_cfg=compose)
    assert violations == []
    assert summary["lane_count"] == 4


@pytest.mark.parametrize(
    "slug_bypass",
    [
        f"{'wan'}{'db'}/{'wan'}{'db'}/",
        f"{'wan'}{'db'}/{'wan'}{'db'}.git",
        f"{'wan'}{'db'}/{'wan'}{'db'}.GIT",
        f"https://github.com/{'wan'}{'db'}/{'wan'}{'db'}.git",
        f"https://github.com/{'wan'}{'db'}/{'wan'}{'db'}/",
        f"https://github.com/{'wan'}{'db'}/{'wan'}{'db'}?tab=readme-ov-file",
        f"https://github.com/{'wan'}{'db'}/{'wan'}{'db'}#readme",
        f"https://github.com/{'wan'}{'db'}/{'wan'}{'db'}/tree/main",
        f"https://github.com/{'wan'}{'db'}/{'wan'}{'db'}/blob/main/README.md",
        f"https://github.com/{'wan'}{'db'}/{'wan'}{'db'}/releases/tag/v1.0",
        f"https://github.com/{'wan'}{'db'}/{'wan'}{'db'}.git?ref=main",
        "microsoft/RD-Agent/",
        "microsoft/RD-Agent.git",
        "https://github.com/microsoft/RD-Agent/tree/main",
    ],
)
def test_orca_rejects_conditional_sota_trailing_slash_and_git_bypasses(
    tmp_path: Path, slug_bypass: str
) -> None:
    violations = _mutate_orca(
        tmp_path,
        lambda o: o["lanes"][0]["conditional_sota_frameworks"].append(
            {"framework": slug_bypass, "plane": "P6", "trigger": "bypass probe"}
        ),
    )
    assert any("invalid conditional_sota" in v for v in violations)


@pytest.mark.parametrize(
    ("field", "bad_val"),
    [
        ("primary", "claude:"),
        ("primary", "claude"),
        ("secondary", "opencode:"),
        ("reviewer", "opencode:"),
        ("reviewer", "opencode"),
        ("fallback", ["antigravity:"]),
        ("fallback", "antigravity"),
    ],
)
def test_orca_rejects_malformed_models_missing_model_id(
    tmp_path: Path, field: str, bad_val: Any
) -> None:
    violations = _mutate_orca(
        tmp_path,
        lambda o: o["lanes"][0]["models"].__setitem__(field, bad_val),
    )
    assert any("malformed models.*" in v for v in violations)


def test_orca_rejects_empty_handoff_artifacts_missing_keys_and_unknown_stage_need(
    tmp_path: Path,
) -> None:
    v_ha = _mutate_orca(
        tmp_path / "ha",
        lambda o: o["lanes"][0].__setitem__("handoff_artifacts", []),
    )
    assert any("empty handoff_artifacts" in v for v in v_ha)

    v_miss = _mutate_orca(
        tmp_path / "miss",
        lambda o: o["lanes"][0].pop("handoff_gate", None),
    )
    assert any("missing keys" in v for v in v_miss)

    v_need = _mutate_orca(
        tmp_path / "need",
        lambda o: o["orchestration"]["dag"][1].__setitem__("needs", ["nonexistent-stage"]),
    )
    assert any("unknown need" in v for v in v_need)


def test_orca_fails_closed_on_malformed_yaml_compose_and_corrupt_skills_lock(
    tmp_path: Path,
) -> None:
    v_topo = _mutate_orca(
        tmp_path / "topo",
        lambda o: o.__setitem__("topology", "bad-string"),
    )
    assert any("topology.mac_broker_ports must be 0" in v for v in v_topo)

    root_list = _copy_orca_workspace(tmp_path / "list_orca")
    (root_list / "convergence-lanes.yaml").write_text("- item1\n", encoding="utf-8")
    _, v_list = load_and_validate_orca(root_list)
    assert any("Missing top-level topology" in v for v in v_list)

    root_comp = _copy_orca_workspace(tmp_path / "bad_comp")
    _, v_comp = load_and_validate_orca(root_comp, compose_cfg={"services": "bad-services"})
    assert any("unknown research_hosts" in v for v in v_comp)

    root_lock = _copy_orca_workspace(tmp_path / "bad_lock")
    (root_lock / "UPSTREAM_SKILLS_LOCK.json").write_text("{corrupt-json", encoding="utf-8")
    _, v_lock = load_and_validate_orca(root_lock)
    assert any("upstream_skills_lock" in v for v in v_lock)


def test_orca_yaml_rejects_unparsed_bloat_masked_archive_and_unpinned_model(
    tmp_path: Path,
) -> None:
    assert validate_orca_yaml_schema(REPO_ROOT) == []

    root = _copy_orca_workspace(tmp_path / "bloat")
    raw = yaml.safe_load((root / "orca.yaml").read_text(encoding="utf-8"))
    raw["lanes"] = []
    raw["scripts"]["dev"] = "echo unparsed"
    raw["scripts"]["archive"] = "rm -rf .venv || true"
    raw["setupAgentStartupPolicy"] = "bogus"
    (root / "orca.yaml").write_text(yaml.safe_dump(raw, sort_keys=False), encoding="utf-8")
    errs = validate_orca_yaml_schema(root)
    assert any("unparsed keys" in e for e in errs)
    assert any("unparsed scripts keys" in e for e in errs)
    assert any("|| true" in e for e in errs)
    assert any("setupAgentStartupPolicy" in e for e in errs)

    v_unpin = _mutate_orca(
        tmp_path / "unpin",
        lambda o: o["lanes"][0]["models"].__setitem__("fallback", ["antigravity:antigravity"]),
    )
    assert any("unpinned antigravity model" in v for v in v_unpin)


def test_orca_rejects_local_commit_sha_and_tampered_skill_file(tmp_path: Path) -> None:
    root = _copy_orca_workspace(tmp_path / "skills_tamper")
    lock_p = root / "UPSTREAM_SKILLS_LOCK.json"
    lock = json.loads(lock_p.read_text(encoding="utf-8"))
    lock["skills"][0]["commit_sha"] = "local"
    lock_p.write_text(json.dumps(lock), encoding="utf-8")
    _, v_sha = load_and_validate_orca(root)
    assert any("40-char hex" in v for v in v_sha)

    root2 = _copy_orca_workspace(tmp_path / "skills_hash")
    first_skill = json.loads((root2 / "UPSTREAM_SKILLS_LOCK.json").read_text("utf-8"))["skills"][0]
    (root2 / first_skill["source_rel_path"]).write_text("# tampered\n", encoding="utf-8")
    _, v_hash = load_and_validate_orca(root2)
    assert any("skill hash" in v for v in v_hash)


def test_orca_lanes_exact_pinned_models_and_skills_bijection() -> None:
    lanes_doc = yaml.safe_load((REPO_ROOT / "convergence-lanes.yaml").read_text(encoding="utf-8"))
    lock = json.loads((REPO_ROOT / "UPSTREAM_SKILLS_LOCK.json").read_text(encoding="utf-8"))
    locked_skills = {entry["skill"] for entry in lock["skills"]}
    disk_skills = {p.name for p in (REPO_ROOT / ".agents" / "skills").iterdir() if p.is_dir()}
    assert locked_skills == disk_skills
    assert len(locked_skills) == 4

    pinned = {aid: cfg["model"] for aid, cfg in lanes_doc["agents"].items()}
    assert pinned == {
        "claude": "claude-fable-5-2",
        "codex": "gpt-6.2-sol",
        "opencode": "anthropic/claude-opus-5-5",
        "antigravity": "gemini-4-neon-xhigh",
    }
    checked_refs = 0
    for lane in lanes_doc["lanes"]:
        assert len(lane["skills"]) == len(set(lane["skills"]))
        assert set(lane["skills"]).issubset(locked_skills)
        models = lane["models"]
        assert models["primary"].split(":", 1)[0] == lane["agent"]
        assert models["secondary"].split(":", 1)[0] == lane["secondary_agent"]
        assert models["reviewer"].split(":", 1)[0] == lane["review_agent"]
        for slot in ("primary", "secondary", "reviewer", "fallback"):
            val = models[slot]
            refs = [val] if isinstance(val, str) else list(val)
            for ref in refs:
                ag, mid = ref.split(":", 1)
                assert mid == pinned[ag], f"{lane['id']} models.{slot} drifted: {ref!r}"
                checked_refs += 1
    assert checked_refs == 16


def test_codex_and_claude_standard_normal_speed_defaults() -> None:
    codex_cfg = tomllib.loads((REPO_ROOT / ".codex" / "config.toml").read_text(encoding="utf-8"))
    assert codex_cfg["model"] == "gpt-6.2-sol"
    assert codex_cfg["model_reasoning_effort"] == "high"
    assert codex_cfg["service_tier"] == "default"
    assert codex_cfg["features"]["fast_mode"] is False

    agent_files = sorted((REPO_ROOT / ".codex" / "agents").glob("*.toml"))
    assert [p.name for p in agent_files] == [
        "research-architect.toml",
        "research-integrator.toml",
        "research-verifier.toml",
    ]
    for agent_path in agent_files:
        agent_cfg = tomllib.loads(agent_path.read_text(encoding="utf-8"))
        assert agent_cfg["model"] == "gpt-6.2-sol", agent_path.name
        assert agent_cfg["model_reasoning_effort"] == "high", agent_path.name
        assert agent_cfg.get("service_tier", "default") == "default", agent_path.name
        assert agent_cfg.get("features", {}).get("fast_mode", False) is False, agent_path.name

    claude_cfg = json.loads((REPO_ROOT / ".claude" / "settings.json").read_text(encoding="utf-8"))
    assert claude_cfg["fastMode"] is False
    assert "hooks" not in claude_cfg
    assert claude_cfg["teammateMode"] == "in-process"
    assert set(claude_cfg["enabledMcpjsonServers"]) == {"codebase-memory", "xerj"}

    lanes_doc = yaml.safe_load((REPO_ROOT / "convergence-lanes.yaml").read_text(encoding="utf-8"))
    assert lanes_doc["agents"]["codex"]["model"] == "gpt-6.2-sol"
    assert lanes_doc["agents"]["codex"]["reasoning_effort"] == "high"
    assert lanes_doc["agents"]["codex"]["service_tier"] == "default"
    assert lanes_doc["agents"]["antigravity"]["model"] == "gemini-4-neon-xhigh"
    assert lanes_doc["agents"]["antigravity"]["effort"] == "xhigh"

    tmpl_codex_path = REPO_ROOT / "templates" / "isolated_workspace" / ".codex" / "config.toml.tmpl"
    tmpl_codex = tomllib.loads(tmpl_codex_path.read_text(encoding="utf-8"))
    assert tmpl_codex["model"] == "gpt-6.2-sol"
    assert tmpl_codex["model_reasoning_effort"] == "high"
    assert tmpl_codex["service_tier"] == "default"
    assert tmpl_codex["features"]["fast_mode"] is False

    tmpl_claude_path = (
        REPO_ROOT / "templates" / "isolated_workspace" / ".claude" / "settings.json.tmpl"
    )
    tmpl_claude = json.loads(tmpl_claude_path.read_text(encoding="utf-8"))
    assert tmpl_claude["fastMode"] is False
    assert "hooks" not in tmpl_claude
