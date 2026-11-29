"""Orca 1.4.280 lifecycle schema & convergence-lanes.yaml DAG/skill/host validator."""

import hashlib
import json
import re
import tomllib
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import yaml

from sota_convergence.tracks import TRACK_REGISTRY

_PORT_RE = re.compile(r":(?:\$\{[A-Z0-9_]+:-)?(\d+)\}?:(\d+)(?:/(?:tcp|udp))?$")
_SHA40 = re.compile(r"^[0-9a-f]{40}$")
_ORCA_TOP = {"setupAgentStartupPolicy", "scripts", "worktree", "issueCommand", "environmentRecipes"}
_R1 = "id title track engine consumes_from produces_for agent handoff_gate secondary_agent "
_R2 = "review_agent author_chain review_chain models skills lane_rule active_sota_frameworks "
_REQ = (_R1 + _R2 + "conditional_sota_frameworks research_hosts handoff_artifacts").split()
_TRACKS = {t.value: TRACK_REGISTRY[t].mandatory_gates for t in TRACK_REGISTRY}


def validate_orca_yaml_schema(repo_root: Path) -> list[str]:
    """Ensure orca.yaml uses only Orca 1.4.280 upstream-parsed lifecycle keys."""
    try:
        raw = yaml.safe_load((repo_root / "orca.yaml").read_text("utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        return [f"orca.yaml unreadable: {exc}"]
    if not isinstance(raw, dict) or not raw:
        return ["orca.yaml must be a non-empty mapping"]
    errs = [f"orca.yaml unparsed keys: {x}"] if (x := sorted(set(raw) - _ORCA_TOP)) else []
    if (pol := raw.get("setupAgentStartupPolicy")) not in {"wait-for-setup", "start-immediately"}:
        errs.append(f"orca.yaml invalid setupAgentStartupPolicy: {pol!r}")
    if not isinstance(sc := raw.get("scripts"), dict) or not sc:
        return [*errs, "orca.yaml missing scripts mapping"]
    if extra_s := sorted(set(sc) - {"setup", "archive"}):
        errs.append(f"orca.yaml unparsed scripts keys: {extra_s}")
    errs.extend(
        f"orca.yaml missing non-empty scripts.{k}"
        for k in ("setup", "archive")
        if not isinstance(sc.get(k), str) or not str(sc.get(k)).strip()
    )
    if "|| true" in str(sc.get("archive", "")):
        errs.append("orca.yaml scripts.archive must not mask errors with '|| true'")
    return errs


def load_and_validate_orca(
    repo_root: Path,
    upstream_cfg: dict[str, Any] | None = None,
    compose_cfg: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], list[str]]:
    def s(v: Any, m: int = 0) -> str:
        t = v.strip() if isinstance(v, str) else ""
        if m == 2:
            return re.sub(r"\.git$|[-_]", "", t, flags=re.I).lower()
        return t.split(":")[0].strip() if m else t

    def lst(d: Any, k: str) -> list[Any]:
        return x if isinstance(d, dict) and isinstance(x := d.get(k), list) else []

    def ld(rel: str, fn: Any = yaml.safe_load) -> dict[str, Any]:
        try:
            return d if isinstance(d := fn((repo_root / rel).read_text()), dict) else {}
        except (OSError, ValueError, yaml.YAMLError):
            return {}

    def bad_c(c: Any) -> bool:
        ok = isinstance(c, dict) and s(c.get("trigger")) and s(c.get("plane")) in p_cfg
        segs = urlsplit(fc := s(c.get("framework")) if ok else "").path.strip("/").split("/")
        return not fc or s(segs[1] if "://" in fc and len(segs) >= 2 else segs[-1], 2) in rej_l

    def e(lid: str, bad: Any, msg: str) -> None:
        v.append(f"{lid}: {msg}") if bad else None

    def kahn(nodes: list[str], adj: dict[str, list[str]]) -> tuple[Any, ...]:
        indeg = {n: sum(ds.count(n) for ds in adj.values()) for n in nodes}
        anc, out = {n: set[str]() for n in nodes}, [n for n in nodes if not indeg[n]]
        for cur in out:
            for nxt in adj.get(cur, []):
                anc[nxt], indeg[nxt] = anc[nxt] | anc[cur] | {cur}, indeg[nxt] - 1
                out.append(nxt) if not indeg[nxt] else None
        return out, [n for n in nodes if n not in set(out)], anc

    v, cfg = validate_orca_yaml_schema(repo_root), ld("convergence-lanes.yaml")
    up = upstream_cfg or ld("upstream-map.toml", tomllib.loads)
    comp = ld("docker/compose.convergence.yml") if compose_cfg is None else compose_cfg
    top = ("topology", "agents", "runtime_resilience", "orchestration", "lanes")
    v.extend(f"Missing top-level {k}" for k in top if not cfg.get(k))
    mbp = topo.get("mac_broker_ports") if isinstance(topo := cfg.get("topology"), dict) else None
    if isinstance(mbp, bool) or not isinstance(mbp, int) or mbp != 0:
        v.append("topology.mac_broker_ports must be 0")
    sk_d = ld(s(cfg.get("upstream_skills_lock")) or "UPSTREAM_SKILLS_LOCK.json", json.loads)
    locked: set[str] = set()
    for ent in lst(sk_d, "skills"):
        if not isinstance(ent, dict) or not (sn := s(ent.get("skill"))):
            continue
        locked.add(sn)
        rp, sha = s(ent.get("source_rel_path")), s(ent.get("skill_sha256"))
        e(sn, not _SHA40.fullmatch(s(ent.get("commit_sha"))), "commit_sha must be 40-char hex")
        sp = (repo_root / rp) if rp else (repo_root / ".agents/skills" / sn / "SKILL.md")
        e(sn, not sp.is_file() or hashlib.sha256(sp.read_bytes()).hexdigest() != sha, "skill hash")
    v.extend([] if locked else ["Missing or empty upstream_skills_lock"])
    p_cfg = up.get("planes", {})
    rej = {r for p in p_cfg.values() for r in p.get("rejected_overlaps", [])}
    ok_w = {w for p in p_cfg.values() for w in p.get("winners", [])} - rej
    rej_l = {s(r, 2) for r in rej}
    svcs = raw_s if isinstance(raw_s := comp.get("services"), dict) else {}
    ports = ((sn, p) for sn, c in svcs.items() for p in lst(c, "ports"))
    hosts = {f"{sn}:{m.group(1)}" for sn, p in ports if (m := _PORT_RE.search(str(p)))}
    agents = set(ag) if isinstance(ag := cfg.get("agents"), dict) else set()
    v.extend(f"Non-dict lane {x!r}" for x in lst(cfg, "lanes") if not isinstance(x, dict))
    by_id, adj = dict[str, dict[str, Any]](), dict[str, list[str]]()
    for ln in [x for x in lst(cfg, "lanes") if isinstance(x, dict)]:
        v.append(f"Duplicate lane id {lid!r}") if (lid := str(ln.get("id", ""))) in by_id else None
        by_id[lid] = ln
        if miss := [k for k in _REQ if k not in ln]:
            v.append(f"{lid}: missing keys {miss}")
            continue
        ac, rc, sk = lst(ln, "author_chain"), lst(ln, "review_chain"), lst(ln, "skills")
        fw, rh = lst(ln, "active_sota_frameworks"), lst(ln, "research_hosts")
        m = ln["models"] if isinstance(ln["models"], dict) else {}
        pm, sm, rm, f_ = m.get("primary"), m.get("secondary"), m.get("reviewer"), m.get("fallback")
        fb = [f_] if isinstance(f_, str) else f_ if isinstance(f_, list) else []
        cf, ms = ln["conditional_sota_frameworks"], (pm, sm, rm, *fb)
        refs = [ln["agent"], ln["secondary_agent"], ln["review_agent"], *ac, *rc, *ms]
        pa, ra, pma, rma = (s(x, 1) for x in (ln["agent"], ln["review_agent"], pm, rm))
        e(lid, (gates := _TRACKS.get(str(ln["track"]))) is None, f"invalid track {ln['track']!r}")
        e(lid, not pa or pa == ra, f"agent == review_agent ({ln['agent']})")
        e(lid, any(s(r, 1) not in agents for r in refs), f"unknown agents {refs}")
        e(lid, not ac or not rc or s(ac[0], 1) != pa or s(rc[0], 1) != ra, "same chain[0] mismatch")
        e(lid, pma == rma or pma != pa or rma != ra, "models.primary == models.reviewer")
        e(lid, any(not s(x).partition(":")[2].strip() for x in ms), "malformed models.*")
        e(lid, any(s(x) == "antigravity:antigravity" for x in ms), "unpinned antigravity model")
        e(lid, not fb or any(not s(x) for x in fb), "empty models.fallback")
        e(lid, not (r := s(ln["lane_rule"])) or not (repo_root / r).is_file(), "missing lane_rule")
        e(lid, not sk or not {s(x) for x in sk} <= locked, f"invalid skills {sk}")
        e(lid, not fw or any(str(x) not in ok_w for x in fw), f"invalid active_sota {fw}")
        e(lid, not isinstance(cf, list) or any(bad_c(c) for c in cf), "invalid conditional_sota")
        e(lid, not lst(ln, "handoff_artifacts"), "empty handoff_artifacts")
        e(lid, gates is not None and s(ln["handoff_gate"]) not in gates, "invalid handoff_gate")
        e(lid, ln["track"] == "TRADING" and not s(ln.get("gated_by")), "TRADING requires gated_by")
        e(lid, not rh or any(str(h) not in hosts for h in rh), f"unknown research_hosts {rh}")
    for k, ln in by_id.items():
        adj[k] = [d for d in lst(ln, "produces_for") if isinstance(d, str) and d in by_id]
        for f, inv in (("produces_for", "consumes_from"), ("consumes_from", "produces_for")):
            for p in lst(ln, f):
                if not isinstance(p, str) or p not in by_id or k not in lst(by_id[p], inv):
                    v.append(f"Asymmetric or unknown {f} {k}<->{p}")
    topo_lanes, lane_cyc, _ = kahn(list(by_id), adj)
    stages, seen_s, stage_of = lst(cfg.get("orchestration"), "dag"), {}, dict[str, str]()
    v.extend([] if stages else ["orchestration.dag missing or empty"])
    for stg in stages:
        if not isinstance(stg, dict) or not (sn := s(stg.get("stage"))) or sn in seen_s:
            v.append(f"Invalid or duplicate stage {stg!r}")
            continue
        seen_s[sn] = stg
        v.extend(f"Lane {x!r} in multiple stages" for x in lst(stg, "lanes") if str(x) in stage_of)
        stage_of.update({str(x): sn for x in lst(stg, "lanes")})
    s_adj = {n: [sn for sn, stg in seen_s.items() if n in lst(stg, "needs")] for n in seen_s}
    for sn, r in [(k, x) for k, stg in seen_s.items() for x in lst(stg, "needs")]:
        e(f"Stage {sn}", not isinstance(r, str) or r not in s_adj, f"unknown need {r!r}")
    e("orchestration.dag", d := sorted(set(by_id) ^ set(stage_of)), f"mismatched lanes: {d}")
    topo_stages, stg_cyc, anc = kahn(list(seen_s), s_adj)
    for src, d in [(x, y) for x, ds in ([] if stg_cyc else adj.items()) for y in ds]:
        if (a := stage_of.get(src)) and (b := stage_of.get(d)) and a != b and a not in anc[b]:
            v.append(f"Stage DAG {a}->{b} contradicts produces_for {src}->{d}")
    v.extend(f"Cycle in {k} DAG: {c}" for k, c in (("lane", lane_cyc), ("stage", stg_cyc)) if c)
    out = {"lane_ids": list(by_id), "lane_count": len(by_id)}
    return {**out, "topological_order": topo_lanes, "stage_order": topo_stages}, v
