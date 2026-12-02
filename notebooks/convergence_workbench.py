import marimo

__generated_with = "0.26.0"
app = marimo.App(width="medium")


@app.cell
def _():
    import re
    from pathlib import Path

    import duckdb
    import marimo as mo
    import polars as pl
    import yaml

    from sota_convergence.lanes import load_and_validate_orca
    from sota_convergence.manifest import build_convergence_manifest, verify_convergence_manifest
    from sota_convergence.ratchet import run_monty_sandbox
    from sota_convergence.tracks import TRACK_REGISTRY

    return (
        Path,
        TRACK_REGISTRY,
        build_convergence_manifest,
        duckdb,
        load_and_validate_orca,
        mo,
        pl,
        re,
        run_monty_sandbox,
        verify_convergence_manifest,
        yaml,
    )


@app.cell
def _(Path, build_convergence_manifest, mo, pl, verify_convergence_manifest):
    repo_root = Path(__file__).resolve().parents[1]
    manifest = build_convergence_manifest(repo_root)
    violations = verify_convergence_manifest(repo_root)

    plane_rows = [
        {
            "plane": pid,
            "name": entry["name"],
            "winners": ", ".join(entry["winners"]),
            "rejected": ", ".join(entry["rejected_overlaps"]),
        }
        for pid, entry in manifest["planes"].items()
    ]
    planes_df = pl.DataFrame(plane_rows)

    mo.vstack(
        [
            mo.md("# SOTA Research Convergence Workbench (7 Planes x 3 Tracks)"),
            mo.md(
                f"**Manifest SHA-256:** `{manifest['manifest_sha256']}` | "
                f"**ADRs:** `{manifest['adrs']['count']}` | "
                f"**Src LOC:** `{manifest['src_loc']['total']}` | "
                f"**Violations:** `{len(violations)}`"
            ),
            mo.ui.table(planes_df),
        ]
    )
    return manifest, planes_df, repo_root, violations


@app.cell
def _(TRACK_REGISTRY, mo, pl):
    track_rows = [
        {
            "track": contract.track.value,
            "title": contract.title,
            "reference_repo": contract.reference_repo,
            "gates": len(contract.mandatory_gates),
            "invariants": " | ".join(contract.fail_closed_invariants),
        }
        for contract in TRACK_REGISTRY.values()
    ]
    mo.vstack([mo.md("## Practice Track Contracts"), mo.ui.table(pl.DataFrame(track_rows))])
    return (track_rows,)


@app.cell
def _(load_and_validate_orca, mo, pl, re, repo_root, yaml):
    lane_summary, lane_violations = load_and_validate_orca(repo_root)
    lanes_cfg = (
        yaml.safe_load((repo_root / "convergence-lanes.yaml").read_text(encoding="utf-8")) or {}
    )
    lane_rows = [
        {
            "id": ln["id"],
            "track": ln["track"],
            "agent": ln["agent"],
            "review_agent": ln["review_agent"],
            "handoff_gate": ln["handoff_gate"],
            "produces_for": ", ".join(ln.get("produces_for", [])),
            "research_hosts": ", ".join(ln.get("research_hosts", [])),
        }
        for ln in lanes_cfg.get("lanes", [])
    ]
    lanes_df = pl.DataFrame(lane_rows)

    atlas_text = (repo_root / "docs" / "STARRED_AND_BEYOND_ATLAS.md").read_text(encoding="utf-8")
    census_rows = [
        {"bucket": m.group(1), "count": int(m.group(2))}
        for line in atlas_text.splitlines()
        if (m := re.match(r"^\|\s*\*\*`([A-Z0-9_]+)`\*\*\s*\|\s*`(\d+)`\s*\|", line.strip()))
    ]
    atlas_census_df = pl.DataFrame(census_rows)
    topo = ", ".join(lane_summary["topological_order"])
    mo.vstack(
        [
            mo.md(
                f"## Multi-Model Orca Lanes & Atlas Census "
                f"(DAG: `{topo}` | violations: `{len(lane_violations)}`)"
            ),
            mo.ui.table(lanes_df),
            mo.ui.table(atlas_census_df),
        ]
    )
    return atlas_census_df, lane_summary, lane_violations, lanes_df


@app.cell
def _(re, repo_root):
    # Accepted manifests: artifacts/receipts/<sha256>/verdict.json (git-ignored; absent means zero).
    verdict_files = sorted(
        p
        for p in (repo_root / "artifacts" / "receipts").glob("*/verdict.json")
        if re.fullmatch(r"[0-9a-f]{64}", p.parent.name) and p.is_file() and p.read_bytes().strip()
    )
    return (verdict_files,)


@app.cell
def _(duckdb, mo, pl, verdict_files):
    plural = "" if len(verdict_files) == 1 else "s"
    receipts_view = [
        mo.md("## Backtest Receipts (producer-attested)"),
        mo.md(f"**{len(verdict_files)} admission-grade manifest{plural}.**"),
    ]
    if verdict_files:
        verdicts = duckdb.execute(
            "SELECT * FROM read_json_auto(?, union_by_name=true)",
            [[p.as_posix() for p in verdict_files]],
        )
        verdict_cols = [col[0] for col in verdicts.description or []]
        receipts_df = pl.DataFrame(
            verdicts.fetchall(), schema=verdict_cols, orient="row", infer_schema_length=None
        )
        receipts_view.append(mo.ui.table(receipts_df))
    else:
        receipts_df = pl.DataFrame()
        receipts_view.append(
            mo.md(
                "No trading result exists yet. Accepted manifests will be listed here, one row "
                "per cell, trigger time frame and cost tier, with the observed value, the "
                "effective threshold, its source and the status."
            )
        )
    mo.vstack(receipts_view)
    return (receipts_df,)


@app.cell
def _(duckdb, mo, pl, repo_root, run_monty_sandbox, verdict_files):
    schema = ["record_id", "kind", "track", "outcome", "cluster", "summary"]
    memory_files = sorted(
        p
        for p in (repo_root / "artifacts" / "memory").glob("*.jsonl")
        if p.is_file() and any(line.strip() for line in p.read_text(encoding="utf-8").splitlines())
    )
    if memory_files:
        rows = duckdb.execute(
            "SELECT record_id, kind, track, outcome, "
            "correlation_cluster AS cluster, hypothesis_summary AS summary "
            "FROM read_json_auto(?, union_by_name=true)",
            [[p.as_posix() for p in memory_files]],
        ).fetchall()
    else:
        rows = []
    mem_df = pl.DataFrame(rows, schema=schema, orient="row")
    mem_note = "**0 dual-memory records.**" + (
        "" if verdict_files else " No admission-grade manifest and no trading result yet."
    )

    sandbox_probe = run_monty_sandbox("sum(v * v for v in xs)", inputs={"xs": [2, 3, 4]})
    heading = (
        f"## Dual Persistent Memory (DuckDB/Polars) & Monty Probe (`sum(xs^2) = {sandbox_probe}`)"
    )
    mo.vstack([mo.md(heading), mo.ui.table(mem_df) if rows else mo.md(mem_note)])
    return mem_df, sandbox_probe


if __name__ == "__main__":
    app.run()
