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
def _(Path, mo, repo_root):
    import os
    import sys

    # Direct notebook scripts and the Marimo host both use this checkout's verifier.
    if str(repo_root) not in sys.path:
        sys.path.insert(0, str(repo_root))
    from scripts.backtest_receipt_store import load_verified_receipts

    _dir = Path(os.getenv("COMPOUNDING_RECEIPTS_DIR") or repo_root / "artifacts/backtest_receipts")
    _store = load_verified_receipts(_dir)
    _view = [
        mo.md("## Verified Backtest Receipts (ADR-0011)"),
        mo.callout(
            "This view checks the schema and internal consistency of paired S3 verdicts from a "
            "trusted local writer. S3 records the source digests. This view does not re-hash the "
            "manifests or independently confirm the cell roster. ADR-0011 defers signatures."
        ),
    ]
    if _store["rows"]:
        _view.append(mo.ui.table(_store["rows"]))
    elif not _store["rejected"]:
        _view.append(
            mo.callout(
                "This workbench has verified no trading backtest result. "
                "No paired ADR-0011 receipts from the manifest verifier are present."
            )
        )
    if _store["rejected"]:
        _warnings = [f"{r['receipt_file']} — {r['reason']}" for r in _store["rejected"]]
        _view.append(
            mo.callout(
                mo.vstack([mo.md("**Rejected receipts**"), mo.plain_text("\n".join(_warnings))]),
                kind="warn",
            )
        )
    mo.vstack(_view)
    return


@app.cell
def _(duckdb, mo, pl, repo_root, run_monty_sandbox):
    schema = ["record_id", "kind", "track", "outcome", "cluster", "summary"]
    memory_files = []
    for p in sorted((repo_root / "artifacts" / "memory").glob("*.jsonl")):
        if not p.is_symlink() and p.is_file():
            with p.open(encoding="utf-8") as fh:
                if any(line.strip() for line in fh):
                    memory_files.append(p)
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
    provenance_note = (
        "Ledger rows record campaign history and recorded campaign actions only; "
        "they do not establish an admitted trading backtest result."
    )

    sandbox_probe = run_monty_sandbox("sum(v * v for v in xs)", inputs={"xs": [2, 3, 4]})
    heading = (
        f"## Dual Persistent Memory (DuckDB/Polars) & Monty Probe (`sum(xs^2) = {sandbox_probe}`)"
    )
    memory_body = mo.ui.table(mem_df) if rows else mo.md("**0 dual-memory records.**")
    mo.vstack([mo.md(heading), mo.md(provenance_note), memory_body])
    return mem_df, sandbox_probe


if __name__ == "__main__":
    app.run()
