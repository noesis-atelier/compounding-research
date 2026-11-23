import marimo

__generated_with = "0.25.2"
app = marimo.App(width="medium")


@app.cell
def _():
    from pathlib import Path

    import marimo as mo
    import polars as pl

    from sota_convergence.contracts import MemoryKind
    from sota_convergence.manifest import build_convergence_manifest, verify_convergence_manifest
    from sota_convergence.ratchet import DualMemoryLedger, run_monty_sandbox
    from sota_convergence.tracks import TRACK_REGISTRY

    return (
        DualMemoryLedger,
        MemoryKind,
        Path,
        TRACK_REGISTRY,
        build_convergence_manifest,
        mo,
        pl,
        run_monty_sandbox,
        verify_convergence_manifest,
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
    return (repo_root,)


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
    return


@app.cell
def _(DualMemoryLedger, MemoryKind, mo, pl, repo_root, run_monty_sandbox):
    ledger = DualMemoryLedger(repo_root / "artifacts" / "memory")
    records = ledger.load()
    mem_rows = [
        {
            "record_id": rec.record_id,
            "kind": rec.kind.value,
            "track": rec.track.value,
            "outcome": rec.outcome.value,
            "cluster": rec.correlation_cluster,
            "summary": rec.hypothesis_summary,
        }
        for rec in records
    ]
    if not mem_rows:
        mem_rows = [
            {
                "record_id": "none",
                "kind": MemoryKind.IDEATION.value,
                "track": "GENERAL_RESEARCH",
                "outcome": "KEEP",
                "cluster": "empty",
                "summary": "No dual-memory records materialized yet.",
            }
        ]

    sandbox_probe = run_monty_sandbox("sum(v * v for v in xs)", inputs={"xs": [2, 3, 4]})
    heading = f"## Dual Persistent Memory & Monty Probe (`sum(xs^2) = {sandbox_probe}`)"
    mo.vstack([mo.md(heading), mo.ui.table(pl.DataFrame(mem_rows))])
    return


if __name__ == "__main__":
    app.run()
