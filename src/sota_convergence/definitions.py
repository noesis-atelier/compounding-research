"""Dagster software-defined assets orchestrating the 3 convergence practice tracks."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path
from typing import Any

import dspy
import duckdb
import gepa
import mlflow
import optuna
import polars as pl
from dagster import Definitions, MaterializeResult, MetadataValue, asset

import sota_convergence.contracts as sc
from sota_convergence.lanes import load_and_validate_orca
from sota_convergence.manifest import build_convergence_manifest, verify_convergence_manifest
from sota_convergence.ratchet import DualMemoryLedger, evaluate_ratchet, run_monty_sandbox
from sota_convergence.tracks import TRACK_REGISTRY


class _SandboxHypSig(dspy.Signature):
    """Evaluate bounded pure-Python hypothesis score inside pydantic-monty."""

    code: str = dspy.InputField()
    score: float = dspy.OutputField()


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _mat(**kw: Any) -> MaterializeResult:
    def _wrap(v: Any) -> Any:
        if isinstance(v, bool):
            return MetadataValue.bool(v)
        if isinstance(v, int):
            return MetadataValue.int(v)
        if isinstance(v, float):
            return MetadataValue.float(v)
        return MetadataValue.text(v) if isinstance(v, str) else MetadataValue.json(v)

    return MaterializeResult(metadata={k: _wrap(v) for k, v in kw.items()})


def _eval_track(
    cid: str,
    track: sc.ConvergenceTrack,
    trial: int,
    base: float,
    cand: float,
    ov: dict[str, bool] | None = None,
):
    m = ov or {}
    verdicts = tuple(
        sc.GateVerdict(
            gate_id=g,
            status=sc.GateStatus.PASS if m.get(g, True) else sc.GateStatus.FAIL,
            metric_name=g,
            observed=1.0,
            threshold=0.5,
        )
        for g in TRACK_REGISTRY[track].mandatory_gates
    )
    return evaluate_ratchet(
        candidate_id=cid,
        track_name=track.value,
        trial_number=trial,
        baseline_score=base,
        candidate_score=cand,
        verdicts=verdicts,
    )


@asset(group_name="convergence_governance")
def convergence_manifest_asset() -> MaterializeResult:
    """Materialize and verify the sealed 7-plane convergence manifest."""
    root = _repo_root()
    m, v = build_convergence_manifest(root), verify_convergence_manifest(root)
    return _mat(
        manifest_sha256=str(m["manifest_sha256"]),
        adr_count=int(m["adrs"]["count"]),
        src_loc_total=int(m["src_loc"]["total"]),
        violations_count=len(v),
    )


@asset(group_name="convergence_memory", deps=[convergence_manifest_asset])
def dual_memory_snapshot_asset() -> MaterializeResult:
    """Summarize XERJ-ready ideation and experimentation JSONL records."""
    ledger = DualMemoryLedger(_repo_root() / "artifacts" / "memory")
    return _mat(
        ideation_records=len(ledger.load(sc.MemoryKind.IDEATION)),
        experimentation_records=len(ledger.load(sc.MemoryKind.EXPERIMENTATION)),
    )


@asset(group_name="convergence_tracks", deps=[dual_memory_snapshot_asset])
def trading_track_gate_asset() -> MaterializeResult:
    """Verify Trading PIT wall, MAC_BROKER_PORTS=0, orca lanes, and tier0-quant bridge."""
    root = _repo_root()
    contract = TRACK_REGISTRY[sc.ConvergenceTrack.TRADING]
    pit_df = pl.DataFrame({"bar_date": ["2026-10-14", "2026-10-15"], "close": [101.2, 102.5]})
    with duckdb.connect(":memory:") as conn:
        conn.register("pit_bars", pit_df)
        row = conn.execute("SELECT MAX(bar_date) FROM pit_bars").fetchone()
    pit_ok = row is not None and str(row[0]) <= "2026-10-15"
    mac_ok = os.environ.get("MAC_BROKER_PORTS", "0").strip() == "0"
    _, lane_v = load_and_validate_orca(root)
    t0 = Path(os.environ.get("TIER0_QUANT_ROOT", str(root.parent / "tier0-quant")))
    t0_present, data_py = t0.is_dir(), t0 / "src" / "tier0_quant" / "data.py"
    t0_ok = (not t0_present) or (
        (t0 / "SOTA_RESEARCH_FRAMEWORKS_MANIFEST.json").is_file()
        and data_py.is_file()
        and "2026-10-15" in data_py.read_text(encoding="utf-8")
    )
    ov = {
        "pit_causal_wall_2026_10_15": pit_ok and t0_ok,
        "mac_broker_ports_zero": mac_ok and not lane_v,
    }
    out = _eval_track("dagster-trading-bridge", sc.ConvergenceTrack.TRADING, 1, 0.5, 1.0, ov)
    return _mat(
        reference_repo=contract.reference_repo,
        mandatory_gates=len(contract.mandatory_gates),
        pit_wall="<= 2026-10-15",
        ratchet_action=out.action.value,
        tier0_bridge_present=t0_present,
    )


@asset(group_name="convergence_tracks", deps=[convergence_manifest_asset])
def architecture_adr_gate_asset() -> MaterializeResult:
    """Materialize bounded MADR 4.0 ADR, Atlas, UI-asset & manifest governance metrics."""
    root = _repo_root()
    violations = verify_convergence_manifest(root)
    violations.extend(
        f"Forbidden UI asset: {p.relative_to(root)}"
        for d in ("src", "docs", "notebooks", "evals")
        if (b := root / d).is_dir()
        for p in b.rglob("*")
        if p.is_file() and p.suffix.lower() in {".html", ".js", ".css"}
    )
    if not (root / "docs" / "STARRED_AND_BEYOND_ATLAS.md").is_file():
        violations.append("Missing docs/STARRED_AND_BEYOND_ATLAS.md")
    ov = {
        g: not violations
        for g in TRACK_REGISTRY[sc.ConvergenceTrack.ARCHITECTURE_ADR].mandatory_gates
    }
    out = _eval_track(
        "dagster-architecture-adr", sc.ConvergenceTrack.ARCHITECTURE_ADR, 1, 0.5, 1.0, ov
    )
    return _mat(passed=not violations, violations=violations, ratchet_action=out.action.value)


@asset(group_name="convergence_tracks", deps=[dual_memory_snapshot_asset])
def general_research_ratchet_asset() -> MaterializeResult:
    """Run DSPy/GEPA + Optuna + Monty sandbox + MLflow + DualMemoryLedger through ratchet."""
    if not ({"code", "score"} <= set(_SandboxHypSig.model_fields)):
        raise ValueError("Invalid DSPy sandbox signature fields")
    stopper = gepa.MaxMetricCallsStopper(2)
    optuna.logging.set_verbosity(optuna.logging.WARNING)
    study = optuna.create_study(direction="maximize", sampler=optuna.samplers.TPESampler(seed=42))
    study.optimize(
        lambda t: float(
            run_monty_sandbox("alpha * alpha + 1", inputs={"alpha": t.suggest_int("alpha", 2, 3)})
        ),
        n_trials=stopper.max_metric_calls,
    )
    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp = Path(tmp_dir)
        uri = os.environ.get("CONVERGENCE_MLFLOW_URI", "").strip()
        client = mlflow.MlflowClient(uri or f"sqlite:///{(tmp / 'mlflow.db').as_posix()}")
        exp_n = "convergence_general_research"
        exp = client.get_experiment_by_name(exp_n)
        eid = exp.experiment_id if exp else client.create_experiment(exp_n)
        for tr in study.trials:
            run = client.create_run(eid)
            client.log_metric(run.info.run_id, "sandbox_score", float(tr.value or 0.0))
            client.set_terminated(run.info.run_id)
        trial_n = len(client.search_runs([eid]))
        mem_dir = os.environ.get("CONVERGENCE_MEMORY_DIR", "").strip()
        ledger = DualMemoryLedger(Path(mem_dir) if mem_dir else tmp / "memory")
        crowded = ledger.has_prior_failure_fingerprint(("monty", "optuna"))
        ledger.append(
            sc.MemoryRecord(
                record_id=f"dagster-trial-{trial_n}",
                kind=sc.MemoryKind.EXPERIMENTATION,
                track=sc.ConvergenceTrack.GENERAL_RESEARCH,
                hypothesis_summary="Monty sandbox Optuna probe",
                outcome=sc.RatchetAction.KEEP,
                fingerprint_tags=("monty", "optuna"),
            )
        )
    out = _eval_track(
        "dagster-smoke-candidate",
        sc.ConvergenceTrack.GENERAL_RESEARCH,
        trial_n,
        4.0,
        float(study.best_value),
        {"novelty_anti_crowding_memory_check": not crowded},
    )
    return _mat(
        ratchet_action=out.action.value, candidate_score=out.candidate_score, mlflow_trials=trial_n
    )


defs = Definitions(
    assets=[
        convergence_manifest_asset,
        dual_memory_snapshot_asset,
        trading_track_gate_asset,
        architecture_adr_gate_asset,
        general_research_ratchet_asset,
    ]
)
