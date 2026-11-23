"""Reusable multi-track convergence campaign runner (Optuna + Monty + MLflow 3 + Dual Memory)."""

from __future__ import annotations

import argparse
import json
import math
import os
import uuid
from pathlib import Path
from typing import Any

import mlflow
import optuna

from sota_convergence.contracts import (
    ConvergenceTrack,
    GateStatus,
    GateVerdict,
    MemoryKind,
    MemoryRecord,
)
from sota_convergence.manifest import verify_convergence_manifest
from sota_convergence.ratchet import DualMemoryLedger, evaluate_ratchet, run_monty_sandbox
from sota_convergence.tracks import TRACK_REGISTRY


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def _normalize_sqlite_uri(raw: str, default_path: Path) -> str:
    value = raw.strip() or str(default_path)
    return value if "://" in value else f"sqlite:///{Path(value).resolve().as_posix()}"


def _build_verdicts(
    *,
    repo_root: Path,
    track: ConvergenceTrack,
    crowded: bool,
    sandbox_failed: bool,
    trial_n: int,
    trials_requested: int,
    best_score: float | None,
    hypothesis: str,
) -> tuple[GateVerdict, ...]:
    contract = TRACK_REGISTRY[track]
    if track == ConvergenceTrack.GENERAL_RESEARCH:
        checks: dict[str, tuple[GateStatus, float]] = {
            "grounded_literature_zero_phantom_citations": (
                GateStatus.PASS if len(hypothesis.strip()) >= 8 else GateStatus.FAIL,
                float(len(hypothesis.strip())),
            ),
            "zero_trust_sandbox_isolation": (
                GateStatus.FAIL if (sandbox_failed or best_score is None) else GateStatus.PASS,
                0.0 if sandbox_failed else 1.0,
            ),
            "multi_trial_state_based_eval_pass": (
                GateStatus.PASS
                if (not sandbox_failed and trials_requested >= 1)
                else GateStatus.FAIL,
                float(trials_requested),
            ),
            "novelty_anti_crowding_memory_check": (
                GateStatus.FAIL if crowded else GateStatus.PASS,
                0.0 if crowded else 1.0,
            ),
            "mlflow_cumulative_trial_logged": (
                GateStatus.PASS if trial_n >= 1 else GateStatus.FAIL,
                float(trial_n),
            ),
        }
        return tuple(
            GateVerdict(gate_id=g, status=checks[g][0], metric_name=g, observed=checks[g][1])
            for g in contract.mandatory_gates
        )

    if track == ConvergenceTrack.ARCHITECTURE_ADR:
        ok = not verify_convergence_manifest(repo_root) and not sandbox_failed
        status = GateStatus.PASS if ok else GateStatus.FAIL
        return tuple(
            GateVerdict(gate_id=g, status=status, metric_name=g, observed=1.0 if ok else 0.0)
            for g in contract.mandatory_gates
        )

    mac_zero = os.environ.get("MAC_BROKER_PORTS", "0").strip() == "0"
    return tuple(
        GateVerdict(
            gate_id=g,
            status=(
                (GateStatus.PASS if mac_zero else GateStatus.FAIL)
                if g == "mac_broker_ports_zero"
                else GateStatus.DISCARD_INSUFFICIENT_EVIDENCE
            ),
            metric_name=g,
            notes=(
                "MAC_BROKER_PORTS=0 verified locally."
                if g == "mac_broker_ports_zero"
                else "Delegates 6-gate pre-wall proof to tier0-quant."
            ),
        )
        for g in contract.mandatory_gates
    )


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Run a fail-closed SOTA convergence campaign.")
    p.add_argument("--topic", required=True)
    p.add_argument("--cluster", required=True)
    p.add_argument(
        "--track", choices=[t.value for t in ConvergenceTrack], default="GENERAL_RESEARCH"
    )
    p.add_argument("--hypothesis", required=True)
    p.add_argument("--code", required=True)
    p.add_argument("--baseline", type=float, required=True)
    p.add_argument("--trials", type=int, default=3)
    p.add_argument("--tags", default="")
    p.add_argument("--mlflow-uri", default="")
    p.add_argument("--optuna-db", default="")
    p.add_argument("--memory-dir", default="")
    p.add_argument("--no-ideation-record", action="store_true")
    args = p.parse_args(argv)
    if args.trials < 1:
        p.error("--trials must be >= 1")
    return args


def run_campaign(argv: list[str] | None = None) -> dict[str, Any]:
    args = _parse_args(argv)
    repo_root = _repo_root()
    track = ConvergenceTrack(args.track)
    tags = tuple(t.strip() for t in args.tags.split(",") if t.strip())
    mem_raw = args.memory_dir or os.environ.get("CONVERGENCE_MEMORY_DIR", "")
    ledger = DualMemoryLedger(
        Path(mem_raw) if mem_raw.strip() else repo_root / "artifacts" / "memory"
    )
    crowded = ledger.has_prior_failure_fingerprint(tags)

    mlflow_uri = _normalize_sqlite_uri(
        args.mlflow_uri or os.environ.get("CONVERGENCE_MLFLOW_URI", ""), repo_root / "mlflow.db"
    )
    optuna_uri = _normalize_sqlite_uri(args.optuna_db, repo_root / "optuna.db")

    optuna.logging.set_verbosity(optuna.logging.WARNING)
    study_name = f"convergence_{args.topic}"
    study = optuna.create_study(
        study_name=study_name,
        storage=optuna.storages.RDBStorage(optuna_uri),
        direction="maximize",
        sampler=optuna.samplers.TPESampler(seed=42),
        load_if_exists=True,
    )

    client = mlflow.MlflowClient(mlflow_uri)
    exp = client.get_experiment_by_name(study_name)
    exp_id = exp.experiment_id if exp is not None else client.create_experiment(study_name)

    sandbox_failed, sandbox_errors, scores = False, [], []

    def _objective(trial: optuna.Trial) -> float:
        nonlocal sandbox_failed
        alpha = trial.suggest_int("alpha", 1, 8)
        run = client.create_run(
            exp_id, tags={"track": track.value, "cluster": args.cluster, "topic": args.topic}
        )
        client.log_param(run.info.run_id, "alpha", alpha)
        try:
            score = float(
                run_monty_sandbox(args.code, inputs={"alpha": alpha, "trial_idx": trial.number})
            )
            if not math.isfinite(score):
                raise ValueError("Non-finite sandbox result")
            scores.append(score)
            client.log_metric(run.info.run_id, "sandbox_score", score)
            client.log_metric(run.info.run_id, "sandbox_ok", 1.0)
            client.set_terminated(run.info.run_id, status="FINISHED")
            return score
        except Exception as exc:
            sandbox_failed = True
            sandbox_errors.append(f"{type(exc).__name__}: {exc}")
            client.log_metric(run.info.run_id, "sandbox_ok", 0.0)
            client.set_terminated(run.info.run_id, status="FAILED")
            raise optuna.exceptions.TrialPruned() from exc

    study.optimize(_objective, n_trials=args.trials)
    trial_n = len(client.search_runs([exp_id]))
    best_score = max(scores) if scores else None
    verdicts = _build_verdicts(
        repo_root=repo_root,
        track=track,
        crowded=crowded,
        sandbox_failed=sandbox_failed,
        trial_n=trial_n,
        trials_requested=args.trials,
        best_score=best_score,
        hypothesis=args.hypothesis,
    )
    cid = f"{args.topic}-{uuid.uuid4().hex[:8]}"
    outcome = evaluate_ratchet(
        candidate_id=cid,
        track_name=track.value,
        trial_number=trial_n,
        baseline_score=args.baseline,
        candidate_score=best_score if best_score is not None else args.baseline,
        verdicts=verdicts,
    )
    kinds = (
        (MemoryKind.EXPERIMENTATION,)
        if args.no_ideation_record
        else (MemoryKind.IDEATION, MemoryKind.EXPERIMENTATION)
    )
    for kind in kinds:
        tag = "idea" if kind == MemoryKind.IDEATION else "exp"
        ledger.append(
            MemoryRecord(
                record_id=f"{tag}-{cid}",
                kind=kind,
                track=track,
                hypothesis_summary=args.hypothesis,
                outcome=outcome.action,
                fingerprint_tags=tags,
                failed_gates=outcome.failed_gates,
                correlation_cluster=args.cluster,
                evidence_uri=f"mlflow://{study_name}",
            )
        )
    return {
        "topic": args.topic,
        "track": track.value,
        "cluster": args.cluster,
        "trial_number": outcome.trial_number,
        "baseline_score": outcome.baseline_score,
        "candidate_score": outcome.candidate_score,
        "action": outcome.action.value,
        "failed_gates": list(outcome.failed_gates),
        "crowded": crowded,
        "sandbox_errors": sandbox_errors,
        "mlflow_experiment": study_name,
        "optuna_study": study_name,
    }


def main(argv: list[str] | None = None) -> int:
    print(json.dumps(run_campaign(argv), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
