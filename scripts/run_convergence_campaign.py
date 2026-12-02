"""Reusable multi-track convergence campaign runner (Optuna + Monty + MLflow 3 + Dual Memory)."""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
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
from sota_convergence.definitions import broker_ports_clear, count_mlflow_runs
from sota_convergence.manifest import verify_convergence_manifest
from sota_convergence.ratchet import DualMemoryLedger, evaluate_ratchet, run_monty_sandbox
from sota_convergence.tracks import TRACK_REGISTRY

_TRADING_REFUSAL = "ADR-0011 manifest verifier required; bare receipt statuses rejected."


class _TradingReceiptRefusedError(ValueError):
    """Raised when bare --gate-receipt is supplied for --track TRADING."""


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def _normalize_sqlite_uri(raw: str, default_path: Path) -> str:
    value = raw.strip() or str(default_path)
    return value if "://" in value else f"sqlite:///{Path(value).resolve().as_posix()}"


def _load_gate_receipt(path_raw: str) -> dict[str, tuple[GateStatus, float | None, str]]:
    if not path_raw.strip():
        return {}
    path = Path(path_raw.strip())
    if not path.is_file():
        raise FileNotFoundError(f"Gate receipt file not found: {path}")
    data = json.loads(path.read_text(encoding="utf-8"))
    raw_gates = data.get("gates", data) if isinstance(data, dict) else {}
    if not isinstance(raw_gates, dict):
        return {}
    parsed: dict[str, tuple[GateStatus, float | None, str]] = {}
    valid = {s.value for s in GateStatus}
    for gid, entry in raw_gates.items():
        if isinstance(entry, dict):
            st = str(entry.get("status", ""))
            obs = (
                float(entry["observed"]) if isinstance(entry.get("observed"), int | float) else None
            )
            note = str(entry.get("notes", ""))
        else:
            st, obs, note = str(entry), None, ""
        if st in valid:
            parsed[str(gid)] = (GateStatus(st), obs, note)
    return parsed


def _build_verdicts(
    *,
    repo_root: Path,
    track: ConvergenceTrack,
    crowded: bool,
    sandbox_failed: bool,
    trial_n: int,
    best_score: float | None,
    receipt: dict[str, tuple[GateStatus, float | None, str]],
) -> tuple[GateVerdict, ...]:
    contract = TRACK_REGISTRY[track]
    local: dict[str, tuple[GateStatus, float | None, str]] = {}
    if track == ConvergenceTrack.GENERAL_RESEARCH:
        local = {
            "zero_trust_sandbox_isolation": (
                GateStatus.FAIL if (sandbox_failed or best_score is None) else GateStatus.PASS,
                0.0 if sandbox_failed else 1.0,
                "Measured via pydantic-monty Rust sandbox.",
            ),
            "novelty_anti_crowding_memory_check": (
                GateStatus.FAIL if crowded else GateStatus.PASS,
                0.0 if crowded else 1.0,
                "Measured via DualMemoryLedger failure fingerprint check.",
            ),
            "mlflow_cumulative_trial_logged": (
                GateStatus.PASS if trial_n >= 1 else GateStatus.FAIL,
                float(trial_n),
                "Measured via paginated MLflow cumulative run count.",
            ),
        }
    elif track == ConvergenceTrack.ARCHITECTURE_ADR:
        ok = not verify_convergence_manifest(repo_root) and not sandbox_failed
        st = GateStatus.PASS if ok else GateStatus.FAIL
        for gid in (
            "zero_overlap_plane_bijection",
            "delete_to_add_loc_ratchet",
            "bounded_1_to_12_madr4_adrs",
            "deterministic_sha256_manifest_parity",
        ):
            local[gid] = (st, 1.0 if ok else 0.0, "Measured via verify_convergence_manifest.")
    else:
        mac_ok = broker_ports_clear()
        local["mac_broker_ports_zero"] = (
            GateStatus.PASS if mac_ok else GateStatus.FAIL,
            1.0 if mac_ok else 0.0,
            "Verified via MAC_BROKER_PORTS=0 and live loopback broker-port probe.",
        )

    verdicts: list[GateVerdict] = []
    for gid in contract.mandatory_gates:
        if gid in local:
            st, obs, note = local[gid]
        elif track == ConvergenceTrack.TRADING:
            st, obs, note = GateStatus.DISCARD_INSUFFICIENT_EVIDENCE, None, _TRADING_REFUSAL
        elif gid in receipt:
            st, obs, note = receipt[gid]
        else:
            st, obs, note = (
                GateStatus.DISCARD_INSUFFICIENT_EVIDENCE,
                None,
                "No verified oracle receipt (fail-closed).",
            )
        verdicts.append(
            GateVerdict(gate_id=gid, status=st, metric_name=gid, observed=obs, notes=note)
        )
    return tuple(verdicts)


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
    p.add_argument("--gate-receipt", default="")
    p.add_argument("--smoke", action="store_true")
    p.add_argument("--no-ideation-record", action="store_true")
    args = p.parse_args(argv)
    if args.trials < 1:
        p.error("--trials must be >= 1")
    return args


def run_campaign(argv: list[str] | None = None) -> dict[str, Any]:
    args = _parse_args(argv)
    repo_root = _repo_root()
    track = ConvergenceTrack(args.track)
    if track == ConvergenceTrack.TRADING and args.gate_receipt.strip():
        raise _TradingReceiptRefusedError(f"--gate-receipt refused: {_TRADING_REFUSAL}")
    tags = tuple(t.strip() for t in args.tags.split(",") if t.strip())
    receipt = _load_gate_receipt(args.gate_receipt)
    mem_raw = args.memory_dir or os.environ.get("CONVERGENCE_MEMORY_DIR", "")
    ledger = DualMemoryLedger(Path(mem_raw) if mem_raw.strip() else repo_root / "artifacts/memory")
    crowded = ledger.has_prior_failure_fingerprint(tags)

    mlflow_uri = _normalize_sqlite_uri(
        args.mlflow_uri
        or os.environ.get("MLFLOW_TRACKING_URI", "")
        or os.environ.get("CONVERGENCE_MLFLOW_URI", ""),
        repo_root / "mlflow.db",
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
    last_run_id = uuid.uuid4().hex[:8]

    def _objective(trial: optuna.Trial) -> float:
        nonlocal sandbox_failed, last_run_id
        alpha = trial.suggest_int("alpha", 1, 8)
        run = client.create_run(
            exp_id, tags={"track": track.value, "cluster": args.cluster, "topic": args.topic}
        )
        last_run_id = run.info.run_id
        client.log_param(last_run_id, "alpha", alpha)
        try:
            score = float(
                run_monty_sandbox(args.code, inputs={"alpha": alpha, "trial_idx": trial.number})
            )
            if not math.isfinite(score):
                raise ValueError("Non-finite sandbox result")
            scores.append(score)
            client.log_metric(last_run_id, "sandbox_score", score)
            client.log_metric(last_run_id, "sandbox_ok", 1.0)
            client.set_terminated(last_run_id, status="FINISHED")
            return score
        except Exception as exc:
            sandbox_failed = True
            sandbox_errors.append(f"{type(exc).__name__}: {exc}")
            client.log_metric(last_run_id, "sandbox_ok", 0.0)
            client.set_terminated(last_run_id, status="FAILED")
            raise optuna.exceptions.TrialPruned() from exc

    study.optimize(_objective, n_trials=args.trials)
    trial_n = count_mlflow_runs(client, exp_id)
    best_score = max(scores) if scores else None
    verdicts = _build_verdicts(
        repo_root=repo_root,
        track=track,
        crowded=crowded,
        sandbox_failed=sandbox_failed,
        trial_n=trial_n,
        best_score=best_score,
        receipt=receipt,
    )
    cid = f"{args.topic}-{last_run_id[:12]}"
    is_trading = track == ConvergenceTrack.TRADING
    base_score = 0.0 if is_trading else args.baseline
    cand_score = 0.0 if is_trading else (best_score if best_score is not None else args.baseline)
    outcome = evaluate_ratchet(
        candidate_id=cid,
        track_name=track.value,
        trial_number=trial_n,
        baseline_score=base_score,
        candidate_score=cand_score,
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
                evidence_uri=f"mlflow://{study_name}/{last_run_id}",
            )
        )
    return {
        "topic": args.topic,
        "track": track.value,
        "cluster": args.cluster,
        "mode": "smoke_probe" if args.smoke else "verified_campaign",
        "promotion_eligible": (not args.smoke) and outcome.action.value == "KEEP",
        "trial_number": outcome.trial_number,
        "baseline_score": outcome.baseline_score,
        "candidate_score": outcome.candidate_score,
        "action": outcome.action.value,
        "failed_gates": list(outcome.failed_gates),
        "reason": _TRADING_REFUSAL if is_trading else outcome.reason,
        "crowded": crowded,
        "sandbox_errors": sandbox_errors,
        "mlflow_experiment": study_name,
        "optuna_study": study_name,
    }


def main(argv: list[str] | None = None) -> int:
    try:
        result = run_campaign(argv)
    except _TradingReceiptRefusedError as exc:
        print(f"[REFUSED] {exc}", file=sys.stderr)
        return 2
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
