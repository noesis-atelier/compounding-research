"""Shared Optuna + MLflow 3 + pydantic-monty + DualMemoryLedger runner for isolated labs."""

from __future__ import annotations

import argparse
import http.client
import json
import math
import os
import re
import tomllib
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

import mlflow
import optuna

from sota_convergence.contracts import (
    ConvergenceTrack,
    GateStatus,
    GateVerdict,
    MemoryKind,
    MemoryRecord,
    RatchetAction,
)
from sota_convergence.definitions import count_mlflow_runs
from sota_convergence.ratchet import DualMemoryLedger, evaluate_ratchet, run_monty_sandbox
from sota_convergence.tracks import TRACK_REGISTRY

_SLUG_RE = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
_LOOPBACK_HOSTS = {"127.0.0.1", "localhost", "::1"}
AuditFn = Callable[[Path], list[str]]


def _require_inside_root(path: Path, repo_root: Path, label: str) -> Path:
    root_real = repo_root.resolve()
    resolved = (path if path.is_absolute() else root_real / path).resolve()
    if not resolved.is_relative_to(root_real):
        raise ValueError(f"{label} must stay inside workspace root {root_real} (got {resolved})")
    return resolved


def _require_confined_store_uri(
    raw: str,
    default_path: Path,
    repo_root: Path,
    label: str,
    *,
    allowed_http_port: int | None = None,
) -> str:
    value = raw.strip()
    if not value:
        return f"sqlite:///{_require_inside_root(default_path, repo_root, label).as_posix()}"
    if "://" not in value:
        return f"sqlite:///{_require_inside_root(Path(value), repo_root, label).as_posix()}"
    parts = urlsplit(value)
    if parts.scheme == "sqlite":
        db_path = unquote(parts.path)
        if not db_path or db_path in {"/:memory:", ":memory:"}:
            raise ValueError(f"{label} refuses non-persistent sqlite URI: {value}")
        return f"sqlite:///{_require_inside_root(Path(db_path), repo_root, label).as_posix()}"
    if (
        allowed_http_port is not None
        and parts.scheme == "http"
        and parts.hostname in _LOOPBACK_HOSTS
        and parts.port == allowed_http_port
    ):
        return f"http://127.0.0.1:{allowed_http_port}"
    raise ValueError(f"{label} refuses external or unapproved URI: {value}")


def _resolve_mlflow_uri(raw: str, repo_root: Path) -> str:
    cfg = tomllib.loads((repo_root / "workspace.toml").read_text(encoding="utf-8"))
    port = int(cfg["ports"]["mlflow"])
    if raw.strip():
        return _require_confined_store_uri(
            raw, repo_root / "mlflow.db", repo_root, "mlflow_uri", allowed_http_port=port
        )
    try:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=0.5)
        conn.request("GET", "/")
        resp = conn.getresponse()
        conn.close()
        if resp.status in (200, 302):
            return f"http://127.0.0.1:{port}"
    except OSError:
        pass
    return _require_confined_store_uri("", repo_root / "mlflow.db", repo_root, "mlflow_uri")


def _load_gate_receipt(
    path_raw: str, repo_root: Path
) -> dict[str, tuple[GateStatus, float | None, str]]:
    if not path_raw.strip():
        return {}
    path = _require_inside_root(Path(path_raw.strip()), repo_root, "gate_receipt")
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
            obs_raw = entry.get("observed")
            obs = float(obs_raw) if isinstance(obs_raw, int | float) else None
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
    completed_trials: int,
    best_score: float | None,
    receipt: dict[str, tuple[GateStatus, float | None, str]],
    audit_fn: AuditFn | None = None,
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
    else:
        audit_errs = audit_fn(repo_root) if audit_fn is not None else []
        audit_ok = (not audit_errs) and not sandbox_failed
        st = GateStatus.PASS if audit_ok else GateStatus.FAIL
        for gid in ("zero_overlap_plane_bijection", "bounded_1_to_12_madr4_adrs"):
            local[gid] = (st, 1.0 if audit_ok else 0.0, "Measured via workspace_audit.")

    verdicts: list[GateVerdict] = []
    for gid in contract.mandatory_gates:
        if gid in local:
            st, obs, note = local[gid]
        elif gid in receipt:
            st, obs, note = receipt[gid]
            if (
                gid == "multi_trial_state_based_eval_pass"
                and st == GateStatus.PASS
                and completed_trials < 2
            ):
                st = GateStatus.FAIL
                obs = float(completed_trials)
                note = "Multi-trial gate requires >=2 completed sandbox trials."
        else:
            st, obs, note = (
                GateStatus.DISCARD_INSUFFICIENT_EVIDENCE,
                None,
                "No verified external oracle receipt supplied (fail-closed).",
            )
        verdicts.append(
            GateVerdict(gate_id=gid, status=st, metric_name=gid, observed=obs, notes=note)
        )
    return tuple(verdicts)


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Run an isolated general convergence campaign.")
    p.add_argument("--from-env", action="store_true", help="Read LAB_* env vars without shell eval")
    p.add_argument("--topic", default="")
    p.add_argument("--topic-file", default="")
    p.add_argument("--cluster", default="")
    p.add_argument("--track", default="")
    p.add_argument("--hypothesis", default="")
    p.add_argument("--code", default="")
    p.add_argument("--baseline", type=float, default=None)
    p.add_argument("--trials", type=int, default=None)
    p.add_argument("--tags", default="")
    p.add_argument("--mlflow-uri", default="")
    p.add_argument("--optuna-db", default="")
    p.add_argument("--memory-dir", default="")
    p.add_argument("--gate-receipt", default="")
    p.add_argument("--smoke", action="store_true")
    p.add_argument("--no-ideation-record", action="store_true")
    args = p.parse_args(argv)
    if args.from_env:
        args.topic = args.topic or os.environ.get("LAB_TOPIC", "")
        args.cluster = args.cluster or os.environ.get("LAB_CLUSTER", "")
        args.track = args.track or os.environ.get("LAB_TRACK", "")
        args.hypothesis = args.hypothesis or os.environ.get("LAB_HYPOTHESIS", "")
        args.code = args.code or os.environ.get("LAB_CODE", "")
        args.tags = args.tags or os.environ.get("LAB_TAGS", "")
        args.gate_receipt = args.gate_receipt or os.environ.get("LAB_GATE_RECEIPT", "")
        if args.baseline is None and os.environ.get("LAB_BASELINE", "").strip():
            args.baseline = float(os.environ["LAB_BASELINE"].strip())
        if args.trials is None and os.environ.get("LAB_TRIALS", "").strip():
            args.trials = int(os.environ["LAB_TRIALS"].strip())
        if not args.smoke and os.environ.get("LAB_SMOKE", "").strip().lower() in {
            "1",
            "true",
            "yes",
        }:
            args.smoke = True
    if not args.topic.strip():
        p.error("the following arguments are required: --topic (or LAB_TOPIC with --from-env)")
    return args


def _resolve_params(args: argparse.Namespace, repo_root: Path) -> dict[str, Any]:
    topic = args.topic.strip()
    if not _SLUG_RE.fullmatch(topic):
        raise ValueError(f"--topic must match [a-z0-9-]+ (got {topic!r})")
    tf_raw = args.topic_file.strip()
    tf_path = (
        _require_inside_root(Path(tf_raw), repo_root, "topic_file")
        if tf_raw
        else _require_inside_root(repo_root / "topics" / topic / "topic.toml", repo_root, "topic")
    )
    td = tomllib.loads(tf_path.read_text(encoding="utf-8")) if tf_path.is_file() else {}
    track_raw = (args.track or str(td.get("track", "GENERAL_RESEARCH"))).strip()
    if track_raw == ConvergenceTrack.TRADING.value:
        raise ValueError("TRADING track is strictly forbidden in isolated general workspaces.")
    track = ConvergenceTrack(track_raw)
    cluster = (args.cluster or str(td.get("cluster", ""))).strip()
    hypothesis = (args.hypothesis or str(td.get("hypothesis", ""))).strip()
    code = (args.code or str(td.get("code", ""))).strip()
    baseline = args.baseline if args.baseline is not None else td.get("baseline")
    trials = int(args.trials if args.trials is not None else td.get("trials", 3))
    if not cluster or not hypothesis or not code or baseline is None:
        raise ValueError("Missing cluster, hypothesis, code, or baseline (CLI or topic.toml).")
    if trials < 1:
        raise ValueError("--trials must be >= 1")
    raw_tags = (
        [t.strip() for t in args.tags.split(",") if t.strip()]
        if args.tags.strip()
        else [str(t).strip() for t in td.get("tags", []) if str(t).strip()]
    )
    return {
        "topic": topic,
        "track": track,
        "cluster": cluster,
        "hypothesis": hypothesis,
        "code": code,
        "baseline": float(baseline),
        "trials": trials,
        "tags": tuple(raw_tags),
    }


def run_private_lab_campaign(
    argv: list[str] | None = None,
    *,
    root: Path,
    audit_fn: AuditFn | None = None,
) -> dict[str, Any]:
    """Run one privacy-isolated Optuna + MLflow 3 + pydantic-monty convergence campaign."""
    args = _parse_args(argv)
    repo_root = root.resolve()
    params = _resolve_params(args, repo_root)
    topic: str = params["topic"]
    track: ConvergenceTrack = params["track"]
    tags: tuple[str, ...] = params["tags"]
    receipt = _load_gate_receipt(args.gate_receipt, repo_root)

    mem_raw = args.memory_dir or os.environ.get("WORKSPACE_MEMORY_DIR", "")
    mem_path = _require_inside_root(
        Path(mem_raw.strip()) if mem_raw.strip() else repo_root / "artifacts" / "memory",
        repo_root,
        "memory_dir",
    )
    ledger = DualMemoryLedger(mem_path)
    crowded = ledger.has_prior_failure_fingerprint(tags)
    mlflow_uri = _resolve_mlflow_uri(
        args.mlflow_uri
        or os.environ.get("MLFLOW_TRACKING_URI", "")
        or os.environ.get("WORKSPACE_MLFLOW_URI", ""),
        repo_root,
    )
    optuna_uri = _require_confined_store_uri(
        args.optuna_db, repo_root / "optuna.db", repo_root, "optuna_db"
    )

    optuna.logging.set_verbosity(optuna.logging.WARNING)
    study_name = f"isolated_{topic}"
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
            exp_id, tags={"track": track.value, "cluster": params["cluster"], "topic": topic}
        )
        last_run_id = run.info.run_id
        client.log_param(last_run_id, "alpha", alpha)
        try:
            score = float(
                run_monty_sandbox(
                    params["code"], inputs={"alpha": alpha, "trial_idx": trial.number}
                )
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

    study.optimize(_objective, n_trials=params["trials"])
    trial_n = count_mlflow_runs(client, exp_id)
    best_score = max(scores) if scores else None
    verdicts = _build_verdicts(
        repo_root=repo_root,
        track=track,
        crowded=crowded,
        sandbox_failed=sandbox_failed,
        trial_n=trial_n,
        completed_trials=len(scores),
        best_score=best_score,
        receipt=receipt,
        audit_fn=audit_fn,
    )
    cid = f"{topic}-{last_run_id[:12]}"
    outcome = evaluate_ratchet(
        candidate_id=cid,
        track_name=track.value,
        trial_number=trial_n,
        baseline_score=params["baseline"],
        candidate_score=best_score if best_score is not None else params["baseline"],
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
                hypothesis_summary=params["hypothesis"],
                outcome=outcome.action,
                fingerprint_tags=tags,
                failed_gates=outcome.failed_gates,
                correlation_cluster=params["cluster"],
                evidence_uri=f"mlflow://{study_name}/{last_run_id}",
            )
        )
    return {
        "topic": topic,
        "track": track.value,
        "cluster": params["cluster"],
        "mode": "smoke_probe" if args.smoke else "verified_campaign",
        "promotion_eligible": (not args.smoke) and outcome.action == RatchetAction.KEEP,
        "trial_number": outcome.trial_number,
        "completed_trials": len(scores),
        "baseline_score": outcome.baseline_score,
        "candidate_score": outcome.candidate_score,
        "action": outcome.action.value,
        "failed_gates": list(outcome.failed_gates),
        "crowded": crowded,
        "sandbox_errors": sandbox_errors,
        "mlflow_experiment": study_name,
        "optuna_study": study_name,
    }


def run_campaign(
    argv: list[str] | None = None,
    *,
    root: Path,
    audit_fn: AuditFn | None = None,
) -> dict[str, Any]:
    """Alias matching existing sibling-lab runner call sites."""
    return run_private_lab_campaign(argv, root=root, audit_fn=audit_fn)


def main(
    argv: list[str] | None = None,
    *,
    root: Path,
    audit_fn: AuditFn | None = None,
) -> int:
    """CLI entrypoint printing deterministic JSON campaign output."""
    result = run_private_lab_campaign(argv, root=root, audit_fn=audit_fn)
    print(json.dumps(result, indent=2, sort_keys=True))
    if result["mode"] == "smoke_probe":
        return 0 if not result["sandbox_errors"] else 1
    return 0 if result["action"] == RatchetAction.KEEP.value and not result["failed_gates"] else 1
