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

import sota_convergence.contracts as sc
from sota_convergence.definitions import broker_ports_clear, count_mlflow_runs
from sota_convergence.manifest import load_sealed_prereg_sha256, verify_convergence_manifest
from sota_convergence.ratchet import DualMemoryLedger, evaluate_ratchet, run_monty_sandbox
from sota_convergence.tracks import TRACK_REGISTRY

_TRADING_REFUSAL = "ADR-0011 manifest verifier required; bare receipt statuses rejected."
_ARCH_GATES = (
    "zero_overlap_plane_bijection",
    "delete_to_add_loc_ratchet",
    "bounded_1_to_12_madr4_adrs",
    "deterministic_sha256_manifest_parity",
)


class _TradingReceiptRefusedError(ValueError):
    """Raised when bare --gate-receipt is supplied for --track TRADING."""


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def _sqlite_uri(raw: str, default_path: Path) -> str:
    v = raw.strip() or str(default_path)
    return v if "://" in v else f"sqlite:///{Path(v).resolve().as_posix()}"


def _load_gate_receipt(path_raw: str) -> dict[str, tuple[sc.GateStatus, float | None, str]]:
    if not path_raw.strip():
        return {}
    p = Path(path_raw.strip())
    if not p.is_file():
        raise FileNotFoundError(f"Gate receipt file not found: {p}")
    data = json.loads(p.read_text("utf-8"))
    raw = data.get("gates", data) if isinstance(data, dict) else {}
    valid = {s.value for s in sc.GateStatus}
    out: dict[str, tuple[sc.GateStatus, float | None, str]] = {}
    for gid, e in raw.items() if isinstance(raw, dict) else ():
        if isinstance(e, dict):
            obs = float(e["observed"]) if isinstance(e.get("observed"), int | float) else None
            st, note = str(e.get("status", "")), str(e.get("notes", ""))
        else:
            st, obs, note = str(e), None, ""
        if st in valid:
            out[str(gid)] = (sc.GateStatus(st), obs, note)
    return out


def _build_verdicts(
    *,
    repo_root: Path,
    track: sc.ConvergenceTrack,
    crowded: bool,
    sandbox_failed: bool,
    trial_n: int,
    best_score: float | None,
    receipt: dict[str, tuple[sc.GateStatus, float | None, str]],
    paired_receipt: sc.VerifiedPairedReceipt | None = None,
    trading_note: str = _TRADING_REFUSAL,
) -> tuple[sc.GateVerdict, ...]:
    gs = sc.GateStatus
    local: dict[str, tuple[sc.GateStatus, float | None, str]] = {}
    if track == sc.ConvergenceTrack.GENERAL_RESEARCH:
        sb_ok = not (sandbox_failed or best_score is None)
        local = {
            "zero_trust_sandbox_isolation": (
                gs.PASS if sb_ok else gs.FAIL,
                float(not sandbox_failed),
                "Monty.",
            ),
            "novelty_anti_crowding_memory_check": (
                gs.FAIL if crowded else gs.PASS,
                float(not crowded),
                "Ledger.",
            ),
            "mlflow_cumulative_trial_logged": (
                gs.PASS if trial_n >= 1 else gs.FAIL,
                float(trial_n),
                "MLflow.",
            ),
        }
    elif track == sc.ConvergenceTrack.ARCHITECTURE_ADR:
        ok = not verify_convergence_manifest(repo_root) and not sandbox_failed
        local = {g: (gs.PASS if ok else gs.FAIL, float(ok), "Manifest check.") for g in _ARCH_GATES}
    else:
        mac_ok = broker_ports_clear()
        local["mac_broker_ports_zero"] = (gs.PASS if mac_ok else gs.FAIL, float(mac_ok), "Ports.")
    ok_p = paired_receipt is not None and os.environ.get("MAC_BROKER_PORTS") == "0"
    out: list[sc.GateVerdict] = []
    for gid in TRACK_REGISTRY[track].mandatory_gates:
        if gid in local:
            st, obs, note = local[gid]
        elif track == sc.ConvergenceTrack.TRADING:
            st, obs, note = (
                (gs.PASS, 1.0, trading_note)
                if ok_p
                else (gs.DISCARD_INSUFFICIENT_EVIDENCE, None, trading_note)
            )
        elif gid in receipt:
            st, obs, note = receipt[gid]
        else:
            st, obs, note = gs.DISCARD_INSUFFICIENT_EVIDENCE, None, "No verified oracle receipt."
        out.append(
            sc.GateVerdict(gate_id=gid, status=st, metric_name=gid, observed=obs, notes=note)
        )
    return tuple(out)


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Run a fail-closed SOTA convergence campaign.")
    for f in ("--topic", "--cluster", "--hypothesis", "--code"):
        p.add_argument(f, required=True)
    p.add_argument(
        "--track", choices=[t.value for t in sc.ConvergenceTrack], default="GENERAL_RESEARCH"
    )
    p.add_argument("--baseline", type=float, required=True)
    p.add_argument("--trials", type=int, default=3)
    for f in ("--tags", "--mlflow-uri", "--optuna-db", "--memory-dir", "--gate-receipt"):
        p.add_argument(f, default="")
    for f in (
        "--receipts-dir",
        "--expected-study-id",
        "--expected-fit-sha256",
        "--expected-holdout-sha256",
    ):
        p.add_argument(f, default="")
    p.add_argument("--expected-reconciled-trials", type=int, default=None)
    p.add_argument("--smoke", action="store_true")
    p.add_argument("--no-ideation-record", action="store_true")
    args = p.parse_args(argv)
    if args.trials < 1:
        p.error("--trials must be >= 1")
    return args


def run_campaign(argv: list[str] | None = None) -> dict[str, Any]:
    args, root = _parse_args(argv), _repo_root()
    track = sc.ConvergenceTrack(args.track)
    is_tr = track == sc.ConvergenceTrack.TRADING
    if is_tr and args.gate_receipt.strip():
        raise _TradingReceiptRefusedError(f"--gate-receipt refused: {_TRADING_REFUSAL}")
    tags = tuple(t.strip() for t in args.tags.split(",") if t.strip())
    receipt = _load_gate_receipt(args.gate_receipt)
    mem_raw = args.memory_dir or os.environ.get("CONVERGENCE_MEMORY_DIR", "")
    ledger = DualMemoryLedger(Path(mem_raw) if mem_raw.strip() else root / "artifacts/memory")
    crowded = ledger.has_prior_failure_fingerprint(tags)
    ml_raw = (
        args.mlflow_uri
        or os.environ.get("MLFLOW_TRACKING_URI")
        or os.environ.get("CONVERGENCE_MLFLOW_URI", "")
    )
    optuna.logging.set_verbosity(optuna.logging.WARNING)
    sname = f"convergence_{args.topic}"
    study = optuna.create_study(
        study_name=sname,
        storage=optuna.storages.RDBStorage(_sqlite_uri(args.optuna_db, root / "optuna.db")),
        direction="maximize",
        sampler=optuna.samplers.TPESampler(seed=42),
        load_if_exists=True,
    )
    client = mlflow.MlflowClient(_sqlite_uri(ml_raw, root / "mlflow.db"))
    exp = client.get_experiment_by_name(sname)
    exp_id = exp.experiment_id if exp is not None else client.create_experiment(sname)
    sb_fail, sb_errs, scores, run_id = False, [], [], uuid.uuid4().hex[:8]

    def _obj(trial: optuna.Trial) -> float:
        nonlocal sb_fail, run_id
        alpha = trial.suggest_int("alpha", 1, 8)
        run_id = client.create_run(
            exp_id, tags={"track": track.value, "cluster": args.cluster, "topic": args.topic}
        ).info.run_id
        client.log_param(run_id, "alpha", alpha)
        try:
            score = float(
                run_monty_sandbox(args.code, inputs={"alpha": alpha, "trial_idx": trial.number})
            )
            if not math.isfinite(score):
                raise ValueError("Non-finite sandbox result")
            scores.append(score)
            client.log_metric(run_id, "sandbox_score", score)
            client.log_metric(run_id, "sandbox_ok", 1.0)
            client.set_terminated(run_id, status="FINISHED")
            return score
        except Exception as exc:
            sb_fail = True
            sb_errs.append(f"{type(exc).__name__}: {exc}")
            client.log_metric(run_id, "sandbox_ok", 0.0)
            client.set_terminated(run_id, status="FAILED")
            raise optuna.exceptions.TrialPruned() from exc

    study.optimize(_obj, n_trials=args.trials)
    trial_n, best = count_mlflow_runs(client, exp_id), max(scores) if scores else None
    pin = load_sealed_prereg_sha256(root) if is_tr else None
    prec, tnote = None, _TRADING_REFUSAL
    if is_tr:
        r_raw = args.receipts_dir.strip() or os.environ.get("COMPOUNDING_RECEIPTS_DIR", "").strip()
        r_path = Path(r_raw) if r_raw else root / "artifacts/backtest_receipts"
        if r_raw or r_path.is_dir():
            if str(root) not in sys.path:
                sys.path.insert(0, str(root))
            from scripts.backtest_manifest_prereg import select_verified_trading_receipt

            fit_pin = (
                args.expected_fit_sha256.strip()
                or os.environ.get("COMPOUNDING_EXPECTED_FIT_SHA256", "").strip()
            )
            hold_pin = (
                args.expected_holdout_sha256.strip()
                or os.environ.get("COMPOUNDING_EXPECTED_HOLDOUT_SHA256", "").strip()
            )
            kw: dict[str, Any] = {
                "expected_fit_sha256": fit_pin or None,
                "expected_prereg_sha256": pin,
            }
            kw |= {"expected_holdout_sha256": hold_pin or None}
            kw |= {"expected_study_id": args.expected_study_id.strip() or None}
            kw |= {"expected_reconciled_trials": args.expected_reconciled_trials}
            prec, msg = select_verified_trading_receipt(r_path, root, **kw)
            tnote = msg if prec is not None else f"{_TRADING_REFUSAL} ({msg})"
    v_kw: dict[str, Any] = {"repo_root": root, "track": track, "crowded": crowded}
    v_kw |= {"sandbox_failed": sb_fail, "trial_n": trial_n, "best_score": best, "receipt": receipt}
    verdicts = _build_verdicts(**v_kw, paired_receipt=prec, trading_note=tnote)
    cid = f"{args.topic}-{run_id[:12]}"
    b_sc, c_sc = (
        (prec.baseline_score, prec.candidate_score)
        if is_tr and prec is not None
        else ((0.0, 0.0) if is_tr else (args.baseline, best if best is not None else args.baseline))
    )
    r_kw: dict[str, Any] = {"candidate_id": cid, "track_name": track.value, "trial_number": trial_n}
    r_kw |= {"baseline_score": b_sc, "candidate_score": c_sc, "verdicts": verdicts}
    out_r = evaluate_ratchet(
        **r_kw, paired_receipt=prec if is_tr else None, expected_prereg_sha256=pin
    )
    keep = out_r.action == sc.RatchetAction.KEEP
    prov = prec.provenance_dict() if is_tr and prec and keep else {}
    kinds = (sc.MemoryKind.EXPERIMENTATION,) if args.no_ideation_record else tuple(sc.MemoryKind)
    for k in kinds:
        mk: dict[str, Any] = {
            "record_id": f"{'idea' if k == sc.MemoryKind.IDEATION else 'exp'}-{cid}"
        }
        mk |= {
            "kind": k,
            "track": track,
            "hypothesis_summary": args.hypothesis,
            "outcome": out_r.action,
        }
        mk |= {
            "fingerprint_tags": tags,
            "failed_gates": out_r.failed_gates,
            "correlation_cluster": args.cluster,
        }
        rec = sc.MemoryRecord(**mk, evidence_uri=f"mlflow://{sname}/{run_id}", provenance=prov)
        ledger.append(rec, paired_receipt=prec if is_tr else None, expected_prereg_sha256=pin)
    res: dict[str, Any] = {"topic": args.topic, "track": track.value, "cluster": args.cluster}
    res |= {"mode": "smoke_probe" if args.smoke else "verified_campaign"}
    res |= {"promotion_eligible": (not args.smoke) and keep, "trial_number": out_r.trial_number}
    res |= {"baseline_score": out_r.baseline_score, "candidate_score": out_r.candidate_score}
    res |= {"action": out_r.action.value, "failed_gates": list(out_r.failed_gates)}
    res |= {"reason": tnote if (is_tr and prec is None) else out_r.reason, "crowded": crowded}
    res |= {"sandbox_errors": sb_errs, "mlflow_experiment": sname, "optuna_study": sname}
    return {**res, "provenance": prov} if prov else res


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
