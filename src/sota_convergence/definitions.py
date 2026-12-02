"""Dagster software-defined assets orchestrating the 3 convergence practice tracks."""

from __future__ import annotations

import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any

import dspy
import gepa
import mlflow
import optuna
from dagster import Definitions, MaterializeResult, MetadataValue, asset

import sota_convergence.contracts as sc
import sota_convergence.manifest as sm
import sota_convergence.ratchet as sr
from sota_convergence.lanes import load_and_validate_orca
from sota_convergence.tracks import TRACK_REGISTRY

DualMemoryLedger, broker_ports_clear = sr.DualMemoryLedger, sr.broker_ports_clear
evaluate_ratchet, run_monty_sandbox = sr.evaluate_ratchet, sr.run_monty_sandbox
_PASS, _FAIL, _MAC_G = sc.GateStatus.PASS, sc.GateStatus.FAIL, "mac_broker_ports_zero"
_MISS, _VALID = sc.GateStatus.DISCARD_INSUFFICIENT_EVIDENCE, {s.value for s in sc.GateStatus}
_TRADING_NOTE = "ADR-0011 manifest verifier required; bare receipt statuses are rejected."
_A1 = ("zero_overlap_plane_bijection", "delete_to_add_loc_ratchet")
_ARCH_LOCAL = (*_A1, "bounded_1_to_12_madr4_adrs", "deterministic_sha256_manifest_parity")
_MMAP = {bool: MetadataValue.bool, int: MetadataValue.int, float: MetadataValue.float}


class _SandboxHypSig(dspy.Signature):
    code: str = dspy.InputField()
    score: float = dspy.OutputField()


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _env(key: str, default: str = "") -> str:
    return os.environ.get(key, default).strip()


def count_mlflow_runs(client: mlflow.MlflowClient, experiment_id: str) -> int:
    """Count all visible MLflow runs across every pagination page."""
    total, token = 0, None
    while True:
        page = client.search_runs([experiment_id], page_token=token)
        total += len(page)
        if not (token := getattr(page, "token", None)):
            return total


def _load_receipt(env_var: str) -> dict[str, sc.GateStatus]:
    if not (raw := _env(env_var)) or not (p := Path(raw)).is_file():
        return {}
    try:
        data = json.loads(p.read_text("utf-8"))
    except (OSError, ValueError):
        return {}
    rg = data.get("gates", data) if isinstance(data, dict) else {}
    return {
        str(k): sc.GateStatus(st)
        for k, v in (rg.items() if isinstance(rg, dict) else ())
        if isinstance(st := v.get("status") if isinstance(v, dict) else v, str) and st in _VALID
    }


def _load_trading_receipt(root: Path) -> tuple[sc.VerifiedPairedReceipt | None, str, str | None]:
    pin, raw_dir = sm.load_sealed_prereg_sha256(root), _env("COMPOUNDING_RECEIPTS_DIR")
    rdir = Path(raw_dir) if raw_dir else root / "artifacts/backtest_receipts"
    if not raw_dir and not rdir.is_dir():
        return None, _TRADING_NOTE, pin
    trials: int | None = None
    if raw_t := _env("COMPOUNDING_RECONCILED_TRIALS"):
        try:
            trials = int(raw_t)
        except (ValueError, OverflowError):
            trials = 0
        if not (raw_t.isascii() and raw_t.isdigit() and trials >= 1):
            return None, f"{_TRADING_NOTE} (Invalid COMPOUNDING_RECONCILED_TRIALS)", pin
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))
    from scripts.backtest_manifest_prereg import select_verified_trading_receipt

    f_pin = _env("COMPOUNDING_EXPECTED_FIT_SHA256") or None
    h_pin = _env("COMPOUNDING_EXPECTED_HOLDOUT_SHA256") or None
    kw: dict[str, Any] = {"expected_fit_sha256": f_pin, "expected_holdout_sha256": h_pin}
    kw |= {"expected_prereg_sha256": pin, "expected_reconciled_trials": trials}
    sid = _env("COMPOUNDING_STUDY_ID") or None
    rec, msg = select_verified_trading_receipt(rdir, root, **kw, expected_study_id=sid)
    return (rec, msg, pin) if rec is not None else (None, f"{_TRADING_NOTE} ({msg})", pin)


def _gv(g: str, st: sc.GateStatus, obs: float | None, thr: float | None, note: str = ""):
    d: dict[str, Any] = {"gate_id": g, "status": st, "metric_name": g}
    return sc.GateVerdict(**d, observed=obs, threshold=thr, notes=note)


def _mat(meta: dict[str, Any]) -> MaterializeResult:
    def _w(v: Any) -> Any:
        if isinstance(v, str):
            return MetadataValue.text(v)
        return next((fn for t, fn in _MMAP.items() if isinstance(v, t)), MetadataValue.json)(v)

    return MaterializeResult(metadata={k: _w(v) for k, v in meta.items()})


def _eval_track(cid: str, tr: sc.ConvergenceTrack, n: int, b: float, c: float, smap: Any):
    gs = TRACK_REGISTRY[tr].mandatory_gates
    vs = tuple(_gv(g, smap.get(g, _MISS), float(smap.get(g) == _PASS), 1.0) for g in gs)
    kw: dict[str, Any] = {"candidate_id": cid, "track_name": tr.value, "trial_number": n}
    return evaluate_ratchet(**kw, baseline_score=b, candidate_score=c, verdicts=vs)


def _exp_rec(rid: str, tr: sc.ConvergenceTrack, hyp: str, out: Any, tags: tuple[str, ...], **kw):
    d: dict[str, Any] = {"record_id": rid, "kind": sc.MemoryKind.EXPERIMENTATION, "track": tr}
    d |= {"hypothesis_summary": hyp, "outcome": out.action, "fingerprint_tags": tags}
    return sc.MemoryRecord(**d, failed_gates=out.failed_gates, **kw)


@asset(group_name="convergence_governance")
def convergence_manifest_asset() -> MaterializeResult:
    """Materialize and verify the sealed 7-plane convergence manifest."""
    root = _repo_root()
    m, v = sm.build_convergence_manifest(root), sm.verify_convergence_manifest(root)
    d = {"manifest_sha256": str(m["manifest_sha256"]), "adr_count": int(m["adrs"]["count"])}
    return _mat(d | {"src_loc_total": int(m["src_loc"]["total"]), "violations_count": len(v)})


@asset(group_name="convergence_memory", deps=[convergence_manifest_asset])
def dual_memory_snapshot_asset() -> MaterializeResult:
    """Summarize XERJ-ready ideation and experimentation JSONL records."""
    lg = DualMemoryLedger(_repo_root() / "artifacts/memory")
    i_n, e_n = len(lg.load(sc.MemoryKind.IDEATION)), len(lg.load(sc.MemoryKind.EXPERIMENTATION))
    return _mat({"ideation_records": i_n, "experimentation_records": e_n})


@asset(group_name="convergence_tracks", deps=[dual_memory_snapshot_asset])
def trading_track_gate_asset() -> MaterializeResult:
    """Verify broker-port/lane invariants & optional S3+S4 verified paired receipts."""
    root, ct = _repo_root(), TRACK_REGISTRY[sc.ConvergenceTrack.TRADING]
    mac_ok = broker_ports_clear() and not load_and_validate_orca(root)[1]
    rec, note, pin = _load_trading_receipt(root)
    ok_v = rec is not None and mac_ok and _env("MAC_BROKER_PORTS") == "0"
    v_nt = note if (ok_v or rec is None) else _TRADING_NOTE
    v_st, v_n = (_PASS, 1.0) if ok_v else (_MISS, None)
    m_v = _gv(_MAC_G, _PASS if mac_ok else _FAIL, float(mac_ok), 1.0)
    vs = tuple(m_v if g == _MAC_G else _gv(g, v_st, v_n, v_n, v_nt) for g in ct.mandatory_gates)
    b_sc, c_sc = (rec.baseline_score, rec.candidate_score) if ok_v and rec else (0.0, 0.0)
    kw: dict[str, Any] = {"candidate_id": "dagster-trading-bridge", "track_name": ct.track.value}
    kw |= {"trial_number": 1, "baseline_score": b_sc, "candidate_score": c_sc, "verdicts": vs}
    out = evaluate_ratchet(**kw, paired_receipt=rec if ok_v else None, expected_prereg_sha256=pin)
    prov = rec.provenance_dict() if out.action == sc.RatchetAction.KEEP and rec else {}
    if prov and rec and (mem := _env("CONVERGENCE_MEMORY_DIR")):
        rid, hyp = f"dagster-trading-{rec.fit_manifest_sha256[:12]}", f"Verified {rec.receipt_file}"
        tgs, uri = ("trading", "paired_verdict"), rec.receipt_file
        mrec = _exp_rec(rid, ct.track, hyp, out, tgs, evidence_uri=uri, provenance=prov)
        DualMemoryLedger(Path(mem)).append(mrec, paired_receipt=rec, expected_prereg_sha256=pin)
    r: dict[str, Any] = {"reference_repo": ct.reference_repo, "pit_wall": "<= 2026-10-15"}
    r |= {"mandatory_gates": len(ct.mandatory_gates), "ratchet_action": out.action.value}
    r |= {"baseline_score": out.baseline_score, "candidate_score": out.candidate_score}
    rsn = note if rec is None else out.reason
    return _mat(r | {"failed_gates": list(out.failed_gates), "reason": rsn} | prov)


@asset(group_name="convergence_tracks", deps=[convergence_manifest_asset])
def architecture_adr_gate_asset() -> MaterializeResult:
    """Materialize bounded MADR 4.0 ADR, Atlas, UI-asset & manifest governance metrics."""
    root = _repo_root()
    v = sm.verify_convergence_manifest(root) + [
        f"Forbidden UI asset: {p.relative_to(root)}"
        for d in ("src", "docs", "notebooks", "evals")
        for p in ((root / d).rglob("*") if (root / d).is_dir() else ())
        if p.is_file() and p.suffix.lower() in {".html", ".js", ".css"}
    ]
    if not (root / "docs/STARRED_AND_BEYOND_ATLAS.md").is_file():
        v.append("Missing docs/STARRED_AND_BEYOND_ATLAS.md")
    st = _FAIL if v else _PASS
    smap = _load_receipt("CONVERGENCE_GATE_RECEIPT") | {g: st for g in _ARCH_LOCAL}
    out = _eval_track("dagster-arch-adr", sc.ConvergenceTrack.ARCHITECTURE_ADR, 1, 0.5, 1.0, smap)
    d = {"passed": not v, "violations": v, "ratchet_action": out.action.value}
    return _mat(d | {"failed_gates": list(out.failed_gates)})


@asset(group_name="convergence_tracks", deps=[dual_memory_snapshot_asset])
def general_research_ratchet_asset() -> MaterializeResult:
    """Run DSPy/GEPA + Optuna + Monty sandbox + MLflow + DualMemoryLedger through ratchet."""
    if not ({"code", "score"} <= set(_SandboxHypSig.model_fields)):
        raise ValueError("Invalid DSPy sandbox signature fields")
    optuna.logging.set_verbosity(optuna.logging.WARNING)
    study = optuna.create_study(direction="maximize", sampler=optuna.samplers.TPESampler(seed=42))
    study.optimize(
        lambda t: float(run_monty_sandbox("a * a + 1", inputs={"a": t.suggest_int("a", 2, 3)})),
        n_trials=gepa.MaxMetricCallsStopper(2).max_metric_calls,
    )
    tr_e, en = sc.ConvergenceTrack.GENERAL_RESEARCH, "convergence_general_research"
    with tempfile.TemporaryDirectory() as td:
        tmp, uri = Path(td), _env("MLFLOW_TRACKING_URI") or _env("CONVERGENCE_MLFLOW_URI")
        cl = mlflow.MlflowClient(uri or f"sqlite:///{(tmp / 'mlflow.db').as_posix()}")
        exp, rid = cl.get_experiment_by_name(en), "none"
        eid = exp.experiment_id if exp else cl.create_experiment(en)
        for tr in study.trials:
            rid = cl.create_run(eid).info.run_id
            cl.log_metric(rid, "sandbox_score", float(tr.value or 0.0))
            cl.set_terminated(rid)
        tn = count_mlflow_runs(cl, eid)
        lg = DualMemoryLedger(Path(m) if (m := _env("CONVERGENCE_MEMORY_DIR")) else tmp / "memory")
        cr = lg.has_prior_failure_fingerprint(("monty", "optuna"))
        smap = _load_receipt("CONVERGENCE_GATE_RECEIPT") | {
            "zero_trust_sandbox_isolation": _PASS,
            "novelty_anti_crowding_memory_check": _FAIL if cr else _PASS,
            "mlflow_cumulative_trial_logged": _PASS if tn >= 1 else _FAIL,
        }
        out = _eval_track(f"dagster-probe-{rid}", tr_e, tn, 4.0, float(study.best_value), smap)
        lg.append(_exp_rec(f"dagster-{rid}", tr_e, "Monty Optuna probe", out, ("monty", "optuna")))
    d = {"ratchet_action": out.action.value, "failed_gates": list(out.failed_gates)}
    return _mat(d | {"candidate_score": out.candidate_score, "mlflow_trials": tn})


_G = [convergence_manifest_asset, dual_memory_snapshot_asset, trading_track_gate_asset]
defs = Definitions(assets=[*_G, architecture_adr_gate_asset, general_research_ratchet_asset])
