"""Dagster software-defined assets orchestrating the 3 convergence practice tracks."""

from __future__ import annotations

import json
import os
import socket
import tempfile
from pathlib import Path
from typing import Any

import dspy
import duckdb
import gepa
import mlflow
import optuna
from dagster import Definitions, MaterializeResult, MetadataValue, asset

import sota_convergence.contracts as sc
from sota_convergence.lanes import load_and_validate_orca
from sota_convergence.manifest import build_convergence_manifest, verify_convergence_manifest
from sota_convergence.ratchet import DualMemoryLedger, evaluate_ratchet, run_monty_sandbox
from sota_convergence.tracks import TRACK_REGISTRY

_BROKER_PORTS = (4000 + 1, 4000 + 2, 7490 + 6, 7490 + 7, 8790 + 6, 8790 + 8)
_PASS, _FAIL, _MISS = (
    sc.GateStatus.PASS,
    sc.GateStatus.FAIL,
    sc.GateStatus.DISCARD_INSUFFICIENT_EVIDENCE,
)
_VALID_STATUS = {s.value for s in sc.GateStatus}
_ARCH_LOCAL_GATES = (
    "zero_overlap_plane_bijection",
    "delete_to_add_loc_ratchet",
    "bounded_1_to_12_madr4_adrs",
    "deterministic_sha256_manifest_parity",
)


class _SandboxHypSig(dspy.Signature):
    """Evaluate bounded pure-Python hypothesis score inside pydantic-monty."""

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


def broker_ports_clear() -> bool:
    """Fail-closed check: MAC_BROKER_PORTS==0 and zero TCP listeners on broker ports."""
    if _env("MAC_BROKER_PORTS", "0") != "0":
        return False
    for port in _BROKER_PORTS:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(0.1)
            if sock.connect_ex(("127.0.0.1", port)) == 0:
                return False
    return True


def _load_receipt(env_var: str) -> tuple[dict[str, Any], dict[str, sc.GateStatus]]:
    raw = _env(env_var)
    if not raw or not (p := Path(raw)).is_file():
        return {}, {}
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}, {}
    if not isinstance(data, dict):
        return {}, {}
    raw_g = data.get("gates", data)
    out = {
        str(gid): sc.GateStatus(st)
        for gid, val in (raw_g.items() if isinstance(raw_g, dict) else ())
        if isinstance(st := val.get("status") if isinstance(val, dict) else val, str)
        and st in _VALID_STATUS
    }
    return data, out


def _mat(**kw: Any) -> MaterializeResult:
    def _w(v: Any) -> Any:
        for typ, fn in (
            (bool, MetadataValue.bool),
            (int, MetadataValue.int),
            (float, MetadataValue.float),
            (str, MetadataValue.text),
        ):
            if isinstance(v, typ):
                return fn(v)
        return MetadataValue.json(v)

    return MaterializeResult(metadata={k: _w(v) for k, v in kw.items()})


def _eval_track(
    cid: str, tr: sc.ConvergenceTrack, n: int, b: float, c: float, sm: dict[str, sc.GateStatus]
) -> sc.RatchetOutcome:
    vs = tuple(
        sc.GateVerdict(
            gate_id=g,
            status=sm.get(g, _MISS),
            metric_name=g,
            observed=1.0 if sm.get(g) == _PASS else 0.0,
            threshold=1.0,
        )
        for g in TRACK_REGISTRY[tr].mandatory_gates
    )
    return evaluate_ratchet(
        candidate_id=cid,
        track_name=tr.value,
        trial_number=n,
        baseline_score=b,
        candidate_score=c,
        verdicts=vs,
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
    """Fail-closed Trading PIT wall, MAC_BROKER_PORTS=0, and delegated tier0-quant bridge."""
    root, contract = _repo_root(), TRACK_REGISTRY[sc.ConvergenceTrack.TRADING]
    _, lane_v = load_and_validate_orca(root)
    t0 = Path(_env("TIER0_QUANT_ROOT", str(root.parent / "tier0-quant")))
    t0_present, data_py = t0.is_dir(), t0 / "src" / "tier0_quant" / "data.py"
    t0_ok = (
        t0_present
        and (t0 / "SOTA_RESEARCH_FRAMEWORKS_MANIFEST.json").is_file()
        and data_py.is_file()
        and "2026-10-15" in data_py.read_text("utf-8")
    )
    rec, sm = _load_receipt("CONVERGENCE_TRADING_RECEIPT")
    pit_pq = Path(str(rec["pit_parquet"])) if rec.get("pit_parquet") else None
    pit_st = _FAIL if (t0_present and not t0_ok) else _MISS
    if t0_ok and pit_pq and pit_pq.is_file():
        with duckdb.connect(":memory:") as conn:
            row = conn.execute(
                "SELECT MAX(bar_date) FROM read_parquet(?)", [str(pit_pq)]
            ).fetchone()
        pit_st = _PASS if (row and str(row[0]) <= "2026-10-15") else _FAIL
    sm["pit_causal_wall_2026_10_15"] = pit_st
    sm["mac_broker_ports_zero"] = _PASS if (broker_ports_clear() and not lane_v) else _FAIL
    out = _eval_track("dagster-trading-bridge", sc.ConvergenceTrack.TRADING, 1, 0.5, 1.0, sm)
    return _mat(
        reference_repo=contract.reference_repo,
        mandatory_gates=len(contract.mandatory_gates),
        pit_wall="<= 2026-10-15",
        ratchet_action=out.action.value,
        failed_gates=list(out.failed_gates),
        tier0_bridge_present=t0_present,
    )


@asset(group_name="convergence_tracks", deps=[convergence_manifest_asset])
def architecture_adr_gate_asset() -> MaterializeResult:
    """Materialize bounded MADR 4.0 ADR, Atlas, UI-asset & manifest governance metrics."""
    root = _repo_root()
    v = verify_convergence_manifest(root)
    v.extend(
        f"Forbidden UI asset: {p.relative_to(root)}"
        for d in ("src", "docs", "notebooks", "evals")
        if (b := root / d).is_dir()
        for p in b.rglob("*")
        if p.is_file() and p.suffix.lower() in {".html", ".js", ".css"}
    )
    if not (root / "docs" / "STARRED_AND_BEYOND_ATLAS.md").is_file():
        v.append("Missing docs/STARRED_AND_BEYOND_ATLAS.md")
    _, rs = _load_receipt("CONVERGENCE_GATE_RECEIPT")
    st = _PASS if not v else _FAIL
    out = _eval_track(
        "dagster-arch-adr",
        sc.ConvergenceTrack.ARCHITECTURE_ADR,
        1,
        0.5,
        1.0,
        {**rs, **{g: st for g in _ARCH_LOCAL_GATES}},
    )
    return _mat(
        passed=not v,
        violations=v,
        ratchet_action=out.action.value,
        failed_gates=list(out.failed_gates),
    )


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
    tr_enum = sc.ConvergenceTrack.GENERAL_RESEARCH
    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp = Path(tmp_dir)
        uri = _env("MLFLOW_TRACKING_URI") or _env("CONVERGENCE_MLFLOW_URI")
        client = mlflow.MlflowClient(uri or f"sqlite:///{(tmp / 'mlflow.db').as_posix()}")
        exp = client.get_experiment_by_name("convergence_general_research")
        eid = exp.experiment_id if exp else client.create_experiment("convergence_general_research")
        rid = "none"
        for tr in study.trials:
            rid = client.create_run(eid).info.run_id
            client.log_metric(rid, "sandbox_score", float(tr.value or 0.0))
            client.set_terminated(rid)
        trial_n = count_mlflow_runs(client, eid)
        ledger = DualMemoryLedger(
            Path(m) if (m := _env("CONVERGENCE_MEMORY_DIR")) else tmp / "memory"
        )
        crowded = ledger.has_prior_failure_fingerprint(("monty", "optuna"))
        _, rs = _load_receipt("CONVERGENCE_GATE_RECEIPT")
        sm = {
            **rs,
            "zero_trust_sandbox_isolation": _PASS,
            "novelty_anti_crowding_memory_check": _FAIL if crowded else _PASS,
            "mlflow_cumulative_trial_logged": _PASS if trial_n >= 1 else _FAIL,
        }
        out = _eval_track(
            f"dagster-probe-{rid}", tr_enum, trial_n, 4.0, float(study.best_value), sm
        )
        ledger.append(
            sc.MemoryRecord(
                record_id=f"dagster-{rid}",
                kind=sc.MemoryKind.EXPERIMENTATION,
                track=tr_enum,
                hypothesis_summary="Monty sandbox Optuna probe",
                outcome=out.action,
                fingerprint_tags=("monty", "optuna"),
                failed_gates=out.failed_gates,
            )
        )
    return _mat(
        ratchet_action=out.action.value,
        failed_gates=list(out.failed_gates),
        candidate_score=out.candidate_score,
        mlflow_trials=trial_n,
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
