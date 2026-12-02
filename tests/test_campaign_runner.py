"""End-to-end tests for the reusable multi-track convergence campaign CLI."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
from scripts import run_convergence_campaign as campaign_mod

from sota_convergence.contracts import (
    ConvergenceTrack,
    GateStatus,
    MemoryKind,
    RatchetAction,
)
from sota_convergence.ratchet import DualMemoryLedger
from sota_convergence.tracks import TRACK_REGISTRY

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPT = REPO_ROOT / "scripts" / "run_convergence_campaign.py"
_TRADING_NON_LOCAL_GATES = tuple(
    g
    for g in TRACK_REGISTRY[ConvergenceTrack.TRADING].mandatory_gates
    if g != "mac_broker_ports_zero"
)


def _run_cli(args: list[str], *, env: dict[str, str] | None = None) -> dict[str, Any]:
    proc = subprocess.run(
        [sys.executable, str(SCRIPT), *args],
        cwd=REPO_ROOT,
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )
    return json.loads(proc.stdout)


def test_campaign_runner_fail_closed_unbacked_and_smoke_probe(tmp_path: Path) -> None:
    mlflow_db = tmp_path / "mlflow.db"
    optuna_db = tmp_path / "optuna.db"
    mem_dir = tmp_path / "memory"

    unbacked = _run_cli(
        [
            "--topic",
            "pytest-unbacked",
            "--cluster",
            "quadratic-search",
            "--track",
            "GENERAL_RESEARCH",
            "--hypothesis",
            "Unbacked run without external literature/eval receipts must fail closed.",
            "--code",
            "alpha * alpha + 1.0",
            "--baseline",
            "4.0",
            "--trials",
            "2",
            "--tags",
            "unbacked,probe",
            "--mlflow-uri",
            f"sqlite:///{mlflow_db.as_posix()}",
            "--optuna-db",
            str(optuna_db),
            "--memory-dir",
            str(mem_dir),
        ]
    )
    assert unbacked["action"] == RatchetAction.REVERT.value
    assert unbacked["promotion_eligible"] is False
    assert any(
        str(g).startswith("grounded_literature_zero_phantom_citations:DISCARD")
        for g in unbacked["failed_gates"]
    )
    assert any(
        str(g).startswith("multi_trial_state_based_eval_pass:DISCARD")
        for g in unbacked["failed_gates"]
    )

    smoke = _run_cli(
        [
            "--topic",
            "pytest-smoke",
            "--cluster",
            "quadratic-search",
            "--track",
            "GENERAL_RESEARCH",
            "--hypothesis",
            "Smoke probe mode explicitly marks non-promotable runs.",
            "--code",
            "alpha * alpha + 1.0",
            "--baseline",
            "4.0",
            "--trials",
            "1",
            "--tags",
            "smoke,probe",
            "--smoke",
            "--mlflow-uri",
            f"sqlite:///{mlflow_db.as_posix()}",
            "--optuna-db",
            str(optuna_db),
            "--memory-dir",
            str(mem_dir),
            "--no-ideation-record",
        ]
    )
    assert smoke["mode"] == "smoke_probe"
    assert smoke["promotion_eligible"] is False
    assert smoke["action"] == RatchetAction.REVERT.value


def test_campaign_runner_keep_with_verified_gate_receipt(tmp_path: Path) -> None:
    mlflow_db = tmp_path / "mlflow.db"
    optuna_db = tmp_path / "optuna.db"
    mem_dir = tmp_path / "memory"
    receipt_p = tmp_path / "gate_receipt.json"
    receipt_p.write_text(
        json.dumps(
            {
                "gates": {
                    "grounded_literature_zero_phantom_citations": "PASS",
                    "multi_trial_state_based_eval_pass": "PASS",
                }
            }
        ),
        encoding="utf-8",
    )

    receipt = _run_cli(
        [
            "--topic",
            "pytest-general",
            "--cluster",
            "quadratic-search",
            "--track",
            "GENERAL_RESEARCH",
            "--hypothesis",
            "Maximize alpha squared plus one inside Monty sandbox.",
            "--code",
            "alpha * alpha + 1.0",
            "--baseline",
            "4.0",
            "--trials",
            "3",
            "--tags",
            "monty,optuna,quadratic",
            "--gate-receipt",
            str(receipt_p),
            "--mlflow-uri",
            f"sqlite:///{mlflow_db.as_posix()}",
            "--optuna-db",
            str(optuna_db),
            "--memory-dir",
            str(mem_dir),
        ]
    )

    assert receipt["action"] == RatchetAction.KEEP.value
    assert receipt["promotion_eligible"] is True
    assert receipt["trial_number"] == 3
    assert float(str(receipt["candidate_score"])) > 4.0
    assert receipt["crowded"] is False
    assert mlflow_db.is_file()
    assert optuna_db.is_file()

    ledger = DualMemoryLedger(mem_dir)
    assert len(ledger.load(MemoryKind.IDEATION)) == 1
    assert len(ledger.load(MemoryKind.EXPERIMENTATION)) == 1


def test_campaign_runner_anti_crowding_and_sandbox_escape_revert(tmp_path: Path) -> None:
    mlflow_db = tmp_path / "mlflow.db"
    optuna_db = tmp_path / "optuna.db"
    mem_dir = tmp_path / "memory"

    escape_receipt = _run_cli(
        [
            "--topic",
            "pytest-escape",
            "--cluster",
            "sandbox-probe",
            "--track",
            "GENERAL_RESEARCH",
            "--hypothesis",
            "Attempt disallowed host os import inside sandbox.",
            "--code",
            "import os\nos.listdir('.')",
            "--baseline",
            "1.0",
            "--trials",
            "1",
            "--tags",
            "bad-escape,host-probe",
            "--mlflow-uri",
            f"sqlite:///{mlflow_db.as_posix()}",
            "--optuna-db",
            str(optuna_db),
            "--memory-dir",
            str(mem_dir),
            "--no-ideation-record",
        ]
    )
    assert escape_receipt["action"] == RatchetAction.REVERT.value
    assert any(
        str(gate).startswith("zero_trust_sandbox_isolation:")
        for gate in escape_receipt["failed_gates"]
    )

    crowded_receipt = _run_cli(
        [
            "--topic",
            "pytest-crowded",
            "--cluster",
            "sandbox-probe",
            "--track",
            "GENERAL_RESEARCH",
            "--hypothesis",
            "Retry exact failed tag fingerprint to verify anti-crowding block.",
            "--code",
            "alpha + 10.0",
            "--baseline",
            "1.0",
            "--trials",
            "1",
            "--tags",
            "host-probe,bad-escape",
            "--mlflow-uri",
            f"sqlite:///{mlflow_db.as_posix()}",
            "--optuna-db",
            str(optuna_db),
            "--memory-dir",
            str(mem_dir),
        ]
    )
    assert crowded_receipt["crowded"] is True
    assert crowded_receipt["action"] == RatchetAction.REVERT.value
    assert any(
        str(gate).startswith("novelty_anti_crowding_memory_check:")
        for gate in crowded_receipt["failed_gates"]
    )


def test_campaign_runner_trading_refuses_bare_pass_gate_receipt(tmp_path: Path) -> None:
    mlflow_db = tmp_path / "mlflow.db"
    optuna_db = tmp_path / "optuna.db"
    mem_dir = tmp_path / "memory"
    receipt_p = tmp_path / "trading_all_pass.json"
    receipt_p.write_text(
        json.dumps(
            {"gates": {g: "PASS" for g in TRACK_REGISTRY[ConvergenceTrack.TRADING].mandatory_gates}}
        ),
        encoding="utf-8",
    )

    base_args = [
        "--topic",
        "pytest-trading-bare-pass",
        "--cluster",
        "trading-falsification",
        "--track",
        "TRADING",
        "--hypothesis",
        "Attempt TRADING KEEP via bare PASS receipt and positive Monty score.",
        "--code",
        "alpha * alpha + 100.0",
        "--baseline",
        "1.0",
        "--trials",
        "2",
        "--tags",
        "trading,bare-pass",
        "--gate-receipt",
        str(receipt_p),
        "--mlflow-uri",
        f"sqlite:///{mlflow_db.as_posix()}",
        "--optuna-db",
        str(optuna_db),
        "--memory-dir",
        str(mem_dir),
    ]
    env = {**os.environ, "MAC_BROKER_PORTS": "0"}
    for extra in ([], ["--smoke"]):
        proc = subprocess.run(
            [sys.executable, str(SCRIPT), *base_args, *extra],
            cwd=REPO_ROOT,
            env=env,
            check=False,
            capture_output=True,
            text=True,
        )
        assert proc.returncode == 2, f"Expected refusal rc=2, got {proc.returncode}: {proc.stdout}"
        assert proc.stdout.strip() == ""
        assert "[REFUSED]" in proc.stderr
        assert "ADR-0011" in proc.stderr

    # Malformed JSON on GENERAL_RESEARCH must remain uncaught (rc=1, not TRADING refusal rc=2).
    bad_json = tmp_path / "malformed_receipt.json"
    bad_json.write_text("{not valid json", encoding="utf-8")
    bad_proc = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "--topic",
            "pytest-bad-json",
            "--cluster",
            "general-search",
            "--track",
            "GENERAL_RESEARCH",
            "--hypothesis",
            "Malformed JSON receipt must fail with uncaught rc=1.",
            "--code",
            "alpha + 1.0",
            "--baseline",
            "0.0",
            "--trials",
            "1",
            "--gate-receipt",
            str(bad_json),
            "--mlflow-uri",
            f"sqlite:///{mlflow_db.as_posix()}",
            "--optuna-db",
            str(optuna_db),
            "--memory-dir",
            str(mem_dir),
        ],
        cwd=REPO_ROOT,
        env=env,
        check=False,
        capture_output=True,
        text=True,
    )
    assert bad_proc.returncode == 1, f"Expected uncaught rc=1, got {bad_proc.returncode}"
    assert "[REFUSED]" not in bad_proc.stderr

    with pytest.raises(ValueError, match="ADR-0011"):
        campaign_mod.run_campaign(base_args)

    ledger = DualMemoryLedger(mem_dir)
    assert ledger.load() == []

    # Defense in depth: _build_verdicts itself rejects bare PASS receipt entries on TRADING.
    verdicts = campaign_mod._build_verdicts(
        repo_root=REPO_ROOT,
        track=ConvergenceTrack.TRADING,
        crowded=False,
        sandbox_failed=False,
        trial_n=2,
        best_score=999.0,
        receipt={g: (GateStatus.PASS, 1.0, "caller PASS") for g in _TRADING_NON_LOCAL_GATES},
    )
    by_id = {v.gate_id: v for v in verdicts}
    for gid in _TRADING_NON_LOCAL_GATES:
        assert by_id[gid].status == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE
        assert by_id[gid].observed is None
        assert "ADR-0011" in by_id[gid].notes


def test_campaign_runner_trading_without_receipt_fails_closed_no_score_improvement(
    tmp_path: Path,
) -> None:
    mlflow_db = tmp_path / "mlflow.db"
    optuna_db = tmp_path / "optuna.db"
    mem_dir = tmp_path / "memory"
    common = [
        "--topic",
        "pytest-trading-unbacked",
        "--cluster",
        "trading-falsification",
        "--track",
        "TRADING",
        "--hypothesis",
        "Monty score improvement must never manufacture TRADING KEEP.",
        "--code",
        "alpha * alpha + 100.0",
        "--baseline",
        "1.0",
        "--trials",
        "2",
        "--tags",
        "trading,unbacked",
        "--mlflow-uri",
        f"sqlite:///{mlflow_db.as_posix()}",
        "--optuna-db",
        str(optuna_db),
        "--memory-dir",
        str(mem_dir),
    ]

    res = _run_cli(common, env={**os.environ, "MAC_BROKER_PORTS": "0"})
    assert res["action"] == RatchetAction.REVERT.value
    assert res["promotion_eligible"] is False
    assert res["baseline_score"] == 0.0
    assert res["candidate_score"] == 0.0
    assert "ADR-0011" in str(res.get("reason", ""))
    assert not any(str(g).startswith("mac_broker_ports_zero:") for g in res["failed_gates"])
    for gid in _TRADING_NON_LOCAL_GATES:
        assert f"{gid}:{GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value}" in res["failed_gates"]

    ledger = DualMemoryLedger(mem_dir)
    records = ledger.load()
    assert len(records) == 2
    assert all(rec.outcome == RatchetAction.REVERT for rec in records)
    assert not any(
        rec.track == ConvergenceTrack.TRADING and rec.outcome == RatchetAction.KEEP
        for rec in records
    )

    bad_ports = _run_cli(
        [*common, "--no-ideation-record"], env={**os.environ, "MAC_BROKER_PORTS": "1"}
    )
    assert bad_ports["action"] == RatchetAction.REVERT.value
    assert f"mac_broker_ports_zero:{GateStatus.FAIL.value}" in bad_ports["failed_gates"]


def test_campaign_runner_architecture_adr_unbacked_and_receipt_backed(tmp_path: Path) -> None:
    mlflow_db = tmp_path / "mlflow.db"
    optuna_db = tmp_path / "optuna.db"
    mem_dir = tmp_path / "memory"
    common = [
        "--topic",
        "pytest-arch-adr",
        "--cluster",
        "architecture-governance",
        "--track",
        "ARCHITECTURE_ADR",
        "--hypothesis",
        "Verify ARCHITECTURE_ADR campaign track remains functional.",
        "--code",
        "alpha * alpha + 1.0",
        "--baseline",
        "4.0",
        "--trials",
        "2",
        "--tags",
        "arch,adr",
        "--mlflow-uri",
        f"sqlite:///{mlflow_db.as_posix()}",
        "--optuna-db",
        str(optuna_db),
        "--memory-dir",
        str(mem_dir),
    ]

    unbacked = _run_cli([*common, "--no-ideation-record"])
    assert unbacked["action"] == RatchetAction.REVERT.value
    assert unbacked["promotion_eligible"] is False
    assert (
        f"ast_grep_ruff_ty_shellcheck_gitleaks:{GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value}"
        in unbacked["failed_gates"]
    )
    assert (
        f"zensical_strict_portal_build:{GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value}"
        in unbacked["failed_gates"]
    )

    receipt_p = tmp_path / "arch_receipt.json"
    receipt_p.write_text(
        json.dumps(
            {
                "gates": {
                    "ast_grep_ruff_ty_shellcheck_gitleaks": "PASS",
                    "zensical_strict_portal_build": "PASS",
                }
            }
        ),
        encoding="utf-8",
    )
    backed = _run_cli([*common, "--gate-receipt", str(receipt_p)])
    assert backed["action"] == RatchetAction.KEEP.value
    assert backed["promotion_eligible"] is True
    assert backed["failed_gates"] == []
    assert float(str(backed["candidate_score"])) > 4.0
