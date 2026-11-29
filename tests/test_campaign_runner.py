"""End-to-end tests for the reusable multi-track convergence campaign CLI."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

from sota_convergence.contracts import MemoryKind, RatchetAction
from sota_convergence.ratchet import DualMemoryLedger

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPT = REPO_ROOT / "scripts" / "run_convergence_campaign.py"


def _run_cli(args: list[str]) -> dict[str, Any]:
    proc = subprocess.run(
        [sys.executable, str(SCRIPT), *args],
        cwd=REPO_ROOT,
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
