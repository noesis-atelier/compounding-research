"""End-to-end tests for pinned trading_prereg.v1.json and S5 paired-verdict TRADING ratchet."""

from __future__ import annotations

import copy
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any, cast

import pytest
from dagster import MaterializeResult, MetadataValue
from scripts.backtest_manifest_types import PREWALL_WALL_NS, ConsumerConfig
from scripts.backtest_receipt_store import select_verified_trading_receipt
from scripts.verify_backtest_manifest import load_prereg_config
from scripts.verify_backtest_manifest import main as verify_main
from tests.test_manifest_verifier import _make_cell, _valid_holdout_manifest, _valid_long_manifest

import sota_convergence.definitions as definitions_mod
import sota_convergence.ratchet as ratchet_mod
from sota_convergence.contracts import (
    ConvergenceTrack,
    GateStatus,
    GateVerdict,
    MemoryKind,
    MemoryRecord,
    RatchetAction,
    VerifiedPairedReceipt,
)
from sota_convergence.manifest import load_sealed_prereg_sha256
from sota_convergence.ratchet import DualMemoryLedger, evaluate_ratchet
from sota_convergence.tracks import TRACK_REGISTRY

REPO_ROOT = Path(__file__).resolve().parents[1]
PREREG_PATH = REPO_ROOT / "configs" / "trading_prereg.v1.json"
CAMPAIGN_SCRIPT = REPO_ROOT / "scripts" / "run_convergence_campaign.py"

PREREG_FIT_START_NS = 1_706_659_200_000_000_000  # 2024-01-31T00:00:00Z
PREREG_FIT_END_NS = 1_790_899_199_999_999_999  # 2026-10-01T23:59:59.999999999Z
PREREG_HOLDOUT_START_NS = 1_790_899_200_000_000_000  # 2026-10-02T00:00:00Z
PREREG_HOLDOUT_END_NS = PREWALL_WALL_NS  # 2026-10-15T23:59:59.999999999Z
IGNITION_SRC_SHA = "f15c5606352ca98f21e49e015ddb59bd90ab99903ccab2779c13e5f021e9d525"
REVERSAL_SRC_SHA = "a75a0124afe7be428cc50231029e1656c6e73290a5bfc7c1f6ce4a16ee48d050"
PARAMS_SHA = "df4037dd76c686822b1c2557c34248e0a9de85e927c92774091723c91b77e961"
REGISTERED_CELLS = (
    "legs.ignition.long",
    "legs.ignition.short",
    "legs.ignition.combined",
    "legs.reversal.long",
    "legs.reversal.short",
    "legs.reversal.combined",
)
EXPECTED_SESSIONS = [
    "2026-10-02",
    "2026-10-05",
    "2026-10-06",
    "2026-10-07",
    "2026-10-08",
    "2026-10-09",
    "2026-10-12",
    "2026-10-13",
    "2026-10-14",
    "2026-10-15",
]


def _passing_trading_verdicts() -> tuple[GateVerdict, ...]:
    return tuple(
        GateVerdict(gate_id=g, status=GateStatus.PASS, metric_name=g)
        for g in TRACK_REGISTRY[ConvergenceTrack.TRADING].mandatory_gates
    )


def _prereg_cells(*, model_short_borrow: bool = True) -> list[dict[str, Any]]:
    specs = (
        (
            "legs.ignition.long",
            "noesis.playback.mtf_ignition.v1",
            IGNITION_SRC_SHA,
            "IGNITION",
            "LONG",
        ),
        (
            "legs.ignition.short",
            "noesis.playback.mtf_ignition.v1",
            IGNITION_SRC_SHA,
            "IGNITION",
            "SHORT",
        ),
        (
            "legs.ignition.combined",
            "noesis.playback.mtf_ignition.v1",
            IGNITION_SRC_SHA,
            "IGNITION",
            "COMBINED",
        ),
        (
            "legs.reversal.long",
            "noesis.playback.mtf_reversal.v1",
            REVERSAL_SRC_SHA,
            "REVERSAL",
            "LONG",
        ),
        (
            "legs.reversal.short",
            "noesis.playback.mtf_reversal.v1",
            REVERSAL_SRC_SHA,
            "REVERSAL",
            "SHORT",
        ),
        (
            "legs.reversal.combined",
            "noesis.playback.mtf_reversal.v1",
            REVERSAL_SRC_SHA,
            "REVERSAL",
            "COMBINED",
        ),
    )
    cells: list[dict[str, Any]] = []
    for cid, did, src_sha, kind, direction in specs:
        needs_borrow = direction in ("SHORT", "COMBINED")
        borrow = 12.5 if (needs_borrow and model_short_borrow) else None
        locate = (
            "GC_LOCATE_V1"
            if (needs_borrow and model_short_borrow)
            else ("UNMODELED" if needs_borrow else None)
        )
        cell = _make_cell(
            cell_id=cid,
            definition_id=did,
            src_sha=src_sha,
            kind=kind,
            direction=direction,
            include_holdout=False,
            borrow_cost_bps=borrow,
            locate_model=locate,
        )
        cell["min_input_ts_ns"] = PREREG_FIT_START_NS
        cell["min_label_start_ns"] = PREREG_FIT_START_NS
        cell["source_start_date"] = "2024-01-31"
        cell["label_start_date"] = "2024-01-31"
        cells.append(cell)
    return cells


def _build_prereg_pair(
    work_dir: Path,
    *,
    prereg_sha: str,
    model_short_borrow: bool = True,
    pbo_2x: float = 0.20,
) -> tuple[Path, str, Path, str]:
    work_dir.mkdir(parents=True, exist_ok=True)
    fit = _valid_long_manifest(include_holdout=False)
    fit["prereg_sha256"] = prereg_sha
    fit["registered_cell_ids"] = list(REGISTERED_CELLS)
    fit["split_config"].update(
        fit_start_ns=PREREG_FIT_START_NS,
        fit_end_ns=PREREG_FIT_END_NS,
        holdout_start_ns=PREREG_HOLDOUT_START_NS,
        holdout_end_ns=PREREG_HOLDOUT_END_NS,
        wall_ns=PREWALL_WALL_NS,
    )
    fit["cells"] = _prereg_cells(model_short_borrow=model_short_borrow)
    for cell in fit["cells"]:
        cell["2x"]["pbo"] = pbo_2x
    for tier in ("1x", "2x"):
        fit["joint_spa"][tier]["spa_n_models"] = 6
        fit["joint_spa"][tier]["cell_ids"] = list(REGISTERED_CELLS)
    fit_path = work_dir / "fit.json"
    fit_path.write_text(json.dumps(fit), encoding="utf-8")
    fit_sha = hashlib.sha256(fit_path.read_bytes()).hexdigest()

    hold = _valid_holdout_manifest(fit_sha)
    hold["prereg_sha256"] = prereg_sha
    hold["registered_cell_ids"] = list(REGISTERED_CELLS)
    hold["split_config"].update(
        fit_start_ns=PREREG_FIT_START_NS,
        fit_end_ns=PREREG_FIT_END_NS,
        holdout_start_ns=PREREG_HOLDOUT_START_NS,
        holdout_end_ns=PREREG_HOLDOUT_END_NS,
        wall_ns=PREWALL_WALL_NS,
    )
    hold["cells"] = copy.deepcopy(fit["cells"])
    for cell in hold["cells"]:
        cell["min_input_ts_ns"] = PREREG_HOLDOUT_START_NS
        cell["min_label_start_ns"] = PREREG_HOLDOUT_START_NS
        cell["max_input_ts_ns"] = PREREG_HOLDOUT_END_NS - 3_600_000_000_000
        cell["max_label_end_ns"] = PREREG_HOLDOUT_END_NS
        cell["source_start_date"] = "2026-10-02"
        cell["source_end_date"] = "2026-10-15"
        cell["label_start_date"] = "2026-10-02"
        cell["label_end_date"] = "2026-10-15"
    for tier in ("1x", "2x"):
        hold["joint_spa"][tier]["spa_n_models"] = 6
        hold["joint_spa"][tier]["cell_ids"] = list(REGISTERED_CELLS)
        hold["joint_spa"][tier]["spa_n_dates"] = 10
    hold_path = work_dir / "holdout.json"
    hold_path.write_text(json.dumps(hold), encoding="utf-8")
    hold_sha = hashlib.sha256(hold_path.read_bytes()).hexdigest()
    return fit_path, fit_sha, hold_path, hold_sha


def _emit_prereg_verdict(
    work_dir: Path,
    receipts_dir: Path,
    *,
    prereg_sha: str | None = None,
    config_overrides: dict[str, Any] | None = None,
    model_short_borrow: bool = True,
    pbo_2x: float = 0.20,
    output_name: str = "paired_verdict.json",
) -> tuple[int, Path, str, str]:
    actual_prereg_sha = prereg_sha or hashlib.sha256(PREREG_PATH.read_bytes()).hexdigest()
    fit_path, fit_sha, hold_path, hold_sha = _build_prereg_pair(
        work_dir,
        prereg_sha=actual_prereg_sha,
        model_short_borrow=model_short_borrow,
        pbo_2x=pbo_2x,
    )
    cfg_path = work_dir / "run_cfg.json"
    cfg_path.write_text(
        json.dumps({"expected_reconciled_trials": 176, **(config_overrides or {})}),
        encoding="utf-8",
    )
    out_path = receipts_dir / output_name
    rc = verify_main(
        [
            "--manifest",
            str(fit_path),
            "--expected-sha256",
            fit_sha,
            "--holdout-manifest",
            str(hold_path),
            "--holdout-sha256",
            hold_sha,
            "--prereg-file",
            str(PREREG_PATH),
            "--config",
            str(cfg_path),
            "--output",
            str(out_path),
        ]
    )
    return rc, out_path, fit_sha, hold_sha


def test_trading_prereg_v1_contract_and_manifest_seal() -> None:
    assert PREREG_PATH.is_file()
    raw = PREREG_PATH.read_bytes()
    data = json.loads(raw.decode("utf-8"))
    assert raw.decode("utf-8") == json.dumps(data, indent=2, sort_keys=True) + "\n"
    assert data["schema_version"] == "tier0.compounding-trading-prereg.v1"
    assert data["cutoff_date"] == "2026-10-15"
    assert data["cutoff_end_ns"] == PREWALL_WALL_NS

    fw = data["fit_window"]
    assert fw["start_date"] == "2024-01-31"
    assert fw["start_ns_inclusive"] == PREREG_FIT_START_NS
    assert fw["end_date"] == "2026-10-01"
    assert fw["end_ns_inclusive"] == PREREG_FIT_END_NS
    assert fw["excluded_warmup"] == ["2024-01-02", "2024-01-30"]
    assert fw["excluded_s0_block"] == ["2020-01-02", "2023-12-29"]

    hw = data["holdout_window"]
    assert hw["start_date"] == "2026-10-02"
    assert hw["start_ns_inclusive"] == PREREG_HOLDOUT_START_NS
    assert hw["end_date"] == "2026-10-15"
    assert hw["end_ns_inclusive"] == PREREG_HOLDOUT_END_NS
    assert hw["session_count"] == 10
    assert hw["sessions"] == EXPECTED_SESSIONS

    ig = data["strategies"]["noesis.playback.mtf_ignition.v1"]
    assert ig["definition_source_sha256"] == IGNITION_SRC_SHA
    assert ig["definition_params_sha256"] == PARAMS_SHA
    assert ig["trigger_timeframe"] == "1m"
    assert ig["mtf_context"] == ["1m", "5m", "15m", "1h", "1D"]

    rv = data["strategies"]["noesis.playback.mtf_reversal.v1"]
    assert rv["definition_source_sha256"] == REVERSAL_SRC_SHA
    assert rv["definition_params_sha256"] == PARAMS_SHA
    assert rv["trigger_timeframe"] == "1m"
    assert rv["confirmation"] == "brk_idx offset 0..3 on 1m/5m EMA5 and VWAP"

    assert tuple(data["registered_cells"]) == REGISTERED_CELLS
    assert data["early_entry_control"] == {"control_delay_bars": 5, "trigger_bar_minutes": 1}

    cc_raw = dict(data["consumer_config"])
    cc_raw["expected_cell_ids"] = tuple(cc_raw["expected_cell_ids"])
    cfg = ConsumerConfig.model_validate(cc_raw)
    assert cfg.pbo_max == 0.25
    assert cfg.dsr_min == 0.95
    assert cfg.spa_alpha == 0.05
    assert cfg.min_mean_bps_2x == 0.0
    assert cfg.holdout_min_mean_bps_2x == 0.0
    assert cfg.stress_min_mean_bps_2x == 0.0
    assert cfg.require_early_entry is True
    assert cfg.control_entry_delay_bars == 5

    actual_sha = hashlib.sha256(raw).hexdigest()
    sealed = json.loads((REPO_ROOT / "SOTA_CONVERGENCE_MANIFEST.json").read_text("utf-8"))
    assert sealed["inputs_sha256"]["trading_prereg_v1"] == actual_sha
    assert load_sealed_prereg_sha256(REPO_ROOT) == actual_sha


def test_verify_backtest_manifest_prereg_file_and_short_fail_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    cfg, prereg_sha = load_prereg_config(PREREG_PATH)
    assert prereg_sha == hashlib.sha256(PREREG_PATH.read_bytes()).hexdigest()
    assert cfg.expected_prereg_sha256 == prereg_sha
    assert cfg.control_entry_delay_bars == 5
    assert cfg.pbo_max == 0.25
    assert cfg.expected_fit_end_ns == PREREG_FIT_END_NS
    assert cfg.expected_holdout_start_ns == PREREG_HOLDOUT_START_NS

    # Full 6-cell pair with modeled borrow passes.
    receipts = tmp_path / "receipts"
    receipts.mkdir()
    rc, out_path, fit_sha, hold_sha = _emit_prereg_verdict(tmp_path / "ok", receipts)
    assert rc == 0
    verdict = json.loads(out_path.read_text("utf-8"))
    assert verdict["paired_admission_passed"] is True
    assert verdict["export_eligible"] is False
    assert verdict["prereg_sha256"] == prereg_sha
    assert verdict["manifest_sha256"] == fit_sha
    assert verdict["holdout_manifest_sha256"] == hold_sha

    # SHORT cells with unmodeled borrow remain fail-closed.
    unmodeled_dir = tmp_path / "unmodeled"
    unmodeled_dir.mkdir()
    rc_short, short_out, _, _ = _emit_prereg_verdict(
        tmp_path / "short_work", unmodeled_dir, model_short_borrow=False
    )
    assert rc_short == 1
    short_v = json.loads(short_out.read_text("utf-8"))
    assert short_v["paired_admission_passed"] is False
    by_id = {c["cell_id"]: c for c in short_v["cells"]}
    assert by_id["legs.ignition.long"]["paired_admission_passed"] is True
    assert by_id["legs.reversal.long"]["paired_admission_passed"] is True
    assert by_id["legs.ignition.short"]["paired_admission_passed"] is False
    assert by_id["legs.reversal.short"]["paired_admission_passed"] is False

    # Config cannot loosen prereg pbo_max=0.25 to 0.50 (stricter wins).
    loosen_work = tmp_path / "loosen_work"
    loosen_work.mkdir()
    loosen_out = tmp_path / "loosen_receipts"
    loosen_out.mkdir()
    rc_loosen, _, _, _ = _emit_prereg_verdict(
        loosen_work, loosen_out, config_overrides={"pbo_max": 0.50}, pbo_2x=0.30
    )
    assert rc_loosen == 1

    # Config tightening pbo_max=0.15 below prereg 0.25 applies stricter 0.15.
    tight_work = tmp_path / "tight_work"
    tight_work.mkdir()
    tight_out = tmp_path / "tight_receipts"
    tight_out.mkdir()
    rc_tight, _, _, _ = _emit_prereg_verdict(
        tight_work, tight_out, config_overrides={"pbo_max": 0.15}, pbo_2x=0.20
    )
    assert rc_tight == 1

    # Config contradicting a pinned prereg field (e.g. fit window or control delay) -> rc=2.
    bad_cfg_work = tmp_path / "bad_cfg_work"
    bad_cfg_work.mkdir()
    bad_cfg_out = tmp_path / "bad_cfg_out"
    bad_cfg_out.mkdir()
    rc_pin_err, _, _, _ = _emit_prereg_verdict(
        bad_cfg_work, bad_cfg_out, config_overrides={"control_entry_delay_bars": 10}
    )
    assert rc_pin_err == 2

    # Strategy source digest tampering under --prereg-file -> rc=2 refusal.
    tamper_dir = tmp_path / "tamper_strat"
    tamper_dir.mkdir()
    fit_p, _, hold_p, hold_s = _build_prereg_pair(tamper_dir, prereg_sha=prereg_sha)
    fit_data = json.loads(fit_p.read_text("utf-8"))
    fit_data["cells"][0]["definition_source_sha256"] = "a" * 64
    fit_p.write_text(json.dumps(fit_data), encoding="utf-8")
    tampered_fit_sha = hashlib.sha256(fit_p.read_bytes()).hexdigest()
    hold_data = json.loads(hold_p.read_text("utf-8"))
    hold_data["fit_manifest_sha256"] = tampered_fit_sha
    hold_data["cells"][0]["definition_source_sha256"] = "a" * 64
    hold_p.write_text(json.dumps(hold_data), encoding="utf-8")
    tampered_hold_sha = hashlib.sha256(hold_p.read_bytes()).hexdigest()
    cfg_p = tamper_dir / "cfg.json"
    cfg_p.write_text(json.dumps({"expected_reconciled_trials": 176}), encoding="utf-8")
    rc_tamper = verify_main(
        [
            "--manifest",
            str(fit_p),
            "--expected-sha256",
            tampered_fit_sha,
            "--holdout-manifest",
            str(hold_p),
            "--holdout-sha256",
            tampered_hold_sha,
            "--prereg-file",
            str(PREREG_PATH),
            "--config",
            str(cfg_p),
            "--output",
            str(tamper_dir / "out.json"),
        ]
    )
    assert rc_tamper == 2

    # Attempting to overwrite configs/trading_prereg.v1.json via --output -> rc=2 refusal.
    rc_overwrite = verify_main(
        [
            "--manifest",
            str(fit_p),
            "--expected-sha256",
            tampered_fit_sha,
            "--prereg-file",
            str(PREREG_PATH),
            "--output",
            str(PREREG_PATH),
        ]
    )
    assert rc_overwrite == 2


def test_s5_e2e_paired_verdict_to_ratchet_keep_and_revert_guards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    work = tmp_path / "work"
    work.mkdir()
    receipts = tmp_path / "receipts"
    receipts.mkdir()
    rc, verdict_path, fit_sha, hold_sha = _emit_prereg_verdict(work, receipts)
    assert rc == 0

    prereg_sha = hashlib.sha256(PREREG_PATH.read_bytes()).hexdigest()
    rec, note = select_verified_trading_receipt(receipts, expected_prereg_sha256=prereg_sha)
    assert rec is not None, note
    assert isinstance(rec, VerifiedPairedReceipt)
    assert rec.fit_manifest_sha256 == fit_sha
    assert rec.holdout_manifest_sha256 == hold_sha
    assert rec.prereg_sha256 == prereg_sha
    assert rec.admitted_cells == 6
    assert rec.candidate_score > rec.baseline_score

    # 1. Valid verified paired receipt + pinned prereg + improving score + ports clear -> KEEP
    kept = evaluate_ratchet(
        candidate_id="s5-trading-keep",
        track_name=ConvergenceTrack.TRADING.value,
        trial_number=176,
        baseline_score=rec.baseline_score,
        candidate_score=rec.candidate_score,
        verdicts=_passing_trading_verdicts(),
        paired_receipt=rec,
    )
    assert kept.action == RatchetAction.KEEP
    assert kept.failed_gates == ()

    # 2. No receipt -> REVERT (S1 behavior preserved)
    no_rec = evaluate_ratchet(
        candidate_id="s5-no-rec",
        track_name=ConvergenceTrack.TRADING.value,
        trial_number=176,
        baseline_score=rec.baseline_score,
        candidate_score=rec.candidate_score,
        verdicts=_passing_trading_verdicts(),
    )
    assert no_rec.action == RatchetAction.REVERT
    assert "adr0011_manifest_verifier_required" in no_rec.failed_gates

    # 3. Raw unverified dict -> REVERT
    raw_dict = evaluate_ratchet(
        candidate_id="s5-raw-dict",
        track_name=ConvergenceTrack.TRADING.value,
        trial_number=176,
        baseline_score=rec.baseline_score,
        candidate_score=rec.candidate_score,
        verdicts=_passing_trading_verdicts(),
        paired_receipt=cast(Any, rec.model_dump()),
    )
    assert raw_dict.action == RatchetAction.REVERT

    # 4. Wrong prereg_sha256 -> REVERT
    wrong_prereg = rec.model_copy(update={"prereg_sha256": "0" * 64})
    bad_prereg = evaluate_ratchet(
        candidate_id="s5-wrong-prereg",
        track_name=ConvergenceTrack.TRADING.value,
        trial_number=176,
        baseline_score=rec.baseline_score,
        candidate_score=rec.candidate_score,
        verdicts=_passing_trading_verdicts(),
        paired_receipt=wrong_prereg,
    )
    assert bad_prereg.action == RatchetAction.REVERT
    assert "prereg_sha256_mismatch" in bad_prereg.failed_gates

    # 5. paired_admission_passed=False -> REVERT
    unadmitted = rec.model_copy(update={"paired_admission_passed": False})
    bad_admit = evaluate_ratchet(
        candidate_id="s5-unadmitted",
        track_name=ConvergenceTrack.TRADING.value,
        trial_number=176,
        baseline_score=rec.baseline_score,
        candidate_score=rec.candidate_score,
        verdicts=_passing_trading_verdicts(),
        paired_receipt=unadmitted,
    )
    assert bad_admit.action == RatchetAction.REVERT

    # 6. Non-improving score -> REVERT
    non_imp = rec.model_copy(update={"candidate_score": rec.baseline_score})
    bad_score = evaluate_ratchet(
        candidate_id="s5-non-improving",
        track_name=ConvergenceTrack.TRADING.value,
        trial_number=176,
        baseline_score=rec.baseline_score,
        candidate_score=rec.baseline_score,
        verdicts=_passing_trading_verdicts(),
        paired_receipt=non_imp,
    )
    assert bad_score.action == RatchetAction.REVERT

    # 6b. Caller score mismatch vs verified receipt -> REVERT
    mismatch_score = evaluate_ratchet(
        candidate_id="s5-score-mismatch",
        track_name=ConvergenceTrack.TRADING.value,
        trial_number=176,
        baseline_score=rec.baseline_score,
        candidate_score=rec.candidate_score + 1.0,
        verdicts=_passing_trading_verdicts(),
        paired_receipt=rec,
    )
    assert mismatch_score.action == RatchetAction.REVERT
    assert "ratchet_score_mismatch" in mismatch_score.failed_gates

    # 7. MAC_BROKER_PORTS != 0, unset, or live broker port open -> REVERT
    monkeypatch.setenv("MAC_BROKER_PORTS", "1")
    bad_ports = evaluate_ratchet(
        candidate_id="s5-bad-ports",
        track_name=ConvergenceTrack.TRADING.value,
        trial_number=176,
        baseline_score=rec.baseline_score,
        candidate_score=rec.candidate_score,
        verdicts=_passing_trading_verdicts(),
        paired_receipt=rec,
    )
    assert bad_ports.action == RatchetAction.REVERT
    monkeypatch.delenv("MAC_BROKER_PORTS", raising=False)
    unset_ports = evaluate_ratchet(
        candidate_id="s5-unset-ports",
        track_name=ConvergenceTrack.TRADING.value,
        trial_number=176,
        baseline_score=rec.baseline_score,
        candidate_score=rec.candidate_score,
        verdicts=_passing_trading_verdicts(),
        paired_receipt=rec,
    )
    assert unset_ports.action == RatchetAction.REVERT
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    monkeypatch.setattr(ratchet_mod, "broker_ports_clear", lambda: False)
    live_port = evaluate_ratchet(
        candidate_id="s5-live-port",
        track_name=ConvergenceTrack.TRADING.value,
        trial_number=176,
        baseline_score=rec.baseline_score,
        candidate_score=rec.candidate_score,
        verdicts=_passing_trading_verdicts(),
        paired_receipt=rec,
    )
    assert live_port.action == RatchetAction.REVERT

    # 8. Mixed valid + mismatched-prereg receipt in store -> selector refuses (None)
    mixed_dir = tmp_path / "mixed_prereg"
    mixed_dir.mkdir()
    (mixed_dir / "valid.json").write_bytes(verdict_path.read_bytes())
    wrong_data = json.loads(verdict_path.read_text("utf-8"))
    wrong_data["prereg_sha256"] = "1" * 64
    (mixed_dir / "wrong_prereg.json").write_text(json.dumps(wrong_data), encoding="utf-8")
    sel_mix, mix_msg = select_verified_trading_receipt(mixed_dir, expected_prereg_sha256=prereg_sha)
    assert sel_mix is None
    assert "mismatch" in mix_msg.lower()

    # 9. Tampered verdict file in receipts_dir -> selector refuses (None)
    tampered = json.loads(verdict_path.read_text("utf-8"))
    tampered["cells"][0]["ratchet_scores"]["candidate_score"] = -5.0
    verdict_path.write_text(json.dumps(tampered), encoding="utf-8")
    sel_bad, _ = select_verified_trading_receipt(receipts, expected_prereg_sha256=prereg_sha)
    assert sel_bad is None


def test_s5_campaign_and_dagster_trading_keep_and_revert(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    work = tmp_path / "work"
    work.mkdir()
    receipts = tmp_path / "receipts"
    receipts.mkdir()
    rc, _, fit_sha, hold_sha = _emit_prereg_verdict(work, receipts)
    assert rc == 0
    prereg_sha = hashlib.sha256(PREREG_PATH.read_bytes()).hexdigest()

    mlflow_db = tmp_path / "mlflow.db"
    optuna_db = tmp_path / "optuna.db"
    mem_dir = tmp_path / "memory"
    env = {**os.environ, "MAC_BROKER_PORTS": "0"}
    proc = subprocess.run(
        [
            sys.executable,
            str(CAMPAIGN_SCRIPT),
            "--topic",
            "pytest-s5-trading",
            "--cluster",
            "trading-early-entry",
            "--track",
            "TRADING",
            "--hypothesis",
            "Verify S5 paired-verdict TRADING KEEP with pinned prereg_sha256.",
            "--code",
            "alpha + 1.0",
            "--baseline",
            "1.0",
            "--trials",
            "1",
            "--tags",
            "trading,s5,prereg",
            "--receipts-dir",
            str(receipts),
            "--mlflow-uri",
            f"sqlite:///{mlflow_db.as_posix()}",
            "--optuna-db",
            str(optuna_db),
            "--memory-dir",
            str(mem_dir),
        ],
        cwd=REPO_ROOT,
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )
    res = json.loads(proc.stdout)
    assert res["action"] == RatchetAction.KEEP.value
    assert res["promotion_eligible"] is True
    assert res["provenance"] == {
        "fit_manifest_sha256": fit_sha,
        "holdout_manifest_sha256": hold_sha,
        "prereg_sha256": prereg_sha,
        "admitted_cells": 6,
    }
    ledger = DualMemoryLedger(mem_dir)
    records = ledger.load(MemoryKind.EXPERIMENTATION)
    assert len(records) == 1
    assert records[0].outcome == RatchetAction.KEEP
    assert records[0].provenance["prereg_sha256"] == prereg_sha
    assert records[0].provenance["fit_manifest_sha256"] == fit_sha
    assert records[0].provenance["holdout_manifest_sha256"] == hold_sha
    assert records[0].provenance["admitted_cells"] == 6

    # --smoke keeps promotion_eligible=False even with verified paired receipts.
    smoke_proc = subprocess.run(
        [
            sys.executable,
            str(CAMPAIGN_SCRIPT),
            "--topic",
            "pytest-s5-smoke",
            "--cluster",
            "trading-early-entry",
            "--track",
            "TRADING",
            "--hypothesis",
            "Verify --smoke never marks TRADING promotion_eligible.",
            "--code",
            "alpha + 1.0",
            "--baseline",
            "1.0",
            "--trials",
            "1",
            "--tags",
            "trading,s5,smoke",
            "--smoke",
            "--receipts-dir",
            str(receipts),
            "--mlflow-uri",
            f"sqlite:///{mlflow_db.as_posix()}",
            "--optuna-db",
            str(optuna_db),
            "--memory-dir",
            str(tmp_path / "smoke_mem"),
        ],
        cwd=REPO_ROOT,
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )
    smoke_res = json.loads(smoke_proc.stdout)
    assert smoke_res["mode"] == "smoke_probe"
    assert smoke_res["promotion_eligible"] is False

    # Bare --gate-receipt on TRADING is still refused rc=2 even alongside --receipts-dir.
    bare_p = tmp_path / "bare.json"
    bare_p.write_text(json.dumps({"gates": {"pit_causal_wall_2026_10_15": "PASS"}}), "utf-8")
    refuse_proc = subprocess.run(
        [
            sys.executable,
            str(CAMPAIGN_SCRIPT),
            "--topic",
            "pytest-s5-refuse",
            "--cluster",
            "trading-early-entry",
            "--track",
            "TRADING",
            "--hypothesis",
            "Bare gate receipt remains refused.",
            "--code",
            "alpha + 1.0",
            "--baseline",
            "1.0",
            "--trials",
            "1",
            "--gate-receipt",
            str(bare_p),
            "--receipts-dir",
            str(receipts),
            "--mlflow-uri",
            f"sqlite:///{mlflow_db.as_posix()}",
            "--optuna-db",
            str(optuna_db),
            "--memory-dir",
            str(tmp_path / "refuse_mem"),
        ],
        cwd=REPO_ROOT,
        env=env,
        check=False,
        capture_output=True,
        text=True,
    )
    assert refuse_proc.returncode == 2
    assert "[REFUSED]" in refuse_proc.stderr

    # Dagster trading_track_gate_asset promotes to KEEP only with valid paired receipt dir.
    dag_mem = tmp_path / "dag_mem"
    monkeypatch.setenv("COMPOUNDING_RECEIPTS_DIR", str(receipts))
    monkeypatch.setenv("CONVERGENCE_MEMORY_DIR", str(dag_mem))
    mat = definitions_mod.trading_track_gate_asset()
    assert isinstance(mat, MaterializeResult)
    assert mat.metadata is not None
    meta = {k: v.value if isinstance(v, MetadataValue) else v for k, v in mat.metadata.items()}
    assert meta["ratchet_action"] == RatchetAction.KEEP.value
    assert meta["prereg_sha256"] == prereg_sha
    assert meta["fit_manifest_sha256"] == fit_sha
    assert meta["holdout_manifest_sha256"] == hold_sha
    assert meta["admitted_cells"] == 6
    assert len(DualMemoryLedger(dag_mem).load(MemoryKind.EXPERIMENTATION)) == 1

    # Unsetting MAC_BROKER_PORTS forces Dagster trading_track_gate_asset back to REVERT.
    monkeypatch.delenv("MAC_BROKER_PORTS", raising=False)
    mat_unset = definitions_mod.trading_track_gate_asset()
    assert isinstance(mat_unset, MaterializeResult)
    assert mat_unset.metadata is not None
    meta_unset = {
        k: v.value if isinstance(v, MetadataValue) else v for k, v in mat_unset.metadata.items()
    }
    assert meta_unset["ratchet_action"] == RatchetAction.REVERT.value
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")

    # Adding any invalid file to receipts_dir forces fail-closed REVERT in both Dagster and CLI.
    (receipts / "corrupt.json").write_text("{bad", encoding="utf-8")
    mat_bad = definitions_mod.trading_track_gate_asset()
    assert isinstance(mat_bad, MaterializeResult)
    assert mat_bad.metadata is not None
    meta_bad = {
        k: v.value if isinstance(v, MetadataValue) else v for k, v in mat_bad.metadata.items()
    }
    assert meta_bad["ratchet_action"] == RatchetAction.REVERT.value
    cli_bad = subprocess.run(
        [
            sys.executable,
            str(CAMPAIGN_SCRIPT),
            "--topic",
            "pytest-s5-corrupt",
            "--cluster",
            "trading-early-entry",
            "--track",
            "TRADING",
            "--hypothesis",
            "Corrupt receipt in directory forces fail-closed REVERT.",
            "--code",
            "alpha + 1.0",
            "--baseline",
            "1.0",
            "--trials",
            "1",
            "--receipts-dir",
            str(receipts),
            "--mlflow-uri",
            f"sqlite:///{mlflow_db.as_posix()}",
            "--optuna-db",
            str(optuna_db),
            "--memory-dir",
            str(tmp_path / "corrupt_mem"),
        ],
        cwd=REPO_ROOT,
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )
    assert json.loads(cli_bad.stdout)["action"] == RatchetAction.REVERT.value

    # Direct DualMemoryLedger.append without paired_receipt still refuses TRADING KEEP.
    with pytest.raises(ValueError, match="ADR-0011"):
        DualMemoryLedger(tmp_path / "unverified_mem").append(
            MemoryRecord(
                record_id="unverified-keep",
                kind=MemoryKind.EXPERIMENTATION,
                track=ConvergenceTrack.TRADING,
                hypothesis_summary="Unverified TRADING KEEP",
                outcome=RatchetAction.KEEP,
            )
        )
