"""End-to-end tests for pinned trading_prereg.v1.json and S5 live paired TRADING ratchet."""

from __future__ import annotations

import copy
import errno
import hashlib
import json
import os
import socket
import subprocess
import sys
import warnings
from pathlib import Path
from typing import Any, cast

import pytest
import scripts.backtest_manifest_prereg as prereg_mod
import scripts.backtest_manifest_types as types_mod
import scripts.run_convergence_campaign as campaign_mod
from dagster import MaterializeResult, MetadataValue
from pydantic import BaseModel
from scripts.backtest_manifest_prereg import (
    select_promotion_receipt,
    select_verified_trading_receipt,
)
from scripts.backtest_manifest_types import (
    PREWALL_WALL_NS,
    ConsumerConfig,
    ManifestRejectionError,
    is_prereg_enforced,
)
from scripts.backtest_receipt_store import load_verified_receipts
from scripts.verify_backtest_manifest import load_prereg_config, verify_paired_manifest_bytes
from scripts.verify_backtest_manifest import main as verify_main
from tests.test_manifest_verifier import _make_cell, _valid_holdout_manifest, _valid_long_manifest

import sota_convergence.contracts as contracts_mod
import sota_convergence.definitions as definitions_mod
import sota_convergence.manifest as manifest_mod
import sota_convergence.ratchet as ratchet_mod
from sota_convergence.contracts import (
    ConvergenceTrack,
    GateStatus,
    GateVerdict,
    MemoryKind,
    MemoryRecord,
    RatchetAction,
    VerifiedPairedReceipt,
    is_verified_receipt,
)
from sota_convergence.manifest import load_sealed_prereg_sha256
from sota_convergence.ratchet import DualMemoryLedger, broker_ports_clear, evaluate_ratchet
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
    fit_name: str = "fit.json",
    holdout_name: str = "holdout.json",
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
    fit_path = work_dir / fit_name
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
    hold_path = work_dir / holdout_name
    hold_path.write_text(json.dumps(hold), encoding="utf-8")
    hold_sha = hashlib.sha256(hold_path.read_bytes()).hexdigest()
    return fit_path, fit_sha, hold_path, hold_sha


def _write_source_bundle(
    bundle_dir: Path,
    *,
    prereg_sha: str | None = None,
    model_short_borrow: bool = True,
    pbo_2x: float = 0.20,
) -> tuple[Path, str, Path, str]:
    actual_sha = prereg_sha or hashlib.sha256(PREREG_PATH.read_bytes()).hexdigest()
    return _build_prereg_pair(
        bundle_dir,
        prereg_sha=actual_sha,
        model_short_borrow=model_short_borrow,
        pbo_2x=pbo_2x,
        fit_name="fit_manifest.json",
        holdout_name="holdout_manifest.json",
    )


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
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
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
    assert verdict["prereg_enforced"] is True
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
    loosen_out = tmp_path / "loosen_receipts"
    loosen_out.mkdir()
    rc_loosen, _, _, _ = _emit_prereg_verdict(
        tmp_path / "loosen_work", loosen_out, config_overrides={"pbo_max": 0.50}, pbo_2x=0.30
    )
    assert rc_loosen == 1

    # Config tightening pbo_max=0.15 below prereg 0.25 applies stricter 0.15.
    tight_out = tmp_path / "tight_receipts"
    tight_out.mkdir()
    rc_tight, _, _, _ = _emit_prereg_verdict(
        tmp_path / "tight_work", tight_out, config_overrides={"pbo_max": 0.15}, pbo_2x=0.20
    )
    assert rc_tight == 1

    # Config contradicting a pinned prereg field -> rc=2.
    bad_cfg_out = tmp_path / "bad_cfg_out"
    bad_cfg_out.mkdir()
    rc_pin_err, _, _, _ = _emit_prereg_verdict(
        tmp_path / "bad_cfg_work", bad_cfg_out, config_overrides={"control_entry_delay_bars": 10}
    )
    assert rc_pin_err == 2

    # Strategy source digest tampering under --prereg-file -> rc=2 with cell binding refusal.
    tamper_dir = tmp_path / "tamper_strat"
    fit_p, _, hold_p, _ = _build_prereg_pair(tamper_dir, prereg_sha=prereg_sha)
    fit_data = json.loads(fit_p.read_text("utf-8"))
    fit_data["cells"][0]["definition_source_sha256"] = "a" * 64
    fit_p.write_text(json.dumps(fit_data), encoding="utf-8")
    tampered_fit_sha = hashlib.sha256(fit_p.read_bytes()).hexdigest()
    hold_data = json.loads(hold_p.read_text("utf-8"))
    hold_data["parent_manifest_sha256"] = tampered_fit_sha
    hold_data["cells"][0]["definition_source_sha256"] = "a" * 64
    hold_p.write_text(json.dumps(hold_data), encoding="utf-8")
    tampered_hold_sha = hashlib.sha256(hold_p.read_bytes()).hexdigest()
    cfg_p = tamper_dir / "cfg.json"
    cfg_p.write_text(json.dumps({"expected_reconciled_trials": 176}), encoding="utf-8")
    capsys.readouterr()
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
    assert "Manifest cell binding mismatch for legs.ignition.long" in capsys.readouterr().err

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


def test_s5_e2e_paired_manifest_bundle_to_ratchet_keep_and_revert_guards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    bundle = tmp_path / "bundle"
    fit_p, fit_sha, _, hold_sha = _write_source_bundle(bundle)
    prereg_sha = hashlib.sha256(PREREG_PATH.read_bytes()).hexdigest()

    rec, note = select_promotion_receipt(
        bundle,
        expected_fit_sha256=fit_sha,
        expected_holdout_sha256=hold_sha,
        expected_prereg_sha256=prereg_sha,
        expected_reconciled_trials=176,
    )
    assert rec is not None, note
    assert isinstance(rec, VerifiedPairedReceipt)
    assert is_verified_receipt(rec) is True
    assert rec.fit_manifest_sha256 == fit_sha
    assert rec.holdout_manifest_sha256 == hold_sha
    assert rec.prereg_sha256 == prereg_sha
    assert rec.prereg_enforced is True
    assert rec.admitted_cells == 6
    assert rec.candidate_score > rec.baseline_score

    # External FIT and HOLDOUT SHA-256 pins are mandatory and must match exact bytes on disk.
    for bad_fit, bad_hold in (
        (None, hold_sha),
        (fit_sha, None),
        (None, None),
        ("not-a-sha", hold_sha),
        (fit_sha, "A" * 64),
        (fit_sha, fit_sha),
        ("0" * 64, hold_sha),
        (fit_sha, "f" * 64),
    ):
        sel_pin_bad, _ = select_promotion_receipt(
            bundle,
            expected_fit_sha256=bad_fit,
            expected_holdout_sha256=bad_hold,
            expected_prereg_sha256=prereg_sha,
            expected_reconciled_trials=176,
        )
        assert sel_pin_bad is None

    # 1. Valid live-verified paired manifest bundle + pinned prereg + ports clear -> KEEP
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
    assert "unverified_paired_receipt" in raw_dict.failed_gates

    # 4. Caller score mismatch vs verified receipt -> REVERT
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

    # 5. MAC_BROKER_PORTS != 0, unset, or live broker port open -> REVERT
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

    # 6. Unsigned verdict.json-only directory NEVER authorizes S5 promotion -> None (REVERT).
    advisory_dir = tmp_path / "advisory_only"
    advisory_dir.mkdir()
    rc_adv, _, _, _ = _emit_prereg_verdict(tmp_path / "adv_work", advisory_dir)
    assert rc_adv == 0
    sel_adv, adv_msg = select_verified_trading_receipt(
        advisory_dir,
        expected_fit_sha256=fit_sha,
        expected_holdout_sha256=hold_sha,
        expected_prereg_sha256=prereg_sha,
        expected_reconciled_trials=176,
    )
    assert sel_adv is None
    assert "advisory-only" in adv_msg.lower()

    # 7. Missing expected_reconciled_trials fails closed (Gate 4 requires 3-way reconciliation).
    sel_no_t, _ = select_verified_trading_receipt(
        bundle,
        expected_fit_sha256=fit_sha,
        expected_holdout_sha256=hold_sha,
        expected_prereg_sha256=prereg_sha,
    )
    assert sel_no_t is None

    # 8. Tampering FIT manifest inside bundle fails both SHA pin check and live S3+S4 -> None.
    fit_d = json.loads(fit_p.read_text("utf-8"))
    fit_d["cells"][0]["2x"]["pbo"] = 0.99
    fit_p.write_text(json.dumps(fit_d), encoding="utf-8")
    tampered_fit_sha = hashlib.sha256(fit_p.read_bytes()).hexdigest()
    sel_bad_pin, _ = select_verified_trading_receipt(
        bundle,
        expected_fit_sha256=fit_sha,
        expected_holdout_sha256=hold_sha,
        expected_prereg_sha256=prereg_sha,
        expected_reconciled_trials=176,
    )
    assert sel_bad_pin is None
    sel_bad, _ = select_verified_trading_receipt(
        bundle,
        expected_fit_sha256=tampered_fit_sha,
        expected_holdout_sha256=hold_sha,
        expected_prereg_sha256=prereg_sha,
        expected_reconciled_trials=176,
    )
    assert sel_bad is None


def test_s5_campaign_and_dagster_trading_keep_and_revert(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    bundle = tmp_path / "bundle"
    _, fit_sha, _, hold_sha = _write_source_bundle(bundle)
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
            "Verify S5 live paired-manifest TRADING KEEP with sealed prereg_sha256.",
            "--code",
            "alpha + 1.0",
            "--baseline",
            "1.0",
            "--trials",
            "1",
            "--tags",
            "trading,s5,prereg",
            "--receipts-dir",
            str(bundle),
            "--expected-fit-sha256",
            fit_sha,
            "--expected-holdout-sha256",
            hold_sha,
            "--expected-reconciled-trials",
            "176",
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

    # Campaign CLI omitting external FIT/HOLDOUT SHA-256 pins fails closed to REVERT.
    nopin_proc = subprocess.run(
        [
            sys.executable,
            str(CAMPAIGN_SCRIPT),
            "--topic",
            "pytest-s5-nopin",
            "--cluster",
            "trading-early-entry",
            "--track",
            "TRADING",
            "--hypothesis",
            "Omitting external FIT/HOLDOUT SHA-256 pins must REVERT.",
            "--code",
            "alpha + 1.0",
            "--baseline",
            "1.0",
            "--trials",
            "1",
            "--receipts-dir",
            str(bundle),
            "--expected-reconciled-trials",
            "176",
            "--mlflow-uri",
            f"sqlite:///{mlflow_db.as_posix()}",
            "--optuna-db",
            str(optuna_db),
            "--memory-dir",
            str(tmp_path / "nopin_mem"),
        ],
        cwd=REPO_ROOT,
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )
    assert json.loads(nopin_proc.stdout)["action"] == RatchetAction.REVERT.value

    # Campaign CLI accepts external FIT/HOLDOUT SHA-256 pins via env fallback too.
    env_pins = {
        **env,
        "COMPOUNDING_EXPECTED_FIT_SHA256": fit_sha,
        "COMPOUNDING_EXPECTED_HOLDOUT_SHA256": hold_sha,
    }
    env_proc = subprocess.run(
        [
            sys.executable,
            str(CAMPAIGN_SCRIPT),
            "--topic",
            "pytest-s5-envpin",
            "--cluster",
            "trading-early-entry",
            "--track",
            "TRADING",
            "--hypothesis",
            "Env-supplied external FIT/HOLDOUT pins admit TRADING KEEP.",
            "--code",
            "alpha + 1.0",
            "--baseline",
            "1.0",
            "--trials",
            "1",
            "--receipts-dir",
            str(bundle),
            "--expected-reconciled-trials",
            "176",
            "--mlflow-uri",
            f"sqlite:///{mlflow_db.as_posix()}",
            "--optuna-db",
            str(optuna_db),
            "--memory-dir",
            str(tmp_path / "envpin_mem"),
        ],
        cwd=REPO_ROOT,
        env=env_pins,
        check=True,
        capture_output=True,
        text=True,
    )
    assert json.loads(env_proc.stdout)["action"] == RatchetAction.KEEP.value

    # --smoke keeps promotion_eligible=False even with live-verified paired source bundle.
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
            str(bundle),
            "--expected-fit-sha256",
            fit_sha,
            "--expected-holdout-sha256",
            hold_sha,
            "--expected-reconciled-trials",
            "176",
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
            str(bundle),
            "--expected-fit-sha256",
            fit_sha,
            "--expected-holdout-sha256",
            hold_sha,
            "--expected-reconciled-trials",
            "176",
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

    # Dagster trading_track_gate_asset fails closed without external FIT/HOLDOUT SHA-256 pins.
    dag_mem = tmp_path / "dag_mem"
    monkeypatch.setenv("COMPOUNDING_RECEIPTS_DIR", str(bundle))
    monkeypatch.setenv("COMPOUNDING_RECONCILED_TRIALS", "176")
    monkeypatch.setenv("CONVERGENCE_MEMORY_DIR", str(dag_mem))
    monkeypatch.delenv("COMPOUNDING_EXPECTED_FIT_SHA256", raising=False)
    monkeypatch.delenv("COMPOUNDING_EXPECTED_HOLDOUT_SHA256", raising=False)
    mat_nopin = definitions_mod.trading_track_gate_asset()
    assert isinstance(mat_nopin, MaterializeResult) and mat_nopin.metadata is not None
    meta_nopin = {
        k: v.value if isinstance(v, MetadataValue) else v for k, v in mat_nopin.metadata.items()
    }
    assert meta_nopin["ratchet_action"] == RatchetAction.REVERT.value

    # Dagster promotes to KEEP only with external FIT/HOLDOUT pins matching live bundle bytes.
    monkeypatch.setenv("COMPOUNDING_EXPECTED_FIT_SHA256", fit_sha)
    monkeypatch.setenv("COMPOUNDING_EXPECTED_HOLDOUT_SHA256", hold_sha)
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

    # Mismatched external FIT pin in Dagster forces REVERT.
    monkeypatch.setenv("COMPOUNDING_EXPECTED_FIT_SHA256", "0" * 64)
    mat_mismatch = definitions_mod.trading_track_gate_asset()
    assert isinstance(mat_mismatch, MaterializeResult) and mat_mismatch.metadata is not None
    meta_mm = {
        k: v.value if isinstance(v, MetadataValue) else v for k, v in mat_mismatch.metadata.items()
    }
    assert meta_mm["ratchet_action"] == RatchetAction.REVERT.value
    monkeypatch.setenv("COMPOUNDING_EXPECTED_FIT_SHA256", fit_sha)

    # Unicode digits (e.g. "²", "٢") and overlong ints in COMPOUNDING_RECONCILED_TRIALS -> REVERT.
    for bad_trials in ("²", "٢", "9" * 5000, "0", "-5"):
        monkeypatch.setenv("COMPOUNDING_RECONCILED_TRIALS", bad_trials)
        mat_t = definitions_mod.trading_track_gate_asset()
        assert isinstance(mat_t, MaterializeResult) and mat_t.metadata is not None
        meta_t = {
            k: v.value if isinstance(v, MetadataValue) else v for k, v in mat_t.metadata.items()
        }
        assert meta_t["ratchet_action"] == RatchetAction.REVERT.value
        assert "Invalid COMPOUNDING_RECONCILED_TRIALS" in str(meta_t["reason"])
    monkeypatch.setenv("COMPOUNDING_RECONCILED_TRIALS", "176")

    # Unsetting MAC_BROKER_PORTS forces Dagster trading_track_gate_asset back to REVERT.
    monkeypatch.delenv("MAC_BROKER_PORTS", raising=False)
    mat_unset = definitions_mod.trading_track_gate_asset()
    assert isinstance(mat_unset, MaterializeResult)
    assert mat_unset.metadata is not None
    meta_unset = {
        k: v.value if isinstance(v, MetadataValue) else v for k, v in mat_unset.metadata.items()
    }
    assert meta_unset["ratchet_action"] == RatchetAction.REVERT.value
    assert not str(meta_unset["reason"]).startswith("Verified live S3+S4")
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")

    # Unsigned verdict.json-only dir forces fail-closed REVERT in Dagster.
    adv_only = tmp_path / "adv_dag"
    adv_only.mkdir()
    assert _emit_prereg_verdict(tmp_path / "adv_dag_w", adv_only)[0] == 0
    monkeypatch.setenv("COMPOUNDING_RECEIPTS_DIR", str(adv_only))
    mat_adv = definitions_mod.trading_track_gate_asset()
    assert isinstance(mat_adv, MaterializeResult)
    assert mat_adv.metadata is not None
    meta_adv = {
        k: v.value if isinstance(v, MetadataValue) else v for k, v in mat_adv.metadata.items()
    }
    assert meta_adv["ratchet_action"] == RatchetAction.REVERT.value

    # Extra/unexpected file in bundle forces fail-closed REVERT in both Dagster and CLI.
    monkeypatch.setenv("COMPOUNDING_RECEIPTS_DIR", str(bundle))
    (bundle / "extra.json").write_text("{bad", encoding="utf-8")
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
            "Unexpected file in bundle forces fail-closed REVERT.",
            "--code",
            "alpha + 1.0",
            "--baseline",
            "1.0",
            "--trials",
            "1",
            "--receipts-dir",
            str(bundle),
            "--expected-fit-sha256",
            fit_sha,
            "--expected-holdout-sha256",
            hold_sha,
            "--expected-reconciled-trials",
            "176",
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


def test_r2_unforgeable_token_no_stamper_and_immutable_sealed_prereg(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    assert not hasattr(contracts_mod, "_mint_verified_receipt")
    bundle = tmp_path / "bundle"
    _, fit_sha, _, hold_sha = _write_source_bundle(bundle)
    rec, note = select_verified_trading_receipt(
        bundle,
        expected_fit_sha256=fit_sha,
        expected_holdout_sha256=hold_sha,
        expected_reconciled_trials=176,
    )
    assert rec is not None, note
    assert is_verified_receipt(rec) is True

    # Caller-constructed VerifiedPairedReceipt has no HMAC signature -> REVERT.
    forged = VerifiedPairedReceipt(**rec.model_dump())
    assert is_verified_receipt(forged) is False
    out_forged = evaluate_ratchet(
        candidate_id="r2-forged",
        track_name=ConvergenceTrack.TRADING.value,
        trial_number=176,
        baseline_score=rec.baseline_score,
        candidate_score=rec.candidate_score,
        verdicts=_passing_trading_verdicts(),
        paired_receipt=forged,
    )
    assert out_forged.action == RatchetAction.REVERT
    assert "unverified_paired_receipt" in out_forged.failed_gates

    # model_copy, deprecated .copy(update=...), BaseModel.copy bypass, copy/deepcopy & __setattr__
    # MUST all fail HMAC verification -> REVERT.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        copy_score = rec.copy(update={"candidate_score": rec.candidate_score + 10.0})
        copy_prov = rec.copy(update={"fit_manifest_sha256": "0" * 64})
        copy_noop = rec.copy()
        bypass_copy = BaseModel.copy(  # ty: ignore[deprecated]
            rec, update={"candidate_score": rec.candidate_score + 10.0}
        )
    mut_attr = VerifiedPairedReceipt.model_validate(rec.model_dump())
    mut_attr._sig = rec._sig  # Even with copied _sig, content-bound HMAC rejects mutated fields.
    object.__setattr__(mut_attr, "candidate_score", rec.candidate_score + 10.0)
    mut_prov = VerifiedPairedReceipt.model_validate(rec.model_dump())
    mut_prov._sig = rec._sig
    object.__setattr__(mut_prov, "fit_manifest_sha256", "0" * 64)
    for label, cand_rec in (
        ("model_copy", rec.model_copy(update={"candidate_score": rec.candidate_score})),
        ("copy_score", copy_score),
        ("copy_prov", copy_prov),
        ("copy_noop", copy_noop),
        ("bypass_copy", bypass_copy),
        ("shallow_copy", copy.copy(rec)),
        ("deep_copy", copy.deepcopy(rec)),
        ("setattr_score", mut_attr),
        ("setattr_prov", mut_prov),
    ):
        assert is_verified_receipt(cand_rec) is False, label
        out_c = evaluate_ratchet(
            candidate_id=f"r3-{label}",
            track_name=ConvergenceTrack.TRADING.value,
            trial_number=176,
            baseline_score=cand_rec.baseline_score,
            candidate_score=cand_rec.candidate_score,
            verdicts=_passing_trading_verdicts(),
            paired_receipt=cand_rec,
        )
        assert out_c.action == RatchetAction.REVERT, label
        assert "unverified_paired_receipt" in out_c.failed_gates, label

    # Non-dict manifest / null inputs_sha256 never raises AttributeError.
    for raw_manifest in ("[]", '{"inputs_sha256": null}', '{"inputs_sha256": []}'):
        d = tmp_path / f"bad_manifest_{abs(hash(raw_manifest))}"
        (d / "configs").mkdir(parents=True)
        (d / "configs" / "trading_prereg.v1.json").write_bytes(PREREG_PATH.read_bytes())
        (d / "SOTA_CONVERGENCE_MANIFEST.json").write_text(raw_manifest, encoding="utf-8")
        assert load_sealed_prereg_sha256(d) is None

    # Caller expected_prereg_sha256 cannot bypass missing/broken seal.
    monkeypatch.setattr(ratchet_mod, "load_sealed_prereg_sha256", lambda: None)
    monkeypatch.setattr(prereg_mod, "load_sealed_prereg_sha256", lambda: None)
    no_seal = evaluate_ratchet(
        candidate_id="r2-no-seal",
        track_name=ConvergenceTrack.TRADING.value,
        trial_number=176,
        baseline_score=rec.baseline_score,
        candidate_score=rec.candidate_score,
        verdicts=_passing_trading_verdicts(),
        paired_receipt=rec,
        expected_prereg_sha256=rec.prereg_sha256,
    )
    assert no_seal.action == RatchetAction.REVERT
    assert "invalid_prereg_sha256_pin" in no_seal.failed_gates
    sel_none, _ = select_verified_trading_receipt(
        bundle,
        expected_fit_sha256=fit_sha,
        expected_holdout_sha256=hold_sha,
        expected_prereg_sha256=rec.prereg_sha256,
        expected_reconciled_trials=176,
    )
    assert sel_none is None

    # Caller expected_prereg_sha256 disagreeing with sealed manifest fails closed.
    sealed = load_sealed_prereg_sha256(REPO_ROOT)
    assert sealed is not None
    monkeypatch.setattr(ratchet_mod, "load_sealed_prereg_sha256", lambda: sealed)
    monkeypatch.setattr(prereg_mod, "load_sealed_prereg_sha256", lambda: sealed)
    bad_caller = evaluate_ratchet(
        candidate_id="r2-bad-caller-pin",
        track_name=ConvergenceTrack.TRADING.value,
        trial_number=176,
        baseline_score=rec.baseline_score,
        candidate_score=rec.candidate_score,
        verdicts=_passing_trading_verdicts(),
        paired_receipt=rec,
        expected_prereg_sha256="f" * 64,
    )
    assert bad_caller.action == RatchetAction.REVERT
    assert "prereg_sha256_mismatch" in bad_caller.failed_gates


def test_r2_immutable_config_v1_compat_bindings_ratchet_scores_and_unused_inputs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    prereg_sha = hashlib.sha256(PREREG_PATH.read_bytes()).hexdigest()

    # ConsumerConfig deeply immutable bindings/exemptions & content-bound HMAC on copy/model_copy.
    src_unused = {"legs.ignition.long": ("sec_acceptance",)}
    raw_cfg = ConsumerConfig(prereg_unused_inputs=src_unused)
    src_unused["*"] = ("bar_close",)
    assert raw_cfg.prereg_unused_inputs == {"legs.ignition.long": ("sec_acceptance",)}
    assert raw_cfg.prereg_enforced is False
    loaded_cfg, _ = load_prereg_config(PREREG_PATH)
    assert loaded_cfg.prereg_enforced is True
    assert is_prereg_enforced(loaded_cfg) is True
    with pytest.raises(TypeError):
        cast(Any, loaded_cfg.expected_cell_bindings)["legs.ignition.short"] = None
    with pytest.raises(TypeError):
        cast(Any, loaded_cfg.prereg_unused_inputs)["*"] = ("bar_close",)
    copied_cfg = loaded_cfg.model_copy(
        update={
            "pbo_max": 0.50,
            "expected_cell_bindings": {},
            "prereg_unused_inputs": {"*": ["bar_close"]},
        }
    )
    assert copied_cfg.prereg_enforced is False
    assert is_prereg_enforced(copied_cfg) is False
    assert copied_cfg.prereg_unused_inputs == {"*": ("bar_close",)}
    with pytest.raises(TypeError):
        cast(Any, copied_cfg.expected_cell_bindings)["x"] = None
    with pytest.raises(TypeError):
        cast(Any, copied_cfg.prereg_unused_inputs)["y"] = ("z",)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        legacy_copy = loaded_cfg.copy(
            update={
                "pbo_max": 0.50,
                "expected_cell_bindings": {},
                "prereg_unused_inputs": {"*": ["bar_close"]},
            }
        )
        bypass_cfg = BaseModel.copy(loaded_cfg, update={"pbo_max": 0.50})  # ty: ignore[deprecated]
    assert legacy_copy.prereg_enforced is False
    assert is_prereg_enforced(legacy_copy) is False
    with pytest.raises(TypeError):
        cast(Any, legacy_copy.expected_cell_bindings)["x"] = None
    with pytest.raises(TypeError):
        cast(Any, legacy_copy.prereg_unused_inputs)["y"] = ("z",)
    assert bypass_cfg.prereg_enforced is False
    assert is_prereg_enforced(bypass_cfg) is False
    # Direct object.__setattr__ mutation on a copy with stolen _prereg_sig fails HMAC check.
    mut_cfg = ConsumerConfig.model_validate(loaded_cfg.model_dump())
    mut_cfg._prereg_sig = loaded_cfg._prereg_sig
    assert is_prereg_enforced(mut_cfg) is True
    object.__setattr__(mut_cfg, "pbo_max", 0.50)
    assert is_prereg_enforced(mut_cfg) is False
    mut_map = ConsumerConfig.model_validate(loaded_cfg.model_dump())
    mut_map._prereg_sig = loaded_cfg._prereg_sig
    object.__setattr__(mut_map, "expected_cell_bindings", dict(loaded_cfg.expected_cell_bindings))
    assert is_prereg_enforced(mut_map) is False
    assert loaded_cfg.prereg_enforced is True

    # Verdict generated WITHOUT --prereg-file emits prereg_enforced=False; genuine pre-PR v1
    # advisory receipts omitting BOTH prereg_enforced and nested early-entry means stay loadable
    # in S4 advisory store (never promote in S5), while mutated copy emits prereg_enforced=False.
    w_no_pr = tmp_path / "no_prereg"
    r_no_pr = tmp_path / "r_no_prereg"
    r_no_pr.mkdir()
    fit_p, fit_sha, hold_p, hold_sha = _build_prereg_pair(w_no_pr, prereg_sha=prereg_sha)
    cfg_p = w_no_pr / "cfg.json"
    cfg_p.write_text(json.dumps({"expected_reconciled_trials": 176}), encoding="utf-8")
    out_no_pr = r_no_pr / "unpinned.json"
    rc = verify_main(
        [
            "--manifest",
            str(fit_p),
            "--expected-sha256",
            fit_sha,
            "--holdout-manifest",
            str(hold_p),
            "--holdout-sha256",
            hold_sha,
            "--config",
            str(cfg_p),
            "--output",
            str(out_no_pr),
        ]
    )
    assert rc == 0
    # Mutated .copy(update=...) config emits prereg_enforced=False in live verifier.
    mut_v = verify_paired_manifest_bytes(
        fit_p.read_bytes(),
        fit_sha256=fit_sha,
        holdout_bytes=hold_p.read_bytes(),
        holdout_sha256=hold_sha,
        config=legacy_copy.model_copy(update={"expected_reconciled_trials": 176}),
    )
    assert mut_v["prereg_enforced"] is False
    unpinned_doc = json.loads(out_no_pr.read_text("utf-8"))
    assert unpinned_doc["prereg_enforced"] is False
    del unpinned_doc["prereg_enforced"]
    for cell in unpinned_doc["cells"]:
        cell["early_entry"].pop("early_oos_mean_bps_2x", None)
        cell["early_entry"].pop("control_mean_bps_2x", None)
    legacy_dir = tmp_path / "legacy_v1"
    legacy_dir.mkdir()
    (legacy_dir / "legacy_verdict.json").write_text(json.dumps(unpinned_doc), encoding="utf-8")
    adv_res = load_verified_receipts(legacy_dir)
    assert adv_res["status"] == "OK"
    assert len(adv_res["rows"]) == 1
    sel_legacy, _ = select_verified_trading_receipt(
        legacy_dir,
        expected_fit_sha256=fit_sha,
        expected_holdout_sha256=hold_sha,
        expected_reconciled_trials=176,
    )
    assert sel_legacy is None

    # Whenever prereg_enforced=True OR either nested early-entry mean field is present, S4
    # strictly enforces exact binding (never accepts omitted/partial/null means).
    for case_name, mut_legacy in (
        ("enforced_missing_means", lambda d: d.__setitem__("prereg_enforced", True)),
        (
            "partial_mean_only",
            lambda d: d["cells"][0]["early_entry"].__setitem__("control_mean_bps_2x", 1.0),
        ),
        (
            "explicit_null_mean",
            lambda d: d["cells"][0]["early_entry"].__setitem__("early_oos_mean_bps_2x", None),
        ),
    ):
        cd = tmp_path / f"strict_{case_name}"
        cd.mkdir()
        dc = copy.deepcopy(unpinned_doc)
        mut_legacy(dc)
        (cd / "v.json").write_text(json.dumps(dc), encoding="utf-8")
        strict_res = load_verified_receipts(cd)
        assert strict_res["status"] == "REJECTED", case_name
        assert strict_res["rejected"][0]["reason"] == "invalid_ratchet_scores", case_name

    # --config cannot forge prereg_enforced=True (rejected by extra="forbid").
    bad_flag_cfg = w_no_pr / "forge_flag.json"
    bad_flag_cfg.write_text(
        json.dumps({"expected_reconciled_trials": 176, "prereg_enforced": True}), encoding="utf-8"
    )
    rc_forge = verify_main(
        [
            "--manifest",
            str(fit_p),
            "--expected-sha256",
            fit_sha,
            "--config",
            str(bad_flag_cfg),
            "--output",
            str(w_no_pr / "out_forge.json"),
        ]
    )
    assert rc_forge == 2

    # S4 binds ratchet_scores strictly to audited early_entry comparator metrics.
    r_ok = tmp_path / "r_ok"
    r_ok.mkdir()
    rc_ok, v_path, _, _ = _emit_prereg_verdict(tmp_path / "w_ok", r_ok)
    assert rc_ok == 0
    orig = json.loads(v_path.read_text("utf-8"))
    assert orig["prereg_enforced"] is True
    assert (
        orig["cells"][0]["ratchet_scores"]["candidate_score"]
        == orig["cells"][0]["early_entry"]["early_oos_mean_bps_2x"]
    )
    assert (
        orig["cells"][0]["ratchet_scores"]["baseline_score"]
        == orig["cells"][0]["early_entry"]["control_mean_bps_2x"]
    )
    for mut_name, mut_fn in (
        (
            "inflated_cand",
            lambda d: d["cells"][0]["ratchet_scores"].__setitem__("candidate_score", 999.0),
        ),
        (
            "lowered_base",
            lambda d: d["cells"][0]["ratchet_scores"].__setitem__("baseline_score", 0.5),
        ),
        (
            "missing_ee_metric",
            lambda d: d["cells"][0]["early_entry"].__setitem__("early_oos_mean_bps_2x", None),
        ),
    ):
        md = tmp_path / mut_name
        md.mkdir()
        copy_d = copy.deepcopy(orig)
        mut_fn(copy_d)
        (md / "tampered.json").write_text(json.dumps(copy_d), encoding="utf-8")
        res = load_verified_receipts(md)
        assert res["status"] == "REJECTED"
        assert res["rejected"][0]["reason"] == "invalid_ratchet_scores"

    # Cell-ID binding forbids SHORT/COMBINED spoofing direction="LONG" or wrong strategy
    # (using valid parent_manifest_sha256 and asserting exact cell-binding refusal reason).
    for label, cell_idx, cid, field, bad_val in (
        ("short_as_long", 1, "legs.ignition.short", "direction", "LONG"),
        ("combined_as_long", 2, "legs.ignition.combined", "direction", "LONG"),
        (
            "wrong_strategy",
            0,
            "legs.ignition.long",
            "definition_id",
            "noesis.playback.mtf_reversal.v1",
        ),
        ("wrong_kind", 0, "legs.ignition.long", "kind", "REVERSAL"),
    ):
        bd = tmp_path / f"bind_{label}"
        fp, _, hp, _ = _build_prereg_pair(bd, prereg_sha=prereg_sha)
        fd = json.loads(fp.read_text("utf-8"))
        fd["cells"][cell_idx][field] = bad_val
        fp.write_text(json.dumps(fd), encoding="utf-8")
        fsha = hashlib.sha256(fp.read_bytes()).hexdigest()
        hd = json.loads(hp.read_text("utf-8"))
        hd["parent_manifest_sha256"] = fsha
        hd["cells"][cell_idx][field] = bad_val
        hp.write_text(json.dumps(hd), encoding="utf-8")
        hsha = hashlib.sha256(hp.read_bytes()).hexdigest()
        cp = bd / "cfg.json"
        cp.write_text(json.dumps({"expected_reconciled_trials": 176}), encoding="utf-8")
        capsys.readouterr()
        assert (
            verify_main(
                [
                    "--manifest",
                    str(fp),
                    "--expected-sha256",
                    fsha,
                    "--holdout-manifest",
                    str(hp),
                    "--holdout-sha256",
                    hsha,
                    "--prereg-file",
                    str(PREREG_PATH),
                    "--config",
                    str(cp),
                    "--output",
                    str(bd / "out.json"),
                ]
            )
            == 2
        )
        assert f"Manifest cell binding mismatch for {cid}" in capsys.readouterr().err

    # --config cannot add prereg_unused_inputs exemptions under --prereg-file.
    for ex_name, unused in (
        ("wildcard", {"*": ["sec_acceptance"]}),
        ("cell_scoped", {"legs.ignition.long": ["finra_t1_lag"]}),
        ("empty_key", {"*": []}),
    ):
        uo = tmp_path / f"unused_out_{ex_name}"
        uo.mkdir()
        rc_u, _, _, _ = _emit_prereg_verdict(
            tmp_path / f"unused_{ex_name}", uo, config_overrides={"prereg_unused_inputs": unused}
        )
        assert rc_u == 2

    # List-encoded consumer_config.prereg_unused_inputs in prereg JSON converts cleanly.
    custom_prereg = json.loads(PREREG_PATH.read_text("utf-8"))
    custom_prereg["consumer_config"]["prereg_unused_inputs"] = {
        "legs.ignition.long": ["finra_t1_lag", "sec_acceptance"]
    }
    cp_file = tmp_path / "custom_prereg.json"
    cp_file.write_text(json.dumps(custom_prereg), encoding="utf-8")
    narrow_cfg = ConsumerConfig(prereg_unused_inputs={"legs.ignition.long": ("sec_acceptance",)})
    merged_cfg, _ = load_prereg_config(cp_file, override_config=narrow_cfg)
    assert merged_cfg.prereg_unused_inputs == {"legs.ignition.long": ("sec_acceptance",)}
    widen_cfg = ConsumerConfig(prereg_unused_inputs={"*": ("sec_acceptance",)})
    with pytest.raises(ManifestRejectionError, match="prereg_unused_inputs"):
        load_prereg_config(cp_file, override_config=widen_cfg)


def test_r2_bool_unmasked_reason_ipv6_eaddrnotavail_ledger_io_and_include_group(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    bundle = tmp_path / "bundle"
    _, fit_sha, _, hold_sha = _write_source_bundle(bundle)
    rec, note = select_verified_trading_receipt(
        bundle,
        expected_fit_sha256=fit_sha,
        expected_holdout_sha256=hold_sha,
        expected_reconciled_trials=176,
    )
    assert rec is not None, note

    # Deeply nested malicious JSON triggers RecursionError -> cleanly returns None (REVERT).
    deep_dir = tmp_path / "deep_json"
    deep_dir.mkdir()
    deep_raw = (b"[" * 5000) + (b"]" * 5000)
    (deep_dir / "fit_manifest.json").write_bytes(deep_raw)
    (deep_dir / "holdout_manifest.json").write_bytes(b"{}")
    deep_fit_sha = hashlib.sha256(deep_raw).hexdigest()
    deep_hold_sha = hashlib.sha256(b"{}").hexdigest()
    sel_deep, deep_msg = select_promotion_receipt(
        deep_dir,
        expected_fit_sha256=deep_fit_sha,
        expected_holdout_sha256=deep_hold_sha,
        expected_reconciled_trials=176,
    )
    assert sel_deep is None
    assert "failed" in deep_msg.lower()
    deep_camp = campaign_mod.run_campaign(
        [
            "--topic",
            "r3-deep-json",
            "--cluster",
            "trading-early-entry",
            "--track",
            "TRADING",
            "--hypothesis",
            "Deeply nested malicious JSON cleanly returns REVERT in campaign runner.",
            "--code",
            "alpha + 1.0",
            "--baseline",
            "1.0",
            "--trials",
            "1",
            "--receipts-dir",
            str(deep_dir),
            "--expected-fit-sha256",
            deep_fit_sha,
            "--expected-holdout-sha256",
            deep_hold_sha,
            "--expected-reconciled-trials",
            "176",
            "--mlflow-uri",
            f"sqlite:///{(tmp_path / 'deep_mlflow.db').as_posix()}",
            "--optuna-db",
            str(tmp_path / "deep_optuna.db"),
            "--memory-dir",
            str(tmp_path / "deep_mem"),
        ]
    )
    assert deep_camp["action"] == RatchetAction.REVERT.value

    # _read_dir_file closes ffd if os.fstat raises OSError (no fd leak).
    closed_fds: list[int] = []
    real_close = os.close

    def _spy_close(fd: int) -> None:
        closed_fds.append(fd)
        real_close(fd)

    def _boom_fstat(_fd: int) -> Any:
        raise OSError(errno.EIO, "fstat failed")

    dir_fd = os.open(str(bundle), os.O_RDONLY | os.O_DIRECTORY)
    try:
        monkeypatch.setattr(prereg_mod.os, "fstat", _boom_fstat)
        monkeypatch.setattr(prereg_mod.os, "close", _spy_close)
        with pytest.raises(OSError, match="fstat failed"):
            prereg_mod._read_dir_file(dir_fd, "fit_manifest.json")
        assert len(closed_fds) == 1
    finally:
        monkeypatch.undo()
        monkeypatch.setenv("MAC_BROKER_PORTS", "0")
        real_close(dir_fd)

    # bool is rejected in trial_number and numeric score checks.
    for bad_kw in (
        {"candidate_score": True},
        {"baseline_score": False},
        {"min_improvement": False},
        {"escalate_hitl_above": True},
        {"trial_number": True},
    ):
        kw: dict[str, Any] = {
            "candidate_id": "r2-bool",
            "track_name": ConvergenceTrack.GENERAL_RESEARCH.value,
            "trial_number": 1,
            "baseline_score": 0.5,
            "candidate_score": 1.0,
            "verdicts": tuple(
                GateVerdict(gate_id=g, status=GateStatus.PASS, metric_name=g)
                for g in TRACK_REGISTRY[ConvergenceTrack.GENERAL_RESEARCH].mandatory_gates
            ),
        }
        kw.update(bad_kw)
        out_b = evaluate_ratchet(**kw)
        assert out_b.action == RatchetAction.REVERT
        assert set(out_b.failed_gates) & {"non_finite_score", "invalid_trial_number"}

    # expected_study_id mismatch fails closed in live S3+S4 bundle verification.
    sel_sid, _ = select_verified_trading_receipt(
        bundle,
        expected_fit_sha256=fit_sha,
        expected_holdout_sha256=hold_sha,
        expected_study_id="wrong-study",
        expected_reconciled_trials=176,
    )
    assert sel_sid is None

    # Unmasked revert reason when prec IS loaded (prec is not None) and broker_ports_clear()=False.
    mlflow_db = tmp_path / "mlflow.db"
    optuna_db = tmp_path / "optuna.db"
    monkeypatch.setattr(campaign_mod, "broker_ports_clear", lambda: False)
    monkeypatch.setattr(ratchet_mod, "broker_ports_clear", lambda: False)
    res_unmasked = campaign_mod.run_campaign(
        [
            "--topic",
            "r2-unmasked",
            "--cluster",
            "trading-early-entry",
            "--track",
            "TRADING",
            "--hypothesis",
            "Verify revert reason is unmasked when prec is valid but broker probe fails.",
            "--code",
            "alpha + 1.0",
            "--baseline",
            "1.0",
            "--trials",
            "1",
            "--receipts-dir",
            str(bundle),
            "--expected-fit-sha256",
            fit_sha,
            "--expected-holdout-sha256",
            hold_sha,
            "--expected-reconciled-trials",
            "176",
            "--mlflow-uri",
            f"sqlite:///{mlflow_db.as_posix()}",
            "--optuna-db",
            str(optuna_db),
            "--memory-dir",
            str(tmp_path / "unmasked_mem"),
        ]
    )
    assert res_unmasked["action"] == RatchetAction.REVERT.value
    assert "mac_broker_ports_zero:FAIL" in res_unmasked["failed_gates"]
    assert not str(res_unmasked["reason"]).startswith("Verified live S3+S4")
    monkeypatch.undo()
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")

    # Fail-closed IPv4 + IPv6 loopback probe: EADDRNOTAVAIL & unset MAC_BROKER_PORTS fail closed.
    class _FakeSock:
        def __init__(self, family: int, _kind: int) -> None:
            self.family = family

        def __enter__(self) -> _FakeSock:
            return self

        def __exit__(self, *_a: Any) -> None:
            return None

        def settimeout(self, _t: float) -> None:
            return None

        def connect_ex(self, _addr: Any) -> int:
            return results[self.family]

    results: dict[int, int] = {socket.AF_INET: errno.ECONNREFUSED, socket.AF_INET6: 0}
    monkeypatch.setattr(ratchet_mod.socket, "socket", _FakeSock)
    assert broker_ports_clear() is False  # IPv6 listener open -> unsafe

    results = {socket.AF_INET: errno.ECONNREFUSED, socket.AF_INET6: errno.EADDRNOTAVAIL}
    assert broker_ports_clear() is False  # IPv6 EADDRNOTAVAIL -> unsafe

    results = {socket.AF_INET: errno.ECONNREFUSED, socket.AF_INET6: errno.ETIMEDOUT}
    assert broker_ports_clear() is False  # Timeout -> unsafe

    results = {socket.AF_INET: errno.EACCES, socket.AF_INET6: errno.ECONNREFUSED}
    assert broker_ports_clear() is False  # Permission/EACCES -> unsafe

    results = {socket.AF_INET: errno.EAFNOSUPPORT, socket.AF_INET6: errno.ECONNREFUSED}
    assert broker_ports_clear() is False  # IPv6-only skip never applies to IPv4

    results = {socket.AF_INET: errno.ECONNREFUSED, socket.AF_INET6: errno.EAFNOSUPPORT}
    assert broker_ports_clear() is True  # Kernel lacks IPv6 while IPv4 refused -> clear

    monkeypatch.delenv("MAC_BROKER_PORTS", raising=False)
    assert broker_ports_clear() is False  # Unset MAC_BROKER_PORTS -> fail closed

    monkeypatch.setenv("MAC_BROKER_PORTS", "0")

    def _raise_perm(*_a: Any, **_kw: Any) -> Any:
        raise PermissionError(errno.EPERM, "blocked")

    monkeypatch.setattr(ratchet_mod.socket, "socket", _raise_perm)
    assert broker_ports_clear() is False
    monkeypatch.undo()
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")

    # DualMemoryLedger rejects TRADING KEEP when record.provenance mismatches validated receipt.
    lg = DualMemoryLedger(tmp_path / "prov_ledger")
    bad_prov = MemoryRecord(
        record_id="bad-prov",
        kind=MemoryKind.EXPERIMENTATION,
        track=ConvergenceTrack.TRADING,
        hypothesis_summary="Forged provenance",
        outcome=RatchetAction.KEEP,
        provenance={**rec.provenance_dict(), "fit_manifest_sha256": "0" * 64},
    )
    with pytest.raises(ValueError, match="provenance_mismatch"):
        lg.append(bad_prov, paired_receipt=rec)
    empty_prov = bad_prov.model_copy(update={"provenance": {}})
    with pytest.raises(ValueError, match="provenance_mismatch"):
        lg.append(empty_prov, paired_receipt=rec)
    good_prov = bad_prov.model_copy(update={"provenance": rec.provenance_dict()})
    lg.append(good_prov, paired_receipt=rec)
    assert len(lg.load(MemoryKind.EXPERIMENTATION)) == 1

    # --prereg-file I/O refuses symlink, symlink dir, .., .env*, and NUL byte.
    sym_file = tmp_path / "prereg_link.json"
    sym_file.symlink_to(PREREG_PATH)
    with pytest.raises(ManifestRejectionError, match="symlink"):
        load_prereg_config(sym_file)
    sym_dir = tmp_path / "dir_link"
    sym_dir.symlink_to(PREREG_PATH.parent, target_is_directory=True)
    with pytest.raises(ManifestRejectionError, match="symlink"):
        load_prereg_config(sym_dir / PREREG_PATH.name)
    with pytest.raises(ManifestRejectionError, match="traversal"):
        load_prereg_config(PREREG_PATH.parent / ".." / "configs" / PREREG_PATH.name)
    env_file = tmp_path / ".env.prereg.json"
    env_file.write_bytes(PREREG_PATH.read_bytes())
    with pytest.raises(ManifestRejectionError, match=r"\.env"):
        load_prereg_config(env_file)
    env_dir = tmp_path / ".env-dir"
    env_dir.mkdir()
    (env_dir / "prereg.json").write_bytes(PREREG_PATH.read_bytes())
    with pytest.raises(ManifestRejectionError, match=r"\.env"):
        load_prereg_config(env_dir / "prereg.json")
    with pytest.raises(ManifestRejectionError, match="NUL"):
        load_prereg_config(Path(f"{PREREG_PATH}\x00"))

    # Path separators, '..', and NUL rejected in manifest study/run IDs.
    prereg_sha = hashlib.sha256(PREREG_PATH.read_bytes()).hexdigest()
    for bad_field, bad_id in (
        ("study_id", "/abs/path/study"),
        ("compounding_run_id", r"run\escape"),
        ("study_id", "study..escape"),
        ("study_id", "study\x00nul"),
    ):
        id_dir = tmp_path / f"id_{abs(hash((bad_field, bad_id)))}"
        fp, _, _, _ = _build_prereg_pair(id_dir, prereg_sha=prereg_sha)
        fd = json.loads(fp.read_text("utf-8"))
        fd[bad_field] = bad_id
        fp.write_text(json.dumps(fd), encoding="utf-8")
        fsha = hashlib.sha256(fp.read_bytes()).hexdigest()
        assert (
            verify_main(
                [
                    "--manifest",
                    str(fp),
                    "--expected-sha256",
                    fsha,
                    "--output",
                    str(id_dir / "out.json"),
                ]
            )
            == 2
        )

    # _check_pyproject_overlaps fails closed on malformed deps & malformed include-group dicts.
    for bad_toml, exc_type in (
        ("[project]\ndependencies = [123]\n", TypeError),
        ("[project.optional-dependencies]\nextra = [456]\n", TypeError),
        ("[dependency-groups]\ndev = [789]\n", ValueError),
        ("[dependency-groups]\ndev = [{}]\n", ValueError),
        ("[dependency-groups]\ndev = [{include-group = 123}]\n", ValueError),
        ('[dependency-groups]\ndev = [{include-group = ""}]\n', ValueError),
        ('[dependency-groups]\ndev = [{include-group = "base", extra = "x"}]\n', ValueError),
        ('[dependency-groups]\ndev = [{other = "base"}]\n', ValueError),
    ):
        pp = tmp_path / f"bad_pyproject_{abs(hash(bad_toml))}.toml"
        pp.write_text(bad_toml, encoding="utf-8")
        with pytest.raises(exc_type):
            manifest_mod._check_pyproject_overlaps(pp, {"wandb"})
    valid_pp = tmp_path / "valid_pyproject.toml"
    valid_pp.write_text(
        '[project]\ndependencies = ["pydantic>=2"]\n'
        '[dependency-groups]\nbase = ["ruff>=0.1"]\ndev = [{include-group = "base"}]\n',
        encoding="utf-8",
    )
    assert manifest_mod._check_pyproject_overlaps(valid_pp, {"wandb"}) == []


def test_r4_copy_deepcopy_fork_safe_hmac_and_fail_closed_seal_reads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    loaded_cfg, _ = load_prereg_config(PREREG_PATH)
    assert is_prereg_enforced(loaded_cfg) is True

    # 1. ConsumerConfig.__copy__, __deepcopy__, and model_copy(deep=True) succeed without
    #    TypeError on MappingProxyType, strip prereg authority, and preserve frozen mappings.
    shallow_cfg = copy.copy(loaded_cfg)
    deep_cfg = copy.deepcopy(loaded_cfg)
    deep_mc = loaded_cfg.model_copy(deep=True, update={"pbo_max": 0.50})
    for label, cand in (
        ("copy", shallow_cfg),
        ("deepcopy", deep_cfg),
        ("model_copy_deep", deep_mc),
    ):
        assert is_prereg_enforced(cand) is False, label
        assert cand.prereg_enforced is False, label
        assert dict(cand.expected_cell_bindings) == dict(loaded_cfg.expected_cell_bindings), label
        with pytest.raises(TypeError):
            cast(Any, cand.expected_cell_bindings)["legs.ignition.long"] = None
        with pytest.raises(TypeError):
            cast(Any, cand.prereg_unused_inputs)["*"] = ("bar_close",)
    assert is_prereg_enforced(loaded_cfg) is True

    # 2. PID binding & fork key-rotation invalidate both VerifiedPairedReceipt & ConsumerConfig.
    bundle = tmp_path / "bundle"
    _, fit_sha, _, hold_sha = _write_source_bundle(bundle)
    rec, note = select_verified_trading_receipt(
        bundle,
        expected_fit_sha256=fit_sha,
        expected_holdout_sha256=hold_sha,
        expected_reconciled_trials=176,
    )
    assert rec is not None, note
    assert is_verified_receipt(rec) is True

    orig_pid = os.getpid()
    monkeypatch.setattr(contracts_mod.os, "getpid", lambda: orig_pid + 1)
    monkeypatch.setattr(types_mod.os, "getpid", lambda: orig_pid + 1)
    assert is_verified_receipt(rec) is False
    assert is_prereg_enforced(loaded_cfg) is False
    out_pid = evaluate_ratchet(
        candidate_id="r4-pid-mismatch",
        track_name=ConvergenceTrack.TRADING.value,
        trial_number=176,
        baseline_score=rec.baseline_score,
        candidate_score=rec.candidate_score,
        verdicts=_passing_trading_verdicts(),
        paired_receipt=rec,
    )
    assert out_pid.action == RatchetAction.REVERT
    assert "unverified_paired_receipt" in out_pid.failed_gates
    monkeypatch.undo()
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    assert is_verified_receipt(rec) is True
    assert is_prereg_enforced(loaded_cfg) is True

    orig_rkey, orig_pkey = contracts_mod._RECEIPT_KEY, types_mod._PREREG_KEY
    try:
        contracts_mod._rotate_receipt_key()
        types_mod._rotate_prereg_key()
        assert orig_rkey != contracts_mod._RECEIPT_KEY
        assert orig_pkey != types_mod._PREREG_KEY
        assert is_verified_receipt(rec) is False
        assert is_prereg_enforced(loaded_cfg) is False
        out_fork = evaluate_ratchet(
            candidate_id="r4-fork-rotated",
            track_name=ConvergenceTrack.TRADING.value,
            trial_number=176,
            baseline_score=rec.baseline_score,
            candidate_score=rec.candidate_score,
            verdicts=_passing_trading_verdicts(),
            paired_receipt=rec,
        )
        assert out_fork.action == RatchetAction.REVERT
        assert "unverified_paired_receipt" in out_fork.failed_gates
    finally:
        contracts_mod._RECEIPT_KEY = orig_rkey
        types_mod._PREREG_KEY = orig_pkey

    # 3. load_sealed_prereg_sha256 fails closed on unreadable prereg & deeply nested manifest JSON.
    bad_root = tmp_path / "bad_seal_repo"
    (bad_root / "configs").mkdir(parents=True)
    prereg_copy = bad_root / "configs" / "trading_prereg.v1.json"
    prereg_copy.write_bytes(PREREG_PATH.read_bytes())
    manifest_copy = bad_root / "SOTA_CONVERGENCE_MANIFEST.json"
    manifest_copy.write_bytes((b"[" * 5000) + (b"]" * 5000))
    assert load_sealed_prereg_sha256(bad_root) is None

    # Unreadable prereg file returns None without crashing (OSError/PermissionError).
    manifest_copy.write_text('{"inputs_sha256": {}}', encoding="utf-8")
    monkeypatch.setattr(
        manifest_mod, "_sha256_file", lambda _p: (_ for _ in ()).throw(PermissionError("denied"))
    )
    assert load_sealed_prereg_sha256(bad_root) is None
    monkeypatch.undo()
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")

    # Both Dagster and campaign runner cleanly return REVERT when seal/prereg read fails.
    manifest_copy.write_bytes((b"[" * 5000) + (b"]" * 5000))
    monkeypatch.setattr(definitions_mod, "_repo_root", lambda: bad_root)
    monkeypatch.setattr(definitions_mod, "load_and_validate_orca", lambda _r: ({}, []))
    monkeypatch.setenv("COMPOUNDING_RECEIPTS_DIR", str(bundle))
    monkeypatch.setenv("COMPOUNDING_EXPECTED_FIT_SHA256", fit_sha)
    monkeypatch.setenv("COMPOUNDING_EXPECTED_HOLDOUT_SHA256", hold_sha)
    monkeypatch.setenv("COMPOUNDING_RECONCILED_TRIALS", "176")
    mat_bad_seal = definitions_mod.trading_track_gate_asset()
    assert isinstance(mat_bad_seal, MaterializeResult) and mat_bad_seal.metadata is not None
    meta_bs = {
        k: v.value if isinstance(v, MetadataValue) else v for k, v in mat_bad_seal.metadata.items()
    }
    assert meta_bs["ratchet_action"] == RatchetAction.REVERT.value

    monkeypatch.setattr(campaign_mod, "_repo_root", lambda: bad_root)
    res_bad_seal = campaign_mod.run_campaign(
        [
            "--topic",
            "r4-bad-seal",
            "--cluster",
            "trading-early-entry",
            "--track",
            "TRADING",
            "--hypothesis",
            "Deeply nested seal manifest must REVERT cleanly in campaign runner.",
            "--code",
            "alpha + 1.0",
            "--baseline",
            "1.0",
            "--trials",
            "1",
            "--receipts-dir",
            str(bundle),
            "--expected-fit-sha256",
            fit_sha,
            "--expected-holdout-sha256",
            hold_sha,
            "--expected-reconciled-trials",
            "176",
            "--mlflow-uri",
            f"sqlite:///{(tmp_path / 'r4_mlflow.db').as_posix()}",
            "--optuna-db",
            str(tmp_path / "r4_optuna.db"),
            "--memory-dir",
            str(tmp_path / "r4_mem"),
        ]
    )
    assert res_bad_seal["action"] == RatchetAction.REVERT.value


def test_r5_dict_shadow_exclude_copy_real_fork_and_non_ascii_pin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    loaded_cfg, _ = load_prereg_config(PREREG_PATH)
    bundle = tmp_path / "bundle"
    _, fit_sha, _, hold_sha = _write_source_bundle(bundle)
    rec, note = select_verified_trading_receipt(
        bundle,
        expected_fit_sha256=fit_sha,
        expected_holdout_sha256=hold_sha,
        expected_reconciled_trials=176,
    )
    assert rec is not None, note

    # (a) __dict__ signature shadowing via copy/model_copy/BaseModel.copy/direct __dict__ fails.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        rec_c_shadow = rec.copy(update={"_sig": rec._sig})
        rec_b_shadow = BaseModel.copy(rec, update={"_sig": rec._sig})  # ty: ignore[deprecated]
        cfg_c_shadow = loaded_cfg.copy(update={"_prereg_sig": loaded_cfg._prereg_sig})
        cfg_b_shadow = BaseModel.copy(  # ty: ignore[deprecated]
            loaded_cfg, update={"_prereg_sig": loaded_cfg._prereg_sig}
        )
    rec_mc_shadow = rec.model_copy(update={"_sig": rec._sig})
    rec_d_shadow = VerifiedPairedReceipt.model_validate(rec.model_dump())
    rec_d_shadow.__dict__["_sig"] = rec._sig
    for label, cand_rec in (
        ("rec_copy_shadow", rec_c_shadow),
        ("rec_model_copy_shadow", rec_mc_shadow),
        ("rec_base_copy_shadow", rec_b_shadow),
        ("rec_direct_dict_shadow", rec_d_shadow),
    ):
        assert is_verified_receipt(cand_rec) is False, label
        out_s = evaluate_ratchet(
            candidate_id=f"r5-{label}",
            track_name=ConvergenceTrack.TRADING.value,
            trial_number=176,
            baseline_score=rec.baseline_score,
            candidate_score=rec.candidate_score,
            verdicts=_passing_trading_verdicts(),
            paired_receipt=cand_rec,
        )
        assert out_s.action == RatchetAction.REVERT, label
        assert "unverified_paired_receipt" in out_s.failed_gates, label

    cfg_mc_shadow = loaded_cfg.model_copy(update={"_prereg_sig": loaded_cfg._prereg_sig})
    cfg_d_shadow = ConsumerConfig.model_validate(loaded_cfg.model_dump())
    cfg_d_shadow.__dict__["_prereg_sig"] = loaded_cfg._prereg_sig
    for label, cand_cfg in (
        ("cfg_copy_shadow", cfg_c_shadow),
        ("cfg_model_copy_shadow", cfg_mc_shadow),
        ("cfg_base_copy_shadow", cfg_b_shadow),
        ("cfg_direct_dict_shadow", cfg_d_shadow),
    ):
        assert is_prereg_enforced(cand_cfg) is False, label
        assert cand_cfg.prereg_enforced is False, label

    # (b) Legacy ConsumerConfig.copy(deep=True, exclude=...) omits mapping fields without error.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        ex_bind = loaded_cfg.copy(deep=True, exclude={"expected_cell_bindings"})
        ex_unused = loaded_cfg.copy(deep=True, exclude={"prereg_unused_inputs"})
        ex_both = loaded_cfg.copy(
            deep=True, exclude={"expected_cell_bindings", "prereg_unused_inputs"}
        )
    for label, ex_cfg in (("ex_bind", ex_bind), ("ex_unused", ex_unused), ("ex_both", ex_both)):
        assert is_prereg_enforced(ex_cfg) is False, label
        assert ex_cfg.prereg_enforced is False, label
    assert "expected_cell_bindings" not in ex_bind.__dict__
    assert "prereg_unused_inputs" not in ex_unused.__dict__
    with pytest.raises(TypeError):
        cast(Any, ex_bind.prereg_unused_inputs)["*"] = ("bar_close",)

    # (c) Real POSIX os.fork() in a clean single-threaded subprocess verifies register_at_fork.
    if hasattr(os, "fork") and hasattr(os, "register_at_fork"):
        fork_script = (
            "import os\n"
            "from pathlib import Path\n"
            "import sota_convergence.contracts as sc\n"
            "import scripts.backtest_manifest_types as tm\n"
            "from scripts.backtest_manifest_prereg import load_prereg_config\n"
            "cfg, psha = load_prereg_config(Path('configs/trading_prereg.v1.json'))\n"
            "rec = sc.VerifiedPairedReceipt(\n"
            "    receipt_file='pair.json', fit_manifest_sha256='1'*64,\n"
            "    holdout_manifest_sha256='2'*64, prereg_sha256=psha,\n"
            "    prereg_enforced=True, paired_verified=True, paired_holdout_verified=True,\n"
            "    paired_admission_passed=True, admitted_cells=6, total_cells=6,\n"
            "    baseline_score=1.0, candidate_score=2.0, export_eligible=False,\n"
            ")\n"
            "rec._sig = sc._sign_receipt(rec)\n"
            "assert sc.is_verified_receipt(rec) and tm.is_prereg_enforced(cfg)\n"
            "pk_r, pk_p = sc._RECEIPT_KEY, tm._PREREG_KEY\n"
            "pid = os.fork()\n"
            "if pid == 0:\n"
            "    ok = (\n"
            "        sc._RECEIPT_KEY != pk_r and tm._PREREG_KEY != pk_p\n"
            "        and not sc.is_verified_receipt(rec) and not tm.is_prereg_enforced(cfg)\n"
            "    )\n"
            "    os._exit(0 if ok else 42)\n"
            "_, status = os.waitpid(pid, 0)\n"
            "assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0, status\n"
            "assert sc.is_verified_receipt(rec) and tm.is_prereg_enforced(cfg)\n"
        )
        fork_proc = subprocess.run(
            [sys.executable, "-c", fork_script],
            cwd=REPO_ROOT,
            env={**os.environ, "MAC_BROKER_PORTS": "0"},
            check=False,
            capture_output=True,
            text=True,
        )
        assert fork_proc.returncode == 0, fork_proc.stderr or fork_proc.stdout

    # (d) Non-ASCII caller prereg pin cleanly fails closed (REVERT / None, never TypeError).
    for non_ascii in ("café" * 16, "é" + ("0" * 63), "\ud800"):
        out_na = evaluate_ratchet(
            candidate_id="r5-non-ascii",
            track_name=ConvergenceTrack.TRADING.value,
            trial_number=176,
            baseline_score=rec.baseline_score,
            candidate_score=rec.candidate_score,
            verdicts=_passing_trading_verdicts(),
            paired_receipt=rec,
            expected_prereg_sha256=non_ascii,
        )
        assert out_na.action == RatchetAction.REVERT
        assert "prereg_sha256_mismatch" in out_na.failed_gates
        sel_na, _ = select_verified_trading_receipt(
            bundle,
            expected_fit_sha256=fit_sha,
            expected_holdout_sha256=hold_sha,
            expected_prereg_sha256=non_ascii,
            expected_reconciled_trials=176,
        )
        assert sel_na is None
