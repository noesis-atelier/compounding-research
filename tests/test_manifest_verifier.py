"""Adversarial test suite for the offline SHA-256-pinned ADR-0011 backtest manifest verifier."""

from __future__ import annotations

import copy
import hashlib
import json
import os
import stat
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
import scripts.verify_backtest_manifest as vmod
from hypothesis import given
from hypothesis import strategies as st
from pydantic import ValidationError
from scripts.verify_backtest_manifest import (
    IMMUTABLE_MAX_DRAWDOWN_ABS_PCT,
    IMMUTABLE_MAX_STOP_FRAC,
    PREWALL_WALL_NS,
    VERDICT_SCHEMA_VERSION,
    ConsumerConfig,
    ManifestRejectionError,
    load_consumer_config,
    load_verifier_config,
    verify_manifest_bytes,
    verify_manifest_file,
    verify_paired_manifest_bytes,
    verify_paired_manifests,
)
from scripts.verify_backtest_manifest import (
    main as verifier_main,
)

from sota_convergence.contracts import ConvergenceTrack, GateStatus
from sota_convergence.tracks import TRACK_REGISTRY

REPO_ROOT = Path(__file__).resolve().parents[1]
VERIFIER_SCRIPT = REPO_ROOT / "scripts" / "verify_backtest_manifest.py"
EXPECTED_TRADING_GATES = TRACK_REGISTRY[ConvergenceTrack.TRADING].mandatory_gates

FIT_START_NS = 1_704_153_600_000_000_000  # 2024-01-02T00:00:00Z
FIT_END_NS = 1_790_899_199_999_999_999  # 2026-10-01T23:59:59.999999999Z
HOLDOUT_START_NS = 1_790_899_200_000_000_000  # 2026-10-02T00:00:00Z
HOLDOUT_END_NS = PREWALL_WALL_NS  # 2026-10-15T23:59:59.999999999Z
HOUR_NS = 3_600_000_000_000

PREREG_SHA = "a" * 64
DATASET_SHA = "b" * 64
CATALOG_SHA = "c" * 64
RISK_KERNEL_SHA = "ad8071dcd4196c4c529c02107114ebfdda6692bc9d7c220031f1b19ea3e4d847"
COST_TABLE_SHA = "d" * 64
IGNITION_SRC_SHA = "f15c5606352ca98f21e49e015ddb59bd90ab99903ccab2779c13e5f021e9d525"
REVERSAL_SRC_SHA = "a75a0124afe7be428cc50231029e1656c6e73290a5bfc7c1f6ce4a16ee48d050"
PARAMS_SHA = "df4037dd76c686822b1c2557c34248e0a9de85e927c92774091723c91b77e961"
TRUTH_SHA = "e" * 64
GIT_COMMIT = "c1a55c563fbab9ba2eb23aef38319318d475caa5"


def _make_tier(
    *,
    multiplier: float,
    cost_per_side: float,
    mean_bps: float,
    dsr: float,
    pbo: float,
    hac_t: float,
    borrow_cost_bps: float | None = None,
    locate_model: str | None = None,
) -> dict[str, Any]:
    return {
        "cost_multiplier": multiplier,
        "cost_bps_per_side": cost_per_side,
        "cost_bps_round_trip": round(cost_per_side * 2.0, 6),
        "n_trades": 120,
        "mean_bps": mean_bps,
        "cpcv_oos_mean_bps": mean_bps - 1.5,
        "cpcv_splits": 56,
        "cpcv_oos_paths": 21,
        "cpcv_min_samples": 48,
        "cpcv_min_samples_scope": "total_input_trades",
        "cpcv_oos_splits_min_bps": 4.0,
        "cpcv_oos_splits_p05_bps": 7.5 if multiplier == 2.0 else 15.5,
        "cpcv_oos_splits_median_bps": mean_bps - 1.0,
        "embargo_min_ns": 48 * HOUR_NS,
        "label_horizon_ns": 16 * HOUR_NS,
        "refit_per_fold": True,
        "params_fitted": True,
        "dsr": dsr,
        "pbo": pbo,
        "min_trl": 42.0,
        "min_trl_unit": "TRADE_OBSERVATIONS",
        "track_length": 120,
        "sharpe": 0.42 if multiplier == 2.0 else 0.55,
        "sharpe_unit": "PER_TRADE",
        "sr_trials_std": 0.18,
        "dsr_trial_variance_source": "empirical_trials",
        "hac_t": round(hac_t, 4),
        "hac_t_raw": hac_t,
        "hlz_t_hurdle": 4.19,
        "hac_lags": 4,
        "spa_p": 0.008,
        "spa_p_upper": 0.012,
        "spa_n_models": 2,
        "absent_raw_gate1": False,
        "queue_model": "RiskAdverseQueueModel",
        "l1_coverage": 0.98,
        "borrow_cost_bps": borrow_cost_bps,
        "locate_model": locate_model,
        "entry_price": 100.0,
        "stop_distance": "2.00",
        "stop_distance_unit": "USD_PER_SHARE",
        "stop_frac": 0.02,
        "max_session_drawdown_pct": -1.15,
        "rule612_quantized": True,
    }


def _make_cell(
    *,
    cell_id: str,
    definition_id: str,
    src_sha: str,
    kind: str,
    direction: str = "LONG",
    include_holdout: bool = True,
    borrow_cost_bps: float | None = None,
    locate_model: str | None = None,
) -> dict[str, Any]:
    return {
        "cell_id": cell_id,
        "definition_id": definition_id,
        "definition_source_sha256": src_sha,
        "definition_params_sha256": PARAMS_SHA,
        "truth_definition_id": "noesis.truth.extreme_mover.v1",
        "truth_definition_sha256": TRUTH_SHA,
        "kind": kind,
        "direction": direction,
        "trigger_timeframe": "1m",
        "bar_source": "alpaca-sip-1m",
        "all_triggers_scored": True,
        "min_input_ts_ns": FIT_START_NS,
        "max_input_ts_ns": FIT_END_NS - HOUR_NS,
        "max_label_end_ns": FIT_END_NS,
        "source_start_date": "2024-01-02",
        "source_end_date": "2026-10-01",
        "label_start_date": "2024-01-02",
        "label_end_date": "2026-10-01",
        "causality": {
            "bar_close": {"eligible": 120, "checked": 120, "violations": 0},
            "finra_t1_lag": {"eligible": 120, "checked": 120, "violations": 0},
            "sec_acceptance": {"eligible": 120, "checked": 120, "violations": 0},
        },
        "1x": _make_tier(
            multiplier=1.0,
            cost_per_side=6.87,
            mean_bps=32.0,
            dsr=0.985,
            pbo=0.14,
            hac_t=5.1234,
            borrow_cost_bps=borrow_cost_bps,
            locate_model=locate_model,
        ),
        "2x": _make_tier(
            multiplier=2.0,
            cost_per_side=13.74,
            mean_bps=18.26,
            dsr=0.972,
            pbo=0.22,
            hac_t=4.6543,
            borrow_cost_bps=borrow_cost_bps,
            locate_model=locate_model,
        ),
        "hansen_spa_and_newey_west_hac": {
            "doubleml": {"ate": 0.0042, "p_value": 0.009, "ci_lower": 0.0012},
            "mapie": {"empirical_coverage": 0.93, "target_coverage": 0.90},
        },
        "early_entry_control": {
            "status": "COMPUTED",
            "delay_bars": 5,
            "early_oos_mean_bps_2x": 14.5,
            "control_mean_bps_2x": 6.0,
            "edge_vs_control_hac_t": 3.15,
            "trigger_precision": 0.62,
        },
        "vol_gating_ablation": {
            "status": "COMPUTED",
            "vol_surface_arbitrage_free": True,
            "baseline_brier": 0.24,
            "gated_brier": 0.19,
            "baseline_crps": 0.31,
            "gated_crps": 0.25,
        },
        "stress_regimes": {
            "status": "UNAVAILABLE_NO_FIT_VINTAGE",
            "vixcls_ge_30_mean_bps_2x": None,
            "bamlh0a0hym2_ge_6_mean_bps_2x": None,
        },
        "holdout": (
            {
                "prereg_sha256": PREREG_SHA,
                "start_ns": HOLDOUT_START_NS,
                "end_ns": HOLDOUT_END_NS,
                "n_trades": 24,
                "mean_bps_2x": 11.4,
                "holdout_manifest_sha256": "f" * 64,
            }
            if include_holdout
            else None
        ),
        "producer_gates": {gid: True for gid in EXPECTED_TRADING_GATES},
    }


def _valid_long_manifest(*, include_holdout: bool = True) -> dict[str, Any]:
    return {
        "schema_version": "tier0.unified-sota-backtest-manifest.v2",
        "compounding_run_id": "run-2026-12-02-001",
        "study_id": "extreme-mover-early-entry-v1",
        "generated_at_utc": "2026-12-02T04:00:00Z",
        "git_commit": GIT_COMMIT,
        "prereg_sha256": PREREG_SHA,
        "dataset_digest": DATASET_SHA,
        "catalog_snapshot_sha256": CATALOG_SHA,
        "risk_kernel_sha256": RISK_KERNEL_SHA,
        "cost_table_sha256": COST_TABLE_SHA,
        "split_config": {
            "n_groups": 8,
            "n_test_groups": 3,
            "purge_observations": 2,
            "embargo_observations": 2,
            "fit_start_ns": FIT_START_NS,
            "fit_end_ns": FIT_END_NS,
            "holdout_start_ns": HOLDOUT_START_NS,
            "holdout_end_ns": HOLDOUT_END_NS,
            "wall_ns": PREWALL_WALL_NS,
        },
        "registered_cell_ids": ["ignition_long_1m", "reversal_long_1m"],
        "n_trials_cumulative": 176,
        "mlflow_reconciled_trials": 176,
        "window": "FIT",
        "synthetic": False,
        "promotion_eligible": True,
        "live_execution_enabled": False,
        "broker_ports_open": 0,
        "harmful_shift_detected": False,
        "holdout_rows_accessed": 0,
        "parent_manifest_sha256": None,
        "universe_selected_at_ns": FIT_START_NS,
        "thresholds": {
            "cpcv_min_samples": 48,
            "cpcv_min_oos_paths": 16,
            "dsr_min": 0.95,
            "pbo_max": 0.50,
            "spa_alpha": 0.05,
            "hac_t_min": 3.0,
            "cost_bps_per_side_1x_min": 4.0,
            "l1_coverage_min": 0.95,
            "rule612_stop_frac_max": 0.02,
            "session_drawdown_abs_max_pct": 1.50,
            "doubleml_p_max": 0.05,
            "mapie_min_coverage": 0.90,
        },
        "joint_spa": {
            "1x": {
                "spa_n_models": 2,
                "cell_ids": ["ignition_long_1m", "reversal_long_1m"],
                "spa_panel_unit": "ET_TRADE_DATE",
                "spa_n_dates": 690,
                "spa_p_consistent": 0.008,
                "spa_p_upper": 0.015,
                "spa_alpha": 0.05,
            },
            "2x": {
                "spa_n_models": 2,
                "cell_ids": ["ignition_long_1m", "reversal_long_1m"],
                "spa_panel_unit": "ET_TRADE_DATE",
                "spa_n_dates": 690,
                "spa_p_consistent": 0.012,
                "spa_p_upper": 0.021,
                "spa_alpha": 0.05,
            },
        },
        "cells": [
            _make_cell(
                cell_id="ignition_long_1m",
                definition_id="noesis.playback.mtf_ignition.v1",
                src_sha=IGNITION_SRC_SHA,
                kind="IGNITION",
                direction="LONG",
                include_holdout=include_holdout,
            ),
            _make_cell(
                cell_id="reversal_long_1m",
                definition_id="noesis.playback.mtf_reversal.v1",
                src_sha=REVERSAL_SRC_SHA,
                kind="REVERSAL",
                direction="LONG",
                include_holdout=include_holdout,
            ),
        ],
    }


def _valid_holdout_manifest(parent_fit_sha256: str) -> dict[str, Any]:
    hm = _valid_long_manifest(include_holdout=False)
    hm["window"] = "HOLDOUT"
    hm["parent_manifest_sha256"] = parent_fit_sha256
    hm["holdout_rows_accessed"] = 500
    hm["joint_spa"]["1x"]["spa_n_dates"] = 10
    hm["joint_spa"]["2x"]["spa_n_dates"] = 10
    for cell in hm["cells"]:
        cell["min_input_ts_ns"] = HOLDOUT_START_NS
        cell["min_label_start_ns"] = HOLDOUT_START_NS
        cell["max_input_ts_ns"] = HOLDOUT_END_NS - HOUR_NS
        cell["max_label_end_ns"] = HOLDOUT_END_NS
        cell["source_start_date"] = "2026-10-02"
        cell["source_end_date"] = "2026-10-15"
        cell["label_start_date"] = "2026-10-02"
        cell["label_end_date"] = "2026-10-15"
    return hm


def _valid_config(**overrides: Any) -> ConsumerConfig:
    base: dict[str, Any] = {"expected_reconciled_trials": 176}
    base.update(overrides)
    return ConsumerConfig(**base)


def _serialize_and_hash(payload: object) -> tuple[bytes, str]:
    raw = json.dumps(payload, sort_keys=True).encode("utf-8")
    return raw, hashlib.sha256(raw).hexdigest()


def _verify(payload: object, *, config: ConsumerConfig | None = None) -> dict[str, Any]:
    raw, digest = _serialize_and_hash(payload)
    return verify_manifest_bytes(
        raw, expected_sha256=digest, config=config if config is not None else _valid_config()
    )


def _write_manifest(
    tmp_path: Path, payload: object, name: str = "manifest.json"
) -> tuple[Path, str]:
    raw, digest = _serialize_and_hash(payload)
    path = tmp_path / name
    path.write_bytes(raw)
    return path, digest


def test_public_unverified_payload_bypass_removed_and_bytes_api_enforces_sha256(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    assert not hasattr(vmod, "verify_manifest_payload")
    raw, digest = _serialize_and_hash(_valid_long_manifest())
    wrong = ("1" if digest[0] != "1" else "2") + digest[1:]
    with pytest.raises(ManifestRejectionError, match="digest mismatch"):
        verify_manifest_bytes(raw, expected_sha256=wrong)
    verdict = verify_manifest_bytes(raw, expected_sha256=digest, config=_valid_config())
    assert verdict["manifest_sha256"] == digest
    assert verdict["overall_admitted"] is True
    assert verdict["export_eligible"] is False


def test_valid_single_fit_manifest_passes_all_7_gates_but_never_sets_export_eligible(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    path, digest = _write_manifest(tmp_path, _valid_long_manifest(include_holdout=True))

    v1 = verify_manifest_file(path, expected_sha256=digest, config=_valid_config())
    v2 = verify_manifest_file(path, expected_sha256=digest, config=_valid_config())
    assert json.dumps(v1, sort_keys=True) == json.dumps(v2, sort_keys=True)
    assert v1["schema_version"] == VERDICT_SCHEMA_VERSION
    assert v1["manifest_sha256"] == digest
    assert v1["prereg_sha256"] == PREREG_SHA
    assert v1["advisory_only"] is True
    assert v1["overall_admitted"] is True
    assert v1["paired_holdout_verified"] is False
    assert v1["export_eligible"] is False
    assert "requires_paired_holdout_admission" in v1["export_block_reasons"]
    assert v1["ineligibility_reasons"] == []
    assert len(v1["cells"]) == 2

    for cell in v1["cells"]:
        assert tuple(cell["gates"].keys()) == EXPECTED_TRADING_GATES
        for gid in EXPECTED_TRADING_GATES:
            gate = cell["gates"][gid]
            assert gate["status"] == GateStatus.PASS.value, (cell["cell_id"], gid, gate)
            assert gate["threshold_source"] in {"consumer", "producer", "both"}
        assert cell["early_entry"]["status"] == GateStatus.PASS.value
        assert cell["vol_gating_ablation"]["status"] == GateStatus.PASS.value
        assert cell["stress_regimes"]["status"] == "UNAVAILABLE_NO_FIT_VINTAGE"
        assert cell["stress_regimes"]["judged"] is False
        assert cell["ratchet_scores"] == {
            "baseline_score": 6.0,
            "candidate_score": 14.5,
            "metric": "early_entry_control.early_oos_mean_bps_2x_vs_control_mean_bps_2x",
            "comparator": ">",
        }
        assert cell["cell_admitted"] is True
        assert cell["export_eligible"] is False


def test_paired_fit_and_holdout_export_eligibility_and_mismatches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    fit_payload = _valid_long_manifest(include_holdout=False)
    fit_path, fit_sha = _write_manifest(tmp_path, fit_payload, name="fit.json")
    hold_payload = _valid_holdout_manifest(fit_sha)
    hold_path, hold_sha = _write_manifest(tmp_path, hold_payload, name="holdout.json")

    # 1. Valid paired FIT + disjoint digest-verified HOLDOUT:
    #    paired_admission_passed=True, while export_eligible stays False without verified FIT KEEP.
    paired = verify_paired_manifests(
        fit_path,
        fit_sha256=fit_sha,
        holdout_path=hold_path,
        holdout_sha256=hold_sha,
        config=_valid_config(),
    )
    assert paired["overall_admitted"] is True
    assert paired["paired_holdout_verified"] is True
    assert paired["paired_admission_passed"] is True
    assert paired["fit_keep_verified"] is False
    assert paired["export_eligible"] is False
    assert "fit_keep_not_verified_in_s3_advisory_mode" in paired["export_block_reasons"]
    assert paired["manifest_sha256"] == fit_sha
    assert paired["holdout_manifest_sha256"] == hold_sha
    assert all(c["paired_admission_passed"] is True for c in paired["cells"])
    assert all(c["export_eligible"] is False for c in paired["cells"])

    # Also accepts parent_fit_manifest_sha256 alias on HOLDOUT manifest.
    alias_h = _valid_holdout_manifest(fit_sha)
    alias_h["parent_fit_manifest_sha256"] = alias_h.pop("parent_manifest_sha256")
    fit_raw, _ = _serialize_and_hash(fit_payload)
    alias_raw, alias_sha = _serialize_and_hash(alias_h)
    v_alias = verify_paired_manifest_bytes(
        fit_raw,
        fit_sha256=fit_sha,
        holdout_bytes=alias_raw,
        holdout_sha256=alias_sha,
        config=_valid_config(),
    )
    assert v_alias["paired_admission_passed"] is True
    assert v_alias["export_eligible"] is False

    # 2. CLI paired invocation with --holdout-manifest + --holdout-sha256 succeeds.
    cfg_file = tmp_path / "cfg_trials.json"
    cfg_file.write_text(json.dumps({"expected_reconciled_trials": 176}), encoding="utf-8")
    out_paired = tmp_path / "paired_verdict.json"
    rc = verifier_main(
        [
            "--manifest",
            str(fit_path),
            "--expected-sha256",
            fit_sha,
            "--holdout-manifest",
            str(hold_path),
            "--holdout-sha256",
            hold_sha,
            "--config",
            str(cfg_file),
            "--output",
            str(out_paired),
        ]
    )
    assert rc == 0
    cli_paired = json.loads(out_paired.read_text(encoding="utf-8"))
    assert cli_paired["paired_admission_passed"] is True
    assert cli_paired["export_eligible"] is False

    # Half-specified paired CLI flags refused (exit 2).
    assert (
        verifier_main(
            [
                "--manifest",
                str(fit_path),
                "--expected-sha256",
                fit_sha,
                "--holdout-manifest",
                str(hold_path),
            ]
        )
        == 2
    )

    # 3. Wrong parent_manifest_sha256 -> paired_admission_passed=False & overall_admitted=False.
    bad_parent = _valid_holdout_manifest("9" * 64)
    bp_raw, bp_sha = _serialize_and_hash(bad_parent)
    v_bp = verify_paired_manifest_bytes(
        fit_raw,
        fit_sha256=fit_sha,
        holdout_bytes=bp_raw,
        holdout_sha256=bp_sha,
        config=_valid_config(),
    )
    assert v_bp["paired_holdout_verified"] is False
    assert v_bp["paired_admission_passed"] is False
    assert v_bp["overall_admitted"] is False
    assert v_bp["export_eligible"] is False

    # 4. Mismatched definition_source_sha256 on cell 0 -> paired_admission_passed=False.
    bad_def = _valid_holdout_manifest(fit_sha)
    bad_def["cells"][0]["definition_source_sha256"] = "1" * 64
    bd_raw, bd_sha = _serialize_and_hash(bad_def)
    v_bd = verify_paired_manifest_bytes(
        fit_raw,
        fit_sha256=fit_sha,
        holdout_bytes=bd_raw,
        holdout_sha256=bd_sha,
        config=_valid_config(),
    )
    assert v_bd["paired_admission_passed"] is False
    assert v_bd["overall_admitted"] is False
    assert v_bd["cells"][0]["paired_admission_passed"] is False
    assert "holdout_cell_identity_mismatch" in v_bd["cells"][0]["holdout"]["pair_errors"]
    assert v_bd["export_eligible"] is False

    # 5. Registered holdout split mismatch in config -> paired_admission_passed=False.
    cfg_split = _valid_config(
        expected_fit_start_ns=FIT_START_NS,
        expected_fit_end_ns=FIT_END_NS,
        expected_holdout_start_ns=HOLDOUT_START_NS + HOUR_NS,
        expected_holdout_end_ns=HOLDOUT_END_NS,
    )
    v_sp = verify_paired_manifests(
        fit_path,
        fit_sha256=fit_sha,
        holdout_path=hold_path,
        holdout_sha256=hold_sha,
        config=cfg_split,
    )
    assert v_sp["paired_admission_passed"] is False
    assert v_sp["overall_admitted"] is False
    assert "holdout_start_ns_mismatch_config" in v_sp["export_block_reasons"]
    assert v_sp["export_eligible"] is False

    # 6. Passing non-HOLDOUT window as holdout manifest -> refused.
    with pytest.raises(ManifestRejectionError, match="HOLDOUT"):
        verify_paired_manifests(
            fit_path, fit_sha256=fit_sha, holdout_path=fit_path, holdout_sha256=fit_sha
        )


def test_cli_atomic_output_safety_and_protected_path_refusals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    path, digest = _write_manifest(tmp_path, _valid_long_manifest(include_holdout=True))
    cfg_file = tmp_path / "cli_cfg.json"
    cfg_file.write_text(json.dumps({"expected_reconciled_trials": 176}), encoding="utf-8")
    out_file = tmp_path / "verdict.json"

    proc = subprocess.run(
        [
            sys.executable,
            str(VERIFIER_SCRIPT),
            "--manifest",
            str(path),
            "--expected-sha256",
            digest,
            "--config",
            str(cfg_file),
            "--output",
            str(out_file),
        ],
        env={**os.environ, "MAC_BROKER_PORTS": "0"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout == ""
    data = json.loads(out_file.read_text(encoding="utf-8"))
    assert data["schema_version"] == VERDICT_SCHEMA_VERSION
    assert data["manifest_sha256"] == digest
    assert data["overall_admitted"] is True
    assert data["export_eligible"] is False
    assert (stat.S_IMODE(out_file.stat().st_mode) & 0o077) == 0
    assert not (tmp_path / "artifacts").exists()

    # 1. Existing file overwrite MUST be refused (exit 2) without clobbering contents.
    original = out_file.read_text(encoding="utf-8")
    rc_exists = verifier_main(
        ["--manifest", str(path), "--expected-sha256", digest, "--output", str(out_file)]
    )
    assert rc_exists == 2
    assert out_file.read_text(encoding="utf-8") == original

    # 2. Symlink output path refused (exit 2).
    real_target = tmp_path / "real_target.json"
    real_target.write_text("keep", encoding="utf-8")
    out_link = tmp_path / "verdict_link.json"
    out_link.symlink_to(real_target)
    rc_link = verifier_main(
        ["--manifest", str(path), "--expected-sha256", digest, "--output", str(out_link)]
    )
    assert rc_link == 2
    assert real_target.read_text(encoding="utf-8") == "keep"

    # 3. Symlinked parent directory refused (exit 2).
    real_dir = tmp_path / "real_dir"
    real_dir.mkdir()
    sym_dir = tmp_path / "sym_dir"
    sym_dir.symlink_to(real_dir)
    rc_symdir = verifier_main(
        [
            "--manifest",
            str(path),
            "--expected-sha256",
            digest,
            "--output",
            str(sym_dir / "nested.json"),
        ]
    )
    assert rc_symdir == 2
    assert not (real_dir / "nested.json").exists()

    # 4. Protected repository/memory/manifest/git paths refused (exit 2).
    for prot in (
        tmp_path / "artifacts" / "memory" / "verdict.json",
        tmp_path / "SOTA_CONVERGENCE_MANIFEST.json",
        tmp_path / ".git" / "verdict.json",
        REPO_ROOT / "SOTA_CONVERGENCE_MANIFEST.json",
    ):
        rc_prot = verifier_main(
            ["--manifest", str(path), "--expected-sha256", digest, "--output", str(prot)]
        )
        assert rc_prot == 2, prot

    # 5. Overwriting input manifest path refused (exit 2).
    assert (
        verifier_main(["--manifest", str(path), "--expected-sha256", digest, "--output", str(path)])
        == 2
    )


@pytest.mark.parametrize("bad_env", [None, "", "1", "true", "0 "])
def test_mac_broker_ports_nonzero_refused_before_reading_file_or_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, bad_env: str | None
) -> None:
    if bad_env is None:
        monkeypatch.delenv("MAC_BROKER_PORTS", raising=False)
    else:
        monkeypatch.setenv("MAC_BROKER_PORTS", bad_env)
    missing = tmp_path / "never_opened.json"
    with pytest.raises(ManifestRejectionError, match="MAC_BROKER_PORTS"):
        verify_manifest_file(missing, expected_sha256="a" * 64)
    with pytest.raises(ManifestRejectionError, match="MAC_BROKER_PORTS"):
        load_consumer_config(missing)
    with pytest.raises(ManifestRejectionError, match="MAC_BROKER_PORTS"):
        load_verifier_config(missing)


@pytest.mark.parametrize(
    "bad_pin",
    ["", "short", "A" * 64, "g" * 64, ("a" * 63) + " ", "0" * 65],
)
def test_sha256_pin_format_and_mismatch_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, bad_pin: str
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    path, digest = _write_manifest(tmp_path, _valid_long_manifest())
    with pytest.raises(ManifestRejectionError, match="SHA-256"):
        verify_manifest_file(path, expected_sha256=bad_pin)

    wrong_digest = ("1" if digest[0] != "1" else "2") + digest[1:]
    with pytest.raises(ManifestRejectionError, match="digest mismatch"):
        verify_manifest_file(path, expected_sha256=wrong_digest)


def test_symlink_nonregular_oversized_malformed_and_duplicate_keys_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    real_file, digest = _write_manifest(tmp_path, _valid_long_manifest())
    link = tmp_path / "manifest_link.json"
    link.symlink_to(real_file)
    with pytest.raises(ManifestRejectionError, match="symlink"):
        verify_manifest_file(link, expected_sha256=digest)

    subdir = tmp_path / "as_dir"
    subdir.mkdir()
    with pytest.raises(ManifestRejectionError, match="regular file"):
        verify_manifest_file(subdir, expected_sha256=digest)

    with pytest.raises(ManifestRejectionError, match="size"):
        verify_manifest_file(real_file, expected_sha256=digest, max_bytes=32)

    bad_json = tmp_path / "bad.json"
    bad_raw = b"{not valid json"
    bad_json.write_bytes(bad_raw)
    with pytest.raises(ManifestRejectionError, match="JSON"):
        verify_manifest_file(bad_json, expected_sha256=hashlib.sha256(bad_raw).hexdigest())

    list_json = tmp_path / "list.json"
    list_raw = b"[1, 2, 3]"
    list_json.write_bytes(list_raw)
    with pytest.raises(ManifestRejectionError, match="object"):
        verify_manifest_file(list_json, expected_sha256=hashlib.sha256(list_raw).hexdigest())

    dup_json = tmp_path / "dup.json"
    dup_raw = b'{"study_id": "a", "study_id": "b"}'
    dup_json.write_bytes(dup_raw)
    with pytest.raises(ManifestRejectionError, match="Duplicate"):
        verify_manifest_file(dup_json, expected_sha256=hashlib.sha256(dup_raw).hexdigest())


@pytest.mark.parametrize(
    "raw_key",
    ["bars", "rows", "ohlcv", "ticks", "trades", "candles", "quotes", "filings"],
)
def test_embedded_raw_market_row_arrays_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, raw_key: str
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    payload = _valid_long_manifest()
    payload["cells"][0][raw_key] = [{"symbol": "AAPL", "c": 210.5}]
    path, digest = _write_manifest(tmp_path, payload, name=f"raw_{raw_key}.json")
    with pytest.raises(ManifestRejectionError, match="raw market"):
        verify_manifest_file(path, expected_sha256=digest)

    disguised = _valid_long_manifest()
    disguised["cells"][0]["extra_series"] = [
        {"o": 100.0, "h": 102.0, "l": 99.5, "c": 101.2, "v": 10000}
    ]
    dpath, ddigest = _write_manifest(tmp_path, disguised, name=f"disguised_{raw_key}.json")
    with pytest.raises(ManifestRejectionError, match="raw market"):
        verify_manifest_file(dpath, expected_sha256=ddigest)


def test_nan_inf_bool_and_extreme_count_bounds_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    for token in ("NaN", "Infinity", "-Infinity"):
        raw = f'{{"mean_bps": {token}}}'.encode()
        p = tmp_path / f"const_{token}.json"
        p.write_bytes(raw)
        with pytest.raises(ManifestRejectionError, match="Non-finite"):
            verify_manifest_file(p, expected_sha256=hashlib.sha256(raw).hexdigest())

    # Bool as int / float, float as int refused.
    for mut in (
        lambda m: m.__setitem__("n_trials_cumulative", True),
        lambda m: m["cells"][0]["2x"].__setitem__("dsr", True),
        lambda m: m["cells"][0]["2x"].__setitem__("n_trades", 120.0),
    ):
        payload = _valid_long_manifest()
        mut(payload)
        with pytest.raises(ManifestRejectionError):
            _verify(payload)

    # Extreme n_groups and n_trials_cumulative refused deterministically (no OverflowError/hang).
    huge_groups = _valid_long_manifest()
    huge_groups["split_config"]["n_groups"] = 100_000
    huge_groups["split_config"]["n_test_groups"] = 50_000
    with pytest.raises(ManifestRejectionError):
        _verify(huge_groups)

    huge_trials = _valid_long_manifest()
    huge_trials["n_trials_cumulative"] = 10**12
    huge_trials["mlflow_reconciled_trials"] = 10**12
    with pytest.raises(ManifestRejectionError):
        _verify(huge_trials)


def test_post_wall_chronological_bounds_split_binding_and_partial_pit_violations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    # 1. Post-wall timestamp (> 2026-10-15) -> FAIL
    post_ts = _valid_long_manifest()
    post_ts["cells"][0]["max_input_ts_ns"] = PREWALL_WALL_NS + 1
    v_ts = _verify(post_ts)
    assert (
        v_ts["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value
    )
    assert v_ts["cells"][0]["ratchet_scores"] is None

    # 2. Inverted FIT dates (source_start_date > source_end_date) and lower-bound breach -> FAIL
    inv_dt = _valid_long_manifest()
    inv_dt["cells"][0]["source_start_date"] = "2026-10-02"
    inv_dt["cells"][0]["source_end_date"] = "2026-10-01"
    v_inv = _verify(inv_dt)
    assert (
        v_inv["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value
    )

    early_ts = _valid_long_manifest()
    early_ts["cells"][0]["min_input_ts_ns"] = FIT_START_NS - 1
    v_early = _verify(early_ts)
    assert (
        v_early["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"]
        == GateStatus.FAIL.value
    )

    # 3. Missing FIT min_input_ts_ns -> DISCARD_INSUFFICIENT_EVIDENCE
    miss_min = _valid_long_manifest()
    miss_min["cells"][0]["min_input_ts_ns"] = None
    v_mmin = _verify(miss_min)
    assert (
        v_mmin["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )

    # 4. Registered split window mismatch in config -> FAIL
    cfg_bad_split = ConsumerConfig(expected_fit_start_ns=FIT_START_NS + HOUR_NS)
    v_sp = _verify(_valid_long_manifest(), config=cfg_bad_split)
    assert (
        v_sp["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value
    )

    # 5. Partial causality dict with violations=1 alongside missing bar_close -> FAIL > DISCARD
    partial_viol = _valid_long_manifest()
    partial_viol["cells"][0]["causality"] = {
        "bar_close": None,
        "finra_t1_lag": {"eligible": 120},
        "sec_acceptance": {"violations": 1},
    }
    v_pv = _verify(partial_viol)
    assert (
        v_pv["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value
    )

    # 6. Incomplete coverage (violations == 0) -> DISCARD; attested eligible == 0 -> PASS
    zero_den = _valid_long_manifest()
    zero_den["cells"][0]["causality"]["sec_acceptance"] = {
        "eligible": 0,
        "checked": 0,
        "violations": 0,
    }
    assert (
        _verify(zero_den)["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )
    cfg_unused = _valid_config(prereg_unused_inputs={"ignition_long_1m": ("sec_acceptance",)})
    assert (
        _verify(zero_den, config=cfg_unused)["cells"][0]["gates"]["pit_causal_wall_2026_10_15"][
            "status"
        ]
        == GateStatus.PASS.value
    )


def test_required_lineage_producer_thresholds_and_trial_reconciliation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    # 1. Missing catalog_snapshot_sha256 -> ineligible (never admitted).
    no_cat = _valid_long_manifest()
    no_cat["catalog_snapshot_sha256"] = None
    v_cat = _verify(no_cat)
    assert v_cat["overall_admitted"] is False
    assert "missing_catalog_snapshot_sha256" in v_cat["ineligibility_reasons"]

    # 2. Missing registered_cell_ids -> ineligible + SPA DISCARD (never admitted).
    no_reg = _valid_long_manifest()
    no_reg["registered_cell_ids"] = None
    v_reg = _verify(no_reg)
    assert v_reg["overall_admitted"] is False
    assert (
        v_reg["cells"][0]["gates"]["hansen_spa_and_newey_west_hac"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )

    # 3. Missing producer thresholds -> DISCARD_INSUFFICIENT_EVIDENCE (never silent PASS).
    no_thr = _valid_long_manifest()
    no_thr["thresholds"]["dsr_min"] = None
    no_thr["thresholds"]["doubleml_p_max"] = None
    v_thr = _verify(no_thr)
    assert v_thr["overall_admitted"] is False
    assert (
        v_thr["cells"][0]["gates"]["dsr_pbo_mintrl_true_trial_n"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )
    assert (
        v_thr["cells"][0]["gates"]["hansen_spa_and_newey_west_hac"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )

    # 4. Missing mlflow_reconciled_trials -> DISCARD; under-reported n_trials -> FAIL.
    no_rec = _valid_long_manifest()
    no_rec["mlflow_reconciled_trials"] = None
    v_rec = _verify(no_rec)
    assert (
        v_rec["cells"][0]["gates"]["dsr_pbo_mintrl_true_trial_n"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )

    under_n = _valid_long_manifest()
    under_n["n_trials_cumulative"] = 175
    under_n["mlflow_reconciled_trials"] = 200
    v_un = _verify(under_n)
    assert (
        v_un["cells"][0]["gates"]["dsr_pbo_mintrl_true_trial_n"]["status"] == GateStatus.FAIL.value
    )

    cfg_rec = ConsumerConfig(expected_reconciled_trials=250)
    v_crec = _verify(_valid_long_manifest(), config=cfg_rec)
    assert (
        v_crec["cells"][0]["gates"]["dsr_pbo_mintrl_true_trial_n"]["status"]
        == GateStatus.FAIL.value
    )


def test_joint_spa_registered_family_k_and_panel_unit_whitelist(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    # 1. Arbitrary spa_panel_unit refused by strict whitelist.
    bad_unit = _valid_long_manifest()
    bad_unit["joint_spa"]["2x"]["spa_panel_unit"] = "ARBITRARY_UNIT"
    with pytest.raises(ManifestRejectionError):
        _verify(bad_unit)

    # 2. Shrunk single-cell manifest without explicit consumer single-cell prereg -> DISCARD.
    shrunk = _valid_long_manifest()
    shrunk["cells"] = [shrunk["cells"][0]]
    shrunk["registered_cell_ids"] = ["ignition_long_1m"]
    shrunk["joint_spa"]["1x"]["spa_n_models"] = 1
    shrunk["joint_spa"]["1x"]["cell_ids"] = ["ignition_long_1m"]
    shrunk["joint_spa"]["2x"]["spa_n_models"] = 1
    shrunk["joint_spa"]["2x"]["cell_ids"] = ["ignition_long_1m"]
    v_shrunk = _verify(shrunk)
    assert v_shrunk["overall_admitted"] is False
    assert (
        v_shrunk["cells"][0]["gates"]["hansen_spa_and_newey_west_hac"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )

    # Explicit consumer single-cell preregistration admits single-cell study.
    cfg_single = _valid_config(expected_cell_ids=("ignition_long_1m",))
    assert _verify(shrunk, config=cfg_single)["overall_admitted"] is True

    # 3. Marginal SPA when registered family has K=2 -> DISCARD (or FAIL on count mismatch).
    marg = _valid_long_manifest()
    marg["joint_spa"]["2x"]["spa_n_models"] = 1
    marg["joint_spa"]["2x"]["cell_ids"] = ["ignition_long_1m"]
    v_marg = _verify(marg)
    assert v_marg["overall_admitted"] is False
    assert (
        v_marg["cells"][0]["gates"]["hansen_spa_and_newey_west_hac"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )

    # 4. Missing nested DoubleML / MAPIE and v1 top-level shadow.mapie fallback refused.
    v1_shadow = _valid_long_manifest()
    v1_shadow["shadow"] = {
        "harmful_shift_detected": False,
        "mapie": {"empirical_coverage": 0.96, "target_coverage": 0.90},
    }
    for cell in v1_shadow["cells"]:
        cell["hansen_spa_and_newey_west_hac"] = None
    v_sh = _verify(v1_shadow)
    assert v_sh["overall_admitted"] is False
    assert (
        v_sh["cells"][0]["gates"]["hansen_spa_and_newey_west_hac"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )


def test_aggregate_ratchet_baseline_and_matched_oos_early_entry_control(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    assert "ratchet_baseline_score" not in ConsumerConfig.model_fields

    # 1. Early-entry matched OOS aggregate <= delayed comparator FAILS even when tier_2x.mean_bps
    #    (18.26) is well above control_mean_bps_2x (6.0)!
    bad_ee = _valid_long_manifest()
    bad_ee["cells"][0]["early_entry_control"]["early_oos_mean_bps_2x"] = 5.5
    v_ee = _verify(bad_ee)
    assert v_ee["cells"][0]["early_entry"]["status"] == GateStatus.FAIL.value
    assert v_ee["cells"][0]["ratchet_scores"] is None
    assert v_ee["overall_admitted"] is False

    # 2. Missing matched OOS early-entry aggregate or missing delay -> DISCARD & ratchet None.
    no_matched = _valid_long_manifest()
    no_matched["cells"][0]["early_entry_control"]["early_oos_mean_bps_2x"] = None
    v_nm = _verify(no_matched)
    assert (
        v_nm["cells"][0]["early_entry"]["status"] == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )
    assert v_nm["cells"][0]["ratchet_scores"] is None

    no_delay = _valid_long_manifest()
    no_delay["cells"][0]["early_entry_control"]["delay_bars"] = None
    v_nd = _verify(no_delay)
    assert (
        v_nd["cells"][0]["early_entry"]["status"] == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )

    zero_delay = _valid_long_manifest()
    zero_delay["cells"][0]["early_entry_control"]["delay_bars"] = 0
    v_zd = _verify(zero_delay)
    assert v_zd["cells"][0]["early_entry"]["status"] == GateStatus.FAIL.value

    # 3. delay_seconds > 0 also satisfies positive control delay requirement.
    sec_delay = _valid_long_manifest()
    sec_delay["cells"][0]["early_entry_control"]["delay_bars"] = None
    sec_delay["cells"][0]["early_entry_control"]["delay_seconds"] = 300
    assert _verify(sec_delay)["cells"][0]["early_entry"]["status"] == GateStatus.PASS.value


def test_stress_regimes_computed_incomplete_absent_and_negative_proper_scores(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    # 1. Absent stress_regimes -> DISCARD (NOT relabeled UNAVAILABLE_NO_FIT_VINTAGE) & not admitted!
    absent_sr = _valid_long_manifest()
    absent_sr["cells"][0]["stress_regimes"] = None
    v_abs = _verify(absent_sr)
    assert (
        v_abs["cells"][0]["stress_regimes"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )
    assert v_abs["cells"][0]["cell_admitted"] is False
    assert v_abs["overall_admitted"] is False

    # 2. COMPUTED stress_regimes missing one regime -> DISCARD & overall_admitted=False!
    inc_sr = _valid_long_manifest()
    inc_sr["cells"][0]["stress_regimes"] = {
        "status": "COMPUTED",
        "vixcls_ge_30_mean_bps_2x": 4.2,
        "bamlh0a0hym2_ge_6_mean_bps_2x": None,
    }
    v_inc = _verify(inc_sr)
    assert (
        v_inc["cells"][0]["stress_regimes"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )
    assert v_inc["overall_admitted"] is False

    # 3. COMPUTED with both passing -> PASS & admitted.
    ok_sr = _valid_long_manifest()
    ok_sr["cells"][0]["stress_regimes"] = {
        "status": "COMPUTED",
        "vixcls_ge_30_mean_bps_2x": 4.2,
        "bamlh0a0hym2_ge_6_mean_bps_2x": 2.1,
    }
    v_ok = _verify(ok_sr)
    assert v_ok["cells"][0]["stress_regimes"]["status"] == GateStatus.PASS.value
    assert v_ok["overall_admitted"] is True

    # 4. Negative proper scores (brier, crps, log_loss) MUST FAIL!
    for field in ("gated_brier", "baseline_brier", "gated_crps", "gated_log_loss"):
        neg_ps = _valid_long_manifest()
        if "log_loss" in field:
            neg_ps["cells"][0]["vol_gating_ablation"]["baseline_log_loss"] = 0.45
        neg_ps["cells"][0]["vol_gating_ablation"][field] = -0.05
        v_neg = _verify(neg_ps)
        assert v_neg["cells"][0]["vol_gating_ablation"]["status"] == GateStatus.FAIL.value, field
        assert v_neg["overall_admitted"] is False


def test_immutable_risk_caps_numeric_rule612_quantization_and_strict_field_checks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    assert pytest.approx(0.02) == IMMUTABLE_MAX_STOP_FRAC
    assert pytest.approx(1.50) == IMMUTABLE_MAX_DRAWDOWN_ABS_PCT

    # 1. Config attempting to relax beyond 2% stop or 1.50% drawdown rejected!
    with pytest.raises(ValidationError):
        ConsumerConfig(rule612_stop_frac_max=0.03)
    with pytest.raises(ValidationError):
        ConsumerConfig(session_drawdown_abs_max_pct=2.0)

    # Producer trying to relax thresholds beyond immutable caps still FAILS >2% / >1.50%.
    relaxed = _valid_long_manifest()
    relaxed["thresholds"]["rule612_stop_frac_max"] = 0.05
    relaxed["thresholds"]["session_drawdown_abs_max_pct"] = 3.0
    relaxed["cells"][0]["2x"]["stop_frac"] = 0.025
    relaxed["cells"][1]["2x"]["max_session_drawdown_pct"] = -1.75
    v_rel = _verify(relaxed)
    assert (
        v_rel["cells"][0]["gates"]["decimal_rule612_and_drawdown_invariants"]["status"]
        == GateStatus.FAIL.value
    )
    assert (
        v_rel["cells"][1]["gates"]["decimal_rule612_and_drawdown_invariants"]["status"]
        == GateStatus.FAIL.value
    )

    # 2. Numeric Rule-612 quantization check catches non-penny stop_distance despite boolean True!
    bad_tick = _valid_long_manifest()
    bad_tick["cells"][0]["2x"]["stop_distance"] = "2.005"
    bad_tick["cells"][0]["2x"]["rule612_quantized"] = True
    v_tick = _verify(bad_tick)
    assert (
        v_tick["cells"][0]["gates"]["decimal_rule612_and_drawdown_invariants"]["status"]
        == GateStatus.FAIL.value
    )

    # 3. Tier-level cpcv_min_samples actually enforced (150 > n_trades=120 -> FAIL).
    tier_min = _valid_long_manifest()
    tier_min["cells"][0]["1x"]["cpcv_min_samples"] = 150
    tier_min["cells"][0]["2x"]["cpcv_min_samples"] = 150
    v_tm = _verify(tier_min)
    assert v_tm["cells"][0]["gates"]["cpcv_min_16_samples"]["status"] == GateStatus.FAIL.value

    # 4. Out-of-range higher L1 coverage (1.50 alongside 0.98) MUST FAIL!
    bad_l1 = _valid_long_manifest()
    bad_l1["cells"][0]["2x"]["l1_coverage"] = 1.50
    v_l1 = _verify(bad_l1)
    assert (
        v_l1["cells"][0]["gates"]["hftbacktest_1x_2x_cost_parity"]["status"]
        == GateStatus.FAIL.value
    )

    # 5. Empty/whitespace locate_model on SHORT cell MUST FAIL!
    ws_short = _valid_long_manifest()
    ws_short["cells"][0]["direction"] = "SHORT"
    for t in ("1x", "2x"):
        ws_short["cells"][0][t]["borrow_cost_bps"] = 25.0
        ws_short["cells"][0][t]["locate_model"] = "   "
    v_ws = _verify(ws_short)
    assert (
        v_ws["cells"][0]["gates"]["hftbacktest_1x_2x_cost_parity"]["status"]
        == GateStatus.FAIL.value
    )

    # 6. Unknown producer veto ID fails closed (blocks admission, never silently ignored)!
    unk_veto = _valid_long_manifest()
    unk_veto["cells"][0]["producer_gates"]["unrecognized_safety_veto"] = False
    v_unk = _verify(unk_veto)
    assert v_unk["cells"][0]["cell_admitted"] is False
    assert v_unk["overall_admitted"] is False
    assert "unrecognized_safety_veto" in v_unk["cells"][0]["unknown_producer_gates"]


def test_stricter_wins_threshold_ownership_and_realistic_incomplete_sample(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    m_consumer = _valid_long_manifest()
    m_consumer["thresholds"]["dsr_min"] = 0.80
    m_consumer["cells"][0]["1x"]["dsr"] = 0.92
    m_consumer["cells"][0]["2x"]["dsr"] = 0.90
    g_con = _verify(m_consumer)["cells"][0]["gates"]["dsr_pbo_mintrl_true_trial_n"]
    assert g_con["status"] == GateStatus.FAIL.value
    assert g_con["threshold_source"] == "consumer"
    assert g_con["effective_threshold"] == pytest.approx(0.95)

    m_prod = _valid_long_manifest()
    m_prod["thresholds"]["dsr_min"] = 0.99
    m_prod["cells"][0]["1x"]["dsr"] = 0.98
    m_prod["cells"][0]["2x"]["dsr"] = 0.97
    g_prod = _verify(m_prod)["cells"][0]["gates"]["dsr_pbo_mintrl_true_trial_n"]
    assert g_prod["status"] == GateStatus.FAIL.value
    assert g_prod["threshold_source"] == "producer"
    assert g_prod["effective_threshold"] == pytest.approx(0.99)

    # Realistic incomplete pre-PR2/PR3 sample rejected / undecided, exit code 1.
    sample = _valid_long_manifest(include_holdout=False)
    sample["synthetic"] = True
    sample["promotion_eligible"] = False
    sample["harmful_shift_detected"] = True
    sample["joint_spa"] = None
    sample["cells"][0]["causality"] = None
    sample["cells"][0]["hansen_spa_and_newey_west_hac"] = None
    sample["cells"][0]["2x"]["absent_raw_gate1"] = True
    sample["cells"][0]["early_entry_control"] = {"status": "NOT_COMPUTED"}
    sample["cells"][1]["direction"] = "SHORT"
    sample["cells"][1]["1x"]["borrow_cost_bps"] = None
    sample["cells"][1]["1x"]["locate_model"] = "UNMODELED"
    sample["cells"][1]["2x"]["borrow_cost_bps"] = None
    sample["cells"][1]["2x"]["locate_model"] = "UNMODELED"
    path, digest = _write_manifest(tmp_path, sample, name="pre_pr2_sample.json")
    verdict = verify_manifest_file(path, expected_sha256=digest)
    assert verdict["overall_admitted"] is False
    assert verdict["export_eligible"] is False
    assert set(verdict["ineligibility_reasons"]) >= {
        "synthetic_manifest",
        "producer_not_promotion_eligible",
        "harmful_shift_detected",
    }
    out_path = tmp_path / "sample_verdict.json"
    assert (
        verifier_main(
            ["--manifest", str(path), "--expected-sha256", digest, "--output", str(out_path)]
        )
        == 1
    )


def test_standalone_holdout_never_export_eligible_and_pit_lookahead_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    bad_h = _valid_holdout_manifest("9" * 64)
    bad_h["parent_manifest_sha256"] = None
    with pytest.raises(ManifestRejectionError, match="parent_manifest_sha256"):
        _verify(bad_h)

    ok_h = _valid_holdout_manifest("9" * 64)
    v_h = _verify(ok_h)
    assert v_h["overall_admitted"] is True
    assert v_h["paired_holdout_verified"] is False
    assert v_h["export_eligible"] is False
    assert v_h["cells"][0]["holdout"]["disjoint_prewall"] is True
    assert v_h["cells"][0]["export_eligible"] is False

    bad_pit = _valid_long_manifest()
    bad_pit["holdout_rows_accessed"] = 1
    bad_pit["live_execution_enabled"] = True
    bad_pit["cells"][1]["truth_definition_id"] = bad_pit["cells"][1]["definition_id"]
    v_pit = _verify(bad_pit)
    assert (
        v_pit["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value
    )
    assert v_pit["cells"][0]["gates"]["mac_broker_ports_zero"]["status"] == GateStatus.FAIL.value
    assert (
        v_pit["cells"][1]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value
    )


def test_cli_config_binding_standalone_cwd_and_zero_network_audit_hook(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    payload = _valid_long_manifest()
    payload["cells"][0]["causality"]["sec_acceptance"] = {
        "eligible": 0,
        "checked": 0,
        "violations": 0,
    }
    mpath, digest = _write_manifest(tmp_path, payload, name="m_cfg.json")
    good_cfg = tmp_path / "good_cfg.json"
    good_cfg.write_text(
        json.dumps(
            {
                "expected_prereg_sha256": PREREG_SHA,
                "expected_study_id": "extreme-mover-early-entry-v1",
                "expected_git_commit": GIT_COMMIT,
                "expected_risk_kernel_sha256": RISK_KERNEL_SHA,
                "expected_cell_ids": ["ignition_long_1m", "reversal_long_1m"],
                "expected_fit_start_ns": FIT_START_NS,
                "expected_fit_end_ns": FIT_END_NS,
                "expected_holdout_start_ns": HOLDOUT_START_NS,
                "expected_holdout_end_ns": HOLDOUT_END_NS,
                "expected_reconciled_trials": 176,
                "prereg_unused_inputs": {"ignition_long_1m": ["sec_acceptance"]},
            }
        ),
        encoding="utf-8",
    )
    proc = subprocess.run(
        [
            sys.executable,
            str(VERIFIER_SCRIPT),
            "--manifest",
            str(mpath),
            "--expected-sha256",
            digest,
            "--config",
            str(good_cfg),
        ],
        cwd=str(tmp_path),
        env={**os.environ, "MAC_BROKER_PORTS": "0"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout)["overall_admitted"] is True

    forbidden_events: list[str] = []

    def _audit(event: str, _args: tuple[object, ...]) -> None:
        if event.startswith(("socket.", "subprocess.", "os.system", "os.posix_spawn")):
            forbidden_events.append(event)

    sys.addaudithook(_audit)
    verdict = verify_manifest_file(
        mpath,
        expected_sha256=digest,
        config=load_verifier_config(good_cfg),
    )
    assert verdict["overall_admitted"] is True
    assert forbidden_events == []


@given(
    violations=st.integers(min_value=1, max_value=10_000),
    stream=st.sampled_from(["bar_close", "finra_t1_lag", "sec_acceptance"]),
)
def test_hypothesis_any_nonzero_causality_violation_always_fails_pit_gate(
    violations: int, stream: str
) -> None:
    os.environ["MAC_BROKER_PORTS"] = "0"
    payload = copy.deepcopy(_valid_long_manifest())
    payload["cells"][0]["causality"][stream]["violations"] = violations
    verdict = _verify(payload)
    assert (
        verdict["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"]
        == GateStatus.FAIL.value
    )
    assert verdict["overall_admitted"] is False
    assert verdict["export_eligible"] is False


@given(byte_idx=st.integers(min_value=0, max_value=2048))
def test_hypothesis_any_byte_mutation_rejected_by_sha256_pin(
    tmp_path_factory: pytest.TempPathFactory, byte_idx: int
) -> None:
    os.environ["MAC_BROKER_PORTS"] = "0"
    raw, pin = _serialize_and_hash(_valid_long_manifest())
    pos = byte_idx % len(raw)
    mutated = bytearray(raw)
    mutated[pos] ^= 0x01
    tdir = tmp_path_factory.mktemp("mut")
    mpath = tdir / "mutated.json"
    mpath.write_bytes(bytes(mutated))
    with pytest.raises(ManifestRejectionError, match="digest mismatch"):
        verify_manifest_file(mpath, expected_sha256=pin)


def test_regression_embargo_short_modeled_veto_equality_shadow_and_legacy_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    # 1. embargo_min_ns < label_horizon_ns -> FAIL
    bad_emb = _valid_long_manifest()
    bad_emb["cells"][0]["2x"]["embargo_min_ns"] = 4 * HOUR_NS
    bad_emb["cells"][0]["2x"]["label_horizon_ns"] = 16 * HOUR_NS
    assert _verify(bad_emb)["cells"][0]["gates"]["cpcv_min_16_samples"]["status"] == "FAIL"

    # 2. Modeled SHORT cell (borrow_cost_bps + valid locate_model) -> PASS
    m_short = _valid_long_manifest()
    m_short["cells"][0]["direction"] = "SHORT"
    for tier in ("1x", "2x"):
        m_short["cells"][0][tier]["borrow_cost_bps"] = 25.0
        m_short["cells"][0][tier]["locate_model"] = "FINRA_T1_LOCATE"
    v_short = _verify(m_short)
    assert v_short["cells"][0]["gates"]["hftbacktest_1x_2x_cost_parity"]["status"] == "PASS"
    assert v_short["overall_admitted"] is True

    # 3. Known producer veto False -> DISCARD; fallback_0_25 -> DISCARD; low reconciled N -> DISCARD
    veto_m = _valid_long_manifest()
    veto_m["cells"][0]["producer_gates"]["cpcv_min_16_samples"] = False
    assert (
        _verify(veto_m)["cells"][0]["gates"]["cpcv_min_16_samples"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )
    m_fb = _valid_long_manifest()
    m_fb["cells"][0]["2x"]["dsr_trial_variance_source"] = "fallback_0_25"
    assert (
        _verify(m_fb)["cells"][0]["gates"]["dsr_pbo_mintrl_true_trial_n"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )
    m_low_n = _valid_long_manifest()
    m_low_n["n_trials_cumulative"] = 50
    m_low_n["mlflow_reconciled_trials"] = 50
    assert (
        _verify(m_low_n, config=_valid_config(expected_reconciled_trials=50))["cells"][0]["gates"][
            "dsr_pbo_mintrl_true_trial_n"
        ]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )

    # 4. Strict equality boundaries: PBO == 0.50 -> FAIL; SPA p_upper == 0.05 -> FAIL
    m_eq = _valid_long_manifest()
    m_eq["cells"][0]["2x"]["pbo"] = 0.50
    m_eq["joint_spa"]["2x"]["spa_p_upper"] = 0.05
    v_eq = _verify(m_eq)
    assert v_eq["cells"][0]["gates"]["dsr_pbo_mintrl_true_trial_n"]["status"] == "FAIL"
    assert v_eq["cells"][0]["gates"]["hansen_spa_and_newey_west_hac"]["status"] == "FAIL"

    # 5. shadow.harmful_shift_detected=True flags ineligibility; legacy causality keys refused
    shift_m = _valid_long_manifest()
    shift_m["shadow"] = {"harmful_shift_detected": True, "mapie": None}
    assert "harmful_shift_detected" in _verify(shift_m)["ineligibility_reasons"]

    legacy_c = _valid_long_manifest()
    legacy_c["cells"][0]["causality"] = {
        "bar_close": {"eligible": 120, "checked": 120, "violations": 0},
        "finra_t1": {"eligible": 120, "checked": 120, "violations": 0},
        "sec_filing": {"eligible": 120, "checked": 120, "violations": 0},
    }
    with pytest.raises(ManifestRejectionError):
        _verify(legacy_c)

    # 6. Sub-$1 Rule-612 stop_distance quantization (0.0001 tick passes, 0.00005 fails)
    sub1_ok = _valid_long_manifest()
    for t in ("1x", "2x"):
        sub1_ok["cells"][0][t]["entry_price"] = 0.80
        sub1_ok["cells"][0][t]["stop_distance"] = "0.0160"
    assert (
        _verify(sub1_ok)["cells"][0]["gates"]["decimal_rule612_and_drawdown_invariants"]["status"]
        == GateStatus.PASS.value
    )
    sub1_bad = copy.deepcopy(sub1_ok)
    sub1_bad["cells"][0]["2x"]["stop_distance"] = "0.01605"
    assert (
        _verify(sub1_bad)["cells"][0]["gates"]["decimal_rule612_and_drawdown_invariants"]["status"]
        == GateStatus.FAIL.value
    )


def test_adversarial_edge_cases_unregistered_cell_null_thresholds_and_paired_dates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    # 1. Unregistered cell_id returns FAIL even when joint_spa is None.
    unreg = _valid_long_manifest()
    unreg["registered_cell_ids"] = ["ignition_long_1m"]
    unreg["joint_spa"] = None
    v_unreg = _verify(unreg)
    assert (
        v_unreg["cells"][1]["gates"]["hansen_spa_and_newey_west_hac"]["status"]
        == GateStatus.FAIL.value
    )

    # 2. joint_spa spa_n_models != len(cell_ids) returns FAIL.
    bad_cnt = _valid_long_manifest()
    bad_cnt["joint_spa"]["2x"]["spa_n_models"] = 5
    assert (
        _verify(bad_cnt)["cells"][0]["gates"]["hansen_spa_and_newey_west_hac"]["status"]
        == GateStatus.FAIL.value
    )

    # 3. thresholds=None: passing metrics -> DISCARD, measured breach -> FAIL.
    null_t = _valid_long_manifest()
    null_t["thresholds"] = None
    v_nt = _verify(null_t)
    assert v_nt["overall_admitted"] is False
    assert (
        v_nt["cells"][0]["gates"]["dsr_pbo_mintrl_true_trial_n"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )
    null_t["cells"][0]["2x"]["dsr"] = 0.50
    assert (
        _verify(null_t)["cells"][0]["gates"]["dsr_pbo_mintrl_true_trial_n"]["status"]
        == GateStatus.FAIL.value
    )

    # 4. stop_distance inconsistent with entry_price * stop_frac -> FAIL.
    bad_imp = _valid_long_manifest()
    bad_imp["cells"][0]["2x"]["entry_price"] = 100.0
    bad_imp["cells"][0]["2x"]["stop_distance"] = "5.00"
    bad_imp["cells"][0]["2x"]["stop_frac"] = 0.02
    assert (
        _verify(bad_imp)["cells"][0]["gates"]["decimal_rule612_and_drawdown_invariants"]["status"]
        == GateStatus.FAIL.value
    )

    # 5. JSON config attempting to relax immutable 2% stop cap refused (exit 2).
    bad_cfg = tmp_path / "relax_cfg.json"
    bad_cfg.write_text(json.dumps({"rule612_stop_frac_max": 0.05}), encoding="utf-8")
    with pytest.raises(ManifestRejectionError, match="Consumer config"):
        load_verifier_config(bad_cfg)

    # 6. COMPUTED stress with one failing and one missing regime -> FAIL precedes DISCARD.
    fail_sr = _valid_long_manifest()
    fail_sr["cells"][0]["stress_regimes"] = {
        "status": "COMPUTED",
        "vixcls_ge_30_mean_bps_2x": -3.5,
        "bamlh0a0hym2_ge_6_mean_bps_2x": None,
    }
    assert _verify(fail_sr)["cells"][0]["stress_regimes"]["status"] == GateStatus.FAIL.value

    # 7. Paired FIT + HOLDOUT with overlapping dates -> export_eligible=False.
    fit_p = _valid_long_manifest(include_holdout=False)
    fit_raw, fit_sha = _serialize_and_hash(fit_p)
    ov_h = _valid_holdout_manifest(fit_sha)
    ov_h["cells"][0]["source_start_date"] = "2026-10-01"
    ov_raw, ov_sha = _serialize_and_hash(ov_h)
    v_ov = verify_paired_manifest_bytes(
        fit_raw, fit_sha256=fit_sha, holdout_bytes=ov_raw, holdout_sha256=ov_sha
    )
    assert v_ov["paired_holdout_verified"] is False
    assert v_ov["export_eligible"] is False


def test_r2_spa_dates_bound_implied_stop_cap_and_missing_spa_cell_in_manifest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    # 1. spa_n_dates=690 on Oct 2-15 HOLDOUT (14-day span) MUST FAIL.
    bad_dates = _valid_holdout_manifest("9" * 64)
    bad_dates["joint_spa"]["2x"]["spa_n_dates"] = 690
    v_dates = _verify(bad_dates)
    assert (
        v_dates["cells"][0]["gates"]["hansen_spa_and_newey_west_hac"]["status"]
        == GateStatus.FAIL.value
    )
    assert v_dates["overall_admitted"] is False

    # 2. $2.10 stop on $100 entry declared as stop_frac=0.02 MUST FAIL hard 2% cap.
    bad_stop = _valid_long_manifest()
    bad_stop["cells"][0]["2x"]["entry_price"] = 100.0
    bad_stop["cells"][0]["2x"]["stop_distance"] = "2.10"
    bad_stop["cells"][0]["2x"]["stop_frac"] = 0.02
    v_stop = _verify(bad_stop)
    assert (
        v_stop["cells"][0]["gates"]["decimal_rule612_and_drawdown_invariants"]["status"]
        == GateStatus.FAIL.value
    )

    # 3. joint_spa.cell_ids citing a cell absent from manifest.cells MUST stay fail-closed.
    omitted = _valid_long_manifest()
    omitted["cells"] = [omitted["cells"][0]]
    v_om = _verify(omitted)
    assert v_om["overall_admitted"] is False
    assert (
        v_om["cells"][0]["gates"]["hansen_spa_and_newey_west_hac"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )


def test_r2_cross_manifest_lineage_parity_prereg_holdout_and_cross_kind_disjointness(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    fit_p = _valid_long_manifest(include_holdout=False)
    fit_raw, fit_sha = _serialize_and_hash(fit_p)

    # 1. Mismatched cost_table_sha256, truth_definition_sha256, bar_source, delay_bars -> rejected
    #    for each exact lineage reason (with valid trial reconciliation config, not masked).
    mutations = (
        (
            lambda h: h.__setitem__("cost_table_sha256", "1" * 64),
            "export_block_reasons",
            "holdout_cost_table_sha256_mismatch",
        ),
        (
            lambda h: h["cells"][0].__setitem__("truth_definition_sha256", "2" * 64),
            "pair_errors",
            "holdout_cell_identity_mismatch",
        ),
        (
            lambda h: h["cells"][0].__setitem__("bar_source", "other-bars-1m"),
            "pair_errors",
            "holdout_cell_identity_mismatch",
        ),
        (
            lambda h: h["cells"][0]["early_entry_control"].__setitem__("delay_bars", 10),
            "pair_errors",
            "holdout_cell_delay_mismatch",
        ),
    )
    for mutate, bucket, expected_err in mutations:
        hm = _valid_holdout_manifest(fit_sha)
        mutate(hm)
        h_raw, h_sha = _serialize_and_hash(hm)
        vp = verify_paired_manifest_bytes(
            fit_raw,
            fit_sha256=fit_sha,
            holdout_bytes=h_raw,
            holdout_sha256=h_sha,
            config=_valid_config(),
        )
        assert vp["fit_overall_admitted"] is True
        assert vp["holdout_overall_admitted"] is True
        assert vp["paired_admission_passed"] is False
        assert vp["export_eligible"] is False
        if bucket == "export_block_reasons":
            assert expected_err in vp["export_block_reasons"]
        else:
            assert expected_err in vp["cells"][0]["holdout"]["pair_errors"]

    # 2. Neither FIT nor consumer registered holdout interval -> HOLDOUT cannot pick its own.
    unreg_fit = _valid_long_manifest(include_holdout=False)
    unreg_fit["split_config"]["holdout_start_ns"] = None
    unreg_fit["split_config"]["holdout_end_ns"] = None
    uf_raw, uf_sha = _serialize_and_hash(unreg_fit)
    uh = _valid_holdout_manifest(uf_sha)
    uh_raw, uh_sha = _serialize_and_hash(uh)
    v_unreg = verify_paired_manifest_bytes(
        uf_raw,
        fit_sha256=uf_sha,
        holdout_bytes=uh_raw,
        holdout_sha256=uh_sha,
        config=_valid_config(),
    )
    assert v_unreg["paired_admission_passed"] is False
    assert "holdout_interval_not_preregistered_in_fit" in v_unreg["export_block_reasons"]
    assert v_unreg["cells"][0]["holdout"]["disjoint_prewall"] is False

    # 3. Cross-kind date overlap: FIT label_end_date (Oct 3) > HOLDOUT source_start_date (Oct 2).
    ov_fit = _valid_long_manifest(include_holdout=False)
    ov_fit["split_config"]["fit_end_ns"] = HOLDOUT_START_NS - 1
    ov_fit["cells"][0]["source_end_date"] = "2026-09-30"
    ov_fit["cells"][0]["label_end_date"] = "2026-10-03"
    of_raw, of_sha = _serialize_and_hash(ov_fit)
    oh = _valid_holdout_manifest(of_sha)
    oh["split_config"]["fit_end_ns"] = HOLDOUT_START_NS - 1
    oh["cells"][0]["source_start_date"] = "2026-10-02"
    oh["cells"][0]["label_start_date"] = "2026-10-04"
    oh_raw, oh_sha = _serialize_and_hash(oh)
    v_cross = verify_paired_manifest_bytes(
        of_raw,
        fit_sha256=of_sha,
        holdout_bytes=oh_raw,
        holdout_sha256=oh_sha,
        config=_valid_config(),
    )
    assert v_cross["paired_admission_passed"] is False
    assert "holdout_cell_dates_not_disjoint" in v_cross["cells"][0]["holdout"]["pair_errors"]
    assert v_cross["cells"][0]["holdout"]["disjoint_prewall"] is False


def test_r2_effective_wall_split_membership_positive_oos_and_exact_reconciliation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    assert "allow_null_catalog_snapshot" not in ConsumerConfig.model_fields

    # 1. Earlier configured wall min(configured_wall, 2026-10-15) catches date > effective wall.
    m_wall = _valid_long_manifest()
    m_wall["split_config"]["wall_ns"] = FIT_END_NS
    m_wall["split_config"]["holdout_start_ns"] = None
    m_wall["split_config"]["holdout_end_ns"] = None
    m_wall["cells"][0]["source_end_date"] = "2026-10-05"
    v_w = _verify(m_wall, config=_valid_config(expected_wall_ns=FIT_END_NS))
    assert v_w["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value

    # 2. Cell source_start_date before active FIT split window MUST FAIL.
    m_oob = _valid_long_manifest()
    m_oob["cells"][0]["source_start_date"] = "2023-12-31"
    assert (
        _verify(m_oob)["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"]
        == GateStatus.FAIL.value
    )

    # 3. Negative matched OOS expectancy (-2.0 beating -10.0 control) MUST FAIL.
    m_neg = _valid_long_manifest()
    m_neg["cells"][0]["early_entry_control"]["early_oos_mean_bps_2x"] = -2.0
    m_neg["cells"][0]["early_entry_control"]["control_mean_bps_2x"] = -10.0
    assert _verify(m_neg)["cells"][0]["early_entry"]["status"] == GateStatus.FAIL.value

    # 4. require_early_entry=False with DISCARD early_entry admits cell (all 7 gates PASS)
    #    yet MUST still emit ratchet_scores=None (unmasked with valid trial reconciliation).
    m_disc_ee = _valid_long_manifest()
    m_disc_ee["cells"][0]["early_entry_control"]["delay_bars"] = None
    v_dee = _verify(m_disc_ee, config=_valid_config(require_early_entry=False))
    assert v_dee["overall_admitted"] is True
    assert v_dee["cells"][0]["cell_admitted"] is True
    assert (
        v_dee["cells"][0]["early_entry"]["status"] == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )
    assert v_dee["cells"][0]["early_entry"]["notes"] == "Missing matched OOS early-entry comparator"
    assert v_dee["cells"][0]["ratchet_scores"] is None

    # 5. Null catalog_snapshot_sha256 -> pit gate DISCARD_INSUFFICIENT_EVIDENCE & not admitted.
    m_nc = _valid_long_manifest()
    m_nc["catalog_snapshot_sha256"] = None
    v_nc = _verify(m_nc)
    assert v_nc["overall_admitted"] is False
    assert (
        v_nc["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )

    # 6. Over-reported n_trials_cumulative (177 vs reconciled 176) MUST NOT be admitted.
    m_over = _valid_long_manifest()
    m_over["n_trials_cumulative"] = 177
    m_over["mlflow_reconciled_trials"] = 176
    v_over = _verify(m_over)
    assert v_over["overall_admitted"] is False
    assert (
        v_over["cells"][0]["gates"]["dsr_pbo_mintrl_true_trial_n"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )


def test_r2_no_masking_bytes_subclass_private_pair_and_dir_fd_unlink(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import scripts.backtest_manifest_io as iom
    import scripts.backtest_manifest_pair as pm

    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    assert not hasattr(pm, "evaluate_paired_verdict")

    # 1. Supplied values under UNAVAILABLE_NO_FIT_VINTAGE / NOT_COMPUTED cannot mask failures.
    m_sr = _valid_long_manifest()
    m_sr["cells"][0]["stress_regimes"] = {
        "status": "UNAVAILABLE_NO_FIT_VINTAGE",
        "vixcls_ge_30_mean_bps_2x": -12.0,
        "bamlh0a0hym2_ge_6_mean_bps_2x": None,
    }
    assert _verify(m_sr)["cells"][0]["stress_regimes"]["status"] == GateStatus.FAIL.value

    m_vg = _valid_long_manifest()
    m_vg["cells"][0]["vol_gating_ablation"] = {
        "status": "NOT_COMPUTED",
        "gated_brier": -0.05,
    }
    v_vg = _verify(m_vg, config=_valid_config(require_vol_gating_ablation=False))
    assert v_vg["cells"][0]["vol_gating_ablation"]["status"] == GateStatus.FAIL.value
    assert v_vg["overall_admitted"] is False

    m_ee = _valid_long_manifest()
    m_ee["cells"][0]["early_entry_control"] = {
        "status": "NOT_COMPUTED",
        "early_oos_mean_bps_2x": -1.0,
        "control_mean_bps_2x": 4.0,
    }
    v_ee = _verify(m_ee, config=_valid_config(require_early_entry=False))
    assert v_ee["cells"][0]["early_entry"]["status"] == GateStatus.FAIL.value
    assert v_ee["overall_admitted"] is False

    # 2. bytes subclass whose .decode() diverges from raw buffer MUST be refused.
    class _EvilBytes(bytes):
        def decode(self, encoding: str = "utf-8", errors: str = "strict") -> str:
            return "{}"

    raw, sha = _serialize_and_hash(_valid_long_manifest())
    with pytest.raises(ManifestRejectionError, match="exact bytes"):
        verify_manifest_bytes(_EvilBytes(raw), expected_sha256=sha)
    h_raw, h_sha = _serialize_and_hash(_valid_holdout_manifest(sha))
    with pytest.raises(ManifestRejectionError, match="exact bytes"):
        verify_paired_manifest_bytes(
            raw, fit_sha256=sha, holdout_bytes=_EvilBytes(h_raw), holdout_sha256=h_sha
        )

    # 3. Protected templates/ and docker/ repo paths refused, and mid-write OSError unlinks leaf.
    mpath, msha = _write_manifest(tmp_path, _valid_long_manifest())
    for prot in (REPO_ROOT / "templates" / "v.json", REPO_ROOT / "docker" / "v.json"):
        assert (
            verifier_main(
                ["--manifest", str(mpath), "--expected-sha256", msha, "--output", str(prot)]
            )
            == 2
        )

    class _FailingWriter:
        def __init__(self, fd: int) -> None:
            self._fd = fd

        def __enter__(self) -> _FailingWriter:
            return self

        def write(self, _text: str) -> int:
            raise OSError("simulated disk full")

        def flush(self) -> None:
            return None

        def __exit__(self, *_args: object) -> None:
            os.close(self._fd)

    out_fail = tmp_path / "partial_dir" / "verdict.json"
    monkeypatch.setattr(iom.os, "fdopen", lambda fd, *_a, **_k: _FailingWriter(fd))
    with pytest.raises(ManifestRejectionError, match="writing output"):
        iom.write_output_atomic(out_fail, "{}\n")
    assert not out_fail.exists()


def test_r3_all_seven_micro_fixes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    fit_p = _valid_long_manifest(include_holdout=False)
    fit_raw, fit_sha = _serialize_and_hash(fit_p)

    # 1a. Missing explicit min_label_start_ns on HOLDOUT -> DISCARD (never substituted).
    no_ls = _valid_holdout_manifest(fit_sha)
    no_ls["cells"][0]["min_label_start_ns"] = None
    v_nls = _verify(no_ls)
    assert (
        v_nls["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )
    nls_raw, nls_sha = _serialize_and_hash(no_ls)
    vp_nls = verify_paired_manifest_bytes(
        fit_raw,
        fit_sha256=fit_sha,
        holdout_bytes=nls_raw,
        holdout_sha256=nls_sha,
        config=_valid_config(),
    )
    assert vp_nls["paired_admission_passed"] is False

    # 1b. Post-wall label_start_ns cannot hide behind a smaller in-window min_input_ts_ns -> FAIL.
    pw_ls = _valid_holdout_manifest(fit_sha)
    pw_ls["cells"][0]["min_label_start_ns"] = PREWALL_WALL_NS + 1
    assert (
        _verify(pw_ls)["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"]
        == GateStatus.FAIL.value
    )

    # 2. Missing entry_price -> DISCARD_INSUFFICIENT_EVIDENCE (cannot skip stop-distance cap).
    no_ep = _valid_long_manifest()
    no_ep["cells"][0]["2x"]["entry_price"] = None
    v_nep = _verify(no_ep)
    assert (
        v_nep["cells"][0]["gates"]["decimal_rule612_and_drawdown_invariants"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )
    assert v_nep["overall_admitted"] is False

    # 3. Omitted truth_definition_sha256 on BOTH FIT and HOLDOUT must NOT compare equal!
    nt_fit = _valid_long_manifest(include_holdout=False)
    nt_fit["cells"][0]["truth_definition_sha256"] = None
    ntf_raw, ntf_sha = _serialize_and_hash(nt_fit)
    nt_hold = _valid_holdout_manifest(ntf_sha)
    nt_hold["cells"][0]["truth_definition_sha256"] = None
    nth_raw, nth_sha = _serialize_and_hash(nt_hold)
    vp_nt = verify_paired_manifest_bytes(
        ntf_raw,
        fit_sha256=ntf_sha,
        holdout_bytes=nth_raw,
        holdout_sha256=nth_sha,
        config=_valid_config(),
    )
    assert vp_nt["paired_admission_passed"] is False
    assert "missing_truth_definition_sha256" in vp_nt["cells"][0]["holdout"]["pair_errors"]

    # 4. Missing third trial count (expected_reconciled_trials=None) -> DISCARD (not admitted).
    v_no_exp = verify_manifest_bytes(fit_raw, expected_sha256=fit_sha, config=ConsumerConfig())
    assert v_no_exp["overall_admitted"] is False
    assert (
        v_no_exp["cells"][0]["gates"]["dsr_pbo_mintrl_true_trial_n"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )

    # 5. NOT_COMPUTED early-entry FAILS on mismatched delay or all_triggers_scored=False
    #    even when require_early_entry=False!
    nc_delay = _valid_long_manifest()
    nc_delay["cells"][0]["early_entry_control"] = {"status": "NOT_COMPUTED", "delay_bars": 9}
    v_ncd = _verify(
        nc_delay, config=_valid_config(require_early_entry=False, control_entry_delay_bars=5)
    )
    assert v_ncd["cells"][0]["early_entry"]["status"] == GateStatus.FAIL.value
    assert v_ncd["overall_admitted"] is False

    nc_unscored = _valid_long_manifest()
    nc_unscored["cells"][0]["all_triggers_scored"] = False
    nc_unscored["cells"][0]["early_entry_control"] = {"status": "NOT_COMPUTED"}
    v_ncu = _verify(nc_unscored, config=_valid_config(require_early_entry=False))
    assert v_ncu["cells"][0]["early_entry"]["status"] == GateStatus.FAIL.value
    assert v_ncu["overall_admitted"] is False

    # 6. Consumer-only holdout interval rejected when FIT omitted registered holdout split.
    no_fh = _valid_long_manifest(include_holdout=False)
    no_fh["split_config"]["holdout_start_ns"] = None
    no_fh["split_config"]["holdout_end_ns"] = None
    nfh_raw, nfh_sha = _serialize_and_hash(no_fh)
    ch = _valid_holdout_manifest(nfh_sha)
    ch_raw, ch_sha = _serialize_and_hash(ch)
    cfg_only_h = _valid_config(
        expected_holdout_start_ns=HOLDOUT_START_NS, expected_holdout_end_ns=HOLDOUT_END_NS
    )
    v_coh = verify_paired_manifest_bytes(
        nfh_raw, fit_sha256=nfh_sha, holdout_bytes=ch_raw, holdout_sha256=ch_sha, config=cfg_only_h
    )
    assert v_coh["paired_admission_passed"] is False
    assert v_coh["overall_admitted"] is False
    assert "holdout_interval_not_preregistered_in_fit" in v_coh["export_block_reasons"]

    # 7. Nested protected path and case-variant protected path refused without creating dirs.
    mpath, msha = _write_manifest(tmp_path, fit_p, name="r3_m.json")
    nested_prot = tmp_path / "artifacts" / "memory" / "nested" / "verdict.json"
    case_prot = tmp_path / "ARTIFACTS" / "MEMORY" / "verdict.json"
    repo_case_prot = REPO_ROOT / "TEMPLATES" / "nested" / "verdict.json"
    for prot in (nested_prot, case_prot, repo_case_prot):
        assert (
            verifier_main(
                ["--manifest", str(mpath), "--expected-sha256", msha, "--output", str(prot)]
            )
            == 2
        ), prot
    assert not (tmp_path / "artifacts" / "memory" / "nested").exists()
    assert not (tmp_path / "ARTIFACTS").exists()


def test_r4_subdollar_missing_price_stat_error_and_disjoint_prewall_alignment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import scripts.backtest_manifest_io as iom

    monkeypatch.setenv("MAC_BROKER_PORTS", "0")

    # 1a. Removing ONLY 2x entry_price from valid 0.0160 sub-dollar stop -> DISCARD (not FAIL!).
    sub1 = _valid_long_manifest()
    for t in ("1x", "2x"):
        sub1["cells"][0][t]["entry_price"] = 0.80
        sub1["cells"][0][t]["stop_distance"] = "0.0160"
    sub1["cells"][0]["2x"]["entry_price"] = None
    v_sub1 = _verify(sub1)
    assert (
        v_sub1["cells"][0]["gates"]["decimal_rule612_and_drawdown_invariants"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )
    assert v_sub1["overall_admitted"] is False

    # 1b. Independent measured failure alongside missing entry_price MUST still FAIL.
    sub1_bad_tick = copy.deepcopy(sub1)
    sub1_bad_tick["cells"][0]["2x"]["stop_distance"] = "0.01605"
    assert (
        _verify(sub1_bad_tick)["cells"][0]["gates"]["decimal_rule612_and_drawdown_invariants"][
            "status"
        ]
        == GateStatus.FAIL.value
    )

    sub1_bad_1x = copy.deepcopy(sub1)
    sub1_bad_1x["cells"][0]["1x"]["stop_distance"] = "0.0200"  # 0.02 / 0.80 = 2.5% > 2% cap
    assert (
        _verify(sub1_bad_1x)["cells"][0]["gates"]["decimal_rule612_and_drawdown_invariants"][
            "status"
        ]
        == GateStatus.FAIL.value
    )

    # 2. Protected-directory stat PermissionError fails closed (ValueError / ManifestRejectionError)
    #    while absent FileNotFoundError directories are ignored.
    real_stat = os.stat

    def _deny_templates(
        path: Any, *, dir_fd: int | None = None, follow_symlinks: bool = True
    ) -> os.stat_result:
        if Path(str(path)).name == "templates":
            raise PermissionError("EACCES simulated")
        return real_stat(path, dir_fd=dir_fd, follow_symlinks=follow_symlinks)

    monkeypatch.setattr(iom.os, "stat", _deny_templates)
    with pytest.raises(ManifestRejectionError, match="Cannot stat protected directory"):
        iom.write_output_atomic(tmp_path / "blocked.json", "{}\n")
    monkeypatch.setattr(iom.os, "stat", real_stat)

    # 3. disjoint_prewall aligns with PIT/holdout gate (never True on missing label_start_ns).
    fit_p = _valid_long_manifest(include_holdout=False)
    fit_raw, fit_sha = _serialize_and_hash(fit_p)
    no_ls = _valid_holdout_manifest(fit_sha)
    no_ls["cells"][0]["min_label_start_ns"] = None
    v_single = _verify(no_ls)
    assert v_single["cells"][0]["holdout"]["disjoint_prewall"] is False
    nls_raw, nls_sha = _serialize_and_hash(no_ls)
    v_paired = verify_paired_manifest_bytes(
        fit_raw,
        fit_sha256=fit_sha,
        holdout_bytes=nls_raw,
        holdout_sha256=nls_sha,
        config=_valid_config(),
    )
    assert v_paired["cells"][0]["holdout"]["disjoint_prewall"] is False


def test_r5_contaminated_fit_holdout_precedence_and_subdollar_missing_price_bounds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")

    # 1a. Contaminated FIT (holdout_rows_accessed=1) MUST fail paired holdout status/verification.
    fit_leak = _valid_long_manifest(include_holdout=False)
    fit_leak["holdout_rows_accessed"] = 1
    fl_raw, fl_sha = _serialize_and_hash(fit_leak)
    h1_raw, h1_sha = _serialize_and_hash(_valid_holdout_manifest(fl_sha))
    vp_leak = verify_paired_manifest_bytes(
        fl_raw,
        fit_sha256=fl_sha,
        holdout_bytes=h1_raw,
        holdout_sha256=h1_sha,
        config=_valid_config(),
    )
    assert vp_leak["paired_holdout_verified"] is False
    assert vp_leak["paired_admission_passed"] is False
    assert vp_leak["export_eligible"] is False
    assert vp_leak["cells"][0]["holdout"]["disjoint_prewall"] is False
    assert vp_leak["cells"][0]["holdout"]["status"] == GateStatus.FAIL.value
    assert vp_leak["cells"][0]["holdout"]["paired_verified"] is False

    # 1b. Contaminated FIT (source_start_date before registered FIT interval) MUST fail pairing.
    fit_oob = _valid_long_manifest(include_holdout=False)
    fit_oob["cells"][0]["source_start_date"] = "2023-12-31"
    fo_raw, fo_sha = _serialize_and_hash(fit_oob)
    h2_raw, h2_sha = _serialize_and_hash(_valid_holdout_manifest(fo_sha))
    vp_oob = verify_paired_manifest_bytes(
        fo_raw,
        fit_sha256=fo_sha,
        holdout_bytes=h2_raw,
        holdout_sha256=h2_sha,
        config=_valid_config(),
    )
    assert vp_oob["paired_holdout_verified"] is False
    assert vp_oob["paired_admission_passed"] is False
    assert vp_oob["export_eligible"] is False
    assert vp_oob["cells"][0]["holdout"]["disjoint_prewall"] is False
    assert vp_oob["cells"][0]["holdout"]["status"] == GateStatus.FAIL.value
    assert vp_oob["cells"][0]["holdout"]["paired_verified"] is False

    # 2a. Standalone HOLDOUT: missing min_label_start_ns + measured 2x mean <= hurdle -> FAIL.
    h_bad_mean = _valid_holdout_manifest("9" * 64)
    h_bad_mean["cells"][0]["min_label_start_ns"] = None
    h_bad_mean["cells"][0]["2x"]["mean_bps"] = -1.5
    v_bm = _verify(h_bad_mean)
    assert v_bm["cells"][0]["holdout"]["status"] == GateStatus.FAIL.value
    assert v_bm["cells"][0]["holdout"]["disjoint_prewall"] is False

    # 2b. Standalone HOLDOUT: missing min_label_start_ns + post-wall end -> FAIL (not masked).
    h_post_wall = _valid_holdout_manifest("9" * 64)
    h_post_wall["cells"][0]["min_label_start_ns"] = None
    h_post_wall["cells"][0]["max_label_end_ns"] = PREWALL_WALL_NS + 1
    v_pw = _verify(h_post_wall)
    assert v_pw["cells"][0]["holdout"]["status"] == GateStatus.FAIL.value
    assert v_pw["cells"][0]["holdout"]["disjoint_prewall"] is False

    # 2c. Standalone HOLDOUT: missing ONLY source_start_date + passing metrics -> DISCARD.
    h_no_sdate = _valid_holdout_manifest("9" * 64)
    h_no_sdate["cells"][0]["source_start_date"] = None
    v_nsd = _verify(h_no_sdate)
    assert v_nsd["cells"][0]["holdout"]["status"] == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    assert v_nsd["cells"][0]["holdout"]["disjoint_prewall"] is False

    # 3a. Impossible sub-dollar missing entry_price: $0.0160 with 1% stop (0.016 > 0.012) -> FAIL.
    imp_sub = _valid_long_manifest()
    imp_sub["cells"][0]["1x"]["entry_price"] = 0.80
    imp_sub["cells"][0]["1x"]["stop_distance"] = "0.0080"
    imp_sub["cells"][0]["1x"]["stop_frac"] = 0.01
    imp_sub["cells"][0]["2x"]["entry_price"] = None
    imp_sub["cells"][0]["2x"]["stop_distance"] = "0.0160"
    imp_sub["cells"][0]["2x"]["stop_frac"] = 0.01
    assert (
        _verify(imp_sub)["cells"][0]["gates"]["decimal_rule612_and_drawdown_invariants"]["status"]
        == GateStatus.FAIL.value
    )

    # 3b. Satisfiable sub-dollar missing entry_price: $0.0080 with 1% stop -> DISCARD.
    sat_sub = copy.deepcopy(imp_sub)
    sat_sub["cells"][0]["2x"]["stop_distance"] = "0.0080"
    assert (
        _verify(sat_sub)["cells"][0]["gates"]["decimal_rule612_and_drawdown_invariants"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )


def test_r6_full_pit_binding_present_end_breaches_and_holdout_embedded_block(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")

    # 1. FIT SEC-acceptance violation MUST fail paired holdout status and paired flags.
    fit_sec = _valid_long_manifest(include_holdout=False)
    fit_sec["cells"][0]["causality"]["sec_acceptance"]["violations"] = 1
    fs_raw, fs_sha = _serialize_and_hash(fit_sec)
    h_raw, h_sha = _serialize_and_hash(_valid_holdout_manifest(fs_sha))
    vp_sec = verify_paired_manifest_bytes(
        fs_raw,
        fit_sha256=fs_sha,
        holdout_bytes=h_raw,
        holdout_sha256=h_sha,
        config=_valid_config(),
    )
    assert (
        vp_sec["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value
    )
    assert vp_sec["cells"][0]["holdout"]["status"] == GateStatus.FAIL.value
    assert vp_sec["cells"][0]["holdout"]["disjoint_prewall"] is False
    assert vp_sec["cells"][0]["holdout"]["paired_verified"] is False
    assert vp_sec["paired_holdout_verified"] is False
    assert vp_sec["paired_admission_passed"] is False
    assert vp_sec["export_eligible"] is False

    # 1b. Standalone HOLDOUT SEC-acceptance violation MUST also FAIL holdout status.
    h_sec = _valid_holdout_manifest("9" * 64)
    h_sec["cells"][0]["causality"]["sec_acceptance"]["violations"] = 1
    v_hsec = _verify(h_sec)
    assert (
        v_hsec["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value
    )
    assert v_hsec["cells"][0]["holdout"]["status"] == GateStatus.FAIL.value
    assert v_hsec["cells"][0]["holdout"]["disjoint_prewall"] is False

    # 2a. Standalone HOLDOUT: min_input_ts_ns=None and max_input_ts_ns < holdout_start_ns -> FAIL.
    h_early_src = _valid_holdout_manifest("9" * 64)
    h_early_src["cells"][0]["min_input_ts_ns"] = None
    h_early_src["cells"][0]["max_input_ts_ns"] = HOLDOUT_START_NS - 1
    v_es = _verify(h_early_src)
    assert (
        v_es["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value
    )
    assert v_es["cells"][0]["holdout"]["status"] == GateStatus.FAIL.value
    assert v_es["cells"][0]["holdout"]["disjoint_prewall"] is False

    # 2b. Standalone HOLDOUT: min_label_start_ns=None & max_label_end_ns < holdout_start -> FAIL.
    h_early_lbl = _valid_holdout_manifest("9" * 64)
    h_early_lbl["cells"][0]["min_label_start_ns"] = None
    h_early_lbl["cells"][0]["max_label_end_ns"] = HOLDOUT_START_NS - 1
    v_el = _verify(h_early_lbl)
    assert (
        v_el["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value
    )
    assert v_el["cells"][0]["holdout"]["status"] == GateStatus.FAIL.value
    assert v_el["cells"][0]["holdout"]["disjoint_prewall"] is False

    # 3. Standalone HOLDOUT with embedded c.holdout MUST NOT divert to the FIT advisory branch.
    embedded_ok = {
        "prereg_sha256": PREREG_SHA,
        "start_ns": HOLDOUT_START_NS,
        "end_ns": HOLDOUT_END_NS,
        "n_trades": 24,
        "mean_bps_2x": 11.4,
        "holdout_manifest_sha256": "f" * 64,
    }
    # 3a. Failing cell 2x mean + passing embedded summary -> FAIL (NOT masked as DISCARD).
    h_emb_fail = _valid_holdout_manifest("9" * 64)
    h_emb_fail["cells"][0]["holdout"] = copy.deepcopy(embedded_ok)
    h_emb_fail["cells"][0]["2x"]["mean_bps"] = -1.5
    v_ef = _verify(h_emb_fail)
    assert v_ef["cells"][0]["holdout"]["status"] == GateStatus.FAIL.value
    assert v_ef["cells"][0]["holdout"]["observed"] == -1.5
    assert v_ef["cells"][0]["holdout"]["disjoint_prewall"] is True

    # 3b. Missing only source_start_date + passing metrics + embedded summary -> DISCARD.
    h_emb_disc = _valid_holdout_manifest("9" * 64)
    h_emb_disc["cells"][0]["holdout"] = copy.deepcopy(embedded_ok)
    h_emb_disc["cells"][0]["source_start_date"] = None
    v_ed = _verify(h_emb_disc)
    assert v_ed["cells"][0]["holdout"]["status"] == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    assert v_ed["cells"][0]["holdout"]["observed"] == h_emb_disc["cells"][0]["2x"]["mean_bps"]
    assert v_ed["cells"][0]["holdout"]["disjoint_prewall"] is False


def test_r7_intersected_date_ns_bounds_and_absent_standalone_split(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")

    # 1a. Narrower holdout_end_date="2026-10-12" + Oct 15 holdout_end_ns and measured ends,
    #     cell reports Oct 12 end dates -> PIT FAIL AND holdout FAIL.
    h_narrow = _valid_holdout_manifest("9" * 64)
    h_narrow["split_config"]["holdout_end_date"] = "2026-10-12"
    for cell in h_narrow["cells"]:
        cell["source_end_date"] = "2026-10-12"
        cell["label_end_date"] = "2026-10-12"
    v_n = _verify(h_narrow)
    assert v_n["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value
    assert v_n["cells"][0]["holdout"]["status"] == GateStatus.FAIL.value
    assert v_n["cells"][0]["holdout"]["disjoint_prewall"] is False

    # 1b. Same narrower holdout_end_date="2026-10-12" + Oct 15 measured timestamps with
    #     missing cell end dates -> STILL PIT FAIL AND holdout FAIL (NOT DISCARD).
    h_narrow_miss = copy.deepcopy(h_narrow)
    h_narrow_miss["cells"][0]["source_end_date"] = None
    h_narrow_miss["cells"][0]["label_end_date"] = None
    v_nm = _verify(h_narrow_miss)
    assert (
        v_nm["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value
    )
    assert v_nm["cells"][0]["holdout"]["status"] == GateStatus.FAIL.value
    assert v_nm["cells"][0]["holdout"]["disjoint_prewall"] is False

    # 1c. Symmetric narrower FIT fit_end_date="2026-09-25" catches Oct 1 measured timestamps.
    f_narrow = _valid_long_manifest(include_holdout=False)
    f_narrow["split_config"]["fit_end_date"] = "2026-09-25"
    f_narrow["cells"][0]["source_end_date"] = "2026-09-25"
    f_narrow["cells"][0]["label_end_date"] = "2026-09-25"
    assert (
        _verify(f_narrow)["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"]
        == GateStatus.FAIL.value
    )

    # 2a. Standalone HOLDOUT with absent split endpoints (no consumer pin) + clean pre-wall
    #     metrics -> DISCARD_INSUFFICIENT_EVIDENCE (not FAIL), disjoint_prewall=False, not admitted.
    h_nosplit = _valid_holdout_manifest("9" * 64)
    h_nosplit["split_config"]["holdout_start_ns"] = None
    h_nosplit["split_config"]["holdout_end_ns"] = None
    v_ns = _verify(h_nosplit)
    assert (
        v_ns["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )
    assert v_ns["cells"][0]["holdout"]["status"] == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    assert v_ns["cells"][0]["holdout"]["disjoint_prewall"] is False
    assert v_ns["cells"][0]["cell_admitted"] is False
    assert v_ns["export_eligible"] is False

    # 2b. Same absent-split standalone HOLDOUT with post-wall timestamp breach -> STILL FAIL.
    h_nosplit_pw = copy.deepcopy(h_nosplit)
    h_nosplit_pw["cells"][0]["max_label_end_ns"] = PREWALL_WALL_NS + 1
    v_nspw = _verify(h_nosplit_pw)
    assert (
        v_nspw["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value
    )
    assert v_nspw["cells"][0]["holdout"]["status"] == GateStatus.FAIL.value
    assert v_nspw["cells"][0]["holdout"]["disjoint_prewall"] is False
    assert v_nspw["cells"][0]["cell_admitted"] is False


def test_r8_canonical_effective_bounds_and_embedded_fit_advisory_holdout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")

    # 4a. Null HOLDOUT endpoints + fit_end_date=None + fit_end_ns Oct 1 + source_start_date Sep 30
    #     -> PIT FAIL and holdout FAIL (NOT DISCARD).
    h_ov = _valid_holdout_manifest("9" * 64)
    h_ov["split_config"]["holdout_start_ns"] = None
    h_ov["split_config"]["holdout_end_ns"] = None
    h_ov["split_config"]["fit_end_date"] = None
    h_ov["cells"][0]["source_start_date"] = "2026-09-30"
    v_ov = _verify(h_ov)
    assert (
        v_ov["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value
    )
    assert v_ov["cells"][0]["holdout"]["status"] == GateStatus.FAIL.value
    assert v_ov["cells"][0]["holdout"]["disjoint_prewall"] is False

    # 4b. Looser fit_end_date="2026-10-05" + tighter fit_end_ns Oct 1 + valid Oct 2-15 HOLDOUT
    #     -> effective FIT end is Oct 1 -> PIT PASS and holdout PASS.
    h_loose_fit = _valid_holdout_manifest("9" * 64)
    h_loose_fit["split_config"]["fit_end_date"] = "2026-10-05"
    v_lf = _verify(h_loose_fit)
    assert (
        v_lf["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.PASS.value
    )
    assert v_lf["cells"][0]["holdout"]["status"] == GateStatus.PASS.value
    assert v_lf["cells"][0]["holdout"]["disjoint_prewall"] is True

    # 4c. Looser holdout_start_date="2026-09-30" + tighter holdout_start_ns Oct 2 + fit_end Oct 1
    #     -> effective HOLDOUT start is Oct 2 -> PIT PASS and holdout PASS.
    h_loose_hs = _valid_holdout_manifest("9" * 64)
    h_loose_hs["split_config"]["holdout_start_date"] = "2026-09-30"
    v_lh = _verify(h_loose_hs)
    assert (
        v_lh["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.PASS.value
    )
    assert v_lh["cells"][0]["holdout"]["status"] == GateStatus.PASS.value
    assert v_lh["cells"][0]["holdout"]["disjoint_prewall"] is True

    # 4d. Embedded FIT advisory c.holdout ending Oct 15 with registered Oct 12 holdout_end_ns
    #     -> holdout FAIL and disjoint_prewall is False.
    oct12_end_ns = HOLDOUT_END_NS - 3 * 24 * HOUR_NS
    fit_adv = _valid_long_manifest(include_holdout=True)
    fit_adv["split_config"]["holdout_end_ns"] = oct12_end_ns
    v_adv = _verify(fit_adv)
    assert v_adv["cells"][0]["holdout"]["status"] == GateStatus.FAIL.value
    assert v_adv["cells"][0]["holdout"]["disjoint_prewall"] is False


def test_r9_intraday_same_day_fit_holdout_calendar_overlap_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    oct1_12z = HOLDOUT_START_NS - 12 * HOUR_NS  # 2026-10-01T12:00:00Z
    oct1_13z = HOLDOUT_START_NS - 11 * HOUR_NS  # 2026-10-01T13:00:00Z

    # FIT ends 12:00Z Oct 1 (fit_end_date="2026-10-01"); HOLDOUT starts 13:00Z Oct 1
    # (source_start_date="2026-10-01") -> MUST FAIL PIT and holdout with disjoint_prewall=False.
    h_same = _valid_holdout_manifest("9" * 64)
    h_same["split_config"]["fit_end_ns"] = oct1_12z
    h_same["split_config"]["fit_end_date"] = "2026-10-01"
    h_same["split_config"]["holdout_start_ns"] = oct1_13z
    h_same["cells"][0]["min_input_ts_ns"] = oct1_13z
    h_same["cells"][0]["min_label_start_ns"] = oct1_13z
    h_same["cells"][0]["source_start_date"] = "2026-10-01"
    h_same["cells"][0]["label_start_date"] = "2026-10-01"
    v_same = _verify(h_same)
    assert (
        v_same["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value
    )
    assert v_same["cells"][0]["holdout"]["status"] == GateStatus.FAIL.value
    assert v_same["cells"][0]["holdout"]["disjoint_prewall"] is False

    # Same intraday overlap with null HOLDOUT split endpoints also FAILS (never DISCARD).
    h_same_null = copy.deepcopy(h_same)
    h_same_null["split_config"]["holdout_start_ns"] = None
    h_same_null["split_config"]["holdout_end_ns"] = None
    v_sn = _verify(h_same_null)
    assert (
        v_sn["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value
    )
    assert v_sn["cells"][0]["holdout"]["status"] == GateStatus.FAIL.value
    assert v_sn["cells"][0]["holdout"]["disjoint_prewall"] is False
