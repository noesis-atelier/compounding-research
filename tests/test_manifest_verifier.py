"""Adversarial test suite for the offline SHA-256-pinned ADR-0011 backtest manifest verifier."""

from __future__ import annotations

import copy
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st
from scripts.verify_backtest_manifest import (
    PREWALL_WALL_NS,
    VERDICT_SCHEMA_VERSION,
    ConsumerConfig,
    ManifestRejectionError,
    verify_manifest_file,
    verify_manifest_payload,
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
        "spa_n_models": 1,
        "absent_raw_gate1": False,
        "queue_model": "RiskAdverseQueueModel",
        "l1_coverage": 0.98,
        "borrow_cost_bps": borrow_cost_bps,
        "locate_model": locate_model,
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
    cell: dict[str, Any] = {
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
        "source_end_date": "2026-10-01",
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
    return cell


def _valid_long_manifest(*, include_holdout: bool = True) -> dict[str, Any]:
    return {
        "schema_version": "tier0.unified-sota-backtest-manifest.v1",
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
        "n_trials_cumulative": 176,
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


def _write_manifest(
    tmp_path: Path, payload: object, name: str = "manifest.json"
) -> tuple[Path, str]:
    raw = json.dumps(payload, sort_keys=True).encode("utf-8")
    path = tmp_path / name
    path.write_bytes(raw)
    return path, hashlib.sha256(raw).hexdigest()


def test_valid_synthetic_admitted_long_manifest_passes_all_7_gates_deterministically(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    path, digest = _write_manifest(tmp_path, _valid_long_manifest(include_holdout=True))

    v1 = verify_manifest_file(path, expected_sha256=digest)
    v2 = verify_manifest_file(path, expected_sha256=digest)
    assert json.dumps(v1, sort_keys=True) == json.dumps(v2, sort_keys=True)
    assert v1["schema_version"] == VERDICT_SCHEMA_VERSION
    assert v1["manifest_sha256"] == digest
    assert v1["prereg_sha256"] == PREREG_SHA
    assert v1["advisory_only"] is True
    assert v1["overall_admitted"] is True
    assert v1["export_eligible"] is True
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
        assert cell["holdout"]["status"] == GateStatus.PASS.value
        assert cell["holdout"]["disjoint_prewall"] is True
        assert cell["ratchet_scores"] == {
            "baseline_score": 0.0,
            "candidate_score": 7.5,
            "metric": "tier_2x.cpcv_oos_splits_p05_bps",
            "comparator": ">",
        }
        assert cell["cell_admitted"] is True
        assert cell["export_eligible"] is True


def test_cli_outputs_deterministic_verdict_only_to_explicit_output_without_side_effects(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    path, digest = _write_manifest(tmp_path, _valid_long_manifest(include_holdout=True))
    out_file = tmp_path / "verdict.json"

    proc = subprocess.run(
        [
            sys.executable,
            str(VERIFIER_SCRIPT),
            "--manifest",
            str(path),
            "--expected-sha256",
            digest,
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
    assert data["export_eligible"] is True
    assert not (tmp_path / "artifacts").exists()

    # Symlink output path must be refused.
    real_target = tmp_path / "real_target.json"
    real_target.write_text("keep", encoding="utf-8")
    out_link = tmp_path / "verdict_link.json"
    out_link.symlink_to(real_target)
    rc = verifier_main(
        ["--manifest", str(path), "--expected-sha256", digest, "--output", str(out_link)]
    )
    assert rc == 2
    assert real_target.read_text(encoding="utf-8") == "keep"


@pytest.mark.parametrize("bad_env", [None, "", "1", "true", "0 "])
def test_mac_broker_ports_nonzero_refused_before_reading_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, bad_env: str | None
) -> None:
    if bad_env is None:
        monkeypatch.delenv("MAC_BROKER_PORTS", raising=False)
    else:
        monkeypatch.setenv("MAC_BROKER_PORTS", bad_env)
    # Nonexistent path proves refusal happens before filesystem access.
    missing = tmp_path / "never_opened.json"
    with pytest.raises(ManifestRejectionError, match="MAC_BROKER_PORTS"):
        verify_manifest_file(missing, expected_sha256="a" * 64)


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

    # Disguised OHLCV list under an arbitrary key must also be refused.
    disguised = _valid_long_manifest()
    disguised["cells"][0]["extra_series"] = [
        {"o": 100.0, "h": 102.0, "l": 99.5, "c": 101.2, "v": 10000}
    ]
    dpath, ddigest = _write_manifest(tmp_path, disguised, name=f"disguised_{raw_key}.json")
    with pytest.raises(ManifestRejectionError, match="raw market"):
        verify_manifest_file(dpath, expected_sha256=ddigest)


def test_nan_inf_and_bool_as_int_or_float_injection_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    for token in ("NaN", "Infinity", "-Infinity"):
        raw = f'{{"mean_bps": {token}}}'.encode()
        p = tmp_path / f"const_{token}.json"
        p.write_bytes(raw)
        with pytest.raises(ManifestRejectionError, match="Non-finite"):
            verify_manifest_file(p, expected_sha256=hashlib.sha256(raw).hexdigest())

    # Direct Python NaN/Inf injection refused by strict Pydantic allow_inf_nan=False.
    nan_payload = _valid_long_manifest()
    nan_payload["cells"][0]["2x"]["dsr"] = float("nan")
    with pytest.raises(ManifestRejectionError):
        verify_manifest_payload(nan_payload, manifest_sha256="a" * 64)

    # Bool as int refused.
    bool_int = _valid_long_manifest()
    bool_int["n_trials_cumulative"] = True
    path_bi, dig_bi = _write_manifest(tmp_path, bool_int, name="bool_int.json")
    with pytest.raises(ManifestRejectionError):
        verify_manifest_file(path_bi, expected_sha256=dig_bi)

    # Bool as float refused.
    bool_flt = _valid_long_manifest()
    bool_flt["cells"][0]["2x"]["dsr"] = True
    path_bf, dig_bf = _write_manifest(tmp_path, bool_flt, name="bool_flt.json")
    with pytest.raises(ManifestRejectionError):
        verify_manifest_file(path_bf, expected_sha256=dig_bf)

    # Float as int refused.
    flt_int = _valid_long_manifest()
    flt_int["cells"][0]["2x"]["n_trades"] = 120.0
    path_fi, dig_fi = _write_manifest(tmp_path, flt_int, name="flt_int.json")
    with pytest.raises(ManifestRejectionError):
        verify_manifest_file(path_fi, expected_sha256=dig_fi)


def test_post_wall_bounds_and_within_window_causality_rules(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    # 1. Post-wall timestamp (> 2026-10-15) -> FAIL
    post_ts = _valid_long_manifest()
    post_ts["cells"][0]["max_input_ts_ns"] = PREWALL_WALL_NS + 1
    v_ts = verify_manifest_payload(post_ts, manifest_sha256="a" * 64)
    assert v_ts["overall_admitted"] is False
    assert (
        v_ts["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value
    )
    assert v_ts["cells"][0]["ratchet_scores"] is None

    # 2. Post-wall canonical date (> 2026-10-15) -> FAIL
    post_dt = _valid_long_manifest()
    post_dt["cells"][0]["label_end_date"] = "2026-10-16"
    v_dt = verify_manifest_payload(post_dt, manifest_sha256="a" * 64)
    assert (
        v_dt["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value
    )

    # 3. Within-window SEC accepted_ns <= as_of_ns violation > 0 (even with <= 2026-10-15 bounds
    #    AND even alongside incomplete finra_t1_lag coverage!) -> FAIL precedes DISCARD!
    sec_viol = _valid_long_manifest()
    sec_viol["cells"][0]["causality"]["sec_acceptance"]["violations"] = 1
    sec_viol["cells"][0]["causality"]["finra_t1_lag"]["checked"] = 50
    v_sec = verify_manifest_payload(sec_viol, manifest_sha256="a" * 64)
    assert (
        v_sec["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value
    )
    assert set(v_sec["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["subchecks"].keys()) == {
        "prewall_bounds",
        "bar_close",
        "finra_t1_lag",
        "sec_acceptance",
    }

    # 4. Incomplete coverage (checked < eligible, violations == 0) -> DISCARD_INSUFFICIENT_EVIDENCE
    inc_cov = _valid_long_manifest()
    inc_cov["cells"][0]["causality"]["bar_close"]["checked"] = 119
    v_inc = verify_manifest_payload(inc_cov, manifest_sha256="a" * 64)
    assert (
        v_inc["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )

    # 5. eligible == 0 without pre-registered unused-input attestation -> DISCARD
    zero_den = _valid_long_manifest()
    zero_den["cells"][0]["causality"]["sec_acceptance"] = {
        "eligible": 0,
        "checked": 0,
        "violations": 0,
    }
    v_zero = verify_manifest_payload(zero_den, manifest_sha256="a" * 64)
    assert (
        v_zero["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )

    # 6. eligible == 0 WITH pre-registered unused-input attestation -> PASS
    cfg_unused = ConsumerConfig(prereg_unused_inputs={"ignition_long_1m": ("sec_acceptance",)})
    v_attested = verify_manifest_payload(zero_den, manifest_sha256="a" * 64, config=cfg_unused)
    assert (
        v_attested["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"]
        == GateStatus.PASS.value
    )


def test_marginal_spa_and_missing_doubleml_or_mapie_stay_undecided(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    # 1. Marginal SPA (spa_n_models == 1 when K == 2) -> DISCARD_INSUFFICIENT_EVIDENCE
    marg = _valid_long_manifest()
    marg["joint_spa"]["2x"]["spa_n_models"] = 1
    marg["joint_spa"]["2x"]["cell_ids"] = ["ignition_long_1m"]
    v_marg = verify_manifest_payload(marg, manifest_sha256="a" * 64)
    assert v_marg["overall_admitted"] is False
    assert (
        v_marg["cells"][0]["gates"]["hansen_spa_and_newey_west_hac"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )

    # 2. Missing nested DoubleML -> DISCARD_INSUFFICIENT_EVIDENCE
    no_dml = _valid_long_manifest()
    no_dml["cells"][0]["hansen_spa_and_newey_west_hac"]["doubleml"] = None
    v_dml = verify_manifest_payload(no_dml, manifest_sha256="a" * 64)
    assert (
        v_dml["cells"][0]["gates"]["hansen_spa_and_newey_west_hac"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )

    # 3. Missing nested MAPIE -> DISCARD_INSUFFICIENT_EVIDENCE
    no_mapie = _valid_long_manifest()
    no_mapie["cells"][0]["hansen_spa_and_newey_west_hac"]["mapie"] = None
    v_mapie = verify_manifest_payload(no_mapie, manifest_sha256="a" * 64)
    assert (
        v_mapie["cells"][0]["gates"]["hansen_spa_and_newey_west_hac"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )

    # 4. Measured DoubleML breach + missing MAPIE -> FAIL precedes DISCARD
    bad_dml = _valid_long_manifest()
    bad_dml["cells"][0]["hansen_spa_and_newey_west_hac"]["doubleml"]["p_value"] = 0.05
    bad_dml["cells"][0]["hansen_spa_and_newey_west_hac"]["mapie"] = None
    v_bad = verify_manifest_payload(bad_dml, manifest_sha256="a" * 64)
    assert (
        v_bad["cells"][0]["gates"]["hansen_spa_and_newey_west_hac"]["status"]
        == GateStatus.FAIL.value
    )


def test_v1_top_level_shadow_mapie_without_nested_doubleml_stays_discard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    # 1. v1-style top-level shadow MAPIE with no nested hansen_spa_and_newey_west_hac (no DoubleML)
    #    MUST remain DISCARD_INSUFFICIENT_EVIDENCE (never PASS!).
    v1_shadow = _valid_long_manifest()
    v1_shadow["shadow"] = {
        "harmful_shift_detected": False,
        "mapie": {"empirical_coverage": 0.96, "target_coverage": 0.90},
    }
    for cell in v1_shadow["cells"]:
        cell["hansen_spa_and_newey_west_hac"] = None
    verdict = verify_manifest_payload(v1_shadow, manifest_sha256="a" * 64)
    assert verdict["overall_admitted"] is False
    assert verdict["export_eligible"] is False
    for cell in verdict["cells"]:
        gate = cell["gates"]["hansen_spa_and_newey_west_hac"]
        assert gate["status"] == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
        assert (
            gate["subchecks"]["doubleml"]["status"]
            == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
        )
        assert (
            gate["subchecks"]["mapie"]["status"] == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
        )
        assert cell["ratchet_scores"] is None

    # 2. Even with nested DoubleML present, top-level shadow.mapie cannot satisfy nested MAPIE.
    partial_v1 = copy.deepcopy(v1_shadow)
    partial_v1["cells"][0]["hansen_spa_and_newey_west_hac"] = {
        "doubleml": {"ate": 0.0042, "p_value": 0.009, "ci_lower": 0.0012},
        "mapie": None,
    }
    v_partial = verify_manifest_payload(partial_v1, manifest_sha256="a" * 64)
    g0 = v_partial["cells"][0]["gates"]["hansen_spa_and_newey_west_hac"]
    assert g0["status"] == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    assert g0["subchecks"]["doubleml"]["status"] == GateStatus.PASS.value
    assert g0["subchecks"]["mapie"]["status"] == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value

    # 3. Top-level shadow.harmful_shift_detected=True flags ineligibility even if root is False.
    shift_m = _valid_long_manifest()
    shift_m["shadow"] = {"harmful_shift_detected": True, "mapie": None}
    v_shift = verify_manifest_payload(shift_m, manifest_sha256="a" * 64)
    assert "harmful_shift_detected" in v_shift["ineligibility_reasons"]
    assert v_shift["overall_admitted"] is False
    assert v_shift["export_eligible"] is False

    # 4. Old/non-v2 causality block names (finra_t1 / sec_filing) refused by strict schema.
    legacy_c = _valid_long_manifest()
    legacy_c["cells"][0]["causality"] = {
        "bar_close": {"eligible": 120, "checked": 120, "violations": 0},
        "finra_t1": {"eligible": 120, "checked": 120, "violations": 0},
        "sec_filing": {"eligible": 120, "checked": 120, "violations": 0},
    }
    with pytest.raises(ManifestRejectionError):
        verify_manifest_payload(legacy_c, manifest_sha256="a" * 64)


def test_embargo_short_borrow_early_entry_and_holdout_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    # 1. embargo_min_ns < label_horizon_ns -> FAIL
    bad_emb = _valid_long_manifest()
    bad_emb["cells"][0]["2x"]["embargo_min_ns"] = 4 * HOUR_NS
    bad_emb["cells"][0]["2x"]["label_horizon_ns"] = 16 * HOUR_NS
    v_emb = verify_manifest_payload(bad_emb, manifest_sha256="a" * 64)
    assert v_emb["cells"][0]["gates"]["cpcv_min_16_samples"]["status"] == GateStatus.FAIL.value

    # 2. SHORT cell with borrow_cost_bps=None / locate_model="UNMODELED" -> DISCARD
    short_m = _valid_long_manifest()
    short_m["cells"][0]["direction"] = "SHORT"
    short_m["cells"][0]["1x"]["borrow_cost_bps"] = None
    short_m["cells"][0]["1x"]["locate_model"] = "UNMODELED"
    short_m["cells"][0]["2x"]["borrow_cost_bps"] = None
    short_m["cells"][0]["2x"]["locate_model"] = "UNMODELED"
    v_short = verify_manifest_payload(short_m, manifest_sha256="a" * 64)
    assert (
        v_short["cells"][0]["gates"]["hftbacktest_1x_2x_cost_parity"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )
    assert v_short["overall_admitted"] is False
    assert v_short["export_eligible"] is False

    # 3. early_entry_control: "NOT_COMPUTED" -> DISCARD_INSUFFICIENT_EVIDENCE
    no_ee = _valid_long_manifest()
    no_ee["cells"][0]["early_entry_control"] = {
        "status": "NOT_COMPUTED",
        "delay_bars": None,
        "control_mean_bps_2x": None,
        "edge_vs_control_hac_t": None,
        "trigger_precision": None,
    }
    v_ee = verify_manifest_payload(no_ee, manifest_sha256="a" * 64)
    assert (
        v_ee["cells"][0]["early_entry"]["status"] == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )
    assert v_ee["cells"][0]["export_eligible"] is False
    assert v_ee["export_eligible"] is False

    # 4. Missing holdout -> overall_admitted=True (FIT admitted), export_eligible=False
    no_hold = _valid_long_manifest(include_holdout=False)
    v_nh = verify_manifest_payload(no_hold, manifest_sha256="a" * 64)
    assert v_nh["overall_admitted"] is True
    assert v_nh["export_eligible"] is False
    assert v_nh["cells"][0]["holdout"]["status"] == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value

    # 5. Failing holdout -> export_eligible=False, holdout FAIL
    fail_hold = _valid_long_manifest(include_holdout=True)
    fail_hold["cells"][0]["holdout"]["mean_bps_2x"] = -1.2
    v_fh = verify_manifest_payload(fail_hold, manifest_sha256="a" * 64)
    assert v_fh["cells"][0]["holdout"]["status"] == GateStatus.FAIL.value
    assert v_fh["export_eligible"] is False

    # 6. Overlapping (non-disjoint) holdout -> holdout FAIL, export_eligible=False
    ov_hold = _valid_long_manifest(include_holdout=True)
    ov_hold["cells"][0]["holdout"]["start_ns"] = FIT_END_NS
    v_ov = verify_manifest_payload(ov_hold, manifest_sha256="a" * 64)
    assert v_ov["cells"][0]["holdout"]["status"] == GateStatus.FAIL.value
    assert v_ov["cells"][0]["holdout"]["disjoint_prewall"] is False
    assert v_ov["export_eligible"] is False


def test_stricter_wins_threshold_ownership_consumer_and_producer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    # Case A: producer passes its looser dsr_min (0.80), observed 0.90, consumer requires 0.95
    # -> FAIL with threshold_source="consumer", effective_threshold=0.95
    m_consumer = _valid_long_manifest()
    m_consumer["thresholds"]["dsr_min"] = 0.80
    m_consumer["cells"][0]["1x"]["dsr"] = 0.92
    m_consumer["cells"][0]["2x"]["dsr"] = 0.90
    v_con = verify_manifest_payload(m_consumer, manifest_sha256="a" * 64)
    g_con = v_con["cells"][0]["gates"]["dsr_pbo_mintrl_true_trial_n"]
    assert g_con["status"] == GateStatus.FAIL.value
    assert g_con["threshold_source"] == "consumer"
    assert g_con["effective_threshold"] == pytest.approx(0.95)

    # Case B: producer sets stricter dsr_min (0.99), observed 0.97, consumer requires 0.95
    # -> FAIL with threshold_source="producer", effective_threshold=0.99
    m_prod = _valid_long_manifest()
    m_prod["thresholds"]["dsr_min"] = 0.99
    m_prod["cells"][0]["1x"]["dsr"] = 0.98
    m_prod["cells"][0]["2x"]["dsr"] = 0.97
    v_prod = verify_manifest_payload(m_prod, manifest_sha256="a" * 64)
    g_prod = v_prod["cells"][0]["gates"]["dsr_pbo_mintrl_true_trial_n"]
    assert g_prod["status"] == GateStatus.FAIL.value
    assert g_prod["threshold_source"] == "producer"
    assert g_prod["effective_threshold"] == pytest.approx(0.99)

    # Case C: producer sets stricter pbo_max (0.20 < consumer 0.50), observed 0.22 -> FAIL producer
    m_pbo = _valid_long_manifest()
    m_pbo["thresholds"]["pbo_max"] = 0.20
    v_pbo = verify_manifest_payload(m_pbo, manifest_sha256="a" * 64)
    g_pbo = v_pbo["cells"][0]["gates"]["dsr_pbo_mintrl_true_trial_n"]
    assert g_pbo["status"] == GateStatus.FAIL.value
    assert g_pbo["threshold_source"] == "producer"
    assert g_pbo["effective_threshold"] == pytest.approx(0.20)


def test_realistic_incomplete_pre_pr2_pr3_trading_sample_rejected_and_undecided(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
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
    sample["cells"][1]["hansen_spa_and_newey_west_hac"] = None
    sample["shadow"] = {
        "harmful_shift_detected": True,
        "mapie": {"empirical_coverage": 0.94, "target_coverage": 0.90},
    }

    path, digest = _write_manifest(tmp_path, sample, name="pre_pr2_sample.json")
    verdict = verify_manifest_file(path, expected_sha256=digest)
    assert verdict["overall_admitted"] is False
    assert verdict["export_eligible"] is False
    assert set(verdict["ineligibility_reasons"]) >= {
        "synthetic_manifest",
        "producer_not_promotion_eligible",
        "harmful_shift_detected",
    }
    assert (
        verdict["cells"][0]["gates"]["hftbacktest_1x_2x_cost_parity"]["status"]
        == GateStatus.FAIL.value
    )
    assert (
        verdict["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )
    assert (
        verdict["cells"][1]["gates"]["hftbacktest_1x_2x_cost_parity"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )
    for cell in verdict["cells"]:
        assert cell["ratchet_scores"] is None
        assert cell["cell_admitted"] is False
        assert cell["export_eligible"] is False

    # CLI returns exit code 1 (evaluated, not admitted) and still emits advisory JSON.
    out_path = tmp_path / "sample_verdict.json"
    rc = verifier_main(
        ["--manifest", str(path), "--expected-sha256", digest, "--output", str(out_path)]
    )
    assert rc == 1
    assert json.loads(out_path.read_text(encoding="utf-8"))["overall_admitted"] is False


def test_producer_status_veto_and_rule612_drawdown_failures(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    # Producer False vetoes an otherwise passing gate into DISCARD_INSUFFICIENT_EVIDENCE.
    veto_m = _valid_long_manifest()
    veto_m["cells"][0]["producer_gates"]["cpcv_min_16_samples"] = False
    v_veto = verify_manifest_payload(veto_m, manifest_sha256="a" * 64)
    assert (
        v_veto["cells"][0]["gates"]["cpcv_min_16_samples"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )
    assert v_veto["overall_admitted"] is False

    # Rule-612 stop breach (> 2.00%) and drawdown breach (< -1.50%) -> FAIL
    bad_risk = _valid_long_manifest()
    bad_risk["cells"][0]["2x"]["stop_frac"] = 0.025
    bad_risk["cells"][1]["2x"]["max_session_drawdown_pct"] = -1.75
    v_risk = verify_manifest_payload(bad_risk, manifest_sha256="a" * 64)
    assert (
        v_risk["cells"][0]["gates"]["decimal_rule612_and_drawdown_invariants"]["status"]
        == GateStatus.FAIL.value
    )
    assert (
        v_risk["cells"][1]["gates"]["decimal_rule612_and_drawdown_invariants"]["status"]
        == GateStatus.FAIL.value
    )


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
    verdict = verify_manifest_payload(payload, manifest_sha256="a" * 64)
    assert (
        verdict["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"]
        == GateStatus.FAIL.value
    )
    assert verdict["overall_admitted"] is False
    assert verdict["export_eligible"] is False


def test_stricter_wins_producer_pass_and_equality_boundaries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    # Producer stricter dsr_min (0.98 > 0.95) and observed 0.985 -> PASS with producer source.
    m_pass = _valid_long_manifest()
    m_pass["thresholds"]["dsr_min"] = 0.98
    m_pass["cells"][0]["1x"]["dsr"] = 0.99
    m_pass["cells"][0]["2x"]["dsr"] = 0.985
    v_pass = verify_manifest_payload(m_pass, manifest_sha256="a" * 64)
    g_dsr = v_pass["cells"][0]["gates"]["dsr_pbo_mintrl_true_trial_n"]
    assert g_dsr["status"] == GateStatus.PASS.value
    assert g_dsr["threshold_source"] == "producer"
    assert g_dsr["effective_threshold"] == pytest.approx(0.98)
    # Producer cpcv_min_samples=48 > consumer 16 -> PASS with producer source.
    g_cpcv = v_pass["cells"][0]["gates"]["cpcv_min_16_samples"]
    assert g_cpcv["status"] == GateStatus.PASS.value
    assert g_cpcv["threshold_source"] == "producer"
    assert g_cpcv["effective_threshold"] == pytest.approx(48.0)

    # Strict inequalities preserved at equality: PBO == 0.50 -> FAIL; SPA p_upper == 0.05 -> FAIL.
    m_eq = _valid_long_manifest()
    m_eq["cells"][0]["2x"]["pbo"] = 0.50
    m_eq["joint_spa"]["2x"]["spa_p_upper"] = 0.05
    v_eq = verify_manifest_payload(m_eq, manifest_sha256="a" * 64)
    assert (
        v_eq["cells"][0]["gates"]["dsr_pbo_mintrl_true_trial_n"]["status"] == GateStatus.FAIL.value
    )
    assert (
        v_eq["cells"][0]["gates"]["hansen_spa_and_newey_west_hac"]["status"]
        == GateStatus.FAIL.value
    )


def test_dsr_fallback_variance_low_trial_n_vol_gating_and_modeled_short_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    # 1. fallback_0_25 trial variance source -> DISCARD_INSUFFICIENT_EVIDENCE
    m_fb = _valid_long_manifest()
    m_fb["cells"][0]["2x"]["dsr_trial_variance_source"] = "fallback_0_25"
    v_fb = verify_manifest_payload(m_fb, manifest_sha256="a" * 64)
    assert (
        v_fb["cells"][0]["gates"]["dsr_pbo_mintrl_true_trial_n"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )

    # 2. n_trials_cumulative below consumer floor (172) -> DISCARD_INSUFFICIENT_EVIDENCE
    m_low_n = _valid_long_manifest()
    m_low_n["n_trials_cumulative"] = 50
    v_low_n = verify_manifest_payload(m_low_n, manifest_sha256="a" * 64)
    assert (
        v_low_n["cells"][0]["gates"]["dsr_pbo_mintrl_true_trial_n"]["status"]
        == GateStatus.DISCARD_INSUFFICIENT_EVIDENCE.value
    )

    # 3. Failing vol_gating_ablation (non-arbitrage-free or worse Brier) -> FAIL, blocks admission
    m_vg = _valid_long_manifest()
    m_vg["cells"][0]["vol_gating_ablation"]["gated_brier"] = 0.25
    v_vg = verify_manifest_payload(m_vg, manifest_sha256="a" * 64)
    assert v_vg["cells"][0]["vol_gating_ablation"]["status"] == GateStatus.FAIL.value
    assert v_vg["overall_admitted"] is False
    assert v_vg["export_eligible"] is False

    # 4. Modeled SHORT cell (borrow_cost_bps + non-UNMODELED locate) -> PASS
    m_short = _valid_long_manifest()
    m_short["cells"][0]["direction"] = "SHORT"
    for tier in ("1x", "2x"):
        m_short["cells"][0][tier]["borrow_cost_bps"] = 25.0
        m_short["cells"][0][tier]["locate_model"] = "FINRA_T1_LOCATE"
    v_short = verify_manifest_payload(m_short, manifest_sha256="a" * 64)
    assert (
        v_short["cells"][0]["gates"]["hftbacktest_1x_2x_cost_parity"]["status"]
        == GateStatus.PASS.value
    )
    assert v_short["overall_admitted"] is True


def test_standalone_holdout_manifest_and_pit_lookahead_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    # 1. HOLDOUT manifest without parent_manifest_sha256 -> refused by schema
    bad_h = _valid_long_manifest(include_holdout=False)
    bad_h["window"] = "HOLDOUT"
    bad_h["parent_manifest_sha256"] = None
    with pytest.raises(ManifestRejectionError, match="parent_manifest_sha256"):
        verify_manifest_payload(bad_h, manifest_sha256="a" * 64)

    # 2. Valid standalone HOLDOUT manifest -> passes disjoint holdout & export_eligible=True
    ok_h = _valid_long_manifest(include_holdout=False)
    ok_h["window"] = "HOLDOUT"
    ok_h["parent_manifest_sha256"] = "9" * 64
    ok_h["holdout_rows_accessed"] = 500
    for cell in ok_h["cells"]:
        cell["min_input_ts_ns"] = HOLDOUT_START_NS
        cell["max_input_ts_ns"] = HOLDOUT_END_NS - HOUR_NS
        cell["max_label_end_ns"] = HOLDOUT_END_NS
        cell["source_end_date"] = "2026-10-15"
        cell["label_end_date"] = "2026-10-15"
    v_h = verify_manifest_payload(ok_h, manifest_sha256="a" * 64)
    assert v_h["overall_admitted"] is True
    assert v_h["export_eligible"] is True
    assert v_h["cells"][0]["holdout"]["disjoint_prewall"] is True

    # 3. FIT manifest with holdout_rows_accessed > 0, truth==trigger, live_execution -> FAIL
    bad_pit = _valid_long_manifest()
    bad_pit["holdout_rows_accessed"] = 1
    bad_pit["live_execution_enabled"] = True
    bad_pit["cells"][1]["truth_definition_id"] = bad_pit["cells"][1]["definition_id"]
    v_pit = verify_manifest_payload(bad_pit, manifest_sha256="a" * 64)
    assert (
        v_pit["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value
    )
    assert v_pit["cells"][0]["gates"]["mac_broker_ports_zero"]["status"] == GateStatus.FAIL.value
    assert (
        v_pit["cells"][1]["gates"]["pit_causal_wall_2026_10_15"]["status"] == GateStatus.FAIL.value
    )


def test_cli_config_binding_and_standalone_cwd_and_zero_network_audit_hook(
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
                "prereg_unused_inputs": {"ignition_long_1m": ["sec_acceptance"]},
            }
        ),
        encoding="utf-8",
    )
    # Run directly as a standalone script from cwd=tmp_path (outside repo root!).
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

    # Mismatched expected_prereg_sha256 in config -> refused (exit 2).
    bad_cfg = tmp_path / "bad_cfg.json"
    bad_cfg.write_text(json.dumps({"expected_prereg_sha256": "0" * 64}), encoding="utf-8")
    rc_bad = verifier_main(
        ["--manifest", str(mpath), "--expected-sha256", digest, "--config", str(bad_cfg)]
    )
    assert rc_bad == 2

    # Zero-network / zero-subprocess audit hook proof during verify_manifest_file.
    forbidden_events: list[str] = []

    def _audit(event: str, _args: tuple[object, ...]) -> None:
        if event.startswith(("socket.", "subprocess.", "os.system", "os.posix_spawn")):
            forbidden_events.append(event)

    sys.addaudithook(_audit)
    verdict = verify_manifest_file(
        mpath,
        expected_sha256=digest,
        config=ConsumerConfig(prereg_unused_inputs={"ignition_long_1m": ("sec_acceptance",)}),
    )
    assert verdict["overall_admitted"] is True
    assert forbidden_events == []


@given(byte_idx=st.integers(min_value=0, max_value=2048))
def test_hypothesis_any_byte_mutation_rejected_by_sha256_pin(
    tmp_path_factory: pytest.TempPathFactory, byte_idx: int
) -> None:
    os.environ["MAC_BROKER_PORTS"] = "0"
    raw = json.dumps(_valid_long_manifest(), sort_keys=True).encode("utf-8")
    pin = hashlib.sha256(raw).hexdigest()
    pos = byte_idx % len(raw)
    mutated = bytearray(raw)
    mutated[pos] ^= 0x01
    tdir = tmp_path_factory.mktemp("mut")
    mpath = tdir / "mutated.json"
    mpath.write_bytes(bytes(mutated))
    with pytest.raises(ManifestRejectionError, match="digest mismatch"):
        verify_manifest_file(mpath, expected_sha256=pin)
