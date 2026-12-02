"""Offline receipt admission and the native Marimo view use the real paired S3 wire format."""

import hashlib
import json
import os
import socket
from pathlib import Path

import pytest
from notebooks.convergence_workbench import app
from scripts.backtest_manifest_types import PREWALL_WALL_NS, ConsumerConfig
from scripts.verify_backtest_manifest import main as verify
from scripts.verify_backtest_manifest import verify_paired_manifest_bytes
from tests.test_manifest_verifier import (
    FIT_END_NS,
    HOLDOUT_START_NS,
    _serialize_and_hash,
    _valid_holdout_manifest,
    _valid_long_manifest,
    _verify,
)


@pytest.fixture
def receipts(tmp_path, monkeypatch):
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    directory = tmp_path / "receipts"
    directory.mkdir()
    monkeypatch.setenv("COMPOUNDING_RECEIPTS_DIR", str(directory))
    return directory


def emit_pair(
    directory,
    *,
    fail_fit=False,
    holdout_fault=None,
    asymmetric=False,
    config=None,
    holdout_means=None,
):
    fit = _valid_long_manifest(include_holdout=False)
    if asymmetric:
        for tier, n in (("1x", 10), ("2x", 30)):
            fit["cells"][0][tier].update(
                embargo_min_ns=n, label_horizon_ns=n, min_trl=n, track_length=n
            )
    if fail_fit:
        fit["cells"][0]["2x"]["pbo"] = 0.99
    fit_path = directory.parent / "fit.json"
    fit_path.write_text(json.dumps(fit))
    fit_sha = hashlib.sha256(fit_path.read_bytes()).hexdigest()
    hold_path = directory.parent / "holdout.json"
    hold = _valid_holdout_manifest(fit_sha)
    # Exercise both sources of the earliest timestamp, including sub-float-resolution differences.
    hold["cells"][0]["min_input_ts_ns"] += 1
    hold["cells"][1]["min_label_start_ns"] += 1
    if holdout_means is not None:
        tier = hold["cells"][0]["2x"]
        tier["mean_bps"], tier["cpcv_oos_mean_bps"] = holdout_means
    if holdout_fault == "pbo":
        hold["cells"][0]["2x"]["pbo"] = 0.99
    elif holdout_fault == "insufficient":
        hold["cells"][0]["2x"]["pbo"] = None
    elif holdout_fault == "lineage":
        hold["parent_manifest_sha256"] = "0" * 64
    elif holdout_fault == "synthetic":
        hold["synthetic"] = True
    elif holdout_fault == "missing":
        hold["cells"].pop()
    hold_path.write_text(json.dumps(hold))
    hold_sha = hashlib.sha256(hold_path.read_bytes()).hexdigest()
    cfg = directory.parent / "config.json"
    cfg.write_text(json.dumps({"expected_reconciled_trials": 176, **(config or {})}))
    receipt = directory / "pair.json"
    assert verify(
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
            str(cfg),
            "--output",
            str(receipt),
        ]
    ) == int(fail_fit or holdout_fault is not None)
    return {
        "receipt_file": receipt.name,
        "fit_manifest_sha256": fit_sha,
        "holdout_manifest_sha256": hold_sha,
        "prereg_sha256": fit["prereg_sha256"],
        "paired_verified": holdout_fault is None,
        "paired_holdout_verified": holdout_fault is None,
        "paired_admission_passed": not fail_fit and holdout_fault is None,
        "export_eligible": False,
        "admitted_cells": (
            0
            if holdout_fault in ("lineage", "missing", "synthetic")
            else 1
            if fail_fit or holdout_fault
            else 2
        ),
        "total_cells": 2,
        "overall_status": "REJECTED" if fail_fit or holdout_fault else "ADMITTED",
        "ratchet_decision": "NOT_EVALUATED",
    }


def load(directory=None):
    from scripts.backtest_receipt_store import load_verified_receipts

    return load_verified_receipts(directory)


def refused(name, reason):
    return {
        "status": "REJECTED",
        "rows": [],
        "rejected": [{"receipt_file": name, "reason": reason}],
    }


@pytest.mark.parametrize("fault", ["pbo", "insufficient", "lineage", "synthetic", "missing"])
def test_genuine_negative_holdout(receipts, fault):
    expected = emit_pair(receipts, holdout_fault=fault)
    assert load(receipts) == {"rows": [expected], "rejected": [], "status": "OK"}


def test_asymmetric_tier_summaries(receipts):
    expected = emit_pair(receipts, asymmetric=True)
    assert load(receipts)["rows"] == [expected]


@pytest.mark.parametrize(
    ("check", "observed"),
    [
        ("pbo", "threshold"),
        ("joint_spa", "threshold"),
        ("doubleml", "threshold"),
        ("holdout", "threshold"),
        ("oos_p05", "threshold"),
        ("net_expectancy_2x", "threshold"),
        ("vol_gating_ablation", "threshold"),
        ("early_entry", -1),
        ("newey_west_hac", 0),
        ("dsr", 2),
        ("mapie", 2),
        ("l1_coverage", -1),
        ("cpcv_structure", 0),
        ("oos_paths", 0),
        ("raw_gate1", 0),
        ("samples", 0),
        ("sr_trials_std", -1),
        ("embargo", 0),
        ("min_trl", 0),
        ("bar_close", 1),
        ("finra_t1_lag", 1),
        ("sec_acceptance", 1),
        ("local_and_manifest_ports", 1),
        ("prewall_bounds", 2e18),
        ("cost_tier_parity", -1),
        ("rule612_stop", 0),
        ("drawdown_fuse", -1),
        ("quantized", 2),
        ("n_trials_cumulative", 0),
    ],
)
def test_contradictory_pass_measurements(receipts, check, observed):
    emit_pair(receipts)
    file = receipts / "pair.json"
    v = json.loads(file.read_bytes())
    cell = v["cells"][0]
    if check in cell:
        score = cell[check]
    else:
        score = next(
            g["subchecks"][check]
            for g in cell["holdout"]["holdout_gates"].values()
            if check in g["subchecks"]
        )
    score["observed"] = score["effective_threshold"] if observed == "threshold" else observed
    file.write_text(json.dumps(v))
    assert load(receipts) == refused("pair.json", "invalid_pass_measurement")


def test_pass_gate_matches_governing_measurement(receipts):
    emit_pair(receipts)
    file = receipts / "pair.json"
    v = json.loads(file.read_bytes())
    v["cells"][0]["gates"]["dsr_pbo_mintrl_true_trial_n"]["effective_threshold"] = 0.5
    file.write_text(json.dumps(v))
    assert load(receipts) == refused("pair.json", "inconsistent_gate")


@pytest.mark.parametrize(
    "ordering", ["equal", "earlier", "cross_cell", "rounded_wall", "one_ns_after_wall"]
)
def test_disjoint_holdout_requires_later_prewall_maximum(receipts, ordering):
    emit_pair(receipts)
    file = receipts / "pair.json"
    verdict = json.loads(file.read_bytes())
    cell = verdict["cells"][0]
    pit = "pit_causal_wall_2026_10_15"
    fit_max = cell["gates"][pit]["subchecks"]["prewall_bounds"]["observed"]
    hold_gate = cell["holdout"]["holdout_gates"][pit]
    maximum = {
        "equal": fit_max,
        "earlier": fit_max - 1,
        "cross_cell": fit_max + 1,
        "rounded_wall": float(PREWALL_WALL_NS),
        "one_ns_after_wall": PREWALL_WALL_NS + 1,
    }[ordering]
    hold_gate["subchecks"]["prewall_bounds"]["observed"] = hold_gate["observed"] = maximum
    if ordering == "cross_cell":
        other_fit = verdict["cells"][1]["gates"][pit]
        other_fit["subchecks"]["prewall_bounds"]["observed"] = other_fit["observed"] = maximum
    file.write_text(json.dumps(verdict))
    reason = "invalid_pass_measurement" if ordering.endswith("wall") else "overlapping_windows"
    assert load(receipts) == refused("pair.json", reason)


def test_s3_emits_exact_window_bounds(receipts):
    expected = emit_pair(receipts)
    verdict = json.loads((receipts / "pair.json").read_bytes())
    for cell in verdict["cells"]:
        hold = cell["holdout"]
        pit = "pit_causal_wall_2026_10_15"
        for gates, end in [(cell["gates"], FIT_END_NS), (hold["holdout_gates"], PREWALL_WALL_NS)]:
            for bounds in [gates[pit], gates[pit]["subchecks"]["prewall_bounds"]]:
                assert type(bounds["observed"]) is int and bounds["observed"] == end
                assert type(bounds["effective_threshold"]) is int
                assert bounds["effective_threshold"] == PREWALL_WALL_NS
        assert type(hold["observed_min_ts_ns"]) is int
        assert hold["observed_min_ts_ns"] == HOLDOUT_START_NS == FIT_END_NS + 1
    assert load(receipts) == {"rows": [expected], "rejected": [], "status": "OK"}


@pytest.mark.parametrize("field", ["observed", "effective_threshold"])
@pytest.mark.parametrize("summary_only", [False, True])
@pytest.mark.parametrize("value", [float(PREWALL_WALL_NS), float(HOLDOUT_START_NS)])
def test_rounded_pit_timestamp_is_refused(receipts, field, summary_only, value):
    emit_pair(receipts)
    file = receipts / "pair.json"
    verdict = json.loads(file.read_bytes())
    gate = verdict["cells"][0]["holdout"]["holdout_gates"]["pit_causal_wall_2026_10_15"]
    gate[field] = value
    if not summary_only:
        gate["subchecks"]["prewall_bounds"][field] = value
    file.write_text(json.dumps(verdict))
    assert load(receipts) == refused("pair.json", "invalid_pass_measurement")


@pytest.mark.parametrize(
    ("minimum", "reason"),
    [
        (FIT_END_NS, "overlapping_windows"),
        (FIT_END_NS - 1, "overlapping_windows"),
        (float(HOLDOUT_START_NS), "invalid_receipt"),
        (True, "invalid_receipt"),
        (None, "invalid_holdout"),
    ],
)
def test_disjoint_claim_requires_exact_later_holdout_minimum(receipts, minimum, reason):
    emit_pair(receipts)
    file = receipts / "pair.json"
    verdict = json.loads(file.read_bytes())
    verdict["cells"][0]["holdout"]["observed_min_ts_ns"] = minimum
    file.write_text(json.dumps(verdict))
    assert load(receipts) == refused("pair.json", reason)


def test_disjoint_minimum_cannot_exceed_its_own_maximum(receipts):
    emit_pair(receipts)
    file = receipts / "pair.json"
    verdict = json.loads(file.read_bytes())
    gate = verdict["cells"][0]["holdout"]["holdout_gates"]["pit_causal_wall_2026_10_15"]
    gate["observed"] = gate["subchecks"]["prewall_bounds"]["observed"] = HOLDOUT_START_NS + 1
    verdict["cells"][0]["holdout"]["observed_min_ts_ns"] = HOLDOUT_START_NS + 2
    file.write_text(json.dumps(verdict))
    assert load(receipts) == refused("pair.json", "overlapping_windows")


def test_paired_reconciled_trial_counts_agree(receipts):
    emit_pair(receipts)
    file = receipts / "pair.json"
    verdict = json.loads(file.read_bytes())
    for cell in verdict["cells"]:
        dsr = cell["holdout"]["holdout_gates"]["dsr_pbo_mintrl_true_trial_n"]
        dsr["subchecks"]["n_trials_cumulative"].update(observed=177, effective_threshold=177)
    file.write_text(json.dumps(verdict))
    assert load(receipts) == refused("pair.json", "inconsistent_trial_counts")


def test_disjoint_claim_covers_registered_fit_cell_missing_from_holdout(receipts):
    emit_pair(receipts, holdout_fault="missing")
    file = receipts / "pair.json"
    verdict = json.loads(file.read_bytes())
    matched, fit_only = verdict["cells"]
    pit = "pit_causal_wall_2026_10_15"
    hold = matched["holdout"]
    assert hold["disjoint_prewall"] and fit_only["holdout"]["holdout_gates"] is None
    fit_gate = fit_only["gates"][pit]
    fit_gate["observed"] = fit_gate["subchecks"]["prewall_bounds"]["observed"] = hold[
        "observed_min_ts_ns"
    ]
    file.write_text(json.dumps(verdict))
    assert load(receipts) == refused("pair.json", "overlapping_windows")


def _pair_with_fit(fit):
    raw, sha = _serialize_and_hash(fit)
    hold, hold_sha = _serialize_and_hash(_valid_holdout_manifest(sha))
    return verify_paired_manifest_bytes(
        raw,
        fit_sha256=sha,
        holdout_bytes=hold,
        holdout_sha256=hold_sha,
        config=ConsumerConfig(expected_reconciled_trials=176),
    )


@pytest.mark.parametrize("maximum", [HOLDOUT_START_NS, PREWALL_WALL_NS + 1])
def test_s3_failed_fit_maximum_blocks_another_cells_holdout(receipts, maximum):
    fit = _valid_long_manifest(include_holdout=False)
    fit["cells"][1]["max_label_end_ns"] = maximum
    verdict = _pair_with_fit(fit)
    clean, late = verdict["cells"]
    pit = "pit_causal_wall_2026_10_15"
    assert clean["gates"][pit]["status"] == "PASS"
    assert late["gates"][pit]["subchecks"]["prewall_bounds"]["status"] == "FAIL"
    for cell in verdict["cells"]:
        assert not cell["holdout"]["disjoint_prewall"] and not cell["paired_admission_passed"]
        assert "holdout_cell_timestamps_not_disjoint" in cell["holdout"]["pair_errors"]
    (receipts / "pair.json").write_text(json.dumps(verdict))
    result = load(receipts)
    assert result["rejected"] == [] and result["status"] == "OK"
    assert result["rows"][0]["overall_status"] == "REJECTED"
    assert result["rows"][0]["admitted_cells"] == 0


@pytest.mark.parametrize(
    ("source_end", "status"),
    [
        ("2026-10-16", "FAIL"),
        (None, "DISCARD_INSUFFICIENT_EVIDENCE"),
    ],
)
def test_s4_disjoint_claim_checks_observed_fit_maximum_in_any_status(receipts, source_end, status):
    fit = _valid_long_manifest(include_holdout=False)
    fit["cells"][0]["max_label_end_ns"] = FIT_END_NS - 1
    fit["cells"][1]["source_end_date"] = source_end
    verdict = _pair_with_fit(fit)
    admitted, other = verdict["cells"]
    pit = "pit_causal_wall_2026_10_15"
    bound = other["gates"][pit]["subchecks"]["prewall_bounds"]
    assert bound["status"] == status and bound["observed"] == FIT_END_NS
    assert admitted["paired_admission_passed"] and not other["paired_admission_passed"]
    file = receipts / "pair.json"
    file.write_text(json.dumps(verdict))
    assert load(receipts)["rows"][0]["admitted_cells"] == 1
    admitted["holdout"]["observed_min_ts_ns"] = FIT_END_NS
    file.write_text(json.dumps(verdict))
    assert load(receipts) == refused("pair.json", "overlapping_windows")


@pytest.mark.parametrize(
    ("net", "hold", "effective"), [(3, 2, 3.0), (2, 3, 3.0), (3, 18, 18), (-2, -3, 0.0)]
)
def test_s3_and_s4_admit_mean_above_both_configured_floors(receipts, net, hold, effective):
    expected = emit_pair(receipts, config={"min_mean_bps_2x": net, "holdout_min_mean_bps_2x": hold})
    verdict = json.loads((receipts / "pair.json").read_bytes())
    assert verdict["paired_admission_passed"]
    for cell in verdict["cells"]:
        assert cell["holdout"]["observed"] == 18.26
        assert cell["holdout"]["effective_threshold"] == effective
    assert load(receipts) == {"rows": [expected], "rejected": [], "status": "OK"}


def test_s3_reports_higher_net_floor_for_holdout(receipts):
    source = _valid_holdout_manifest("a" * 64)
    cfg = ConsumerConfig(
        expected_reconciled_trials=176, min_mean_bps_2x=18, holdout_min_mean_bps_2x=2
    )
    hold = _verify(source, config=cfg)["cells"][0]["holdout"]
    assert hold["status"] == "PASS" and hold["observed"] == 18.26
    assert hold["effective_threshold"] == 18


def test_genuine_positive_holdout_passes_zero_floor(receipts):
    expected = emit_pair(receipts, holdout_means=(1.0, 0.75))
    hold = json.loads((receipts / "pair.json").read_bytes())["cells"][0]["holdout"]
    assert hold["observed"] == 1.0 and hold["effective_threshold"] == 0.0
    assert hold["status"] == "PASS" and expected["paired_admission_passed"]
    assert load(receipts) == {"rows": [expected], "rejected": [], "status": "OK"}


@pytest.mark.parametrize(("fault", "index"), [(None, 1), ("pbo", 0), ("missing", 1)])
def test_siblings_must_report_one_effective_holdout_floor(receipts, fault, index):
    emit_pair(receipts, holdout_fault=fault, holdout_means=(1.0, 0.75))
    file = receipts / "pair.json"
    verdict = json.loads(file.read_bytes())
    first, second = (cell["holdout"] for cell in verdict["cells"])
    assert first["observed"] == 1.0 and first["effective_threshold"] == 0.0
    if fault is None:
        assert second["observed"] == 18.26 and second["status"] == "PASS"
    verdict["cells"][index]["holdout"]["effective_threshold"] = 16.76
    file.write_text(json.dumps(verdict))
    assert load(receipts) == refused("pair.json", "inconsistent_holdout_floors")


@pytest.mark.parametrize("windows", [("FIT",), ("HOLDOUT",), ("FIT", "HOLDOUT")])
def test_siblings_must_report_one_net_expectancy_floor(receipts, windows):
    emit_pair(receipts, config={"holdout_min_mean_bps_2x": 3.0})
    file = receipts / "pair.json"
    verdict = json.loads(file.read_bytes())
    cell = verdict["cells"][1]
    legs = {"FIT": cell["gates"], "HOLDOUT": cell["holdout"]["holdout_gates"]}
    for window in windows:
        net = legs[window]["hftbacktest_1x_2x_cost_parity"]["subchecks"]["net_expectancy_2x"]
        assert net["status"] == "PASS" and net["effective_threshold"] == 0.0
        net["effective_threshold"] = 2.0
    file.write_text(json.dumps(verdict))
    assert load(receipts) == refused("pair.json", "inconsistent_net_expectancy_floors")


@pytest.mark.parametrize(
    ("mean", "net_floor", "hold_floor"),
    [
        (-1, 0, 0),
        (0, 0, 0),
        (1, 0, 16.76),
        (2.99, 3, 2),
        (3, 3, 2),
        (3, 2, 3),
        (18, 0, 18),
    ],
)
def test_real_low_expectancy_holdout_is_nonadmitted(receipts, mean, net_floor, hold_floor):
    floors = {"min_mean_bps_2x": net_floor, "holdout_min_mean_bps_2x": hold_floor}
    expected = emit_pair(
        receipts,
        holdout_fault="expectancy",
        holdout_means=(mean, 0.75),
        config=floors,
    )
    source = json.loads((receipts.parent / "holdout.json").read_bytes())
    verdict = _verify(source, config=ConsumerConfig(expected_reconciled_trials=176, **floors))
    assert verdict["cells"][0]["holdout"]["status"] == "FAIL"
    assert not verdict["cells"][0]["cell_admitted"] and not verdict["overall_admitted"]
    assert expected["overall_status"] == "REJECTED" and not expected["paired_admission_passed"]
    assert load(receipts) == {"rows": [expected], "rejected": [], "status": "OK"}


@pytest.mark.parametrize(
    ("mean", "floor", "net_observed", "net_floor", "reason"),
    [
        (1, -1, 0.75, 0, "invalid_pass_measurement"),
        (4, 2, 3.5, 3, "inconsistent_holdout_expectancy"),
        (16.76, 16.76, 0.75, 0, "invalid_pass_measurement"),
        (18, 16.76, 18.1, 0, "inconsistent_holdout_expectancy"),
        (18.26, 16.76, 18.1, 18, "inconsistent_holdout_expectancy"),
    ],
)
def test_forged_holdout_expectancy_pass_is_refused(
    receipts, mean, floor, net_observed, net_floor, reason
):
    emit_pair(receipts)
    file = receipts / "pair.json"
    verdict = json.loads(file.read_bytes())
    hold = verdict["cells"][0]["holdout"]
    hold.update(observed=mean, effective_threshold=floor)
    net = hold["holdout_gates"]["hftbacktest_1x_2x_cost_parity"]["subchecks"]["net_expectancy_2x"]
    net.update(observed=net_observed, effective_threshold=net_floor)
    file.write_text(json.dumps(verdict))
    assert load(receipts) == refused("pair.json", reason)


@pytest.mark.parametrize("leg", ["fit", "holdout"])
def test_passing_hac_requires_positive_hurdle(receipts, leg):
    emit_pair(receipts)
    file = receipts / "pair.json"
    verdict = json.loads(file.read_bytes())
    cell = verdict["cells"][0]
    gates = cell["gates"] if leg == "fit" else cell["holdout"]["holdout_gates"]
    hac = gates["hansen_spa_and_newey_west_hac"]["subchecks"]["newey_west_hac"]
    hac.update(observed=0, effective_threshold=0)
    file.write_text(json.dumps(verdict))
    assert load(receipts) == refused("pair.json", "invalid_pass_measurement")


@pytest.mark.parametrize(
    ("claim", "reason"),
    [
        ("paired_admission_passed", "invalid_pair_admission"),
        ("export_eligible", "invalid_advisory"),
    ],
)
def test_failed_holdout_cannot_promote(receipts, claim, reason):
    emit_pair(receipts, holdout_fault="pbo")
    file = receipts / "pair.json"
    verdict = json.loads(file.read_bytes())
    verdict[claim] = True
    file.write_text(json.dumps(verdict))
    assert load(receipts) == refused("pair.json", reason)


def test_port_guard_precedes_directory_access(receipts, monkeypatch):
    monkeypatch.setenv("MAC_BROKER_PORTS", "1")
    monkeypatch.setattr(os, "open", lambda *args, **kwargs: pytest.fail("Opened guarded directory"))
    for root in (receipts, receipts / "missing", Path("."), Path("/")):
        assert load(root) == refused(root.name or "[redacted]", "mac_broker_ports_guard_failed")


def test_current_directory_and_nul_are_redacted(receipts, monkeypatch):
    monkeypatch.chdir(receipts)
    for path in (Path("."), receipts / "embedded\x00nul" / "leaf"):
        assert load(path) == refused("[redacted]", "unsafe_directory")


def test_environment_ancestor_is_redacted(receipts, monkeypatch):
    monkeypatch.setattr(os, "getcwd", lambda: str(receipts / ".env-private"))
    assert load(Path("relative")) == refused("[redacted]", "unsafe_directory")


def test_empty(receipts):
    expected = {"rows": [], "rejected": [], "status": "EMPTY"}
    assert load(receipts / "absent") == expected
    assert load() == expected
    assert not (receipts / "absent").exists()


@pytest.mark.parametrize("fail_fit", [False, True])
def test_real_pair_aggregate_and_provenance(receipts, fail_fit):
    expected = emit_pair(receipts, fail_fit=fail_fit)
    assert load(receipts) == {"rows": [expected], "rejected": [], "status": "OK"}


def test_raw_and_standalone(receipts):
    raw = _valid_long_manifest()
    file = receipts / "raw.json"
    file.write_text(json.dumps(raw))
    verify(
        [
            "--manifest",
            str(file),
            "--expected-sha256",
            hashlib.sha256(file.read_bytes()).hexdigest(),
            "--output",
            str(receipts / "standalone.json"),
        ]
    )
    result = load(receipts)
    assert result["rows"] == []
    assert result["rejected"] == [
        {"receipt_file": "raw.json", "reason": "not_paired_verdict"},
        {"receipt_file": "standalone.json", "reason": "not_paired_verdict"},
    ]


@pytest.mark.parametrize(
    ("path", "value", "reason"),
    [
        (("schema_version",), "future", "invalid_receipt"),
        (("manifest_sha256",), "a" * 63, "invalid_receipt"),
        (("holdout_manifest_sha256",), "Z" * 64, "invalid_receipt"),
        (("prereg_sha256",), None, "invalid_receipt"),
        (("window",), "FIT", "not_paired_verdict"),
        (("cells",), [], "invalid_receipt"),
        (("paired_verified",), False, "invalid_receipt"),
        (("paired_holdout_verified",), False, "invalid_pair_admission"),
        (("export_eligible",), True, "invalid_advisory"),
        (("fit_keep_verified",), True, "invalid_advisory"),
        (("paired_admission_passed",), 1, "invalid_receipt"),
        (("overall_admitted",), False, "invalid_pair_admission"),
        (("ineligibility_reasons",), ["synthetic_manifest"], "invalid_fit_admission"),
        (("export_block_reasons",), [], "invalid_pair_admission"),
        (("cells", 0, "holdout", "paired_verified"), False, "invalid_holdout"),
        (("cells", 0, "holdout", "holdout_manifest_sha256"), "e" * 64, "invalid_holdout"),
        (("cells", 0, "holdout", "pair_errors"), ["holdout_cell_not_admitted"], "invalid_holdout"),
        (("cells", 0, "holdout", "holdout_gates"), {}, "invalid_gates"),
        (
            ("cells", 0, "holdout", "holdout_gates", "mac_broker_ports_zero", "status"),
            "FAIL",
            "inconsistent_gate",
        ),
        (
            ("cells", 0, "gates", "mac_broker_ports_zero", "status"),
            "DISCARD_INSUFFICIENT_EVIDENCE",
            "invalid_fit_admission",
        ),
        (
            (
                "cells",
                0,
                "gates",
                "mac_broker_ports_zero",
                "subchecks",
                "local_and_manifest_ports",
                "status",
            ),
            "FAIL",
            "inconsistent_gate",
        ),
        (("cells", 0, "gates", "mac_broker_ports_zero", "gate_id"), "other", "invalid_subchecks"),
        (("cells", 0, "early_entry", "status"), "FAIL", "invalid_fit_admission"),
        (("cells", 0, "ratchet_scores"), None, "invalid_ratchet_scores"),
        (("cells", 0, "ratchet_scores", "candidate_score"), -1, "invalid_ratchet_scores"),
        (("cells", 0, "stress_regimes", "status"), "PASS", "invalid_stress"),
        (("cells", 0, "cell_admitted"), False, "invalid_ratchet_scores"),
        (("cells", 0, "trades"), ["untrusted-data"], "invalid_receipt"),
        (("cells", 0, "export_eligible"), True, "invalid_cell_admission"),
    ],
)
def test_tampered_pair(receipts, path, value, reason):
    emit_pair(receipts)
    file = receipts / "pair.json"
    verdict = json.loads(file.read_bytes())
    target = verdict
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value
    file.write_text(json.dumps(verdict))
    result = load(receipts)
    assert result["rows"] == []
    assert result["rejected"] == [{"receipt_file": file.name, "reason": reason}]
    assert str(receipts.parent) not in json.dumps(result)


def test_unsafe_entries(receipts):
    (receipts / "bad.json").write_bytes(b"{")
    (receipts / "duplicate.json").write_bytes(b'{"a":0,"a":1}')
    (receipts / "big.json").write_bytes(b" " * (5 * 1024**2 + 1))
    (receipts / "link.json").symlink_to(receipts.parent / "absent")
    (receipts / "subdir").mkdir()
    os.mkfifo(receipts / "pipe.json")
    result = load(receipts)
    assert result["rows"] == []
    assert {r["receipt_file"]: r["reason"] for r in result["rejected"]} == {
        "bad.json": "invalid_json",
        "duplicate.json": "invalid_json",
        "big.json": "too_large",
        "link.json": "unsafe_entry",
        "subdir": "unsafe_entry",
        "pipe.json": "unsafe_entry",
    }
    assert str(receipts.parent) not in json.dumps(result)


def test_unsafe_directory_components(receipts):
    link = receipts.parent / "alias"
    link.symlink_to(receipts, target_is_directory=True)
    for path in (link, link / "absent", receipts / ".." / receipts.name):
        result = load(path)
        assert result["rows"] == []
        assert result["rejected"] == [{"receipt_file": path.name, "reason": "unsafe_directory"}]
        assert str(receipts.parent) not in json.dumps(result)


def test_required_subcheck_cannot_disappear(receipts):
    emit_pair(receipts)
    file = receipts / "pair.json"
    verdict = json.loads(file.read_bytes())
    del verdict["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["subchecks"]["sec_acceptance"]
    file.write_text(json.dumps(verdict))
    assert load(receipts) == refused("pair.json", "invalid_subchecks")


def test_unsafe_display_name(receipts):
    (receipts / "C:\\outside.json").write_bytes(b"{")
    result = load(receipts)
    assert result == refused("[redacted]", "unsafe_entry")


def test_store_bound_and_broker_guard(receipts, monkeypatch):
    emit_pair(receipts)
    monkeypatch.setenv("MAC_BROKER_PORTS", "1")
    assert load(receipts) == refused("receipts", "mac_broker_ports_guard_failed")
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    for i in range(256):
        (receipts / f"{i}.json").touch()
    assert load(receipts)["rejected"] == [{"receipt_file": "receipts", "reason": "too_many_files"}]


def test_workbench_read_only_states(receipts, monkeypatch):
    def offline(*args, **kwargs):
        pytest.fail("The receipt view attempted a network connection")

    monkeypatch.setattr(socket.socket, "connect", offline)
    monkeypatch.setattr(socket, "getaddrinfo", offline)

    def view():
        outputs, _ = app.run()
        return next(
            output.text for output in outputs if output and "Backtest Receipts" in output.text
        )

    empty = view()
    assert "Verified Backtest Receipts (ADR-0011)" in empty and "paired" in empty
    assert "trusted local writer" in empty and "cell roster" in empty
    assert "<marimo-callout" in empty and "<marimo-table" not in empty
    expected = emit_pair(receipts)
    (receipts / "invalid.json").write_text("{")
    mixed = view()
    assert "<marimo-table" in mixed and "pair.json" in mixed
    assert expected["holdout_manifest_sha256"] in mixed
    assert "<marimo-callout" in mixed and "invalid.json" in mixed and "invalid_json" in mixed
    assert "ignition_long_1m" not in mixed and str(receipts.parent) not in mixed
    (receipts / "pair.json").unlink()
    emit_pair(receipts, holdout_fault="pbo")
    declined = view()
    assert "<marimo-table" in declined and "REJECTED" in declined


@pytest.mark.parametrize(
    ("net_floor", "forged_holdout_floor"),
    [(0.0, -1.0), (0.0, -0.01), (3.0, 2.0)],
)
def test_all_failed_holdout_cannot_forge_subfloor_threshold(
    receipts, net_floor, forged_holdout_floor
):
    expected = emit_pair(
        receipts,
        holdout_fault="lineage",
        config={"min_mean_bps_2x": net_floor, "holdout_min_mean_bps_2x": max(0.0, net_floor)},
    )
    assert expected["overall_status"] == "REJECTED"
    assert load(receipts) == {"rows": [expected], "rejected": [], "status": "OK"}
    file = receipts / "pair.json"
    verdict = json.loads(file.read_bytes())
    assert all(cell["holdout"]["status"] == "FAIL" for cell in verdict["cells"])
    for cell in verdict["cells"]:
        cell["holdout"]["effective_threshold"] = forged_holdout_floor
    file.write_text(json.dumps(verdict))
    assert load(receipts) == refused("pair.json", "inconsistent_holdout_floors")
