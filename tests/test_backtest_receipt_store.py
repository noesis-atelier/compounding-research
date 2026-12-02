"""Offline receipt admission and the native Marimo view use the real paired S3 wire format."""

import hashlib
import json
import os
import socket

import pytest
from notebooks.convergence_workbench import app
from scripts.verify_backtest_manifest import main as verify
from tests.test_manifest_verifier import _valid_holdout_manifest, _valid_long_manifest


@pytest.fixture
def receipts(tmp_path, monkeypatch):
    monkeypatch.setenv("MAC_BROKER_PORTS", "0")
    directory = tmp_path / "receipts"
    directory.mkdir()
    monkeypatch.setenv("COMPOUNDING_RECEIPTS_DIR", str(directory))
    return directory


def emit_pair(directory, *, fail_fit=False):
    fit = _valid_long_manifest(include_holdout=False)
    if fail_fit:
        fit["cells"][0]["2x"]["pbo"] = 0.99
    fit_path = directory.parent / "fit.json"
    fit_path.write_text(json.dumps(fit))
    fit_sha = hashlib.sha256(fit_path.read_bytes()).hexdigest()
    hold_path = directory.parent / "holdout.json"
    hold_path.write_text(json.dumps(_valid_holdout_manifest(fit_sha)))
    hold_sha = hashlib.sha256(hold_path.read_bytes()).hexdigest()
    cfg = directory.parent / "config.json"
    cfg.write_text(json.dumps({"expected_reconciled_trials": 176}))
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
    ) == int(fail_fit)
    return {
        "receipt_file": receipt.name,
        "fit_manifest_sha256": fit_sha,
        "holdout_manifest_sha256": hold_sha,
        "prereg_sha256": fit["prereg_sha256"],
        "paired_verified": True,
        "paired_holdout_verified": True,
        "paired_admission_passed": not fail_fit,
        "export_eligible": False,
        "admitted_cells": 1 if fail_fit else 2,
        "total_cells": 2,
        "overall_status": "NOT_ADMITTED" if fail_fit else "ADMITTED",
        "ratchet_decision": "NOT_EVALUATED",
    }


def load(directory=None):
    from scripts.backtest_receipt_store import load_verified_receipts

    return load_verified_receipts(directory)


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
    ("path", "value"),
    [
        (("schema_version",), "future"),
        (("manifest_sha256",), "a" * 63),
        (("holdout_manifest_sha256",), "Z" * 64),
        (("prereg_sha256",), None),
        (("window",), "FIT"),
        (("cells",), []),
        (("paired_verified",), False),
        (("paired_holdout_verified",), False),
        (("export_eligible",), True),
        (("fit_keep_verified",), True),
        (("paired_admission_passed",), 1),
        (("overall_admitted",), False),
        (("ineligibility_reasons",), ["synthetic_manifest"]),
        (("export_block_reasons",), []),
        (("cells", 0, "holdout", "paired_verified"), False),
        (("cells", 0, "holdout", "holdout_manifest_sha256"), "e" * 64),
        (("cells", 0, "holdout", "pair_errors"), ["holdout_cell_not_admitted"]),
        (("cells", 0, "holdout", "holdout_gates"), {}),
        (("cells", 0, "holdout", "holdout_gates", "mac_broker_ports_zero", "status"), "FAIL"),
        (("cells", 0, "gates", "mac_broker_ports_zero", "status"), "DISCARD_INSUFFICIENT_EVIDENCE"),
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
        ),
        (("cells", 0, "gates", "mac_broker_ports_zero", "gate_id"), "other"),
        (("cells", 0, "early_entry", "status"), "FAIL"),
        (("cells", 0, "ratchet_scores"), None),
        (("cells", 0, "ratchet_scores", "candidate_score"), -1),
        (("cells", 0, "stress_regimes", "status"), "PASS"),
        (("cells", 0, "cell_admitted"), False),
        (("cells", 0, "trades"), ["untrusted-data"]),
        (("cells", 0, "export_eligible"), True),
    ],
)
def test_tampered_pair(receipts, path, value):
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
    assert [r["receipt_file"] for r in result["rejected"]] == [file.name]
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
        assert result["rejected"]
        assert str(receipts.parent) not in json.dumps(result)


def test_required_subcheck_cannot_disappear(receipts):
    emit_pair(receipts)
    file = receipts / "pair.json"
    verdict = json.loads(file.read_bytes())
    del verdict["cells"][0]["gates"]["pit_causal_wall_2026_10_15"]["subchecks"]["sec_acceptance"]
    file.write_text(json.dumps(verdict))
    assert load(receipts)["rows"] == []


def test_unsafe_display_name(receipts):
    (receipts / "C:\\outside.json").write_bytes(b"{")
    result = load(receipts)
    assert result["rejected"] and "outside" not in json.dumps(result)


def test_store_bound_and_broker_guard(receipts, monkeypatch):
    emit_pair(receipts)
    monkeypatch.setenv("MAC_BROKER_PORTS", "1")
    assert load(receipts)["rows"] == []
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
    assert "<marimo-callout" in empty and "<marimo-table" not in empty
    expected = emit_pair(receipts)
    (receipts / "invalid.json").write_text("{")
    mixed = view()
    assert "<marimo-table" in mixed and "pair.json" in mixed
    assert expected["holdout_manifest_sha256"] in mixed
    assert "<marimo-callout" in mixed and "invalid.json" in mixed and "invalid_json" in mixed
    assert "ignition_long_1m" not in mixed and str(receipts.parent) not in mixed
