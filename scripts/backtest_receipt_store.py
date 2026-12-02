"""Read offline S3 paired advisory verdicts and expose only their aggregate outcomes."""

import os
import stat
from contextlib import ExitStack
from itertools import islice
from pathlib import Path
from typing import Any

from pydantic import ValidationError
from scripts import backtest_manifest_io as io
from scripts import backtest_manifest_types as tm
from scripts.backtest_manifest_schema import PairedVerdict

from sota_convergence.contracts import ConvergenceTrack
from sota_convergence.tracks import TRACK_REGISTRY

_GATES = set(TRACK_REGISTRY[ConvergenceTrack.TRADING].mandatory_gates)
_CHECKS = {
    "pit_causal_wall_2026_10_15": "prewall_bounds bar_close finra_t1_lag sec_acceptance",
    "hftbacktest_1x_2x_cost_parity": "raw_gate1 l1_coverage cost_tier_parity net_expectancy_2x",
    "cpcv_min_16_samples": "cpcv_structure oos_paths oos_p05 samples embargo",
    "dsr_pbo_mintrl_true_trial_n": "n_trials_cumulative dsr pbo min_trl sr_trials_std",
    "hansen_spa_and_newey_west_hac": "joint_spa newey_west_hac doubleml mapie",
    "decimal_rule612_and_drawdown_invariants": "rule612_stop drawdown_fuse quantized",
    "mac_broker_ports_zero": "local_and_manifest_ports",
}
_BLOCK = "fit_keep_not_verified_in_s3_advisory_mode"
_LIMIT = 5 * 1024**2
_MAX_FILES = 256
_DEFAULT = Path(__file__).resolve().parents[1] / "artifacts/backtest_receipts"


class _Refusal(ValueError):
    """Only fixed refusal codes may cross the receipt store boundary."""


def _gates_pass(gates: dict[str, tm.GateResult], direction: str) -> bool:
    if gates.keys() != _GATES or gates.keys() != _CHECKS.keys():
        raise _Refusal("invalid_gates")
    for name, gate in gates.items():
        required = set(_CHECKS[name].split())
        if name == "hftbacktest_1x_2x_cost_parity" and direction != "LONG":
            required.add("short_borrow")
        if not required <= gate.subchecks.keys() or gate.gate_id != name:
            raise _Refusal("invalid_subchecks")
        subchecks = {s.status for s in gate.subchecks.values()}
        if gate.status == "PASS" and (required != gate.subchecks.keys() or subchecks != {"PASS"}):
            raise _Refusal("inconsistent_gate")
    return all(g.status == "PASS" for g in gates.values())


def _summarize(payload: dict[str, Any], name: str) -> dict[str, Any]:
    if payload.get("window") != "FIT+HOLDOUT":
        raise _Refusal("not_paired_verdict")
    io.reject_raw_market_rows(payload)
    v = PairedVerdict.model_validate(payload)
    if not v.advisory_only or v.export_eligible or v.fit_keep_verified:
        raise _Refusal("invalid_advisory")
    if not v.paired_holdout_verified or not v.holdout_overall_admitted:
        raise _Refusal("holdout_unverified")
    ids = {c.cell_id for c in v.cells}
    if v.manifest_sha256 == v.holdout_manifest_sha256 or len(ids) != len(v.cells):
        raise _Refusal("invalid_pair")
    for c in v.cells:
        h = c.holdout
        fit_pass = _gates_pass(c.gates, c.direction)
        if not (
            h.paired_verified
            and h.disjoint_prewall
            and h.status == "PASS"
            and not h.pair_errors
            and h.holdout_manifest_sha256 == v.holdout_manifest_sha256
            and h.holdout_gates
            and _gates_pass(h.holdout_gates, c.direction)
            and c.gates["pit_causal_wall_2026_10_15"].status == "PASS"
        ):
            raise _Refusal("invalid_holdout")
        stress = c.stress_regimes
        if c.cell_admitted and (
            not fit_pass
            or c.unknown_producer_gates
            or v.ineligibility_reasons
            or c.early_entry.status == "FAIL"
            or c.vol_gating_ablation.status == "FAIL"
            or stress.status not in ("PASS", "UNAVAILABLE_NO_FIT_VINTAGE")
        ):
            raise _Refusal("invalid_fit_admission")
        if stress.status != "FAIL" and stress.judged != (stress.status == "PASS"):
            raise _Refusal("invalid_stress")
        passed = c.cell_admitted and c.early_entry.status == "PASS"
        scores = c.ratchet_scores
        bad_scores = scores and scores.candidate_score <= max(0, scores.baseline_score)
        if (scores is not None) != passed or bad_scores:
            raise _Refusal("invalid_ratchet_scores")
        if c.paired_admission_passed != passed or c.export_eligible or c.fit_keep_verified:
            raise _Refusal("invalid_cell_admission")
    admitted = sum(c.paired_admission_passed for c in v.cells)
    fit_admitted = all(c.cell_admitted for c in v.cells)
    passed = admitted == len(v.cells)
    blocks = [_BLOCK] if passed else ["cell_paired_admission_failed", _BLOCK]
    if not (v.overall_admitted == v.fit_overall_admitted == fit_admitted):
        raise _Refusal("invalid_fit_admission")
    if v.paired_admission_passed != passed or v.export_block_reasons != blocks:
        raise _Refusal("invalid_pair_admission")
    return {
        "receipt_file": name,
        "fit_manifest_sha256": v.manifest_sha256,
        "holdout_manifest_sha256": v.holdout_manifest_sha256,
        "prereg_sha256": v.prereg_sha256,
        "paired_verified": True,
        "paired_holdout_verified": v.paired_holdout_verified,
        "paired_admission_passed": passed,
        "export_eligible": v.export_eligible,
        "admitted_cells": admitted,
        "total_cells": len(v.cells),
        "overall_status": "ADMITTED" if passed else "NOT_ADMITTED",
        "ratchet_decision": "NOT_EVALUATED",
    }


def _label(name: str) -> str:
    safe = name.isprintable() and "\\" not in name and not name.startswith(".")
    return name if safe else "[redacted]"


def _read(fd: int, entry: os.DirEntry[str]) -> dict[str, Any]:
    safe = _label(entry.name) == entry.name and entry.name.endswith(".json")
    if not safe or not entry.is_file(follow_symlinks=False):
        raise _Refusal("unsafe_entry")
    io.require_mac_broker_ports_zero()
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(entry.name, flags, dir_fd=fd), "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode):
            raise _Refusal("unsafe_entry")
        if info.st_size > _LIMIT or len(raw := stream.read(_LIMIT + 1)) > _LIMIT:
            raise _Refusal("too_large")
    try:
        payload = io.parse_strict_json_object(raw)
    except (tm.ManifestRejectionError, RecursionError) as exc:
        raise _Refusal("invalid_json") from exc
    return _summarize(payload, entry.name)


def load_verified_receipts(receipts_dir: Path | None = None) -> dict[str, Any]:
    """List up to 256 flat JSON receipts. Missing directories are an honest empty state."""
    root = receipts_dir or Path(os.getenv("COMPOUNDING_RECEIPTS_DIR") or _DEFAULT)
    rows, rejected = [], []
    try:
        if ".." in root.parts or any(p.casefold().startswith(".env") for p in root.parts):
            raise _Refusal("unsafe_directory")
        path = root.absolute()
        parts = path.parts[1:]
        if len(parts) > 1 and io._is_darwin_root_private_link(Path(path.anchor) / parts[0]):
            parts = ("private", *parts)
        with ExitStack() as stack:
            flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
            fd = os.open(path.anchor, flags)
            stack.callback(os.close, fd)
            for part in parts:
                fd = os.open(part, flags, dir_fd=fd)
                stack.callback(os.close, fd)
            with os.scandir(fd) as entries:
                batch = list(islice(entries, _MAX_FILES + 1))
            if len(batch) > _MAX_FILES:
                raise _Refusal("too_many_files")
            for entry in sorted(batch, key=lambda e: e.name):
                try:
                    rows.append(_read(fd, entry))
                except (_Refusal, OSError, ValidationError, tm.ManifestRejectionError) as exc:
                    reason = str(exc) if isinstance(exc, _Refusal) else "invalid_receipt"
                    rejected.append({"receipt_file": _label(entry.name), "reason": reason})
    except FileNotFoundError:
        pass
    except (OSError, _Refusal) as exc:
        reason = str(exc) if isinstance(exc, _Refusal) else "unsafe_directory"
        rejected.append({"receipt_file": _label(root.name), "reason": reason})
    status = ("OK" if rows else "EMPTY") if not rejected else ("PARTIAL" if rows else "REJECTED")
    return {"status": status, "rows": rows, "rejected": rejected}
