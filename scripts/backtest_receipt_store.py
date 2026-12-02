"""Check the schema and internal consistency of paired S3 verdicts from a trusted local writer.

The reported digests and cell roster come from the unsigned verdict. This reader does not
re-hash source manifests. ADR-0011 defers cryptographic signing.
"""

import os
import stat
from collections.abc import Generator
from contextlib import contextmanager
from itertools import islice
from pathlib import Path
from typing import Any

from pydantic import ValidationError
from scripts import backtest_manifest_io as io
from scripts import backtest_manifest_types as tm
from scripts.backtest_manifest_eval import valid_holdout_expectancy, valid_pass_measurement
from scripts.backtest_manifest_schema import PairedVerdict

from sota_convergence.contracts import ConvergenceTrack
from sota_convergence.tracks import TRACK_REGISTRY

_GATES = set(TRACK_REGISTRY[ConvergenceTrack.TRADING].mandatory_gates)
_CHECKS = {
    # The first subcheck supplies the measurements in each passing S3 gate summary.
    "pit_causal_wall_2026_10_15": "prewall_bounds bar_close finra_t1_lag sec_acceptance",
    "hftbacktest_1x_2x_cost_parity": "cost_tier_parity l1_coverage raw_gate1 net_expectancy_2x",
    "cpcv_min_16_samples": "samples cpcv_structure oos_paths oos_p05 embargo",
    "dsr_pbo_mintrl_true_trial_n": "dsr n_trials_cumulative pbo min_trl sr_trials_std",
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


def _gates_pass(gates: dict[str, tm.GateResult], direction: str | None) -> bool:
    if gates.keys() != _GATES or gates.keys() != _CHECKS.keys():
        raise _Refusal("invalid_gates")
    for name, gate in gates.items():
        fields = _CHECKS[name].split()
        required = set(fields)
        short = direction != "LONG" if direction is not None else "short_borrow" in gate.subchecks
        if name == "hftbacktest_1x_2x_cost_parity" and short:
            required.add("short_borrow")
        if not required <= gate.subchecks.keys() or gate.gate_id != name:
            raise _Refusal("invalid_subchecks")
        subchecks = {s.status for s in gate.subchecks.values()}
        if (gate.status == "FAIL") != ("FAIL" in subchecks):
            raise _Refusal("inconsistent_gate")
        if any(not valid_pass_measurement(k, s) for k, s in gate.subchecks.items()):
            raise _Refusal("invalid_pass_measurement")
        if gate.status == "PASS":
            primary = gate.subchecks[fields[0]]
            if fields[0] == "prewall_bounds" and not valid_pass_measurement(fields[0], gate):
                raise _Refusal("invalid_pass_measurement")
            if (
                required != gate.subchecks.keys()
                or subchecks != {"PASS"}
                or (gate.observed, gate.effective_threshold, gate.threshold_source)
                != (primary.observed, primary.effective_threshold, primary.threshold_source)
            ):
                raise _Refusal("inconsistent_gate")
    return all(g.status == "PASS" for g in gates.values())


def _summarize(payload: dict[str, Any], name: str) -> dict[str, Any]:
    if payload.get("window") != "FIT+HOLDOUT":
        raise _Refusal("not_paired_verdict")
    io.reject_raw_market_rows(payload)
    v = PairedVerdict.model_validate(payload)
    if not v.advisory_only or v.export_eligible or v.fit_keep_verified:
        raise _Refusal("invalid_advisory")
    ids = {c.cell_id for c in v.cells}
    if v.manifest_sha256 == v.holdout_manifest_sha256 or len(ids) != len(v.cells):
        raise _Refusal("invalid_pair")
    latest_fit = 0
    earliest_holdout_min: int | None = None
    net_floors: set[float | None] = set()
    cost_gate = "hftbacktest_1x_2x_cost_parity"
    for c in v.cells:
        h = c.holdout
        fit_pass = _gates_pass(c.gates, c.direction)
        net_floors.add(c.gates[cost_gate].subchecks["net_expectancy_2x"].effective_threshold)
        trials = c.gates["dsr_pbo_mintrl_true_trial_n"].subchecks["n_trials_cumulative"]
        if trials.observed != v.n_trials_cumulative or (
            trials.status == "PASS" and v.n_trials_cumulative < len(ids)
        ):
            raise _Refusal("invalid_trials")
        for key in ("early_entry", "vol_gating_ablation", "holdout"):
            if not valid_pass_measurement(key, getattr(c, key)):
                raise _Refusal("invalid_pass_measurement")
        direction = None if "holdout_cell_identity_mismatch" in h.pair_errors else c.direction
        has_hold = h.holdout_gates is not None
        hold_pass = h.holdout_gates is not None and _gates_pass(h.holdout_gates, direction)
        pit = "pit_causal_wall_2026_10_15"
        fit_bound = c.gates[pit].subchecks["prewall_bounds"]
        if fit_bound.observed is not None:
            latest_fit = max(latest_fit, fit_bound.observed)
        pit_ok = (
            c.gates[pit].status == "PASS"
            and h.holdout_gates is not None
            and h.holdout_gates[pit].status == "PASS"
        )
        if (
            h.holdout_manifest_sha256 != v.holdout_manifest_sha256
            or h.status != ("PASS" if h.paired_verified else "FAIL")
            or h.paired_verified != (h.disjoint_prewall and not h.pair_errors)
            or (h.disjoint_prewall and not pit_ok)
            or (h.paired_verified and not hold_pass)
            or has_hold == ("missing_cell_in_holdout_manifest" in h.pair_errors)
            or (has_hold and not hold_pass and v.holdout_overall_admitted)
        ):
            raise _Refusal("invalid_holdout")
        if h.holdout_gates is not None:
            hold_trials = h.holdout_gates["dsr_pbo_mintrl_true_trial_n"].subchecks[
                "n_trials_cumulative"
            ]
            if (
                trials.status == hold_trials.status == "PASS"
                and trials.observed != hold_trials.observed
            ):
                raise _Refusal("inconsistent_trial_counts")
            if h.disjoint_prewall:
                hold_max = h.holdout_gates[pit].subchecks["prewall_bounds"].observed
                hold_min = h.observed_min_ts_ns
                if hold_min is None or hold_max is None:
                    raise _Refusal("invalid_holdout")
                if hold_min > hold_max:
                    raise _Refusal("overlapping_windows")
                if earliest_holdout_min is None or hold_min < earliest_holdout_min:
                    earliest_holdout_min = hold_min
            net = h.holdout_gates[cost_gate].subchecks["net_expectancy_2x"]
            net_floors.add(net.effective_threshold)
            if h.status == "PASS" and not valid_holdout_expectancy(h, net):
                raise _Refusal("inconsistent_holdout_expectancy")
        stress = c.stress_regimes
        if c.cell_admitted and (
            not fit_pass
            or c.unknown_producer_gates
            or (v.ineligibility_reasons and "holdout_manifest_ineligible" not in h.pair_errors)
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
        cell_pass = passed and h.paired_verified
        if c.paired_admission_passed != cell_pass or c.export_eligible or c.fit_keep_verified:
            raise _Refusal("invalid_cell_admission")
    if len(net_floors) != 1 or None in net_floors:
        raise _Refusal("inconsistent_net_expectancy_floors")
    holdout_floors = {c.holdout.effective_threshold for c in v.cells}
    if len(holdout_floors) != 1 or None in holdout_floors:
        raise _Refusal("inconsistent_holdout_floors")
    if earliest_holdout_min is not None and earliest_holdout_min <= latest_fit:
        raise _Refusal("overlapping_windows")
    admitted = sum(c.paired_admission_passed for c in v.cells)
    fit_admitted = all(c.cell_admitted for c in v.cells)
    pair_ok = all(c.holdout.paired_verified for c in v.cells)
    overall = pair_ok and fit_admitted and v.holdout_overall_admitted
    passed = overall and admitted == len(v.cells)
    if v.fit_overall_admitted != fit_admitted:
        raise _Refusal("invalid_fit_admission")
    blocks = v.export_block_reasons
    if (
        pair_ok != v.paired_holdout_verified
        or (pair_ok and not v.holdout_overall_admitted)
        or v.overall_admitted != overall
        or v.paired_admission_passed != passed
        or blocks[-1:] != [_BLOCK]
        or (blocks == [_BLOCK]) != passed
    ):
        raise _Refusal("invalid_pair_admission")
    reasons = set(blocks[:-1])
    if reasons != {"cell_paired_admission_failed"} and any(
        not reasons.issubset(c.holdout.pair_errors) for c in v.cells
    ):
        raise _Refusal("invalid_pair_admission")
    return {
        "receipt_file": name,
        "fit_manifest_sha256": v.manifest_sha256,
        "holdout_manifest_sha256": v.holdout_manifest_sha256,
        "prereg_sha256": v.prereg_sha256,
        "paired_verified": pair_ok,
        "paired_holdout_verified": v.paired_holdout_verified,
        "paired_admission_passed": passed,
        "export_eligible": v.export_eligible,
        "admitted_cells": admitted,
        "total_cells": len(v.cells),
        "overall_status": "ADMITTED" if passed else "REJECTED",
        "ratchet_decision": "NOT_EVALUATED",
    }


def _label(name: str) -> str:
    safe = name and name.isprintable() and "\\" not in name and not name.startswith(".")
    return name if safe else "[redacted]"


def _read(fd: int, entry: os.DirEntry[str]) -> dict[str, Any]:
    safe = _label(entry.name) == entry.name and entry.name.endswith(".json")
    if not safe or not entry.is_file(follow_symlinks=False):
        raise _Refusal("unsafe_entry")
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


@contextmanager
def _directory(path: Path) -> Generator[int]:
    parts = path.parts[1:]
    if len(parts) > 1 and io.is_darwin_root_private_link(Path(path.anchor) / parts[0]):
        parts = ("private", *parts)
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open(path.anchor, flags)
    try:
        for part in parts:
            child = os.open(part, flags, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


def load_verified_receipts(receipts_dir: Path | None = None) -> dict[str, Any]:
    """List up to 256 flat JSON receipts. Missing directories are an honest empty state."""
    root = receipts_dir or Path(os.getenv("COMPOUNDING_RECEIPTS_DIR") or _DEFAULT)
    rows, rejected = [], []
    label = _label(root.name)
    try:
        if os.getenv("MAC_BROKER_PORTS") != "0":
            raise _Refusal("mac_broker_ports_guard_failed")
        path = root.absolute()
        if (
            not root.name
            or "\x00" in str(path)
            or any(p.casefold().startswith(".env") for p in path.parts)
        ):
            label = "[redacted]"
            raise _Refusal("unsafe_directory")
        if ".." in path.parts:
            raise _Refusal("unsafe_directory")
        with _directory(path) as fd:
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
        rejected.append({"receipt_file": label, "reason": reason})
    status = ("OK" if rows else "EMPTY") if not rejected else ("PARTIAL" if rows else "REJECTED")
    return {"status": status, "rows": rows, "rejected": rejected}
