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

__all__ = ["load_verified_receipts", "validate_paired_verdict"]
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
_EE_KEYS = frozenset(("early_oos_mean_bps_2x", "control_mean_bps_2x"))
_LIMIT, _MAX_FILES = 5 * 1024**2, 256
_DEFAULT = Path(__file__).resolve().parents[1] / "artifacts/backtest_receipts"
_Meta = tuple[bool, str, tuple[float, float] | None]
_Row = tuple[dict[str, Any], _Meta]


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


def _summarize(payload: dict[str, Any], name: str) -> _Row:
    if payload.get("window") != "FIT+HOLDOUT":
        raise _Refusal("not_paired_verdict")
    io.reject_raw_market_rows(payload)
    v = PairedVerdict.model_validate(payload)
    if not v.advisory_only or v.export_eligible or v.fit_keep_verified:
        raise _Refusal("invalid_advisory")
    ids = {c.cell_id for c in v.cells}
    if v.manifest_sha256 == v.holdout_manifest_sha256 or len(ids) != len(v.cells):
        raise _Refusal("invalid_pair")
    latest_fit, earliest_h, net_floors = 0, None, set[float | None]()
    cost_g, pit = "hftbacktest_1x_2x_cost_parity", "pit_causal_wall_2026_10_15"
    for c in v.cells:
        h, hg = c.holdout, c.holdout.holdout_gates
        fit_pass = _gates_pass(c.gates, c.direction)
        net_floors.add(c.gates[cost_g].subchecks["net_expectancy_2x"].effective_threshold)
        trials = c.gates["dsr_pbo_mintrl_true_trial_n"].subchecks["n_trials_cumulative"]
        if trials.observed != v.n_trials_cumulative or (
            trials.status == "PASS" and v.n_trials_cumulative < len(ids)
        ):
            raise _Refusal("invalid_trials")
        if any(
            not valid_pass_measurement(k, getattr(c, k))
            for k in ("early_entry", "vol_gating_ablation", "holdout")
        ):
            raise _Refusal("invalid_pass_measurement")
        direction = None if "holdout_cell_identity_mismatch" in h.pair_errors else c.direction
        hold_pass = hg is not None and _gates_pass(hg, direction)
        if (fit_obs := c.gates[pit].subchecks["prewall_bounds"].observed) is not None:
            latest_fit = max(latest_fit, fit_obs)
        pit_ok = c.gates[pit].status == "PASS" and hg is not None and hg[pit].status == "PASS"
        if (
            h.holdout_manifest_sha256 != v.holdout_manifest_sha256
            or h.status != ("PASS" if h.paired_verified else "FAIL")
            or h.paired_verified != (h.disjoint_prewall and not h.pair_errors)
            or (h.disjoint_prewall and not pit_ok)
            or (h.paired_verified and not hold_pass)
            or (hg is not None) == ("missing_cell_in_holdout_manifest" in h.pair_errors)
            or (hg is not None and not hold_pass and v.holdout_overall_admitted)
        ):
            raise _Refusal("invalid_holdout")
        if hg is not None:
            ht = hg["dsr_pbo_mintrl_true_trial_n"].subchecks["n_trials_cumulative"]
            if trials.status == ht.status == "PASS" and trials.observed != ht.observed:
                raise _Refusal("inconsistent_trial_counts")
            if h.disjoint_prewall:
                h_max, h_min = hg[pit].subchecks["prewall_bounds"].observed, h.observed_min_ts_ns
                if h_min is None or h_max is None:
                    raise _Refusal("invalid_holdout")
                if h_min > h_max:
                    raise _Refusal("overlapping_windows")
                earliest_h = h_min if earliest_h is None else min(earliest_h, h_min)
            net = hg[cost_g].subchecks["net_expectancy_2x"]
            net_floors.add(net.effective_threshold)
            if h.status == "PASS" and not valid_holdout_expectancy(h, net):
                raise _Refusal("inconsistent_holdout_expectancy")
        st = c.stress_regimes
        if c.cell_admitted and (
            not fit_pass
            or c.unknown_producer_gates
            or (v.ineligibility_reasons and "holdout_manifest_ineligible" not in h.pair_errors)
            or c.early_entry.status == "FAIL"
            or c.vol_gating_ablation.status == "FAIL"
            or st.status not in ("PASS", "UNAVAILABLE_NO_FIT_VINTAGE")
        ):
            raise _Refusal("invalid_fit_admission")
        if st.status != "FAIL" and st.judged != (st.status == "PASS"):
            raise _Refusal("invalid_stress")
        ee, sc = c.early_entry, c.ratchet_scores
        nf_c = c.gates[cost_g].subchecks["net_expectancy_2x"].effective_threshold
        min_e = max(0.0, float(nf_c)) if nf_c is not None else 0.0
        ee_m, ee_b = ee.early_oos_mean_bps_2x, ee.control_mean_bps_2x
        bind_ee = v.prereg_enforced or bool(_EE_KEYS & ee.model_fields_set)
        bad_ee = bind_ee and (ee_m is None or ee_b is None or ee_m <= max(min_e, ee_b))
        if ee.status == "PASS" and bad_ee:
            raise _Refusal("invalid_ratchet_scores")
        ok_f = c.cell_admitted and ee.status == "PASS"
        bad_sc = sc is not None and (
            sc.candidate_score <= max(min_e, sc.baseline_score)
            or (bind_ee and (sc.candidate_score != ee_m or sc.baseline_score != ee_b))
        )
        if (sc is not None) != ok_f or bad_sc:
            raise _Refusal("invalid_ratchet_scores")
        if (
            c.paired_admission_passed != (ok_f and h.paired_verified)
            or c.export_eligible
            or c.fit_keep_verified
        ):
            raise _Refusal("invalid_cell_admission")
    if len(net_floors) != 1 or (net_floor := next(iter(net_floors))) is None:
        raise _Refusal("inconsistent_net_expectancy_floors")
    h_floors = {c.holdout.effective_threshold for c in v.cells}
    if len(h_floors) != 1 or (hf := next(iter(h_floors))) is None or hf < max(0.0, net_floor):
        raise _Refusal("inconsistent_holdout_floors")
    if earliest_h is not None and earliest_h <= latest_fit:
        raise _Refusal("overlapping_windows")
    admitted = sum(c.paired_admission_passed for c in v.cells)
    fit_ok = all(c.cell_admitted for c in v.cells)
    pair_ok = all(c.holdout.paired_verified for c in v.cells)
    overall = pair_ok and fit_ok and v.holdout_overall_admitted
    passed = overall and admitted == len(v.cells)
    if v.fit_overall_admitted != fit_ok:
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
    rs = [c.ratchet_scores for c in v.cells if c.paired_admission_passed and c.ratchet_scores]
    n_ok = admitted if passed and admitted > 0 and len(rs) == admitted else 0
    sp = (
        (sum(s.baseline_score for s in rs) / n_ok, sum(s.candidate_score for s in rs) / n_ok)
        if n_ok
        else None
    )
    row: dict[str, Any] = {"receipt_file": name, "fit_manifest_sha256": v.manifest_sha256}
    row |= {"holdout_manifest_sha256": v.holdout_manifest_sha256, "prereg_sha256": v.prereg_sha256}
    row |= {"paired_verified": pair_ok, "paired_holdout_verified": v.paired_holdout_verified}
    row |= {"paired_admission_passed": passed, "export_eligible": v.export_eligible}
    row |= {"admitted_cells": admitted, "total_cells": len(v.cells)}
    row |= {
        "overall_status": "ADMITTED" if passed else "REJECTED",
        "ratchet_decision": "NOT_EVALUATED",
    }
    return row, (v.prereg_enforced, v.study_id, sp)


def _label(name: str) -> str:
    safe = name and name.isprintable() and "\\" not in name and not name.startswith(".")
    return name if safe else "[redacted]"


def _read(fd: int, entry: os.DirEntry[str]) -> _Row:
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


def _scan_receipts(
    receipts_dir: Path | None = None,
) -> tuple[str, list[dict[str, Any]], dict[str, _Meta], list[dict[str, str]]]:
    root = receipts_dir or Path(os.getenv("COMPOUNDING_RECEIPTS_DIR") or _DEFAULT)
    rows, meta, rejected, label = [], {}, [], _label(root.name)
    try:
        if os.getenv("MAC_BROKER_PORTS") != "0":
            raise _Refusal("mac_broker_ports_guard_failed")
        path = root.absolute()
        bad_env = any(p.casefold().startswith(".env") for p in path.parts)
        if not root.name or "\x00" in str(path) or bad_env:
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
                    row, info = _read(fd, entry)
                    rows.append(row)
                    meta[row["receipt_file"]] = info
                except (_Refusal, OSError, ValidationError, tm.ManifestRejectionError) as exc:
                    reason = str(exc) if isinstance(exc, _Refusal) else "invalid_receipt"
                    rejected.append({"receipt_file": _label(entry.name), "reason": reason})
    except FileNotFoundError:
        pass
    except (OSError, _Refusal) as exc:
        reason = str(exc) if isinstance(exc, _Refusal) else "unsafe_directory"
        rejected.append({"receipt_file": label, "reason": reason})
    status = ("OK" if rows else "EMPTY") if not rejected else ("PARTIAL" if rows else "REJECTED")
    return status, rows, meta, rejected


validate_paired_verdict = _summarize


def load_verified_receipts(receipts_dir: Path | None = None) -> dict[str, Any]:
    """List up to 256 flat JSON receipts. Missing directories are an honest empty state."""
    st, rows, _, rej = _scan_receipts(receipts_dir)
    return {"status": st, "rows": rows, "rejected": rej}
