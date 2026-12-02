"""Fail-closed Git ratchet decision logic, dual persistent memory ledger, and Monty sandbox."""

from __future__ import annotations

import errno
import hmac
import json
import math
import os
import re
import socket
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pydantic_monty

import sota_convergence.contracts as sc
from sota_convergence.manifest import load_sealed_prereg_sha256
from sota_convergence.tracks import TRACK_REGISTRY

DEFAULT_MONTY_LIMITS: pydantic_monty.ResourceLimits = {
    "max_feed_duration_secs": 2.0,
    "max_turn_duration_secs": 2.0,
    "max_memory": 64 * 1024 * 1024,
    "max_recursion_depth": 128,
}
_BROKER_PORTS = (4000 + 1, 4000 + 2, 7490 + 6, 7490 + 7, 8790 + 6, 8790 + 8)
_IPV6_UNAVAIL = frozenset((errno.EAFNOSUPPORT, errno.EADDRNOTAVAIL))
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_TRADING = sc.ConvergenceTrack.TRADING
_TRADING_VERIFIER_MSG = "TRADING promotion requires ADR-0011 manifest verifier."


def _is_finite_real(v: Any) -> bool:
    return isinstance(v, int | float) and not isinstance(v, bool) and math.isfinite(v)


def _probe_closed(family: socket.AddressFamily, addr: tuple[Any, ...]) -> bool:
    try:
        with socket.socket(family, socket.SOCK_STREAM) as sock:
            sock.settimeout(0.1)
            rc = sock.connect_ex(addr)
    except OSError as exc:
        return family == socket.AF_INET6 and exc.errno in _IPV6_UNAVAIL
    return rc == errno.ECONNREFUSED or (family == socket.AF_INET6 and rc in _IPV6_UNAVAIL)


def broker_ports_clear() -> bool:
    """Fail-closed check: MAC_BROKER_PORTS==0 and zero IPv4/IPv6 broker listeners."""
    if os.environ.get("MAC_BROKER_PORTS", "0").strip() != "0":
        return False
    return all(
        _probe_closed(socket.AF_INET, ("127.0.0.1", port))
        and _probe_closed(socket.AF_INET6, ("::1", port, 0, 0))
        for port in _BROKER_PORTS
    )


def _validate_trading_receipt(
    r: Any, pin: str | None = None, b: float | None = None, c: float | None = None, mi: float = 0.0
) -> tuple[str, str] | None:
    if r is None:
        return ("adr0011_manifest_verifier_required", _TRADING_VERIFIER_MSG)
    if not isinstance(r, sc.VerifiedPairedReceipt) or r._token is not sc._RECEIPT_TOKEN:
        return ("unverified_paired_receipt", "TRADING requires S4-minted VerifiedPairedReceipt.")
    if os.environ.get("MAC_BROKER_PORTS") != "0" or not broker_ports_clear():
        return ("mac_broker_ports_zero:FAIL", "MAC_BROKER_PORTS=0 and clear broker ports required.")
    ok_a = r.prereg_enforced and r.paired_verified and r.paired_holdout_verified
    ok_b = (
        r.paired_admission_passed
        and 0 < r.admitted_cells <= r.total_cells
        and r.fit_manifest_sha256 != r.holdout_manifest_sha256
    )
    if not (ok_a and ok_b and not r.export_eligible):
        return ("paired_receipt_not_admitted", "Paired receipt did not pass S4 admission.")
    sealed = load_sealed_prereg_sha256()
    if not isinstance(sealed, str) or not _HEX64_RE.fullmatch(sealed):
        return ("invalid_prereg_sha256_pin", "Missing or invalid sealed prereg_sha256.")
    if pin is not None and (not isinstance(pin, str) or not hmac.compare_digest(pin, sealed)):
        return ("prereg_sha256_mismatch", "Caller prereg_sha256 mismatches sealed manifest.")
    if not hmac.compare_digest(r.prereg_sha256, sealed):
        return ("prereg_sha256_mismatch", "Receipt prereg_sha256 mismatches sealed prereg.")
    rb, rc = r.baseline_score, r.candidate_score
    if not (_is_finite_real(rb) and _is_finite_real(rc)) or rc <= max(0.0, rb) or rc <= rb + mi:
        return ("invalid_paired_ratchet_scores", "Paired receipt scores failed improvement.")
    if (b is not None and rb != b) or (c is not None and rc != c):
        return ("ratchet_score_mismatch", "Caller scores disagree with verified receipt.")
    return None


def evaluate_ratchet(
    *,
    candidate_id: str,
    track_name: str,
    trial_number: int,
    baseline_score: float,
    candidate_score: float,
    verdicts: Sequence[sc.GateVerdict],
    min_improvement: float = 0.0,
    escalate_hitl_above: float | None = None,
    paired_receipt: sc.VerifiedPairedReceipt | None = None,
    expected_prereg_sha256: str | None = None,
) -> sc.RatchetOutcome:
    """Apply fail-closed Karpathy/GEPA ratchet rules against immutable oracle verdicts."""
    tr, rev = sc.ConvergenceTrack(track_name), sc.RatchetAction.REVERT
    base: dict[str, Any] = {"candidate_id": candidate_id, "track": tr, "trial_number": trial_number}
    base |= {"baseline_score": baseline_score, "candidate_score": candidate_score}

    def _out(act: sc.RatchetAction, gates: tuple[str, ...], reason: str) -> sc.RatchetOutcome:
        return sc.RatchetOutcome(**base, action=act, failed_gates=gates, reason=reason)

    vals = (baseline_score, candidate_score, min_improvement, escalate_hitl_above)
    if isinstance(trial_number, bool) or trial_number < 1:
        return _out(rev, ("invalid_trial_number",), "trial_number must be >= 1.")
    if not all(_is_finite_real(v) for v in vals if v is not None):
        return _out(rev, ("non_finite_score",), "Scores must be finite reals.")
    if min_improvement < 0:
        return _out(rev, ("invalid_min_improvement",), "min_improvement >= 0.")
    if not verdicts:
        return _out(rev, ("empty_verdicts",), f"{tr.value} requires oracle verdicts.")
    missing = sorted(set(TRACK_REGISTRY[tr].mandatory_gates) - {v.gate_id for v in verdicts})
    failed = [f"missing_mandatory_gates:{g}" for g in missing] + [
        f"{v.gate_id}:mutable_oracle" if not v.immutable_oracle else f"{v.gate_id}:{v.status.value}"
        for v in verdicts
        if not v.immutable_oracle or v.status != sc.GateStatus.PASS
    ]
    if failed:
        msg = f"missing_mandatory_gates: {', '.join(missing)}" if missing else "Oracle gate failed."
        return _out(rev, tuple(failed), msg)
    if candidate_score <= baseline_score + min_improvement:
        msg = f"Candidate {candidate_score:.6g} <= {baseline_score:.6g} + {min_improvement:.6g}."
        return _out(rev, ("no_strict_improvement",), msg)
    p, b, c, mi = expected_prereg_sha256, baseline_score, candidate_score, min_improvement
    if tr == _TRADING and (err := _validate_trading_receipt(paired_receipt, p, b, c, mi)):
        return _out(rev, (err[0],), err[1])
    if escalate_hitl_above is not None and candidate_score >= escalate_hitl_above:
        return _out(sc.RatchetAction.ESCALATE_HITL, (), f"Crossed HITL {escalate_hitl_above:.6g}.")
    return _out(sc.RatchetAction.KEEP, (), f"Passed all {len(verdicts)} immutable oracle gates.")


class DualMemoryLedger:
    """Append-only JSONL persistence for ideation and experimentation memory (XERJ-ready)."""

    def __init__(self, memory_dir: Path) -> None:
        self.memory_dir = memory_dir

    def path_for(self, kind: sc.MemoryKind) -> Path:
        return self.memory_dir / f"{kind.value.lower()}.jsonl"

    def append(
        self,
        record: sc.MemoryRecord,
        *,
        paired_receipt: sc.VerifiedPairedReceipt | None = None,
        expected_prereg_sha256: str | None = None,
    ) -> Path:
        if record.track == _TRADING and record.outcome != sc.RatchetAction.REVERT:
            if err := _validate_trading_receipt(paired_receipt, expected_prereg_sha256):
                raise ValueError(f"{_TRADING_VERIFIER_MSG} ({err[0]})")
            assert paired_receipt is not None  # noqa: S101
            if record.provenance != paired_receipt.provenance_dict():
                raise ValueError(f"{_TRADING_VERIFIER_MSG} (provenance_mismatch)")
        self.memory_dir.mkdir(parents=True, exist_ok=True)
        target = self.path_for(record.kind)
        with target.open("a", encoding="utf-8") as handle:
            handle.write(record.model_dump_json() + "\n")
        return target

    def load(self, kind: sc.MemoryKind | None = None) -> list[sc.MemoryRecord]:
        kinds = (kind,) if kind is not None else tuple(sc.MemoryKind)
        return [
            sc.MemoryRecord.model_validate(json.loads(line))
            for k in kinds
            if (p := self.path_for(k)).exists()
            for raw in p.read_text("utf-8").splitlines()
            if (line := raw.strip())
        ]

    def has_prior_failure_fingerprint(self, tags: Sequence[str]) -> bool:
        """Detect exact tag-set overlap with prior reverted experiments (anti-crowding)."""
        q = frozenset(t.strip().lower() for t in tags if t.strip())
        return bool(q) and any(
            rec.outcome == sc.RatchetAction.REVERT
            and q == frozenset(t.strip().lower() for t in rec.fingerprint_tags if t.strip())
            for rec in self.load(sc.MemoryKind.EXPERIMENTATION)
        )


def run_monty_sandbox(
    code: str,
    inputs: dict[str, Any] | None = None,
    *,
    limits: pydantic_monty.ResourceLimits | None = None,
) -> Any:
    """Execute untrusted Python expressions inside pydantic-monty's isolated Rust sandbox."""
    cfg = DEFAULT_MONTY_LIMITS if limits is None else {**DEFAULT_MONTY_LIMITS, **limits}
    with pydantic_monty.Monty() as monty, monty.checkout(limits=cfg) as session:
        return session.feed_run(code, inputs=inputs)
