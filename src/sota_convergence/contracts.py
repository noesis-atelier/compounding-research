"""Strongly typed contracts for the 7-plane, 3-track SOTA research convergence workflow."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import secrets
from datetime import UTC, datetime
from enum import StrEnum
from typing import Annotated, Any

from pydantic import BaseModel, ConfigDict, Field, PrivateAttr

_Str = Annotated[str, Field(min_length=1)]
_Hex64 = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
_Tup = Annotated[tuple[str, ...], Field(min_length=1)]
_PROV_KEYS = ("fit_manifest_sha256", "holdout_manifest_sha256", "prereg_sha256", "admitted_cells")
_RECEIPT_KEY = secrets.token_bytes(32)


def _rotate_receipt_key() -> None:
    global _RECEIPT_KEY
    _RECEIPT_KEY = secrets.token_bytes(32)


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_rotate_receipt_key)


class _Frozen(BaseModel):
    model_config = ConfigDict(frozen=True)


class ConvergencePlane(StrEnum):
    P1_EVOLUTIONARY_SEARCH = "P1_EVOLUTIONARY_SEARCH"
    P2_REFLECTIVE_OPTIMIZATION = "P2_REFLECTIVE_OPTIMIZATION"
    P3_WORLD_MODEL_MEMORY = "P3_WORLD_MODEL_MEMORY"
    P4_DOMAIN_DISCOVERY = "P4_DOMAIN_DISCOVERY"
    P5_EVAL_AND_SANDBOX = "P5_EVAL_AND_SANDBOX"
    P6_LINEAGE_AND_LEDGER = "P6_LINEAGE_AND_LEDGER"
    P7_FALSIFICATION_ORACLE = "P7_FALSIFICATION_ORACLE"


class ConvergenceTrack(StrEnum):
    TRADING = "TRADING"
    ARCHITECTURE_ADR = "ARCHITECTURE_ADR"
    GENERAL_RESEARCH = "GENERAL_RESEARCH"


class GateStatus(StrEnum):
    PASS = "PASS"  # noqa: S105
    FAIL = "FAIL"
    DISCARD_INSUFFICIENT_EVIDENCE = "DISCARD_INSUFFICIENT_EVIDENCE"


class RatchetAction(StrEnum):
    KEEP = "KEEP"
    REVERT = "REVERT"
    ESCALATE_HITL = "ESCALATE_HITL"


class MemoryKind(StrEnum):
    IDEATION = "IDEATION"
    EXPERIMENTATION = "EXPERIMENTATION"


class GateVerdict(_Frozen):
    gate_id: _Str
    status: GateStatus
    metric_name: _Str
    observed: float | None = None
    threshold: float | None = None
    notes: str = ""
    immutable_oracle: bool = True


class VerifiedPairedReceipt(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", strict=True, allow_inf_nan=False)
    _sig: bytes = PrivateAttr(default=b"")
    receipt_file: _Str
    fit_manifest_sha256: _Hex64
    holdout_manifest_sha256: _Hex64
    prereg_sha256: _Hex64
    prereg_enforced: bool
    paired_verified: bool
    paired_holdout_verified: bool
    paired_admission_passed: bool
    admitted_cells: int = Field(ge=0)
    total_cells: int = Field(ge=1)
    baseline_score: float
    candidate_score: float
    export_eligible: bool = False

    def provenance_dict(self) -> dict[str, str | int]:
        return {k: getattr(self, k) for k in _PROV_KEYS}

    def _strip(self, cp: VerifiedPairedReceipt) -> VerifiedPairedReceipt:
        cp.__dict__.pop("_sig", None)
        cp._sig = b""
        return cp

    def model_copy(self, **kw: Any) -> VerifiedPairedReceipt:
        return self._strip(super().model_copy(**kw))

    def copy(self, **kw: Any) -> VerifiedPairedReceipt:
        return self._strip(super().copy(**kw))  # ty: ignore[deprecated]

    def __copy__(self) -> VerifiedPairedReceipt:
        return self._strip(super().__copy__())

    def __deepcopy__(self, memo: dict[int, Any] | None = None) -> VerifiedPairedReceipt:
        return self._strip(super().__deepcopy__(memo))


def _sign_receipt(r: VerifiedPairedReceipt) -> bytes:
    body = {k: [type(v := getattr(r, k)).__name__, v] for k in VerifiedPairedReceipt.model_fields}
    raw = json.dumps(body, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    return hmac.new(_RECEIPT_KEY, f"pid={os.getpid()}:".encode() + raw, hashlib.sha256).digest()


def is_verified_receipt(r: Any) -> bool:
    if type(r) is not VerifiedPairedReceipt or "_sig" in r.__dict__:
        return False
    sig = (getattr(r, "__pydantic_private__", None) or {}).get("_sig", b"")
    try:
        return type(sig) is bytes and len(sig) == 32 and hmac.compare_digest(sig, _sign_receipt(r))
    except (AttributeError, TypeError, ValueError):
        return False


class RatchetOutcome(_Frozen):
    candidate_id: _Str
    track: ConvergenceTrack
    action: RatchetAction
    trial_number: int = Field(ge=0)
    baseline_score: float
    candidate_score: float
    failed_gates: tuple[str, ...] = ()
    reason: _Str


RatchetDecision = RatchetOutcome


class MemoryRecord(_Frozen):
    record_id: _Str
    kind: MemoryKind
    track: ConvergenceTrack
    hypothesis_summary: _Str
    outcome: RatchetAction
    fingerprint_tags: tuple[str, ...] = ()
    failed_gates: tuple[str, ...] = ()
    correlation_cluster: str = "unassigned"
    evidence_uri: str = ""
    provenance: dict[str, str | int] = Field(default_factory=dict)
    created_utc: datetime = Field(default_factory=lambda: datetime.now(tz=UTC))


class TrackContract(_Frozen):
    track: ConvergenceTrack
    title: _Str
    mutable_surface: _Tup
    immutable_oracle: _Tup
    mandatory_gates: _Tup
    hosted_planes: Annotated[tuple[ConvergencePlane, ...], Field(min_length=1)]
    memory_policy: _Str
    fail_closed_invariants: _Tup
    reference_repo: _Str
