"""Strongly typed contracts for the 7-plane, 3-track SOTA research convergence workflow."""

from __future__ import annotations

from datetime import UTC, datetime
from enum import StrEnum
from typing import Annotated, Any

from pydantic import BaseModel, ConfigDict, Field, PrivateAttr

_Str = Annotated[str, Field(min_length=1)]
_Hex64 = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
_Tup = Annotated[tuple[str, ...], Field(min_length=1)]
_PROV_KEYS = ("fit_manifest_sha256", "holdout_manifest_sha256", "prereg_sha256", "admitted_cells")
_RECEIPT_TOKEN = object()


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
    _token: object | None = PrivateAttr(default=None)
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

    def model_copy(self, **kw: Any) -> VerifiedPairedReceipt:
        cp = super().model_copy(**kw)
        cp._token = None
        return cp


def _mint_verified_receipt(data: dict[str, Any]) -> VerifiedPairedReceipt:
    rec = VerifiedPairedReceipt.model_validate(data)
    rec._token = _RECEIPT_TOKEN
    return rec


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
