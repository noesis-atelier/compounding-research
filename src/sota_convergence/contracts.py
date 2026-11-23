"""Strongly typed contracts for the 7-plane, 3-track SOTA research convergence workflow."""

from __future__ import annotations

from datetime import UTC, datetime
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field


class ConvergencePlane(StrEnum):
    """Seven orthogonal architectural planes of a late-2026 SOTA convergence stack."""

    P1_EVOLUTIONARY_SEARCH = "P1_EVOLUTIONARY_SEARCH"
    P2_REFLECTIVE_OPTIMIZATION = "P2_REFLECTIVE_OPTIMIZATION"
    P3_WORLD_MODEL_MEMORY = "P3_WORLD_MODEL_MEMORY"
    P4_DOMAIN_DISCOVERY = "P4_DOMAIN_DISCOVERY"
    P5_EVAL_AND_SANDBOX = "P5_EVAL_AND_SANDBOX"
    P6_LINEAGE_AND_LEDGER = "P6_LINEAGE_AND_LEDGER"
    P7_FALSIFICATION_ORACLE = "P7_FALSIFICATION_ORACLE"


class ConvergenceTrack(StrEnum):
    """Supported domain convergence practice tracks."""

    TRADING = "TRADING"
    ARCHITECTURE_ADR = "ARCHITECTURE_ADR"
    GENERAL_RESEARCH = "GENERAL_RESEARCH"


class GateStatus(StrEnum):
    """Fail-closed evaluation verdict status emitted by an immutable oracle."""

    PASS = "PASS"  # noqa: S105
    FAIL = "FAIL"
    DISCARD_INSUFFICIENT_EVIDENCE = "DISCARD_INSUFFICIENT_EVIDENCE"


class RatchetAction(StrEnum):
    """Git-backed ratchet disposition after oracle evaluation."""

    KEEP = "KEEP"
    REVERT = "REVERT"
    ESCALATE_HITL = "ESCALATE_HITL"


class MemoryKind(StrEnum):
    """Dual persistent memory partitions indexed by XERJ."""

    IDEATION = "IDEATION"
    EXPERIMENTATION = "EXPERIMENTATION"


class GateVerdict(BaseModel):
    """Single immutable oracle gate result."""

    model_config = ConfigDict(frozen=True)

    gate_id: str = Field(min_length=1)
    status: GateStatus
    metric_name: str = Field(min_length=1)
    observed: float | None = None
    threshold: float | None = None
    notes: str = ""
    immutable_oracle: bool = True


class RatchetOutcome(BaseModel):
    """Fail-closed ratchet outcome recorded against cumulative MLflow trial count."""

    model_config = ConfigDict(frozen=True)

    candidate_id: str = Field(min_length=1)
    track: ConvergenceTrack
    action: RatchetAction
    trial_number: int = Field(ge=0)
    baseline_score: float
    candidate_score: float
    failed_gates: tuple[str, ...] = ()
    reason: str = Field(min_length=1)


RatchetDecision = RatchetOutcome


class MemoryRecord(BaseModel):
    """Persistent ideation/experimentation memory entry to avoid repeat crowding failures."""

    model_config = ConfigDict(frozen=True)

    record_id: str = Field(min_length=1)
    kind: MemoryKind
    track: ConvergenceTrack
    hypothesis_summary: str = Field(min_length=1)
    outcome: RatchetAction
    fingerprint_tags: tuple[str, ...] = ()
    failed_gates: tuple[str, ...] = ()
    correlation_cluster: str = "unassigned"
    evidence_uri: str = ""
    created_utc: datetime = Field(default_factory=lambda: datetime.now(tz=UTC))


class TrackContract(BaseModel):
    """Authoritative governance contract for one convergence practice track."""

    model_config = ConfigDict(frozen=True)

    track: ConvergenceTrack
    title: str = Field(min_length=1)
    mutable_surface: tuple[str, ...] = Field(min_length=1)
    immutable_oracle: tuple[str, ...] = Field(min_length=1)
    mandatory_gates: tuple[str, ...] = Field(min_length=1)
    hosted_planes: tuple[ConvergencePlane, ...] = Field(min_length=1)
    memory_policy: str = Field(min_length=1)
    fail_closed_invariants: tuple[str, ...] = Field(min_length=1)
    reference_repo: str = Field(min_length=1)
