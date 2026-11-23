# ADR-0004: Dual Persistent Memory, Honest Trial Ledgers & Fail-Closed Verification

- **Status:** Accepted
- **Date:** 2026-11-22
- **Extends:** [ADR-0001](ADR-0001-seven-plane-sota-research-convergence-architecture.md)

## Context

Autonomous optimization loops degrade rapidly if they repeat previously disproven failure patterns, hide failed trials to inflate multiple-testing statistics, or accept unverified Python evaluations on the host OS.

## Decision

Mandate three interlocked mechanisms in `sota_convergence.ratchet` and `evals/convergence_eval.py`:

1. **Dual Persistent Memory (`DualMemoryLedger`):** Separate `IDEATION` (`artifacts/memory/ideation.jsonl`) and `EXPERIMENTATION` (`artifacts/memory/experimentation.jsonl`) records tagged with failure gates and correlation clusters for `XERJ :9200` retrieval and duplicate-failure detection (`has_prior_failure_fingerprint`).
2. **Fail-Closed Ratchet (`evaluate_ratchet`):** Reverts (`RatchetAction.REVERT`) whenever `trial_number < 1`, scores are non-finite, `verdicts` is empty, any verdict lacks `immutable_oracle=True` or `status=GateStatus.PASS`, or `candidate_score <= baseline_score + min_improvement`.
3. **Sub-Millisecond Rust Isolation + Deterministic Inspect Evals:** Execute untrusted Python candidate expressions via `pydantic_monty.Monty` (`run_monty_sandbox`) with bounded duration/memory limits, and gate repo invariants through `Inspect AI` (`convergence_governance_eval`) and `Hypothesis` property tests.

## Consequences

- **Positive:** Mathematically prevents silent gate bypasses, host filesystem escapes, and trial-count omissions across all tracks.
