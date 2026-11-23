---
paths:
  - src/sota_convergence/ratchet.py
  - src/sota_convergence/definitions.py
  - evals/**
---

# Lane 2 Rule: Sample-Efficient Evolution & Reflective Pareto Optimization

1. Execute untrusted evolutionary candidates strictly inside `pydantic-monty`, `microsandbox`, or `evolution-sandbox` (`network_mode: none`, `read_only: true`, `cap_drop: [ALL]`).
2. Log every `DSPy` / `GEPA` / `Optuna` trial monotonically against cumulative `MLflow` trial count `N`.
3. Enforce fail-closed `evaluate_ratchet()` (`KEEP` only on strict gain with all mandatory immutable oracle gates passing) plus `inspect-ai`, `harbor`, `promptfoo`, and `skillevaluator` gates.
