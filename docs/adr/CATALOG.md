# Bounded MADR 4.0 ADR Catalog (`1 <= count <= 12`)

This repository enforces a **bounded evolvable ADR ceiling (`1..12` records)** so architectural decisions remain readable, searchable via `XERJ :9200`, and strictly verified on `Zensical :8010`.

| ADR | Title | Status | Focus |
| :--- | :--- | :--- | :--- |
| [ADR-0001](ADR-0001-seven-plane-sota-research-convergence-architecture.md) | Seven-Plane SOTA Research Convergence Architecture | Accepted | Orthogonal `P1`–`P7` layering & zero-overlap bijection |
| [ADR-0002](ADR-0002-dual-machine-self-hosted-convergence-platforms-and-airgapped-evolution-sandbox.md) | Dual-Machine Self-Hosted Platforms & Air-Gapped Sandbox | Accepted | Docker Compose + Mac M5 Max loopback hosting (`MAC_BROKER_PORTS=0`) |
| [ADR-0003](ADR-0003-three-track-convergence-practice-trading-architecture-and-general-research.md) | Three-Track Convergence Practice Architecture | Accepted | Clean separation across `TRADING`, `ARCHITECTURE_ADR`, and `GENERAL_RESEARCH` |
| [ADR-0004](ADR-0004-dual-persistent-memory-honest-trial-ledgers-and-fail-closed-verification.md) | Dual Persistent Memory, Trial Ledgers & Fail-Closed Gates | Accepted | `XERJ` JSONL memory, `MLflow 3` trial `N`, `pydantic-monty` & `Inspect AI` |
| [ADR-0005](ADR-0005-multi-model-orca-lanes-coexistence-and-supply-chain-gates.md) | Multi-Model Orca Lanes, Host Coexistence & Supply-Chain Gates | Accepted | `lanes.py` DAG, `CONVERGENCE_PORT_OFFSET`, `zizmor`/`trivy`/`ast-grep` & mandatory-gate ratchet |
