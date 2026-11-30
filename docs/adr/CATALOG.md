# Bounded MADR 4.0 ADR Catalog (`1 <= count <= 12`)

This repository enforces a **bounded evolvable ADR ceiling (`1..12` records)** so architectural decisions remain readable, searchable via `XERJ :9200`, and strictly verified on `Zensical :8010`.

| ADR | Title | Status | Focus |
| :--- | :--- | :--- | :--- |
| [ADR-0001](ADR-0001-seven-plane-sota-research-convergence-architecture.md) | Seven-Plane SOTA Research Convergence Architecture | Accepted | Orthogonal `P1`–`P7` layering & zero-overlap bijection |
| [ADR-0002](ADR-0002-dual-machine-self-hosted-convergence-platforms-and-airgapped-evolution-sandbox.md) | Dual-Machine Self-Hosted Platforms & Air-Gapped Sandbox | Accepted | Docker Compose + Mac M5 Max loopback hosting (`MAC_BROKER_PORTS=0`) |
| [ADR-0003](ADR-0003-three-track-convergence-practice-trading-architecture-and-general-research.md) | Three-Track Convergence Practice Architecture | Accepted | Clean separation across `TRADING`, `ARCHITECTURE_ADR`, and `GENERAL_RESEARCH` |
| [ADR-0004](ADR-0004-dual-persistent-memory-honest-trial-ledgers-and-fail-closed-verification.md) | Dual Persistent Memory, Trial Ledgers & Fail-Closed Gates | Accepted | `XERJ` JSONL memory, `MLflow 3` trial `N`, `pydantic-monty` & `Inspect AI` |
| [ADR-0005](ADR-0005-multi-model-orca-lanes-coexistence-and-supply-chain-gates.md) | Multi-Model Orca Lanes, Host Coexistence & Supply-Chain Gates | Accepted | `lanes.py` DAG, `CONVERGENCE_PORT_OFFSET`, `zizmor`/`trivy`/`ast-grep` & mandatory-gate ratchet |
| [ADR-0006](ADR-0006-trading-research-incentives-and-proper-scoring.md) | Trading Research Incentives, Anti-Reward-Hacking & Strictly Proper Scoring Gates | Accepted | Pre-registered SHA-256 hashes, immutable oracle, monotonic trial `N`, Triple-Barrier/Meta-Labeling, `scoringrules==0.12.0` & ALFRED regime stress |
| [ADR-0007](ADR-0007-options-design-volatility-surface-and-greeks.md) | Arbitrage-Free Options Design, Volatility Surface & Higher-Order Greeks Convergence | Accepted | `noesis` delegation, `databento==0.91.0` `OPRA.PILLAR`, `svi-py==1.2.0` SSVI/eSSVI, `QuantLib==1.44`, `pyvolr==0.1.7`, 1st+2nd Greeks & 2D spot-vol stress |
| [ADR-0008](ADR-0008-cognitive-memory-hybrid-rag-and-code-graph.md) | Multi-Runtime Cognitive Memory, Hybrid Neural RAG & Code-Graph Convergence | Accepted | `P3` dual memory (`XERJ rc.105` 384d + CBM `0.12.1` + Ollama 4096d/768d + native Codex/Claude/AGY boundaries & `WATCH` triggers) |
| [ADR-0009](ADR-0009-shared-lab-runner-and-cross-org-security-gate.md) | Shared Private-Lab Campaign Runner & Cross-Org Security Gate | Accepted | Shared `sota_lab_runner`, `.github/workflows/tier0-security.yml` (`noesis-atelier/.github` SHA-pinned), and `ADR-0035` Noesis bridge parity |
| [ADR-0010](ADR-0010-tri-lane-trading-research-technical-market-incentive-and-non-market.md) | Tri-Lane Trading Research — Technical/Microstructure, Market-Incentive & Non-Market Catalyst Convergence | Accepted | Orthogonal Track-A lanes (`T1` microstructure, `T2` market incentives, `T3` PIT SEC/ALFRED/exogenous catalysts), `ADR-0007` vol gating & `noesis` `ADR-0035` export |
