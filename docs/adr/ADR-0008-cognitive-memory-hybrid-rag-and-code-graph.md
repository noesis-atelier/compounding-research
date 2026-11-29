# ADR-0008: Multi-Runtime Cognitive Memory, Hybrid Neural RAG & Code-Graph Convergence

- **Status:** Accepted
- **Date:** 2026-11-28
- **Extends:** [ADR-0001](ADR-0001-seven-plane-sota-research-convergence-architecture.md), [ADR-0004](ADR-0004-dual-persistent-memory-honest-trial-ledgers-and-fail-closed-verification.md), [ADR-0005](ADR-0005-multi-model-orca-lanes-coexistence-and-supply-chain-gates.md)
- **Scope:** Plane `P3` (`World Model, Literature Grounding & Dual Memory`), `lane-1-literature-memory`, multi-runtime agent memory boundaries

## Context and Problem Statement

Multi-model autonomous research spans distinct host agent runtimes (`Antigravity`, `Codex CLI`, `Claude Code`, `Gemini CLI`, `OpenCode`) across two machines (portable Mac M5 Max and stationary Linux/Noesis RTX 4090). Without a clear convergence contract for Plane `P3`, teams fall into two failure modes: building brittle custom RAG/vector wrappers that duplicate upstream search engines, or leaking vendor-private memory files across repositories and secrets boundaries.

## Considered Options

- **Option 1 (Rejected):** Bespoke custom RAG/vector wrappers or overlapping graph MCP tools (`claude-mem`, `semble`, `codegraph`, `GitNexus`, `jcodemunch-mcp`) — violates `P3.rejected_overlaps` and duplicates upstream engines.
- **Option 2 (Rejected):** Premature deployment of always-on distributed vector or temporal graph servers before empirical saturation — adds operational overhead without measured threshold exhaustion.
- **Option 3 (Chosen):** Zero-wrapper active `P3` spine (`XERJ v1.0.0-rc.105` + `codebase-memory-mcp 0.12.1` + dual local Ollama embedders `4096d`/`768d` + strict native Codex/Claude/AGY boundaries) with explicit `Apache-2.0` earned-trigger `WATCH` thresholds (`graphiti-core`, `letta`, `mem0ai`, `lancedb`, `qdrant-client`).

## Decision Outcome

Standardize Plane `P3` on an active **zero-wrapper dual memory + hybrid neural RAG + AST code-graph spine**, preserve strict native runtime boundaries, and gate heavier graph/vector backends behind explicit empirical `WATCH` triggers:

1. **Canonical Active `P3` Spine (Zero Custom RAG Wrappers):**
   - **Hybrid Lexical + Neural Document & Graph Memory (`XERJ v1.0.0-rc.105`, `Apache-2.0`, `127.0.0.1:9200`):** Shared loopback daemon (`CONVERGENCE_SHARED_XERJ=1`, `XERJ_EMBED_MODE=neural`) combining BM25 lexical matching with in-process Candle `thenlper/gte-small` (`384d`) dense embeddings. Indexes repository corpora under isolated prefixes (`--prefix convergence` -> `convergence-docs`) alongside native `/_memory/{ns}` episodic/graph namespaces (`.xerj-memory-sota-research-convergence-edges`) and `DualMemoryLedger` JSONL stores (`artifacts/memory/ideation.jsonl`, `artifacts/memory/experimentation.jsonl`).
   - **Persistent AST & Call-Graph Code Intelligence (`codebase-memory-mcp 0.12.1`, `MIT`):** Tree-sitter-backed structural code graph (workspace project ID for `sota-research-convergence`) queried before authoring or refactoring and refreshed after every commit (`0` commits behind), superseding overlapping graph MCP tools (`codegraph`, `GitNexus`, `code-review-graph`, `code-graph-rag`, `jcodemunch-mcp`).
   - **Dual Local Ollama Embedding Tiers (`Ollama v0.40.19` on Mac M5 Max + Noesis RTX 4090):** Standardized local-only embedding models with zero cloud API egress for semantic similarity, skill deduplication (`skillevaluator` Tier-2 `similarity-check < 0.75`), and high-recall offline retrieval:
     - **High-Precision Tier (`4096d`):** `nemotron-3.5-embed:8b-q8_0`
     - **Low-Latency Compact Tier (`768d`):** `embeddinggemma-2` (`embeddinggemma-2:740m-mxfp8`)
   - **Literature Grounding & Strict Portal (`PaperQA2`, `OpenScholar`, `Zensical v0.1.4` `:8010`, `mcp` SDK):** Citation-verified literature synthesis distilled into bounded MADR 4.0 ADRs (`1..12`) and declarative topic workspaces (`topics/`).

2. **Native Multi-Runtime Memory & Orchestration Boundaries:**
   - Leverage each runtime's built-in persistence primitives directly with zero custom hook/sidecar overlays:
     - **Codex CLI (`0.172.0`):** Native `memories` and `[agents]` multi-agent runtime.
     - **Claude Code:** Native `autoMemory`, project `CLAUDE.md` importing `AGENTS.md`, `pyright-lsp`, and `Agent Teams`.
     - **Antigravity (AGY):** Native per-conversation brain/artifact directory and official MCP server integration (`codebase-memory-mcp`, `xerj`, `mcp`).
   - **Vendor-Neutral Shared Memory:** Only Git-tracked MADR 4.0 ADRs, `DualMemoryLedger` JSONL records, `XERJ :9200` indices, and `codebase-memory-mcp` graphs cross runtime boundaries. Runtime-private internal stores (e.g., `~/.codex`, `~/.claude`, AGY brain, `~/.gemini/config/config.json`) remain isolated and strictly excluded from repo commits and secret scans.

3. **Explicit Earned-Trigger `WATCH` Matrix (Zero Premature Adoption):**
   - Adopt an additional `Apache-2.0` memory or vector upstream **only** when a measured operational threshold fires — never wrap them in bespoke abstraction layers:

| Upstream Package | Pinned Watch Version | Repository | License | Atlas Bucket | Empirical Promotion Trigger |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `graphiti-core` | `0.32.1` | `getzep/graphiti` | `Apache-2.0` | `WATCH` (`ADR-0008`) | Multi-month bi-temporal entity/fact invalidation outgrows `XERJ /_memory/{ns}` edges |
| `letta` | `0.34.12` | `letta-ai/letta-code` | `Apache-2.0` | `WATCH` (`ADR-0008`) | Long-horizon stateful agents require explicit archival/core-memory paging beyond native Codex/Claude/AGY memory |
| `mem0ai` | `2.2.1` | `mem0ai/mem0` | `Apache-2.0` | `WATCH` (`ADR-0008`) | Cross-session episodic preference/fact distillation exceeds structured `DualMemoryLedger` JSONL |
| `lancedb` | `0.41.0` | `lancedb/lancedb` | `Apache-2.0` | `EARNED_TRIGGER_WATCH` | Multimodal or Arrow-native `4096d` vector tables exceed single-node `XERJ` `384d` capacity |
| `qdrant-client` | `1.20.0` | `qdrant/qdrant-client` | `Apache-2.0` | `BEYOND_STARRED_FRONTIER` | Filtered high-dimensional (`4096d`) quantized HNSW retrieval on Noesis outgrows embedded `XERJ`/`LanceDB` |

4. **Banned Overlaps:**
   - `bespoke-rag-store`, `bespoke-code-graph`, `custom-mcp-wrapper`, `thedotmack/claude-mem`, `MinishLab/semble`, and ungrounded citation synthesis remain permanently prohibited under `upstream-map.toml` `P3.rejected_overlaps`.

### Consequences

- **Positive:** Unifies `XERJ v1.0.0-rc.105` (`384d` + `/_memory/{ns}`), `codebase-memory-mcp 0.12.1`, dual local Ollama embedders (`4096d`/`768d`), and native Codex/Claude/AGY memory into one coherent `P3` boundary with zero custom RAG wrappers and `+0` `src/sota_convergence/` LOC.
- **Safeguards:** Prevents vector-database sprawl while preserving verified `Apache-2.0` upgrade paths (`graphiti-core==0.32.1`, `letta==0.34.12`, `mem0ai==2.2.1`, `lancedb==0.41.0`, `qdrant-client==1.20.0`) and strict secret/internal-store boundaries.
