---
paths:
  - artifacts/memory/**
  - docs/**
  - notebooks/**
---

# Lane 1 Rule: Literature Grounding, World Model & Dual Persistent Memory

1. Ground every literature synthesis claim via `paper-qa` / `openscholar` with zero phantom citations.
2. Persist ideation and failure fingerprints via `DualMemoryLedger` (`artifacts/memory/{ideation,experimentation}.jsonl`) and index into `xerj :9200` under `--prefix convergence`.
3. Use `codebase-memory-mcp` and official `mcp` stdio SDK (`FastMCP`) — never custom MCP wrappers or bespoke RAG stores.
