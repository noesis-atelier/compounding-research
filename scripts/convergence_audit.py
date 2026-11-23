"""Fail-closed repository governance audit across planes, ADRs, LOC, tracks, and hosts."""

from __future__ import annotations

import sys
import tomllib
from pathlib import Path

from sota_convergence.contracts import ConvergenceTrack
from sota_convergence.manifest import build_convergence_manifest, verify_convergence_manifest
from sota_convergence.tracks import TRACK_REGISTRY


def main() -> int:
    repo_root = Path(__file__).resolve().parents[1]
    violations = verify_convergence_manifest(repo_root)

    upstream_map = tomllib.loads((repo_root / "upstream-map.toml").read_text(encoding="utf-8"))
    declared_files = set(upstream_map.get("files", {}).keys())
    actual_files = {
        f"src/sota_convergence/{p.name}"
        for p in sorted((repo_root / "src" / "sota_convergence").glob("*.py"))
    }
    missing_decls = sorted(actual_files - declared_files)
    if missing_decls:
        violations.append(f"Undeclared production modules in upstream-map.toml: {missing_decls}")

    for track in ConvergenceTrack:
        if track not in TRACK_REGISTRY:
            violations.append(f"Missing track contract for {track.value}")

    if violations:
        for item in violations:
            print(f"[AUDIT FAIL] {item}", file=sys.stderr)
        return 1

    manifest = build_convergence_manifest(repo_root)
    print(
        f"[AUDIT PASS] planes={len(manifest['planes'])} "
        f"adrs={manifest['adrs']['count']} "
        f"src_loc={manifest['src_loc']['total']} "
        f"tracks={len(TRACK_REGISTRY)} "
        f"sha256={manifest['manifest_sha256'][:16]}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
