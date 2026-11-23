"""Seal or verify SOTA_CONVERGENCE_MANIFEST.json deterministically."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from sota_convergence.manifest import build_convergence_manifest, verify_convergence_manifest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Seal or check SOTA_CONVERGENCE_MANIFEST.json.")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--write", action="store_true", help="Write sealed manifest JSON.")
    mode.add_argument("--check", action="store_true", help="Fail non-zero on manifest drift.")
    args = parser.parse_args(argv)

    repo_root = Path(__file__).resolve().parents[1]
    manifest_path = repo_root / "SOTA_CONVERGENCE_MANIFEST.json"

    if args.write:
        manifest = build_convergence_manifest(repo_root)
        serialized = json.dumps(manifest, indent=2, sort_keys=True) + "\n"
        manifest_path.write_text(serialized, encoding="utf-8")
        print(f"Wrote {manifest_path.name} (sha256={manifest['manifest_sha256']})")
        return 0

    violations = verify_convergence_manifest(repo_root)
    if violations:
        for item in violations:
            print(f"[FAIL] {item}", file=sys.stderr)
        return 1
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    print(f"[OK] SOTA_CONVERGENCE_MANIFEST.json verified (sha256={manifest['manifest_sha256']})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
