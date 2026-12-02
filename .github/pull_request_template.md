## 7-Plane SOTA Convergence Merge Checklist

- [ ] `upstream-map.toml` and `UPSTREAM.md` updated for any dependency or runtime `.py` change (zero `rejected_overlaps`).
- [ ] Production code stays `<= 1,200` total LOC (`<= 350` per module) and `docs/adr/ADR-*.md` remains bounded at `1..12` sequential MADR 4.0 ADRs.
- [ ] `MAC_BROKER_PORTS=0` preserved on Mac and `evolution-sandbox` enforces `network_mode: none`, `read_only: true`, and `cap_drop: [ALL]`.
- [ ] `bash scripts/check.sh` passes all `13/13` native gates cleanly (`ruff`, `ty`, `ast-grep`, `shellcheck`, `seal_manifest`, `convergence_audit`, `marimo`, `zensical`, `pytest`, `gitleaks`, `zizmor`, `trivy`, `skillevaluator`, `syft`, `osv-scanner`).
- [ ] Zero secrets, credentials, `.env*` files, or hardcoded home paths introduced.
