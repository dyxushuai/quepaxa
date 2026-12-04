# Working on quepaxa

- Spec: QuePaxa paper (SOSP 2023). Pre-1.0: break wire, durable, and C ABI formats directly.
- Safety (FR1-FR4) must never read clocks/timing; keep module dependencies acyclic (lower-triangular).
- Checks: `./scripts/check.sh` (fast PR lane); `scripts/heavy <cmd>` (heavy runs under lock).
- Releases: `scripts/check.sh release X.Y.Z` then `scripts/check.sh tag X.Y.Z`.
