# Working on quepaxa

- Spec: QuePaxa paper (SOSP 2023). Pre-1.0 (`<= 1.0.0-rc.2`): break wire, durable, and C ABI formats directly; 1.0 freezes Wire v5, Durable v4, CoreState v7, QWAL v1, and C ABI 1.2.
- Safety (FR1-FR4) must never read clocks/timing; keep module dependencies acyclic (lower-triangular) and production `.rs` files <= 500 LOC.
- `quepaxa_model` isolation: non-model `--workspace` builds pass `--exclude quepaxa-sim`; `quepaxa-sim` runs with `RUSTFLAGS="--cfg=quepaxa_model"` and `--cargo-profile sim`.
- Checks & runbooks: `./scripts/check.sh` (fast PR lane); `scripts/heavy <cmd>` (heavy runs under lock); see [`docs/durability.md`](docs/durability.md) and [`docs/operations.md`](docs/operations.md).
- Releases: `scripts/check.sh release X.Y.Z` then `scripts/check.sh tag X.Y.Z`.
