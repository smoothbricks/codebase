# Layer 8 — `8-domain`

Layer `8` (`packages/8-domain/`) is reserved in the closed `1..9` layer DAG for domain-level packages and application
modules that compose Layers `1-base` through `7-adapter`.

In the SmoothBricks monorepo, deployable documentation and application targets currently live under `targets/`, so this
directory holds no workspace packages yet. It is kept in place so `packages/` spans `1-base` through `9-verification`
contiguously and any future domain package has a canonical home.

See
[docs/engineering/01-layered-architecture-and-visibility.md](../../docs/engineering/01-layered-architecture-and-visibility.md)
for the full `1..9` layer taxonomy and dependency rules.
