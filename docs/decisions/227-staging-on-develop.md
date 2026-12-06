# 227: develop is staging, on the `testing` runner

**Decision (Sefi, 2026-12-06):** before the persist-mode cut-over (#214) reaches prod, run it for real on another machine. Sefi added a self-hosted runner for this.

- **Every push to `develop` deploys to staging** with `deploy.yml`, the same workflow as production. Only the target changes:
  - runner label `testing` instead of `production`;
  - images built on that runner from `develop` (tag `dev-<sha>`) instead of pulled from a release;
  - the fetcher publishes to the test Kaggle dataset `erlichsefi/test-super-dataset-2`;
  - no Discord webhook, so staging errors stay out of the prod alerts channel.
- **By hand:** `where=staging` with `action=deploy|stop|clean` (once `deploy.yml` is on main, since GitHub dispatches only workflows on the default branch).
- Staging and production have separate locks, so neither waits for the other.
- **Requirement:** the `testing` runner must be on another machine than home-server. The compose file uses fixed container names and port 8080, so on the same machine a staging deploy would replace prod's containers.
- Same Kaggle account as prod: one extra upload a day counts against the same rate limit.

**Until:** permanent.
