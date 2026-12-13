# 227: develop is staging, on the `testing` runner (superseded)

**Superseded (Sefi, 2026-12-13):** there is no staging any more, only production. `deploy.yml` no longer runs on pushes to `develop` and has no `where` input; every deploy goes to the runner labelled `production`. The `STAGING_RUNNER_UP` variable is no longer read. The rest of this record is kept as history.

**Decision (Sefi, 2026-12-06):** before the persist-mode cut-over (#214) reaches prod, run it for real on another machine. Sefi added a self-hosted runner for this.

- **Every push to `develop` deploys to staging** while the repository variable `STAGING_RUNNER_UP` is `true` with `deploy.yml`, the same workflow as production. Only the target changes:
  - runner label `testing` instead of `production`;
  - images built on that runner from `develop` (tag `dev-<sha>`) instead of pulled from a release;
  - the fetcher publishes to the test Kaggle dataset `erlichsefi/test-super-dataset-2`;
  - no Discord webhook, so staging errors stay out of the prod alerts channel.
- **By hand:** `where=staging` with `action=deploy|stop|clean` (once `deploy.yml` is on main, since GitHub dispatches only workflows on the default branch).
- Staging and production have separate locks, so neither waits for the other.
- **The staging machine is temporary** (Sefi, 2026-12-06): it goes away once testing is done. Then set `STAGING_RUNNER_UP` to anything else (or delete it): pushes to `develop` deploy nothing instead of queueing jobs for a runner that no longer exists.
- **Requirement:** the `testing` runner is on another machine than home-server. The compose file uses fixed container names and port 8080, so on the same machine a staging deploy would replace prod's containers.
- Same Kaggle account as prod: one extra upload a day counts against the same rate limit.

**Until:** testing is complete and the machine is gone; the workflow stays, switched off by the variable.
