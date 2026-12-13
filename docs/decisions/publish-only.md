# This repo only publishes: no API, no Mongo in production

**Decision (Sefi, 2026-12-13):** "this repo is only publishing." Production runs the data-fetcher alone and publishes to the production Kaggle dataset (`erlichsefi/israeli-supermarkets-2024`), with the same settings the WSL machine ran: `OUTPUT_DESTINATION=none`, so the persist cycle is `scraping,converting,clean_dump_files` and the daily publish.

- **Removed:** the API (`api.py`, `access/`, the Dockerfile `serving` target, the `erlichsefi/raw-data-api` image, its compose service and deploy job, its tests and the API part of the system test) and the Mongo container in production (the `mongodb` compose service and the deploy steps that started it).
- **Kept:** the code that publishes to Mongo, Kafka or files (`remotes/short_term/*`, `api_update`). "The main fetcher should still be able to publish to Mongo." The erlichsefi/supermarket-pipeline compose runs the fetcher with `OUTPUT_DESTINATION=kafka`.
- **Tests:** `docker-compose.ci.yml` defines the Mongo the system test publishes to, so CI still checks the Mongo publishing path. The persist-mode test reads the fetcher's health report from inside its container instead of asking the API.
- **Deploy:** the first deploy after this change removes the old `raw-data-api` and `raw-data-mongodb` containers on the production machine if they are there. Mongo's data folder on the machine is not touched.
