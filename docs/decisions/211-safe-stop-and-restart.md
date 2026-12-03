# 211: A stop never cuts a publish halfway, and a restart still publishes the day

**Decision (Sefi, 2026-12-03):** the data-fetcher is moving from GitHub cron to persist mode on home-server (#214), and every release stops the container. So:

- **A SIGTERM waits for an upload and its cleanup** (`publishing`, `upload_compose`, `upload_no_compose`, `clean_all_source_data`). The operation runs to the end, its result is written to the heartbeat, and then the process exits with code 143, the same code as before. Every other operation still stops at once, because it picks up where it left off on restart: the scraper and parser skip finished files, and the push cache keeps its progress (#108).
- **The day the final operations last ran is kept on disk**, in `app_data/final_operations_state.json`, written atomically. In `EOD` mode the final operations run on the first iteration of any later day. Before, only the in-memory `last_execution_time` decided this, so a restart around midnight skipped that day's publish.
- **A fresh install with no state file behaves as before:** it waits for the first iteration that crosses midnight, so a deploy at noon doesn't publish half a day.
- **The date is recorded whether or not the publish succeeded.** A failed publish still cleans the source data (decision 122), so there is nothing to retry until the next day.

**Why:** GitHub created about a third of the scheduled scrape runs from Nov 3 to Dec 3 and started publishing up to 19.5 h late, so the fetcher moves to persist mode. Persist mode is only safe if a release can stop it at any moment.

**Release impact:** `docker stop` must allow enough time for a publish, so #214 sets `stop_grace_period`. One-shot `OPERATION` runs behave the same, apart from a SIGTERM during publishing now waiting for it to finish.

**Not in this change:** the scraper writes each downloaded file in one `open(..., "wb")`, so a kill during that write could leave a truncated file. Fixing that belongs in the scrapers repo and gets its own issue.

**Until:** permanent.
