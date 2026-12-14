# 211: Every step is safe to stop; the loop resumes where it was

**Decision (Sefi, 2026-12-06):** each step handles its own failure. It tracks its progress, records each action only after it is done, and picks up where it stopped. The loop only remembers which step it was in. A stop (release, OOM kill, power cut) never has to wait for anything: SIGTERM exits at once, as before.

## Each step's own progress

| Step | Progress record | After a stop |
|---|---|---|
| `scraping` | scraper status file, each file recorded after it is written (scrapers #255) | skips the files already downloaded |
| `converting` | parser status file with the CSV size after each dump (parsers #164) | cuts the CSV back to the recorded size, parses the cut dump first |
| `api_update` | `.push_cache`, saved atomically after each source file (#108) | resumes at the last completed source file |
| `publishing` | `app_data/publish_state.json`: `uploaded` after the upload returns OK, `cleaned` after the clean | `uploaded`: skips the upload (no second Kaggle version) and only cleans; otherwise uploads |
| `clean_all_source_data` | none needed | deleting again is harmless |

A failed upload no longer cleans the source data (the `finally` is gone), and a `clean_all_source_data` later in the same DAG is skipped, so the next try uploads the same data. Before, a failed publish lost the day's data.

## The loop

`app_data/dag_state.json` holds `{dag, done, final_day}`:

1. After each operation ends (success or failure; a failure does not stop the DAG, #122), it is added to `done`.
2. When a DAG starts and the state shows that same DAG with `done` shorter than it, the DAG was cut: it starts at the first operation not done. That operation resumes from its own progress.
3. At start, a cut of the final operations (the publish) is finished before anything else.
4. `final_day` is recorded when the final operations finish with no failure. `EOD` publishes on the first iteration of a later day, so a restart around midnight no longer skips the publish (the in-memory `last_execution_time` was lost on restart). With no `final_day` (a fresh install) it waits for the first midnight crossing, as before. A failed publish leaves the day unrecorded, so the next iteration tries again.

The heartbeat stays for health only.

## Known window

A kill after the Kaggle upload returned but before `uploaded` is written (milliseconds) uploads the same data again as a new version. Confirming the version on Kaggle's side is #220.

**Rejected:** holding SIGTERM until a publish ends (first version of #215): a stop could wait up to 6 h, and an OOM kill or power cut ignores it anyway.

**Until:** permanent.

## Fresh install: first publish (2026-12-14)

With no `final_day` yet, the EOD rule compared the start of the cycle that
had just ended with the clock, so it fired only when one cycle ran across
midnight. On home-server no cycle did on Dec 13-14 (23:20-23:46, then
00:16-00:32), so nothing published. A fresh install now stamps `final_day` with the day of its first cycle;
the first cycle of any later day publishes, and each finished publish
replaces the stamp (a failed one leaves it, so the next cycle retries). The check uses the day the cycle
started, not the clock: a cycle that runs across midnight scraped before it,
so it does not publish; the next cycle starts after midnight, still scrapes
the old day (one hour back, #246) and publishes it once. One date, kept in
`dag_state.json`, so it survives restarts. The dashboard's Publish failures box counts the
heartbeat's failed publishing line, once per failed publish.
