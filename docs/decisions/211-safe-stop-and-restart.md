# 211: every fetcher step is safe to kill, and the publish is tracked on disk

**Decision (Sefi, 2026-12-04, revising the first version of PR #215):** don't hold SIGTERM while a step finishes. Instead, make every step safe to kill at any moment, so a release, an OOM kill or a power cut never breaks the data. Kaggle processes a new version some time after the upload returns, so the fetcher tracks its own publish on disk instead of asking Kaggle.

1. **A SIGTERM exits at once, in every operation.** No step needs to finish first:
   - **Scraping:** each dump is written to a temp file and renamed (scrapers #253). The status records it only after that, so a cut download is fetched again.
   - **Converting:** a file's rows are appended first and recorded as parsed after. Each append is journaled, and the next start cuts back an append that wasn't recorded (parsers #163).
   - **Publishing:** see 2. A cut upload creates no Kaggle version, and the publish runs again.
2. **`app_data/publish_state.json` tracks the publish** (`utils/publish_state.py`):
   - `"uploading"` (with the day and a run id) is written before the upload.
   - `"uploaded"` is written when the upload call returns OK.
   - The run id is also at the start of the Kaggle version message (`Run: <id>, ...`), so #220 can confirm the version on Kaggle.
3. **The source data is cleaned only after "uploaded":**
   - `publishing` (`_upload_and_clean`) no longer cleans in a `finally`.
   - In a DAG, `clean_all_source_data` is skipped when a publish failed earlier in it. (It used to run anyway, because a failed step doesn't stop the DAG, #122.)
4. **When the final operations run (EOD):**
   - right away when the state is still "uploading" (the last publish was cut or failed);
   - otherwise on the first iteration of a day later than the last "uploaded" day, which works across restarts too;
   - with no state at all (a fresh install), on the first iteration that crosses midnight, as before.

**Not done:**
- No `defer_sigterm` and no 6 h stop grace. The deploy waits while a publish is "uploading" instead (#214).
- No graceful "finish the current file" in the scraper: a cut download is simply downloaded again.

**Until:** permanent.
