# 212: In persist mode, each iteration runs in a fresh process, and Discord hears about state changes only

**Decision (Sefi, 2026-12-03):** this goes with the home-server persist-mode cut-over (#214).

- **Each iteration is a fresh process.** In the loop (no `OPERATION`), every iteration and every final-operations run starts `main.py` again as a one-shot child with `OPERATION` set. This is the same run the GitHub workflows did. All of the child's memory is freed when it exits, so the loop can't grow over days.
  - The parent keeps only the schedule (#211's publish day included) and the health monitor.
  - It reads each operation's result back from the heartbeat file. It resets that file before starting each child, so a child that dies at once is never mistaken for the previous one.
  - An operation the child never finished (OOM kill 137, stall exit #192) counts as failed, with error type `ExitCode<n>`.
  - A SIGTERM to the parent is passed to the child and waited for, so a publish still finishes first (#211).
  - `RUN_ITERATIONS_IN_SUBPROCESS=false` turns this off.
- **Discord hears about state changes only.** After each loop iteration, `utils/alerts.py` compares each operation's result with its last state, kept in `app_data/operation_alert_state.json`.
  - It sends "🔴 '<op>' is failing (<ErrorType>)" once when an operation starts failing, and "🟢 '<op>' recovered" once when it succeeds again.
  - Only the exception type is sent, as on `/service_health` (#204).
  - Alerts use their own logger, so they reach Discord whatever the main logger's level. `ALERT_ON_STATE_CHANGE=false` turns this off.
- **`DISCORD_LOG_LEVEL`** (default `ERROR`, as before) sets which log lines reach Discord. Persist mode sets it to `CRITICAL`, so per-iteration errors don't repeat every 30 minutes. A stall exit (#192) is CRITICAL and still gets through.

**Not done, and why:** no separate autoheal container. The #192 health monitor already exits the process when nothing progresses, and `restart: unless-stopped` brings it back, so a hang already restarts the fetcher.

**Unchanged:** one-shot runs (`OPERATION` set), which every GitHub workflow uses.

**Until:** permanent.
