---
paths:
  - "server/schedgate.ts"
---

Cheap workflow runs (`schedgate.ts`, `startRun`/`countFailure` in `runner.ts`, the `schedule` tool): new jobs are fresh by default, name their `connectors` (none by default; a fresh run gets only those; a Bot's runs get every connector, like a normal session), and need a `gate` when they run more than once an hour. A fresh run's first message is the same every run (no gate output, no times), so the prompt cache holds its whole start; what changes per run comes from exactly one `run_input` call (`FreshRun.input`, marked read by `inputRead`; a repeat points to `api`, `report_done` or `ask_user` instead of returning the same input again). The same cron again keeps the job id (and its state file). A run that ends with `Failed:` counts; 3 in a row pause the job with one card (`paused`, Resume in the panel); the first failure of a day already starts a repair turn (Care, above). Archive of a task with a workflow never asks: its runs go on (End workflow stops them).

Gates check for a `TASKDESK_SKIP` line across all stdout, even when only the last 64,000 characters are kept. The run decision and Care use the same result (`server/schedgate.test.ts`).
