# Reconciliation alarms

Release 1 of the alarm model. Code: `orchestrator/recon_logic.py` (`plan_alarm_changes`, `build_key_alarm`, `build_apply_steps`, `chunk_by_size`), `orchestrator/recon_runner.py` (`_evaluate`, `_apply_plan`).
Tests: `python tests/test_recon_alarms.py`.

## Identity
One alarm per **reconciliation x window x dimension key** per evaluation. `dim_key` is the JSON text of the dimension values (the same text as `recon_result.dim_key`, one JSON
object, so different value sets can never collapse into one key as `a|b` concatenation could). `dim_key_hash` = SHA-256 of that text (`TO_HEX(SHA256(dim_key))` in BigQuery gives the same value).
Different keys of one window raise separate alarms; several breached measures of one key raise ONE alarm.

## Name, type, priority
* Every measure has a `priority` (1 = highest; default = its position in `measures`) and a `label` (see `docs/RECON_DEFINITION.md`).
* The highest-priority **breached** measure names the alarm and sets its `priority`: Count P1 and Volume P2 both breach -> `Count Mismatch`, priority 1. Count passes, Volume breaches -> `Volume Mismatch`.
* `alarm_type` comes from source presence of the key: `MISMATCH` (both sides have rows), `MISSING_IN_A` (side A has none), `MISSING_IN_B`. There is no `MIXED` (the code never produced it).
  Missing alarms are named `<Measure> Missing in <side label>` and are always severity HIGH. `severity` (LOW/MEDIUM/HIGH, by % difference) is unchanged and separate from `priority`.

## Alarm items (`recon_alarm_item`)
One row per configured measure of the key, `BREACHED` or `OK`, written once with the alarm and never updated: A value, B value, diff, diff %, row counts, configured thresholds
(`threshold_abs`, `threshold_pct`), the values compared with them (`deviation_abs` = |diff|, `deviation_pct`), the recon result status, `result_run_id` / `result_computed_at` (link to `recon_result`), `evaluated_at`.
There is no item cap; items are written in batches of 2000 inside the same transaction as the alarms.

## Lifecycle
`PENDING -> OPEN` (schedule mode, `required_runs`), `ACKNOWLEDGED` / `SUPPRESSED` (set by people, CLI as before), `RESOLVED` (permanent), `DIRTY` (replaced; history only).
* A breach for a key that has an actionable alarm (PENDING / OPEN / ACKNOWLEDGED): the old alarm becomes `DIRTY` (`dirty_at`, `replaced_by_alarm_id`) and a new alarm is raised, even when the measure and name are the same.
  Run 1 Count breach -> ALM001 OPEN; run 2 -> ALM001 DIRTY, ALM002 OPEN; run 3 -> ALM002 DIRTY, ALM003 OPEN; run 4 Volume breach -> ALM003 DIRTY, ALM004 OPEN.
* No breach for the key (or the key vanished): the actionable alarm becomes `DIRTY`, nothing is raised. **Nothing is resolved automatically** (the old auto-RESOLVED is removed).
* `RESOLVED` alarms are never modified; a later breach raises a new alarm. `SUPPRESSED` keys are left alone.
* `trigger: changed`: every re-evaluation is new data, so the rules above apply every time; alarms are OPEN at once.
* `trigger: schedule` (decision to confirm): every run re-reads every window, so creating a new alarm per run for **identical numbers** would flood the table. If the evaluated numbers equal those
  of the key's actionable alarm (`eval_hash`), it is the same evaluation seen again: no new alarm, `breach_runs` + 1, PENDING -> OPEN at `required_runs` (the only notification). If the numbers differ, the old
  alarm is DIRTY and the new one carries `breach_runs` + 1, so `required_runs` still means "seen in N runs in a row".
* Provisional runs (files still pending) change nothing, as before.
* Alarms of the earlier per-window model (`dim_key` NULL): when their window is next evaluated an actionable one becomes DIRTY and per-key alarms replace it. No backfill is needed.
* Operational views (`v_recon_open_alarms`, dashboards in later releases) show PENDING / OPEN / ACKNOWLEDGED only; DIRTY and RESOLVED are history.

## Writing and concurrency
One BigQuery script = one transaction: old alarms -> DIRTY, new/confirmed alarms, items. Alarm ids are deterministic (`ALM-<recon>-<window>-<hash of key and run>`), inserts are `WHEN NOT MATCHED`,
and a run that was already applied is skipped, so a retry is idempotent. A final `ASSERT` aborts and rolls back the transaction if it would leave two actionable alarms for one identity, so overlapping runs
cannot both commit a duplicate; the failed run is retried by the next schedule. Stray duplicates found while reading are turned DIRTY. **Not verified on GCP in this release**: run `recon_runner.py run <id>` in the target project.

## Historical rendering
No layout is stored on an alarm. Render items with the current definition: a measure in the definition but not in the alarm's items shows blank/NULL; an item whose measure is no longer defined is not rendered.

## Migration and deployment order
1. `sql/ddl_recon_alarm_v2.sql` (repeatable; adds NULLable columns and `recon_alarm_item`, SUPERSEDED -> DIRTY, recreates `v_recon_open_alarms`; keeps CMEK). Fresh installs: `ddl_recon.sql` already contains everything.
2. Deploy the orchestrator image. 3. Optionally add `priority` / `label` to measures (`config_admin.py recon-put`).
Rollback: redeploy the old image; the added columns can stay. The state rename can be undone with the optional statement at the end of the migration (only together with the old image).
`recon_alarm` clustering (`recon_id, state`) is unchanged; adding `dim_key_hash` to it would need a table rebuild and is not done here.
