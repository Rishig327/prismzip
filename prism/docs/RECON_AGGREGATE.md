# Aggregate tables and reconciliation

## The idea
Every source can have its own **hourly aggregate table** `VP_T_AGG_<SOURCE>` (same dataset as its detail table). It is updated **inside the commit transaction** of every load,
so it can never disagree with the detail table. Reconciliation then reads the small aggregate tables, never the detail tables, and
runs **only for the windows that got new data**.

```
load commits  ->  aggregate += this batch      ->  readiness row per touched hour
                  (one row per hour + dimensions)   (VP_T_AGG_READINESS: source, hour, ADD / SUBTRACT, when)
daily recon   ->  windows whose readiness is newer than their last result  ->  recompute only those  ->  alarms
```

## What is stored
`VP_T_AGG_<SOURCE>`: `window_hour`, the **dimensions** (STRING, NULL / empty become `UNKNOWN`), `records` (the CDR count: `COUNT(*)`), and the **measures** (sums).
One row per hour and dimension combination. There is **no file_id or run_id** in it, so it stays small; each load adds its numbers into the matching row (`MERGE`).
A measure is a per-row number that is summed (`SUM(expr)`), because only additive values can be added per load and taken out again. For a conditional count write
`CASE WHEN ... THEN 1 ELSE 0 END`. Aggregate functions (`SUM`, `COUNT` ...) in a measure are refused when the definition is stored.

## Superseded and reloaded files
The commit already deletes the detail rows of a superseded file (and of a file that is being reloaded after a retry). In the same transaction, **before** that delete, the totals of those
rows are **subtracted** from the aggregate; a row that reaches 0 is removed. Then the new rows are inserted and **added**. Only detail rows loaded after aggregation was switched on
(`active_from`) are subtracted, because older ones were never added. History is not rebuilt: a file loaded before aggregation was switched on simply is not in the aggregate.

## Set up a source (once)
1. Write the definition (examples: `docs/examples/agg_PGW.example.json`, `agg_NCC.example.json`). The hour expression differs per source: **PGW** writes `STARTTIME` as `2026-11-01-103000`, **NCC** as `2026-11-01-10:30:00`.
   `hour_fallback` (default `TIMESTAMP(EVT_DATE)`) is used when the time cannot be read, so no record is lost.
2. `python orchestrator/config_admin.py agg-put NCC definition.json --by YOU`  (validated, versioned)
3. `python orchestrator/config_admin.py agg-ddl NCC`  prints the `CREATE TABLE` for `VP_T_AGG_NCC` and `VP_T_AGG_READINESS`; run it in BigQuery (or `sql/ddl_agg.sql` for the readiness table).
4. `python orchestrator/config_admin.py agg-check NCC`  dry-runs the SQL against the detail table and compares the tables' columns. Do this before the first load.
5. Load files as usual. A run **stops before claiming anything** if the aggregate tables or a column are missing, and prints the `ALTER TABLE` to run.

Adding a dimension or measure later: `agg-put` the new version, run the `ALTER TABLE ... ADD COLUMN` lines `agg-check` prints. Old rows keep NULL there (not rebuilt).
There is deliberately no "switch off": a source that stops aggregating would silently stop feeding recon.

## Recon definition (new fields)
| field | meaning |
|---|---|
| `grain` | `HOUR`, `DAY`, `WEEK` (Monday to Sunday, UTC) or `MONTH` (calendar month, UTC) |
| `trigger` | `changed` = only windows with new data (needs `readiness_table`); `schedule` (default) = every window of the lookback, every run (the old behaviour) |
| `readiness_table` | `project.dataset.VP_T_AGG_READINESS` |
| `side_a/b.table` | the aggregate tables. `window_expr` is `window_hour`, dimension expressions are plain columns, measures are `SUM(records)`, `SUM(data_volume)` ... |
| `settle_hours`, `lookback_days` | a window is evaluated once it has **closed** plus `settle_hours` (a running week / month is never evaluated); `lookback_days` is how far back to look for changed windows |

Examples: `docs/examples/recon_pgw_vs_ncc_hourly.example.json`, `..._weekly.example.json`; store with `recon-put pgw_vs_ncc_hourly FILE --by YOU`.
Weekly / monthly windows are sums of the hourly rows, so an hour of new data marks its whole week / month for re-check; reading it is cheap because the aggregate is small.

Which recons run: a PGW load marks hours for every recon that has PGW on a side (`pgw_vs_ncc`, `pgw_vs_tap`); an NCC load only `pgw_vs_ncc`. A window is **due** when its newest readiness
row is later than its last result in `recon_result`. Nothing due = no query against the aggregate tables at all.
Data still in flight is **not** waited for: the window is checked now and again as soon as the rest lands.
A window that was evaluated but produced no result rows at all counts as "never computed" and is re-checked while it is inside the lookback (cheap, and it stops when the lookback passes).

## Detail recon on aggregate-based recons
The aggregate tables have no records, so the record-level drill-down reads the **detail tables**: set `detail.table_a` / `table_b`, each side's time expression, and the dimensions
written on the detail columns (`detail.dimensions`), see `docs/RECON_DEFINITION.md` and `docs/examples/recon_pgw_vs_ncc_hourly_with_detail.example.json`. Set `partition_col_*` (e.g. `EVT_DATE`)
so only the window's partitions are scanned, and check the cost first with `--dry-run`.

## Record level drill-down on an aggregate recon
The recon itself reads the aggregate tables, the drill-down (Detail Recon, `recon_runner.py detail ALARM_ID`, see `docs/RECON_DETAIL.md`) reads the **detail** tables of the alarm window. Describe them in the recon's `detail` block
(`table_a/b`, `window_expr_a/b`, `where_a/b`, `partition_col_a/b`, `dimensions`, `key`, `compare`); all settings are in `docs/RECON_DEFINITION.md` and a complete example is
`docs/examples/recon_pgw_vs_ncc_hourly_with_detail.example.json`. The dimension values come from the alarm itself (never from the caller) and are applied with each side's own detail expression.

## Alarms (`trigger: changed`)
A re-evaluated window means new data. For every dimension key of the window, the old alarm is turned **DIRTY** (also an acknowledged one) and, if the new result still breaches, a **new alarm** is raised and notified.
People **acknowledge again**. If the new data fixes it the old alarm becomes DIRTY and no new alarm is raised: **nothing is resolved automatically**. Suppressed keys stay suppressed; windows that were not re-evaluated are not touched.
There is no PENDING step: `required_runs` is 1. Alarm rules in full: `docs/RECON_ALARMS.md`. A window that is only partly loaded when the recon runs can raise an alarm that clears at the next re-evaluation.

## Commit as soon as the Dataflow job is cleaning up
The orchestrator now looks at the job every 10 seconds (heartbeat every 60). When the job reaches `JOB_STATE_RESOURCE_CLEANING_UP` it has finished its work; if **every claimed file**
then satisfies `read == loaded + rejected` (or its decoder error is recorded) the commit starts at once, without waiting for `JOB_STATE_DONE`. If anything is unclear the run waits for DONE as before.
After the commit the run is DONE and the orchestrator only logs the job's final state; a job that ends FAILED after the commit is logged as an error (the data was complete and checked).
Set `PRISM_POLL_SECONDS` to change the 10 seconds.

## Not verified here
The BigQuery SQL is generated and checked as text and by fake-BigQuery tests; it has **not** been run on BigQuery from here. Run `agg-check` (dry-run) and
`python orchestrator/recon_runner.py run RECON_ID --dry-run` before the first real run, and look at the first loaded hour in `VP_T_AGG_<SOURCE>` against a `GROUP BY` on the detail table.
Whether `JOB_STATE_RESOURCE_CLEANING_UP` appears for your jobs should be confirmed from the logs of the first run (`job <id>: <state> (n s after launch)`).
