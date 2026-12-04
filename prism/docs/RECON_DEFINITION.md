# Recon definition: all parameters

Store with `python orchestrator/config_admin.py recon-put RECON_ID file.json --by YOU`. The **recon id is the command argument**, not a field in the file.
A setting you leave out gets the default shown. `recon_full_reference.json` has every setting below (except `detail`).

## Top level
| setting | required | default | meaning |
|---|---|---|---|
| `enabled` | no | `true` | `false` = the recon is skipped |
| `grain` | **yes** | none | window size: `HOUR`, `DAY`, `WEEK` (Monday to Sunday, UTC), `MONTH` (calendar, UTC) |
| `trigger` | no | `schedule` | `schedule` = every window of the lookback, every run. `changed` = only windows with new data (needs `readiness_table`) |
| `readiness_table` | only for `changed` | none | `project.dataset.VP_T_AGG_READINESS` |
| `lookback_days` | no | `3` | how far back windows are looked at. Must reach your data (old data needs a larger value) |
| `settle_hours` | no | `6` | a window is evaluated only after it has closed plus this many hours (a running week or month is never evaluated) |
| `required_runs` | no | `2` (`1` when `trigger` is `changed`) | how many runs in a row a breach must be seen before the alarm goes from PENDING to OPEN and notifies. `1` = OPEN at once |
| `gate_on_pending_files` | no | `true` (`false` when `changed`) | `true` = while recent files of either source are still unfinished the run is "provisional": it changes no alarms |
| `pending_grace_minutes` | no | `120` | only files that became unfinished within this time make a run provisional (old stuck files are ignored) |
| `severity` | no | `{"high_pct": 5.0, "medium_pct": 1.0}` | a breach is HIGH from this % difference, MEDIUM from the second value, else LOW. A missing key is always HIGH |
| `dashboard` | no | a complete default dashboard | how this reconciliation's Reconciliation Dashboard looks (title, chart, table columns, labels, default range). See below and `docs/RECON_DASHBOARD.md` |

## `side_a` and `side_b` (the two sides compared)
| setting | required | default | meaning |
|---|---|---|---|
| `table` | **yes** | none | the table read: `project.dataset.table` (the aggregate tables `VP_T_AGG_<SOURCE>`) |
| `window_expr` | **yes** | none | an expression returning the TIMESTAMP of a row; for aggregate tables `window_hour` |
| `source_types` | **yes** | none | registry source types feeding this side, e.g. `["PGW"]`; used to check unfinished files and to find changed windows |
| `where` | no | `TRUE` | a filter on this side only, on columns of `table`, e.g. `CALL_TYPE IN ('DATA_PARTIAL','DATARECORDS')`. It belongs **inside** `side_a` / `side_b` |
| `label` | no | `SIDE_A` / `SIDE_B` | name shown in results |

## `dimensions` (what the two sides are matched on; at least one)
Each entry: `{"name": "...", "a": "<expression on side A>", "b": "<expression on side B>"}`. All three are required. `name` is the shared label; `a` and `b` are SQL expressions on each side's table that must give the same value for the same thing.
A dimension is a plain expression (no `SUM`). The sides are matched on the exact text, so map different codes to one value inside `a` / `b`.

## `measures` (what is compared; at least one)
| setting | required | default | meaning |
|---|---|---|---|
| `name` | **yes** | none | shared label |
| `a`, `b` | **yes** | none | an aggregate expression per side, e.g. `SUM(cdr_count)` (on aggregate tables `SUM(records)`, `SUM(<measure>)`) |
| `abs_tol` | no | `0` | a difference up to this value counts as a match |
| `pct_tol` | no | `0` | a difference up to this % counts as a match. Either tolerance being met is enough |
| `priority` | no | position in the `measures` list (first = `1`) | whole number >= 1, **1 = highest**. When several measures breach for one dimension key, the highest-priority one names the alarm and gives it its priority. Equal priorities: the one listed first wins. Existing definitions need no change |
| `label` | no | the name with `_` replaced by spaces, capitalised | shown in alarm names: `Count` -> alarm `Count Mismatch` |

Result per window and dimension values: `MATCH`, `MISMATCH`, `MISSING_IN_A`, `MISSING_IN_B`. `diff` = B minus A. Alarms are raised per window x dimension key: see `docs/RECON_ALARMS.md`.

## `detail` (record level drill-down, optional)
Used by **Detail Recon** (`recon_runner.py detail ALARM_ID --by YOU`, see `docs/RECON_DETAIL.md`). It takes ONE alarm (its window and dimension values), matches the records of the two sides on the key and classifies them `MATCHED`, `ONLY_IN_A`, `ONLY_IN_B`, `VALUE_DIFF` and `DUPLICATE_KEY`.
**A key that occurs more than once on one side is `DUPLICATE_KEY`, not a sum.** Earlier versions added up several rows of one key; if a source legitimately has several rows per key (e.g. one per rating group) put the distinguishing column into `key` (`{name: rating_group, ...}`).
When the sides of the recon are the **aggregate** tables, the `detail` block names the **detail** tables and how to read them. Every setting marked "side" defaults to the side's own value, so a recon whose sides already are detail tables needs none of them.
| setting | required | default | meaning |
|---|---|---|---|
| `key` | **yes** | none | list of `{name, a, b}`: the columns that identify one record on each side (e.g. PGW `SESSION_ID`, NCC `RDR_CHARGING_ID`) |
| `compare` | no | `[]` | list of `{name, a, b, tol}`: aggregate expressions compared per key; `tol` (default 0) is the allowed difference |
| `table_a`, `table_b` | no | side's `table` | the detail tables to read |
| `window_expr_a`, `window_expr_b` | no | side's `window_expr` | a TIMESTAMP expression on the detail table. Mirror the aggregation: `COALESCE(<hour_expr>, <hour_fallback>)` of the aggregation definition |
| `where_a`, `where_b` | no | side's `where` | filter on the detail rows (write it with the detail column names) |
| `partition_col_a`, `partition_col_b` | none | none | a DATE partition column (e.g. `EVT_DATE`): only the partitions of the window are read. Strongly advised: it keeps the cost small |
| `dimensions` | no | `[]` | the recon dimensions again, written as `{name, a, b}` on the **detail** tables (e.g. the `CASE WHEN FILTER_CODE ...` of the aggregation). Used to select the records of the alarm's dimension values: the value is compared after the same clean-up the aggregation does (text, trimmed, empty becomes `UNKNOWN`). Names must be recon dimensions |
| `file_col_a`, `file_col_b` | no | `file_id` | column holding the file id on each side |
| `max_bytes` | no | 200 GB | a run whose dry-run estimate is above this is refused unless an administrator overrides it with a reason |
| `record_id_a`, `record_id_b` | no | none | an expression that identifies ONE source record on each side (searchable in the results). Without it records of a duplicated key cannot be told apart, so set it |
| `record_fields` | no | `[]` | list of `{name, a, b}` plain column expressions (no SUM) stored for the records of a `DUPLICATE_KEY`, so they can be investigated without going back to the source |
| `require_partition_filter` | no | `false` | `true` refuses a run when a side has no `partition_col` (otherwise a warning) |
| `sample_rows` | no | `100` | no longer used (every record is stored); accepted so existing definitions stay valid |
```json
"detail": {
  "key": [{"name": "session_id", "a": "SESSION_ID", "b": "RDR_CHARGING_ID"}],
  "compare": [{"name": "data_volume", "a": "SUM(MES_DATA_VOLUME)", "b": "SUM(MES_DATA_VOLUME)", "tol": 0}],
  "table_a": "vf-uk-raid-pre-prod.VPDB_DAT.VP_T_EVENTS_DETAIL_PGW",
  "table_b": "vf-uk-raid-pre-prod.VPDB_DAT.VP_T_EVENTS_DETAIL_NCC",
  "window_expr_a": "COALESCE(SAFE.PARSE_TIMESTAMP('%Y-%m-%d-%H%M%S', STARTTIME), TIMESTAMP(EVT_DATE))",
  "window_expr_b": "COALESCE(SAFE.PARSE_TIMESTAMP('%Y-%m-%d-%H:%M:%S', STARTTIME), TIMESTAMP(EVT_DATE))",
  "where_b": "CALL_TYPE IN ('DATA_PARTIAL','DATARECORDS')",
  "partition_col_a": "EVT_DATE", "partition_col_b": "EVT_DATE",
  "dimensions": [{"name": "ROAMING_TYPE",
                  "a": "CASE WHEN FILTER_CODE = 'FILTERED-ROAM' THEN '1' ELSE '0' END",
                  "b": "CASE WHEN RDR_ROAMING_INDICATOR = 'HOME' THEN '0' ELSE '1' END"}]
}
```
Complete example: `docs/examples/recon_pgw_vs_ncc_hourly_with_detail.example.json`.
Run `--dry-run` first: it shows the bytes the drill-down would scan.

## `dashboard` (the reconciliation's dashboard, optional)
Every setting is optional; a definition without this block still gets a working dashboard (title = `recon_id`, chart of the first measure, table with every dimension and measure). Full description: `docs/RECON_DASHBOARD.md`. The nested `alarms` object (drill-down sequence, page size, sort, default view, labels) configures the Alarm Dashboard: `docs/ALARM_DASHBOARD.md`.
| setting | default | meaning |
|---|---|---|
| `title` | `recon_id` | page title |
| `default_range.days` | `1` | the period the dashboard opens on: 1 = Day, up to 7 = Week, up to 31 = Month, else Year |
| `chart.type` | `bar` | `bar` or `line`: side A and side B per window |
| `chart.measures` | the first measure | measures the user can chart (a selector appears when there are several) |
| `table.measures` | all | measures shown in the table |
| `table.show` | `["a", "b", "diff", "diff_pct"]` | per measure: side A, side B, difference (B - A), difference % |
| `labels` | dimension / measure labels, the side labels | `{dimensions: {name: text}, measures: {name: text}, a: text, b: text}` |
| `alarms_link` | `{"enabled": true, "label": "Alarms"}` | the button to this reconciliation's alarms |
Names must exist in the definition; unknown settings and wrong types are refused like everywhere else. `<` is refused in any definition text.

## Mistakes are refused, not ignored
`recon-put` rejects a setting it does not know (a typo such as `pct_tolerance`, or `where` at the top level instead of inside `side_a` / `side_b`) and says which settings are allowed. Keys starting with `_` and `description` / `comment` are free text.
In a run, a stored definition that is invalid (for example one stored before this check) is **skipped with its problems in the log**, the other recons still run, and the exit code is 1 so it is noticed.


## GUI editing

Users with Reconciliation **Edit** permission can create and edit definitions from the PRISM GUI. Each successful save inserts a new row in `prism_recon_definition`; earlier versions remain available under History. The GUI submits the documented definition fields to `ConfigStore.put_recon`, which calls the same `recon_logic.validate_definition` used by the runner. Dimensions, measures and the optional `detail` block are edited as JSON arrays/objects so SQL expressions and advanced detail settings remain available without restricting their shape.
