# Reconciliation Dashboard

Code: `gui/recon_dash.py` (state, queries, chart, routes), templates `recon_dash.html` / `recon_dash_index.html`, configuration in `orchestrator/recon_logic.py` (`_validate_dashboard`, `_dashboard_defaults`),
demo data `gui/demo_recon.py`. Tests: `python tests/test_gui_recon_dash.py`.

## What it is
ONE implementation, configured per reconciliation. `GET /recon-dashboards` lists the reconciliations; `GET /recon-dashboards/<recon_id>` shows side A against side B,
**computed live from the two aggregate tables of the definition** (`side_a.table`, `side_b.table`, with the definition's own measure and dimension expressions). It no longer reads the stored result
table (`recon_result`): the page shows the data the reconciliation compares, also for periods the reconciliation has not run over.

* **Chart:** bars (or lines, `chart.type`) for A and B on the left axis, the **% difference line** on the right axis, and threshold lines: High and Medium from `severity.high_pct` / `medium_pct`,
  Low from the shown measure's `pct_tol` (only when it is above 0). Tabs switch the measure when `chart.measures` has more than one.
* **Table:** one row per bar with, per configured table measure, A, B, difference (B - A) and difference %; the last column counts active alarms.

## Drill-down (every bar is a plain link, no JavaScript)
| Selector | One bar is | Click a bar |
|---|---|---|
| Year | a month | opens that month |
| Month / Week | a day | opens that day |
| Day | an hour | selects that hour: bars become the values of the **first dimension** |
| (hour selected) dimension level n | a value of dimension n | keeps the value, shows the **next dimension** |
| last dimension | a value | no deeper level |

The dimension order is `dashboard.alarms.drilldown` without `window` (default: the definition's order). Previous / next arrows and a date field move the period; a breadcrumb
("Week 30 Nov – 06 Dec › 2026-12-03 05:00 › Roaming Type = x") goes back up one level per click. For a reconciliation whose grain is coarser than an hour, bars are never finer than the grain
(a DAY reconciliation: a day is the last time level). Dimension levels show the 40 largest values.

## Alarms from the dashboard
* A **red number on a bar** = active alarms (PENDING / OPEN / ACKNOWLEDGED; **DIRTY never**) in exactly that scope. Clicking it opens the **alarm list** (`/alarms`) with the same
  dates, hour and dimension values (`date_from`, `date_to`, `hour`, `dim.<NAME>=value`), so only those alarms are listed. The list names what is mismatched: every alarm row shows its breached measures
  with the A and B value and the difference %.
* The **Alarms (n active)** button opens the **Alarm Dashboard** of this view (dates, hour and the chosen dimension values as its drill levels). Needs the Alarms module and `alarms_link.enabled`.

## Validation (all server-side)
`period` (year/month/week/day), `at` (YYYY-MM-DD, 2000-2100), `hour` (a window of the reconciliation inside the period; needs a dimension to drill into), `dv` (dimension values, only with an hour, at most
levels-1, at most 200 characters), `measure` (one of the chart measures). A bad value is ignored with a message; values are only ever query parameters; identifiers in the SQL come only from the validated
definition. Links of the earlier dashboard (`date_from`, `date_to`, `hour`) still work.

## How it is queried
Per page view: one query on the two aggregate tables (`WITH a AS (...), b AS (...) ... FULL OUTER JOIN`, grouped by the time bucket, or by the dimension value of the current level with the chosen
values as filters; time and `where` filters of each side from the definition so partitions are pruned) and, with the Alarms module, one on `recon_alarm` for the markers. The runner is Dashboard Studio's
`dash_exec.BigQueryRunner` (5 GiB cap, 25 s timeout, 4 concurrent, CMEK). Each side is shown only if it has rows: when one side has none the page says which and what to check
(is the data of the period loaded; `side_a/side_b.table`, `where`, `window_expr`).

## Permissions
Module **Recon dashboards** = View plus the user's own **Recon data** = View (`data_recon`). **New requirement:** the GUI's service account needs **BigQuery Data Viewer on the dataset(s) of
`side_a.table` / `side_b.table`** (before, only the control dataset was read). Run `seed-roles` after the first deploy of this feature set.

## Configuration
Unchanged. Keys that no longer have an effect on this page: `table.dimensions`, `table.page_size`, `table.sort`, `time_label`, `max_days`, `default_range` (only `default_range.days` picks the starting period:
1 = Day, up to 7 = Week, up to 31 = Month, else Year). They stay valid so existing definitions keep working.

## Not verified here
The queries were not run on BigQuery (text and parameters are tested; the demo runner computes the answer from the query's structured spec). Open a dashboard on real data and compare one bar with a
hand-written `SELECT` on the aggregate tables. The page was exercised through Flask's test client, not in a browser.
