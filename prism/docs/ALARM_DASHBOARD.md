# Alarm Dashboard (Release 5)

Code: `gui/alarm_dash.py` (queries, validation, charts, routes), templates `alarm_dash.html` / `alarm_dash_index.html`, configuration in `orchestrator/recon_logic.py` (`_validate_alarm_dash`, defaults in `_dashboard_defaults`),
demo data `gui/demo_alarms.py`. Tests: `python tests/test_gui_alarm_dash.py`.

Pages: `/alarm-dashboards` (one tile per reconciliation) and `/alarm-dashboards/<recon_id>`. One implementation for every reconciliation; nothing in it names a source, dimension or measure.

## What it shows (all from `recon_alarm` / `recon_alarm_item`, all respecting the active filters and the drill-down path)
Tiles (active = pending + open + acknowledged; each state; total in view), alarms per window (stacked active / other, a click selects the hour), by type, by priority (label = the measure with that priority),
affected-dimension distribution (selector limited to `distribution_dimensions`, top N), measure-level breaches (breached / OK counts, max and average deviation %, sum of |difference| from the alarm items),
the drill-down, and the alarm table (Alarm ID, reconciliation, name, type, priority, window, dimension key, status, created, Detail Recon actions; server-side sort and pagination).

## The state rule
**DIRTY alarms are never read** (replaced by a newer evaluation of the same key = history). Every other state (PENDING, OPEN, ACKNOWLEDGED, SUPPRESSED, RESOLVED) is counted and listed by default
(`default_view: "all"`); nothing else is excluded silently. The state filter narrows the view visibly (`active`, or one state); `state=DIRTY` in the URL is refused with a message. The query builders raise on any state list containing DIRTY.

## Configuration: `dashboard.alarms` (all optional; names are checked against the definition)
| Setting | Default | Meaning |
|---|---|---|
| `drilldown` | `["window"] + all dimensions` | Ordered levels. Dimension names of this reconciliation; the reserved `window` (the time level) may only be first. `[]` switches the drill-down off. Max 8 levels. |
| `distribution_dimensions` | all dimensions | Dimensions offered in the "Affected" chart. |
| `top_n` | 10 | Values shown there (3-25). |
| `page_size` | 25 | 5-200. |
| `sort` | `{by: created, dir: desc}` | `by` one of created, window, priority, state, type, name, severity, alarm_id. |
| `default_view` | `all` | `all` (everything but DIRTY) or `active`. |
| `labels` | `{title: "<dashboard title> · alarms", dimensions: dashboard labels}` | Title and dimension labels of this page. |
Examples: `docs/examples/recon_full_reference.json` and `DEMO_RAW_2` in `gui/demo_recon.py` (Hour > Service line > Switch > Route, page size 5, sorted by priority).

## Drill-down (this dashboard only)
The sequence comes from the definition. The level shown is selected by how many values are already chosen; **the browser never names a field**, it only sends values (`dd`, repeated). A `window` level selects the hour (same `hour`
parameter as the Reconciliation Dashboard); dimension values are checked for shape, bounded by the number of levels, and verified by one COUNT query against the real non-DIRTY alarms of this reconciliation and time context.
A path that does not exist is dropped with a message and an audit entry (`ALARM_DASH_REJECTED`). Every query carries the reconciliation id and the date / hour bounds; the path is part of every number and of the table.
Breadcrumbs go back to any level, "Back one level" and "Reset drill-down" are always shown when relevant. There is no extra aggregate-breakdown stage.

## Context and navigation
The Alarms button of the Reconciliation Dashboard now opens `/alarm-dashboards/<recon_id>?date_from=&date_to=[&hour=]` (parameters unchanged; the reconciliation moved into the path). Date and hour are validated by
`recon_dash.parse_range`. The plain list `/alarms?recon=...` still accepts the same parameters. The way back to the Reconciliation Dashboard keeps them.

## Buttons and permissions
The page needs module **Alarms** (View); no new permission module, no `seed-roles` needed for R5. Actions are icon buttons: a **play** icon (tooltip "Run Detail Recon") posts to the R3 route `detail_run` with the row's alarm id (CSRF; backend needs `detail_recon` Edit; disabled while a run is queued or running), an **eye** icon (tooltip "See Detail Recon results") links to `detail_results` and is **disabled until the alarm has at least one run**. There is no run-count column. Shared macro: `gui/templates/_detail_actions.html` (also used by `/alarms`).
Buttons appear only when the reconciliation has a `detail` section; a run in progress shows its status instead of a second button. On an error `detail_run` still returns to the plain alarm list (R3 behaviour).
The GUI service account needs read access to `recon_alarm` and `recon_alarm_item`.

## Limits worth knowing
* Not run on BigQuery: SQL is verified by text and parameters; the demo runner computes answers from the query's structured spec.
* Time chart: at most 400 windows with alarms (the date range limits already keep it below).
* Alarms of the earlier per-window model (no dimension key) show "(null)" for every dimension in the drill-down.
