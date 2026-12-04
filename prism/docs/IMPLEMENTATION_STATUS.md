# Implementation status and hand-over

This file lets a new session continue without any other upload. The requirements are in `docs/PRISM_Implementation_Prompt.md` (the original prompt, unchanged).
Rule used throughout: staged releases, each one a complete, runnable source tree; nothing claimed as verified on GCP unless it was run there.

## Where things stand
| Release | Scope (prompt section) | State | Main docs |
|---|---|---|---|
| R1 | Alarm model: dimension-key identity, measure priority, full item snapshots, DIRTY lifecycle, migration (4, 8) | **done** | `docs/RECON_ALARMS.md` |
| R2 | Detail Recon engine: duplicate-aware matching, five statuses, persistent results, async worker, 200 GB guard, Admin override, history (3, 8) | **done** | `docs/RECON_DETAIL.md` |
| R3 | Detail Recon GUI, roles (Business Analyst / Viewer / Admin), RBAC and security tests (3, 7) | **done** | `docs/GUI_DETAIL_RECON.md` |
| R4 | Configurable Reconciliation Dashboard (5) | **done** | `docs/RECON_DASHBOARD.md` |
| R5 | Alarm Dashboard + alarm-level drill-down (6) | **done** | `docs/ALARM_DASHBOARD.md` |
| R6 | Final verification, remaining docs, consolidated deployment notes, final ZIP + report (9, 10, 11) | **done** | `docs/FINAL_DELIVERY.md` |

## What R5 had to deliver (prompt section 6) - delivered, see `docs/ALARM_DASHBOARD.md`
* Per-reconciliation Alarm Dashboard from the same template system: summaries and charts based on real data that respect the active filters: active alarm count, distribution by type and by priority,
  alarm count over time, affected dimension distribution, measure-level breach information (from `recon_alarm_item`).
* **Exclude `DIRTY` alarms** from operational counts, charts and table; do not silently exclude other states; document the rule.
* Table: Alarm ID, reconciliation, alarm name, type, priority, window, dimension key, status, created timestamp, Detail Recon actions; server-side filtering, sorting, pagination.
* Honour the context from the Reconciliation Dashboard (`recon`, `date_from`, `date_to`, `hour`): an hour filters the table to that hour. Use `recon_dash.parse_range` (already validates; do not re-implement).
* **Dimension drill-down on this dashboard only**, sequence configurable per reconciliation (example: Hour > Country > Operator > Service > Event Type), no hard-coded names, fields/values validated server-side
  against the definition and real data, stays inside the reconciliation and time context, back / reset and a clear context display, no extra aggregate-breakdown stage.
* `Run Detail Recon` and `See Results` on the right alarm rows with the selected alarm id, backend RBAC (reuse `detail_run` / `detail_results` routes of R3).
* Tests (prompt 9.3): same renderer for two reconciliations, filters, DIRTY excluded, drill-down configurable and bounded, correct alarm/history for the buttons, empty/error/pagination states, regression of existing dashboards.

## Contracts R5 kept
* R5 changes: Alarms button now targets `/alarm-dashboards/<recon_id>` (same date/hour parameters); `/alarms?recon=` list unchanged; `dashboard.alarms` block added; `DetailRecon.latest_runs` added; new files `gui/alarm_dash.py`, `gui/demo_alarms.py`, two templates, `tests/test_gui_alarm_dash.py`. No new permission module.
* Alarms link from the dashboard: `/alarms?recon=<id>&date_from=YYYY-MM-DD&date_to=YYYY-MM-DD[&hour=YYYYMMDDHH]` (the R3 alarm list already accepts it). R5 may move the target; keep the parameters.
* Dashboard configuration lives in the definition's `dashboard` block (`recon_logic._validate_dashboard` / `_dashboard_defaults`; editor field `dashboard_json` in `gui/recon_form.py`).
  Suggested place for R5 settings: a new `dashboard.alarms` object (drill-down sequence as a list of dimension names, page size, default sort, labels) validated the same way, names checked against the definition.
* Alarm identity = recon x window x `dim_key` (JSON text; `dim_key_hash` = SHA-256). Alarm states: PENDING, OPEN, ACKNOWLEDGED, SUPPRESSED, RESOLVED, DIRTY. Operational = PENDING / OPEN / ACKNOWLEDGED.
* Detail Recon: only the service (`orchestrator/detail_recon.py`) decides scope, cost and override; the GUI never passes scope. Routes: `POST /alarms/<alarm>/detail/run`, `GET /alarms/<alarm>/detail`.
* New permission modules so far: `alarms`, `detail_recon`, `detail_admin`, `recon_dash`; built-in role `business-analyst`. After deploying run `python gui/manage.py seed-roles`.

## Decisions taken where the prompt and the code needed a choice (all documented in the docs above)
* Schedule-mode alarms: identical evaluated numbers = the same evaluation (counter + PENDING -> OPEN), different numbers = old alarm DIRTY + new alarm; `trigger: changed` always creates a new alarm.
* A duplicated detail key is `DUPLICATE_KEY` (the old drill-down summed rows per key). Put distinguishing columns into `detail.key`.
* The old 90-day `recon_detail_summary` / `recon_detail_sample` tables are untouched and no longer written; the new result / request / audit tables have no expiry.
* The GUI command-line / operator acts as administrator for scan-limit overrides and deletion (audited); in the GUI the module `detail_admin` decides.
* Operator role: view-only for Detail Recon. Reconciliation Dashboard needs `recon_dash` AND the user's own `data_recon`.
* Dashboard configuration is stored in the reconciliation definition (no new table); the Reconciliation Dashboard has its own two queries because Studio's catalog cannot express JSON dimensions.

## Tests (run from the repository root: `python tests/<file>.py`)
All pass in the last full run except `tests/test_pgw_local.py`, which needs the `apache_beam` package (not installed in the build sandbox; it failed identically before any change).
`tests/test_recon_form.py` is written for pytest, which was not installable there: its four functions were executed directly and passed; under pytest it should simply run.
New / extended in this work: `test_recon_alarms.py`, `test_recon_detail_engine.py`, `test_gui_detail.py`, `test_gui_recon_dash.py` (+ updated `test_recon.py`, `test_recon_changed.py`, `test_recon_detail.py`, `test_gui_auth.py`, `check_gui_imports.py`).

## Not verified on GCP (needs your environment)
Migrations (`sql/ddl_recon_alarm_v2.sql`, `sql/ddl_recon_detail_v2.sql`) were checked textually, not run. The alarm write transaction, the Detail Recon query, the dry-run cost estimate, the worker / reaper and the two dashboard
queries were tested by their text and with in-memory stand-ins, not on BigQuery. The GUI was exercised with Flask's test client, charts were inspected once as rendered images, nothing was opened in a browser or on Cloud Run.

## Cumulative deployment order
1. `sql/ddl_recon_alarm_v2.sql`  2. `sql/ddl_recon_detail_v2.sql`  3. deploy the orchestrator image  4. schedule `recon_runner.py detail-worker` every minute  5. deploy the GUI image
6. `python gui/manage.py seed-roles`  7. give users roles (`business-analyst`, `viewer`, ...)  8. optionally add `dashboard` blocks to reconciliation definitions.
Fresh installs need only `sql/ddl_recon.sql`. Rollback notes are in each release's doc.

## How to continue
All six releases are done. Read `docs/FINAL_DELIVERY.md` for deployment order, verification status and what still needs GCP verification.
