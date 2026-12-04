# PRISM release R1-R6: final delivery notes

Baseline: the uploaded PRISM ZIP. Requirements: `docs/PRISM_Implementation_Prompt.md` (unchanged). Per-release details are in the docs listed below; this page is the consolidated deployment, RBAC, verification and limitations view.

| Release | Scope | Docs |
|---|---|---|
| R1 | Alarm model: one alarm per window x dimension key, measure priority, full item snapshots (OK measures too), DIRTY lifecycle, no 500-item cap, migration | `RECON_ALARMS.md`, `RECON_DEFINITION.md` |
| R2 | Detail Recon engine: duplicate-aware matching, five statuses, persistent CDR-level results per alarm id, async worker + reaper, 200 GB guard, Admin override, history, audited deletion | `RECON_DETAIL.md` |
| R3 | Detail Recon GUI, roles, backend RBAC, CSRF, safe errors | `GUI_DETAIL_RECON.md` |
| R4 | Configurable Reconciliation Dashboard (hourly A-vs-B, aggregate table) | `RECON_DASHBOARD.md` |
| R5 | Alarm Dashboard with per-reconciliation drill-down | `ALARM_DASHBOARD.md` |
| R6 | Verification, consolidated docs (this page), final ZIP | this page |

## Roles and permissions (`gui/rbac.py`; enforced in the routes, buttons are only cosmetic)
| Module | Level | Gives |
|---|---|---|
| `alarms` | View | Alarm list and **Alarm Dashboard** (no extra module for R5) |
| `detail_recon` | View / Edit | View = open current and historical results. Edit = start a run |
| `detail_admin` | Edit | Authorise a run above the scan limit (reason required) and delete historical runs; both audited |
| `recon_dash` (+ the user's own `data_recon`) | View | Reconciliation Dashboards |
Built-in roles: **business-analyst** (alarms View, detail_recon Edit), **viewer** and **operator** (alarms + results, cannot run), **admin** (everything incl. overrides and deletion). Custom roles get No access to the new modules until set.
Unchanged: local sign-in, sessions, lock-out, password rules, CSRF on every POST. Unauthenticated requests go to the sign-in page. Forged dimension keys, windows, reconciliation ids, byte limits and drill-down values are refused server-side (tests: `test_gui_detail.py` 3-4, `test_gui_alarm_dash.py` 7).

## Deployment order (cumulative; run from the repository root)
1. `bq query --use_legacy_sql=false < sql/ddl_recon_alarm_v2.sql`  (additive columns, `recon_alarm_item`, SUPERSEDED -> DIRTY, view; safe to run twice)
2. `bq query --use_legacy_sql=false < sql/ddl_recon_detail_v2.sql`  (additive columns, `recon_detail_result`, `recon_detail_audit`, DONE -> COMPLETED; safe to run twice)
3. Run `python tests/check_worker_imports.py`, `check_orchestrator_imports.py`, `check_gui_imports.py`; build and deploy the **orchestrator** image, then the **GUI** image (the GUI image already copies `gui/*.py`, `recon_logic.py`, `detail_recon.py`).
4. Schedule `recon_runner.py detail-worker` every minute (Detail Recon runs asynchronously; it also reaps stale jobs).
5. `python gui/manage.py seed-roles` (creates `business-analyst`, adds the new modules to built-in roles). R5 adds no module, so this is only needed when upgrading from before R3.
6. Give users roles. Grant the GUI service account read access to `recon_alarm`, `recon_alarm_item` (Alarm Dashboard) and the existing recon / detail tables.
7. Optional: add `dashboard` (R4) and `dashboard.alarms` (R5) blocks to reconciliation definitions (`docs/examples/recon_full_reference.json`). Definitions without them get complete defaults.
Fresh installs need only `sql/ddl_recon.sql` (+ the two v2 files, which are no-ops on top of it where columns already exist). No backfill is required: alarms of the earlier per-window model keep a NULL dimension key and are retired on the first re-evaluation of their window.
**Rollback / mitigation:** nothing is dropped; the migrations only add. Redeploying the previous images works with the new tables and columns. Only the state rename is a data change; the optional reverse `UPDATE` is commented at the end of `ddl_recon_alarm_v2.sql` and must only be run together with the old orchestrator.

## Verification performed in the build sandbox (no Google access)
Every `tests/test_*.py` and `tests/check_*.py` was run as `python tests/<file>.py` from the repository root, plus `python -m pytest -q tests/test_recon_form.py tests/test_recon.py tests/test_recon_changed.py tests/test_recon_detail.py`:
all pass, including `test_gui_browser.py` (real Chromium, ECharts) and the three import checks. **Not passed: `tests/test_pgw_local.py`** - it needs the `apache_beam` package, which is not installed here (environment, not a code regression; it failed identically on the unmodified baseline).
Prompt section 9 coverage: 9.1 `test_recon_alarms.py`; 9.2 `test_recon_detail_engine.py`, `test_gui_detail.py`; 9.3 `test_gui_recon_dash.py`, `test_gui_alarm_dash.py` (+ Studio regression in `test_gui_dashboards.py`, `test_gui_phase2.py`); 9.4 `test_gui_detail.py`, `test_gui_alarm_dash.py`, `test_gui_auth.py`; 9.5 the three `check_*_imports.py`.
"Loading" states: the dashboards are server-rendered (no client-side loading spinner); the Detail Recon page shows QUEUED / RUNNING and refreshes itself.

## NOT verified (needs your GCP environment)
* The two migrations were checked textually (additive, idempotent, CMEK key and naming as in `ddl_recon.sql`), not executed.
* None of the BigQuery SQL was executed: alarm write transaction, Detail Recon query and dry-run estimate, worker / reaper, Reconciliation Dashboard and Alarm Dashboard queries. They are verified by text, parameters and in-memory stand-ins.
* Nothing ran on Cloud Run; the GUI was exercised with Flask's test client (and one Chromium run for Studio charts). The new dashboards were not opened in a browser.
* Real data volume / cost of the dashboard queries (they are partition-filtered and byte-capped by the existing runner).

## Known limitations
* On an error, Run Detail Recon returns to the plain alarm list (R3 behaviour), not to the Alarm Dashboard.
* Alarms of the earlier per-window model show "(null)" for dimensions in the Alarm Dashboard drill-down.
* A drill-down path is validated as a whole (all-or-nothing); a stale path after data changes is dropped with a message.
* The Alarm Dashboard time chart shows at most 400 windows with alarms.
* Retention: results never expire; only an Admin deletes them (audited). No automatic retention job.

## Files
R5 (exact, against the R4 ZIP) - new: `gui/alarm_dash.py`, `gui/demo_alarms.py`, `gui/templates/alarm_dash.html`, `gui/templates/alarm_dash_index.html`, `docs/ALARM_DASHBOARD.md`, `docs/FINAL_DELIVERY.md`, `tests/test_gui_alarm_dash.py`;
changed: `orchestrator/recon_logic.py`, `orchestrator/detail_recon.py` (`latest_runs`), `gui/app.py`, `gui/recon_dash.py`, `gui/demo.py`, `gui/demo_recon.py`, `gui/static/prism.css`, `tests/test_gui_recon_dash.py`, `docs/RECON_DASHBOARD.md`, `docs/RECON_DEFINITION.md`, `docs/IMPLEMENTATION_STATUS.md`, `docs/examples/recon_full_reference.json`.
R1-R4: the code and test files are named at the top of `docs/RECON_ALARMS.md`, `RECON_DETAIL.md`, `GUI_DETAIL_RECON.md` and `RECON_DASHBOARD.md` (no diff against the original baseline was available in the R5/R6 sessions); migrations `sql/ddl_recon_alarm_v2.sql`, `sql/ddl_recon_detail_v2.sql`.
