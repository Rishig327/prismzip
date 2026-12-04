# Alarms and Detail Recon in the GUI

Release 3. Code: `gui/detail_routes.py` (routes), `gui/detail_gui.py` (BigQuery adapter), `gui/demo_detail.py` (in-memory store for the demo and tests), `gui/rbac.py` (modules, roles),
templates `alarms.html`, `detail_results.html`; the rules themselves live in `orchestrator/detail_recon.py` (`docs/RECON_DETAIL.md`).
Tests: `python tests/test_gui_detail.py`. The pages are server-rendered, no JavaScript; a running request refreshes the page with `<meta refresh>`.

## Pages
| page | permission | what it does |
|---|---|---|
| `GET /alarms` (nav: **Alarms**) | Alarms >= View | alarms of the last 7/30/90/365 days, filter by state view and reconciliation, paged. Per row: **Run Detail Recon** and **See Results**, and the status of the alarm's latest run. `DIRTY` and `RESOLVED` alarms are only under *History* |
| `POST /alarms/<alarm>/detail/run` | Detail Recon >= Edit | queues a run for that alarm (the form carries only a CSRF token and, for administrators, `override_reason`) |
| `GET /alarms/<alarm>/detail` | Detail Recon >= View | **See Results**: opens the latest COMPLETED run of THIS alarm by itself; `?run=` opens any run of this alarm (a run id of another alarm is 404). History list + dropdown, five-status summary (duplicate keys and duplicate records shown separately), status filter, matching-key search, source-record-id search, server-side pages of 50 |
| `POST /alarms/<alarm>/detail/<request>/delete` | Detail Recon admin >= Edit | removes the results of a finished run (reason required, audited); the request stays in the history |

States shown: no run yet (explanation + action for those who may run), queued, running (both auto-refresh), failed (generic text + request id; the raw error never reaches the page), refused by the scan limit
(estimate, limit, reason; override form for administrators only), completed with results, completed without records, filter without matches, deleted run, and a load error (generic text, retry link).

## Roles (existing roles unchanged)
| role | Alarms | Detail Recon | Detail Recon admin | means |
|---|---|---|---|---|
| `business-analyst` (new built-in) | View | **Edit** | none | view alarms, run Detail Recon, read current and historical results. Also View on sources, recon, dashboards, pipeline and recon data |
| `viewer` | View | View | none | view alarms and results, cannot run |
| `operator` | View | View | none | same as viewer for Detail Recon (it costs money to run, so not granted by default) |
| `admin` | View | Edit | Edit | everything above, plus: run above the scan limit with a reason, delete historical runs |
| `code-editor`, `code-approver`, `dashboard-*`, custom roles | none | none | none | unchanged; grant the modules in *Roles* if needed |

"Admin" rights for overrides and deletion are the module **Detail Recon admin = Edit**, so a custom role or a per-user override can be given exactly that. Levels never exceed a module's maximum.

## Enforced on the server
* Authentication and the session rules (30 minutes idle, 8 hours absolute) are the existing ones. Anonymous requests go to sign-in. **Every POST needs the session's CSRF token** (existing gate in `app.py`).
* Each route has its permission check (`@need`); hiding a button is cosmetic. Refusals are in the audit log (`ACCESS_DENIED`).
* **The scope of a run is never taken from the browser.** Reconciliation, window and dimension values are read from the alarm row; the run form accepts only `override_reason`.
  Any other form field or query parameter (a dimension key, window, reconciliation id, byte limit, a user or admin flag) gives 400 and an audit event `DETAIL_RECON_REJECTED`; nothing is queued.
  Alarm ids, request ids, status filters and page numbers are validated; bad ids are 404.
* The scan limit is enforced in the service: the estimate is a BigQuery dry run, the limit comes from the definition, an override needs Detail Recon admin AND a reason, and BigQuery gets the byte cap too.
* Errors shown to users are the service's own safe messages or a generic text; the exception is logged. The raw `error` of a failed run is stripped by the service before the GUI sees it.
* Audit (GUI audit log): `DETAIL_RECON_REQUESTED` (user, alarm, reconciliation, window, request, status, estimate, limit, override), `DETAIL_LIMIT_OVERRIDE` (+ reason), `DETAIL_OVERRIDE_DENIED`,
  `DETAIL_RECON_DUPLICATE`, `DETAIL_RECON_REJECTED`, `DETAIL_RUN_DELETED` (+ reason). The service also writes `recon_detail_audit` (start, finish, failure, stale, deletion ...).

## Deploying
1. Releases 1 and 2 first (migrations `ddl_recon_alarm_v2.sql`, `ddl_recon_detail_v2.sql`, orchestrator image, scheduled `detail-worker`). Without the worker a request stays queued.
2. Build the GUI image again: `gui/Dockerfile` now also copies `orchestrator/recon_logic.py` and `orchestrator/detail_recon.py` (the GUI already imported `recon_logic` for the reconciliation editor; the image did not contain it, which `tests/check_gui_imports.py` reported).
3. IAM of the GUI service account: Data Editor on `recon_detail_request` and `recon_detail_audit` (it inserts requests and audit rows), Data Viewer on `recon_alarm`, `recon_detail_result`, `file_registry`; Job User (also for the dry run).
4. `python gui/manage.py seed-roles` (adds the modules and the Business Analyst role; stored roles do not know the new modules, so nobody sees the page before this).
5. Give people the role in *Users*.
Rollback: redeploy the previous GUI image; the new roles / modules are ignored by it.

## Not verified here
The pages were exercised through Flask's test client with in-memory stores, not in a browser, and not against BigQuery or Cloud Run. Please click through `PRISM_GUI_DEV=1 python gui/app.py`
(users `analyst1`, `viewer1`, `operator1`, `admin` with the printed password; the demo "worker" runs a request at once and fabricates a result) and then once against the real tables.
