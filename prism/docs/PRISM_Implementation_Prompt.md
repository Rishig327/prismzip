# PRISM Reconciliation, Alarm, Detail Recon and Dashboard Implementation Prompt

You are a senior Python, GCP, BigQuery, data engineering and full-stack engineer. Your task is to extend the **uploaded PRISM source ZIP** using the requirements below.

## 1. Core instructions

- Treat the uploaded PRISM ZIP as the authoritative baseline.
- First inspect the complete repository, documentation, configuration examples, database schemas/DDL, routes, services, tests and deployment scripts.
- Do not start by rewriting the application or creating a separate framework.
- Preserve the existing architecture, naming conventions, authentication, RBAC, UI style, GCP integrations and working functionality.
- Reuse existing modules and abstractions wherever practical.
- Before editing, identify the exact files/functions/schema involved and provide a concise implementation plan based on the actual code.
- Never perform blind text replacements. Inspect full functions and assert code anchors are present and unique before editing.
- Keep business logic separate from GUI code.
- Use parameterised BigQuery SQL. Validate identifiers and dimension keys on the server against the active reconciliation definition. Never trust browser-supplied SQL, table names, columns or dimension values.
- Apply partition/window filters to detail scans.
- Do not swallow exceptions. Add useful logs without exposing sensitive data.
- Avoid unnecessary dependencies.
- Make database migrations safe and repeatable. Do not drop or overwrite historical data.
- Run the existing tests and add tests for every new rule. Report precisely what passed and failed.
- Do not claim that GCP/BigQuery execution has been verified unless it was actually run in the target environment.
- If the code conflicts with a requirement or a required field is missing, explain the discrepancy and propose a safe implementation before making an assumption.

## 2. Scope

Implement:
1. Alarm identity, measure priority, alarm-item snapshots and lifecycle.
2. Detail Recon matching, duplicate detection, persistent CDR-level results, asynchronous execution and history.
3. Detail Recon GUI actions and result/history screens.
4. Configurable per-reconciliation operational dashboards.
5. Configurable per-reconciliation alarm dashboards and alarm-level drill-down.
6. Database migrations, RBAC enforcement, tests and documentation.

Explicitly out of scope:
- Business-user acknowledgement workflow.
- Business-user resolution workflow.
- Automatic resolution of alarms.
- Profile Integrity (PI) logic.
- A separate hardcoded dashboard implementation for every reconciliation.
- Dimension drill-down on the main Reconciliation Dashboard.
- Alarm layout snapshots.
- A new arbitrary matching mechanism outside the existing reconciliation definition.
- A separate aggregate-breakdown stage.

The existing `detail.key` configuration is the matching key. Do not add a second independent matching-key configuration.

## 3. Alarm model and business logic

### 3.1 Alarm identity
Create at most one alarm per:
- reconciliation ID,
- reconciliation window,
- dimension key (including its configured dimension values).

Different dimension keys in the same reconciliation/window must be able to create separate alarms. Multiple breached measures for the same dimension key must produce only one alarm for that evaluation.

Inspect the existing schema and define a stable, collision-safe representation for dimension key identity. Do not rely on ambiguous string concatenation.

### 3.2 Alarm types
For Usage Control, support:
- `MISMATCH`
- `MISSING_IN_A`
- `MISSING_IN_B`

`MIXED` is not meaningful and must be removed or safely mapped away. Do not implement PI alarm logic in this phase. Validate exact source-presence mapping against the existing code and documentation.

### 3.3 Measure priority and alarm name
- Every measure in the reconciliation definition must support a configurable priority.
- Priority `1` is highest.
- Alarm names are measure-specific, e.g. `Count Mismatch`, `Volume Mismatch`, `Charge Mismatch`.
- If multiple measures breach for the same dimension key, create one alarm.
- The highest-priority breached measure determines the alarm name and alarm priority.
- Store and display all configured measures for that alarm key, including measures that passed their thresholds.
- Example: Count P1 and Volume P2 both breach -> one `Count Mismatch` alarm with priority 1; both measures appear in alarm items.
- If Count passes and Volume breaches -> `Volume Mismatch`.

Provide a safe default for existing definitions that do not yet specify priorities, document it, and make the migration backward-compatible.

### 3.4 Alarm items: full evaluation snapshot
Store one item for every configured measure evaluated for the alarm key, whether `BREACHED` or `OK`.

Persist enough immutable evaluation data to reproduce what was evaluated at that time:
- alarm ID,
- reconciliation ID,
- reconciliation window,
- dimension key and dimension values,
- measure identifier/name,
- source A value,
- source B value,
- difference,
- difference percentage where applicable,
- configured threshold,
- actual deviation/value used for threshold evaluation,
- item status (`BREACHED` or `OK`),
- creation/evaluation timestamp,
- any necessary source/result linkage.

Do not impose a 500-item cap. Remove artificial caps and pagination/truncation in the write path. Use practical database-safe batching where needed.

### 3.5 Alarm lifecycle
Support these states:
- `PENDING` — preserve existing required-runs semantics.
- `OPEN`
- `ACKNOWLEDGED`
- `RESOLVED`
- `DIRTY`

Use `DIRTY` instead of `SUPERSEDED`. Migrate old values safely; do not delete history.

Re-evaluation for the same reconciliation/window/dimension key:
- If a new evaluation breaches, mark the previous non-resolved actionable alarm for that key as `DIRTY`, then create a new alarm for the new breach evaluation.
- This applies even if the measure/name is identical.
- If the new evaluation has no breach, mark the previous non-resolved actionable alarm for that key as `DIRTY` and create no new alarm.
- `RESOLVED` alarms remain `RESOLVED` permanently. A future breach creates a new alarm; never modify the resolved record.
- Do not auto-resolve alarms based on new data.
- Keep DIRTY records for audit/history, but exclude them from operational alarm dashboards, charts, tables and counts.
- Preserve the existing PENDING behaviour unless the code inspection reveals a conflict; document any required adjustment.

Example:
- Run 1: Count breach -> ALM001 OPEN.
- Run 2: Count breach -> ALM001 DIRTY, ALM002 OPEN.
- Run 3: Count breach -> ALM002 DIRTY, ALM003 OPEN.
- Run 4: Volume breach -> ALM003 DIRTY, ALM004 OPEN.

Ensure transactional/concurrency-safe behaviour so overlapping reconciliation runs cannot create duplicate active alarms for the same identity/evaluation. Use the database's supported transaction/locking/idempotency mechanisms where available.

### 3.6 Historical alarm rendering
- Do not store a full layout snapshot on each alarm.
- Render historical alarms using the current reconciliation definition.
- Fields present in the current definition but absent in old alarm data should show blank/NULL.
- Historical fields removed from the current definition should not be rendered.
- Do not add a redundant alarm `layout` field.

## 4. Detail Reconciliation

### 4.1 Invocation and selection context
The user starts Detail Recon from a selected alarm. Capture:
- selected alarm ID,
- reconciliation ID,
- reconciliation window,
- dimension key,
- dimension values.

Use the existing `detail.key` in `prism_recon_definition`. Use the definition's configured source tables, window expressions, partitions, filters, dimensions and comparison/value fields.

Fetch source A and source B data for the selected reconciliation/window/dimension context. Match using the configured detail key. Compare only configured comparison fields.

### 4.2 Alarm association and history isolation
Several alarm IDs may share the same reconciliation/window/dimension key due to repeated evaluations. Source records may therefore be identical for different alarm IDs, but every request, run and result must be associated with the alarm ID selected by the user.

- Source data selection is based on reconciliation/window/dimension key.
- Run metadata and history are associated with the selected alarm ID and unique request/run ID.
- Never mix history for different alarm IDs, even when their source key/window is identical.
- Do not unnecessarily duplicate source CDR data.

### 4.3 Record-level statuses
Every source record/result must be classified as one of:
- `MATCHED` — present in both sources and all configured comparison values are equal.
- `ONLY_IN_A` — present only in source A.
- `ONLY_IN_B` — present only in source B.
- `VALUE_DIFF` — present in both, but one or more configured comparison values differ.
- `DUPLICATE_KEY` — the configured key occurs more than once in either source, making one-to-one matching ambiguous.

### 4.4 Duplicate-key handling
- Detect duplicates independently in source A and source B before normal matching.
- Mark all records belonging to a duplicated key as `DUPLICATE_KEY`.
- Exclude those records from normal one-to-one matching.
- Never arbitrarily choose one duplicate record.
- Retain every duplicate record for investigation.
- Include duplicate record/key counts in the summary.
- Clearly distinguish duplicate key count from duplicate record count if both are shown.

### 4.5 Persistent result storage
Retain every completed Detail Recon run and all CDR-level comparison results for future reference.

A new run creates a new immutable run/version. Never overwrite a previous run's result.

Persist run metadata including, where available:
- request ID and run ID,
- selected alarm ID,
- reconciliation ID,
- window,
- dimension key and values,
- requested-by user,
- request/start/completion timestamps,
- execution status,
- estimated bytes and actual bytes processed,
- summary counts for all five statuses,
- CDR-level comparison result references/data,
- failure details and audit metadata.

Retain historical results until an authorised retention policy permits deletion. No automatic deletion in this implementation unless an existing approved retention mechanism is already configured and explicitly supports it.

### 4.6 Asynchronous execution
Run Detail Recon as an asynchronous background job.

Execution states:
- `QUEUED`
- `RUNNING`
- `COMPLETED`
- `FAILED`

Requirements:
- Generate a unique request/run ID.
- Show progress/status in the GUI.
- The user can leave the page and return; execution continues.
- Prevent duplicate submissions while an equivalent request is already running.
- Permit a new run after the prior request completes or fails.
- Never overwrite prior results.
- Ensure reliable finalisation and handle stale/abandoned jobs.
- Reuse the existing job/worker/orchestrator architecture where possible; do not introduce an unnecessary new queue system.

### 4.7 BigQuery cost guard
Before execution:
- Run a BigQuery dry-run estimate.
- Default maximum estimated scan: **200 GB per run**.
- Make the limit configurable.
- Refuse execution above the limit unless an authorised Admin explicitly overrides it.
- Show the estimated scan size and reason for refusal/override.
- Record override user, timestamp, estimate, configured limit and reason in the audit trail.
- Enforce the limit in the backend/service layer. Browser parameters must never bypass it.
- Apply partition/window filters and validate that the query uses them.

### 4.8 Detail Recon GUI
Each alarm row should provide:
- `Run Detail Recon`
- `See Results`

`Run Detail Recon` starts the asynchronous request for that selected alarm.

`See Results` opens the selected alarm's result page:
- Automatically open the latest completed run, if one exists.
- Show all previous runs in a history list/dropdown.
- Allow the user to open any historical run.
- Filter history by selected alarm ID; do not mix same-key alarms.
- Show CDR-level results and summary counts for all five statuses.
- Support status filtering, matching-key search and source-record identifier search.
- Support pagination and server-side search for large results.
- If no completed run exists, show a clear explanation and an appropriate action.
- Show loading, queued, running, failed, empty and error states.

## 5. Configurable Reconciliation Dashboard

Build one reusable dashboard implementation driven by per-reconciliation configuration. Do not create a separate hardcoded application page for PGW, NCC or each future reconciliation.

The main Reconciliation Dashboard is an operational comparison view, not a generic alarm list.

### 5.1 Dashboard configuration
Inspect and reuse the existing Dashboard Studio/template architecture and modules, including where relevant:
- `gui/dash_catalog.py`
- `gui/dash_templates.py`
- `gui/charts.py`
- `gui/dashboards.py`

Support configuration for:
- dashboard title and reconciliation ID,
- source A/B display labels,
- initial time dimension,
- hourly chart type,
- chart measures,
- aggregate table columns,
- source A/B measures,
- difference calculations,
- default date/time filters,
- available dimensions,
- display labels,
- sorting and pagination,
- Alarms navigation.

### 5.2 Main dashboard behaviour
- Show an hourly comparison chart using actual reconciliation/aggregation data, never hardcoded demo values.
- Show the aggregated data table below the chart.
- Display configured dimensions, A/B values and differences.
- Clicking an hourly bar selects that hour and filters the aggregate table to that hour.
- Provide a clear/reset control to remove the hour selection and restore the complete view.
- Show the selected reconciliation and time context clearly.
- Provide an `Alarms` button/link for the same reconciliation.
- Do not add dimension-level drill-down to this main dashboard.

### 5.3 Alarm navigation context
When the user clicks `Alarms`:
- Open the Alarm Dashboard for the same reconciliation.
- Carry selected reconciliation/date/hour context.
- If an hour is selected, automatically filter the alarm table to that hour.
- If no hour is selected, show alarms for the selected dashboard date/filter context.
- Validate all context server-side; do not trust forged query parameters.

## 6. Configurable Alarm Dashboard

Each reconciliation has its own Alarm Dashboard rendered from the same reusable template system.

### 6.1 Summary and table
Show useful operational summaries/charts based on real data and respecting active filters, such as:
- active alarm count,
- alarm distribution by type,
- alarm distribution by priority,
- alarm count over time,
- affected dimension distribution,
- measure-level breach information.

Exclude `DIRTY` alarms from operational charts, counts and table. Do not silently exclude other states unless the existing operational semantics require it; document the rule.

Recommended table fields:
- Alarm ID,
- reconciliation,
- alarm name,
- alarm type,
- priority,
- window,
- dimension key,
- status,
- created timestamp,
- Detail Recon actions.

Support server-side filtering, sorting and pagination. Respect selected hour/date context received from the main dashboard.

### 6.2 Alarm-level dimension drill-down
Dimension drill-down belongs on the Alarm Dashboard only, not the main Reconciliation Dashboard.

The drill-down sequence must be configurable independently for each reconciliation. Examples:
- PGW vs NCC: Hour → Country → Operator → Service → Event Type.
- Another reconciliation: Hour → MSC → Route → Service.

Requirements:
- No hardcoded PGW/NCC names or dimension sequences in generic code.
- Use dimensions available in the active reconciliation definition and actual aggregate/alarm data.
- Keep drill-down within the selected reconciliation and time context.
- Validate each drill-down field and value server-side.
- Avoid adding an unnecessary aggregate-breakdown stage.
- Provide navigation/back/reset behaviour and clear selected-context display.

### 6.3 Alarm actions
Provide `Run Detail Recon` and `See Results` on the appropriate alarm rows. Actions must use the selected alarm ID and respect backend RBAC.

## 7. Roles and security

Map requirements onto existing PRISM RBAC without breaking current roles.

Expected permissions:
- **Business Analyst:** view alarms, run Detail Recon, view current and historical Detail Recon results.
- **Viewer:** view alarms and Detail Recon results only.
- **Admin:** all Business Analyst rights plus manage scan-limit overrides and retention/deletion policies.

Enforce permissions in backend routes/services, not merely by hiding buttons.

Also:
- Preserve existing authentication/session mechanisms.
- Apply CSRF protection to state-changing GUI requests.
- Protect against unauthenticated access.
- Validate alarm IDs, reconciliation IDs, windows, dimension keys and drill-down fields on the server.
- Do not allow forged browser values to change the source query scope.
- Restrict historical deletion/retention changes to Admin and audit them.
- Audit Detail Recon start, selected alarm/request/reconciliation context, requesting user, scan estimate, override, status and any authorised historical deletion.
- Return safe errors without exposing secrets, SQL credentials or internal stack traces.

## 8. Database and migrations

Inspect the actual DDL and current production schema conventions before designing migrations.

Requirements:
- Safe, repeatable, backward-compatible migrations.
- No dropping historical alarm or Detail Recon results.
- Migrate `SUPERSEDED` to `DIRTY` safely or support a compatible mapping during transition.
- Add dimension-key alarm identity.
- Add measure priority configuration.
- Store complete alarm-item evaluation snapshots, including OK measures.
- Remove artificial 500-item write cap.
- Persist Detail Recon run metadata and CDR-level results associated with alarm ID.
- Add indexes/partitioning/clustering appropriate to the actual database and query patterns.
- Preserve existing CMEK, dataset/table naming and environment configuration.
- Ensure migrations can be run more than once safely.
- Document deployment order, rollback/mitigation and any backfill requirements.
- Do not invent table names or columns before inspecting existing schema. Follow existing naming conventions.

## 9. Tests

Add/update tests for all the following.

### 9.1 Alarm tests
- One alarm per reconciliation/window/dimension key per evaluation.
- Different dimension keys create separate alarms.
- Multiple breached measures for one key create one alarm.
- Highest-priority breached measure determines name and priority.
- All configured measures are stored, including OK measures.
- No artificial 500-item cap.
- Correct Usage Control alarm types.
- DIRTY lifecycle on a subsequent breach.
- DIRTY lifecycle when the subsequent evaluation has no breach.
- RESOLVED remains permanent.
- A future breach after RESOLVED creates a new alarm.
- DIRTY is excluded from operational views/charts.
- Historical rendering uses current definition; newly added fields are NULL/blank and removed fields are not rendered.
- Concurrency/idempotency behaviour.

### 9.2 Detail Recon tests
- Uses existing configured detail key.
- Selects source records by reconciliation/window/dimension context.
- Compares only configured fields.
- Correctly produces all five statuses.
- Detects duplicates independently in both sources.
- Marks all duplicate records and excludes them from normal matching.
- Retains all duplicate records.
- Correctly associates every run/result with selected alarm ID.
- Same-key alarms have isolated histories.
- New runs never overwrite old runs.
- Latest completed run and history selection work.
- Status/key/source-ID filters and pagination work.
- Dry-run estimate is recorded.
- 200 GB limit blocks execution by default.
- Admin override works and is audited.
- Non-admin override is rejected.
- Async lifecycle works, including failed retry and duplicate-running-request prevention.
- Stale job handling and finalisation work.

### 9.3 Dashboard tests
- Template validation.
- Same renderer works for PGW vs NCC and a different reconciliation without hardcoded names.
- Real configured data is used.
- Clicking an hour filters the aggregate table.
- Reset restores full view.
- Alarms navigation carries date/hour context.
- Alarm table and charts respect filters.
- DIRTY alarms are excluded.
- Drill-down sequence is configurable per reconciliation.
- Drill-down stays within reconciliation/time context.
- Run Detail Recon and See Results use the correct alarm/history.
- Empty, loading, error and pagination states.
- Existing dashboards continue to work (regression tests).

### 9.4 RBAC/security tests
- Business Analyst can run Detail Recon.
- Viewer cannot run Detail Recon but can view results.
- Admin can manage overrides and retention.
- Backend route permissions are enforced.
- CSRF and unauthenticated access are handled.
- Forged dimension key/drill-down fields are rejected.
- Scan limits cannot be bypassed by browser parameters.
- Historical deletion is restricted and audited.

### 9.5 Repository checks
Run the actual existing test commands after inspecting project documentation and test configuration. Also run available import checks, including where applicable:
- `check_gui_imports`
- `check_orchestrator_imports`
- `check_worker_imports`

Do not report a command as passed if it was not executed. Distinguish test failures caused by missing optional dependencies/environment from code regressions.

## 10. Documentation

Update the relevant existing documentation, including where applicable:
- `docs/RECON_ALARMS.md`
- `docs/RECON_DEFINITION.md`
- `docs/RECON_AGGREGATE.md`
- dashboard documentation,
- Detail Recon documentation,
- RBAC documentation,
- migration/deployment documentation,
- sample configurations and expected outputs.

Document:
- alarm identity and lifecycle,
- measure priorities and alarm-item semantics,
- Detail Recon statuses and duplicate handling,
- run history and alarm association,
- cost guard and Admin override,
- dashboard template configuration,
- per-reconciliation drill-down configuration,
- roles and permissions,
- migrations and deployment steps.

Keep examples consistent with the implemented schema and code.

## 11. Implementation sequence and deliverables

Work in these stages:

1. **Assessment:** inspect repository/docs/schema/tests and report architecture, relevant files, current behaviour, gaps and a concise plan.
2. **Alarm model:** implement migrations, dimension-key identity, measure priority, full item snapshots and DIRTY lifecycle.
3. **Detail Recon engine:** implement duplicate-aware matching, all statuses, persistent CDR results, async execution and scan guard.
4. **Detail Recon GUI:** implement Run Detail Recon, See Results, latest run, history, filters and pagination.
5. **Reconciliation Dashboard:** implement configurable hourly comparison and aggregate table.
6. **Alarm Dashboard:** implement operational summaries/table, context propagation and configurable dimension drill-down.
7. **Verification:** run tests/import checks, inspect diffs, verify migrations and update docs.
8. **Packaging:** produce a complete updated source ZIP, not just snippets.

Final delivery must include:
- complete updated ZIP,
- concise summary of implemented changes,
- list of changed/new files,
- migration files and exact run order,
- tests executed with pass/fail results,
- any tests not run and why,
- deployment/configuration instructions,
- known limitations or items requiring GCP verification.

Do not stop after producing a plan. Once the assessment is complete and no blocking ambiguity remains, implement the agreed scope in stages. If a genuine blocker appears, explain exactly what is missing and ask only the essential question.
