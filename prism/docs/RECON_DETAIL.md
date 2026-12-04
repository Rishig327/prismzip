# Detail Recon

Release 2 (backend). Code: `orchestrator/detail_recon.py` (service + BigQuery store), `orchestrator/recon_logic.py` (`build_detail_run_sql`, `validate_detail_scope`),
`orchestrator/recon_runner.py` (CLI). Tests: `python tests/test_recon_detail_engine.py`, `tests/test_recon_detail.py`.
The GUI (Release 3) only calls this service; the rules below are enforced here, not in the browser.

## What a run does
Detail Recon compares the CDR-level records of the two sources for ONE alarm: its reconciliation, window and dimension values. All three come from the **alarm row**.
For a keyed alarm any dimension value passed by a caller must equal the alarm's own, otherwise the request is refused; names are checked against the definition.
One INSERT, one scan of each detail table (window + partition predicates, checked by `validate_detail_scope` before anything runs), writes one result row per record
into `recon_detail_result`.

| status | meaning |
|---|---|
| `MATCHED` | the key exists once on each side and every `detail.compare` field is within its `tol` |
| `VALUE_DIFF` | same, but at least one compare field differs (`diff_fields` names them). Fields that are not in `compare` are never compared |
| `ONLY_IN_A` / `ONLY_IN_B` | the key exists on one side only |
| `DUPLICATE_KEY` | the key occurs more than once on side A **or** side B (found per side, before matching). Every record of that key, from both sides, is stored, one row each (`side` = A/B, `a_record_id` / `b_record_id`, `record_fields` as JSON). They take no part in matching |

Counts on the run: `duplicate_key_count` (distinct keys) and `duplicate_record_count` (records) are different numbers; `source_a_records` / `source_b_records` count records per side.

## Life cycle (asynchronous)
`submit` (CLI or GUI) -> `QUEUED` -> a worker claims it -> `RUNNING` (heartbeat every 60 s) -> `COMPLETED` or `FAILED`; `REFUSED` when the scan limit stops it. The user can leave the page; the worker keeps going.
* The worker is `recon_runner.py detail-worker`, scheduled every minute (see `docs/DEPLOY.md`). It also runs the reaper: `RUNNING` without a heartbeat for 60 min and `QUEUED` for 180 min become `FAILED`
  (`abandoned` / `never started`), so nothing stays "running" forever. A worker that finishes after that does not overwrite the request.
* **No equivalent request twice:** while an alarm has a `QUEUED` or `RUNNING` request, `submit` returns it (`duplicate_of`). The insert itself is conditional (`WHERE NOT EXISTS`), so two submits in the same second cannot both start.
* A failed run can be retried: a new request with the next `run_no`. **A new run never changes an old one**; every run keeps its estimate, bytes processed, counts, who asked and when.
* Results are always read with the alarm id AND the request id; a run of one alarm cannot be read through another, even when both share window and dimension key. Search text is a query parameter.
* The raw `error` of a failed run is for operators; show users the request id only.

## Cost guard
Before a run: a BigQuery dry run of the real query. Default limit **200 GB** (`detail.max_bytes`, per reconciliation). Above it the request is stored as `REFUSED` with the estimate and reason and is never run.
An **administrator** can submit again with an override reason (>= 5 characters): the request is accepted and records who, when, estimate, limit and reason (request row + `recon_detail_audit`, event `LIMIT_OVERRIDE`).
Anyone else attempting an override gets `PermissionError` and an `OVERRIDE_DENIED` audit event. The byte cap is also handed to BigQuery (`maximum_bytes_billed`): the limit, or twice the estimate for an override.
The caller states who is acting (`actor = {user, is_admin}`) from its authenticated session; the command line is operator access to the VM and acts as administrator, audited under `--by`.
`--dry-run` / `submit(dry_run=True)` shows estimate, limit and whether it would be refused, and writes nothing.

## Retention and deletion
Nothing is deleted automatically. `recon_detail_result` / `recon_detail_request` / `recon_detail_audit` have **no partition expiration**. Only an administrator can delete a finished run
(`recon_runner.py detail-delete` or the service), with a reason: its result rows are removed in one transaction, the request row stays with `deleted_at/by/reason`, and the audit has a `DELETED` event.
The older `recon_detail_summary` / `recon_detail_sample` tables (runs before this release) keep their 90 day expiry and are no longer written.

## Audit events (`recon_detail_audit`)
`REQUESTED`, `REFUSED`, `LIMIT_OVERRIDE`, `OVERRIDE_DENIED`, `STARTED`, `COMPLETED`, `FAILED`, `STALE`, `DELETED`, `DELETE_DENIED`. A failure to write an audit row is logged loudly; the action it describes is also recorded on the request row.

## Migration and deployment order
1. `sql/ddl_recon_alarm_v2.sql` (Release 1) 2. `sql/ddl_recon_detail_v2.sql` (repeatable; adds columns and two tables, DONE -> COMPLETED) 3. deploy the orchestrator image 4. schedule `detail-worker`.
Rollback: redeploy the old image; additive columns/tables can stay; requests the new code queued will not start (mark them FAILED by hand).

## Not verified here
The SQL text, the transaction/DML statements and the dry-run were not run against BigQuery in this repository. The five statuses and the duplicate rules are tested on a Python reference model, not on the SQL.
Before relying on it: `recon_runner.py detail <ALARM_ID> --by YOU --dry-run`, then one real run on a small window, and compare its counts with a hand-written query.

## Starting the worker on demand (no always-on process, nothing to configure)
The GUI only queues a request, then starts one short-lived worker itself. It detects where it runs:

| Detected | What happens |
|---|---|
| Cloud Run (`K_SERVICE` is set) | executes the Cloud Run **Job** `prism-detail-worker` (override with `PRISM_DETAIL_JOB`; command `python orchestrator/recon_runner.py detail-worker`). The GUI service account needs Cloud Run Invoker on that job. |
| Anything else (VM, Cloud Shell) | starts `orchestrator/recon_runner.py detail-worker` as a child process, one at a time, with the GUI's own Python. |

`PRISM_DETAIL_LAUNCH` is only an override: `off` (never start one), `cloudrun`, `subprocess`; `PRISM_DETAIL_PYTHON` / `PRISM_DETAIL_RUNNER` change the interpreter / script. `detail-worker` drains the queue (batches of `--max`, up to 20) and exits. Two workers never run the same request (atomic claim). A start that fails is logged (`prism.detail.launch`) and the request stays QUEUED; keep a rare safety-net schedule (for example every 15 minutes, the job exits at once when idle), otherwise such a request is failed after 3 hours with "never started".
