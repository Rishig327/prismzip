# PRISM / PGW - deploy and test

## 0. Before anything
- Decide where `run_prism_batch.py` runs (Cloud Run job or Composer task). It needs a service account with
  BigQuery (jobs + edit on VPDB_ADM and VPDB_DAT), Storage object admin on the bucket, Dataflow developer,
  and "act as" on the Dataflow worker service account.
- Upload the format file your old pipeline used:
  `gsutil cp sources/pgw/format_pgw.xml gs://vf-uk-raid-pre-prod-working/dataflow/formats/format_pgw.xml`

## 1. Tables
Run `sql/ddl.sql` sections 1-3 (control tables, PGW detail + staging, views).
Section 4 (aggregate rebuild) and 5 (recon) are for later.

## 2. Local check (no GCP needed)
    pip install apache-beam google-cloud-bigquery
    python tests/test_pgw_local.py /path/to/pgwld5_..._file9492649.u.gz
Expect: CDRs decoded = number in the file name, rejects 0, columns match schema = True.

## 3. Build the images (Artifact Registry repo `prism`, four images)
The project folder is organised by image. Each folder holds its own code, `requirements.txt` and `Dockerfile`:

```
prism/
  common/            -> image prism-common       shared worker code: dataflow_pipeline, prism_plugin_base, prism_settings,
                                                 LookupsManager, beam_ber_asn_decoder, decode_functions, setup.py
  sources/pgw/       -> image prism-pgw          FROM prism-common + pgw_plugin, pgw_schema, transformation_PGW, format_pgw.xml, metadata.json
  orchestrator/      -> image prism-orchestrator orchestrator, recon, config_admin, config (+ common/prism_settings.py)
  gui/               -> image prism-gui          web GUI (+ orchestrator/config_store.py, common/prism_settings.py); see docs/DEPLOY_GUI.md
  sql/               ddl.sql, ddl_config.sql, ddl_recon.sql
  build/             cloudbuild.yaml (all images), cloudbuild.source.yaml (one source), cloudbuild.orchestrator.yaml
  docs/              this file, DEPLOY_CLOUD_RUN.md
  tests/             all tests and the import checks (tests/_paths.py puts the folders on sys.path)
```
Each Dockerfile copies its own folder (`COPY common/*.py`, `COPY sources/pgw/*.py`, `COPY orchestrator/*.py`), so a new
file put in a folder is in that image automatically. `prism_settings.py` is the one file shared by two images
(common and orchestrator); it lives in `common/`.

One time: `gcloud artifacts repositories create prism --repository-format=docker --location=europe-west2` (add the CMEK
flag if your org policy requires it) and give the Cloud Build account Artifact Registry Writer.

Build everything (common, then pgw on top of it; the orchestrator and the GUI in parallel), from the project root:

    gcloud builds submit --region=europe-west2 --config=build/cloudbuild.yaml .
    # optional: --substitutions=_REPO=europe-west2-docker.pkg.dev/<PROJECT>/prism,_TAG=1.1

Only one image changed:
- PGW-only change (`sources/pgw/`): `gcloud builds submit --region=europe-west2 --config=build/cloudbuild.source.yaml --substitutions=_SOURCE=pgw,_TAG=1.0 .` (uses the pushed `prism-common` with the same tag)
- orchestrator-only change: `gcloud builds submit --region=europe-west2 --config=build/cloudbuild.orchestrator.yaml --substitutions=_TAG=1.0 .`
- GUI-only change: `gcloud builds submit --region=europe-west2 --config=build/cloudbuild.gui.yaml --substitutions=_TAG=1.0 .`
- anything in `common/` changed: rebuild everything with `build/cloudbuild.yaml` (every source image contains the common code).

Then create the Flex Template of the source (one template per source):

    gcloud dataflow flex-template build gs://vf-uk-raid-pre-prod-working/dataflow/templates/prism_pgw.json \
      --image europe-west2-docker.pkg.dev/vf-uk-raid-pre-prod/prism/prism-pgw:1.0 \
      --sdk-language PYTHON --metadata-file sources/pgw/metadata.json
    python orchestrator/config_admin.py set PGW flex_template_gcs_path=gs://vf-uk-raid-pre-prod-working/dataflow/templates/prism_pgw.json --by <you>
(Check flags against current gcloud docs; they change.)

### Adding a new source (for example `cdr2`)
1. Create `sources/cdr2/` with `cdr2_plugin.py` (ends with `Plugin = ...`), its schema/transformation modules,
   `requirements.txt`, `metadata.json` and a `Dockerfile` (copy `sources/pgw/Dockerfile`, change `pgw` to `cdr2`).
2. Add a `cdr2` step to `build/cloudbuild.yaml` (copy the `pgw` step) and its image to `images:`.
3. Build, create its Flex Template, seed its row in `prism_config_source` (`SOURCES` in `orchestrator/config.py`, then `seed`).
4. `python tests/check_worker_imports.py` checks that every module sits in the right folder and that nothing in
   `common/` depends on a source.

**Transformation code is stored in a table, not in the image** (see `docs/TRANSFORMATION_CODE.md`): before the first run create the table (`sql/ddl_transform.sql`), grant the
orchestrator and the Dataflow worker service accounts read access, rebuild the Flex Template (`metadata.json` has the `transform_version` and `transform_sha` parameters)
and load version 1 with `python gui/manage.py seed-transform PGW sources/pgw/seed/transformation_PGW.v1.py`. Without an approved version the orchestrator refuses to start.

## 4. First test run
1. Put 2-3 PGW files in `dataflow/PGW/input/`.
2. `python orchestrator/run_prism_batch.py PGW --launch-mode vm`
3. Check: `v_file_status_daily`, sql/ddl.sql 5a and 5b return 0 rows, files moved to `dataflow/PGW/done/YYYY/MM/DD/`.
4. Failure test: copy a file, truncate it, drop it in input/ -> it should go FAILED x3 then QUARANTINED, nothing in detail.
5. Crash test: kill the orchestrator mid-run -> next run re-claims after the lease expires, no duplicate rows.

## 5. Run on a GCP VM (no Flex Template)
See the chat guide. Summary:
    python3 -m venv ~/prism-venv && source ~/prism-venv/bin/activate
    pip install apache-beam[gcp] google-cloud-bigquery google-cloud-storage google-api-python-client
    cd prism && python orchestrator/run_prism_batch.py PGW --launch-mode vm
Cron (single instance guard):
    */15 * * * * flock -n /tmp/prism_pgw.lock /home/<user>/prism-venv/bin/python /home/<user>/prism/orchestrator/run_prism_batch.py PGW --launch-mode vm >> /home/<user>/prism_pgw.log 2>&1


## 6. Before every deploy: worker import check
    python tests/check_worker_imports.py
Fails if a module the Dataflow workers import is missing from prism-common or from its source's Dockerfile, if
prism-common depends on a source, or if worker code imports orchestrator-only files (config.py, file_tracker.py, run_prism_batch.py).
Worker settings live in common/prism_settings.py; orchestrator settings live in orchestrator/config.py.


## 7. Reconciliation (aggregate recon, alarms, manual detailed recon)
Runs on the VM only (not shipped to Dataflow). Files: recon_logic.py, recon_runner.py, sql/ddl_recon.sql,
recon_definitions.example.json, tests/test_recon.py.

1. Create tables: run sql/ddl_recon.sql once (writes to VPDB_ADM, same CMEK key).
2. Copy orchestrator/recon_definitions.example.json to recon_definitions.json and fill in side B (every <PLACEHOLDER>).
   A definition that still has placeholders is refused. One entry per pair of sources / per grain.
3. Validate the SQL on your project without writing anything:
       python orchestrator/recon_runner.py run <RECON_ID> --dry-run
4. Schedule (after ingestion, for example hourly, with the same lock approach):
       flock -n /tmp/prism_recon.lock python orchestrator/recon_runner.py run
5. Alarms are rows in VPDB_ADM.recon_alarm and one log line "PRISM_RECON_ALARM {json}" at ERROR level.
   Create a Cloud Logging log-based alert on that text to send email / Teams.
5b. Environments that already ran sql/ddl_recon.sql: run sql/ddl_recon_alarm_v2.sql ONCE BEFORE deploying the new orchestrator image (repeatable, drops nothing;
   it renames SUPERSEDED to DIRTY). Details and rollback: docs/RECON_ALARMS.md.
6. People: python orchestrator/recon_runner.py alarms | ack <ID> --by NAME | suppress <ID> --by NAME
   Detail Recon for one alarm (asynchronous, see docs/RECON_DETAIL.md):
       python orchestrator/recon_runner.py detail <ALARM_ID> --by NAME [--dry-run] [--run-now] [--override-reason TEXT]
   Schedule the worker EVERY MINUTE (it runs queued requests and fails abandoned ones):
       flock -n /tmp/prism_detail.lock python orchestrator/recon_runner.py detail-worker
   Results: VPDB_ADM.recon_detail_result (one row per record, kept until an administrator deletes the run), runs: recon_detail_request, audit: recon_detail_audit.
   Environments that already ran ddl_recon.sql: run sql/ddl_recon_detail_v2.sql ONCE before deploying (after ddl_recon_alarm_v2.sql).
7. Run tests/test_recon.py, test_recon_changed.py, test_recon_alarms.py and test_recon_detail.py before deploying changes to the recon code.

## 8. Registry lookup window (per source)
`SourceConfig.lookup_window_days` (config.py, default 30). At discovery, the known-file, same-content,
same-name, replaced-path and checksum-reuse lookups, and the registration MERGE, only see registry rows
discovered within the window, and every registry statement is filtered by source_type. A file that comes
back after the window is simply loaded again (no other check). Keep the window longer than any file can
wait in the input folder or be re-sent; a warning is logged for input files older than the window.
Eligible-file selection is NOT windowed (it filters by source and status), so old pending rows are never stranded.
Tests: tests/test_lookup_window.py.

## 9. No VM (Cloud Run jobs + Scheduler)
See DEPLOY_CLOUD_RUN.md: orchestrator image (orchestrator/Dockerfile), settings in Cloud Storage
(config_store.py / config_admin.py, tables in sql/ddl_config.sql), run tracking and recovery of orphaned runs (prism_runs table).
Extra checks: tests/check_orchestrator_imports.py, tests/test_flex_run.py, tests/test_config_store.py.

## 10. Settings now come from BigQuery tables (all modes)
The VM test and Cloud Run read the same tables (sql/ddl_config.sql). First time: `python orchestrator/config_admin.py seed --by NAME`.
The VM test is now `python orchestrator/run_prism_batch.py PGW --launch-mode vm` (flex is the default). Recon definitions are stored
with `config_admin.py recon-put` (or `recon_runner.py --defs-file file.json ...` for a quick local test).
See DEPLOY_CLOUD_RUN.md.
