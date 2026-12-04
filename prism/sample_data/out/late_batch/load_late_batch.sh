#!/bin/bash
# The late files. Load them AFTER the first recon run. Run from the late_batch folder.
set -e
P=vf-uk-raid-pre-prod
L=europe-west2
bq --location=$L load --noreplace --source_format=NEWLINE_DELIMITED_JSON $P:VPDB_ADM.file_registry file_registry.jsonl
bq --location=$L load --noreplace --source_format=NEWLINE_DELIMITED_JSON $P:VPDB_ADM.file_processing_log file_processing_log.jsonl
bq --location=$L load --noreplace --source_format=NEWLINE_DELIMITED_JSON $P:VPDB_ADM.file_read_counts file_read_counts.jsonl
bq --location=$L load --noreplace --source_format=NEWLINE_DELIMITED_JSON $P:VPDB_DAT.VP_T_EVENTS_DETAIL_PGW detail_pgw.jsonl
bq --location=$L load --noreplace --source_format=NEWLINE_DELIMITED_JSON $P:VPDB_DAT.VP_T_EVENTS_DETAIL_NCC detail_ncc.jsonl
bq --location=$L load --noreplace --source_format=NEWLINE_DELIMITED_JSON $P:VPDB_DAT.VP_T_AGG_PGW agg_pgw.jsonl
bq --location=$L load --noreplace --source_format=NEWLINE_DELIMITED_JSON $P:VPDB_DAT.VP_T_AGG_NCC agg_ncc.jsonl
bq --location=$L load --noreplace --source_format=NEWLINE_DELIMITED_JSON $P:VPDB_DAT.VP_T_AGG_READINESS agg_readiness.jsonl
echo "late batch loaded. Run the recon again."
