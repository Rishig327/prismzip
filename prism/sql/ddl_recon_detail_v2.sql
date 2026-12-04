-- =====================================================================
-- PRISM Detail Recon v2 - MIGRATION for environments that already ran ddl_recon.sql.   Release 2.
-- Safe to run more than once. Drops nothing, deletes nothing. Fresh installs need only ddl_recon.sql.
-- Run order: 1) ddl_recon_alarm_v2.sql (Release 1)  2) this file  3) deploy the orchestrator image  4) schedule the detail worker (docs/RECON_DETAIL.md).
-- Rollback / mitigation: the added columns and tables are additive and can stay. Redeploy the previous orchestrator image; QUEUED requests written by the new
-- code are then simply never started (set them FAILED by hand if needed). Results already written are kept.
-- =====================================================================
ALTER TABLE `vf-uk-raid-pre-prod.VPDB_ADM.recon_detail_request`
  ADD COLUMN IF NOT EXISTS run_no INT64,
  ADD COLUMN IF NOT EXISTS window_start TIMESTAMP,
  ADD COLUMN IF NOT EXISTS dim_key STRING,
  ADD COLUMN IF NOT EXISTS dim_key_hash STRING,
  ADD COLUMN IF NOT EXISTS started_at TIMESTAMP,
  ADD COLUMN IF NOT EXISTS heartbeat_at TIMESTAMP,
  ADD COLUMN IF NOT EXISTS claimed_by STRING,
  ADD COLUMN IF NOT EXISTS bytes_limit INT64,
  ADD COLUMN IF NOT EXISTS bytes_processed INT64,
  ADD COLUMN IF NOT EXISTS override_by STRING,
  ADD COLUMN IF NOT EXISTS override_at TIMESTAMP,
  ADD COLUMN IF NOT EXISTS override_reason STRING,
  ADD COLUMN IF NOT EXISTS refusal_reason STRING,
  ADD COLUMN IF NOT EXISTS warnings STRING,
  ADD COLUMN IF NOT EXISTS context STRING,
  ADD COLUMN IF NOT EXISTS matched_count INT64,
  ADD COLUMN IF NOT EXISTS only_in_a_count INT64,
  ADD COLUMN IF NOT EXISTS only_in_b_count INT64,
  ADD COLUMN IF NOT EXISTS value_diff_count INT64,
  ADD COLUMN IF NOT EXISTS duplicate_key_count INT64,
  ADD COLUMN IF NOT EXISTS duplicate_record_count INT64,
  ADD COLUMN IF NOT EXISTS source_a_records INT64,
  ADD COLUMN IF NOT EXISTS source_b_records INT64,
  ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMP,
  ADD COLUMN IF NOT EXISTS deleted_by STRING,
  ADD COLUMN IF NOT EXISTS delete_reason STRING;

-- Detail Recon results, CDR level: one row per source record (a duplicated key gives one row per record). Written by ONE INSERT per run, never updated;
-- NO partition expiration: runs are kept until an administrator deletes them (recon_runner.py detail-delete / the GUI, audited).
CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM.recon_detail_result` (
  request_id STRING NOT NULL,        -- the run (recon_detail_request.request_id)
  alarm_id STRING NOT NULL,          -- the alarm the user selected: histories of same-key alarms never mix
  recon_id STRING, window_start TIMESTAMP, dim_key STRING,
  record_key STRING,                 -- JSON of detail.key
  status STRING NOT NULL,            -- MATCHED | ONLY_IN_A | ONLY_IN_B | VALUE_DIFF | DUPLICATE_KEY
  side STRING,                       -- BOTH | A | B (the side this row's record comes from)
  a_record_id STRING, b_record_id STRING, a_file_id STRING, b_file_id STRING,
  a_values STRING, b_values STRING,  -- JSON of the compared fields (duplicate records: detail.record_fields)
  diff_fields STRING,                -- VALUE_DIFF: comma separated names of the fields that differ
  dup_count_a INT64, dup_count_b INT64,   -- records of this key on each side
  created_at TIMESTAMP
)
PARTITION BY DATE(created_at)
CLUSTER BY request_id, status
OPTIONS (kms_key_name = 'projects/vf-uk-raid-prd-kms/locations/europe-west2/keyRings/vf-uk-raid-pre-prod-kms-ring/cryptoKeys/vf-uk-raid-pre-prod-kms-key');

-- Audit trail of Detail Recon: request, scan estimate, refusal, limit override (who, when, estimate, limit, reason), start, finish, failure, stale, deletion.
CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM.recon_detail_audit` (
  event_id STRING NOT NULL, event_ts TIMESTAMP NOT NULL, event STRING NOT NULL,
  request_id STRING, alarm_id STRING, recon_id STRING, actor STRING, detail STRING
)
PARTITION BY DATE(event_ts)
CLUSTER BY alarm_id, request_id
OPTIONS (kms_key_name = 'projects/vf-uk-raid-prd-kms/locations/europe-west2/keyRings/vf-uk-raid-pre-prod-kms-ring/cryptoKeys/vf-uk-raid-pre-prod-kms-key');

-- DONE -> COMPLETED (same meaning). Idempotent.
UPDATE `vf-uk-raid-pre-prod.VPDB_ADM.recon_detail_request` SET status = 'COMPLETED' WHERE status = 'DONE';

-- NOT changed on purpose: recon_detail_summary and recon_detail_sample keep partition_expiration_days = 90 (existing mechanism, results of runs made before
-- this release). New runs do not write to them. Nothing in this release deletes data automatically.

-- Verify
-- SELECT status, COUNT(*) FROM `vf-uk-raid-pre-prod.VPDB_ADM.recon_detail_request` GROUP BY status;     -- no DONE left
-- SELECT request_id, status, bytes_estimated, bytes_processed, matched_count, duplicate_key_count FROM `vf-uk-raid-pre-prod.VPDB_ADM.recon_detail_request` ORDER BY requested_at DESC LIMIT 20;
