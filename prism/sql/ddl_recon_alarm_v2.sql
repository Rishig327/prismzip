-- =====================================================================
-- PRISM alarm model v2 - MIGRATION for environments that already ran ddl_recon.sql.   Release 1.
-- Safe to run more than once. Drops nothing, deletes nothing. Fresh installs need only ddl_recon.sql (this file is then a no-op).
-- Run order: 1) this file  2) deploy the orchestrator image (recon_logic.py / recon_runner.py)  3) next scheduled run writes the new alarms.
-- Run it BEFORE the new orchestrator: the new code writes the new columns and the item table.
-- Rollback / mitigation: the added columns are NULLable and can stay; redeploy the previous orchestrator image. Alarms already written as DIRTY
-- are not read by the old code; to give old code its old state back run the optional statement at the end (it is NOT part of the migration).
-- =====================================================================
ALTER TABLE `vf-uk-raid-pre-prod.VPDB_ADM.recon_alarm`
  ADD COLUMN IF NOT EXISTS dim_key STRING,
  ADD COLUMN IF NOT EXISTS dim_key_hash STRING,
  ADD COLUMN IF NOT EXISTS dim_values STRING,
  ADD COLUMN IF NOT EXISTS alarm_type STRING,
  ADD COLUMN IF NOT EXISTS alarm_name STRING,
  ADD COLUMN IF NOT EXISTS priority INT64,
  ADD COLUMN IF NOT EXISTS driving_measure STRING,
  ADD COLUMN IF NOT EXISTS eval_hash STRING,
  ADD COLUMN IF NOT EXISTS evaluation_run_id STRING,
  ADD COLUMN IF NOT EXISTS dirty_at TIMESTAMP,
  ADD COLUMN IF NOT EXISTS replaced_by_alarm_id STRING;

-- Alarm items: the full evaluation snapshot of an alarm, one row per configured measure of its key (BREACHED or OK). Written once, never updated.
CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM.recon_alarm_item` (
  alarm_id STRING NOT NULL, recon_id STRING NOT NULL, window_start TIMESTAMP NOT NULL,
  dim_key STRING, dim_key_hash STRING, dim_values STRING,
  measure STRING NOT NULL, measure_label STRING, priority INT64,
  a_value FLOAT64, b_value FLOAT64, diff FLOAT64, diff_pct FLOAT64, a_rows INT64, b_rows INT64,
  threshold_abs FLOAT64, threshold_pct FLOAT64,      -- configured tolerances at evaluation time
  deviation_abs FLOAT64, deviation_pct FLOAT64,      -- the values the tolerances were compared with: |diff| and diff_pct
  source_status STRING,                              -- recon_result status: MATCH | MISMATCH | MISSING_IN_A | MISSING_IN_B
  item_status STRING,                                -- BREACHED | OK
  result_run_id STRING, result_computed_at TIMESTAMP, -- linkage to the recon_result rows that were evaluated
  evaluated_at TIMESTAMP
)
PARTITION BY DATE(window_start)
CLUSTER BY recon_id, alarm_id
OPTIONS (kms_key_name = 'projects/vf-uk-raid-prd-kms/locations/europe-west2/keyRings/vf-uk-raid-pre-prod-kms-ring/cryptoKeys/vf-uk-raid-pre-prod-kms-key');

-- SUPERSEDED -> DIRTY (same meaning: closed because a newer evaluation replaced it). Idempotent: a second run finds nothing to update.
UPDATE `vf-uk-raid-pre-prod.VPDB_ADM.recon_alarm`
SET state = 'DIRTY', dirty_at = COALESCE(dirty_at, resolved_at, last_seen_at)
WHERE state = 'SUPERSEDED';

-- Backfill: none required. Alarms of the earlier per-window model keep dim_key NULL; the first re-evaluation of their window turns an actionable one DIRTY
-- and raises per-key alarms (see docs/RECON_ALARMS.md). Measure priorities need no migration: a definition without them gets 1, 2, 3 ... in measure order.

CREATE OR REPLACE VIEW `vf-uk-raid-pre-prod.VPDB_ADM.v_recon_open_alarms` AS
SELECT alarm_id, recon_id, window_start, state, severity, breach_runs, first_raised_at, last_seen_at,
       acknowledged_by, note, summary, dim_key, dim_key_hash, dim_values, alarm_type, alarm_name, priority, driving_measure
FROM `vf-uk-raid-pre-prod.VPDB_ADM.recon_alarm`
WHERE state IN ('PENDING', 'OPEN', 'ACKNOWLEDGED')      -- DIRTY and RESOLVED are history, not operational
ORDER BY window_start DESC;

-- Verify
-- SELECT state, COUNT(*) FROM `vf-uk-raid-pre-prod.VPDB_ADM.recon_alarm` GROUP BY state;   -- no SUPERSEDED left
-- Optional rollback of the state rename ONLY (do not run unless the old orchestrator is redeployed):
-- UPDATE `vf-uk-raid-pre-prod.VPDB_ADM.recon_alarm` SET state='SUPERSEDED' WHERE state='DIRTY';
