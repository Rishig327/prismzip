-- ---------------------------------------------------------------------------------------------
-- Aggregate tables for reconciliation.   Run once.
--   VP_T_AGG_READINESS : shared, tiny. One row per source, hour and change (ADD = a load, SUBTRACT = a superseded / reloaded file).
--                        Tells recon which windows got new data and when.
--   VP_T_AGG_<SOURCE>  : one per source. Do NOT write it by hand: print its DDL from the definition with
--                          python orchestrator/config_admin.py agg-ddl <SOURCE>
--                        (columns = window_hour + the dimensions + records + the measures of the definition).
-- Steps for a new source:  agg-put (store the definition) > agg-ddl (create the tables) > agg-check (dry-run the SQL) > load files.
-- If a definition gets a new dimension / measure later: run the ALTER TABLE lines that agg-check prints. History is not rebuilt.
-- ---------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_DAT.VP_T_AGG_READINESS` (
  source_type STRING NOT NULL,
  window_hour TIMESTAMP NOT NULL,
  change_type STRING NOT NULL,        -- ADD | SUBTRACT
  run_id STRING,
  changed_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(window_hour)
CLUSTER BY source_type
OPTIONS (partition_expiration_days = 400,
         kms_key_name = 'projects/vf-uk-raid-prd-kms/locations/europe-west2/keyRings/vf-uk-raid-pre-prod-kms-ring/cryptoKeys/vf-uk-raid-pre-prod-kms-key');
