-- =====================================================================
-- PRISM configuration tables (VPDB_ADM). Append-only: a change inserts a NEW row, the newest row wins.
-- Written by config_admin.py (set / seed / rollback). Read at the start of every run.
-- Give EDIT rights on these three tables to a few people only; everyone else read-only.
-- =====================================================================
-- Global settings (every column required)
CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM.prism_config_global` (
  changed_at TIMESTAMP NOT NULL, changed_by STRING, note STRING,
  max_attempts INT64 NOT NULL, batch_files INT64 NOT NULL, lease_min INT64 NOT NULL, max_job_wait_min INT64 NOT NULL
)
OPTIONS (kms_key_name = 'projects/vf-uk-raid-prd-kms/locations/europe-west2/keyRings/vf-uk-raid-pre-prod-kms-ring/cryptoKeys/vf-uk-raid-pre-prod-kms-key');

-- One row per source and version. Every column is required (NOT NULL) except the df_* Dataflow options:
-- an empty df_* option is not passed and Dataflow's own default applies.
CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM.prism_config_source` (
  source_type STRING NOT NULL, changed_at TIMESTAMP NOT NULL, changed_by STRING, note STRING,
  enabled BOOL NOT NULL,
  input_prefix STRING NOT NULL, processed_prefix STRING NOT NULL, duplicate_prefix STRING NOT NULL, quarantine_prefix STRING NOT NULL,
  name_glob STRING NOT NULL, conflict_policy STRING NOT NULL, lookup_window_days INT64 NOT NULL, min_age_seconds INT64 NOT NULL,
  ignore_suffixes STRING NOT NULL,       -- comma separated, e.g. '.tmp,.part'; an EMPTY string means no suffixes ignored
  detail_table STRING NOT NULL, staging_table STRING NOT NULL, reject_table STRING NOT NULL, read_counts_table STRING NOT NULL,
  flex_template_gcs_path STRING NOT NULL, manifest_prefix STRING NOT NULL,
  max_reject_ratio FLOAT64 NOT NULL, allow_empty_files BOOL NOT NULL, skip_if_running BOOL NOT NULL, orphan_after_min INT64 NOT NULL,
  -- Dataflow options: optional. Empty = not passed, Dataflow's own default applies.
  df_temp_location STRING, df_staging_location STRING, df_service_account STRING, df_network STRING,
  df_subnetwork STRING, df_max_workers INT64, df_machine_type STRING
)
CLUSTER BY source_type
OPTIONS (kms_key_name = 'projects/vf-uk-raid-prd-kms/locations/europe-west2/keyRings/vf-uk-raid-pre-prod-kms-ring/cryptoKeys/vf-uk-raid-pre-prod-kms-key');

-- Recon definitions: the definition JSON, one row per recon and version.
CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM.prism_recon_definition` (
  recon_id STRING NOT NULL, changed_at TIMESTAMP NOT NULL, changed_by STRING, note STRING,
  enabled BOOL NOT NULL, definition STRING NOT NULL
)
CLUSTER BY recon_id
OPTIONS (kms_key_name = 'projects/vf-uk-raid-prd-kms/locations/europe-west2/keyRings/vf-uk-raid-pre-prod-kms-ring/cryptoKeys/vf-uk-raid-pre-prod-kms-key');

-- Aggregation definitions: how the hourly aggregate VP_T_AGG_<SOURCE> of a source is built (JSON), one row per source and version.
-- A source with no row here is not aggregated. active_from = when aggregation was first switched on for the source.
CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM.prism_agg_definition` (
  source_type STRING NOT NULL, changed_at TIMESTAMP NOT NULL, changed_by STRING, note STRING,
  active_from TIMESTAMP NOT NULL, definition STRING NOT NULL
)
CLUSTER BY source_type
OPTIONS (kms_key_name = 'projects/vf-uk-raid-prd-kms/locations/europe-west2/keyRings/vf-uk-raid-pre-prod-kms-ring/cryptoKeys/vf-uk-raid-pre-prod-kms-key');

-- NOTE: BigQuery cannot add NOT NULL to a column of an existing table. If you already created these tables,
-- drop and recreate them (they only hold seeded values) or the code check alone enforces "no blanks".

-- Convenience: current version of each source.
CREATE OR REPLACE VIEW `vf-uk-raid-pre-prod.VPDB_ADM.v_prism_config_source_current` AS
SELECT * FROM `vf-uk-raid-pre-prod.VPDB_ADM.prism_config_source` WHERE TRUE
QUALIFY ROW_NUMBER() OVER (PARTITION BY source_type ORDER BY changed_at DESC) = 1;

-- prism_runs: record which configuration version each run used (existing table: add the column once)
ALTER TABLE `vf-uk-raid-pre-prod.VPDB_ADM.prism_runs` ADD COLUMN IF NOT EXISTS config_version STRING;

-- =====================================================================
-- Lookup definitions (read by LookupsManager on the Dataflow workers). Append-only like the other tables:
-- a change inserts a NEW row for the lookup_name, the newest row wins. enabled = FALSE retires a lookup.
-- match_type: exact | prefix | contains.  For prefix/contains the FIRST key field is the prefix/pattern
-- and the remaining key fields are exact matches.  key_fields / value_fields: column names of table_name
-- (in the VPDB_DAT dataset), in order.
-- =====================================================================
CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM.prism_lookup_config` (
  lookup_name STRING NOT NULL, changed_at TIMESTAMP NOT NULL, changed_by STRING, note STRING,
  enabled BOOL NOT NULL,
  table_name STRING NOT NULL,
  key_fields ARRAY<STRING>, value_fields ARRAY<STRING>,   -- arrays cannot be NOT NULL in BigQuery; LookupsManager rejects empty ones
  match_type STRING NOT NULL
)
CLUSTER BY lookup_name
OPTIONS (kms_key_name = 'projects/vf-uk-raid-prd-kms/locations/europe-west2/keyRings/vf-uk-raid-pre-prod-kms-ring/cryptoKeys/vf-uk-raid-pre-prod-kms-key');

-- Initial load: `python config_admin.py seed --by NAME` (from LOOKUP_SEEDS in config.py), or a direct INSERT like the example below.

-- Convenience: current definition of each lookup.
CREATE OR REPLACE VIEW `vf-uk-raid-pre-prod.VPDB_ADM.v_prism_lookup_config_current` AS
SELECT * FROM `vf-uk-raid-pre-prod.VPDB_ADM.prism_lookup_config` WHERE TRUE
QUALIFY ROW_NUMBER() OVER (PARTITION BY lookup_name ORDER BY changed_at DESC) = 1;

-- Example change (new version of one lookup):
-- INSERT INTO `vf-uk-raid-pre-prod.VPDB_ADM.prism_lookup_config` (lookup_name, changed_at, changed_by, note, enabled, table_name, key_fields, value_fields, match_type)
-- VALUES ('lk_VFUK_R_UC_MVNO_IMSI', CURRENT_TIMESTAMP(), 'you', 'why', TRUE, 'VFUK_R_UC_MVNO_IMSI', ['IMSI_PREFIX'], ['MVNO'], 'prefix');
