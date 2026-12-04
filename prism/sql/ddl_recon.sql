-- =====================================================================
-- PRISM reconciliation tables (VPDB_ADM). Run once. Same CMEK key as the other control tables.
-- Written by recon_runner.py. Nothing here is touched by the ingestion pipeline.
-- =====================================================================

-- Aggregate recon result: one row per window x dimension slice x measure (long format).
-- Rebuilt per window by one MERGE, so re-running is always safe.
CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM.recon_result` (
  recon_id     STRING    NOT NULL,
  window_start TIMESTAMP NOT NULL,   -- start of the HOUR or DAY window
  dim_key      STRING    NOT NULL,   -- JSON of the dimension values, e.g. {"NE_ID":"x","APN":"y"}
  measure      STRING    NOT NULL,
  a_value      FLOAT64,
  b_value      FLOAT64,
  diff         FLOAT64,              -- B minus A
  diff_pct     FLOAT64,              -- |diff| / larger side * 100
  a_rows       INT64,                -- detail rows behind side A (NULL = side A has no rows)
  b_rows       INT64,
  status       STRING,               -- MATCH | MISMATCH | MISSING_IN_A | MISSING_IN_B
  provisional  BOOL,                 -- computed while recent files were still in flight
  run_id       STRING,
  computed_at  TIMESTAMP
)
PARTITION BY DATE(window_start)
CLUSTER BY recon_id, status
OPTIONS (kms_key_name = 'projects/vf-uk-raid-prd-kms/locations/europe-west2/keyRings/vf-uk-raid-pre-prod-kms-ring/cryptoKeys/vf-uk-raid-pre-prod-kms-key');

-- Alarms: ONE row per recon x window x dimension key (dim_key) per evaluation. State: PENDING -> OPEN (required_runs), ACKNOWLEDGED / SUPPRESSED set by
-- people, RESOLVED (permanent, never changed again), DIRTY = replaced by a newer evaluation of the same key (was SUPERSEDED; kept for history only).
-- The columns from dim_key on were added by ddl_recon_alarm_v2.sql (existing environments); rows of the earlier per-window model have them NULL.
CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM.recon_alarm` (
  alarm_id         STRING    NOT NULL,
  recon_id         STRING    NOT NULL,
  window_start     TIMESTAMP NOT NULL,
  state            STRING    NOT NULL,
  severity         STRING,           -- LOW | MEDIUM | HIGH
  breach_runs      INT64,            -- consecutive runs the breach was seen
  first_raised_at  TIMESTAMP,
  last_seen_at     TIMESTAMP,
  resolved_at      TIMESTAMP,
  acknowledged_by  STRING,
  acknowledged_at  TIMESTAMP,
  note             STRING,
  summary          STRING,           -- JSON: alarm type, driving measure, breached measures, counts and the 5 worst rows
  notified_at      TIMESTAMP,
  dim_key          STRING,           -- JSON of the dimension values (same text as recon_result.dim_key): part of the alarm identity
  dim_key_hash     STRING,           -- SHA-256 hex of dim_key = TO_HEX(SHA256(dim_key))
  dim_values       STRING,           -- the dimension values as a JSON object
  alarm_type       STRING,           -- MISMATCH | MISSING_IN_A | MISSING_IN_B
  alarm_name       STRING,           -- e.g. 'Count Mismatch': named after the highest-priority breached measure
  priority         INT64,            -- priority of that measure (1 = highest)
  driving_measure  STRING,
  eval_hash        STRING,           -- fingerprint of the evaluated numbers (schedule mode: same data again = same alarm)
  evaluation_run_id STRING,          -- recon run that produced this alarm
  dirty_at         TIMESTAMP,
  replaced_by_alarm_id STRING
)
PARTITION BY DATE(window_start)
CLUSTER BY recon_id, state
OPTIONS (kms_key_name = 'projects/vf-uk-raid-prd-kms/locations/europe-west2/keyRings/vf-uk-raid-pre-prod-kms-ring/cryptoKeys/vf-uk-raid-pre-prod-kms-key');

-- Detail Recon runs: one row per run of one alarm (a new run is a new row, never an overwrite). Status: QUEUED -> RUNNING -> COMPLETED | FAILED, or REFUSED (cost guard).
-- The columns after `error` were added by ddl_recon_detail_v2.sql (existing environments).
CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM.recon_detail_request` (
  request_id      STRING NOT NULL,
  alarm_id        STRING,
  recon_id        STRING,
  requested_by    STRING,
  requested_at    TIMESTAMP,
  finished_at     TIMESTAMP,
  status          STRING,            -- QUEUED | RUNNING | COMPLETED | FAILED | REFUSED   (older rows: DONE = COMPLETED)
  dims_filter     STRING,
  bytes_estimated INT64,
  error           STRING,            -- internal text for operators; never show it to GUI users
  run_no INT64,
  window_start TIMESTAMP,
  dim_key STRING,
  dim_key_hash STRING,
  started_at TIMESTAMP,
  heartbeat_at TIMESTAMP,
  claimed_by STRING,
  bytes_limit INT64,
  bytes_processed INT64,
  override_by STRING,
  override_at TIMESTAMP,
  override_reason STRING,
  refusal_reason STRING,
  warnings STRING,
  context STRING,
  matched_count INT64,
  only_in_a_count INT64,
  only_in_b_count INT64,
  value_diff_count INT64,
  duplicate_key_count INT64,
  duplicate_record_count INT64,
  source_a_records INT64,
  source_b_records INT64,
  deleted_at TIMESTAMP,
  deleted_by STRING,
  delete_reason STRING
)
PARTITION BY DATE(requested_at)
OPTIONS (kms_key_name = 'projects/vf-uk-raid-prd-kms/locations/europe-west2/keyRings/vf-uk-raid-pre-prod-kms-ring/cryptoKeys/vf-uk-raid-pre-prod-kms-key');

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

-- Legacy (runs before ddl_recon_detail_v2.sql): counts per category and a sample. They keep their 90 day expiry; new runs do not write here.
-- Detailed recon output: counts per category (MATCHED, ONLY_IN_A, ONLY_IN_B, VALUE_DIFF) and per file,
-- plus CONTEXT_* rows = file health (failed / quarantined / pending / duplicate) around the window.
CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM.recon_detail_summary` (
  request_id STRING NOT NULL, category STRING, a_file_id STRING, b_file_id STRING,
  row_count INT64, created_at TIMESTAMP
)
PARTITION BY DATE(created_at)
CLUSTER BY request_id
OPTIONS (partition_expiration_days = 90, kms_key_name = 'projects/vf-uk-raid-prd-kms/locations/europe-west2/keyRings/vf-uk-raid-pre-prod-kms-ring/cryptoKeys/vf-uk-raid-pre-prod-kms-key');

-- Sample of differing records (up to detail.sample_rows per category).
CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM.recon_detail_sample` (
  request_id STRING NOT NULL, category STRING, record_key STRING, a_file_id STRING, b_file_id STRING,
  a_values STRING, b_values STRING, created_at TIMESTAMP
)
PARTITION BY DATE(created_at)
CLUSTER BY request_id
OPTIONS (partition_expiration_days = 90, kms_key_name = 'projects/vf-uk-raid-prd-kms/locations/europe-west2/keyRings/vf-uk-raid-pre-prod-kms-ring/cryptoKeys/vf-uk-raid-pre-prod-kms-key');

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

CREATE OR REPLACE VIEW `vf-uk-raid-pre-prod.VPDB_ADM.v_recon_open_alarms` AS
SELECT alarm_id, recon_id, window_start, state, severity, breach_runs, first_raised_at, last_seen_at,
       acknowledged_by, note, summary, dim_key, dim_key_hash, dim_values, alarm_type, alarm_name, priority, driving_measure
FROM `vf-uk-raid-pre-prod.VPDB_ADM.recon_alarm`
WHERE state IN ('PENDING', 'OPEN', 'ACKNOWLEDGED')
ORDER BY window_start DESC;

-- Handy checks ---------------------------------------------------------
-- Latest result of one recon, mismatches only:
-- SELECT * FROM `vf-uk-raid-pre-prod.VPDB_ADM.recon_result` WHERE recon_id = 'X' AND status != 'MATCH'
-- ORDER BY window_start DESC, ABS(diff) DESC LIMIT 100;
-- Is a result stale? Compare a_rows / b_rows with today's detail count for that window.
