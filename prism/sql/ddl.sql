-- =====================================================================
-- PRISM / PGW - DDL, monitoring, aggregate rebuild and recon queries
-- Project vf-uk-raid-pre-prod, location europe-west2. Run section by section.
-- =====================================================================

-- ---------------------------------------------------------------------
-- 1. Control dataset (default CMEK so every table in it is encrypted)
-- ---------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM`
OPTIONS (location = 'europe-west2', default_kms_key_name = 'projects/vf-uk-raid-prd-kms/locations/europe-west2/keyRings/vf-uk-raid-pre-prod-kms-ring/cryptoKeys/vf-uk-raid-pre-prod-kms-key');

-- 1a. File registry: one row per file identity
--     file_id = SHA256(source_type | base_name | crc32c)  (stable after the file is moved)
--     status: DISCOVERED | IN_PROGRESS | COMPLETED | FAILED | QUARANTINED | DUPLICATE | SUPERSEDED
CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM.file_registry` (
  file_id            STRING    NOT NULL,
  source_type        STRING    NOT NULL,   -- PGW
  bucket             STRING    NOT NULL,
  object_name        STRING    NOT NULL,   -- full path in input/ at discovery
  base_name          STRING    NOT NULL,
  current_path       STRING,               -- where the file lives now
  generation         INT64,
  size_bytes         INT64,
  crc32c             STRING    NOT NULL,   -- from GCS metadata
  gcs_updated_at     TIMESTAMP,
  status             STRING    NOT NULL,
  attempt_count      INT64     NOT NULL,
  claimed_by         STRING,               -- run_id holding the lease
  lease_expiry       TIMESTAMP,
  records_read       INT64,
  records_loaded     INT64,
  records_rejected   INT64,
  last_error         STRING,
  supersedes_file_id STRING,
  discovered_at      TIMESTAMP NOT NULL,
  started_at         TIMESTAMP,
  completed_at       TIMESTAMP,
  moved_at           TIMESTAMP,
  updated_at         TIMESTAMP
)
PARTITION BY DATE(discovered_at)
CLUSTER BY source_type, status, file_id;

-- 1b. Append-only attempt history
CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM.file_processing_log` (
  file_id STRING NOT NULL, attempt_no INT64, run_id STRING, event STRING,
  event_ts TIMESTAMP, records_count INT64, message STRING
)
PARTITION BY DATE(event_ts) CLUSTER BY file_id;

-- 1c. Rejected records written by Dataflow (record_offset = -1 means whole-file error)
CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM.file_reject_log` (
  file_id STRING, attempt_no INT64, record_offset INT64, reason STRING,
  raw_payload BYTES, created_at TIMESTAMP
)
PARTITION BY DATE(created_at) CLUSTER BY file_id;

-- 1d. Records read per file/attempt, written by Dataflow
CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM.file_read_counts` (
  file_id STRING NOT NULL, attempt_no INT64 NOT NULL, records_read INT64 NOT NULL,
  created_at TIMESTAMP
)
PARTITION BY DATE(created_at) CLUSTER BY file_id;

-- ---------------------------------------------------------------------
-- 2. PGW detail table (NEW - your repo wrote detail as CSV files, not BigQuery)
--    Columns come from pgw_schema.py. file_id lets us delete/reload one file cleanly.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_DAT.VP_T_EVENTS_DETAIL_PGW` (
  STARTTIME                 STRING,
  ENDTIME                   STRING,
  MES_EVENT_DURATION        FLOAT64,
  SERVED_MSISDN             STRING,
  APN                       STRING,
  CALL_TYPE                 STRING,
  EVENT_TYPE                STRING,
  SUBSCRIBER_TYPE           STRING,
  MES_CHARGED_AMOUNT        FLOAT64,
  CHARGING_CHARACTERISTICS  STRING,
  RATING_GROUP              STRING,
  RATTYPE                   STRING,
  MES_UPLINK_VOLUME         INT64,
  MES_DOWNLINK_VOLUME       INT64,
  SGSN_ADDRESS              STRING,
  GGSN_ADDRESS              STRING,
  SERVED_IMSI               STRING,
  FILTER_CODE               STRING,
  SESSION_ID                STRING,
  SERVICE_TYPE              STRING,
  FILENAME                  STRING,
  ACCESS_POINT_NAME_NI      STRING,
  PROC_DATE                 DATE,
  PROC_HOUR                 STRING,
  NE_ID                     STRING,
  MES_SEQ_NUM               STRING,
  MES_CDR_COUNT             FLOAT64,
  MES_EVENT_COUNT           FLOAT64,
  TRAFF_CAT_900             STRING,
  NETWORK_IN                STRING,
  NETWORK_OUT               STRING,
  EVT_DATE                  DATE,
  DIM_END_DATE              STRING,
  DIM_EVENT_TYPE_ID         INT64,
  DIM_CALL_TYPE_ID          INT64,
  DIM_SUBSCRIBER_TYPE_ID    INT64,
  DIM_SERVICE_TYPE_ID       INT64,
  DIM_NETWORK_IN_ID         INT64,
  DIM_NETWORK_OUT_ID        INT64,
  DIM_FILTER_CODE_ID        INT64,
  DIM_PORTED_ID             INT64,
  DIM_APN                   INT64,
  DIM_OWNER                 INT64,
  DIM_SUBSLOC               INT64,
  DIM_ENTITY                INT64,
  MES_DATA_VOLUME           INT64,
  FIELD1                    FLOAT64,
  FIELD2                    FLOAT64,
  FIELD3                    FLOAT64,
  FIELD4                    FLOAT64,
  FIELD5                    FLOAT64,
  FIELD6                    FLOAT64,
  FIELD7                    FLOAT64,
  FIELD8                    FLOAT64,
  file_id                   STRING,
  loaded_at                 TIMESTAMP
)
PARTITION BY EVT_DATE
CLUSTER BY file_id, DIM_END_DATE
OPTIONS (kms_key_name = 'projects/vf-uk-raid-prd-kms/locations/europe-west2/keyRings/vf-uk-raid-pre-prod-kms-ring/cryptoKeys/vf-uk-raid-pre-prod-kms-key');

-- 2b. Staging: SAME columns, same order, attempt_no LAST. Dataflow loads here (batch load jobs).
--     Rows older than 7 days expire automatically.
CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_DAT.TMP_VP_T_EVENTS_DETAIL_PGW_STG`
PARTITION BY DATE(loaded_at)
CLUSTER BY file_id
OPTIONS (partition_expiration_days = 7, kms_key_name = 'projects/vf-uk-raid-prd-kms/locations/europe-west2/keyRings/vf-uk-raid-pre-prod-kms-ring/cryptoKeys/vf-uk-raid-pre-prod-kms-key')
AS
SELECT *, CAST(NULL AS INT64) AS attempt_no
FROM `vf-uk-raid-pre-prod.VPDB_DAT.VP_T_EVENTS_DETAIL_PGW`
WHERE FALSE;



CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_DAT.VP_T_EVENTS_DETAIL_NCC` (

  -- ================================================================
  -- Record classification and event timestamps
  -- ================================================================
  FINAL_RECORD_TYPE                            STRING,
  STARTTIME                                    STRING,
  ENDTIME                                      STRING,

  -- ================================================================
  -- Core NCC output fields
  -- ================================================================
  RDR_DURATION                                 FLOAT64,
  A_NUMBER                                     STRING,
  B_NUMBER                                     STRING,
  CALL_TYPE                                    STRING,
  EVENT_TYPE                                   STRING,
  SUBS_TYPE                                    STRING,
  RDR_CALL_COST                                FLOAT64,
  RDR_GROSS_CALL_COST                          FLOAT64,
  MES_CHARGED_AMOUNT                           FLOAT64,
  RDR_SUBSCRIPTION_CHARGE                      FLOAT64,
  RDR_EVENT_LABEL                              STRING,
  RDR_EVENT_RESULT                             STRING,
  RDR_CALL_VOLUME                              FLOAT64,
  RDR_ROUNDED_CALL_VOLUME                      FLOAT64,
  RDR_BAND_LABEL                               STRING,
  RDR_PS_TRAFFIC_CATEGORY_ID                   STRING,
  PRODUCT                                      STRING,
  RDR_PRE_POST_PAID_CALL                       STRING,
  DIM_SERVICE_TYPE_ID                          INT64,
  RDR_CHARGING_ID                              STRING,

  -- ================================================================
  -- Pre/post event values
  -- ================================================================
  RDR_PRE_EVENT_PRIMARY_BALANCE                FLOAT64,
  RDR_POST_EVENT_PRIMARY_BALANCE               FLOAT64,
  RDR_PRE_EVENT_EMERGENCY_TOPUP_STATE          STRING,
  RDR_POST_EVENT_EMERGENCY_TOPUP_STATE         STRING,
  RDR_PRE_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT    FLOAT64,
  RDR_POST_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT   FLOAT64,
  RDR_PRE_EVENT_SIM_STATE_CODE                 STRING,
  RDR_POST_EVENT_SIM_STATE_CODE                STRING,

  -- ================================================================
  -- Service, bundle and event attributes
  -- ================================================================
  RDR_DISCOUNT_IDS                             STRING,
  RDR_SERVICE_SPECIFIC_DATA_2                  STRING,
  RDR_SERVICE_SPECIFIC_DATA_3                  STRING,
  RDR_SERVICE_SPECIFIC_DATA_4                  STRING,
  BUNDLE_CONTROL                               STRING,
  RDR_BUNDLE_USAGE_INDICATION                  STRING,
  RDR_GENERATION_TIMESTAMP                     STRING,
  RDR_CALL_DIRECTION                           STRING,
  RDR_PS_TRAFFIC_RULEBASE_ID                   STRING,
  MES_SEQ_NUM                                  STRING,
  DIM_FILTER_CODE_ID                           STRING,
  SUBS_LOC                                     STRING,
  DIM_FILENAME                                 STRING,
  CHG_ID                                       STRING,
  RDR_ROUNDED_CALL_DURATION                    FLOAT64,
  RDR_ACCOUNT_ID                               STRING,
  RDR_ACCESS_POINT                             STRING,
  RDR_MULTIPLE_AMA_SEQUENCE_NUMBER             STRING,
  RDR_REFERENCE_DATA_1                         STRING,
  RDR_REFERENCE_DATA_2                         STRING,
  RDR_REFERENCE_DATA_3                         STRING,
  RDR_VOLUME_BUCKET_MEASUREMENT_INDICATOR      STRING,
  RDR_CONTENT_TYPE                             STRING,
  RDR_CALLED_PARTY_ADDRESS                     STRING,
  RDR_CALLING_PARTY_ADDRESS                    STRING,
  RDR_PDP_DURATION                             FLOAT64,
  MES_DATA_VOLUME                              INT64,

  -- ================================================================
  -- Network and charging attributes
  -- ================================================================
  RDR_SERVING_SGSN_IP_ADDRESS                  STRING,
  RDR_SMSC_ADDRESS                             STRING,
  RDR_SERVICE_TYPE                             STRING,
  RDR_GGSN_ADDRESS                             STRING,
  RDR_IMS_CHARGING_ID                          STRING,
  RDR_ORIGINAL_CALL_CHARGE                     FLOAT64,
  RDR_LAST_RECORD_INDICATOR                    STRING,
  RDR_ENHANCED_ACCESS_TECHNOLOGY_TYPE          STRING,
  RDR_PROVIDER_ID_CODE                         STRING,
  RDR_SCP_NUMBER_OVERFLOW                      STRING,
  RDR_USAGE_DIRECTION                          STRING,
  DIM_DATASOURCE                               STRING,
  RDR_AMA_EVENT_COUNTER                        INT64,
  RDR_APPLIED_DISCOUNT_ID                      STRING,
  RDR_BEARER_CAPABILITY_CODE                   STRING,
  RDR_CALL_COST_PRIMARY_TARIFF                 FLOAT64,
  RDR_CALL_COST_SECONDARY_TARIFF               FLOAT64,

  -- ================================================================
  -- Call, tariff and Diameter attributes
  -- ================================================================
  RDR_CALL_START_TIME                          STRING,
  RDR_CALL_START_TIME_TIMEZONE                 STRING,
  RDR_CDR_REFERENCE_NUMBER                     STRING,
  RDR_CLASS_OF_SERVICE_CODE                    STRING,
  RDR_COUNTER_INDICATOR                        STRING,
  RDR_COUNTER_INDICATOR_OVERFLOW               STRING,
  RDR_COUNTER_RTDB_INFORMATION_INDICATOR       STRING,
  RDR_CORRELATED_CHARGING                      STRING,
  RDR_CREDIT_EXPIRY_DATE                       STRING,
  RDR_DATE_FOR_AMA                             STRING,
  RDR_DEFAULT_TARIFF_PLAN_AMA_COSP_CODE        STRING,
  RDR_DESTINATION_ZONE_CODE                    STRING,
  RDR_DIAL_ZONE_PLAN_CODE                      STRING,
  RDR_DIALLED_DIGITS                           STRING,
  RDR_DIALLED_DIGITS_OVERFLOW                  STRING,
  RDR_DIAMETER_SESSION_ID_HIGH                 STRING,
  RDR_DIAMETER_SESSION_ID_IDENTITY_PART        STRING,
  RDR_DIAMETER_SESSION_ID_LOW                  STRING,
  RDR_ENHANCED_CALL_REFERENCE                  STRING,
  RDR_ENHANCED_MERCHANT_ID                     STRING,
  RDR_ENHANCED_REQUESTING_SYSTEM               STRING,
  RDR_EXTENDED_DAY_OF_WEEK_CODE                STRING,
  RDR_GENERATION_TIMESTAMP_TIMEZONE            STRING,
  RDR_INITIAL_TARIFF_RATE                      STRING,
  RDR_LOCATION_INFORMATION_TYPE                STRING,

  -- ================================================================
  -- Free allowance values
  -- ================================================================
  RDR_N_FREE_BYTES                             FLOAT64,
  RDR_N_SECONDS_FREE                           FLOAT64,
  RDR_SECONDARY_N_FREE_SECONDS                 FLOAT64,
  RDR_NUMBER_OF_CALLS_IN_PROGRESS              INT64,
  RDR_ORIGIN_HOST                              STRING,
  RDR_ORIGINAL_DIALED_DIGITS                   STRING,
  RDR_ORIGINATING_ZONE_CODE                    STRING,
  RDR_PDP_CLOSURE_STATUS                       STRING,

  -- ================================================================
  -- Post-call CUC counters
  -- ================================================================
  RDR_POST_CALL_CUC_COUNTER_1                  FLOAT64,
  RDR_POST_CALL_CUC_COUNTER_2                  FLOAT64,
  RDR_POST_CALL_CUC_COUNTER_3                  FLOAT64,
  RDR_POST_CALL_CUC_COUNTER_4                  FLOAT64,
  RDR_POST_CALL_CUC_COUNTER_5                  FLOAT64,
  RDR_POST_CALL_CUC_COUNTER_6                  FLOAT64,

  -- ================================================================
  -- Post-call bucket values
  -- ================================================================
  RDR_POST_CALL_BUCKET_VALUE_1                 FLOAT64,
  RDR_POST_CALL_BUCKET_VALUE_2                 FLOAT64,
  RDR_POST_CALL_BUCKET_VALUE_3                 FLOAT64,
  RDR_POST_CALL_BUCKET_VALUE_4                 FLOAT64,
  RDR_POST_CALL_BUCKET_VALUE_5                 FLOAT64,
  RDR_POST_CALL_BUCKET_VALUE_6                 FLOAT64,
  RDR_POST_CALL_BUCKET_VALUE_7                 FLOAT64,
  RDR_POST_CALL_BUCKET_VALUE_8                 FLOAT64,
  RDR_POST_CALL_BUCKET_VALUE_9                 FLOAT64,
  RDR_POST_CALL_BUCKET_VALUE_10                FLOAT64,

  -- ================================================================
  -- Pre-call CUC counters
  -- ================================================================
  RDR_PRE_CALL_CUC_COUNTER_1                   FLOAT64,
  RDR_PRE_CALL_CUC_COUNTER_2                   FLOAT64,
  RDR_PRE_CALL_CUC_COUNTER_3                   FLOAT64,
  RDR_PRE_CALL_CUC_COUNTER_4                   FLOAT64,
  RDR_PRE_CALL_CUC_COUNTER_5                   FLOAT64,
  RDR_PRE_CALL_CUC_COUNTER_6                   FLOAT64,

  -- ================================================================
  -- Pre-call bucket values
  -- ================================================================
  RDR_PRE_CALL_BUCKET_VALUE_1                  FLOAT64,
  RDR_PRE_CALL_BUCKET_VALUE_2                  FLOAT64,
  RDR_PRE_CALL_BUCKET_VALUE_3                  FLOAT64,
  RDR_PRE_CALL_BUCKET_VALUE_4                  FLOAT64,
  RDR_PRE_CALL_BUCKET_VALUE_5                  FLOAT64,
  RDR_PRE_CALL_BUCKET_VALUE_6                  FLOAT64,
  RDR_PRE_CALL_BUCKET_VALUE_7                  FLOAT64,
  RDR_PRE_CALL_BUCKET_VALUE_8                  FLOAT64,
  RDR_PRE_CALL_BUCKET_VALUE_9                  FLOAT64,
  RDR_PRE_CALL_BUCKET_VALUE_10                 FLOAT64,

  -- ================================================================
  -- Allowance, usage and classification
  -- ================================================================
  RDR_REASON_CODE_1                            STRING,
  RDR_SECONDARY_PARTY_MVNO_CODE               STRING,
  RDR_SECOND_TARIFF_RATE                       FLOAT64,
  RDR_TARIFF_PLAN_COSP_AMA_CODE                STRING,
  RDR_TOTAL_USED_FREE_UNITS                    FLOAT64,
  RDR_TOTAL_USED_FREE_SECONDS                  FLOAT64,
  RDR_TOTAL_USED_FREE_BYTES                    FLOAT64,
  RDR_TOTAL_USED_FREE_ITEMS                    FLOAT64,
  RDR_USAGE_BASED_DISCOUNT_AMA_CODE            STRING,
  DIM_ENTITY                                   STRING,
  MES_CDR_COUNT                                FLOAT64,
  MES_EVENT_COUNT                              FLOAT64,
  DIM_CALL_NO_GRP_ID                           INT64,
  RDR_AMA_VALIDITY_PERIOD                      STRING,
  AUX_LOOKUP_VALUE                             STRING,
  RDR_FEATURE_PACKAGE_ID                       STRING,

  -- ================================================================
  -- Balance and IOU values
  -- ================================================================
  BALANCE_DIFF                                 FLOAT64,
  IOU_BALANCE_DIFF                             FLOAT64,
  EXPIRED_BAL_DIFF                             FLOAT64,
  RDR_ENHANCED_REFERENCE                      STRING,
  RDR_TOPUP_STATE_TRANSACTION_ID               STRING,
  IOU_AUX_MES_CHG_AMT                         FLOAT64,
  PRE_IOU_BAL_D100K                            FLOAT64,
  POST_IOU_BAL_D100K                           FLOAT64,

  -- ================================================================
  -- Local event, access and top-up attributes
  -- ================================================================
  RATING_TYPE                                  STRING,
  TIME_OFFSET                                  STRING,
  LOCAL_START_DATE                             DATE,
  LOCAL_START_HOUR                             STRING,
  RDR_USER_ACCESS_ID                           STRING,
  RDR_USER_ACCESS_ID_OVERFLOW                  STRING,
  RDR_MISSED_AMOUNT                            FLOAT64,
  RDR_ENHANCED_LOCATION_INFORMATION            STRING,
  DIM_APN                                      INT64,
  DIM_TOPUP_REASON_CODE_VALUE                  STRING,
  DIM_TOPUP_PAYMENT_METHOD_VALUE               STRING,
  DIM_TOPUP_BUSINESS_SOURCE_VALUE              STRING,
  DIM_TOPUP_IMPLEMENTATION_SOURCE_VALUE        STRING,
  DIM_SOP_ID_VALUE                             STRING,
  DIM_PAYMENT_TRANSACTION_ID                   STRING,
  DIM_SIEBEL_AGENT_ID                          STRING,
  DIM_RETAILER_STORE_ID                        STRING,
  CHARGED_PARTY                                STRING,
  RDR_TOPUP_TRANSACTION_ID                     STRING,
  RDR_PROMOTION_TARIFF_PLAN_START_TIME         STRING,
  RDR_PROMOTION_TARIFF_PLAN_END_TIME           STRING,
  RDR_CLASS_OF_SERVICE                         STRING,
  RDR_OLD_SMS_A_BAR                            STRING,
  RDR_OLD_SMS_P_BAR                            STRING,
  RDR_RECORD_EVENT_RESULT                      STRING,
  RDR_FINAL_RECHARGE_AMOUNT                    FLOAT64,
  RDR_REQUEST_REASON                           STRING,
  RDR_SUBSCRIPTION_ID_DATA                     STRING,
  RDR_ROAMING_INDICATOR                        STRING,

  -- ================================================================
  -- NCC derived dimensions / measures
  -- ================================================================
  DIM_EVENT_TYPE_ID                            STRING,
  DIM_APN_ID                                   INT64,
  DIM_NETWORK_OUT_ID                           STRING,
  DIM_NE_ID                                    STRING,
  DIM_PROC_DATE                                DATE,
  DIM_PROC_HOUR                                STRING,
  DIM_DURATION_STEP                            STRING,
  MES_EVENT_DURATION                           FLOAT64,
  DIM_END_DATE                                 STRING,
  DIM_END_HOUR                                 STRING,
  TMP_M_AUX_DATE                               STRING,

  -- ================================================================
  -- Reserved fields
  -- ================================================================
  FIELD1                                       INT64,
  FIELD2                                       INT64,
  FIELD3                                       INT64,
  FIELD4                                       INT64,
  FIELD5                                       STRING,
  FIELD6                                       STRING,
  FIELD7                                       STRING,
  FIELD8                                       STRING,
  FIELD9                                       DATE,
  FIELD10                                      DATE,

  -- ================================================================
  -- PRISM technical / file tracking
  -- ================================================================
  EVT_DATE                                     DATE,
  file_id                                      STRING,
  loaded_at                                    TIMESTAMP
)
PARTITION BY EVT_DATE
CLUSTER BY file_id, DIM_END_DATE
OPTIONS (
  kms_key_name = 'projects/vf-uk-raid-prd-kms/locations/europe-west2/keyRings/vf-uk-raid-pre-prod-kms-ring/cryptoKeys/vf-uk-raid-pre-prod-kms-key'
);


CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_DAT.TMP_VP_T_EVENTS_DETAIL_NCC_STG`
PARTITION BY DATE(loaded_at)
CLUSTER BY file_id
OPTIONS (partition_expiration_days = 7, kms_key_name = 'projects/vf-uk-raid-prd-kms/locations/europe-west2/keyRings/vf-uk-raid-pre-prod-kms-ring/cryptoKeys/vf-uk-raid-pre-prod-kms-key')
AS
SELECT *, CAST(NULL AS INT64) AS attempt_no
FROM `vf-uk-raid-pre-prod.VPDB_DAT.VP_T_EVENTS_DETAIL_NCC`
WHERE FALSE;


-- ---------------------------------------------------------------------
-- 3. Monitoring views
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW `vf-uk-raid-pre-prod.VPDB_ADM.v_file_status_daily` AS
SELECT DATE(discovered_at) AS day, source_type, status, COUNT(*) AS files,
       SUM(records_loaded) AS records_loaded, SUM(records_rejected) AS records_rejected
FROM `vf-uk-raid-pre-prod.VPDB_ADM.file_registry`
GROUP BY day, source_type, status;

CREATE OR REPLACE VIEW `vf-uk-raid-pre-prod.VPDB_ADM.v_stuck_files` AS
SELECT file_id, source_type, object_name, status, attempt_count, claimed_by, lease_expiry,
       last_error, discovered_at, TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), discovered_at, HOUR) AS age_hours
FROM `vf-uk-raid-pre-prod.VPDB_ADM.file_registry`
WHERE status IN ('DISCOVERED','FAILED','QUARANTINED')
   OR (status = 'IN_PROGRESS' AND lease_expiry < CURRENT_TIMESTAMP());

-- ---------------------------------------------------------------------
-- 4. AGGREGATE - built LATER from detail (not in the pipeline).
--    VP_T_EVENTS_READINESS is shared with other sources, so rebuild only THIS source:
--    delete + re-insert for the touched EVT_DATEs and this source's DIM_ENTITY.
--    DIM_ENTITY for PGW = lookup id of 'M100_SWITCHES_PGW' (see query 4a).
-- ---------------------------------------------------------------------
-- 4a. entity id used by PGW rows
-- SELECT DISTINCT DIM_ENTITY FROM `vf-uk-raid-pre-prod.VPDB_DAT.VP_T_EVENTS_DETAIL_PGW`;

-- 4b. dates touched by files completed since @since
-- SELECT DISTINCT d.EVT_DATE
-- FROM `vf-uk-raid-pre-prod.VPDB_DAT.VP_T_EVENTS_DETAIL_PGW` d
-- JOIN `vf-uk-raid-pre-prod.VPDB_ADM.file_registry` r USING (file_id)
-- WHERE r.source_type = 'PGW' AND r.completed_at >= @since;

-- 4c. rebuild (params: @dates ARRAY<DATE>, @entity INT64). Safe to re-run any time.
BEGIN TRANSACTION;

DELETE FROM `vf-uk-raid-pre-prod.VPDB_DAT.VP_T_EVENTS_READINESS`
WHERE EVT_DATE IN UNNEST(@dates) AND DIM_ENTITY = @entity;

INSERT INTO `vf-uk-raid-pre-prod.VPDB_DAT.VP_T_EVENTS_READINESS`
  (EVT_DATE,
  DIM_END_DATE,
  DIM_EVENT_TYPE_ID,
  DIM_CALL_TYPE_ID,
  DIM_SUBSCRIBER_TYPE_ID,
  DIM_SERVICE_TYPE_ID,
  DIM_NETWORK_IN_ID,
  DIM_NETWORK_OUT_ID,
  DIM_FILTER_CODE_ID,
  DIM_PORTED_ID,
  DIM_APN,
  DIM_OWNER,
  DIM_SUBSLOC,
  DIM_ENTITY,
  MES_EVENT_COUNT,
  MES_EVENT_DURATION,
  MES_DATA_VOLUME,
  MES_DOWNLINK_VOLUME,
  MES_UPLINK_VOLUME,
  MES_CHARGED_AMOUNT,
  MES_CDR_COUNT,
  FIELD1,
  FIELD2,
  FIELD3,
  FIELD4,
  FIELD5,
  FIELD6,
  FIELD7,
  FIELD8)
SELECT
  EVT_DATE,
  DIM_END_DATE,
  DIM_EVENT_TYPE_ID,
  DIM_CALL_TYPE_ID,
  DIM_SUBSCRIBER_TYPE_ID,
  DIM_SERVICE_TYPE_ID,
  DIM_NETWORK_IN_ID,
  DIM_NETWORK_OUT_ID,
  DIM_FILTER_CODE_ID,
  DIM_PORTED_ID,
  DIM_APN,
  DIM_OWNER,
  DIM_SUBSLOC,
  DIM_ENTITY,
  SUM(MES_EVENT_COUNT) AS MES_EVENT_COUNT,
  SUM(MES_EVENT_DURATION) AS MES_EVENT_DURATION,
  SUM(MES_DATA_VOLUME) AS MES_DATA_VOLUME,
  SUM(MES_DOWNLINK_VOLUME) AS MES_DOWNLINK_VOLUME,
  SUM(MES_UPLINK_VOLUME) AS MES_UPLINK_VOLUME,
  SUM(MES_CHARGED_AMOUNT) AS MES_CHARGED_AMOUNT,
  SUM(MES_CDR_COUNT) AS MES_CDR_COUNT,
  SUM(FIELD1) AS FIELD1,
  SUM(FIELD2) AS FIELD2,
  SUM(FIELD3) AS FIELD3,
  SUM(FIELD4) AS FIELD4,
  SUM(FIELD5) AS FIELD5,
  SUM(FIELD6) AS FIELD6,
  SUM(FIELD7) AS FIELD7,
  SUM(FIELD8) AS FIELD8
FROM `vf-uk-raid-pre-prod.VPDB_DAT.VP_T_EVENTS_DETAIL_PGW`
WHERE EVT_DATE IN UNNEST(@dates) AND DIM_ENTITY = @entity
GROUP BY
  EVT_DATE,
  DIM_END_DATE,
  DIM_EVENT_TYPE_ID,
  DIM_CALL_TYPE_ID,
  DIM_SUBSCRIBER_TYPE_ID,
  DIM_SERVICE_TYPE_ID,
  DIM_NETWORK_IN_ID,
  DIM_NETWORK_OUT_ID,
  DIM_FILTER_CODE_ID,
  DIM_PORTED_ID,
  DIM_APN,
  DIM_OWNER,
  DIM_SUBSLOC,
  DIM_ENTITY;

COMMIT TRANSACTION;

-- ---------------------------------------------------------------------
-- 5. RECON
-- ---------------------------------------------------------------------
-- 5a. read vs loaded + rejected, per file (must return 0 rows)
SELECT file_id, object_name, records_read, records_loaded, records_rejected
FROM `vf-uk-raid-pre-prod.VPDB_ADM.file_registry`
WHERE source_type='PGW' AND status='COMPLETED'
  AND records_read != records_loaded + records_rejected;

-- 5b. registry vs detail rows, per file (must return 0 rows)
SELECT r.file_id, r.object_name, r.records_loaded, IFNULL(d.cnt,0) AS detail_rows
FROM `vf-uk-raid-pre-prod.VPDB_ADM.file_registry` r
LEFT JOIN (SELECT file_id, COUNT(*) AS cnt FROM `vf-uk-raid-pre-prod.VPDB_DAT.VP_T_EVENTS_DETAIL_PGW` GROUP BY file_id) d
  USING (file_id)
WHERE r.source_type='PGW' AND r.status='COMPLETED' AND IFNULL(d.cnt,0) != r.records_loaded;

-- 5c. detail vs aggregate per EVT_DATE (rows and volume must match)
SELECT d.EVT_DATE, d.detail_rows, a.agg_cdr_count, d.detail_volume, a.agg_volume
FROM (SELECT EVT_DATE, COUNT(*) AS detail_rows, SUM(MES_DATA_VOLUME) AS detail_volume
      FROM `vf-uk-raid-pre-prod.VPDB_DAT.VP_T_EVENTS_DETAIL_PGW` WHERE DIM_ENTITY = @entity GROUP BY EVT_DATE) d
LEFT JOIN (SELECT EVT_DATE, SUM(MES_CDR_COUNT) AS agg_cdr_count, SUM(MES_DATA_VOLUME) AS agg_volume
           FROM `vf-uk-raid-pre-prod.VPDB_DAT.VP_T_EVENTS_READINESS` WHERE DIM_ENTITY = @entity GROUP BY EVT_DATE) a
  USING (EVT_DATE)
WHERE d.detail_rows != IFNULL(a.agg_cdr_count,0) OR d.detail_volume != IFNULL(a.agg_volume,0);

-- ---------------------------------------------------------------------
-- 6. Ops
-- ---------------------------------------------------------------------
-- Retry a quarantined file
-- UPDATE `vf-uk-raid-pre-prod.VPDB_ADM.file_registry`
-- SET status='DISCOVERED', attempt_count=0, claimed_by=NULL, lease_expiry=NULL,
--     last_error=NULL, updated_at=CURRENT_TIMESTAMP()
-- WHERE file_id='<file_id>' AND status='QUARANTINED';
-- (copy the file back into the input folder first)

-- Force-release a stuck lease
-- UPDATE `vf-uk-raid-pre-prod.VPDB_ADM.file_registry`
-- SET lease_expiry=TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 MINUTE)
-- WHERE file_id='<file_id>' AND status='IN_PROGRESS';


-- =====================================================================
-- 8. RUN TRACKING (flex / Cloud Run mode and VM test mode)
--    One row per orchestrator run. Used to (a) stand down when an earlier run of the same source is alive,
--    (b) find runs that died and finish their Dataflow job instead of launching a second one.
--    status: STARTING | CLAIMED | LAUNCHED | FINALISING | DONE | FAILED | ABANDONED | ORPHANED | ADOPTED
-- =====================================================================
CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM.prism_runs` (
  run_id        STRING    NOT NULL,
  source_type   STRING    NOT NULL,
  status        STRING    NOT NULL,
  job_id        STRING,               -- Dataflow job id once launched
  manifest_uri  STRING,
  adopted_by    STRING,               -- run that is finishing this one after it died
  started_at    TIMESTAMP NOT NULL,
  heartbeat_at  TIMESTAMP,            -- refreshed about once a minute while the run is alive
  finished_at   TIMESTAMP,
  note          STRING,
  config_version STRING,              -- which configuration version this run used
  transform_version INT64,            -- which approved transformation code version this run used (prism_transform_code)
  transform_sha STRING                -- its SHA-256
)
PARTITION BY DATE(started_at)
CLUSTER BY source_type, status
OPTIONS (partition_expiration_days = 90, kms_key_name = 'projects/vf-uk-raid-prd-kms/locations/europe-west2/keyRings/vf-uk-raid-pre-prod-kms-ring/cryptoKeys/vf-uk-raid-pre-prod-kms-key');

-- Runs that look dead right now (adjust the minutes to orphan_after_min):
-- SELECT * FROM `vf-uk-raid-pre-prod.VPDB_ADM.prism_runs`
-- WHERE started_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
--   AND (status = 'ORPHANED' OR (status IN ('STARTING','CLAIMED','LAUNCHED','FINALISING','ADOPTED')
--        AND heartbeat_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 15 MINUTE)));

-- ---------------------------------------------------------------------
-- MIGRATION for an existing installation (run once BEFORE deploying the orchestrator that records the transformation version):
-- ALTER TABLE `vf-uk-raid-pre-prod.VPDB_ADM.prism_runs` ADD COLUMN IF NOT EXISTS transform_version INT64, ADD COLUMN IF NOT EXISTS transform_sha STRING;
-- Which logic processed which run:
-- SELECT run_id, source_type, started_at, transform_version, LEFT(transform_sha, 12) AS sha FROM `vf-uk-raid-pre-prod.VPDB_ADM.prism_runs` ORDER BY started_at DESC LIMIT 50;
