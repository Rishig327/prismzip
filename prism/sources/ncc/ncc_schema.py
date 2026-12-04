"""
ncc_schema.py - typed schema of the NCC detail table (pure Python, no Beam).

Single source of truth:
    - Used by the NCC plugin for type coercion.
    - Used by make_ncc_ddl.py to generate BigQuery DDL.
    - Used to build the NCC staging-table schema.

Naming:
    Source fields containing hyphens are normalized to underscores before
    being written to BigQuery.

Order matters:
    staging schema = detail columns in this order + attempt_no LAST.
"""

# (column, BigQuery type)
DETAIL_SCHEMA = [
    # ------------------------------------------------------------------
    # Record classification and event timestamps
    # ------------------------------------------------------------------
    ("FINAL_RECORD_TYPE", "STRING"),
    ("STARTTIME", "STRING"),
    ("ENDTIME", "STRING"),

    # ------------------------------------------------------------------
    # Core NCC output fields
    # ------------------------------------------------------------------
    ("RDR_DURATION", "FLOAT64"),
    ("A_NUMBER", "STRING"),
    ("B_NUMBER", "STRING"),
    ("CALL_TYPE", "STRING"),
    ("EVENT_TYPE", "STRING"),
    ("SUBS_TYPE", "STRING"),
    ("RDR_CALL_COST", "FLOAT64"),
    ("RDR_GROSS_CALL_COST", "FLOAT64"),
    ("MES_CHARGED_AMOUNT", "FLOAT64"),
    ("RDR_SUBSCRIPTION_CHARGE", "FLOAT64"),
    ("RDR_EVENT_LABEL", "STRING"),
    ("RDR_EVENT_RESULT", "STRING"),
    ("RDR_CALL_VOLUME", "FLOAT64"),
    ("RDR_ROUNDED_CALL_VOLUME", "FLOAT64"),
    ("RDR_BAND_LABEL", "STRING"),
    ("RDR_PS_TRAFFIC_CATEGORY_ID", "STRING"),
    ("PRODUCT", "STRING"),
    ("RDR_PRE_POST_PAID_CALL", "STRING"),
    ("DIM_SERVICE_TYPE_ID", "INT64"),
    ("RDR_CHARGING_ID", "STRING"),

    # ------------------------------------------------------------------
    # Pre-event and post-event values
    # Source names containing "-" are normalized to "_".
    # ------------------------------------------------------------------
    ("RDR_PRE_EVENT_PRIMARY_BALANCE", "FLOAT64"),
    ("RDR_POST_EVENT_PRIMARY_BALANCE", "FLOAT64"),
    ("RDR_PRE_EVENT_EMERGENCY_TOPUP_STATE", "STRING"),
    ("RDR_POST_EVENT_EMERGENCY_TOPUP_STATE", "STRING"),
    ("RDR_PRE_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT", "FLOAT64"),
    ("RDR_POST_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT", "FLOAT64"),
    ("RDR_PRE_EVENT_SIM_STATE_CODE", "STRING"),
    ("RDR_POST_EVENT_SIM_STATE_CODE", "STRING"),

    # ------------------------------------------------------------------
    # Service, bundle and event attributes
    # ------------------------------------------------------------------
    ("RDR_DISCOUNT_IDS", "STRING"),
    ("RDR_SERVICE_SPECIFIC_DATA_2", "STRING"),
    ("RDR_SERVICE_SPECIFIC_DATA_3", "STRING"),
    ("RDR_SERVICE_SPECIFIC_DATA_4", "STRING"),
    ("BUNDLE_CONTROL", "STRING"),
    ("RDR_BUNDLE_USAGE_INDICATION", "STRING"),
    ("RDR_GENERATION_TIMESTAMP", "STRING"),
    ("RDR_CALL_DIRECTION", "STRING"),
    ("RDR_PS_TRAFFIC_RULEBASE_ID", "STRING"),
    ("MES_SEQ_NUM", "STRING"),
    ("DIM_FILTER_CODE_ID", "STRING"),
    ("SUBS_LOC", "STRING"),
    ("DIM_FILENAME", "STRING"),
    ("CHG_ID", "STRING"),
    ("RDR_ROUNDED_CALL_DURATION", "FLOAT64"),
    ("RDR_ACCOUNT_ID", "STRING"),
    ("RDR_ACCESS_POINT", "STRING"),
    ("RDR_MULTIPLE_AMA_SEQUENCE_NUMBER", "STRING"),
    ("RDR_REFERENCE_DATA_1", "STRING"),
    ("RDR_REFERENCE_DATA_2", "STRING"),
    ("RDR_REFERENCE_DATA_3", "STRING"),
    ("RDR_VOLUME_BUCKET_MEASUREMENT_INDICATOR", "STRING"),
    ("RDR_CONTENT_TYPE", "STRING"),
    ("RDR_CALLED_PARTY_ADDRESS", "STRING"),
    ("RDR_CALLING_PARTY_ADDRESS", "STRING"),
    ("RDR_PDP_DURATION", "FLOAT64"),
    ("MES_DATA_VOLUME", "INT64"),

    # ------------------------------------------------------------------
    # Network and charging attributes
    # ------------------------------------------------------------------
    ("RDR_SERVING_SGSN_IP_ADDRESS", "STRING"),
    ("RDR_SMSC_ADDRESS", "STRING"),
    ("RDR_SERVICE_TYPE", "STRING"),
    ("RDR_GGSN_ADDRESS", "STRING"),
    ("RDR_IMS_CHARGING_ID", "STRING"),
    ("RDR_ORIGINAL_CALL_CHARGE", "FLOAT64"),
    ("RDR_LAST_RECORD_INDICATOR", "STRING"),
    ("RDR_ENHANCED_ACCESS_TECHNOLOGY_TYPE", "STRING"),
    ("RDR_PROVIDER_ID_CODE", "STRING"),
    ("RDR_SCP_NUMBER_OVERFLOW", "STRING"),
    ("RDR_USAGE_DIRECTION", "STRING"),
    ("DIM_DATASOURCE", "STRING"),
    ("RDR_AMA_EVENT_COUNTER", "INT64"),
    ("RDR_APPLIED_DISCOUNT_ID", "STRING"),
    ("RDR_BEARER_CAPABILITY_CODE", "STRING"),
    ("RDR_CALL_COST_PRIMARY_TARIFF", "FLOAT64"),
    ("RDR_CALL_COST_SECONDARY_TARIFF", "FLOAT64"),

    # ------------------------------------------------------------------
    # Call, tariff and Diameter attributes
    # ------------------------------------------------------------------
    ("RDR_CALL_START_TIME", "STRING"),
    ("RDR_CALL_START_TIME_TIMEZONE", "STRING"),
    ("RDR_CDR_REFERENCE_NUMBER", "STRING"),
    ("RDR_CLASS_OF_SERVICE_CODE", "STRING"),
    ("RDR_COUNTER_INDICATOR", "STRING"),
    ("RDR_COUNTER_INDICATOR_OVERFLOW", "STRING"),
    ("RDR_COUNTER_RTDB_INFORMATION_INDICATOR", "STRING"),
    ("RDR_CORRELATED_CHARGING", "STRING"),
    ("RDR_CREDIT_EXPIRY_DATE", "STRING"),
    ("RDR_DATE_FOR_AMA", "STRING"),
    ("RDR_DEFAULT_TARIFF_PLAN_AMA_COSP_CODE", "STRING"),
    ("RDR_DESTINATION_ZONE_CODE", "STRING"),
    ("RDR_DIAL_ZONE_PLAN_CODE", "STRING"),
    ("RDR_DIALLED_DIGITS", "STRING"),
    ("RDR_DIALLED_DIGITS_OVERFLOW", "STRING"),
    ("RDR_DIAMETER_SESSION_ID_HIGH", "STRING"),
    ("RDR_DIAMETER_SESSION_ID_IDENTITY_PART", "STRING"),
    ("RDR_DIAMETER_SESSION_ID_LOW", "STRING"),
    ("RDR_ENHANCED_CALL_REFERENCE", "STRING"),
    ("RDR_ENHANCED_MERCHANT_ID", "STRING"),
    ("RDR_ENHANCED_REQUESTING_SYSTEM", "STRING"),
    ("RDR_EXTENDED_DAY_OF_WEEK_CODE", "STRING"),
    ("RDR_GENERATION_TIMESTAMP_TIMEZONE", "STRING"),
    ("RDR_INITIAL_TARIFF_RATE", "STRING"),
    ("RDR_LOCATION_INFORMATION_TYPE", "STRING"),
    ("RDR_N_FREE_BYTES", "FLOAT64"),
    ("RDR_N_SECONDS_FREE", "FLOAT64"),
    ("RDR_SECONDARY_N_FREE_SECONDS", "FLOAT64"),
    ("RDR_NUMBER_OF_CALLS_IN_PROGRESS", "INT64"),
    ("RDR_ORIGIN_HOST", "STRING"),
    ("RDR_ORIGINAL_DIALED_DIGITS", "STRING"),
    ("RDR_ORIGINATING_ZONE_CODE", "STRING"),
    ("RDR_PDP_CLOSURE_STATUS", "STRING"),

    # ------------------------------------------------------------------
    # Post-call CUC counters
    # ------------------------------------------------------------------
    ("RDR_POST_CALL_CUC_COUNTER_1", "FLOAT64"),
    ("RDR_POST_CALL_CUC_COUNTER_2", "FLOAT64"),
    ("RDR_POST_CALL_CUC_COUNTER_3", "FLOAT64"),
    ("RDR_POST_CALL_CUC_COUNTER_4", "FLOAT64"),
    ("RDR_POST_CALL_CUC_COUNTER_5", "FLOAT64"),
    ("RDR_POST_CALL_CUC_COUNTER_6", "FLOAT64"),

    # ------------------------------------------------------------------
    # Post-call bucket values
    # ------------------------------------------------------------------
    ("RDR_POST_CALL_BUCKET_VALUE_1", "FLOAT64"),
    ("RDR_POST_CALL_BUCKET_VALUE_2", "FLOAT64"),
    ("RDR_POST_CALL_BUCKET_VALUE_3", "FLOAT64"),
    ("RDR_POST_CALL_BUCKET_VALUE_4", "FLOAT64"),
    ("RDR_POST_CALL_BUCKET_VALUE_5", "FLOAT64"),
    ("RDR_POST_CALL_BUCKET_VALUE_6", "FLOAT64"),
    ("RDR_POST_CALL_BUCKET_VALUE_7", "FLOAT64"),
    ("RDR_POST_CALL_BUCKET_VALUE_8", "FLOAT64"),
    ("RDR_POST_CALL_BUCKET_VALUE_9", "FLOAT64"),
    ("RDR_POST_CALL_BUCKET_VALUE_10", "FLOAT64"),

    # ------------------------------------------------------------------
    # Pre-call CUC counters
    # ------------------------------------------------------------------
    ("RDR_PRE_CALL_CUC_COUNTER_1", "FLOAT64"),
    ("RDR_PRE_CALL_CUC_COUNTER_2", "FLOAT64"),
    ("RDR_PRE_CALL_CUC_COUNTER_3", "FLOAT64"),
    ("RDR_PRE_CALL_CUC_COUNTER_4", "FLOAT64"),
    ("RDR_PRE_CALL_CUC_COUNTER_5", "FLOAT64"),
    ("RDR_PRE_CALL_CUC_COUNTER_6", "FLOAT64"),

    # ------------------------------------------------------------------
    # Pre-call bucket values
    # ------------------------------------------------------------------
    ("RDR_PRE_CALL_BUCKET_VALUE_1", "FLOAT64"),
    ("RDR_PRE_CALL_BUCKET_VALUE_2", "FLOAT64"),
    ("RDR_PRE_CALL_BUCKET_VALUE_3", "FLOAT64"),
    ("RDR_PRE_CALL_BUCKET_VALUE_4", "FLOAT64"),
    ("RDR_PRE_CALL_BUCKET_VALUE_5", "FLOAT64"),
    ("RDR_PRE_CALL_BUCKET_VALUE_6", "FLOAT64"),
    ("RDR_PRE_CALL_BUCKET_VALUE_7", "FLOAT64"),
    ("RDR_PRE_CALL_BUCKET_VALUE_8", "FLOAT64"),
    ("RDR_PRE_CALL_BUCKET_VALUE_9", "FLOAT64"),
    ("RDR_PRE_CALL_BUCKET_VALUE_10", "FLOAT64"),

    # ------------------------------------------------------------------
    # Allowance, usage and classification fields
    # ------------------------------------------------------------------
    ("RDR_REASON_CODE_1", "STRING"),
    ("RDR_SECONDARY_PARTY_MVNO_CODE", "STRING"),
    ("RDR_SECOND_TARIFF_RATE", "FLOAT64"),
    ("RDR_TARIFF_PLAN_COSP_AMA_CODE", "STRING"),
    ("RDR_TOTAL_USED_FREE_UNITS", "FLOAT64"),
    ("RDR_TOTAL_USED_FREE_SECONDS", "FLOAT64"),
    ("RDR_TOTAL_USED_FREE_BYTES", "FLOAT64"),
    ("RDR_TOTAL_USED_FREE_ITEMS", "FLOAT64"),
    ("RDR_USAGE_BASED_DISCOUNT_AMA_CODE", "STRING"),
    ("DIM_ENTITY", "STRING"),
    ("MES_CDR_COUNT", "FLOAT64"),
    ("MES_EVENT_COUNT", "FLOAT64"),
    ("DIM_CALL_NO_GRP_ID", "INT64"),
    ("RDR_AMA_VALIDITY_PERIOD", "STRING"),
    ("AUX_LOOKUP_VALUE", "STRING"),
    ("RDR_FEATURE_PACKAGE_ID", "STRING"),

    # ------------------------------------------------------------------
    # Balance and IOU values
    # ------------------------------------------------------------------
    ("BALANCE_DIFF", "FLOAT64"),
    ("IOU_BALANCE_DIFF", "FLOAT64"),
    ("EXPIRED_BAL_DIFF", "FLOAT64"),
    ("RDR_ENHANCED_REFERENCE", "STRING"),
    ("RDR_TOPUP_STATE_TRANSACTION_ID", "STRING"),
    ("IOU_AUX_MES_CHG_AMT", "FLOAT64"),
    ("PRE_IOU_BAL_D100K", "FLOAT64"),
    ("POST_IOU_BAL_D100K", "FLOAT64"),

    # ------------------------------------------------------------------
    # Local event, access and top-up attributes
    # ------------------------------------------------------------------
    ("RATING_TYPE", "STRING"),
    ("TIME_OFFSET", "STRING"),
    ("LOCAL_START_DATE", "DATE"),
    ("LOCAL_START_HOUR", "STRING"),
    ("RDR_USER_ACCESS_ID", "STRING"),
    ("RDR_USER_ACCESS_ID_OVERFLOW", "STRING"),
    ("RDR_MISSED_AMOUNT", "FLOAT64"),
    ("RDR_ENHANCED_LOCATION_INFORMATION", "STRING"),
    ("DIM_APN", "INT64"),
    ("DIM_TOPUP_REASON_CODE_VALUE", "STRING"),
    ("DIM_TOPUP_PAYMENT_METHOD_VALUE", "STRING"),
    ("DIM_TOPUP_BUSINESS_SOURCE_VALUE", "STRING"),
    ("DIM_TOPUP_IMPLEMENTATION_SOURCE_VALUE", "STRING"),
    ("DIM_SOP_ID_VALUE", "STRING"),
    ("DIM_PAYMENT_TRANSACTION_ID", "STRING"),
    ("DIM_SIEBEL_AGENT_ID", "STRING"),
    ("DIM_RETAILER_STORE_ID", "STRING"),
    ("CHARGED_PARTY", "STRING"),
    ("RDR_TOPUP_TRANSACTION_ID", "STRING"),
    ("RDR_PROMOTION_TARIFF_PLAN_START_TIME", "STRING"),
    ("RDR_PROMOTION_TARIFF_PLAN_END_TIME", "STRING"),
    ("RDR_CLASS_OF_SERVICE", "STRING"),
    ("RDR_OLD_SMS_A_BAR", "STRING"),
    ("RDR_OLD_SMS_P_BAR", "STRING"),
    ("RDR_RECORD_EVENT_RESULT", "STRING"),
    ("RDR_FINAL_RECHARGE_AMOUNT", "FLOAT64"),
    ("RDR_REQUEST_REASON", "STRING"),
    ("RDR_SUBSCRIPTION_ID_DATA", "STRING"),
    ("RDR_ROAMING_INDICATOR", "STRING"),

    # ------------------------------------------------------------------
    # NCC derived dimension and measure fields
    # ------------------------------------------------------------------
    ("DIM_EVENT_TYPE_ID", "STRING"),
    ("DIM_APN_ID", "INT64"),
    ("DIM_NETWORK_OUT_ID", "STRING"),
    ("DIM_NE_ID", "STRING"),
    ("DIM_PROC_DATE", "DATE"),
    ("DIM_PROC_HOUR", "STRING"),
    ("DIM_DURATION_STEP", "STRING"),
    ("MES_EVENT_DURATION", "FLOAT64"),
    ("DIM_END_DATE", "STRING"),
    ("DIM_END_HOUR", "STRING"),
    ("TMP_M_AUX_DATE", "STRING"),

    # ------------------------------------------------------------------
    # Reserved fields
    # ------------------------------------------------------------------
    ("FIELD1", "INT64"),
    ("FIELD2", "INT64"),
    ("FIELD3", "INT64"),
    ("FIELD4", "INT64"),
    ("FIELD5", "STRING"),
    ("FIELD6", "STRING"),
    ("FIELD7", "STRING"),
    ("FIELD8", "STRING"),
    ("FIELD9", "DATE"),
    ("FIELD10", "DATE"),

    # ------------------------------------------------------------------
    # PRISM technical and file-tracking fields
    # ------------------------------------------------------------------
    ("EVT_DATE", "DATE"),
    ("file_id", "STRING"),
    ("loaded_at", "TIMESTAMP"),
]