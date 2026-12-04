import apache_beam as beam
from LookupsManager import LookupManager

def is_set(value) -> bool:
    return value is not None and value != ""

def split_ncc_record(varname_str, varvalue_str):

    headers = [x.strip() for x in str(varname_str).split("|")]
    values = [x.strip() for x in str(varvalue_str).split("|")]

    if len(values) < len(headers):
        values.extend([""] * (len(headers) - len(values)))

    if len(values) > len(headers):
        values = values[:len(headers)]

    return dict(zip(headers, values))


def format_client_datetime(value):
    from datetime import datetime

    value = "" if value is None else str(value).strip()

    if value == "":
        return ""

    formats = [
        "%d/%m/%Y %H:%M:%S",
        "%Y-%m-%d-%H:%M:%S",
        "%Y-%m-%d %H:%M:%S"
    ]

    for fmt in formats:
        try:
            return datetime.strptime(value, fmt).strftime("%Y-%m-%d-%H:%M:%S")
        except ValueError:
            pass

    return value

def clean_sgsn_address(value):
    value = "" if value is None else str(value)

    value = value.replace("[", "")
    value = value.replace("]", "")
    value = value.replace("IPV4:", "")
    value = value.replace("IPV6:", "")
    value = value.strip()

    return value

def get_first_value(parsed, *keys):
    for key in keys:
        value = parsed.get(key, "")
        if value is not None and str(value).strip() != "":
            return str(value).strip()
    return ""


def to_int_safe(value):
    try:
        value = "" if value is None else str(value).strip()
        if value == "":
            return None
        return int(value)
    except Exception:
        return None


def derive_rdr_event_result(parsed):

    rdr_record_event_type = get_first_value(
        parsed,
        "recordEventType",
        "RDR_RECORD_EVENT_TYPE"
    )

    rdr_sub_record_event_type = get_first_value(
        parsed,
        "subRecordEventType",
        "RDR_SUB_RECORD_EVENT_TYPE"
    )

    rdr_request_type = get_first_value(
        parsed,
        "requestType",
        "RDR_REQUEST_TYPE"
    )

    rdr_record_event_result = get_first_value(
        parsed,
        "recordEventResult",
        "eventResult",
        "result",
        "RDR_RECORD_EVENT_RESULT"
    )

    rdr_result_code = get_first_value(
        parsed,
        "resultCode",
        "RDR_RESULT_CODE"
    )

    rdr_report_reason = get_first_value(
        parsed,
        "reportReason",
        "RDR_REPORT_REASON"
    )

    rdr_change_cdr_reason = get_first_value(
        parsed,
        "changeCdrReason",
        "RDR_CHANGE_CDR_REASON"
    )

    rdr_uncorrelated_session_handling = get_first_value(
        parsed,
        "uncorrelatedSessionHandling",
        "RDR_UNCORRELATED_SESSION_HANDLING"
    )

    rdr_charging_type = get_first_value(
        parsed,
        "chargingType",
        "RDR_CHARGING_TYPE"
    )

    rdr_record_event_result_num = to_int_safe(rdr_record_event_result)

    # ---------------------------------------------------
    # SMS MO rules
    # ---------------------------------------------------
    if (
        rdr_record_event_type == "SMS"
        and rdr_sub_record_event_type == "SMS_MO"
        and rdr_request_type == "EVENT_REQUEST"
    ):
        if rdr_record_event_result == "21":
            return "18"

        if rdr_record_event_result == "114" and rdr_result_code == "4012":
            return "253"

        if rdr_record_event_result_num is not None and rdr_record_event_result_num < 21:
            return "1"

        if (
            rdr_record_event_result_num is not None
            and rdr_record_event_result_num > 21
            and rdr_record_event_result != "114"
        ):
            return "19"

    # ---------------------------------------------------
    # SMS MT rules
    # ---------------------------------------------------
    if (
        rdr_record_event_type == "SMS"
        and rdr_sub_record_event_type == "SMS_MT"
        and rdr_request_type == "EVENT_REQUEST"
    ):
        if rdr_record_event_result == "114" and rdr_result_code == "4012":
            return "253"

        if rdr_record_event_result_num is not None and rdr_record_event_result_num < 21:
            return "1"

        if (
            rdr_record_event_result_num is not None
            and rdr_record_event_result_num > 21
            and rdr_record_event_result != "114"
        ):
            return "19"

    # ---------------------------------------------------
    # PS / GPRS rules
    # ---------------------------------------------------
    if rdr_record_event_type == "PS":

        if (
            rdr_request_type in ["UPDATE_REQUEST", "INITIAL_REQUEST", "TERMINATION_REQUEST"]
            and rdr_record_event_result_num is not None
            and rdr_record_event_result_num > 20
            and rdr_record_event_result not in ["114", "235"]
        ):
            return "19"

        if (
            rdr_request_type in ["UPDATE_REQUEST", "TERMINATION_REQUEST"]
            and rdr_record_event_result != ""
            and rdr_change_cdr_reason != ""
        ):
            return "229"

        if (
            rdr_request_type in ["UPDATE_REQUEST", "TERMINATION_REQUEST"]
            and rdr_result_code == "2001"
            and (
                rdr_record_event_result == "114"
                or (
                    rdr_record_event_result_num is not None
                    and rdr_record_event_result_num <= 20
                )
            )
        ):
            return "59"

        if (
            rdr_request_type == "UPDATE_REQUEST"
            and rdr_record_event_result == "235"
            and rdr_report_reason == "FINAL"
        ):
            return "253"

        if rdr_record_event_result != "":
            return "1"

    # ---------------------------------------------------
    # GySessionAudit rule
    # ---------------------------------------------------
    if (
        rdr_record_event_type == "GySessionAudit"
        and rdr_request_type != ""
        and rdr_record_event_result != ""
    ):
        return "139"

    # ---------------------------------------------------
    # MMS MO rules
    # ---------------------------------------------------
    if (
        rdr_record_event_type == "MMS"
        and rdr_sub_record_event_type == "MMS_MO"
        and rdr_request_type == "EVENT_REQUEST"
    ):
        if rdr_record_event_result_num is not None and rdr_record_event_result_num < 21:
            return "1"

        if rdr_record_event_result == "114" and rdr_result_code == "4012":
            return "253"

        if rdr_record_event_result_num is not None and rdr_record_event_result_num > 21:
            return "19"

        if rdr_record_event_result == "21":
            return "18"

    # ---------------------------------------------------
    # MMS_MR rules
    # ---------------------------------------------------
    if (
        rdr_record_event_type == "MMS_MR"
        and rdr_request_type == "EVENT_REQUEST"
    ):
        if rdr_record_event_result_num is not None and rdr_record_event_result_num < 21:
            return "1"

        if rdr_record_event_result == "114" and rdr_result_code == "4012":
            return "253"

        if (
            rdr_record_event_result_num is not None
            and rdr_record_event_result_num > 21
            and rdr_record_event_result != "114"
        ):
            return "19"

        if rdr_record_event_result == "21":
            return "18"

    # ---------------------------------------------------
    # SMS ECUR rules
    # ---------------------------------------------------
    if (
        rdr_record_event_type == "SMS"
        and rdr_sub_record_event_type == "ECUR"
    ):
        if rdr_record_event_result_num is not None and rdr_record_event_result_num > 21:
            return "19"

        if (
            rdr_request_type == "TERMINATION_REQUEST"
            and rdr_record_event_result_num is not None
            and rdr_record_event_result_num < 21
            and rdr_result_code == "2001"
        ):
            return "1"

        if rdr_record_event_result == "21":
            return "18"

        if (
            rdr_request_type == "TERMINATION_REQUEST"
            and rdr_result_code == "2001"
            and rdr_uncorrelated_session_handling != ""
        ):
            return "181"

    # ---------------------------------------------------
    # IMS rules
    # ---------------------------------------------------
    if rdr_record_event_type == "IMS":

        if (
            rdr_request_type == "TERMINATION_REQUEST"
            and rdr_record_event_result_num is not None
            and rdr_record_event_result_num > 21
            and rdr_record_event_result != "114"
        ):
            return "19"

        if rdr_record_event_result == "114" and rdr_result_code == "4012":
            return "253"

        if rdr_result_code == "5003":
            return "10"

        if rdr_record_event_result == "21" and rdr_result_code == "4012":
            return "18"

        if (
            rdr_request_type == "TERMINATION_REQUEST"
            and rdr_record_event_result_num is not None
            and rdr_record_event_result_num < 21
            and rdr_result_code == "2001"
        ):
            return "1"

        if (
            rdr_sub_record_event_type == "IMS_MOC"
            and rdr_request_type == "EVENT_REQUEST"
            and rdr_record_event_result == "114"
            and rdr_result_code == "2001"
            and rdr_charging_type == "OFFLINE_CHARGING"
        ):
            return "253"

    # ---------------------------------------------------
    # Generic result code rule
    # ---------------------------------------------------
    if rdr_result_code == "5003":
        return "10"

    # ---------------------------------------------------
    # Generic success/fail fallback
    # ---------------------------------------------------
    rdr_result = get_first_value(
        parsed,
        "RDR_RESULT",
        "resultText",
        "resultDescription"
    )

    if rdr_result.upper() == "SUCCESS":
        return "1"

    if rdr_result.upper() == "FAIL":
        return "19"

    return rdr_record_event_result

def normalize_amount(value):
    from decimal import Decimal, InvalidOperation

    value = "" if value is None else str(value).strip()

    if value == "":
        return "0"

    try:
        amount = Decimal(value)

        if amount == amount.to_integral():
            return str(amount.to_integral())

        return format(amount.normalize(), "f")

    except InvalidOperation:
        return value


def derive_mes_charged_amount(out_row, parsed):

    mes_charged_amount = get_first_value(
        parsed,
        "primaryCostCommitted",
        "MES_CHARGED_AMOUNT"
    )

    if mes_charged_amount == "":
        mes_charged_amount = "0"

    rdr_event_label = str(out_row.get("RDR_EVENT_LABEL", "")).strip()
    rdr_event_result = str(out_row.get("RDR_EVENT_RESULT", "")).strip()
    rdr_gross_call_cost = str(out_row.get("RDR_GROSS_CALL_COST", "0")).strip()
    rdr_subscription_charge = str(out_row.get("RDR_SUBSCRIPTION_CHARGE", "0")).strip()
    rdr_call_cost = str(out_row.get("RDR_CALL_COST", "0")).strip()
    event_type = str(out_row.get("EVENT_TYPE", "")).strip()

    rdr_pre_post_paid_call = str(out_row.get("RDR_PRE_POST_PAID_CALL", "")).strip()

    if rdr_pre_post_paid_call == "":
        account_type = parsed.get("accountType", "")

        if account_type == "POST_PAID":
            rdr_pre_post_paid_call = "2"
        elif account_type == "PRE_PAID":
            rdr_pre_post_paid_call = "1"

    # Rule 2
    if rdr_event_label == "164" and rdr_event_result == "156":
        mes_charged_amount = rdr_gross_call_cost

    # Rule 3
    if rdr_event_label == "268" and rdr_event_result == "19":
        mes_charged_amount = "0"

    # Rule 4
    if (
        rdr_event_label == "133"
        and rdr_event_result == "1"
        and rdr_pre_post_paid_call == "3"
    ):
        mes_charged_amount = rdr_subscription_charge

    # Rules 5 and 6
    # Mapping has two rules for label 182/result 1.
    # Later rule sets it to RDR_CALL_COST, so we use RDR_CALL_COST.
    if rdr_event_label == "182" and rdr_event_result == "1":
        mes_charged_amount = rdr_call_cost

    # Rule 7
    if rdr_event_label == "179" and rdr_event_result == "1":
        mes_charged_amount = "0.45"

    # Rule 11
    if event_type in ["INTERNAL_CREDIT", "GOODWILL"]:
        mes_charged_amount = "0"

    # Rules 12 and 13
    # Mapping first sets 0.0, then sets recharge amount.
    # So final value should be recharge amount if available, otherwise 0.
    if rdr_event_label == "4" and rdr_event_result == "19":
        recharge_amount = get_first_value(
            parsed,
            "rechargeAmount",
            "RDR_RECHARGE_AMOUNT"
        )

        if recharge_amount != "":
            mes_charged_amount = recharge_amount
        else:
            mes_charged_amount = "0"

    # Rule 14
    if mes_charged_amount == "":
        mes_charged_amount = "0"

    return normalize_amount(mes_charged_amount)

def derive_product(out_row, parsed):

    traff_cat_900 = get_first_value(
        parsed,
        "Traff_Cat_900",
        "traffCat900",
        "trafficCategory900",
        "ratingGroup",
        "RDR_PS_TRAFFIC_CATEGORY_ID"
    )

    if traff_cat_900 == "":
        traff_cat_900 = str(out_row.get("RDR_PS_TRAFFIC_CATEGORY_ID", "")).strip()

    traff_cat_900 = str(traff_cat_900).strip()

    product_map = {
        "9004": "EM_VOXI_SOC_H",
        "9005": "EM_VOXI_SOC_D",
        "9006": "EM_VOXI_COM_H",
        "9007": "EM_VOXI_COM_D",
        "9008": "EM_VOXI_VID_H",
        "9009": "EM_VOXI_VID_D",
        "90010": "EM_VOXI_MUS_H",
        "90011": "EM_VOXI_MUS_D",
        "90012": "EM_VOXI_EMER_FREE",
        "9000": "FREE",
        "9001": "CHG_WHEN_ROAM",
        "9002": "CHARGE"
    }

    if traff_cat_900 in product_map:
        return product_map[traff_cat_900]

    # Temporary compatibility for current NCC output if traffic category is coming as 0/1/2
    if traff_cat_900 == "0":
        return "FREE"

    if traff_cat_900 == "1":
        return "CHG_WHEN_ROAM"

    if traff_cat_900 == "2":
        return "CHARGE"

    return ""

def derive_rdr_band_label(parsed):

    band_label = get_first_value(
        parsed,
        "bandLabel",
        "RDR_BAND_LABEL"
    )

    band_label = str(band_label).strip()

    if band_label == "":
        return ""

    # Mapping says Mid(RDR_BAND_LABEL, 3, aux_length)
    # This means start from 3rd character in 1-based indexing,
    # so in Python remove first 2 characters.
    if len(band_label) >= 3:
        band_label = band_label[2:]

    return band_label.strip()

def derive_rdr_call_volume(parsed):
    from decimal import Decimal, InvalidOperation

    total = Decimal("0")

    volume_fields = [
        "noChargeCommittedUnits",
        "totalVolumeConsumed"
    ]

    for field in volume_fields:
        value = parsed.get(field, "")

        if value is None:
            continue

        value = str(value).strip()

        if value == "":
            continue

        try:
            total += Decimal(value)
        except InvalidOperation:
            pass

    if total == total.to_integral():
        return str(total.to_integral())

    return format(total.normalize(), "f")

class transform_record(beam.DoFn):

    def setup(self):
        LookupManager.load_selected([
            "lk_VFUK_R_UC_APN_LIST",
            "lk_VFUK_R_UC_XGSN_IP_ADDRESS",
            "lk_VFUK_R_UC_MVNO_IMSI"
        ])

    def process(self, row):

        filename = row.get("filename", "")
        varname = row.get("varName", "")
        varvalue = row.get("varValue", "")

        parsed = split_ncc_record(varname, varvalue)

        out_row = {}

        # ---------------------------------------------------
        # CORE 15 FIELDS
        # ---------------------------------------------------

        out_row["STARTTIME"] = format_client_datetime(
            parsed.get(
                "sessionStartTime",
                parsed.get("generationTimestamp", "")
            )
        )

        out_row["ENDTIME"] = format_client_datetime(
            parsed.get(
                "RecordTimestamp",
                parsed.get("generationTimestamp", "")
            )
        )

        out_row["RDR_DURATION"] = parsed.get(
            "duration",
            ""
        )

        out_row["A_NUMBER"] = parsed.get(
            "accountID",
            ""
        )

        out_row["B_NUMBER"] = ""

        if parsed.get("recordEventType", "") == "PS":
            out_row["CALL_TYPE"] = "GPRS"
        else:
            out_row["CALL_TYPE"] = ""

        if parsed.get("recordEventType", "") == "PS":
            out_row["EVENT_TYPE"] = "DATARECORDS"
        else:
            out_row["EVENT_TYPE"] = parsed.get("recordEventType", "")

        account_type = parsed.get("accountType", "")

        if account_type == "POST_PAID":
            out_row["SUBS_TYPE"] = "VFUK-POS"
        elif account_type == "PRE_PAID":
            out_row["SUBS_TYPE"] = "VFUK-PRE"
        else:
            out_row["SUBS_TYPE"] = account_type

        out_row["MES_CHARGED_AMOUNT"] = parsed.get(
            "primaryCostCommitted",
            ""
        )

        out_row["PRODUCT"] = parsed.get(
            "chargingServiceName",
            ""
        )

        out_row["DIM_FILENAME"] = filename

        out_row["DIM_DATASOURCE"] = "M33.NCC"

        out_row["SUBS_LOC"] = "VFUK"

        out_row["RDR_ACCOUNT_ID"] = parsed.get(
            "accountID",
            ""
        )

        out_row["RDR_ACCESS_POINT"] = parsed.get(
            "accessPointName",
            ""
        )
                # ---------------------------------------------------
        # PHASE 2 FIELDS - DIRECT / SAFE MAPPINGS
        # ---------------------------------------------------

        # 16. RDR_CALL_COST
        # Mapping source: accountBalanceCommitted / fee / bundleFee
        out_row["RDR_CALL_COST"] = get_first_value(
           parsed,
           "bundleFee",
           "fee",
           "accountBalanceCommitted"
        )

        if out_row["RDR_CALL_COST"] == "":
           out_row["RDR_CALL_COST"] = "0"

        out_row["RDR_CALL_COST"] = normalize_amount(out_row["RDR_CALL_COST"])
        

        # 17. RDR_GROSS_CALL_COST
        # Mapping sheet shows default block, keeping 0 for now
        out_row["RDR_GROSS_CALL_COST"] = "0"

        # 18. RDR_SUBSCRIPTION_CHARGE
        # Mapping source: fee / bundleFee
        out_row["RDR_SUBSCRIPTION_CHARGE"] = get_first_value(
            parsed,
            "bundleFee",
            "fee"
        )

        if out_row["RDR_SUBSCRIPTION_CHARGE"] == "":
            out_row["RDR_SUBSCRIPTION_CHARGE"] = "0"

        out_row["RDR_SUBSCRIPTION_CHARGE"] = normalize_amount(
            out_row["RDR_SUBSCRIPTION_CHARGE"]
        )

        # 19. RDR_EVENT_LABEL
        # First rule for PS/GPRS records.
        if parsed.get("recordEventType", "") == "PS":
            out_row["RDR_EVENT_LABEL"] = "46"
        else:
            out_row["RDR_EVENT_LABEL"] = ""

        # 20. RDR_EVENT_RESULT
        # Derived as per mapping sheet rules
        out_row["RDR_EVENT_RESULT"] = derive_rdr_event_result(parsed)

        out_row["MES_CHARGED_AMOUNT"] = derive_mes_charged_amount(out_row, parsed)

        # 21. RDR_CALL_VOLUME
        # Mapping source: noChargeCommittedUnits / totalVolumeConsumed
        out_row["RDR_CALL_VOLUME"] = derive_rdr_call_volume(parsed)

        # 22. RDR_ROUNDED_CALL_VOLUME
        # Mapping source: roundedVolumeCharged
        out_row["RDR_ROUNDED_CALL_VOLUME"] = parsed.get(
            "roundedVolumeCharged",
            "0"
        )
        
        # 23. RDR_BAND_LABEL
        # Mapping source: bandLabel
        out_row["RDR_BAND_LABEL"] = derive_rdr_band_label(parsed)

        # 24. RDR_PS_TRAFFIC_CATEGORY_ID
        # Mapping source: ratingGroup
        out_row["RDR_PS_TRAFFIC_CATEGORY_ID"] = get_first_value(
        parsed,
            "ratingGroup",
            "RDR_PS_TRAFFIC_CATEGORY_ID"
        )  

        if out_row["RDR_PS_TRAFFIC_CATEGORY_ID"] == "":
           out_row["RDR_PS_TRAFFIC_CATEGORY_ID"] = "0"

        out_row["PRODUCT"] = derive_product(out_row, parsed)

        # 25. RDR_PRE_POST_PAID_CALL
        # Mapping source: accountType / RDR_ACCOUNT_TYPE
        account_type = get_first_value(
            parsed,
            "accountType",
            "RDR_ACCOUNT_TYPE"
        ).upper()

        if account_type == "POST_PAID":
            out_row["RDR_PRE_POST_PAID_CALL"] = "2"
        elif account_type == "PRE_PAID":
            out_row["RDR_PRE_POST_PAID_CALL"] = "3"
        else:
            out_row["RDR_PRE_POST_PAID_CALL"] = "3"

        # 26. RDR_CHARGING_ID
        # Mapping source: chargingID / psChargingID
        out_row["RDR_CHARGING_ID"] = get_first_value(
            parsed,
                "psChargingID",
                "chargingID"
        ) 

        # 27. RDR_GENERATION_TIMESTAMP
        # Mapping source: generationTimestamp / RecordTimestamp
        out_row["RDR_GENERATION_TIMESTAMP"] = format_client_datetime(
            parsed.get(
                "RecordTimestamp",
                parsed.get("generationTimestamp", "")
            )
        )

        # 28. RDR_CALL_DIRECTION
        # Mapping source: subRecordEventType / call-Direction
        out_row["RDR_CALL_DIRECTION"] = get_first_value(
            parsed,
            "subRecordEventType",
            "call-Direction",
            "callDirection",
            "RDR_CALL_DIRECTION",
            "recordEventType"
        )

        # 29. CHG_ID
        # Client reference expects literal \N for this field.
        out_row["CHG_ID"] = "\\N"

        # 30. RDR_CALLED_PARTY_ADDRESS
        # Mapping source: enhancedCalledParty / recipientAddress / multipleRecipientAddress
        out_row["RDR_CALLED_PARTY_ADDRESS"] = get_first_value(
            parsed,
            "multipleRecipientAddress",
            "recipientAddress",
            "enhancedCalledParty",
            "RDR_CALLED_PARTY_ADDRESS"
        ).strip()

        # 31. RDR_CALLING_PARTY_ADDRESS
        # Mapping source: enhancedCallingParty / originatorAddress
        out_row["RDR_CALLING_PARTY_ADDRESS"] = get_first_value(
            parsed,
            "originatorAddress",
            "enhancedCallingParty",
            "RDR_CALLING_PARTY_ADDRESS"
        ).strip()


        # 32. MES_DATA_VOLUME
        # Mapping logic says if duration unavailable then use call volume.
        # First version: use RDR_CALL_VOLUME.
        out_row["MES_DATA_VOLUME"] = out_row.get(
            "RDR_CALL_VOLUME",
            "0"
        )

        # 33. RDR_SERVING_SGSN_IP_ADDRESS
        # Mapping source: sGSNAddress
        out_row["RDR_SERVING_SGSN_IP_ADDRESS"] = clean_sgsn_address(
            parsed.get("sGSNAddress", "")
        )



        yield out_row
