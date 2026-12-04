import re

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
        "recordEventResult"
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
            rdr_record_event_result = "18"
            return rdr_record_event_result

        if rdr_record_event_result == "114" and rdr_result_code == "4012":
            rdr_record_event_result = "253"
            return rdr_record_event_result

        if rdr_record_event_result_num is not None and rdr_record_event_result_num < 21:
            rdr_record_event_result = "1"
            return rdr_record_event_result

        if (
            rdr_record_event_result_num is not None
            and rdr_record_event_result_num > 21
            and rdr_record_event_result != "114"
        ):
            rdr_record_event_result = "19"
            return rdr_record_event_result

    # ---------------------------------------------------
    # SMS MT rules
    # ---------------------------------------------------
    if (
        rdr_record_event_type == "SMS"
        and rdr_sub_record_event_type == "SMS_MT"
        and rdr_request_type == "EVENT_REQUEST"
    ):
        if rdr_record_event_result == "114" and rdr_result_code == "4012":
            rdr_record_event_result = "253"
            return rdr_record_event_result

        if rdr_record_event_result_num is not None and rdr_record_event_result_num < 21:
            rdr_record_event_result = "1"
            return rdr_record_event_result

        if (
            rdr_record_event_result_num is not None
            and rdr_record_event_result_num > 21
            and rdr_record_event_result != "114"
        ):
            rdr_record_event_result = "19"
            return rdr_record_event_result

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
            rdr_record_event_result = "19"
            return 

        if (
            rdr_request_type in ["UPDATE_REQUEST", "TERMINATION_REQUEST"]
            and rdr_record_event_result != ""
            and rdr_change_cdr_reason != ""
        ):
            rdr_record_event_result = "229"
            return rdr_record_event_result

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
            rdr_record_event_result = "59"
            return rdr_record_event_result

        if (
            rdr_request_type == "UPDATE_REQUEST"
            and rdr_record_event_result == "235"
            and rdr_report_reason == "FINAL"
        ):
            rdr_record_event_result = "253"
            return rdr_record_event_result

        if rdr_record_event_result != "":
            rdr_record_event_result = "1"
            return rdr_record_event_result

    # ---------------------------------------------------
    # GySessionAudit rule
    # ---------------------------------------------------
    if (
        rdr_record_event_type == "GySessionAudit"
        and rdr_request_type != ""
        and rdr_record_event_result != ""
    ):
        rdr_record_event_result = "139"
        return rdr_record_event_result

    # ---------------------------------------------------
    # MMS MO rules
    # ---------------------------------------------------
    if (
        rdr_record_event_type == "MMS"
        and rdr_sub_record_event_type == "MMS_MO"
        and rdr_request_type == "EVENT_REQUEST"
    ):
        if rdr_record_event_result_num is not None and rdr_record_event_result_num < 21:
            rdr_record_event_result = "1"
            return rdr_record_event_result

        if rdr_record_event_result == "114" and rdr_result_code == "4012":
            rdr_record_event_result = "253"
            return rdr_record_event_result

        if rdr_record_event_result_num is not None and rdr_record_event_result_num > 21:
            rdr_record_event_result = "19"
            return rdr_record_event_result

        if rdr_record_event_result == "21":
            rdr_record_event_result = "18"
            return rdr_record_event_result

    # ---------------------------------------------------
    # MMS_MR rules
    # ---------------------------------------------------
    if (
        rdr_record_event_type == "MMS_MR"
        and rdr_request_type == "EVENT_REQUEST"
    ):
        if rdr_record_event_result_num is not None and rdr_record_event_result_num < 21:
            rdr_record_event_result = "1"
            return rdr_record_event_result

        if rdr_record_event_result == "114" and rdr_result_code == "4012":
            rdr_record_event_result = "253"
            return rdr_record_event_result

        if (
            rdr_record_event_result_num is not None
            and rdr_record_event_result_num > 21
            and rdr_record_event_result != "114"
        ):
            rdr_record_event_result = "19"
            return rdr_record_event_result

        if rdr_record_event_result == "21":
            rdr_record_event_result = "18"
            return rdr_record_event_result

    # ---------------------------------------------------
    # SMS ECUR rules
    # ---------------------------------------------------
    if (
        rdr_record_event_type == "SMS"
        and rdr_sub_record_event_type == "ECUR"
    ):
        if rdr_record_event_result_num is not None and rdr_record_event_result_num > 21:
            rdr_record_event_result = "19"
            return rdr_record_event_result

        if (
            rdr_request_type == "TERMINATION_REQUEST"
            and rdr_record_event_result_num is not None
            and rdr_record_event_result_num < 21
            and rdr_result_code == "2001"
        ):
            rdr_record_event_result = "1"
            return rdr_record_event_result

        if rdr_record_event_result == "21":
            rdr_record_event_result = "18"
            return rdr_record_event_result

        if (
            rdr_request_type == "TERMINATION_REQUEST"
            and rdr_result_code == "2001"
            and rdr_uncorrelated_session_handling != ""
        ):
            rdr_record_event_result =  "181"
            return rdr_record_event_result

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
            rdr_record_event_result = "19"
            return rdr_record_event_result

        if rdr_record_event_result == "114" and rdr_result_code == "4012":
            rdr_record_event_result = "253"
            return rdr_record_event_result

        if rdr_result_code == "5003":
            rdr_record_event_result = "10"
            return rdr_record_event_result

        if rdr_record_event_result == "21" and rdr_result_code == "4012":
            rdr_record_event_result = "18"
            return rdr_record_event_result

        if (
            rdr_request_type == "TERMINATION_REQUEST"
            and rdr_record_event_result_num is not None
            and rdr_record_event_result_num < 21
            and rdr_result_code == "2001"
        ):
            rdr_record_event_result = "1"
            return rdr_record_event_result

        if (
            rdr_sub_record_event_type == "IMS_MOC"
            and rdr_request_type == "EVENT_REQUEST"
            and rdr_record_event_result == "114"
            and rdr_result_code == "2001"
            and rdr_charging_type == "OFFLINE_CHARGING"
        ):
            rdr_record_event_result = "253"
            return rdr_record_event_result

    # ---------------------------------------------------
    # Generic result code rule
    # ---------------------------------------------------
    if rdr_result_code == "5003":
        rdr_record_event_result = "10"
        return rdr_record_event_result

    # ---------------------------------------------------
    # Generic success/fail fallback
    # ---------------------------------------------------
    rdr_result = get_first_value(
        parsed,
        "result",
        "resultText",
        "resultDescription"
    )

    if rdr_result.upper() == "SUCCESS":
        rdr_record_event_result = "1"
        return rdr_record_event_result

    if rdr_result.upper() == "FAIL":
        rdr_record_event_result = "19"
        return rdr_record_event_result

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

def derive_rdr_pre_event_primary_balance(parsed):
    """
    Derives RDR_PRE_EVENT_PRIMARY_BALANCE based on OCS, LIFE and PROV mapping rules.

    Mapping summary:
    - Default value is 0
    - accountBalanceBefore takes value from parsed accountBalanceBefore
    - accountBalanceBeforeRenew can override accountBalanceBefore
    - prevBalance / availableBalance can also populate the field
    - If value is blank or null, return 0
    """

    rdr_pre_event_primary_balance = "0"

    def clean_balance_value(value):
        value = "" if value is None else str(value).strip()

        if value == "" or value.lower() == "null":
            return "0"

        return normalize_amount(value)

    # ---------------------------------------------------
    # OCS / mapping rules / PROV rules
    # CASE WHEN arr_varname[idx] = 'accountBalanceBefore'
    # THEN RDR_PRE_EVENT_PRIMARY_BALANCE = arr_varvalue[idx]
    # Also covers:
    # arr_VarNameDevSubs
    # arr_VarNameStepInfo
    # arr_VarNameDevAccountInfo
    # ---------------------------------------------------
    account_balance_before = get_first_value(
        parsed,
        "accountBalanceBefore",
        "RDR_PRE_EVENT_PRIMARY_BALANCE"
    )

    if account_balance_before != "":
        rdr_pre_event_primary_balance = clean_balance_value(account_balance_before)

    # ---------------------------------------------------
    # LIFE rule
    # CASE WHEN arr_varname[idx] = 'accountBalanceBeforeRenew'
    # THEN RDR_PRE_EVENT_PRIMARY_BALANCE = arr_varvalue[idx]
    # ---------------------------------------------------
    account_balance_before_renew = get_first_value(
        parsed,
        "accountBalanceBeforeRenew"
    )

    if account_balance_before_renew != "":
        rdr_pre_event_primary_balance = clean_balance_value(account_balance_before_renew)

    # ---------------------------------------------------
    # LIFE / PROV rule
    # CASE WHEN arr_VarNameDevAccountInfo[idx] = 'prevBalance'
    # OR arr_VarNameDevAccountInfo[idx] = 'availableBalance'
    # THEN RDR_PRE_EVENT_PRIMARY_BALANCE = arr_VarValueDevAccountInfo[idx]
    # ---------------------------------------------------
    prev_or_available_balance = get_first_value(
        parsed,
        "prevBalance",
        "availableBalance"
    )

    if prev_or_available_balance != "":
        rdr_pre_event_primary_balance = clean_balance_value(prev_or_available_balance)

    return rdr_pre_event_primary_balance

def derive_rdr_pre_event_emergency_topup_state(parsed):
    """
    Derives RDR_PRE_EVENT_EMERGENCY_TOPUP_STATE

    Mapping:
    - Default = blank
    - loanStateBefore populates the field
    - loanStateAfter can populate/override the field
    """

    rdr_pre_event_emergency_topup_state = ""

    # ---------------------------------------------------
    # mapping rules (1) / LIFE rules
    # CASE WHEN loanStateBefore
    # ---------------------------------------------------
    loan_state_before = get_first_value(
        parsed,
        "loanStateBefore"
    )

    if loan_state_before != "":
        rdr_pre_event_emergency_topup_state = str(loan_state_before).strip()

    # ---------------------------------------------------
    # OCS rules
    # CASE WHEN loanStateAfter
    # ---------------------------------------------------
    loan_state_after = get_first_value(
        parsed,
        "loanStateAfter"
    )

    if loan_state_after != "":
        rdr_pre_event_emergency_topup_state = str(loan_state_after).strip()

    return rdr_pre_event_emergency_topup_state

def derive_rdr_post_event_primary_balance(parsed):
    """
    Derives RDR_POST_EVENT_PRIMARY_BALANCE based on OCS, LIFE and PROV rules.

    XML Flow:

    SET RDR_POST_EVENT_PRIMARY_BALANCE = 0

    accountBalanceAfter
        ↓
    accountBalanceAfterRenew
        ↓
    balance
        ↓
    CSV.Post_Event_Primary_Balance
    """

    rdr_post_event_primary_balance = "0"

    def clean_balance_value(value):
        value = "" if value is None else str(value).strip()

        if value == "" or value.lower() == "null":
            return "0"

        return normalize_amount(value)

    # ---------------------------------------------------
    # accountBalanceAfter
    #
    # OCS:
    #   arr_VarNameDevSubs
    #   arr_VarNameStepInfo
    #   arr_VarNameDevAccountInfo
    #
    # Mapping Rules:
    #   arr_varname
    #
    # LIFE:
    #   accountBalanceAfter
    #
    # PROV:
    #   accountBalanceAfter
    # ---------------------------------------------------

    account_balance_after = get_first_value(
        parsed,
        "accountBalanceAfter"
    )

    if account_balance_after != "":
        rdr_post_event_primary_balance = (
            clean_balance_value(account_balance_after)
        )

    # ---------------------------------------------------
    # LIFE
    #
    # accountBalanceAfterRenew
    # ---------------------------------------------------

    account_balance_after_renew = get_first_value(
        parsed,
        "accountBalanceAfterRenew"
    )

    if account_balance_after_renew != "":
        rdr_post_event_primary_balance = (
            clean_balance_value(account_balance_after_renew)
        )

    # ---------------------------------------------------
    # LIFE / PROV
    #
    # balance
    # Highest precedence because it appears later
    # in XML flow
    # ---------------------------------------------------

    balance = get_first_value(
        parsed,
        "balance"
    )

    if balance != "":
        rdr_post_event_primary_balance = (
            clean_balance_value(balance)
        )

    return rdr_post_event_primary_balance

def derive_rdr_post_event_emergency_topup_state(parsed):
    """
    Derives RDR_POST_EVENT_EMERGENCY_TOPUP_STATE

    XML Flow:
        INIT -> ''
        loanStateAfter
        loanStateBefore
        loanStateAfter
    """

    rdr_post_event_emergency_topup_state = ""

    #
    # OCS / Mapping / LIFE
    # loanStateAfter
    #
    loan_state_after = get_first_value(
        parsed,
        "loanStateAfter"
    )

    if loan_state_after not in ("", None):
        rdr_post_event_emergency_topup_state = (
            str(loan_state_after).strip()
        )

    #
    # PROV
    # loanStateBefore
    #
    loan_state_before = get_first_value(
        parsed,
        "loanStateBefore"
    )

    if loan_state_before not in ("", None):
        rdr_post_event_emergency_topup_state = (
            str(loan_state_before).strip()
        )

    #
    # Final PROV rule
    # loanStateAfter appears after loanStateBefore
    # in XML sequence and therefore overrides it.
    #
    if loan_state_after not in ("", None):
        rdr_post_event_emergency_topup_state = (
            str(loan_state_after).strip()
        )

    return rdr_post_event_emergency_topup_state


def derive_rdr_pre_event_emergency_topup_loan_amount(parsed):
    """
    Derives RDR_PRE_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT

    XML Flow:

    INIT -> 0

    loanAmount
        ↓
    loanAmount (DevAccountInfo)
        ↓
    totalLoanRemainingDebtBefore
        ↓
    loanAmountBefore
        ↓
    loanAmountBefore (DevLoanInfo)
        ↓
    loanAmount
        ↓
    loanAmount

    Final Output:
    CSV.Pre_Event_Emergency_Topup_Loan =
        IfError(RDR_PRE_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT, blank)
    """

    # ---------------------------------------------------
    # INIT
    # ---------------------------------------------------
    rdr_pre_event_emergency_topup_loan_amount = "0"

    def clean_amount(value):
        value = "" if value is None else str(value).strip()

        if value == "":
            return "0"

        return normalize_amount(value)

    # ---------------------------------------------------
    # OCS mapping
    # loanAmount
    # ---------------------------------------------------
    loan_amount = get_first_value(
        parsed,
        "loanAmount"
    )

    if loan_amount != "":
        rdr_pre_event_emergency_topup_loan_amount = clean_amount(
            loan_amount
        )

    # ---------------------------------------------------
    # Mapping Rule
    # totalLoanRemainingDebtBefore
    # Appears later in XML flow and overrides loanAmount
    # ---------------------------------------------------
    total_loan_remaining_debt_before = get_first_value(
        parsed,
        "totalLoanRemainingDebtBefore"
    )

    if total_loan_remaining_debt_before != "":
        rdr_pre_event_emergency_topup_loan_amount = clean_amount(
            total_loan_remaining_debt_before
        )

    # ---------------------------------------------------
    # Mapping Rule / LIFE Rule
    # loanAmountBefore
    # Appears later and overrides previous values
    # ---------------------------------------------------
    loan_amount_before = get_first_value(
        parsed,
        "loanAmountBefore"
    )

    if loan_amount_before != "":
        rdr_pre_event_emergency_topup_loan_amount = clean_amount(
            loan_amount_before
        )

    # ---------------------------------------------------
    # Final blank handling
    # ---------------------------------------------------
    if (
        rdr_pre_event_emergency_topup_loan_amount is None
        or str(
            rdr_pre_event_emergency_topup_loan_amount
        ).strip() == ""
    ):
        rdr_pre_event_emergency_topup_loan_amount = "0"

    return rdr_pre_event_emergency_topup_loan_amount



def derive_rdr_post_event_emergency_topup_loan_amount(parsed):
    """
    Derives RDR_POST_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT

    XML Flow:

    loanAmount
        ↓
    loanAmount (DevAccountInfo)
        ↓
    INIT = 0
        ↓
    totalLoanRemainingDebtAfter
        ↓
    loanAmountAfter
        ↓
    loanAmountAfter (DevLoanInfo)
        ↓
    loanAmount
        ↓
    loanAmount

    Final Output:
    CSV.Post_Event_Emergency_Topup_Loan =
        IfError(RDR_POST_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT, blank)
    """

    # ---------------------------------------------------
    # INIT
    # ---------------------------------------------------
    rdr_post_event_emergency_topup_loan_amount = "0"

    def clean_amount(value):
        value = "" if value is None else str(value).strip()

        if value == "":
            return "0"

        return normalize_amount(value)

    # ---------------------------------------------------
    # OCS Mapping
    # loanAmount
    # ---------------------------------------------------
    loan_amount = get_first_value(
        parsed,
        "loanAmount"
    )

    if loan_amount != "":
        rdr_post_event_emergency_topup_loan_amount = (
            clean_amount(loan_amount)
        )

    # ---------------------------------------------------
    # Mapping Rule
    # totalLoanRemainingDebtAfter
    # Overrides previous value because it appears later
    # ---------------------------------------------------
    total_loan_remaining_debt_after = get_first_value(
        parsed,
        "totalLoanRemainingDebtAfter"
    )

    if total_loan_remaining_debt_after != "":
        rdr_post_event_emergency_topup_loan_amount = (
            clean_amount(total_loan_remaining_debt_after)
        )

    # ---------------------------------------------------
    # Mapping Rule / LIFE Rule
    # loanAmountAfter
    # Overrides previous value
    # ---------------------------------------------------
    loan_amount_after = get_first_value(
        parsed,
        "loanAmountAfter"
    )

    if loan_amount_after != "":
        rdr_post_event_emergency_topup_loan_amount = (
            clean_amount(loan_amount_after)
        )

    # ---------------------------------------------------
    # Blank handling
    # ---------------------------------------------------
    if (
        rdr_post_event_emergency_topup_loan_amount is None
        or str(
            rdr_post_event_emergency_topup_loan_amount
        ).strip() == ""
    ):
        rdr_post_event_emergency_topup_loan_amount = "0"

    return rdr_post_event_emergency_topup_loan_amount



def derive_rdr_pre_event_sim_state_code(parsed):
  
    rdr_pre_event_sim_state_code = ""

    def lookup_sim_state(value):
        value = "" if value is None else str(value).strip()

        if value == "":
            return ""

        # Replace with your actual lookup call
        return LookupManager.get_lookup(
            "lk_R_SIM_STATE_CODE",
            value
        )


    # ---------------------------------------------------
    # accountPLCStateBefore
    # ---------------------------------------------------
    account_plc_state_before = get_first_value(
        parsed,
        "accountPLCStateBefore"
    )

    if account_plc_state_before != "":
        rdr_pre_event_sim_state_code = lookup_sim_state(
            account_plc_state_before
        )

    # ---------------------------------------------------
    # transitionStartState
    # Overrides previous value
    # ---------------------------------------------------
    transition_start_state = get_first_value(
        parsed,
        "transitionStartState"
    )

    if transition_start_state != "":
        rdr_pre_event_sim_state_code = lookup_sim_state(
            transition_start_state
        )

    # ---------------------------------------------------
    # accountStateBefore
    # Highest precedence in XML flow
    # ---------------------------------------------------
    account_state_before = get_first_value(
        parsed,
        "accountStateBefore"
    )

    if account_state_before != "":
        rdr_pre_event_sim_state_code = lookup_sim_state(
            account_state_before
        )

    return rdr_pre_event_sim_state_code


def derive_rdr_post_event_sim_state_code(parsed):
    rdr_post_event_sim_state_code = ""

    def lookup_sim_state(value):
        value = "" if value is None else str(value).strip()

        if value == "":
            return ""

        # Replace with actual lookup implementation
        return LookupManager.lookup(
            "lk_SIM_STATE_CODE",
            value
        )

    # ---------------------------------------------------
    # OCS
    # Account_PLC
    # ---------------------------------------------------
    account_plc = get_first_value(
        parsed,
        "Account_PLC"
    )

    if account_plc != "":
        rdr_post_event_sim_state_code = lookup_sim_state(
            account_plc
        )

    # ---------------------------------------------------
    # accountPLCStateAfter
    # ---------------------------------------------------
    account_plc_state_after = get_first_value(
        parsed,
        "accountPLCStateAfter"
    )

    if account_plc_state_after != "":
        rdr_post_event_sim_state_code = lookup_sim_state(
            account_plc_state_after
        )

    # ---------------------------------------------------
    # accountPLCState
    # ---------------------------------------------------
    account_plc_state = get_first_value(
        parsed,
        "accountPLCState"
    )

    if account_plc_state != "":
        rdr_post_event_sim_state_code = lookup_sim_state(
            account_plc_state
        )

    # ---------------------------------------------------
    # LIFE
    # transitionName
    # ---------------------------------------------------
    transition_name = get_first_value(
        parsed,
        "transitionName"
    )

    if transition_name != "":
        rdr_post_event_sim_state_code = lookup_sim_state(
            transition_name
        )

    # ---------------------------------------------------
    # LIFE
    # transitionEndState
    # ---------------------------------------------------
    transition_end_state = get_first_value(
        parsed,
        "transitionEndState"
    )

    if transition_end_state != "":
        rdr_post_event_sim_state_code = lookup_sim_state(
            transition_end_state
        )

    # ---------------------------------------------------
    # LIFE / PROV
    # accountState
    # Highest precedence in XML flow
    # ---------------------------------------------------
    account_state = get_first_value(
        parsed,
        "accountState"
    )

    if account_state != "":
        rdr_post_event_sim_state_code = lookup_sim_state(
            account_state
        )

    return rdr_post_event_sim_state_code




def derive_rdr_discount_ids(out_row, parsed):
    """
    Derives RDR_DISCOUNT_IDS

    Final Output:
    CSV.Discount_ID =
        IfError(RDR_DISCOUNT_IDS, blank)
    """

    rdr_discount_ids = ""

    bucket_name_concat = str(
        parsed.get("bucket_name_concat", "")
    )

    counter_name_concat = str(
        parsed.get("counter_name_concat", "")
    )

    counter_id_concat = str(
        parsed.get("counter_id_concat", "")
    )

    rdr_event_label = str(
        parsed.get("RDR_EVENT_LABEL", "")
    ).strip()

    rdr_result = str(
        parsed.get("RDR_RESULT", "")
    ).strip().upper()

    rdr_invoked_method = str(
        parsed.get("RDR_INVOKED_METHOD", "")
    ).strip()

    rdr_invoked_by = str(
        parsed.get("RDR_INVOKED_BY", "")
    ).strip()

    rdr_period_life_cycle_state = str(
        parsed.get("RDR_PERIOD_LIFE_CYCLE_STATE", "")
    ).strip()

    # ---------------------------------------------------
    # Rule 1
    # EVENT_LABEL = 130
    # ---------------------------------------------------
    if rdr_event_label == "130":
        rdr_discount_ids = bucket_name_concat.rstrip("|")

    # ---------------------------------------------------
    # Rule 2
    # EVENT_LABEL = 130
    # Overrides Rule 1
    # ---------------------------------------------------
    if rdr_event_label == "130":
        rdr_discount_ids = (
            f"{counter_name_concat}{bucket_name_concat}"
        ).rstrip("|")

    # ---------------------------------------------------
    # Rule 3
    # EVENT_LABEL = 300
    # ---------------------------------------------------
    sms_p_bar_reset = (
        parsed.get("RDR_OLD_SMS_P_BAR", "") != ""
        and str(parsed.get("RDR_SMS_P_BAR", "")).upper() == "FALSE"
    )

    sms_a_bar_reset = (
        parsed.get("RDR_OLD_SMS_A_BAR", "") != ""
        and str(parsed.get("RDR_SMS_A_BAR", "")).upper() == "FALSE"
    )

    if (
        rdr_event_label == "300"
        and rdr_result == "SUCCESS"
        and (
            rdr_invoked_method == "update_device"
            or rdr_invoked_by == "update_device"
        )
        and (
            sms_p_bar_reset
            or sms_a_bar_reset
        )
    ):
        rdr_discount_ids = (
            f"{counter_id_concat}{bucket_name_concat}"
        ).rstrip("|")

    # ---------------------------------------------------
    # Rule 4 / Rule 5
    # EVENT_LABEL = 139
    # addSubscription
    # ---------------------------------------------------
    if (
        rdr_event_label == "139"
        and rdr_invoked_method == "addSubscription"
        and rdr_result == "SUCCESS"
        and rdr_period_life_cycle_state == "Inactive"
    ):
        rdr_discount_ids = (
            f"{counter_name_concat}{bucket_name_concat}"
        ).rstrip("|")

    return rdr_discount_ids



def derive_rdr_ps_traffic_rulebase_id(out_row, parsed):
   
    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    ps_traffic_rulebase_id = get_value(
        "psTrafficRulebaseId"
    )

    rdr_event_label = get_value(
        "RDR_EVENT_LABEL"
    )

    rdr_roaming_indicator = get_value(
        "RDR_ROAMING_INDICATOR"
    )

    rdr_ps_traffic_rulebase_id = ""

    if ps_traffic_rulebase_id != "":
        rdr_ps_traffic_rulebase_id = ps_traffic_rulebase_id

    if rdr_event_label == "170":
        rdr_ps_traffic_rulebase_id = rdr_roaming_indicator

    rdr_ps_traffic_rulebase_id = ""


    rdr_ps_traffic_rulebase_id = ""


    rdr_ps_traffic_rulebase_id = str(
        rdr_ps_traffic_rulebase_id
    ).strip()

 
    if ps_traffic_rulebase_id != "":
        rdr_ps_traffic_rulebase_id = ps_traffic_rulebase_id


    if rdr_event_label == "170":
        rdr_ps_traffic_rulebase_id = rdr_roaming_indicator

    return rdr_ps_traffic_rulebase_id



def derive_mes_seq_num(out_row, parsed):
    

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    att_filename = get_value("ATT_FILENAME")
    tmp_value = get_value("TMP_VALUE")


    mes_seq_num = ""

    if (
        not is_set(mes_seq_num)
        or mes_seq_num is None
    ):
        mes_seq_num = "0"


    if (
        is_set(tmp_value)
        and tmp_value is not None
        and len(tmp_value) > 0
    ):
        try:
            match = re.search(tmp_value, att_filename)
            if match:
                mes_seq_num = match.group(1) \
                    if match.groups() \
                    else match.group(0)
        except Exception:
            pass

    if (
        not is_set(mes_seq_num)
        or mes_seq_num is None
    ):
        mes_seq_num = "0"


    mes_seq_num = str(mes_seq_num).strip()

    if mes_seq_num == "":
        mes_seq_num = "0"

    return mes_seq_num



def derive_dim_filter_code_id(out_row, parsed):

    def get_value(key):
        value = out_row.get(key)

        if value is None or str(value).strip() == "":
            value = parsed.get(key)

        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required input values
    # ---------------------------------------------------
    dim_call_type_id = get_value("DIM_CALL_TYPE_ID")
    rdr_band_label = get_value("RDR_BAND_LABEL")
    rdr_event_result = get_value("RDR_EVENT_RESULT")
    rdr_destination_zone_code = get_value(
        "RDR_DESTINATION_ZONE_CODE"
    )
    rdr_event_label = get_value("RDR_EVENT_LABEL")
    rdr_duration = get_value("RDR_DURATION")
    rdr_ps_traffic_category_id = get_value(
        "RDR_PS_TRAFFIC_CATEGORY_ID"
    )
    rdr_service_specific_data_2 = get_value(
        "RDR_SERVICE_SPECIFIC_DATA_2"
    )
    rdr_call_cost = get_value("RDR_CALL_COST")

    # Start with existing value, otherwise blank
    dim_filter_code_id = get_value("DIM_FILTER_CODE_ID")

    # ---------------------------------------------------
    # NBS event-result values
    # ---------------------------------------------------
    nbs_event_results = {
        "2", "3", "4", "10", "11", "13", "16",
        "17", "18", "19", "67", "126", "131",
        "138", "139", "156", "181"
    }

    # ---------------------------------------------------
    # Apply transformation rules sequentially.
    # Later matching conditions override earlier values.
    # ---------------------------------------------------

    if dim_call_type_id in {"VOICE", "VIDEO"}:
        dim_filter_code_id = "ALL_VOICE"

    if rdr_band_label in {"3914", "3932"}:
        dim_filter_code_id = "PREMIUM-RATE"

    if (
        rdr_event_result in nbs_event_results
        or rdr_destination_zone_code == "3900"
    ):
        dim_filter_code_id = "NBS"

    if (
        rdr_event_label == "4"
        and rdr_event_result == "1"
    ):
        dim_filter_code_id = "BILLABLE"

    # Original code assigned NBS and then immediately _UN.
    # Since _UN was the final result, retain only _UN.
    if (
        rdr_event_label == "4"
        and rdr_event_result == "19"
    ):
        dim_filter_code_id = "_UN"

    if (
        dim_call_type_id == "VOICE"
        and rdr_duration == 0
    ):
        dim_filter_code_id = "FILTER_Zero_Dur"

    if (
        dim_call_type_id == "GPRS"
        and rdr_ps_traffic_category_id in {"1", "2"}
    ):
        dim_filter_code_id = "BILLABLE"

    if rdr_band_label == "59":
        dim_filter_code_id = "FILTER_08xx"

    if (
        rdr_service_specific_data_2
        == "SFC000000000000000000000000000"
        and rdr_call_cost == 0
    ):
        dim_filter_code_id = "NBS"

    # Default only when no rule produced a usable value
    if dim_filter_code_id in {"", "_UN"}:
        dim_filter_code_id = "0"

    return str(dim_filter_code_id).strip()




def derive_rdr_rounded_call_duration(out_row, parsed):
    """
    Derives RDR_ROUNDED_CALL_DURATION

    XML Flow:

    1. CASE WHEN roundedTimeCharged
       THEN RDR_ROUNDED_CALL_DURATION = roundedTimeCharged

    2. IF IsSet(RDR_PRE_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT)
       AND IsSet(RDR_TOTAL_LOAN_REMAINING_DEBT_AFTER)
       THEN RDR_ROUNDED_CALL_DURATION =
            RightTrim(ROUNDED_TIME_Sum)

    3. SET RDR_ROUNDED_CALL_DURATION = 0

    4. CASE WHEN roundedTimeCharged
       THEN RDR_ROUNDED_CALL_DURATION = roundedTimeCharged

    5. IF IsSet(RDR_PRE_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT)
       AND IsSet(RDR_TOTAL_LOAN_REMAINING_DEBT_AFTER)
       THEN RDR_ROUNDED_CALL_DURATION =
            RightTrim(ROUNDED_TIME_Sum)

    Final Output:
        CSV.Rounded_Duration =
            IfError(RDR_ROUNDED_CALL_DURATION, blank)
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    def right_trim(value):
        value = "" if value is None else str(value)
        return value.rstrip()

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    rounded_time_charged = get_value(
        "roundedTimeCharged"
    )

    rounded_time_sum = get_value(
        "ROUNDED_TIME_Sum"
    )

    rdr_pre_event_emergency_topup_loan_amount = get_value(
        "RDR_PRE_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT"
    )

    rdr_total_loan_remaining_debt_after = get_value(
        "RDR_TOTAL_LOAN_REMAINING_DEBT_AFTER"
    )

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    #
    # CASE WHEN roundedTimeCharged
    # THEN RDR_ROUNDED_CALL_DURATION =
    #      roundedTimeCharged
    # ---------------------------------------------------
    rdr_rounded_call_duration = ""

    if rounded_time_charged != "":
        rdr_rounded_call_duration = rounded_time_charged

    # ---------------------------------------------------
    # 2. OCS-mapping rules
    #
    # IF IsSet(PRE_EVENT_LOAN_AMOUNT)
    # AND IsSet(TOTAL_LOAN_REMAINING_DEBT_AFTER)
    # THEN RDR_ROUNDED_CALL_DURATION =
    #      RightTrim(ROUNDED_TIME_Sum)
    # ---------------------------------------------------
    if (
        is_set(rdr_pre_event_emergency_topup_loan_amount)
        and is_set(rdr_total_loan_remaining_debt_after)
    ):
        rdr_rounded_call_duration = right_trim(
            rounded_time_sum
        )

    # ---------------------------------------------------
    # 3. logs and init
    #
    # SET RDR_ROUNDED_CALL_DURATION = 0
    #
    # Important:
    # Appears after Rules 1 and 2 so it resets
    # the value.
    # ---------------------------------------------------
    rdr_rounded_call_duration = "0"

    # ---------------------------------------------------
    # 4. OCS-mapping rules (1)
    #
    # CASE WHEN roundedTimeCharged
    # THEN RDR_ROUNDED_CALL_DURATION =
    #      roundedTimeCharged
    # ---------------------------------------------------
    if rounded_time_charged != "":
        rdr_rounded_call_duration = rounded_time_charged

    # ---------------------------------------------------
    # 5. OCS-mapping rules (1)
    #
    # IF IsSet(PRE_EVENT_LOAN_AMOUNT)
    # AND IsSet(TOTAL_LOAN_REMAINING_DEBT_AFTER)
    # THEN RDR_ROUNDED_CALL_DURATION =
    #      RightTrim(ROUNDED_TIME_Sum)
    #
    # Highest precedence because it appears last
    # in XML flow.
    # ---------------------------------------------------
    if (
        is_set(rdr_pre_event_emergency_topup_loan_amount)
        and is_set(rdr_total_loan_remaining_debt_after)
    ):
        rdr_rounded_call_duration = right_trim(
            rounded_time_sum
        )

    return rdr_rounded_call_duration


def derive_rdr_reference_data_1(out_row, parsed):
    """
    Derives RDR_REFERENCE_DATA_1

    XML Flow:

    1. mapping rules
       CASE WHEN requestReason
       THEN RDR_REFERENCE_DATA_1 = requestReason

    2. LIFE-mapping rules
       CASE WHEN RDR_EVENT_LABEL = '235'
       AND Upper(RDR_RESULT) = 'SUCCESS'
       THEN RDR_REFERENCE_DATA_1 =
            RightTrim(carry_over_tr_value_concat,'|')

    Final Output:
       CSV.Reference_Data_1 =
       IfError(RDR_REFERENCE_DATA_1, blank)
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    def right_trim_pipe(value):
        return "" if value is None else str(value).rstrip("|")

    # ---------------------------------------------------
    # Initialize
    # ---------------------------------------------------
    rdr_reference_data_1 = ""

    # ---------------------------------------------------
    # Rule 1 - requestReason
    # ---------------------------------------------------
    request_reason = get_value("requestReason")

    if request_reason != "":
        rdr_reference_data_1 = request_reason

    # ---------------------------------------------------
    # Rule 2 - LIFE Mapping
    # Overrides previous value because it appears later
    # ---------------------------------------------------
    rdr_event_label = get_value("RDR_EVENT_LABEL")
    rdr_result = get_value("RDR_RESULT").upper()

    carry_over_tr_value_concat = get_value(
        "carry_over_tr_value_concat"
    )

    if (
        rdr_event_label == "235"
        and rdr_result == "SUCCESS"
    ):
        rdr_reference_data_1 = right_trim_pipe(
            carry_over_tr_value_concat
        )

    return rdr_reference_data_1


def derive_rdr_reference_data_2(out_row, parsed):
    """
    Derives RDR_REFERENCE_DATA_2

    XML Flow:

    1. mapping rules (1)
       CASE WHEN requestReason
       THEN RDR_REFERENCE_DATA_2 = requestReason

    2. LIFE-mapping rules
       CASE WHEN RDR_EVENT_LABEL = '235'
       AND Upper(RDR_RESULT) = 'SUCCESS'
       THEN RDR_REFERENCE_DATA_2 =
            RightTrim(ref_data_2_concat,'|')

    Final Output:
       CSV.Reference_Data_2 =
       IfError(RDR_REFERENCE_DATA_2, blank)
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    def right_trim_pipe(value):
        value = "" if value is None else str(value)
        return value.rstrip("|")

    # ---------------------------------------------------
    # Initialize
    # ---------------------------------------------------
    rdr_reference_data_2 = ""

    # ---------------------------------------------------
    # 1. mapping rules (1)
    #
    # CASE WHEN requestReason
    # THEN RDR_REFERENCE_DATA_2 = requestReason
    # ---------------------------------------------------
    request_reason = get_value("requestReason")

    if request_reason != "":
        rdr_reference_data_2 = request_reason

    # ---------------------------------------------------
    # 2. LIFE-mapping rules
    #
    # CASE WHEN RDR_EVENT_LABEL = '235'
    # and Upper(RDR_RESULT) = Upper('Success')
    # THEN RDR_REFERENCE_DATA_2 =
    #      RightTrim(ref_data_2_concat,'|')
    #
    # Appears later in XML flow, therefore overrides
    # previous value.
    # ---------------------------------------------------
    rdr_event_label = get_value("RDR_EVENT_LABEL")
    rdr_result = get_value("RDR_RESULT").upper()

    ref_data_2_concat = get_value(
        "ref_data_2_concat"
    )

    if (
        rdr_event_label == "235"
        and rdr_result == "SUCCESS"
    ):
        rdr_reference_data_2 = right_trim_pipe(
            ref_data_2_concat
        )

    return rdr_reference_data_2


def derive_rdr_reference_data_3(out_row, parsed):
    """
    Derives RDR_REFERENCE_DATA_3

    XML Flow:

    1. mapping rules (1)
       CASE WHEN requestReason
       THEN RDR_REFERENCE_DATA_3 = requestReason

    2. LIFE-mapping rules
       CASE WHEN RDR_EVENT_LABEL = '235'
       AND Upper(RDR_RESULT) = 'SUCCESS'
       THEN RDR_REFERENCE_DATA_3 =
            RightTrim(REFERENCE_DATA_3_concat,'|')

    Final Output:
       CSV.Reference_Data_3 =
       IfError(RDR_REFERENCE_DATA_3, blank)
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    def right_trim_pipe(value):
        value = "" if value is None else str(value)
        return value.rstrip("|")

    # ---------------------------------------------------
    # Initialize
    # ---------------------------------------------------
    rdr_reference_data_3 = ""

    # ---------------------------------------------------
    # 1. mapping rules (1)
    #
    # CASE WHEN requestReason
    # THEN RDR_REFERENCE_DATA_3 = requestReason
    # ---------------------------------------------------
    request_reason = get_value("requestReason")

    if request_reason != "":
        rdr_reference_data_3 = request_reason

    # ---------------------------------------------------
    # 2. LIFE-mapping rules
    #
    # CASE WHEN RDR_EVENT_LABEL = '235'
    # and Upper(RDR_RESULT) = Upper('Success')
    # THEN RDR_REFERENCE_DATA_3 =
    #      RightTrim(REFERENCE_DATA_3_concat,'|')
    #
    # Appears later in XML flow and overrides
    # previous value.
    # ---------------------------------------------------
    rdr_event_label = get_value("RDR_EVENT_LABEL")
    rdr_result = get_value("RDR_RESULT").upper()

    reference_data_3_concat = get_value(
        "REFERENCE_DATA_3_concat"
    )

    if (
        rdr_event_label == "235"
        and rdr_result == "SUCCESS"
    ):
        rdr_reference_data_3 = right_trim_pipe(
            reference_data_3_concat
        )

    return rdr_reference_data_3



def derive_rdr_volume_bucket_measurement_indicator(out_row, parsed):
    """
    Derives RDR_VOLUME_BUCKET_MEASUREMENT_INDICATOR

    XML Flow:

    1. OCS-mapping rules
       IF IsSet(RDR_PRE_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT) = TRUE
       AND IsSet(RDR_TOTAL_LOAN_REMAINING_DEBT_AFTER) = TRUE
       THEN RDR_VOLUME_BUCKET_MEASUREMENT_INDICATOR =
            RightTrim(Concat(counter_unit_type_concat,bucket_unit_type_concat),'|')

    2. logs and init
       SET RDR_VOLUME_BUCKET_MEASUREMENT_INDICATOR = ''

    3. LIFE-mapping rules
       CASE WHEN bucketUnitType
       THEN RDR_VOLUME_BUCKET_MEASUREMENT_INDICATOR = bucketUnitType

    4. LIFE-mapping rules
       CASE WHEN RDR_EVENT_LABEL = '235'
       AND Upper(RDR_RESULT) = 'SUCCESS'
       THEN RDR_VOLUME_BUCKET_MEASUREMENT_INDICATOR =
            RightTrim(Concat(counter_unit_type_concat,bucket_unit_type_concat),'|')

    5. PROV-mapping rules
       CASE WHEN RDR_EVENT_LABEL = '300'
       AND Upper(RDR_RESULT) = 'SUCCESS'
       AND update_device condition
       AND SMS bar condition
       THEN RDR_VOLUME_BUCKET_MEASUREMENT_INDICATOR =
            RightTrim(Concat(counter_unit_type_concat,bucket_unit_type_concat),'|')

    6. OCS-mapping rules (1)
       Same as Rule 1, appears later and can override previous values.

    7 / 8. PROV-mapping rules
       CASE WHEN RDR_EVENT_LABEL = '139'
       AND RDR_INVOKED_METHOD = 'addSubscription'
       AND Upper(RDR_RESULT) = 'SUCCESS'
       AND RDR_PERIOD_LIFE_CYCLE_STATE = 'Inactive'
       THEN RDR_VOLUME_BUCKET_MEASUREMENT_INDICATOR =
            RightTrim(Concat(counter_unit_type_concat,bucket_unit_type_concat),'|')

    Final Output:
       CSV.Volume_Bucket_Measurement_Ind =
       IfError(RDR_VOLUME_BUCKET_MEASUREMENT_INDICATOR, blank)
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    def concat_and_right_trim(*values):
        result = ""
        for value in values:
            if value is not None:
                result += str(value)
        return result.rstrip("|")

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    counter_unit_type_concat = get_value(
        "counter_unit_type_concat"
    )

    bucket_unit_type_concat = get_value(
        "bucket_unit_type_concat"
    )

    rdr_pre_event_emergency_topup_loan_amount = get_value(
        "RDR_PRE_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT"
    )

    rdr_total_loan_remaining_debt_after = get_value(
        "RDR_TOTAL_LOAN_REMAINING_DEBT_AFTER"
    )

    bucket_unit_type = get_value(
        "bucketUnitType"
    )

    rdr_event_label = get_value(
        "RDR_EVENT_LABEL"
    )

    rdr_result = get_value(
        "RDR_RESULT"
    ).upper()

    rdr_invoked_method = get_value(
        "RDR_INVOKED_METHOD"
    )

    rdr_invoked_by = get_value(
        "RDR_INVOKED_BY"
    )

    rdr_old_sms_p_bar = get_value(
        "RDR_OLD_SMS_P_BAR"
    )

    rdr_sms_p_bar = get_value(
        "RDR_SMS_P_BAR"
    ).upper()

    rdr_old_sms_a_bar = get_value(
        "RDR_OLD_SMS_A_BAR"
    )

    rdr_sms_a_bar = get_value(
        "RDR_SMS_A_BAR"
    ).upper()

    rdr_period_life_cycle_state = get_value(
        "RDR_PERIOD_LIFE_CYCLE_STATE"
    )

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    #
    # IF IsSet(PRE_EVENT_LOAN_AMOUNT)
    # AND IsSet(TOTAL_LOAN_REMAINING_DEBT_AFTER)
    # THEN RightTrim(Concat(counter_unit_type_concat,
    #                      bucket_unit_type_concat),'|')
    # ---------------------------------------------------
    rdr_volume_bucket_measurement_indicator = ""

    if (
        is_set(rdr_pre_event_emergency_topup_loan_amount)
        and is_set(rdr_total_loan_remaining_debt_after)
    ):
        rdr_volume_bucket_measurement_indicator = (
            concat_and_right_trim(
                counter_unit_type_concat,
                bucket_unit_type_concat
            )
        )

    # ---------------------------------------------------
    # 2. logs and init
    #
    # SET RDR_VOLUME_BUCKET_MEASUREMENT_INDICATOR = ''
    #
    # Important:
    # This appears after Rule 1 in XML, so it resets
    # the earlier value.
    # ---------------------------------------------------
    rdr_volume_bucket_measurement_indicator = ""

    # ---------------------------------------------------
    # 3. LIFE-mapping rules
    #
    # CASE WHEN bucketUnitType
    # THEN RDR_VOLUME_BUCKET_MEASUREMENT_INDICATOR =
    #      bucketUnitType
    # ---------------------------------------------------
    if bucket_unit_type != "":
        rdr_volume_bucket_measurement_indicator = (
            bucket_unit_type
        )

    # ---------------------------------------------------
    # 4. LIFE-mapping rules
    #
    # CASE WHEN RDR_EVENT_LABEL = '235'
    # AND Upper(RDR_RESULT) = Upper('Success')
    # THEN RightTrim(Concat(counter_unit_type_concat,
    #                      bucket_unit_type_concat),'|')
    # ---------------------------------------------------
    if (
        rdr_event_label == "235"
        and rdr_result == "SUCCESS"
    ):
        rdr_volume_bucket_measurement_indicator = (
            concat_and_right_trim(
                counter_unit_type_concat,
                bucket_unit_type_concat
            )
        )

    # ---------------------------------------------------
    # 5. PROV-mapping rules
    #
    # CASE WHEN RDR_EVENT_LABEL = '300'
    # AND Upper(RDR_RESULT) = Upper('Success')
    # AND update_device condition
    # AND SMS bar reset condition
    # THEN RightTrim(Concat(counter_unit_type_concat,
    #                      bucket_unit_type_concat),'|')
    # ---------------------------------------------------
    sms_p_bar_reset = (
        is_set(rdr_old_sms_p_bar)
        and rdr_sms_p_bar == "FALSE"
    )

    sms_a_bar_reset = (
        is_set(rdr_old_sms_a_bar)
        and rdr_sms_a_bar == "FALSE"
    )

    if (
        rdr_event_label == "300"
        and rdr_result == "SUCCESS"
        and (
            rdr_invoked_method == "update_device"
            or rdr_invoked_by == "update_device"
        )
        and (
            sms_p_bar_reset
            or sms_a_bar_reset
        )
    ):
        rdr_volume_bucket_measurement_indicator = (
            concat_and_right_trim(
                counter_unit_type_concat,
                bucket_unit_type_concat
            )
        )

    # ---------------------------------------------------
    # 6. OCS-mapping rules (1)
    #
    # Same as Rule 1, but appears later in XML flow,
    # so this can override previous values.
    # ---------------------------------------------------
    if (
        is_set(rdr_pre_event_emergency_topup_loan_amount)
        and is_set(rdr_total_loan_remaining_debt_after)
    ):
        rdr_volume_bucket_measurement_indicator = (
            concat_and_right_trim(
                counter_unit_type_concat,
                bucket_unit_type_concat
            )
        )

    # ---------------------------------------------------
    # 7. PROV-mapping rules (1)
    #
    # CASE WHEN RDR_EVENT_LABEL = '139'
    # AND RDR_INVOKED_METHOD = 'addSubscription'
    # AND Upper(RDR_RESULT) = Upper('Success')
    # AND RDR_PERIOD_LIFE_CYCLE_STATE = 'Inactive'
    # THEN RightTrim(Concat(counter_unit_type_concat,
    #                      bucket_unit_type_concat),'|')
    # ---------------------------------------------------
    if (
        rdr_event_label == "139"
        and rdr_invoked_method == "addSubscription"
        and rdr_result == "SUCCESS"
        and rdr_period_life_cycle_state == "Inactive"
    ):
        rdr_volume_bucket_measurement_indicator = (
            concat_and_right_trim(
                counter_unit_type_concat,
                bucket_unit_type_concat
            )
        )

    # ---------------------------------------------------
    # 8. PROV-mapping rules (2)
    #
    # Same as Rule 7, appears again in XML flow.
    # Keeping it separately to preserve XML sequence.
    # ---------------------------------------------------
    if (
        rdr_event_label == "139"
        and rdr_invoked_method == "addSubscription"
        and rdr_result == "SUCCESS"
        and rdr_period_life_cycle_state == "Inactive"
    ):
        rdr_volume_bucket_measurement_indicator = (
            concat_and_right_trim(
                counter_unit_type_concat,
                bucket_unit_type_concat
            )
        )

    return rdr_volume_bucket_measurement_indicator



def derive_rdr_content_type(out_row, parsed):
    """
    Derives RDR_CONTENT_TYPE

    XML Flow:

    1. chargingServiceType
    2. IF RDR_RECORD_EVENT_TYPE LIKE 'MMS%' THEN 80
    3. chargingServiceType
    4. IF RDR_RECORD_EVENT_TYPE LIKE 'MMS%' THEN 80

    Final Output:
        CSV.Content_Type =
        IfError(RDR_CONTENT_TYPE, blank)
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    charging_service_type = get_value(
        "chargingServiceType"
    )

    rdr_record_event_type = get_value(
        "RDR_RECORD_EVENT_TYPE"
    )

    if rdr_record_event_type == "":
        rdr_record_event_type = get_value(
            "recordEventType"
        )

    # ---------------------------------------------------
    # Initialize
    # ---------------------------------------------------
    rdr_content_type = ""

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    #
    # chargingServiceType
    # ---------------------------------------------------
    if charging_service_type != "":
        rdr_content_type = charging_service_type

    # ---------------------------------------------------
    # 2. OCS-mapping rules
    #
    # IF RDR_RECORD_EVENT_TYPE like 'MMS%'
    # THEN 80
    # ---------------------------------------------------
    if rdr_record_event_type.upper().startswith("MMS"):
        rdr_content_type = "80"

    # ---------------------------------------------------
    # 3. OCS-mapping rules (1)
    #
    # chargingServiceType
    # ---------------------------------------------------
    if charging_service_type != "":
        rdr_content_type = charging_service_type

    # ---------------------------------------------------
    # 4. OCS-mapping rules (1)
    #
    # IF RDR_RECORD_EVENT_TYPE like 'MMS%'
    # THEN 80
    #
    # Highest precedence because it appears last.
    # ---------------------------------------------------
    if rdr_record_event_type.upper().startswith("MMS"):
        rdr_content_type = "80"

    return rdr_content_type


def derive_rdr_pdp_duration(out_row, parsed):
    """
    Derives RDR_PDP_DURATION

    XML Flow:

    1. IF RDR_REQUEST_TYPE = 'TERMINATION_REQUEST'
       AND RDR_EVENT_LABEL = '170'
       THEN RDR_PDP_DURATION = RDR_CALL_DURATION

    2. IF RDR_REQUEST_TYPE = 'TERMINATION_REQUEST'
       AND RDR_EVENT_LABEL = '46'
       THEN RDR_PDP_DURATION = RDR_SESSION_DURATION

    3. SET RDR_PDP_DURATION = 0

    4. IF RDR_REQUEST_TYPE = 'TERMINATION_REQUEST'
       AND RDR_EVENT_LABEL = '170'
       THEN RDR_PDP_DURATION = RDR_CALL_DURATION

    5. IF RDR_REQUEST_TYPE = 'TERMINATION_REQUEST'
       AND RDR_EVENT_LABEL = '46'
       THEN RDR_PDP_DURATION = RDR_SESSION_DURATION

    Final Output:
        CSV.PDP_Duration =
        IfError(RDR_PDP_DURATION, blank)
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    rdr_request_type = get_value(
        "RDR_REQUEST_TYPE"
    )

    rdr_event_label = get_value(
        "RDR_EVENT_LABEL"
    )

    rdr_call_duration = get_value(
        "RDR_CALL_DURATION"
    )

    rdr_session_duration = get_value(
        "RDR_SESSION_DURATION"
    )

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    # ---------------------------------------------------
    rdr_pdp_duration = ""

    if (
        rdr_request_type == "TERMINATION_REQUEST"
        and rdr_event_label == "170"
    ):
        rdr_pdp_duration = rdr_call_duration

    # ---------------------------------------------------
    # 2. OCS-mapping rules
    # ---------------------------------------------------
    if (
        rdr_request_type == "TERMINATION_REQUEST"
        and rdr_event_label == "46"
    ):
        rdr_pdp_duration = rdr_session_duration

    # ---------------------------------------------------
    # 3. logs and init
    #
    # SET RDR_PDP_DURATION = 0
    # Resets all previous values
    # ---------------------------------------------------
    rdr_pdp_duration = "0"

    # ---------------------------------------------------
    # 4. OCS-mapping rules (1)
    # ---------------------------------------------------
    if (
        rdr_request_type == "TERMINATION_REQUEST"
        and rdr_event_label == "170"
    ):
        rdr_pdp_duration = rdr_call_duration

    # ---------------------------------------------------
    # 5. OCS-mapping rules (1)
    #
    # Appears last in XML flow and therefore
    # has highest precedence.
    # ---------------------------------------------------
    if (
        rdr_request_type == "TERMINATION_REQUEST"
        and rdr_event_label == "46"
    ):
        rdr_pdp_duration = rdr_session_duration

    return rdr_pdp_duration


def derive_rdr_ggsn_address(out_row, parsed):
    """
    Derives RDR_GGSN_ADDRESS

    XML Flow:

    1. CASE WHEN gGSNAddress
       THEN RDR_GGSN_ADDRESS = gGSNAddress

    2. SET RDR_GGSN_ADDRESS = ''

    3. SET RDR_GGSN_ADDRESS = '_UN'

    4. IF DIM_EVENT_TYPE_ID = 'SMSMT'
       THEN Trim(RDR_GGSN_ADDRESS)

    5. CASE WHEN gGSNAddress
       THEN RDR_GGSN_ADDRESS = gGSNAddress

    Final Output:
       CSV.GGSN_Address =
       IfError(RDR_GGSN_ADDRESS, blank)
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    ggsn_address = get_value(
        "gGSNAddress"
    )

    dim_event_type_id = get_value(
        "DIM_EVENT_TYPE_ID"
    )

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    #
    # CASE WHEN gGSNAddress
    # THEN RDR_GGSN_ADDRESS = gGSNAddress
    # ---------------------------------------------------
    rdr_ggsn_address = ""

    if ggsn_address != "":
        rdr_ggsn_address = ggsn_address

    # ---------------------------------------------------
    # 2. logs and init
    #
    # SET RDR_GGSN_ADDRESS = ''
    #
    # Resets previous value
    # ---------------------------------------------------
    rdr_ggsn_address = ""

    # ---------------------------------------------------
    # 3. logs and init
    #
    # SET RDR_GGSN_ADDRESS = '_UN'
    # ---------------------------------------------------
    rdr_ggsn_address = "_UN"

    # ---------------------------------------------------
    # 4. Logic
    #
    # IF DIM_EVENT_TYPE_ID = 'SMSMT'
    # THEN Trim(RDR_GGSN_ADDRESS)
    # ---------------------------------------------------
    if dim_event_type_id == "SMSMT":
        rdr_ggsn_address = str(
            rdr_ggsn_address
        ).strip()

    # ---------------------------------------------------
    # 5. OCS-mapping rules (1)
    #
    # CASE WHEN gGSNAddress
    # THEN RDR_GGSN_ADDRESS = gGSNAddress
    #
    # Highest precedence because it appears last
    # in XML flow.
    # ---------------------------------------------------
    if ggsn_address != "":
        rdr_ggsn_address = ggsn_address

    return rdr_ggsn_address



def derive_rdr_ims_charging_id(out_row, parsed):
    """
    Derives RDR_IMS_CHARGING_ID

    XML Flow:

    1. OCS-mapping rules
       CASE WHEN imsChargingIdentifier
       THEN RDR_IMS_CHARGING_ID =
            imsChargingIdentifier

    2. logs and init
       SET RDR_IMS_CHARGING_ID = ''

    3. Logic
       IF DIM_EVENT_TYPE_ID = 'SMSMT'
       THEN RDR_IMS_CHARGING_ID =
            Trim(RDR_IMS_CHARGING_ID,' ')

    4. OCS-mapping rules (1)
       CASE WHEN imsChargingIdentifier
       THEN RDR_IMS_CHARGING_ID =
            imsChargingIdentifier

    Final Output:
       CSV.IMS_Charging_ID =
       IfError(RDR_IMS_CHARGING_ID, blank)
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    ims_charging_identifier = get_value(
        "imsChargingIdentifier"
    )

    dim_event_type_id = get_value(
        "DIM_EVENT_TYPE_ID"
    )

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    #
    # CASE WHEN imsChargingIdentifier
    # THEN RDR_IMS_CHARGING_ID =
    #      imsChargingIdentifier
    # ---------------------------------------------------
    rdr_ims_charging_id = ""

    if ims_charging_identifier != "":
        rdr_ims_charging_id = ims_charging_identifier

    # ---------------------------------------------------
    # 2. logs and init
    #
    # SET RDR_IMS_CHARGING_ID = ''
    #
    # Resets previous value
    # ---------------------------------------------------
    rdr_ims_charging_id = ""

    # ---------------------------------------------------
    # 3. Logic
    #
    # IF DIM_EVENT_TYPE_ID = 'SMSMT'
    # THEN Trim(RDR_IMS_CHARGING_ID)
    # ---------------------------------------------------
    if dim_event_type_id == "SMSMT":
        rdr_ims_charging_id = str(
            rdr_ims_charging_id
        ).strip()

    # ---------------------------------------------------
    # 4. OCS-mapping rules (1)
    #
    # CASE WHEN imsChargingIdentifier
    # THEN RDR_IMS_CHARGING_ID =
    #      imsChargingIdentifier
    #
    # Highest precedence because it appears last
    # in the XML flow.
    # ---------------------------------------------------
    if ims_charging_identifier != "":
        rdr_ims_charging_id = ims_charging_identifier

    return rdr_ims_charging_id


def derive_rdr_last_record_indicator(out_row, parsed):
    """
    Derives RDR_LAST_RECORD_INDICATOR

    XML Flow:

    1. OCS-mapping rules
       CASE WHEN requestType
       THEN RDR_LAST_RECORD_INDICATOR = requestType

    2. mapping rules (1)
       CASE WHEN requestType
       THEN RDR_LAST_RECORD_INDICATOR = requestType

    3. OCS-mapping rules (1)
       CASE WHEN requestType
       THEN RDR_LAST_RECORD_INDICATOR = requestType

    Final Output:
       CSV.Last_Record_Indicator =
       IfError(RDR_LAST_RECORD_INDICATOR, blank)
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required value
    # ---------------------------------------------------
    request_type = get_value(
        "requestType"
    )

    # ---------------------------------------------------
    # Initialize
    # ---------------------------------------------------
    rdr_last_record_indicator = ""

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    # ---------------------------------------------------
    if request_type != "":
        rdr_last_record_indicator = request_type

    # ---------------------------------------------------
    # 2. mapping rules (1)
    # ---------------------------------------------------
    if request_type != "":
        rdr_last_record_indicator = request_type

    # ---------------------------------------------------
    # 3. OCS-mapping rules (1)
    #
    # Highest precedence because it appears last,
    # although all three rules are identical.
    # ---------------------------------------------------
    if request_type != "":
        rdr_last_record_indicator = request_type

    return rdr_last_record_indicator



def derive_rdr_enhanced_access_technology_type(
    out_row,
    parsed
):
    """
    Derives RDR_ENHANCED_ACCESS_TECHNOLOGY_TYPE

    XML Flow:

    1. OCS-mapping rules
       CASE WHEN rATType
       THEN RDR_ENHANCED_ACCESS_TECHNOLOGY_TYPE =
            rATType

    2. OCS-mapping rules (1)
       CASE WHEN rATType
       THEN RDR_ENHANCED_ACCESS_TECHNOLOGY_TYPE =
            rATType

    Final Output:
       CSV.Enhanced_Access_Tech_Type =
       IfError(
           RDR_ENHANCED_ACCESS_TECHNOLOGY_TYPE,
           blank
       )
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required value
    # ---------------------------------------------------
    rat_type = get_value(
        "rATType"
    )

    # ---------------------------------------------------
    # Initialize
    # ---------------------------------------------------
    rdr_enhanced_access_technology_type = ""

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    #
    # CASE WHEN rATType
    # THEN RDR_ENHANCED_ACCESS_TECHNOLOGY_TYPE =
    #      rATType
    # ---------------------------------------------------
    if rat_type != "":
        rdr_enhanced_access_technology_type = rat_type

    # ---------------------------------------------------
    # 2. OCS-mapping rules (1)
    #
    # Same rule appears again.
    # Highest precedence because it appears last.
    # ---------------------------------------------------
    if rat_type != "":
        rdr_enhanced_access_technology_type = rat_type

    return rdr_enhanced_access_technology_type


def derive_rdr_provider_id_code(out_row, parsed):
    """
    Derives RDR_PROVIDER_ID_CODE

    XML Flow preserved exactly.

    Final Output:
        CSV.Provider_ID_Code =
        IfError(RDR_PROVIDER_ID_CODE, blank)
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    rdr_cu_profile = str(parsed.get("CuProfile", "")).strip()
    
    if rdr_cu_profile:
        out_row["RDR_CU_PROFILE"] = rdr_cu_profile
        rdr_provider_id_code = (
            "10"
        if rdr_cu_profile == "VF_STANDARD"
            else "20"
            )
    

    return rdr_provider_id_code



def derive_rdr_scp_number_overflow(out_row, parsed):
    """
    Derives RDR_SCP_NUMBER_OVERFLOW

    XML Flow:

    1. PROV-mapping rules
       CASE WHEN meHostName
       THEN RDR_SCP_NUMBER_OVERFLOW = meHostName

    2. PROV-mapping rules (1)
       CASE WHEN meHostName
       THEN RDR_SCP_NUMBER_OVERFLOW = meHostName

    3. PROV-mapping rules (2)
       CASE WHEN meHostName
       THEN RDR_SCP_NUMBER_OVERFLOW = meHostName

    Final Output:
       CSV.Number_Overflow =
       IfError(RDR_SCP_NUMBER_OVERFLOW, blank)
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required value
    # ---------------------------------------------------
    me_host_name = get_value(
        "meHostName"
    )

    # ---------------------------------------------------
    # Initialize
    # ---------------------------------------------------
    rdr_scp_number_overflow = ""

    # ---------------------------------------------------
    # 1. PROV-mapping rules
    # ---------------------------------------------------
    if me_host_name != "":
        rdr_scp_number_overflow = me_host_name

    # ---------------------------------------------------
    # 2. PROV-mapping rules (1)
    # ---------------------------------------------------
    if me_host_name != "":
        rdr_scp_number_overflow = me_host_name

    # ---------------------------------------------------
    # 3. PROV-mapping rules (2)
    #
    # Highest precedence because it appears last,
    # although all rules are identical.
    # ---------------------------------------------------
    if me_host_name != "":
        rdr_scp_number_overflow = me_host_name

    return rdr_scp_number_overflow



def derive_rdr_usage_direction(out_row, parsed):
    """
    Derives RDR_USAGE_DIRECTION

    XML Flow:

    1. OCS-mapping rules
       CASE WHEN subRecordEventType
       THEN RDR_USAGE_DIRECTION = subRecordEventType

    2. OCS-mapping rules
       CASE WHEN listOfMscc.subRecordEventType
       THEN RDR_USAGE_DIRECTION = subRecordEventType

    3. mapping rules (1)
       CASE WHEN subRecordEventType
       THEN RDR_USAGE_DIRECTION = subRecordEventType

    4. OCS-mapping rules (1)
       CASE WHEN subRecordEventType
       THEN RDR_USAGE_DIRECTION = subRecordEventType

    5. OCS-mapping rules (1)
       CASE WHEN listOfMscc.subRecordEventType
       THEN RDR_USAGE_DIRECTION = subRecordEventType

    Final Output:
       CSV.Usage_Direction =
       IfError(RDR_USAGE_DIRECTION, blank)
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    sub_record_event_type = get_value(
        "subRecordEventType"
    )

    # ---------------------------------------------------
    # Initialize
    # ---------------------------------------------------
    rdr_usage_direction = ""

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    # ---------------------------------------------------
    if sub_record_event_type != "":
        rdr_usage_direction = (
            sub_record_event_type
        )

    # ---------------------------------------------------
    # 2. OCS-mapping rules
    # listOfMscc.subRecordEventType
    # ---------------------------------------------------
    if sub_record_event_type != "":
        rdr_usage_direction = (
            sub_record_event_type
        )

    # ---------------------------------------------------
    # 3. mapping rules (1)
    # ---------------------------------------------------
    if sub_record_event_type != "":
        rdr_usage_direction = (
            sub_record_event_type
        )

    # ---------------------------------------------------
    # 4. OCS-mapping rules (1)
    # ---------------------------------------------------
    if sub_record_event_type != "":
        rdr_usage_direction = (
            sub_record_event_type
        )

    # ---------------------------------------------------
    # 5. OCS-mapping rules (1)
    #
    # Highest precedence because it appears last
    # in XML flow.
    # ---------------------------------------------------
    if sub_record_event_type != "":
        rdr_usage_direction = (
            sub_record_event_type
        )

    return rdr_usage_direction



def derive_rdr_ama_event_counter(out_row, parsed):
    """
    Derives RDR_AMA_EVENT_COUNTER

    XML Flow:

    1. OCS-mapping rules
       CASE WHEN sessionSequenceNumber
       THEN RDR_AMA_EVENT_COUNTER =
            sessionSequenceNumber

    2. OCS-mapping rules
       CASE WHEN listOfMscc.sessionSequenceNumber
       THEN RDR_AMA_EVENT_COUNTER =
            sessionSequenceNumber

    3. OCS-mapping rules (1)
       CASE WHEN sessionSequenceNumber
       THEN RDR_AMA_EVENT_COUNTER =
            sessionSequenceNumber

    4. OCS-mapping rules (1)
       CASE WHEN listOfMscc.sessionSequenceNumber
       THEN RDR_AMA_EVENT_COUNTER =
            sessionSequenceNumber

    Final Output:
       CSV.AMA_Event_Counter =
       IfError(RDR_AMA_EVENT_COUNTER, blank)
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required value
    # ---------------------------------------------------
    session_sequence_number = get_value(
        "sessionSequenceNumber"
    )

    # ---------------------------------------------------
    # Initialize
    # ---------------------------------------------------
    rdr_ama_event_counter = ""

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    # ---------------------------------------------------
    if session_sequence_number != "":
        rdr_ama_event_counter = (
            session_sequence_number
        )

    # ---------------------------------------------------
    # 2. OCS-mapping rules
    # listOfMscc.sessionSequenceNumber
    # ---------------------------------------------------
    if session_sequence_number != "":
        rdr_ama_event_counter = (
            session_sequence_number
        )

    # ---------------------------------------------------
    # 3. OCS-mapping rules (1)
    # ---------------------------------------------------
    if session_sequence_number != "":
        rdr_ama_event_counter = (
            session_sequence_number
        )

    # ---------------------------------------------------
    # 4. OCS-mapping rules (1)
    #
    # Highest precedence because it appears last
    # in the XML flow.
    # ---------------------------------------------------
    if session_sequence_number != "":
        rdr_ama_event_counter = (
            session_sequence_number
        )

    return rdr_ama_event_counter



def derive_rdr_bearer_capability_code(out_row, parsed):
    """
    Derives RDR_BEARER_CAPABILITY_CODE

    XML Flow:

    1. OCS-mapping rules
       CASE WHEN mediaName
       THEN RDR_BEARER_CAPABILITY_CODE =
            mediaName

    2. Null Checks
       IF Not(IsSet(RDR_BEARER_CAPABILITY_CODE))
       OR RDR_BEARER_CAPABILITY_CODE = ''
       OR RDR_BEARER_CAPABILITY_CODE = NULL
       THEN RDR_BEARER_CAPABILITY_CODE = ''

    3. OCS-mapping rules (1)
       CASE WHEN mediaName
       THEN RDR_BEARER_CAPABILITY_CODE =
            mediaName

    Final Output:
       CSV.Bearer_Capability_Code =
       IfError(RDR_BEARER_CAPABILITY_CODE, blank)
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required value
    # ---------------------------------------------------
    media_name = get_value(
        "mediaName"
    )

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    # ---------------------------------------------------
    rdr_bearer_capability_code = ""

    if media_name != "":
        rdr_bearer_capability_code = media_name

    # ---------------------------------------------------
    # 2. Null Checks
    # ---------------------------------------------------
    if (
        not is_set(rdr_bearer_capability_code)
        or rdr_bearer_capability_code == ""
        or rdr_bearer_capability_code is None
    ):
        rdr_bearer_capability_code = ""

    # ---------------------------------------------------
    # 3. OCS-mapping rules (1)
    #
    # Highest precedence because it appears last
    # ---------------------------------------------------
    if media_name != "":
        rdr_bearer_capability_code = media_name

    return rdr_bearer_capability_code


def derive_rdr_call_cost_primary_tariff(
    out_row,
    parsed
):
    """
    Derives RDR_CALL_COST_PRIMARY_TARIFF

    XML Flow:

    1. OCS-mapping rules
       primaryCostCommitted

    2. mapping rules (1)
       primaryCostCommitted

    3. LIFE-mapping rules
       primaryCostCommitted

    4. PROV-mapping rules
       primaryCostCommitted

    5. OCS-mapping rules (1)
       primaryCostCommitted

    6. PROV-mapping rules (1)
       primaryCostCommitted

    7. PROV-mapping rules (2)
       primaryCostCommitted

    Final Output:
       CSV.Call_Cost_Primary_Tariff =
       IfError(
           RDR_CALL_COST_PRIMARY_TARIFF,
           blank
       )
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required value
    # ---------------------------------------------------
    primary_cost_committed = get_value(
        "primaryCostCommitted"
    )

    # ---------------------------------------------------
    # Initialize
    # ---------------------------------------------------
    rdr_call_cost_primary_tariff = ""

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    # ---------------------------------------------------
    if primary_cost_committed != "":
        rdr_call_cost_primary_tariff = (
            primary_cost_committed
        )

    # ---------------------------------------------------
    # 2. mapping rules (1)
    # ---------------------------------------------------
    if primary_cost_committed != "":
        rdr_call_cost_primary_tariff = (
            primary_cost_committed
        )

    # ---------------------------------------------------
    # 3. LIFE-mapping rules
    # ---------------------------------------------------
    if primary_cost_committed != "":
        rdr_call_cost_primary_tariff = (
            primary_cost_committed
        )

    # ---------------------------------------------------
    # 4. PROV-mapping rules
    # ---------------------------------------------------
    if primary_cost_committed != "":
        rdr_call_cost_primary_tariff = (
            primary_cost_committed
        )

    # ---------------------------------------------------
    # 5. OCS-mapping rules (1)
    # ---------------------------------------------------
    if primary_cost_committed != "":
        rdr_call_cost_primary_tariff = (
            primary_cost_committed
        )

    # ---------------------------------------------------
    # 6. PROV-mapping rules (1)
    # ---------------------------------------------------
    if primary_cost_committed != "":
        rdr_call_cost_primary_tariff = (
            primary_cost_committed
        )

    # ---------------------------------------------------
    # 7. PROV-mapping rules (2)
    #
    # Highest precedence because it appears last.
    # ---------------------------------------------------
    if primary_cost_committed != "":
        rdr_call_cost_primary_tariff = (
            primary_cost_committed
        )

    return rdr_call_cost_primary_tariff



def derive_rdr_call_cost_secondary_tariff(
    out_row,
    parsed
):
    """
    Derives RDR_CALL_COST_SECONDARY_TARIFF

    XML Flow:
    1. OCS-mapping rules
       secondaryCostCommitted

    2. mapping rules (1)
       secondaryCostCommitted

    3. LIFE-mapping rules
       secondaryCostCommitted

    4. PROV-mapping rules
       secondaryCostCommitted

    5. OCS-mapping rules (1)
       secondaryCostCommitted

    6. PROV-mapping rules (1)
       secondaryCostCommitted

    7. PROV-mapping rules (2)
       secondaryCostCommitted

    Final Output:
       CSV.Call_Cost_Secondary_Tariff =
       IfError(
           RDR_CALL_COST_SECONDARY_TARIFF,
           blank
       )
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required value
    # ---------------------------------------------------
    secondary_cost_committed = get_value(
        "secondaryCostCommitted"
    )

    # ---------------------------------------------------
    # Initialize
    # ---------------------------------------------------
    rdr_call_cost_secondary_tariff = ""

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    # ---------------------------------------------------
    if secondary_cost_committed != "":
        rdr_call_cost_secondary_tariff = (
            secondary_cost_committed
        )

    # ---------------------------------------------------
    # 2. mapping rules (1)
    # ---------------------------------------------------
    if secondary_cost_committed != "":
        rdr_call_cost_secondary_tariff = (
            secondary_cost_committed
        )

    # ---------------------------------------------------
    # 3. LIFE-mapping rules
    # ---------------------------------------------------
    if secondary_cost_committed != "":
        rdr_call_cost_secondary_tariff = (
            secondary_cost_committed
        )

    # ---------------------------------------------------
    # 4. PROV-mapping rules
    # ---------------------------------------------------
    if secondary_cost_committed != "":
        rdr_call_cost_secondary_tariff = (
            secondary_cost_committed
        )

    # ---------------------------------------------------
    # 5. OCS-mapping rules (1)
    # ---------------------------------------------------
    if secondary_cost_committed != "":
        rdr_call_cost_secondary_tariff = (
            secondary_cost_committed
        )

    # ---------------------------------------------------
    # 6. PROV-mapping rules (1)
    # ---------------------------------------------------
    if secondary_cost_committed != "":
        rdr_call_cost_secondary_tariff = (
            secondary_cost_committed
        )

    # ---------------------------------------------------
    # 7. PROV-mapping rules (2)
    #
    # Highest precedence because it appears last.
    # ---------------------------------------------------
    if secondary_cost_committed != "":
        rdr_call_cost_secondary_tariff = (
            secondary_cost_committed
        )

    return rdr_call_cost_secondary_tariff




def derive_rdr_call_start_time(
    out_row,
    parsed
):
    """
    Derives RDR_CALL_START_TIME

    XML Flow:

    1. OCS-mapping rules
       sessionStartTime ->
       DateToText(
           Date(sessionStartTime,
                'dd/MM/yyyy HH24:mi:ss'),
           'yyyy-MM-dd-HH24:mi:ss'
       )

    2. Null Checks
       IF Not(IsSet(RDR_CALL_START_TIME))
       OR RDR_CALL_START_TIME = NULL
       THEN RDR_CALL_START_TIME = ''

    3. Logic
       IF Not(IsSet(RDR_CALL_START_TIME))
       OR RDR_CALL_START_TIME = NULL
       OR RDR_CALL_START_TIME = ''
       THEN RDR_CALL_START_TIME =
            RDR_GENERATION_TIMESTAMP

    4. OCS-mapping rules (1)
       sessionStartTime ->
       DateToText(
           Date(sessionStartTime,
                'dd/MM/yyyy HH24:mi:ss'),
           'yyyy-MM-dd-HH24:mi:ss'
       )

    Final Output:
        CSV.Call_Start_Time =
        IfError(RDR_CALL_START_TIME, blank)
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    session_start_time = get_value(
        "sessionStartTime"
    )

    rdr_generation_timestamp = get_value(
        "RDR_GENERATION_TIMESTAMP"
    )

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    # ---------------------------------------------------
    rdr_call_start_time = ""

    if session_start_time != "":
        rdr_call_start_time = format_client_datetime(
            session_start_time
        )

    # ---------------------------------------------------
    # 2. Null Checks
    # ---------------------------------------------------
    if (
        not is_set(rdr_call_start_time)
        or rdr_call_start_time is None
    ):
        rdr_call_start_time = ""

    # ---------------------------------------------------
    # 3. Logic
    # ---------------------------------------------------
    if (
        not is_set(rdr_call_start_time)
        or rdr_call_start_time is None
        or rdr_call_start_time == ""
    ):
        rdr_call_start_time = (
            rdr_generation_timestamp
        )

    # ---------------------------------------------------
    # 4. OCS-mapping rules (1)
    #
    # Highest precedence because it appears last
    # in XML flow.
    # ---------------------------------------------------
    if session_start_time != "":
        rdr_call_start_time = format_client_datetime(
            session_start_time
        )

    return rdr_call_start_time



def derive_rdr_call_start_time_timezone(
    out_row,
    parsed
):
    """
    Derives RDR_CALL_START_TIME_TIMEZONE

    XML Flow:

    1. Logic
       IF Not(IsSet(RDR_CALL_START_TIME))
       OR RDR_CALL_START_TIME = NULL
       OR RDR_CALL_START_TIME = ''
       THEN RDR_CALL_START_TIME_TIMEZONE = 26

    2. Logic
       IF TMP_M_AUX_DATE = ''
       OR Not(IsSet(TMP_M_AUX_DATE))
       OR TMP_M_AUX_DATE = NULL
       THEN RDR_CALL_START_TIME_TIMEZONE = 26

    Final Output:
       CSV.Call_Start_Timezone =
       IfError(
           RDR_CALL_START_TIME_TIMEZONE,
           blank
       )
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    rdr_call_start_time = get_value(
        "RDR_CALL_START_TIME"
    )

    tmp_m_aux_date = get_value(
        "TMP_M_AUX_DATE"
    )

    # ---------------------------------------------------
    # Initialize
    # ---------------------------------------------------
    rdr_call_start_time_timezone = ""

    # ---------------------------------------------------
    # 1. Logic
    # ---------------------------------------------------
    if (
        not is_set(rdr_call_start_time)
        or rdr_call_start_time is None
        or rdr_call_start_time == ""
    ):
        rdr_call_start_time_timezone = "26"

    # ---------------------------------------------------
    # 2. Logic
    #
    # Appears later in XML flow.
    # ---------------------------------------------------
    if (
        not is_set(tmp_m_aux_date)
        or tmp_m_aux_date is None
        or tmp_m_aux_date == ""
    ):
        rdr_call_start_time_timezone = "26"

    return rdr_call_start_time_timezone



def derive_rdr_cdr_reference_number(
    out_row,
    parsed
):
    """
    Derives RDR_CDR_REFERENCE_NUMBER

    XML Flow:

    1. OCS-mapping rules
       recordId

    2. logs and init
       SET RDR_CDR_REFERENCE_NUMBER = ''

    3. mapping rules (1)
       recordId

    4. mapping rules (1)
       recordId

    5. mapping rules (1)
       recordId

    6. mapping rules (1)
       recordId

    7. LIFE-mapping rules
       recordId

    8. PROV-mapping rules
       recordId

    9. OCS-mapping rules (1)
       recordId

    10. PROV-mapping rules (1)
        recordId

    11. PROV-mapping rules (2)
        recordId

    Final Output:
       CSV.CDR_Ref_Num =
       IfError(
           RDR_CDR_REFERENCE_NUMBER,
           blank
       )
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required value
    # ---------------------------------------------------
    record_id = get_value(
        "recordId"
    )

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    # ---------------------------------------------------
    rdr_cdr_reference_number = ""

    if record_id != "":
        rdr_cdr_reference_number = record_id

    # ---------------------------------------------------
    # 2. logs and init
    # ---------------------------------------------------
    rdr_cdr_reference_number = ""

    # ---------------------------------------------------
    # 3. mapping rules (1)
    # ---------------------------------------------------
    if record_id != "":
        rdr_cdr_reference_number = record_id

    # ---------------------------------------------------
    # 4. mapping rules (1)
    # ---------------------------------------------------
    if record_id != "":
        rdr_cdr_reference_number = record_id

    # ---------------------------------------------------
    # 5. mapping rules (1)
    # ---------------------------------------------------
    if record_id != "":
        rdr_cdr_reference_number = record_id

    # ---------------------------------------------------
    # 6. mapping rules (1)
    # ---------------------------------------------------
    if record_id != "":
        rdr_cdr_reference_number = record_id

    # ---------------------------------------------------
    # 7. LIFE-mapping rules
    # ---------------------------------------------------
    if record_id != "":
        rdr_cdr_reference_number = record_id

    # ---------------------------------------------------
    # 8. PROV-mapping rules
    # ---------------------------------------------------
    if record_id != "":
        rdr_cdr_reference_number = record_id

    # ---------------------------------------------------
    # 9. OCS-mapping rules (1)
    # ---------------------------------------------------
    if record_id != "":
        rdr_cdr_reference_number = record_id

    # ---------------------------------------------------
    # 10. PROV-mapping rules (1)
    # ---------------------------------------------------
    if record_id != "":
        rdr_cdr_reference_number = record_id

    # ---------------------------------------------------
    # 11. PROV-mapping rules (2)
    #
    # Highest precedence because it appears last.
    # ---------------------------------------------------
    if record_id != "":
        rdr_cdr_reference_number = record_id

    return rdr_cdr_reference_number


def derive_rdr_class_of_service_code(
    out_row,
    parsed
):
    """
    Derives RDR_CLASS_OF_SERVICE_CODE

    XML Flow:

    1. OCS-mapping rules
       classOfServiceCode

    2. logs and init
       SET RDR_CLASS_OF_SERVICE_CODE = ''

    3. Null Checks
       IF Not(IsSet(RDR_CLASS_OF_SERVICE_CODE))
       OR RDR_CLASS_OF_SERVICE_CODE = ''
       OR RDR_CLASS_OF_SERVICE_CODE = NULL
       THEN RDR_CLASS_OF_SERVICE_CODE = 0

    4. mapping rules (1)
       classOfServiceCode

    5. mapping rules (1)
       classOfServiceCode

    6. mapping rules (1)
       classOfServiceCode

    7. mapping rules (1)
       classOfServiceCode

    8. LIFE-mapping rules
       classOfServiceCode

    9. PROV-mapping rules
       classOfServiceCode

    10. OCS-mapping rules (1)
        classOfServiceCode

    11. PROV-mapping rules (1)
        classOfServiceCode

    12. PROV-mapping rules (2)
        classOfServiceCode

    Final Output:
       CSV.Class_Of_Service_Code =
       IfError(
           RDR_CLASS_OF_SERVICE_CODE,
           blank
       )
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required value
    # ---------------------------------------------------
    class_of_service_code = get_value(
        "classOfServiceCode"
    )

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    # ---------------------------------------------------
    rdr_class_of_service_code = ""

    if class_of_service_code != "":
        rdr_class_of_service_code = (
            class_of_service_code
        )

    # ---------------------------------------------------
    # 2. logs and init
    # ---------------------------------------------------
    rdr_class_of_service_code = ""

    # ---------------------------------------------------
    # 3. Null Checks
    # ---------------------------------------------------
    if (
        not is_set(rdr_class_of_service_code)
        or rdr_class_of_service_code == ""
        or rdr_class_of_service_code is None
    ):
        rdr_class_of_service_code = "0"

    # ---------------------------------------------------
    # 4. mapping rules (1)
    # ---------------------------------------------------
    if class_of_service_code != "":
        rdr_class_of_service_code = (
            class_of_service_code
        )

    # ---------------------------------------------------
    # 5. mapping rules (1)
    # ---------------------------------------------------
    if class_of_service_code != "":
        rdr_class_of_service_code = (
            class_of_service_code
        )

    # ---------------------------------------------------
    # 6. mapping rules (1)
    # ---------------------------------------------------
    if class_of_service_code != "":
        rdr_class_of_service_code = (
            class_of_service_code
        )

    # ---------------------------------------------------
    # 7. mapping rules (1)
    # ---------------------------------------------------
    if class_of_service_code != "":
        rdr_class_of_service_code = (
            class_of_service_code
        )

    # ---------------------------------------------------
    # 8. LIFE-mapping rules
    # ---------------------------------------------------
    if class_of_service_code != "":
        rdr_class_of_service_code = (
            class_of_service_code
        )

    # ---------------------------------------------------
    # 9. PROV-mapping rules
    # ---------------------------------------------------
    if class_of_service_code != "":
        rdr_class_of_service_code = (
            class_of_service_code
        )

    # ---------------------------------------------------
    # 10. OCS-mapping rules (1)
    # ---------------------------------------------------
    if class_of_service_code != "":
        rdr_class_of_service_code = (
            class_of_service_code
        )

    # ---------------------------------------------------
    # 11. PROV-mapping rules (1)
    # ---------------------------------------------------
    if class_of_service_code != "":
        rdr_class_of_service_code = (
            class_of_service_code
        )

    # ---------------------------------------------------
    # 12. PROV-mapping rules (2)
    #
    # Highest precedence because it appears last
    # in XML flow.
    # ---------------------------------------------------
    if class_of_service_code != "":
        rdr_class_of_service_code = (
            class_of_service_code
        )

    return rdr_class_of_service_code





def derive_rdr_default_tariff_plan_ama_cosp_code(
    out_row,
    parsed
):
    """
    Derives RDR_DEFAULT_TARIFF_PLAN_AMA_COSP_CODE

    XML Flow:

    1. OCS-mapping rules
       defaultTariffPlan

    2. logs and init
       SET RDR_DEFAULT_TARIFF_PLAN_AMA_COSP_CODE = ''

    3. mapping rules (1)
       defaultTariffPlan

    4. mapping rules (1)
       defaultTariffPlan

    5. LIFE-mapping rules
       defaultTariffPlan

    6. PROV-mapping rules
       defaultTariffPlan

    7. OCS-mapping rules (1)
       defaultTariffPlan

    8. PROV-mapping rules (1)
       defaultTariffPlan

    9. PROV-mapping rules (2)
       defaultTariffPlan

    Final Output:
       CSV.Tariff_Plan_AMA_Cosp_Code =
       IfError(
           RDR_DEFAULT_TARIFF_PLAN_AMA_COSP_CODE,
           blank
       )
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required value
    # ---------------------------------------------------
    default_tariff_plan = get_value(
        "defaultTariffPlan"
    )

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    # ---------------------------------------------------
    rdr_default_tariff_plan_ama_cosp_code = ""

    if default_tariff_plan != "":
        rdr_default_tariff_plan_ama_cosp_code = (
            default_tariff_plan
        )

    # ---------------------------------------------------
    # 2. logs and init
    #
    # Resets previous value because it appears after
    # Rule 1 in XML flow.
    # ---------------------------------------------------
    rdr_default_tariff_plan_ama_cosp_code = ""

    # ---------------------------------------------------
    # 3. mapping rules (1)
    # ---------------------------------------------------
    if default_tariff_plan != "":
        rdr_default_tariff_plan_ama_cosp_code = (
            default_tariff_plan
        )

    # ---------------------------------------------------
    # 4. mapping rules (1)
    # ---------------------------------------------------
    if default_tariff_plan != "":
        rdr_default_tariff_plan_ama_cosp_code = (
            default_tariff_plan
        )

    # ---------------------------------------------------
    # 5. LIFE-mapping rules
    # ---------------------------------------------------
    if default_tariff_plan != "":
        rdr_default_tariff_plan_ama_cosp_code = (
            default_tariff_plan
        )

    # ---------------------------------------------------
    # 6. PROV-mapping rules
    # ---------------------------------------------------
    if default_tariff_plan != "":
        rdr_default_tariff_plan_ama_cosp_code = (
            default_tariff_plan
        )

    # ---------------------------------------------------
    # 7. OCS-mapping rules (1)
    # ---------------------------------------------------
    if default_tariff_plan != "":
        rdr_default_tariff_plan_ama_cosp_code = (
            default_tariff_plan
        )

    # ---------------------------------------------------
    # 8. PROV-mapping rules (1)
    # ---------------------------------------------------
    if default_tariff_plan != "":
        rdr_default_tariff_plan_ama_cosp_code = (
            default_tariff_plan
        )

    # ---------------------------------------------------
    # 9. PROV-mapping rules (2)
    #
    # Highest precedence because it appears last
    # in XML flow.
    # ---------------------------------------------------
    if default_tariff_plan != "":
        rdr_default_tariff_plan_ama_cosp_code = (
            default_tariff_plan
        )

    return rdr_default_tariff_plan_ama_cosp_code


def derive_rdr_dial_zone_plan_code(
    out_row,
    parsed
):
    """
    Derives RDR_DIAL_ZONE_PLAN_CODE

    XML Flow:

    1. OCS-mapping rules
       CASE WHEN dialZonePlanCode
       THEN RDR_DIAL_ZONE_PLAN_CODE =
            dialZonePlanCode

    2. Null Checks
       IF Not(IsSet(RDR_DIAL_ZONE_PLAN_CODE))
       OR RDR_DIAL_ZONE_PLAN_CODE = ''
       OR RDR_DIAL_ZONE_PLAN_CODE = NULL
       THEN RDR_DIAL_ZONE_PLAN_CODE = ''

    3. OCS-mapping rules (1)
       CASE WHEN dialZonePlanCode
       THEN RDR_DIAL_ZONE_PLAN_CODE =
            dialZonePlanCode

    Final Output:
       CSV.Dial_Zone_Code =
       IfError(
           RDR_DIAL_ZONE_PLAN_CODE,
           blank
       )
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required value
    # ---------------------------------------------------
    dial_zone_plan_code = get_value(
        "dialZonePlanCode"
    )

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    # ---------------------------------------------------
    rdr_dial_zone_plan_code = ""

    if dial_zone_plan_code != "":
        rdr_dial_zone_plan_code = (
            dial_zone_plan_code
        )

    # ---------------------------------------------------
    # 2. Null Checks
    # ---------------------------------------------------
    if (
        not is_set(rdr_dial_zone_plan_code)
        or rdr_dial_zone_plan_code == ""
        or rdr_dial_zone_plan_code is None
    ):
        rdr_dial_zone_plan_code = ""

    # ---------------------------------------------------
    # 3. OCS-mapping rules (1)
    #
    # Highest precedence because it appears last
    # in XML flow.
    # ---------------------------------------------------
    if dial_zone_plan_code != "":
        rdr_dial_zone_plan_code = (
            dial_zone_plan_code
        )

    return rdr_dial_zone_plan_code


def derive_rdr_dialled_digits(
    out_row,
    parsed
):
    """
    Derives RDR_DIALLED_DIGITS

    XML Flow:

    1. OCS-mapping rules
       CASE WHEN calledPartyAddress
       THEN RDR_DIALLED_DIGITS =
            calledPartyAddress

    2. OCS-mapping rules
       CASE WHEN recipientAddress
       THEN RDR_DIALLED_DIGITS =
            recipientAddress

    3. OCS-mapping rules
       CASE WHEN multipleRecipientAddress
       THEN RDR_DIALLED_DIGITS =
            multipleRecipientAddress

    4. logs and init
       SET RDR_DIALLED_DIGITS = ''

    5. OCS-mapping rules (1)
       CASE WHEN calledPartyAddress
       THEN RDR_DIALLED_DIGITS =
            calledPartyAddress

    6. OCS-mapping rules (1)
       CASE WHEN recipientAddress
       THEN RDR_DIALLED_DIGITS =
            recipientAddress

    7. OCS-mapping rules (1)
       CASE WHEN multipleRecipientAddress
       THEN RDR_DIALLED_DIGITS =
            multipleRecipientAddress

    Final Output:
       CSV.Dialled_Digits =
       IfError(
           RDR_DIALLED_DIGITS,
           blank
       )
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    called_party_address = get_value(
        "calledPartyAddress"
    )

    recipient_address = get_value(
        "recipientAddress"
    )

    multiple_recipient_address = get_value(
        "multipleRecipientAddress"
    )

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    # ---------------------------------------------------
    rdr_dialled_digits = ""

    if called_party_address != "":
        rdr_dialled_digits = (
            called_party_address
        )

    # ---------------------------------------------------
    # 2. OCS-mapping rules
    # ---------------------------------------------------
    if recipient_address != "":
        rdr_dialled_digits = (
            recipient_address
        )

    # ---------------------------------------------------
    # 3. OCS-mapping rules
    # ---------------------------------------------------
    if multiple_recipient_address != "":
        rdr_dialled_digits = (
            multiple_recipient_address
        )

    # ---------------------------------------------------
    # 4. logs and init
    #
    # Resets previous value because this
    # occurs later in XML flow.
    # ---------------------------------------------------
    rdr_dialled_digits = ""

    # ---------------------------------------------------
    # 5. OCS-mapping rules (1)
    # ---------------------------------------------------
    if called_party_address != "":
        rdr_dialled_digits = (
            called_party_address
        )

    # ---------------------------------------------------
    # 6. OCS-mapping rules (1)
    # ---------------------------------------------------
    if recipient_address != "":
        rdr_dialled_digits = (
            recipient_address
        )

    # ---------------------------------------------------
    # 7. OCS-mapping rules (1)
    #
    # Highest precedence because it appears
    # last in XML flow.
    # ---------------------------------------------------
    if multiple_recipient_address != "":
        rdr_dialled_digits = (
            multiple_recipient_address
        )

    return rdr_dialled_digits



def derive_rdr_diameter_session_id_identity_part(
    out_row,
    parsed
):
    """
    Derives RDR_DIAMETER_SESSION_ID_IDENTITY_PART

    XML Flow:

    1. OCS-mapping rules
       CASE WHEN sessionId
       THEN RDR_DIAMETER_SESSION_ID_IDENTITY_PART =
            sessionId

    2. logs and init
       SET RDR_DIAMETER_SESSION_ID_IDENTITY_PART = ''

    3. Logic
       IF DIM_EVENT_TYPE_ID = 'SMSMT'
       THEN RDR_DIAMETER_SESSION_ID_IDENTITY_PART =
            Trim(
                RDR_DIAMETER_SESSION_ID_IDENTITY_PART,
                ' '
            )

    4. mapping rules (1)
       CASE WHEN sessionId
       THEN RDR_DIAMETER_SESSION_ID_IDENTITY_PART =
            sessionId

    5. OCS-mapping rules (1)
       CASE WHEN sessionId
       THEN RDR_DIAMETER_SESSION_ID_IDENTITY_PART =
            sessionId

    Final Output:
       CSV.Diameter_Session_ID =
       IfError(
           RDR_DIAMETER_SESSION_ID_IDENTITY_PART,
           blank
       )
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    session_id = get_value(
        "sessionId"
    )

    dim_event_type_id = get_value(
        "DIM_EVENT_TYPE_ID"
    )

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    # ---------------------------------------------------
    rdr_diameter_session_id_identity_part = ""

    if session_id != "":
        rdr_diameter_session_id_identity_part = (
            session_id
        )

    # ---------------------------------------------------
    # 2. logs and init
    #
    # Resets previous value because it appears
    # later in XML flow.
    # ---------------------------------------------------
    rdr_diameter_session_id_identity_part = ""

    # ---------------------------------------------------
    # 3. Logic
    # ---------------------------------------------------
    if dim_event_type_id == "SMSMT":
        rdr_diameter_session_id_identity_part = (
            str(
                rdr_diameter_session_id_identity_part
            ).strip()
        )

    # ---------------------------------------------------
    # 4. mapping rules (1)
    # ---------------------------------------------------
    if session_id != "":
        rdr_diameter_session_id_identity_part = (
            session_id
        )

    # ---------------------------------------------------
    # 5. OCS-mapping rules (1)
    #
    # Highest precedence because it appears
    # last in XML flow.
    # ---------------------------------------------------
    if session_id != "":
        rdr_diameter_session_id_identity_part = (
            session_id
        )

    return rdr_diameter_session_id_identity_part



def derive_rdr_enhanced_call_reference(
    out_row,
    parsed
):
    """
    Derives RDR_ENHANCED_CALL_REFERENCE

    XML Flow:

    1. OCS-mapping rules
       CASE WHEN enhancedLocationInfo
       THEN RDR_ENHANCED_CALL_REFERENCE =
            enhancedLocationInfo

    2. OCS-mapping rules
       CASE WHEN messageID
       THEN RDR_ENHANCED_CALL_REFERENCE =
            messageID

    3. logs and init
       SET RDR_ENHANCED_CALL_REFERENCE = ''

    4. Logic
       IF DIM_EVENT_TYPE_ID = 'SMSMT'
       THEN RDR_ENHANCED_CALL_REFERENCE =
            Trim(
                RDR_ENHANCED_CALL_REFERENCE,
                ' '
            )

    5. mapping rules (1)
       CASE WHEN enhancedLocationInfo
       THEN RDR_ENHANCED_CALL_REFERENCE =
            enhancedLocationInfo

    6. OCS-mapping rules (1)
       CASE WHEN enhancedLocationInfo
       THEN RDR_ENHANCED_CALL_REFERENCE =
            enhancedLocationInfo

    7. OCS-mapping rules (1)
       CASE WHEN messageID
       THEN RDR_ENHANCED_CALL_REFERENCE =
            messageID

    Final Output:
       CSV.Enhanced_Call_Ref =
       IfError(
           RDR_ENHANCED_CALL_REFERENCE,
           blank
       )
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    enhanced_location_info = get_value(
        "enhancedLocationInfo"
    )

    message_id = get_value(
        "messageID"
    )

    dim_event_type_id = get_value(
        "DIM_EVENT_TYPE_ID"
    )

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    # ---------------------------------------------------
    rdr_enhanced_call_reference = ""

    if enhanced_location_info != "":
        rdr_enhanced_call_reference = (
            enhanced_location_info
        )

    # ---------------------------------------------------
    # 2. OCS-mapping rules
    #
    # messageID overrides enhancedLocationInfo
    # because it appears later in XML flow.
    # ---------------------------------------------------
    if message_id != "":
        rdr_enhanced_call_reference = (
            message_id
        )

    # ---------------------------------------------------
    # 3. logs and init
    #
    # Resets previous value because it appears
    # later in XML flow.
    # ---------------------------------------------------
    rdr_enhanced_call_reference = ""

    # ---------------------------------------------------
    # 4. Logic
    # ---------------------------------------------------
    if dim_event_type_id == "SMSMT":
        rdr_enhanced_call_reference = (
            str(
                rdr_enhanced_call_reference
            ).strip()
        )

    # ---------------------------------------------------
    # 5. mapping rules (1)
    # ---------------------------------------------------
    if enhanced_location_info != "":
        rdr_enhanced_call_reference = (
            enhanced_location_info
        )

    # ---------------------------------------------------
    # 6. OCS-mapping rules (1)
    # ---------------------------------------------------
    if enhanced_location_info != "":
        rdr_enhanced_call_reference = (
            enhanced_location_info
        )

    # ---------------------------------------------------
    # 7. OCS-mapping rules (1)
    #
    # Highest precedence because it appears last
    # in XML flow.
    # ---------------------------------------------------
    if message_id != "":
        rdr_enhanced_call_reference = (
            message_id
        )

    return rdr_enhanced_call_reference


def derive_rdr_enhanced_merchant_id(
    out_row,
    parsed
):
    """
    Derives RDR_ENHANCED_MERCHANT_ID

    XML Flow:

    1. OCS-mapping rules
       CASE WHEN enhancedMerchantId
       THEN RDR_ENHANCED_MERCHANT_ID =
            enhancedMerchantId

    2. OCS-mapping rules
       CASE WHEN enhancedMerchantId
       THEN RDR_ENHANCED_MERCHANT_ID =
            enhancedMerchantId

    3. logs and init
       SET RDR_ENHANCED_MERCHANT_ID = ''

    4. Logic
       IF DIM_EVENT_TYPE_ID = 'SMSMT'
       THEN RDR_ENHANCED_MERCHANT_ID =
            Trim(
                RDR_ENHANCED_MERCHANT_ID,
                ' '
            )

    5. OCS-mapping rules (1)
       CASE WHEN enhancedMerchantId
       THEN RDR_ENHANCED_MERCHANT_ID =
            enhancedMerchantId

    6. OCS-mapping rules (1)
       CASE WHEN enhancedMerchantId
       THEN RDR_ENHANCED_MERCHANT_ID =
            enhancedMerchantId

    Final Output:
       CSV.Enhanced_Merchant_ID =
       IfError(
           RDR_ENHANCED_MERCHANT_ID,
           blank
       )
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    enhanced_merchant_id = get_value(
        "enhancedMerchantId"
    )

    dim_event_type_id = get_value(
        "DIM_EVENT_TYPE_ID"
    )

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    # ---------------------------------------------------
    rdr_enhanced_merchant_id = ""

    if enhanced_merchant_id != "":
        rdr_enhanced_merchant_id = (
            enhanced_merchant_id
        )

    # ---------------------------------------------------
    # 2. OCS-mapping rules
    # ---------------------------------------------------
    if enhanced_merchant_id != "":
        rdr_enhanced_merchant_id = (
            enhanced_merchant_id
        )

    # ---------------------------------------------------
    # 3. logs and init
    #
    # Reset because it appears later
    # in XML flow.
    # ---------------------------------------------------
    rdr_enhanced_merchant_id = ""

    # ---------------------------------------------------
    # 4. Logic
    # ---------------------------------------------------
    if dim_event_type_id == "SMSMT":
        rdr_enhanced_merchant_id = (
            str(
                rdr_enhanced_merchant_id
            ).strip()
        )

    # ---------------------------------------------------
    # 5. OCS-mapping rules (1)
    # ---------------------------------------------------
    if enhanced_merchant_id != "":
        rdr_enhanced_merchant_id = (
            enhanced_merchant_id
        )

    # ---------------------------------------------------
    # 6. OCS-mapping rules (1)
    #
    # Highest precedence because it appears
    # last in XML flow.
    # ---------------------------------------------------
    if enhanced_merchant_id != "":
        rdr_enhanced_merchant_id = (
            enhanced_merchant_id
        )

    return rdr_enhanced_merchant_id


def derive_rdr_enhanced_requesting_system(
    out_row,
    parsed
):
    """
    Derives RDR_ENHANCED_REQUESTING_SYSTEM

    XML Flow:

    1. OCS-mapping rules
       CASE WHEN enhancedRequestingSystem
       THEN RDR_ENHANCED_REQUESTING_SYSTEM =
            enhancedRequestingSystem

    2. OCS-mapping rules
       IF RDR_EVENT_LABEL = '164'
       THEN RDR_ENHANCED_REQUESTING_SYSTEM = ''

    3. logs and init
       SET RDR_ENHANCED_REQUESTING_SYSTEM = ''

    4. Logic
       IF DIM_EVENT_TYPE_ID = 'SMSMT'
       THEN RDR_ENHANCED_REQUESTING_SYSTEM =
            Trim(
                RDR_ENHANCED_REQUESTING_SYSTEM,
                ' '
            )

    5. OCS-mapping rules (1)
       CASE WHEN enhancedRequestingSystem
       THEN RDR_ENHANCED_REQUESTING_SYSTEM =
            enhancedRequestingSystem

    6. OCS-mapping rules (1)
       IF RDR_EVENT_LABEL = '164'
       THEN RDR_ENHANCED_REQUESTING_SYSTEM = ''

    Final Output:
       CSV.Enhanced_Req_System =
       IfError(
           RDR_ENHANCED_REQUESTING_SYSTEM,
           blank
       )
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    enhanced_requesting_system = get_value(
        "enhancedRequestingSystem"
    )

    rdr_event_label = get_value(
        "RDR_EVENT_LABEL"
    )

    dim_event_type_id = get_value(
        "DIM_EVENT_TYPE_ID"
    )

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    # ---------------------------------------------------
    rdr_enhanced_requesting_system = ""

    if enhanced_requesting_system != "":
        rdr_enhanced_requesting_system = (
            enhanced_requesting_system
        )

    # ---------------------------------------------------
    # 2. OCS-mapping rules
    # ---------------------------------------------------
    if rdr_event_label == "164":
        rdr_enhanced_requesting_system = ""

    # ---------------------------------------------------
    # 3. logs and init
    #
    # Resets previous value because it appears
    # later in XML flow.
    # ---------------------------------------------------
    rdr_enhanced_requesting_system = ""

    # ---------------------------------------------------
    # 4. Logic
    # ---------------------------------------------------
    if dim_event_type_id == "SMSMT":
        rdr_enhanced_requesting_system = (
            str(
                rdr_enhanced_requesting_system
            ).strip()
        )

    # ---------------------------------------------------
    # 5. OCS-mapping rules (1)
    # ---------------------------------------------------
    if enhanced_requesting_system != "":
        rdr_enhanced_requesting_system = (
            enhanced_requesting_system
        )

    # ---------------------------------------------------
    # 6. OCS-mapping rules (1)
    #
    # Highest precedence because it appears last
    # in XML flow.
    # ---------------------------------------------------
    if rdr_event_label == "164":
        rdr_enhanced_requesting_system = ""

    return rdr_enhanced_requesting_system



def derive_rdr_extended_day_of_week_code(
    out_row,
    parsed
):
    """
    Derives RDR_EXTENDED_DAY_OF_WEEK_CODE

    XML Flow:

    1. OCS-mapping rules
       CASE WHEN dayOfWeek
       THEN RDR_EXTENDED_DAY_OF_WEEK_CODE =
            dayOfWeek

    2. OCS-mapping rules (1)
       CASE WHEN dayOfWeek
       THEN RDR_EXTENDED_DAY_OF_WEEK_CODE =
            dayOfWeek

    Final Output:
       CSV.Extended_Week_Day =
       IfError(
           RDR_EXTENDED_DAY_OF_WEEK_CODE,
           blank
       )
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required value
    # ---------------------------------------------------
    day_of_week = get_value(
        "dayOfWeek"
    )

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    # ---------------------------------------------------
    rdr_extended_day_of_week_code = ""

    if day_of_week != "":
        rdr_extended_day_of_week_code = (
            day_of_week
        )

    # ---------------------------------------------------
    # 2. OCS-mapping rules (1)
    #
    # Same rule appears again.
    # Highest precedence because it appears
    # last in XML flow.
    # ---------------------------------------------------
    if day_of_week != "":
        rdr_extended_day_of_week_code = (
            day_of_week
        )

    return rdr_extended_day_of_week_code


def derive_rdr_generation_timestamp_timezone(out_row, parsed):

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    rdr_call_start_time = get_value("RDR_CALL_START_TIME")
    tmp_m_aux_date = get_value("TMP_M_AUX_DATE")
    time_zone_id = get_value("timeZoneId")

    if time_zone_id:
        rdr_generation_timestamp_timezone = time_zone_id

    if not rdr_call_start_time:
        rdr_generation_timestamp_timezone = "26"
    elif not tmp_m_aux_date:
        rdr_generation_timestamp_timezone = "26"


    return rdr_generation_timestamp_timezone



def derive_rdr_initial_tariff_rate(
    out_row,
    parsed
):
   
    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required value
    # ---------------------------------------------------
    rate_id = get_value(
        "rateId"
    )

   
    if rate_id != "":
        rdr_initial_tariff_rate = (
            rate_id
        )

   
    return rdr_initial_tariff_rate



def derive_rdr_n_free_bytes(
    out_row,
    parsed
):
    """
    Derives RDR_N_FREE_BYTES

    XML Flow:

    1. OCS-mapping rules
       CASE WHEN bucketCommitedUnits
       THEN RDR_N_FREE_BYTES =
            RDR_BUCKET_COMMITED_UNITS_count
            + RDR_N_FREE_BYTES

    2. logs and init
       SET RDR_N_FREE_BYTES = ''

    3. LIFE-mapping rules
       CASE WHEN bucketCommitedUnits
       THEN RDR_N_FREE_BYTES =
            RDR_BUCKET_COMMITED_UNITS_count
            + RDR_N_FREE_BYTES

    4. PROV-mapping rules
       CASE WHEN bucketCommitedUnits
       THEN RDR_N_FREE_BYTES =
            RDR_BUCKET_COMMITED_UNITS_count
            + RDR_TOTAL_USED_FREE_UNITS

    5. OCS-mapping rules (1)
       CASE WHEN bucketCommitedUnits
       THEN RDR_N_FREE_BYTES =
            RDR_BUCKET_COMMITED_UNITS_count
            + RDR_N_FREE_BYTES

    6. PROV-mapping rules (1)
       CASE WHEN bucketCommitedUnits
       THEN RDR_N_FREE_BYTES =
            RDR_BUCKET_COMMITED_UNITS_count
            + RDR_TOTAL_USED_FREE_UNITS

    7. PROV-mapping rules (2)
       CASE WHEN bucketCommitedUnits
       THEN RDR_N_FREE_BYTES =
            RDR_BUCKET_COMMITED_UNITS_count
            + RDR_TOTAL_USED_FREE_UNITS

    Final Output:
       CSV.Free_Bytes =
       IfError(
           RDR_N_FREE_BYTES,
           blank
       )
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    def to_int_safe(value):
        try:
            value = "" if value is None else str(value).strip()
            if value == "":
                return 0
            return int(float(value))
        except Exception:
            return 0

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    bucket_commited_units = get_value(
        "bucketCommitedUnits"
    )

    rdr_bucket_commited_units_count = to_int_safe(
        get_value(
            "RDR_BUCKET_COMMITED_UNITS_count"
        )
    )

    rdr_total_used_free_units = to_int_safe(
        get_value(
            "RDR_TOTAL_USED_FREE_UNITS"
        )
    )

    # ---------------------------------------------------
    # 1. OCS-mapping rules
    # ---------------------------------------------------
    rdr_n_free_bytes = ''

    if bucket_commited_units != "":
        rdr_n_free_bytes = (
            rdr_bucket_commited_units_count
            + rdr_n_free_bytes
        )

    # ---------------------------------------------------
    # 2. logs and init
    #
    # Resets previous value because it appears
    # later in XML flow.
    # ---------------------------------------------------
    rdr_n_free_bytes = ''

    # ---------------------------------------------------
    # 3. LIFE-mapping rules
    # ---------------------------------------------------
    if bucket_commited_units != "":
        rdr_n_free_bytes = (
            rdr_bucket_commited_units_count
            + rdr_n_free_bytes
        )

    # ---------------------------------------------------
    # 4. PROV-mapping rules
    # ---------------------------------------------------
    if bucket_commited_units != "":
        rdr_n_free_bytes = (
            rdr_bucket_commited_units_count
            + rdr_total_used_free_units
        )

    # ---------------------------------------------------
    # 5. OCS-mapping rules (1)
    # ---------------------------------------------------
    if bucket_commited_units != "":
        rdr_n_free_bytes = (
            rdr_bucket_commited_units_count
            + rdr_n_free_bytes
        )

    # ---------------------------------------------------
    # 6. PROV-mapping rules (1)
    # ---------------------------------------------------
    if bucket_commited_units != "":
        rdr_n_free_bytes = (
            rdr_bucket_commited_units_count
            + rdr_total_used_free_units
        )

    # ---------------------------------------------------
    # 7. PROV-mapping rules (2)
    #
    # Highest precedence because it appears last
    # in XML flow.
    # ---------------------------------------------------
    if bucket_commited_units != "":
        rdr_n_free_bytes = (
            rdr_bucket_commited_units_count
            + rdr_total_used_free_units
        )

    return str(rdr_n_free_bytes)


def derive_rdr_origin_host(
    out_row,
    parsed
):
   
    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    origin_host = get_value(
        "originHost"
    )

    dim_event_type_id = get_value(
        "DIM_EVENT_TYPE_ID"
    )


    if origin_host != "":
        rdr_origin_host = (
            origin_host
        )

    if dim_event_type_id == "SMSMT":
        rdr_origin_host = (
            str(
                rdr_origin_host
            ).strip()
        )

    return rdr_origin_host

def derive_rdr_original_dialed_digits(
    out_row,
    parsed
):

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    enhanced_requesting_system = get_value(
        "enhancedRequestingSystem"
    )

    dim_event_type_id = get_value(
        "DIM_EVENT_TYPE_ID"
    )


    if enhanced_requesting_system != "":
        rdr_original_dialed_digits = (
            enhanced_requesting_system
        )

    if dim_event_type_id == "SMSMT":
        rdr_original_dialed_digits = (
            str(
                rdr_original_dialed_digits
            ).strip()
        )


    return rdr_original_dialed_digits



def derive_rdr_originating_zone_code(
    out_row,
    parsed
):

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required value
    # ---------------------------------------------------
    originating_zone_code = get_value(
        "originatingZoneCode"
    )


    if originating_zone_code != "":
        rdr_originating_zone_code = (
            originating_zone_code
        )

    return rdr_originating_zone_code


def derive_rdr_secondary_party_mvno_code(out_row, parsed):

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    # ---------------------------------------------------
    # Required value
    # ---------------------------------------------------
    enhanced_usage_type = get_value(
        "enhancedUsageType"
    )

    if enhanced_usage_type != "":
        rdr_secondary_party_mvno_code = (
            enhanced_usage_type
        )

    return rdr_secondary_party_mvno_code



def derive_rdr_second_tariff_rate(out_row, parsed):

    bucket_value = parsed.get("secondaryRateId_bucket", "")
    account_value = parsed.get("secondaryRateId", "")

    if bucket_value:
        return str(bucket_value).strip()

    if account_value:
        return str(account_value).strip()

    return ""



def derive_rdr_tariff_plan_cosp_ama_code(out_row, parsed):

    calling_party_address = (
        parsed.get("callingPartyAddress", "")
    )

    tariff_ama_code = (
        parsed.get("tariffAMACode", "")
    )

    if calling_party_address:
        return str(calling_party_address).strip()

    if tariff_ama_code:
        return str(tariff_ama_code).strip()

    return ""


def derive_rdr_total_used_free_units(out_row, parsed):

    try:
        bucket_kind = str(
            out_row.get(
                "RDR_BUCKET_KIND_OF_UNIT_count",
                ""
            )
        ).strip().upper()

        committed_units = float(
            out_row.get(
                "RDR_BUCKET_COMMITED_UNITS_count",
                0
            ) or 0
        )

        if bucket_kind == "MONEY":
            return committed_units * 5

        return 0

    except Exception:
        return 0



def derive_rdr_total_used_free_seconds(out_row, parsed):

    try:
        bucket_kind = str(
            out_row.get(
                "RDR_BUCKET_KIND_OF_UNIT_count",
                ""
            )
        ).strip().upper()

        committed_units = float(
            out_row.get(
                "RDR_BUCKET_COMMITED_UNITS_count",
                0
            ) or 0
        )

        if bucket_kind == "TIME":
            return committed_units * 5

        return 0

    except Exception:
        return 0



def derive_rdr_total_used_free_bytes(out_row, parsed):
    """
    Final XML result:
    committed_units * 5 when unit type = VOLUME
    """

    try:
        bucket_kind = str(
            out_row.get(
                "RDR_BUCKET_KIND_OF_UNIT_count",
                ""
            )
        ).strip().upper()

        committed_units = float(
            out_row.get(
                "RDR_BUCKET_COMMITED_UNITS_count",
                0
            ) or 0
        )

        if bucket_kind == "VOLUME":
            return committed_units * 5

        return 0

    except Exception:
        return 0


def derive_rdr_total_used_free_items(out_row, parsed):
    """
    Final XML result:
    committed_units * 5 when unit type = UNIT
    """

    try:
        bucket_kind = str(
            out_row.get(
                "RDR_BUCKET_KIND_OF_UNIT_count",
                ""
            )
        ).strip().upper()

        committed_units = float(
            out_row.get(
                "RDR_BUCKET_COMMITED_UNITS_count",
                0
            ) or 0
        )

        if bucket_kind == "UNIT":
            return committed_units * 5

        return 0

    except Exception:
        return 0


from datetime import datetime

def derive_rdr_ama_validity_period(parsed):

    source_value = get_first_value(
        parsed,
        "sessionStartTime",
        "recordOpeningTime"
    )

    try:
        dt = datetime.strptime(
            str(source_value).strip(),
            "%d/%m/%Y %H:%M:%S"
        )

        return dt.strftime("%Y-%m-%d-%H:%M:%S")

    except Exception:
        return ""


def derive_rdr_feature_package_id(out_row, parsed):

    bundle_name_concat = str(
        parsed.get("bundle_name_concat", "")
    ).rstrip("|")

    rdr_event_label = str(
        out_row.get("RDR_EVENT_LABEL", "")
    ).strip()

    rdr_result = str(
        out_row.get("RDR_RESULT", "")
    ).strip().upper()

    rdr_invoked_method = str(
        out_row.get("RDR_INVOKED_METHOD", "")
    ).strip()

    rdr_invoked_by = str(
        out_row.get("RDR_INVOKED_BY", "")
    ).strip()

    rdr_period_life_cycle_state = str(
        out_row.get("RDR_PERIOD_LIFE_CYCLE_STATE", "")
    ).strip()

    # Rule 1 & 4 - OCS
    if (
        out_row.get("RDR_PRE_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT")
        and out_row.get("RDR_TOTAL_LOAN_REMAINING_DEBT_AFTER")
    ):
        return bundle_name_concat

    # Rule 2 - LIFE
    if (
        rdr_event_label == "235"
        and rdr_result == "SUCCESS"
    ):
        return bundle_name_concat

    # Rule 3 - PROV
    sms_condition = (
        (
            out_row.get("RDR_OLD_SMS_P_BAR") is not None
            and str(out_row.get("RDR_SMS_P_BAR", "")).upper() == "FALSE"
        )
        or
        (
            out_row.get("RDR_OLD_SMS_A_BAR") is not None
            and str(out_row.get("RDR_SMS_A_BAR", "")).upper() == "FALSE"
        )
    )

    if (
        rdr_event_label == "300"
        and rdr_result == "SUCCESS"
        and (
            rdr_invoked_method == "update_device"
            or rdr_invoked_by == "update_device"
        )
        and sms_condition
    ):
        return bundle_name_concat

    # Rule 5 & 6 - PROV
    if (
        rdr_event_label == "139"
        and rdr_invoked_method == "addSubscription"
        and rdr_result == "SUCCESS"
        and rdr_period_life_cycle_state == "Inactive"
    ):
        return bundle_name_concat

    return ""


def derive_rdr_enhanced_reference(out_row, parsed):

    enhanced_reference = parsed.get("enhancedReference")

    if str(out_row.get("RDR_EVENT_LABEL", "")) == "143":
        if enhanced_reference not in (None, ""):
            return enhanced_reference
        return out_row.get("RDR_DIALLED_DIGITS")

    return enhanced_reference
    

def derive_rdr_promotion_tariff_plan_start_time(parsed):
    
    
    # Rule 1,2,3
    subscription_start_datetime = get_first_value(
        parsed,
        "subscriptionStartDateTime"
    )

    if subscription_start_datetime != "":
        rdr_promotion_tariff_plan_start_time = (
            subscription_start_datetime
        )

    subscription_input_date = get_first_value(
        parsed,
        "SubscriptionInputDate"
    )

    start_time = get_first_value(
        parsed,
        "STARTTIME"
    )

    activation_time = get_first_value(
        parsed,
        "activationTime"
    )

    if activation_time != "":
        rdr_promotion_tariff_plan_start_time = activation_time

    if start_time != "":
        rdr_promotion_tariff_plan_start_time = start_time

    if subscription_start_datetime != "":
        rdr_promotion_tariff_plan_start_time = (
            subscription_start_datetime
        )

    return rdr_promotion_tariff_plan_start_time


def derive_rdr_promotion_tariff_plan_end_time(parsed):

    subscription_end_datetime = get_first_value(
        parsed,
        "subscriptionEndDateTime"
    )

    end_time = get_first_value(
        parsed,
        "ENDTIME"
    )

    if subscription_end_datetime != "":
        rdr_promotion_tariff_plan_end_time = (
            subscription_end_datetime
        )

    if end_time != "":
        rdr_promotion_tariff_plan_end_time = end_time

    if subscription_end_datetime != "":
        rdr_promotion_tariff_plan_end_time = (
            subscription_end_datetime
        )


    return rdr_promotion_tariff_plan_end_time


def derive_dim_service_type_id(out_row, parsed):

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()


    dim_call_type_id = get_value("DIM_CALL_TYPE_ID")
    rdr_event_label = get_value("RDR_EVENT_LABEL")

    dim_topup_implementation_source_value = get_value(
        "DIM_TOPUP_IMPLEMENTATION_SOURCE_VALUE"
    )
    dim_topup_business_source_value = get_value(
        "DIM_TOPUP_BUSINESS_SOURCE_VALUE"
    )
    dim_topup_payment_method_value = get_value(
        "DIM_TOPUP_PAYMENT_METHOD_VALUE"
    )
    dim_topup_reason_code_value = get_value(
        "DIM_TOPUP_REASON_CODE_VALUE"
    )

    result = get_value("result")

    # Rule 2
    if dim_call_type_id == "VIDEO":
        dim_service_type_id = "VOICE"

    # Rules 3-6
    if rdr_event_label == "23":
        dim_service_type_id = "ACT_INS_CRED_FROZEN"

    if rdr_event_label == "193":
        dim_service_type_id = "OVERDRAFT_OPTLN"

    if rdr_event_label == "179":
        dim_service_type_id = "OVERDRAFT_RETURN_CREDIT"

    if rdr_event_label == "194":
        dim_service_type_id = "OVERDRAFT_OVERDRAWN"

    # Rule 7
    if dim_topup_implementation_source_value == "OSM":
        dim_service_type_id = "SIEBEL"

    # Rule 8
    if dim_topup_business_source_value == "VOXI":
        dim_service_type_id = "WEB"

    # Rule 9
    if (
        dim_topup_business_source_value == "IVR"
        and dim_topup_payment_method_value == "EVOUCHER"
    ):
        dim_service_type_id = "IVR"

    # Rule 10
    if (
        dim_topup_business_source_value in ("CCENTRE", "RETAIL")
        and dim_topup_payment_method_value == "EVOUCHER"
    ):
        dim_service_type_id = "SIEBEL"

    # Rule 11
    if (
        dim_topup_business_source_value == "APP"
        and dim_topup_payment_method_value == "EVOUCHER"
    ):
        dim_service_type_id = "VF"

    # Rule 12
    if (
        dim_topup_business_source_value == "WEB"
        and dim_topup_payment_method_value == "EVOUCHER"
    ):
        dim_service_type_id = "WEB"

    # Rule 13
    if (
        dim_topup_payment_method_value == "NONE"
        and dim_topup_business_source_value == "ERIF"
    ):
        dim_service_type_id = "ERIF"

    # Rule 14
    if (
        dim_topup_business_source_value in ("CCENTRE", "RETAIL")
        and dim_topup_reason_code_value in (
            "CHARGE_DISPUTE",
            "SERVICE_ISSUE",
            "TOPUP_ISSUE"
        )
    ):
        dim_service_type_id = "SIEBEL"

    # Rule 15
    if dim_topup_business_source_value == "CORTEXAUTOMATOR":
        dim_service_type_id = "VLTS"

    # Rule 16
    if dim_topup_business_source_value == "PONTIS":
        dim_service_type_id = "PONTIS"

    # Rule 17
    if "VESTA" in dim_topup_payment_method_value.upper():
        dim_service_type_id = "VESTA"

    # Rule 18
    if dim_topup_business_source_value == "IVR":
        dim_service_type_id = "IVR"

    # Rule 19
    if dim_topup_business_source_value == "PONTIS":
        dim_service_type_id = "PONTIS"

    # Rule 20
    if dim_topup_business_source_value in ("CCENTRE", "RETAIL"):
        dim_service_type_id = "SIEBEL"

    # Rule 21
    if dim_topup_business_source_value == "EPAY":
        dim_service_type_id = "SOP"

    # Rule 22
    if dim_topup_implementation_source_value == "VESTA":
        dim_service_type_id = "VESTA"

    # Rule 23
    if dim_topup_business_source_value == "APP":
        dim_service_type_id = "VF"

    # Rule 24
    if dim_topup_business_source_value == "WEB":
        dim_service_type_id = "WEB"

    # Rule 25 (appears later, overrides Rule 24)
    if dim_topup_business_source_value == "WEB":
        dim_service_type_id = "STATUS_CHANGE"

    
    
    
    return dim_service_type_id


def derive_dim_call_type_id(out_row, parsed):
    """
    Derives DIM_CALL_TYPE_ID
    XML sequence preserved exactly.
    """

    def get_value(key):
        value = out_row.get(key, "")
        if value is None or str(value).strip() == "":
            value = parsed.get(key, "")
        return "" if value is None else str(value).strip()

    dim_call_type_id = ""

    rdr_event_label = get_value("RDR_EVENT_LABEL")
    rdr_event_result = get_value("RDR_EVENT_RESULT")
    rdr_bearer_capability_code = get_value("RDR_BEARER_CAPABILITY_CODE")

    rdr_post_event_sim_state_code = get_value(
        "RDR_POST_EVENT_SIM_STATE_CODE"
    )
    rdr_pre_event_sim_state_code = get_value(
        "RDR_PRE_EVENT_SIM_STATE_CODE"
    )

    rdr_pre_post_paid_call = get_value(
        "RDR_PRE_POST_PAID_CALL"
    )

    rdr_subscription_charge = get_value(
        "RDR_SUBSCRIPTION_CHARGE"
    )

    rdr_pre_event_emergency_topup_state = get_value(
        "RDR_PRE_EVENT_EMERGENCY_TOPUP_STATE"
    )

    mes_charged_amount = get_value("MES_CHARGED_AMOUNT")

    expired_bal_diff = get_value("EXPIRED_BAL_DIFF")

    result = get_value("RESULT")

    # Rule 3
    if (
        rdr_event_label == "170"
        and rdr_event_result == "1"
        and rdr_bearer_capability_code == "audio"
    ):
        dim_call_type_id = "VOICE"

    # Rule 4
    if (
        rdr_event_label == "170"
        and rdr_event_result == "1"
        and rdr_bearer_capability_code.strip() == "video"
    ):
        dim_call_type_id = "VIDEO"

    # Rule 5
    if (
        rdr_event_label in ("25", "26")
        and rdr_event_result == "1"
    ):
        dim_call_type_id = "SMS"

    # Rule 6
    if (
        rdr_event_label in ("143", "144", "145")
        and rdr_event_result == "1"
    ):
        dim_call_type_id = "MMS"

    # Rule 7
    if (
        rdr_event_label == "46"
        and rdr_event_result == "1"
    ):
        dim_call_type_id = "GPRS"

    # Rule 8
    if (
        rdr_event_label == "164"
        and rdr_event_result == "1"
    ):
        dim_call_type_id = "CONTENT"

    # Rule 9
    if (
        rdr_event_label == "164"
        and rdr_event_result == "181"
    ):
        dim_call_type_id = "CONTENT-RETRY"

    # Rule 10
    if (
        rdr_event_label == "164"
        and rdr_event_result == "156"
    ):
        dim_call_type_id = "CONTENT-REJECT"

    # Rule 11
    if (
        rdr_event_label == "1"
        and rdr_event_result == "1"
    ):
        dim_call_type_id = "VOICE"

    # Rule 12
    if (
        rdr_event_label == "1"
        and rdr_event_result == "13"
    ):
        dim_call_type_id = "VOICE"

    # Rule 13
    if (
        rdr_event_label == "13"
        and rdr_event_result == "1"
        and rdr_post_event_sim_state_code == "2"
        and rdr_pre_event_sim_state_code == "1"
    ):
        dim_call_type_id = "ACTIVATION"

    # Rule 14
    if (
        rdr_event_label == "133"
        and rdr_event_result == "1"
        and rdr_pre_post_paid_call == "3"
        and rdr_subscription_charge != "0"
    ):
        dim_call_type_id = "BUNDLE_RENEWAL"

    # Rule 15
    if (
        rdr_event_label == "133"
        and rdr_event_result == "1"
        and rdr_pre_post_paid_call == "3"
        and rdr_subscription_charge == "0"
    ):
        dim_call_type_id = "BUNDLE_RENEWAL_ZERO"

    # Rule 16
    if (
        rdr_event_label == "137"
        and rdr_event_result == "1"
        and rdr_pre_post_paid_call == "3"
        and rdr_subscription_charge == "0"
    ):
        dim_call_type_id = "BUNDLE_REMOVAL"

    # Rule 17
    if rdr_event_label == "46":
        dim_call_type_id = "GPRS"

    # Rule 18
    if (
        rdr_event_label == "182"
        and rdr_event_result == "1"
    ):
        dim_call_type_id = "DRF"

    # Rule 19
    if (
        rdr_event_label == "4"
        and rdr_event_result == "1"
    ):
        dim_call_type_id = "TOPUP"

    # Rule 20
    if (
        rdr_event_label == "4"
        and rdr_event_result == "19"
    ):
        dim_call_type_id = "_UN"

    # Rule 21 (duplicate rule preserved)
    if (
        rdr_event_label == "4"
        and rdr_event_result == "19"
    ):
        dim_call_type_id = "_UN"

    # Rule 22
    dim_call_type_id = str(dim_call_type_id).strip()

    # Rule 23
    if (
        rdr_event_result == "1"
        and rdr_pre_event_emergency_topup_state in ("0", "1", "3")
    ):
        dim_call_type_id = "Expired_Airtime_Confiscation"

    # Rule 24
    if (
        rdr_event_result == "1"
        and rdr_pre_event_emergency_topup_state == "2"
    ):
        dim_call_type_id = "Expired_Airtime_Write_Off"

    # Rule 25
    try:
        if (
            float(mes_charged_amount or 0) > 12000
            and rdr_event_label == "46"
        ):
            dim_call_type_id = "GPRS-14K"
    except Exception:
        pass

    # Rule 26
    try:
        if float(expired_bal_diff or 0) < 0:
            dim_call_type_id = "Expired_Airtime_Write_Off"
    except Exception:
        pass

    # Rule 27 (appears later and overrides Rule 26)
    try:
        if float(expired_bal_diff or 0) < 0:
            dim_call_type_id = "Expired_Airtime_Confiscation"
    except Exception:
        pass


    return dim_call_type_id


from decimal import Decimal, InvalidOperation


from decimal import Decimal, InvalidOperation


def derive_rdr_event_label(out_row, parsed):

    def get_value(*keys):
        """
        Read from out_row first, then parsed.
        Return a safe stripped string.
        """
        for key in keys:
            value = out_row.get(key)

            if value is None or str(value).strip() == "":
                value = parsed.get(key)

            if value is not None and str(value).strip() != "":
                return str(value).strip()

        return ""

    def to_decimal(value):
        try:
            value = "" if value is None else str(value).strip()

            if value == "":
                return None

            return Decimal(value)

        except (InvalidOperation, ValueError, TypeError):
            return None

    # ---------------------------------------------------
    # Required values
    # ---------------------------------------------------
    FINAL_RECORD_TYPE = get_value(
        "FINAL_RECORD_TYPE"
    )

    rdr_record_event_type = get_value(
        "RDR_RECORD_EVENT_TYPE",
        "recordEventType"
    )

    rdr_sub_record_event_type = get_value(
        "RDR_SUB_RECORD_EVENT_TYPE",
        "subRecordEventType"
    )

    rdr_charging_type = get_value(
        "RDR_CHARGING_TYPE",
        "chargingType"
    )

    rdr_result = get_value(
        "RDR_RESULT",
        "result",
        "resultText"
    )

    rdr_recharge_amount = get_value(
        "RDR_RECHARGE_AMOUNT",
        "rechargeAmount"
    )

    rdr_account_balance_after = get_value(
        "RDR_ACCOUNT_BALANCE_AFTER",
        "accountBalanceAfter"
    )

    rdr_account_balance_before = get_value(
        "RDR_ACCOUNT_BALANCE_BEFORE",
        "accountBalanceBefore"
    )

    rdr_invoked_method = get_value(
        "RDR_INVOKED_METHOD",
        "invokedMethod"
    )

    rdr_invoked_by = get_value(
        "RDR_INVOKED_BY",
        "invokedBy"
    )

    rdr_triggered_entity_type = get_value(
        "RDR_TRIGGERED_ENTITY_TYPE",
        "triggeredEntityType"
    )

    rdr_reason = get_value(
        "RDR_REASON",
        "reason"
    )

    rdr_transition_name = get_value(
        "RDR_TRANSITION_NAME",
        "transitionName"
    )

    rdr_transition_end_state = get_value(
        "RDR_TRANSITION_END_STATE",
        "transitionEndState"
    )

    rdr_custom_data_name = get_value(
        "RDR_CUSTOM_DATA_NAME",
        "customDataName"
    )

    rdr_custom_data_value = get_value(
        "RDR_CUSTOM_DATA_VALUE",
        "customDataValue"
    )

    rdr_queue_id = get_value(
        "RDR_QUEUE_ID",
        "queueId"
    )

    rdr_class_of_service_code = get_value(
        "RDR_CLASS_OF_SERVICE_CODE",
        "classOfServiceCode"
    )

    rdr_old_loan_eligibility = get_value(
        "RDR_OLD_LOAN_ELIGIBILITY",
        "oldLoanEligibility"
    )

    rdr_old_day_of_month = get_value(
        "RDR_OLD_DAYOFMONTH",
        "oldDayOfMonth"
    )

    rdr_day_of_month = get_value(
        "RDR_DAYOFMONTH",
        "dayOfMonth"
    )

    rdr_old_sms_p_bar = get_value(
        "RDR_OLD_SMS_P_BAR",
        "RDR_OLD_SMS_P_BAR",
        "old_SMS_P_BAR"
    )

    rdr_sms_p_bar = get_value(
        "RDR_SMS_P_BAR",
        "SMS_P_BAR"
    ).upper()

    rdr_old_sms_a_bar = get_value(
        "RDR_OLD_SMS_A_BAR",
        "RDR_OLD_SMS_A_BAR",
        "old_SMS_A_BAR"
    )

    rdr_sms_a_bar = get_value(
        "RDR_SMS_A_BAR",
        "SMS_A_BAR"
    ).upper()

    # ---------------------------------------------------
    # Repeated OCS block
    #
    # Important:
    # Rule 1 is IF.
    # Rules 2 onward are inside its ELSE block.
    # ---------------------------------------------------
    def apply_ocs_rules(event_label, include_offline_rule=False):

        if FINAL_RECORD_TYPE != "OCSChargingRecord":
            return event_label

        # Rule 1 / 37
        if (
            rdr_record_event_type in ("SMS", "GySessionAudit")
            and rdr_sub_record_event_type == "SMS_MO"
        ):
            event_label = "25"

        else:
            # Rule 2 / 38
            if (
                rdr_record_event_type in ("SMS", "GySessionAudit")
                and rdr_sub_record_event_type == "SMS_MT"
            ):
                event_label = "26"

            # Rule 3 / 39
            if (
                rdr_record_event_type in ("PS", "GySessionAudit")
                and rdr_sub_record_event_type == "PS"
            ):
                event_label = "46"

            # Rule 4 / 40
            if (
                rdr_record_event_type in ("MMS", "GySessionAudit")
                and rdr_sub_record_event_type == "MMS_MO"
            ):
                event_label = "143"

            # Rule 5 / 41
            if rdr_record_event_type == "MMS_MR":
                event_label = "145"

            # Rule 6 / 42
            if (
                rdr_record_event_type in ("SMS", "GySessionAudit")
                and rdr_sub_record_event_type == "ECUR"
            ):
                event_label = "164"

            # Rule 7 / 43
            if (
                rdr_record_event_type in ("IMS", "GySessionAudit")
                and rdr_sub_record_event_type
                in ("IMS_MOC", "IMS_MTC", "IMS_FWD")
            ):
                event_label = "170"

            # Rule 8 exists only in first OCS block
            if (
                include_offline_rule
                and rdr_charging_type == "OFFLINE_CHARGING"
            ):
                event_label = "1"

        return event_label

    # ---------------------------------------------------
    # Repeated provisioning block
    # ---------------------------------------------------
    def apply_provisioning_rules(event_label):

        if FINAL_RECORD_TYPE != "PROVISIONING_RECORD":
            return event_label

        # addSubscription without queue ID
        if (
            rdr_invoked_method == "addSubscription"
            and not is_set(rdr_queue_id)
        ):
            event_label = "139"

        # loan opt-in / opt-out
        if rdr_invoked_method in (
            "loan_opt_in|loan_opt_out",
            "loan_opt_in",
            "loan_opt_out"
        ):
            event_label = "193"

        # update_account with old loan eligibility
        if (
            rdr_invoked_method == "update_account"
            and is_set(rdr_old_loan_eligibility)
        ):
            event_label = "193"

        # update_account with old and new day of month
        if (
            rdr_invoked_method == "update_account"
            and is_set(rdr_old_day_of_month)
            and is_set(rdr_day_of_month)
        ):
            event_label = "250"

        # update bucket instance
        if rdr_invoked_method == "update_bucketInstance":
            event_label = "81"

        # addSubscription with queue ID
        if (
            rdr_invoked_method == "addSubscription"
            and is_set(rdr_queue_id)
        ):
            event_label = "233"

        # update_device: SMS unbar
        sms_p_bar_false = (
            rdr_old_sms_p_bar != "_UN"
            and rdr_sms_p_bar == "FALSE"
        )

        sms_a_bar_false = (
            rdr_old_sms_a_bar != "_UN"
            and rdr_sms_a_bar == "FALSE"
        )

        if (
            rdr_invoked_method == "update_device"
            and (
                sms_p_bar_false
                or sms_a_bar_false
            )
        ):
            event_label = "300"

        # update_device: SMS bar
        sms_p_bar_true = (
            rdr_old_sms_p_bar != "_UN"
            and rdr_sms_p_bar == "TRUE"
        )

        sms_a_bar_true = (
            rdr_old_sms_a_bar != "_UN"
            and rdr_sms_a_bar == "TRUE"
        )

        if (
            rdr_invoked_method == "update_device"
            and (
                sms_p_bar_true
                or sms_a_bar_true
            )
        ):
            event_label = "301"

        return event_label

    # ===================================================
    # Rules 1-8: First OCS block
    # ===================================================
    rdr_event_label = apply_ocs_rules(
        "",
        include_offline_rule=True
    )

    # ===================================================
    # Rule 9: logs and init
    #
    # This resets Rules 1-8 exactly as XML sequence.
    # ===================================================
    rdr_event_label = "_UN"

    # ===================================================
    # Rules 10-12: Recharge mapping
    # ===================================================
    recharge_amount = to_decimal(rdr_recharge_amount)
    balance_after = to_decimal(rdr_account_balance_after)
    balance_before = to_decimal(rdr_account_balance_before)

    # Rule 10
    if (
        FINAL_RECORD_TYPE == "RechargeRecord"
        and rdr_result.upper() == "SUCCESS"
        and recharge_amount is not None
        and balance_after is not None
        and balance_before is not None
        and recharge_amount != balance_after - balance_before
    ):
        rdr_event_label = "179"

    # Rule 11
    if (
        FINAL_RECORD_TYPE == "RechargeRecord"
        and rdr_invoked_method == "adjustBalance"
    ):
        rdr_event_label = "4"

    # Rule 12
    # This appears later and overrides Rules 10 and 11.
    if FINAL_RECORD_TYPE == "RechargeRecord":
        rdr_event_label = "4"

    # ===================================================
    # Rules 13-16: General mapping
    # ===================================================

    # Rule 13
    if (
        FINAL_RECORD_TYPE == "OverDrawn"
        and rdr_invoked_by == "Loan_Used"
    ):
        rdr_event_label = "194"

    # Rule 14
    if FINAL_RECORD_TYPE == "NotificationEvent":
        rdr_event_label = "268"

    # Rule 15
    if (
        FINAL_RECORD_TYPE == "ThresholdCrossed"
        and rdr_invoked_method == "ThresholdPercent100"
    ):
        rdr_event_label = "257"

    # Rule 16
    # Same condition appears later, so final value is 256.
    if (
        FINAL_RECORD_TYPE == "ThresholdCrossed"
        and rdr_invoked_method == "ThresholdPercent100"
    ):
        rdr_event_label = "256"

    # ===================================================
    # Rules 17-28: LIFE mapping
    # ===================================================

    # Rule 17
    if (
        FINAL_RECORD_TYPE == "LIFECYCLE_RECORD"
        and rdr_invoked_by == "AddEDRAction"
        and rdr_triggered_entity_type == "Account"
    ):
        rdr_event_label = "13"

    # Rule 18
    if (
        FINAL_RECORD_TYPE == "LIFECYCLE_RECORD"
        and rdr_invoked_by == "AddEDRAction"
        and rdr_reason == "Bucket exhausted"
    ):
        rdr_event_label = "130"

    # Rule 19
    if (
        FINAL_RECORD_TYPE == "LIFECYCLE_RECORD"
        and rdr_invoked_by == "AUDIT"
        and rdr_triggered_entity_type == "Subscription"
        and rdr_transition_name == "SubscriptionDeleted"
        and rdr_custom_data_name == "bundleRemovalReason"
        and rdr_custom_data_value == "Bundle Expired"
        and is_set(rdr_queue_id)
    ):
        rdr_event_label = "235"

    # Rule 20
    if (
        FINAL_RECORD_TYPE == "LIFECYCLE_RECORD"
        and rdr_invoked_by == "AUDIT"
        and rdr_triggered_entity_type == "Subscription"
        and rdr_transition_name == "SubscriptionDeleted"
    ):
        rdr_event_label = "137"

    # Rule 21
    if (
        FINAL_RECORD_TYPE == "LIFECYCLE_RECORD"
        and rdr_invoked_by == "AUDIT"
        and rdr_triggered_entity_type == "Subscription"
        and rdr_transition_name == "SubscriptionDeleted"
        and is_set(rdr_queue_id)
    ):
        rdr_event_label = "234"

    # Rule 22
    if (
        FINAL_RECORD_TYPE == "LIFECYCLE_RECORD"
        and rdr_invoked_by == "AUDIT"
        and rdr_triggered_entity_type == "Subscription"
        and rdr_transition_name == "SubscriptionDeleted"
        and rdr_custom_data_name == "bundleRemovalReason"
        and rdr_custom_data_value == "Bundle Expired"
    ):
        rdr_event_label = "131"

    # Rule 23
    if (
        FINAL_RECORD_TYPE == "LIFECYCLE_RECORD"
        and rdr_invoked_by == "RenewSubscriptionAction"
        and rdr_triggered_entity_type in ("Subscription", "Account")
    ):
        rdr_event_label = "133"

    # Rule 24
    if (
        FINAL_RECORD_TYPE == "LIFECYCLE_RECORD"
        and rdr_invoked_by == "AddEDRAction"
        and rdr_reason == "Suspended at renewal"
    ):
        rdr_event_label = "133"

    # Rule 25
    if (
        FINAL_RECORD_TYPE == "LIFECYCLE_RECORD"
        and rdr_invoked_by == "AddEDRAction"
        and rdr_transition_end_state == "Active_No_Renewal"
    ):
        rdr_event_label = "134"

    # Rule 26
    if (
        FINAL_RECORD_TYPE == "LIFECYCLE_RECORD"
        and rdr_invoked_method == "addSubscription"
        and not is_set(rdr_queue_id)
    ):
        rdr_event_label = "139"

    # Rule 27
    if (
        FINAL_RECORD_TYPE == "LIFECYCLE_RECORD"
        and rdr_invoked_by == "ChargeFeeAction"
        and rdr_transition_name == "activateBOU"
    ):
        rdr_event_label = "182"

    # Rule 28
    if (
        FINAL_RECORD_TYPE == "LIFECYCLE_RECORD"
        and rdr_invoked_by in (
            "ResetLoanAction",
            "ResetAccountAction"
        )
        and rdr_class_of_service_code in (
            "9",
            "10",
            "34",
            "35"
        )
    ):
        rdr_event_label = "195"

    # ===================================================
    # Rules 29-36: First provisioning block
    # ===================================================
    rdr_event_label = apply_provisioning_rules(
        rdr_event_label
    )

    # ===================================================
    # Rules 37-43: Repeated OCS block
    # No offline charging rule in this block.
    # ===================================================
    rdr_event_label = apply_ocs_rules(
        rdr_event_label,
        include_offline_rule=False
    )

    # ===================================================
    # Rules 44-51: Second provisioning block
    # ===================================================
    rdr_event_label = apply_provisioning_rules(
        rdr_event_label
    )

        # ===================================================
    # Rules 52-59: Third provisioning block
    # ===================================================
    rdr_event_label = apply_provisioning_rules(
        rdr_event_label
    )

    # ===================================================
    # Final output operator:
    # CSV.Event_Label = IfError(RDR_EVENT_LABEL, blank)
    # ===================================================
    return str(
        "" if rdr_event_label is None else rdr_event_label
    ).strip()


def derive_dim_event_type_id(out_row):
    
    dim_event_type_id = out_row.get("DIM_EVENT_TYPE_ID", "")

    # ---------------------------------------------------
    # Rules 2-5: IMS Voice / Video mapping
    # ---------------------------------------------------

    # Rule 2
    if (
        out_row.get("RDR_CALL_DIRECTION") == "IMS_MOC"
        and out_row.get("RDR_BEARER_CAPABILITY_CODE") == "audio"
    ):
        dim_event_type_id = "MOC"

    # Rule 3
    if (
        out_row.get("RDR_CALL_DIRECTION") == "IMS_MOC"
        and out_row.get("RDR_BEARER_CAPABILITY_CODE") == "video"
    ):
        dim_event_type_id = "VOC"

    # Rule 4
    if (
        out_row.get("RDR_CALL_DIRECTION") == "IMS_MTC"
        and out_row.get("RDR_BEARER_CAPABILITY_CODE") == "audio"
    ):
        dim_event_type_id = "MTC"

    # Rule 5
    if (
        out_row.get("RDR_CALL_DIRECTION") == "IMS_MTC"
        and out_row.get("RDR_BEARER_CAPABILITY_CODE") == "video"
    ):
        dim_event_type_id = "VIC"

    # ---------------------------------------------------
    # Rules 6-10: SMS and MMS mapping
    # ---------------------------------------------------

    # Rule 6
    if (
        out_row.get("RDR_EVENT_LABEL") == "25"
        and out_row.get("RDR_EVENT_RESULT") == "1"
    ):
        dim_event_type_id = "SMSMO"

    # Rule 7
    if (
        out_row.get("RDR_EVENT_LABEL") == "26"
        and out_row.get("RDR_EVENT_RESULT") == "1"
    ):
        dim_event_type_id = "SMSMT"

    # Rule 8
    if (
        out_row.get("RDR_EVENT_LABEL") == "143"
        and out_row.get("RDR_EVENT_RESULT") == "1"
    ):
        dim_event_type_id = "MMSMO"

    # Rule 9
    if (
        out_row.get("RDR_EVENT_LABEL") == "144"
        and out_row.get("RDR_EVENT_RESULT") == "1"
    ):
        dim_event_type_id = "MMSMT"

    # Rule 10
    if (
        out_row.get("RDR_EVENT_LABEL") == "145"
        and out_row.get("RDR_EVENT_RESULT") == "1"
    ):
        dim_event_type_id = "MMSMT_MR"

    # ---------------------------------------------------
    # Rules 11-12: Voice mapping
    # ---------------------------------------------------

    # Rule 11
    if (
        out_row.get("RDR_EVENT_LABEL") == "1"
        and out_row.get("RDR_EVENT_RESULT") == "1"
    ):
        dim_event_type_id = "MOC"

    # Rule 12
    if (
        out_row.get("RDR_EVENT_LABEL") == "1"
        and out_row.get("RDR_EVENT_RESULT") == "13"
    ):
        dim_event_type_id = "MOC"

    # ---------------------------------------------------
    # Rules 13-17: Data mapping
    # ---------------------------------------------------

    # Rule 13
    if (
        out_row.get("RDR_EVENT_LABEL") == "46"
        and out_row.get("RDR_EVENT_RESULT") == "138"
    ):
        dim_event_type_id = "DATASESSION"

    # Rule 14
    if (
        out_row.get("RDR_EVENT_LABEL") == "46"
        and out_row.get("RDR_EVENT_RESULT") == "1"
    ):
        dim_event_type_id = "DATARECORDS"

    # Rule 15
    if (
        out_row.get("RDR_EVENT_LABEL") == "46"
        and out_row.get("RDR_EVENT_RESULT") == "59"
    ):
        dim_event_type_id = "DATA_PARTIAL"

    # Rule 16
    if (
        out_row.get("RDR_EVENT_LABEL") == "46"
        and out_row.get("RDR_EVENT_RESULT") == "67"
    ):
        dim_event_type_id = "DATA_FINAL"

    # Rule 17
    if (
        out_row.get("RDR_EVENT_LABEL") == "46"
        and out_row.get("RDR_EVENT_RESULT") == "19"
    ):
        dim_event_type_id = "DATA_ERROR_19"

    # ---------------------------------------------------
    # Rules 21-23
    # ---------------------------------------------------

    # Rule 21
    if (
        out_row.get("RDR_EVENT_LABEL") == "179"
        and out_row.get("RDR_EVENT_RESULT") == "1"
    ):
        dim_event_type_id = "IOU_CHARGE"

    # Rule 22
    if (
        out_row.get("RDR_EVENT_LABEL") == "164"
        and out_row.get("RDR_EVENT_RESULT") == "1"
        and out_row.get("RDR_PRE_POST_PAID_CALL") == "3"
        and out_row.get("RDR_CALL_COST") == "0"
        and out_row.get("RDR_GROSS_CALL_COST") != "0"
    ):
        dim_event_type_id = "BALANCE_FAIL"

    # Rule 23
    if (
        out_row.get("RDR_EVENT_LABEL") == "182"
        and out_row.get("RDR_EVENT_RESULT") == "1"
    ):
        dim_event_type_id = "DRF"

    # ---------------------------------------------------
    # Rules 24-35: Top-up mappings
    # ---------------------------------------------------

    # Rule 24
    if out_row.get("DIM_TOPUP_IMPLEMENTATION_SOURCE_VALUE") == "OSM":
        dim_event_type_id = "ACTIVATION"

    # Rule 25
    if out_row.get("DIM_TOPUP_IMPLEMENTATION_SOURCE_VALUE") == "VOXI":
        dim_event_type_id = "CREDITCARD"

    # Rule 26
    if out_row.get("DIM_TOPUP_PAYMENT_METHOD_VALUE") == "EVOUCHER":
        dim_event_type_id = "E_VOUCHER"

    # Rule 27
    if out_row.get("DIM_TOPUP_PAYMENT_METHOD_VALUE") == "NONE":
        dim_event_type_id = "GOODWILL"

    # Rule 28
    if out_row.get("DIM_TOPUP_BUSINESS_SOURCE_VALUE") == "CORTEXAUTOMATOR":
        dim_event_type_id = "INTERNAL_CREDIT"

    # Rule 29
    if out_row.get("DIM_TOPUP_BUSINESS_SOURCE_VALUE") == "PONTIS":
        dim_event_type_id = "PROMO_RWD"

    vesta_payment_methods = (
        "PAYMENTPARTNERCARD_VESTA",
        "PAYMENTPARTNERPAYPAL_VESTA",
    )

    # Rule 30
    if (
        out_row.get("DIM_TOPUP_BUSINESS_SOURCE_VALUE") == "APP"
        and out_row.get("DIM_TOPUP_PAYMENT_METHOD_VALUE")
        in vesta_payment_methods
    ):
        dim_event_type_id = "VESTA_APP"

    # Rule 31
    if (
        out_row.get("DIM_TOPUP_BUSINESS_SOURCE_VALUE") == "CCENTRE"
        and out_row.get("DIM_TOPUP_PAYMENT_METHOD_VALUE")
        in vesta_payment_methods
    ):
        dim_event_type_id = "VESTA_CSA"

    # Rule 32
    if (
        out_row.get("DIM_TOPUP_BUSINESS_SOURCE_VALUE") == "IVR"
        and out_row.get("DIM_TOPUP_PAYMENT_METHOD_VALUE")
        in vesta_payment_methods
    ):
        dim_event_type_id = "VESTA_IVR"

    # Rule 33
    if out_row.get("DIM_TOPUP_BUSINESS_SOURCE_VALUE") == "VESTA":
        dim_event_type_id = "VESTA_RECR"

    # Rule 34
    if (
        out_row.get("DIM_TOPUP_BUSINESS_SOURCE_VALUE") == "SMS"
        and out_row.get("DIM_TOPUP_PAYMENT_METHOD_VALUE")
        in vesta_payment_methods
    ):
        dim_event_type_id = "VESTA_SMS"

    # Rule 35
    if (
        out_row.get("DIM_TOPUP_BUSINESS_SOURCE_VALUE") == "WEB"
        and out_row.get("DIM_TOPUP_PAYMENT_METHOD_VALUE")
        in vesta_payment_methods
    ):
        dim_event_type_id = "VESTA_WEB"

    # ---------------------------------------------------
    # Rules 36-37: Duplicate rule preserved
    # ---------------------------------------------------

    # Rule 36
    if (
        out_row.get("RDR_EVENT_LABEL") == "4"
        and out_row.get("RDR_EVENT_RESULT") == "19"
    ):
        dim_event_type_id = "_UN"

    # Rule 37
    if (
        out_row.get("RDR_EVENT_LABEL") == "4"
        and out_row.get("RDR_EVENT_RESULT") == "19"
    ):
        dim_event_type_id = "_UN"

    return dim_event_type_id

class transform_record(beam.DoFn):

    def setup(self):
          LookupManager.load_selected([
            "lk_VFUK_R_UC_MED_RT_SUBSCRIBERS",
            "lk_VFUK_R_UC_MED_RT_SUBSCRIBERS_S",
            "lk_VFUK_R_UC_MED_RT_SUBSCRIBERS_M",
            "lk_VFUK_C_UC_TOPUP_REASON_CODE",
            "lk_R_SIM_STATE_CODE"
    # #       "lk_VFUK_R_UC_APN_LIST",
    # #       "lk_VFUK_R_UC_XGSN_IP_ADDRESS",
    # #       "lk_VFUK_R_UC_MVNO_IMSI",
          ])

    def process(self, row):

        filename = row.get("filename", "")
        varname = row.get("varName", "")
        varvalue = row.get("varValue", "")

        record_properties = [x.strip() 
                            for x in row.get("recordProperty", "").split("|")
                            ]
        
        print(record_properties)

        parsed = split_ncc_record(varname, varvalue)
        print(parsed.keys())



        out_row = {}

        # ---------------------------------------------------
        # CORE 15 FIELDS
        # ---------------------------------------------------

        out_row["FINAL_RECORD_TYPE"] = row.get('recordType')

        start_time = (
            parsed.get("sessionStartTime")
            or parsed.get("timeStamp")
            or parsed.get("RecordTimestamp")
            or parsed.get("generationTimestamp", "")
            )

        out_row["STARTTIME"] = format_client_datetime(start_time)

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

        out_row["A_NUMBER"] = get_first_value(
            parsed,
            "accountID",
            "entityId"
            ""
        ) 

        if parsed.get("recordEventType", "") == "PS":
            out_row["CALL_TYPE"] = "GPRS"
        else:
            out_row["CALL_TYPE"] = ""


        if parsed.get("recordEventType", "") == "PS":
            out_row["EVENT_TYPE"] = "DATARECORDS"
            out_row["DIM_EVENT_TYPE_ID"] = "DATARECORDS"
        else:
            out_row["EVENT_TYPE"] = parsed.get("recordEventType", "")
            out_row["DIM_EVENT_TYPE_ID"] = parsed.get("recordEventType", "")





        # 31. RDR_CALLING_PARTY_ADDRESS
        # Mapping source: enhancedCallingParty / originatorAddress
        out_row["RDR_CALLING_PARTY_ADDRESS"] = get_first_value(
                    parsed,
                    "originatorAddress",
                    "enhancedCallingParty",
                    "RDR_CALLING_PARTY_ADDRESS"
                ).strip()

        out_row["RDR_ACCOUNT_ID"] = get_first_value(
                    parsed,
                    "accountID",
                    "entityId"
                    )

        # 30. RDR_CALLED_PARTY_ADDRESS
        # Mapping source: enhancedCalledParty / recipientAddress / multipleRecipientAddress
        out_row["RDR_CALLED_PARTY_ADDRESS"] = get_first_value(
                    parsed,
                    "multipleRecipientAddress",
                    "recipientAddress",
                    "enhancedCalledParty",
                    "RDR_CALLED_PARTY_ADDRESS"
                ).strip()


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

        print("this is call direction")
        print(out_row["RDR_CALL_DIRECTION"])


        #107. RDR_BEARER_CAPABILITY_CODE
        try:
            rdr_bearer_capability_code = (
            derive_rdr_bearer_capability_code(
            out_row,
            parsed
            )
            )

            out_row["RDR_BEARER_CAPABILITY_CODE"] = (
            rdr_bearer_capability_code
            )

            out_row["Bearer_Capability_Code"] = (
            rdr_bearer_capability_code
            )

        except Exception:
            out_row["RDR_BEARER_CAPABILITY_CODE"] = ""
            out_row["Bearer_Capability_Code"] = ""


        # B number
        if out_row.get("RDR_CALL_DIRECTION") == "SMS_MO":
            out_row["B_NUMBER"] = out_row.get("RDR_CALLED_PARTY_ADDRESS", "")
        else:
            out_row["B_NUMBER"] = out_row.get("RDR_DAILLED_DIGITS", "")

        #Subs_Type:
        account_type = parsed.get("accountType", "")


        if account_type == "POST_PAID":
            out_row["SUBS_TYPE"] = "VFUK-POS"
        elif account_type == "PRE_PAID":
            out_row["SUBS_TYPE"] = "VFUK-PRE"
        else:
            out_row["SUBS_TYPE"] = account_type

        #out_row["MES_CHARGED_AMOUNT"] = parsed.get("primaryCostCommitted","")

        out_row["PRODUCT"] = parsed.get(
            "chargingServiceName",
            ""
        )

        out_row["DIM_FILENAME"] = filename

        out_row["DIM_DATASOURCE"] = "M33.NCC"

        #120. RDR_ENHANCED_CALL_REFERENCE
        try:
            rdr_enhanced_call_reference = (
            derive_rdr_enhanced_call_reference(
            out_row,
            parsed
            )
            )
        
            out_row["RDR_ENHANCED_CALL_REFERENCE"] = (
            rdr_enhanced_call_reference
            )
        
            out_row["Enhanced_Call_Ref"] = (
            rdr_enhanced_call_reference
            )
        
        except Exception:
            out_row["RDR_ENHANCED_CALL_REFERENCE"] = ""
            out_row["Enhanced_Call_Ref"] = ""
        
        #Subs Loc
        enhanced_call_reference = str(out_row.get("RDR_ENHANCED_CALL_REFERENCE", "") or "")

        if (enhanced_call_reference.startswith("447785")
            or enhanced_call_reference.startswith("23415")):
            out_row["SUBS_LOC"] = "VFUK"
        else:
            out_row["SUBS_LOC"] = "ROAMER"

        

        #out_row["SUBS_LOC"] = "VFUK"

        out_row["DIM_NETWORK_OUT_ID"] = "_UN"

        

        # parsed.get(
        #     "accountID",
        #     ""
        # )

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

        out_row["RDR_RECORD_EVENT_TYPE"] = get_first_value(
                   parsed,
                   "recordEventType"
                )

        out_row["RDR_SUB_RECORD_EVENT_TYPE"] = get_first_value(
                   parsed,
                   "subRecordEventType"
                )



        # 19. RDR_EVENT_LABEL
        # First rule for PS/GPRS records.
        # if parsed.get("recordEventType", "") == "PS":
        #     out_row["RDR_EVENT_LABEL"] = "46"
        # else:
        #     out_row["RDR_EVENT_LABEL"] = ""

        # 20. RDR_EVENT_RESULT
        # Derived as per mapping sheet rules
        res1 = derive_rdr_event_result(parsed)
        print("this is event result")
        print(res1)

        out_row["RDR_EVENT_RESULT"] = res1

        #out_row["MES_CHARGED_AMOUNT"] = derive_mes_charged_amount(out_row, parsed)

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

       

        # 29. CHG_ID
        # Client reference expects literal \N for this field.
        out_row["CHG_ID"] = "\\N"

      

        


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


        #35 . Bundle Control
        rdr_pre_event_emergency_topup_loan_amount = str(parsed.get("RDR_PRE_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT", "")).strip()

        if rdr_pre_event_emergency_topup_loan_amount == "":
            account_id = str(parsed.get("accountID", "")).strip()

        out_row["BUNDLE_CONTROL"] = out_row.get("A_NUMBER")[9:12]
        #account_id[9:12]


        #36. RDR_BUNDLE_USAGE_INDICATION
        out_row["RDR_BUNDLE_USAGE_INDICATION"] = parsed.get("Bundle_Usage_Indication","")

        #37. RDR_MULTIPLE_AMA_SEQUENCE_NUMBER
        out_row["RDR_MULTIPLE_AMA_SEQUENCE_NUMBER"] = parsed.get("Multiple_AMA_Seq_Num","")

        #38.   SMSC_Address
        out_row["RDR_SMSC_ADDRESS"]                  = parsed.get("SMSC_Address","")

        #39.   Service_Type
        out_row["RDR_SERVICE_TYPE"]                  = parsed.get("Service_Type","")

        #40.   Orig_Call_Charge
        out_row["RDR_ORIGINAL_CALL_CHARGE"]          = parsed.get("Orig_Call_Charge","")

        #41.   Counter_Ind_Overflow
        out_row["RDR_COUNTER_INDICATOR_OVERFLOW"]    = parsed.get("Counter_Ind_Overflow","")

        #42.   Correlated_Charging
        out_row["RDR_CORRELATED_CHARGING"]           = parsed.get("Correlated_Charging","")

        #43.   Date_For_AMA
        out_row["RDR_DATE_FOR_AMA"]                  = parsed.get("Date_For_AMA","")

        #44.   Dialled_Digits_Overflow
        out_row["RDR_DIALLED_DIGITS_OVERFLOW"]       = parsed.get("Dialled_Digits_Overflow","")

        #45.   Diameter_Session_ID_High
        out_row["RDR_DIAMETER_SESSION_ID_HIGH"]      = parsed.get("Diameter_Session_ID_High","")

        #46.   Diameter_Session_ID_Low
        out_row["RDR_DIAMETER_SESSION_ID_LOW"]       = parsed.get("Diameter_Session_ID_Low","")

        #47.   Location_Info_Type
        out_row["RDR_LOCATION_INFORMATION_TYPE"]     = parsed.get("Location_Info_Type","")

        #48.   Seconds_Free
        out_row["RDR_N_SECONDS_FREE"]                = parsed.get("Seconds_Free","")

        #49.   Secondary_Free_Seconds
        out_row["RDR_SECONDARY_N_FREE_SECONDS"]      = parsed.get("Secondary_Free_Seconds","")

        #50.   Number_Of_Calls
        out_row["RDR_NUMBER_OF_CALLS_IN_PROGRESS"]   = parsed.get("Number_Of_Calls","")

        #51.   Closure_Status
        out_row["RDR_PDP_CLOSURE_STATUS"]            = parsed.get("Closure_Status","")

        #52.   Post_Call_CUC_Counter_1
        out_row["RDR_POST_CALL_CUC_COUNTER_1"]       = parsed.get("Post_Call_CUC_Counter_1","")

        #53.   Post_Call_CUC_Counter_2
        out_row["RDR_POST_CALL_CUC_COUNTER_2"]       = parsed.get("Post_Call_CUC_Counter_2","")

        #54.   Post_Call_CUC_Counter_3
        out_row["RDR_POST_CALL_CUC_COUNTER_3"]       = parsed.get("Post_Call_CUC_Counter_3","")

        #55.   Post_Call_CUC_Counter_4
        out_row["RDR_POST_CALL_CUC_COUNTER_4"]       = parsed.get("Post_Call_CUC_Counter_4","")

        #56.   Post_Call_CUC_Counter_5
        out_row["RDR_POST_CALL_CUC_COUNTER_5"]       = parsed.get("Post_Call_CUC_Counter_5","")

        #57.   Post_Call_CUC_Counter_6
        out_row["RDR_POST_CALL_CUC_COUNTER_6"]       = parsed.get("Post_Call_CUC_Counter_6","")

        #Post_Call_Bucket_Value_1
        out_row["RDR_POST_CALL_BUCKET_VALUE_1"]      = get_first_value(parsed,'bucketBalanceAfter')

        #58.   Post_Call_Bucket_Value_2
        out_row["RDR_POST_CALL_BUCKET_VALUE_2"]      = parsed.get("Post_Call_Bucket_Value_2","")

        #59.   Post_Call_Bucket_Value_3
        out_row["RDR_POST_CALL_BUCKET_VALUE_3"]      = parsed.get("Post_Call_Bucket_Value_3","")

        #60.   Post_Call_Bucket_Value_4
        out_row["RDR_POST_CALL_BUCKET_VALUE_4"]      = parsed.get("Post_Call_Bucket_Value_4","")

        #61.   Post_Call_Bucket_Value_5
        out_row["RDR_POST_CALL_BUCKET_VALUE_5"]      = parsed.get("Post_Call_Bucket_Value_5","")

        #62.   Post_Call_Bucket_Value_6
        out_row["RDR_POST_CALL_BUCKET_VALUE_6"]      = parsed.get("Post_Call_Bucket_Value_6","")

        #63.   Post_Call_Bucket_Value_7
        out_row["RDR_POST_CALL_BUCKET_VALUE_7"]      = parsed.get("Post_Call_Bucket_Value_7","")

        #64.   Post_Call_Bucket_Value_8
        out_row["RDR_POST_CALL_BUCKET_VALUE_8"]      = parsed.get("Post_Call_Bucket_Value_8","")

        #65.   Post_Call_Bucket_Value_9
        out_row["RDR_POST_CALL_BUCKET_VALUE_9"]      = parsed.get("Post_Call_Bucket_Value_9","")

        #66.   Post_Call_Bucket_Value_10
        out_row["RDR_POST_CALL_BUCKET_VALUE_10"]     = parsed.get("Post_Call_Bucket_Value_10","")
        

        #67.   Pre_Call_CUC_Counter_1
        out_row["RDR_PRE_CALL_CUC_COUNTER_1"]        = parsed.get("Pre_Call_CUC_Counter_1","")

        #68.   Pre_Call_CUC_Counter_2
        out_row["RDR_PRE_CALL_CUC_COUNTER_2"]        = parsed.get("Pre_Call_CUC_Counter_2","")

        #69.   Pre_Call_CUC_Counter_3
        out_row["RDR_PRE_CALL_CUC_COUNTER_3"]        = parsed.get("Pre_Call_CUC_Counter_3","")

        #70.   Pre_Call_CUC_Counter_4
        out_row["RDR_PRE_CALL_CUC_COUNTER_4"]        = parsed.get("Pre_Call_CUC_Counter_4","")

        #71.   Pre_Call_CUC_Counter_5
        out_row["RDR_PRE_CALL_CUC_COUNTER_5"]        = parsed.get("Pre_Call_CUC_Counter_5","")

        #72.   Pre_Call_CUC_Counter_6
        out_row["RDR_PRE_CALL_CUC_COUNTER_6"]        = parsed.get("Pre_Call_CUC_Counter_6","")

        #73.   Pre_Call_Bucket_Value_7
        out_row["RDR_PRE_CALL_BUCKET_VALUE_7"]       = parsed.get("Pre_Call_Bucket_Value_7","")

        #74.   Pre_Call_Bucket_Value_8
        out_row["RDR_PRE_CALL_BUCKET_VALUE_8"]       = parsed.get("Pre_Call_Bucket_Value_8","")

        #75.   Pre_Call_Bucket_Value_9
        out_row["RDR_PRE_CALL_BUCKET_VALUE_9"]       = parsed.get("Pre_Call_Bucket_Value_9","")

        #76.   Pre_Call_Bucket_Value_10
        out_row["RDR_PRE_CALL_BUCKET_VALUE_10"]      = parsed.get("Pre_Call_Bucket_Value_10","")

        #76.   Pre_Call_Bucket_Value_10
        out_row["RDR_PRE_CALL_BUCKET_VALUE_1"]      = get_first_value(
            parsed,
            'bucketBalanceBefore'
        )

        #77.   Usage_Based_Discount_AMA_Code
        out_row["RDR_USAGE_BASED_DISCOUNT_AMA_CODE"] = parsed.get("Usage_Based_Discount_AMA_Code","")


        #78. RDR_PRE_EVENT_PRIMARY_BALANCE
        # Final output operator:
        # CSV.Pre_Event_Primary_Balance = IfError(RDR_PRE_EVENT_PRIMARY_BALANCE, blank)
        try:
            rdr_pre_event_primary_balance = derive_rdr_pre_event_primary_balance(parsed)

            out_row["RDR_PRE_EVENT_PRIMARY_BALANCE"] = rdr_pre_event_primary_balance
            out_row["Pre_Event_Primary_Balance"] = rdr_pre_event_primary_balance

        except Exception:
            out_row["RDR_PRE_EVENT_PRIMARY_BALANCE"] = ""
            out_row["Pre_Event_Primary_Balance"] = ""


        #79 RDR_POST_EVENT_PRIMARY_BALANCE
        try:
            rdr_post_event_primary_balance = (
                derive_rdr_post_event_primary_balance(parsed)
            )

            out_row["RDR_POST_EVENT_PRIMARY_BALANCE"] = (
            rdr_post_event_primary_balance
            )

            out_row["Post_Event_Primary_Balance"] = (
                rdr_post_event_primary_balance
            )

        except Exception:
            out_row["RDR_POST_EVENT_PRIMARY_BALANCE"] = ""
            out_row["Post_Event_Primary_Balance"] = ""


        #80. RDR_PRE_EVENT_EMERGENCY_TOPUP_STATE
        try:
            rdr_pre_event_emergency_topup_state = (
                derive_rdr_pre_event_emergency_topup_state(parsed)
            )

            out_row["RDR_PRE_EVENT_EMERGENCY_TOPUP_STATE"] = (
                rdr_pre_event_emergency_topup_state
            )

            out_row["Pre_Event_Emergency_Topup_State"] = (
                rdr_pre_event_emergency_topup_state
            )

        except Exception:
            out_row["RDR_PRE_EVENT_EMERGENCY_TOPUP_STATE"] = ""
            out_row["Pre_Event_Emergency_Topup_State"] = ""

        
        #81 RDR_POST_EVENT_EMERGENCY_TOPUP_STATE

        rdr_post_event_emergency_topup_state = (
            derive_rdr_post_event_emergency_topup_state(parsed)
        )

        out_row["RDR_POST_EVENT_EMERGENCY_TOPUP_STATE"] = (
            rdr_post_event_emergency_topup_state
        )

        out_row["Post_Event_Emergency_Topup_State"] = (
            rdr_post_event_emergency_topup_state
        )


        #82. RDR_PRE_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT

        try:
            rdr_pre_event_emergency_topup_loan_amount = (
            derive_rdr_pre_event_emergency_topup_loan_amount(parsed)
            )

            out_row["RDR_PRE_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT"] = (
            rdr_pre_event_emergency_topup_loan_amount
            )

            out_row["Pre_Event_Emergency_Topup_Loan"] = (
            rdr_pre_event_emergency_topup_loan_amount
            )

        except Exception:
            out_row["RDR_PRE_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT"] = ""
            out_row["Pre_Event_Emergency_Topup_Loan"] = ""



        #83. RDR_POST_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT

        try:
            rdr_post_event_emergency_topup_loan_amount = (
                derive_rdr_post_event_emergency_topup_loan_amount(parsed)
            )

            out_row["RDR_POST_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT"] = (
            rdr_post_event_emergency_topup_loan_amount
            )

            out_row["Post_Event_Emergency_Topup_Loan"] = (
            rdr_post_event_emergency_topup_loan_amount
            )

        except Exception:
            out_row["RDR_POST_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT"] = ""
            out_row["Post_Event_Emergency_Topup_Loan"] = ""


        #84. RDR_PRE_EVENT_SIM_STATE_CODE
        try:
            rdr_pre_event_sim_state_code = (
            derive_rdr_pre_event_sim_state_code(parsed)
            )

            out_row["RDR_PRE_EVENT_SIM_STATE_CODE"] = (
            rdr_pre_event_sim_state_code
            )

            out_row["Pre_Event_Sim_State_Code"] = (
            rdr_pre_event_sim_state_code
            )

        except Exception:
            out_row["RDR_PRE_EVENT_SIM_STATE_CODE"] = ""
            out_row["Pre_Event_Sim_State_Code"] = ""



        #85. RDR_POST_EVENT_SIM_STATE_CODE

        try:
            #sim_State_code = get_first_value(parsed,"Account_PLC")


            rdr_post_event_sim_state_code = (
            derive_rdr_post_event_sim_state_code(parsed)
            )

            out_row["RDR_POST_EVENT_SIM_STATE_CODE"] = rdr_post_event_sim_state_code

            out_row["Post_Event_Sim_State_Code"] = rdr_post_event_sim_state_code

        except Exception:
            out_row["RDR_POST_EVENT_SIM_STATE_CODE"] = ""
            out_row["Post_Event_Sim_State_Code"] = ""


        #86. RDR_DISCOUNT_IDS

        try:
            rdr_discount_ids = derive_rdr_discount_ids(out_row,parsed)
            out_row["RDR_DISCOUNT_IDS"] = rdr_discount_ids
            out_row["Discount_ID"] = rdr_discount_ids

        except Exception:
            out_row["RDR_DISCOUNT_IDS"] = ""
            out_row["Discount_ID"] = ""


        #87. RDR_SERVICE_SPECIFIC_DATA_2
        try:
            bucket_name = get_first_value(
                parsed,
                "bucketName",
                #"messageContent"
                )

            counter_name = get_first_value(
                parsed,
                "counterName"
                )

            # Concatenate bucketName and counterName if both are present
            # Otherwise take whichever one is available
            rdr_service_specific_data_2 = "".join(
                value for value in [bucket_name, counter_name] if value
                )

            out_row["RDR_SERVICE_SPECIFIC_DATA_2"] = rdr_service_specific_data_2
            out_row["Service_Specific_Data_2"] = rdr_service_specific_data_2


        except Exception:
            out_row["RDR_SERVICE_SPECIFIC_DATA_2"] = ""
            out_row["Service_Specific_Data_2"] = ""


        #88. RDR_SERVICE_SPECIFIC_DATA_3

        try:
            bucket_bal_before = get_first_value(
                parsed,
                'bucketBalanceBefore'
            )

            counter_bal_before = get_first_value(
                parsed,
                'counterValueBefore'
            )

            rdr_service_specific_data_3 = "".join(
                            value for value in [bucket_bal_before, counter_bal_before] if value
                            )

            out_row["RDR_SERVICE_SPECIFIC_DATA_3"] = rdr_service_specific_data_3

            out_row["Service_Specific_Data_3"] = rdr_service_specific_data_3

        except Exception:
            out_row["RDR_SERVICE_SPECIFIC_DATA_3"] = ""
            out_row["Service_Specific_Data_3"] = ""


        #89. RDR_SERVICE_SPECIFIC_DATA_4

        try:
            bucket_bal_after = get_first_value(
                parsed,
                'bucketBalanceAfter'
            )
            
            counter_bal_after = get_first_value(
                parsed,
                'counterValueAfter'
            )
            
            rdr_service_specific_data_4 = "".join(
                value for value in [bucket_bal_after, counter_bal_after] if value
            )
            

            out_row["RDR_SERVICE_SPECIFIC_DATA_4"] = rdr_service_specific_data_4

            out_row["Service_Specific_Data_4"] = rdr_service_specific_data_4

        except Exception:
            out_row["RDR_SERVICE_SPECIFIC_DATA_4"] = ""
            out_row["Service_Specific_Data_4"] = ""


        #90. RDR_PS_TRAFFIC_RULEBASE_ID
        try:
            rdr_ps_traffic_rulebase_id = (
                derive_rdr_ps_traffic_rulebase_id(out_row, parsed)
            )

            out_row["RDR_PS_TRAFFIC_RULEBASE_ID"] = (
                rdr_ps_traffic_rulebase_id
            )

            out_row["Traffic_Rulebase"] = (
                rdr_ps_traffic_rulebase_id
            )

        except Exception:
            out_row["RDR_PS_TRAFFIC_RULEBASE_ID"] = ""
            out_row["Traffic_Rulebase"] = ""



        #91. MES_SEQ_NUM
        try:
            mes_seq_num = derive_mes_seq_num(
                out_row,
                parsed
            )

            out_row["MES_SEQ_NUM"] = mes_seq_num
            out_row["Seq_Num"] = mes_seq_num

        except Exception:
            out_row["MES_SEQ_NUM"] = ""
            out_row["Seq_Num"] = ""


         # EVENT LABEL
        # 19. RDR_EVENT_LABEL
        try:
            rdr_event_label = derive_rdr_event_label(
                out_row,
                parsed
            )

            out_row["RDR_EVENT_LABEL"] = rdr_event_label
            out_row["Event_Label"] = rdr_event_label

        except Exception:
            out_row["RDR_EVENT_LABEL"] = ""
            out_row["Event_Label"] = ""


        #DIM_CALL_TYPE
        try:
            dim_call_type_id = derive_dim_call_type_id(
                out_row,
                parsed
                )

            out_row["DIM_CALL_TYPE_ID"] = dim_call_type_id
            out_row["CALL_TYPE"] = dim_call_type_id

        except Exception:
            out_row["DIM_CALL_TYPE_ID"] = ""
            out_row["CALL_TYPE"] = ""

       

        # RDR_DESTINATION_ZONE_CODE
        try:
            destination_zone_code = get_first_value(parsed,"destinationZoneCode")
            
            rdr_event_label = out_row.get("RDR_EVENT_LABEL")
            
            if destination_zone_code != "":
                rdr_destination_zone_code = destination_zone_code
            elif rdr_event_label == "26":
                rdr_destination_zone_code = "MT_CALL"

            out_row["RDR_DESTINATION_ZONE_CODE"] = rdr_destination_zone_code

            out_row["Destination_Zone_Code"] = rdr_destination_zone_code

        except Exception:
            out_row["RDR_DESTINATION_ZONE_CODE"] = ""
            out_row["Destination_Zone_Code"] = ""



        #92. DIM_FILTER_CODE_ID
        try:
            dim_filter_code_id = derive_dim_filter_code_id(
                out_row,
                parsed
            )

            out_row["DIM_FILTER_CODE_ID"] = (
                dim_filter_code_id
            )

            out_row["Filter_Code"] = (
                dim_filter_code_id
            )

        except Exception:
            out_row["DIM_FILTER_CODE_ID"] = ""
            out_row["Filter_Code"] = ""



        #93. RDR_ROUNDED_CALL_DURATION
        try:
            rdr_rounded_call_duration = (
                derive_rdr_rounded_call_duration(
                    out_row,
                    parsed
                )
            )

            out_row["RDR_ROUNDED_CALL_DURATION"] = (
                rdr_rounded_call_duration
            )

            out_row["Rounded_Duration"] = (
                rdr_rounded_call_duration
            )

        except Exception:
            out_row["RDR_ROUNDED_CALL_DURATION"] = ""
            out_row["Rounded_Duration"] = ""


        #94. RDR_REFERENCE_DATA_1
        try:
            rdr_reference_data_1 = derive_rdr_reference_data_1(out_row,parsed)

            out_row["RDR_REFERENCE_DATA_1"] = (rdr_reference_data_1)

            out_row["Reference_Data_1"] = (rdr_reference_data_1)

        except Exception:
            out_row["RDR_REFERENCE_DATA_1"] = ""
            out_row["Reference_Data_1"] = ""


        #95. RDR_REFERENCE_DATA_2
        try:
            rdr_reference_data_2 = derive_rdr_reference_data_2(
            out_row,
            parsed
            )

            out_row["RDR_REFERENCE_DATA_2"] = (
            rdr_reference_data_2
            )

            out_row["Reference_Data_2"] = (
                rdr_reference_data_2
            )

        except Exception:
            out_row["RDR_REFERENCE_DATA_2"] = ""
            out_row["Reference_Data_2"] = ""


        #96. RDR_REFERENCE_DATA_3
        try:
            rdr_reference_data_3 = derive_rdr_reference_data_3(out_row,parsed)

            out_row["RDR_REFERENCE_DATA_3"] = (rdr_reference_data_3)

            out_row["Reference_Data_3"] = (rdr_reference_data_3)

        except Exception:
            out_row["RDR_REFERENCE_DATA_3"] = ""
            out_row["Reference_Data_3"] = ""


        #97. RDR_VOLUME_BUCKET_MEASUREMENT_INDICATOR
        try:
            rdr_volume_bucket_measurement_indicator = (derive_rdr_volume_bucket_measurement_indicator(out_row,parsed))

            out_row["RDR_VOLUME_BUCKET_MEASUREMENT_INDICATOR"] = (rdr_volume_bucket_measurement_indicator)

            out_row["Volume_Bucket_Measurement_Ind"] = (rdr_volume_bucket_measurement_indicator)

        except Exception:
            out_row["RDR_VOLUME_BUCKET_MEASUREMENT_INDICATOR"] = ""
            out_row["Volume_Bucket_Measurement_Ind"] = ""


        #98. RDR_CONTENT_TYPE
        try:
            rdr_content_type = derive_rdr_content_type(
            out_row,
            parsed
            )

            out_row["RDR_CONTENT_TYPE"] = (
            rdr_content_type
            )

            out_row["Content_Type"] = (
            rdr_content_type
            )

        except Exception:
            out_row["RDR_CONTENT_TYPE"] = ""
            out_row["Content_Type"] = ""



        #99. RDR_PDP_DURATION
        try:
            rdr_pdp_duration = derive_rdr_pdp_duration(
            out_row,
            parsed
            )

            out_row["RDR_PDP_DURATION"] = (
            rdr_pdp_duration
            )

            out_row["PDP_Duration"] = (
            rdr_pdp_duration
            )

        except Exception:
            out_row["RDR_PDP_DURATION"] = ""
            out_row["PDP_Duration"] = ""


        #99. RDR_GGSN_ADDRESS
        try:
            rdr_ggsn_address = derive_rdr_ggsn_address(
            out_row,
            parsed
            )

            out_row["RDR_GGSN_ADDRESS"] = (
            rdr_ggsn_address
            )

            out_row["GGSN_Address"] = (
            rdr_ggsn_address
            )

        except Exception:
            out_row["RDR_GGSN_ADDRESS"] = ""
            out_row["GGSN_Address"] = ""


        #100. RDR_IMS_CHARGING_ID
        try:
            rdr_ims_charging_id = derive_rdr_ims_charging_id(
            out_row,
            parsed
            )

            out_row["RDR_IMS_CHARGING_ID"] = (
            rdr_ims_charging_id
            )

            out_row["IMS_Charging_ID"] = (
            rdr_ims_charging_id
            )

        except Exception:
            out_row["RDR_IMS_CHARGING_ID"] = ""
            out_row["IMS_Charging_ID"] = ""



        #101. RDR_LAST_RECORD_INDICATOR
        try:
            rdr_last_record_indicator = (
            derive_rdr_last_record_indicator(
            out_row,
            parsed
            )
            )

            out_row["RDR_LAST_RECORD_INDICATOR"] = (
            rdr_last_record_indicator
            )

            out_row["Last_Record_Indicator"] = (
            rdr_last_record_indicator
            )

        except Exception:
            out_row["RDR_LAST_RECORD_INDICATOR"] = ""
            out_row["Last_Record_Indicator"] = ""



        #102. RDR_ENHANCED_ACCESS_TECHNOLOGY_TYPE
        try:
            rdr_enhanced_access_technology_type = (
            derive_rdr_enhanced_access_technology_type(out_row,parsed))

            out_row["RDR_ENHANCED_ACCESS_TECHNOLOGY_TYPE"] = rdr_enhanced_access_technology_type

            out_row["Enhanced_Access_Tech_Type"] = rdr_enhanced_access_technology_type

        except Exception:
            out_row["RDR_ENHANCED_ACCESS_TECHNOLOGY_TYPE"] = ""
            out_row["Enhanced_Access_Tech_Type"] = ""


        

        #100. RDR_PROVIDER_ID_CODE
        try:
            rdr_provider_id_code = (
            derive_rdr_provider_id_code(
            out_row,
            parsed
            )
            )

            out_row["RDR_PROVIDER_ID_CODE"] = (
            rdr_provider_id_code
            )

            out_row["Provider_ID_Code"] = (
                rdr_provider_id_code
            )

        except Exception:
            out_row["RDR_PROVIDER_ID_CODE"] = ""
            out_row["Provider_ID_Code"] = ""


        #103. RDR_SCP_NUMBER_OVERFLOW
        try:
            rdr_scp_number_overflow = (
            derive_rdr_scp_number_overflow(
            out_row,
            parsed
            )
            )

            out_row["RDR_SCP_NUMBER_OVERFLOW"] = (
            rdr_scp_number_overflow
            )

            out_row["Number_Overflow"] = (
                rdr_scp_number_overflow
            )

        except Exception:
            out_row["RDR_SCP_NUMBER_OVERFLOW"] = ""
            out_row["Number_Overflow"] = ""


        #104. RDR_USAGE_DIRECTION
        try:
            rdr_usage_direction = (
            derive_rdr_usage_direction(
            out_row,
            parsed
            )
            )

            out_row["RDR_USAGE_DIRECTION"] = (
            rdr_usage_direction
            )

            out_row["Usage_Direction"] = (
            rdr_usage_direction
            )

        except Exception:
            out_row["RDR_USAGE_DIRECTION"] = ""
            out_row["Usage_Direction"] = ""



        #105. RDR_AMA_EVENT_COUNTER
        try:
            rdr_ama_event_counter = (
            derive_rdr_ama_event_counter(
            out_row,
            parsed
            )
            )

            out_row["RDR_AMA_EVENT_COUNTER"] = (
            rdr_ama_event_counter
            )

            out_row["AMA_Event_Counter"] = (
            rdr_ama_event_counter
            )

        except Exception:
            out_row["RDR_AMA_EVENT_COUNTER"] = ""
            out_row["AMA_Event_Counter"] = ""


        #106. RDR_APPLIED_DISCOUNT_ID
        try:
            bucket_name = get_first_value(
                parsed,
                "bucketName"
                )

            counter_name = get_first_value(
                parsed,
                "counterName"
                )

            # Concatenate bucketName and counterName if both are present
            # Otherwise take whichever one is available
            rdr_applied_discount_id = "".join(
                value for value in [bucket_name, counter_name] if value
                )

            out_row["RDR_APPLIED_DISCOUNT_ID"] = rdr_applied_discount_id
            out_row["Applied_Discount_ID"] = rdr_applied_discount_id

        except Exception:
            out_row["RDR_APPLIED_DISCOUNT_ID"] = ""
            out_row["Applied_Discount_ID"] = ""




        #108. RDR_CALL_COST_PRIMARY_TARIFF
        try:
            rdr_call_cost_primary_tariff = (
            derive_rdr_call_cost_primary_tariff(
            out_row,
            parsed
            )
            )

            out_row["RDR_CALL_COST_PRIMARY_TARIFF"] = (
                rdr_call_cost_primary_tariff
            )

            out_row["Call_Cost_Primary_Tariff"] = (
                rdr_call_cost_primary_tariff
            )

        except Exception:
            out_row["RDR_CALL_COST_PRIMARY_TARIFF"] = ""
            out_row["Call_Cost_Primary_Tariff"] = ""




        #109. RDR_CALL_COST_SECONDARY_TARIFF
        try:
            rdr_call_cost_secondary_tariff = (
            derive_rdr_call_cost_secondary_tariff(
            out_row,
            parsed
            )
            )

            out_row["RDR_CALL_COST_SECONDARY_TARIFF"] = (
            rdr_call_cost_secondary_tariff
            )

            out_row["Call_Cost_Secondary_Tariff"] = (
            rdr_call_cost_secondary_tariff
            )

        except Exception:
            out_row["RDR_CALL_COST_SECONDARY_TARIFF"] = ""
            out_row["Call_Cost_Secondary_Tariff"] = ""


        #110. RDR_CALL_START_TIME
        try:
            rdr_call_start_time = (
            derive_rdr_call_start_time(
            out_row,
            parsed
                )
            )

            out_row["RDR_CALL_START_TIME"] = (
                rdr_call_start_time
            )

            out_row["Call_Start_Time"] = (
                rdr_call_start_time
            )

        except Exception:
            out_row["RDR_CALL_START_TIME"] = ""
            out_row["Call_Start_Time"] = ""



        #111. RDR_CALL_START_TIME_TIMEZONE
        try:
            rdr_call_start_time_timezone = (
            derive_rdr_call_start_time_timezone(
            out_row,
            parsed
            )
            )

            out_row["RDR_CALL_START_TIME_TIMEZONE"] = (
            rdr_call_start_time_timezone
            )

            out_row["Call_Start_Timezone"] = (
            rdr_call_start_time_timezone
            )

        except Exception:
            out_row["RDR_CALL_START_TIME_TIMEZONE"] = ""
            out_row["Call_Start_Timezone"] = ""



        #112. RDR_CDR_REFERENCE_NUMBER
        try:
            rdr_cdr_reference_number = (
            derive_rdr_cdr_reference_number(
            out_row,
            parsed
            )
            )

            out_row["RDR_CDR_REFERENCE_NUMBER"] = (
            rdr_cdr_reference_number
            )

            out_row["CDR_Ref_Num"] = (
            rdr_cdr_reference_number
            )

        except Exception:
            out_row["RDR_CDR_REFERENCE_NUMBER"] = ""
            out_row["CDR_Ref_Num"] = ""


        #113. RDR_CLASS_OF_SERVICE_CODE
        try:
            rdr_class_of_service_code = (
            derive_rdr_class_of_service_code(
            out_row,
            parsed
            )
            )

            out_row["RDR_CLASS_OF_SERVICE_CODE"] = (
            rdr_class_of_service_code
            )

            out_row["Class_Of_Service_Code"] = (
            rdr_class_of_service_code
            )

        except Exception:
            out_row["RDR_CLASS_OF_SERVICE_CODE"] = ""
            out_row["Class_Of_Service_Code"] = ""


        #114. RDR_COUNTER_INDICATOR
        try:
            bucketKindOfUnit = get_first_value(
                parsed,
                'bucketKindOfUnit'
            )

            counterKindOfUnit = get_first_value(
                parsed,
                'counterKindOfUnit'
            )


            rdr_counter_indicator = "".join(
                value for value in [bucketKindOfUnit, counterKindOfUnit] if value
                )

            out_row["RDR_COUNTER_INDICATOR"] = rdr_counter_indicator
            

            out_row["Counter_Ind"] = rdr_counter_indicator

        except Exception:
            out_row["RDR_COUNTER_INDICATOR"] = ""
            out_row["Counter_Ind"] = ""


        #115. RDR_DEFAULT_TARIFF_PLAN_AMA_COSP_CODE
        try:
            rdr_default_tariff_plan_ama_cosp_code = (
            derive_rdr_default_tariff_plan_ama_cosp_code(
            out_row,
            parsed
            )
            )

            out_row["RDR_DEFAULT_TARIFF_PLAN_AMA_COSP_CODE"] = (
                rdr_default_tariff_plan_ama_cosp_code
            )

            out_row["Tariff_Plan_AMA_Cosp_Code"] = (
            rdr_default_tariff_plan_ama_cosp_code
            )

        except Exception:
            out_row["RDR_DEFAULT_TARIFF_PLAN_AMA_COSP_CODE"] = ""
            out_row["Tariff_Plan_AMA_Cosp_Code"] = ""


       

        #117. RDR_DIAL_ZONE_PLAN_CODE
        try:
            rdr_dial_zone_plan_code = (
            derive_rdr_dial_zone_plan_code(
            out_row,
            parsed
            )
            )

            out_row["RDR_DIAL_ZONE_PLAN_CODE"] = (
            rdr_dial_zone_plan_code
            )

            out_row["Dial_Zone_Code"] = (
            rdr_dial_zone_plan_code
            )

        except Exception:
            out_row["RDR_DIAL_ZONE_PLAN_CODE"] = ""
            out_row["Dial_Zone_Code"] = ""



        #118. RDR_DIALLED_DIGITS
        try:
            rdr_dialled_digits = (
            derive_rdr_dialled_digits(
            out_row,
            parsed
            )
            )

            out_row["RDR_DIALLED_DIGITS"] = (
            rdr_dialled_digits
            )

            out_row["Dialled_Digits"] = (
            rdr_dialled_digits
            )

        except Exception:
            out_row["RDR_DIALLED_DIGITS"] = ""
            out_row["Dialled_Digits"] = ""


        #119. RDR_DIAMETER_SESSION_ID_IDENTITY_PART
        try:
            rdr_diameter_session_id_identity_part = (
            derive_rdr_diameter_session_id_identity_part(
            out_row,
            parsed
                )
            )

            out_row["RDR_DIAMETER_SESSION_ID_IDENTITY_PART"] = (
                rdr_diameter_session_id_identity_part
            )

            out_row["Diameter_Session_ID"] = (
                rdr_diameter_session_id_identity_part
            )

        except Exception:
            out_row["RDR_DIAMETER_SESSION_ID_IDENTITY_PART"] = ""
            out_row["Diameter_Session_ID"] = ""


        
        #121. RDR_ENHANCED_MERCHANT_ID
        try:
            rdr_enhanced_merchant_id = (
            derive_rdr_enhanced_merchant_id(
            out_row,
            parsed
            )
            )

            out_row["RDR_ENHANCED_MERCHANT_ID"] = (
            rdr_enhanced_merchant_id
            )

            out_row["Enhanced_Merchant_ID"] = (
                rdr_enhanced_merchant_id
            )

        except Exception:
            out_row["RDR_ENHANCED_MERCHANT_ID"] = ""
            out_row["Enhanced_Merchant_ID"] = ""



        #121. RDR_ENHANCED_REQUESTING_SYSTEM
        try:
            rdr_enhanced_requesting_system = (
            derive_rdr_enhanced_requesting_system(
            out_row,
            parsed
            )
            )

            out_row["RDR_ENHANCED_REQUESTING_SYSTEM"] = (
            rdr_enhanced_requesting_system
            )

            out_row["Enhanced_Req_System"] = (
                rdr_enhanced_requesting_system
            )

        except Exception:
            out_row["RDR_ENHANCED_REQUESTING_SYSTEM"] = ""
            out_row["Enhanced_Req_System"] = ""



        #122. RDR_EXTENDED_DAY_OF_WEEK_CODE
        try:
            rdr_extended_day_of_week_code = (
            derive_rdr_extended_day_of_week_code(
            out_row,
            parsed
            )
            )

            out_row["RDR_EXTENDED_DAY_OF_WEEK_CODE"] = (
            rdr_extended_day_of_week_code
            )

            out_row["Extended_Week_Day"] = (
            rdr_extended_day_of_week_code
            )

        except Exception:
            out_row["RDR_EXTENDED_DAY_OF_WEEK_CODE"] = ""
            out_row["Extended_Week_Day"] = ""


        #123. RDR_GENERATION_TIMESTAMP_TIMEZONE
        try:
            rdr_generation_timestamp_timezone = (
            derive_rdr_generation_timestamp_timezone(
            out_row,
            parsed
            )
            )

            out_row["RDR_GENERATION_TIMESTAMP_TIMEZONE"] = (
            rdr_generation_timestamp_timezone
            )

            out_row["Generation_Timestamp_Timezone"] = (
            rdr_generation_timestamp_timezone
            )

        except Exception:
            out_row["RDR_GENERATION_TIMESTAMP_TIMEZONE"] = ""
            out_row["Generation_Timestamp_Timezone"] = ""



        #  122. RDR_INITIAL_TARIFF_RATE
        try:
            rdr_initial_tariff_rate = (
            derive_rdr_initial_tariff_rate(
            out_row,
            parsed
            )
            )

            out_row["RDR_INITIAL_TARIFF_RATE"] = (
            rdr_initial_tariff_rate
            )

            out_row["Initial_Tariff_Rate"] = (
            rdr_initial_tariff_rate
            )

        except Exception:
            out_row["RDR_INITIAL_TARIFF_RATE"] = ""
            out_row["Initial_Tariff_Rate"] = ""


        #124. RDR_N_FREE_BYTES
        try:
            rdr_n_free_bytes = get_first_value(
            parsed,
            'bucketCommitedUnits'
            )

            out_row["RDR_N_FREE_BYTES"] = (
            rdr_n_free_bytes
            )

            out_row["Free_Bytes"] = (
            rdr_n_free_bytes
            )

        except Exception:
            out_row["RDR_N_FREE_BYTES"] = ""
            out_row["Free_Bytes"] = ""


        #123. RDR_ORIGIN_HOST
        try:
            rdr_origin_host = (
            derive_rdr_origin_host(
            out_row,
            parsed
            )
            )

            out_row["RDR_ORIGIN_HOST"] = (
            rdr_origin_host
            )

            out_row["Origin_Host"] = (
            rdr_origin_host
            )

        except Exception:
            out_row["RDR_ORIGIN_HOST"] = ""
            out_row["Origin_Host"] = ""


        #125. RDR_ORIGINAL_DIALED_DIGITS
        try:
            rdr_original_dialed_digits = (
            derive_rdr_original_dialed_digits(
            out_row,
            parsed
                )
            )

            out_row["RDR_ORIGINAL_DIALED_DIGITS"] = (
            rdr_original_dialed_digits
            )

            out_row["Original_Dialed_Digits"] = (
            rdr_original_dialed_digits
            )

        except Exception:
            out_row["RDR_ORIGINAL_DIALED_DIGITS"] = ""
            out_row["Original_Dialed_Digits"] = ""


        #126. RDR_ORIGINATING_ZONE_CODE
        try:
            rdr_originating_zone_code = (
            derive_rdr_originating_zone_code(
            out_row,
            parsed
            )
            )

            out_row["RDR_ORIGINATING_ZONE_CODE"] = (
            rdr_originating_zone_code
            )

            out_row["Originating_Zone_Code"] = (
            rdr_originating_zone_code
            )

        except Exception:
            out_row["RDR_ORIGINATING_ZONE_CODE"] = ""
            out_row["Originating_Zone_Code"] = ""



        #127 RDR_REASON_CODE_1
        if (out_row.get("RDR_CUSTOM_DATA_NAME")  == "bundleRemovalReason"):
            RDR_REASON_CODE_1 = (out_row.get("RDR_CUSTOM_DATA_VALUE", ""))
        else:
            RDR_REASON_CODE_1 = ""


        #128. RDR_SECONDARY_PARTY_MVNO_CODE
        try:
            rdr_secondary_party_mvno_code = (
            derive_rdr_secondary_party_mvno_code(
            out_row,
            parsed
            )
            )

            out_row["RDR_SECONDARY_PARTY_MVNO_CODE"] = (
            rdr_secondary_party_mvno_code
            )

            out_row["Secondary_Party_MVNO_Code"] = (
            rdr_secondary_party_mvno_code
            )

        except Exception:
            out_row["RDR_SECONDARY_PARTY_MVNO_CODE"] = ""
            out_row["Secondary_Party_MVNO_Code"] = ""


        #129. RDR_SECOND_TARIFF_RATE
        try:
            rdr_second_tariff_rate = (
            derive_rdr_second_tariff_rate(
            out_row,
            parsed
            )
            )

            out_row["RDR_SECOND_TARIFF_RATE"] = (
            rdr_second_tariff_rate
            )

            out_row["Second_Tariff_Rate"] = (
            rdr_second_tariff_rate
            )

        except Exception:
            out_row["RDR_SECOND_TARIFF_RATE"] = ""
            out_row["Second_Tariff_Rate"] = ""



        #130. RDR_TARIFF_PLAN_COSP_AMA_CODE
        try:
            rdr_tariff_plan_cosp_ama_code = (
            derive_rdr_tariff_plan_cosp_ama_code(
            out_row,
            parsed
            )
            )

            out_row["RDR_TARIFF_PLAN_COSP_AMA_CODE"] = (
            rdr_tariff_plan_cosp_ama_code
            )

            out_row["Tariff_Plan_Cost_AMA_Code"] = (
                rdr_tariff_plan_cosp_ama_code
            )

        except Exception:
            out_row["RDR_TARIFF_PLAN_COSP_AMA_CODE"] = ""
            out_row["Tariff_Plan_Cost_AMA_Code"] = ""




        #131. RDR_TOTAL_USED_FREE_UNITS
        try:
            rdr_total_used_free_units = (
            derive_rdr_total_used_free_units(
            out_row,
            parsed
                )
            )

            out_row["RDR_TOTAL_USED_FREE_UNITS"] = (
            rdr_total_used_free_units
            )

            out_row["Used_Free_Units"] = (
            rdr_total_used_free_units
            )

        except Exception:
            out_row["RDR_TOTAL_USED_FREE_UNITS"] = 0
            out_row["Used_Free_Units"] = ""


        #132. RDR_TOTAL_USED_FREE_SECONDS
        try:
            rdr_total_used_free_seconds = (
            derive_rdr_total_used_free_seconds(
            out_row,
            parsed
            )
            )

            out_row["RDR_TOTAL_USED_FREE_SECONDS"] = (
            rdr_total_used_free_seconds
            )

            out_row["Used_Free_Seconds"] = (
            rdr_total_used_free_seconds
            )

        except Exception:
            out_row["RDR_TOTAL_USED_FREE_SECONDS"] = 0
            out_row["Used_Free_Seconds"] = ""


        #133. RDR_TOTAL_USED_FREE_BYTES
        try:
            rdr_total_used_free_bytes = get_first_value(
                parsed,
                'bucketCommitedUnits'
            )

            out_row["RDR_TOTAL_USED_FREE_BYTES"] = (
            rdr_total_used_free_bytes
            )

            out_row["Used_Free_Bytes"] = (
            rdr_total_used_free_bytes
            )

        except Exception:
            out_row["RDR_TOTAL_USED_FREE_BYTES"] = 0
            out_row["Used_Free_Bytes"] = ""


        #134. RDR_TOTAL_USED_FREE_ITEMS
        try:
            rdr_total_used_free_items = (
            derive_rdr_total_used_free_items(
            out_row,
            parsed
            )
            )

            out_row["RDR_TOTAL_USED_FREE_ITEMS"] = (
            rdr_total_used_free_items
            )

            out_row["Used_Free_Items"] = (
            rdr_total_used_free_items
            )

        except Exception:
            out_row["RDR_TOTAL_USED_FREE_ITEMS"] = 0
            out_row["Used_Free_Items"] = ""


        #135. DIM_ENTITY
        out_row["DIM_ENTITY"] = "M33_NCC"
        out_row["Entity"] = "M33_NCC"

       
        #136. MES_CDR_COUNT
        mes_cdr_count = 1

        out_row["MES_CDR_COUNT"] = (mes_cdr_count)

        out_row["CDR_Count"] = (mes_cdr_count)

        

        #137. MES_EVENT_COUNT
        mes_event_count = 1

        out_row["MES_EVENT_COUNT"] = (mes_event_count)

        out_row["Event_Count"] = (mes_event_count)



        # # 138. DIM_CALL_NO_GRP_ID   --- lookup function need to check
        # try:
        #     dim_call_no_grp_id = derive_dim_call_no_grp_id(
        #     out_row,
        #     parsed
        #     )

        #     out_row["DIM_CALL_NO_GRP_ID"] = (
        #         dim_call_no_grp_id
        #         if dim_call_no_grp_id is not None
        #         else ""
        #     )

        # except Exception:
            
        #     out_row["DIM_CALL_NO_GRP_ID"] = ""


        #139. RDR_AMA_VALIDITY_PERIOD
        try:
            rdr_ama_validity_period = derive_rdr_ama_validity_period(parsed)

            out_row["RDR_AMA_VALIDITY_PERIOD"] = (
                rdr_ama_validity_period
                if rdr_ama_validity_period is not None
                else ""
            )

        except Exception:
            out_row["RDR_AMA_VALIDITY_PERIOD"] = ""


        #140. AUX_LOOKUP_VALUE
        out_row["AUX_LOOKUP_VALUE"] = str(
            parsed.get("AUX_LOOKUP_VALUE", "")
            ).strip()


        #141. RDR_FEATURE_PACKAGE_ID
        try:
            # rdr_feature_package_id = derive_rdr_feature_package_id(
            # out_row,
            # parsed
            # )

            out_row["RDR_FEATURE_PACKAGE_ID"] = get_first_value(
                   parsed,
                   "bundleName"
                )            
            # (
            # rdr_feature_package_id
            # if rdr_feature_package_id is not None
            # else ""
            # )

        except Exception:
    
            out_row["RDR_FEATURE_PACKAGE_ID"] = ""


        #142. BALANCE_DIFF
        try:
            bal_before = get_first_value(
                parsed,
                "accountBalanceBefore"
                )
            
            bal_after = get_first_value(
                parsed,
                "accountBalanceAfter"
                )
            

            PRE_EVENT_PRIM_BAL_D100k = float(bal_before or 0) 
            POST_EVENT_PRIM_BAL_D100k = float(bal_after or 0)

            out_row["BALANCE_DIFF"] = (PRE_EVENT_PRIM_BAL_D100k - POST_EVENT_PRIM_BAL_D100k)

        except Exception:
            out_row["BALANCE_DIFF"] = "0"



        #143. IOU_BALANCE_DIFF
        try:
            iou_bal_before = get_first_value(parsed,"totalLoanRemainingDebtBefore")
            iou_bal_after = get_first_value(parsed,"totalLoanRemainingDebtAfter")

            PRE_IOU_BAL_D100K = float(iou_bal_before or 0)
            POST_IOU_BAL_D100K = float(iou_bal_after or 0)


            if str(out_row.get("RDR_PRE_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT", "")).strip() == "":
                out_row["IOU_BALANCE_DIFF"] = (
                PRE_IOU_BAL_D100K - POST_IOU_BAL_D100K)

        except Exception:
            out_row["IOU_BALANCE_DIFF"] = "0"



        #144. EXPIRED_BAL_DIFF
        try:
            #emergency_topup = (out_row.get("RDR_PRE_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT", "") or "").strip()

            #if emergency_topup == "":
            balance_diff = float(out_row.get("BALANCE_DIFF") or 0)
            iou_balance_diff = float(out_row.get("IOU_BALANCE_DIFF") or 0)

            out_row["EXPIRED_BAL_DIFF"] = (balance_diff - iou_balance_diff)
            #else:
            #    out_row["EXPIRED_BAL_DIFF"] = 0.0

        except Exception:
            out_row["EXPIRED_BAL_DIFF"] = 0.0


        #145. RDR_ENHANCED_REFERENCE
        try:
            rdr_enhanced_reference = derive_rdr_enhanced_reference(
                out_row,
                parsed
            )

            out_row["RDR_ENHANCED_REFERENCE"] = (
                str(rdr_enhanced_reference)
                if rdr_enhanced_reference is not None
            else ""
            )

        except Exception:
            out_row["RDR_ENHANCED_REFERENCE"] = ""


        #146. RDR_TOPUP_STATE_TRANSACTION_ID
        try:
            out_row["RDR_TOPUP_STATE_TRANSACTION_ID"] = (
                str(parsed.get("transactionId"))
                if parsed.get("transactionId") is not None
                else ""
            )

        except Exception:
            out_row["RDR_TOPUP_STATE_TRANSACTION_ID"] = ""


        #147. IOU_AUX_MES_CHG_AMT
        try:
            pre_event_loan_amt = out_row.get(
            "RDR_PRE_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT"
            )

            if pre_event_loan_amt in (None, ""):
                expired_bal_diff = out_row.get("EXPIRED_BAL_DIFF")

                out_row["IOU_AUX_MES_CHG_AMT"] = (
                    float(expired_bal_diff) * -1)
            else:
                out_row["IOU_AUX_MES_CHG_AMT"] = "0"

        except Exception:
            out_row["IOU_AUX_MES_CHG_AMT"] = ""


        #148. PRE_IOU_BAL_D100K
        try:
            pre_event_loan_amt = out_row.get(
                "RDR_PRE_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT"
            )

            if pre_event_loan_amt in (None, ""):
                out_row["PRE_IOU_BAL_D100K"] = ""
            else:
                out_row["PRE_IOU_BAL_D100K"] = float(pre_event_loan_amt)

        except Exception:
            out_row["PRE_IOU_BAL_D100K"] = ""


        #147. POST_IOU_BAL_D100K
        try:
            post_iou_bal_d100k = "0"

            pre_loan_amt = out_row.get("RDR_PRE_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT", "")
            post_loan_amt = out_row.get("RDR_POST_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT", "")

            # XML Logic:
            # IF RDR_PRE_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT = ""
            # THEN POST_IOU_BAL_D100K = Number(RDR_POST_EVENT_EMERGENCY_TOPUP_LOAN_AMOUNT)
            if str(pre_loan_amt).strip() == "":
                try:
                    post_iou_bal_d100k = float(post_loan_amt)
                except (ValueError, TypeError):
                    post_iou_bal_d100k = ""

            out_row["POST_IOU_BAL_D100K"] = post_iou_bal_d100k

        except Exception:
            out_row["POST_IOU_BAL_D100K"] = ""


        #148. RATING_TYPE   --- lookup needed
        


        # lk_rating_type_result = LookupManager.get_lookup(
        #     "lk_VFUK_R_UC_MED_RT_SUBSCRIBERS",
        #     out_row["A_NUMBER"],
        #     default={}
        #     )
        
        # out_row["RATING_TYPE"] = (lk_rating_type_result.get("SUBSCRIBER_ID") or "OTHERS")

        lk_rating_type_result = None

        # 1. VOICE + MOC
        if (
            out_row.get("CALL_TYPE") == "VOICE"
            and out_row.get("EVENT_TYPE") == "MOC"
            ):

                lk_rating_type_result = LookupManager.get_lookup(
                "lk_VFUK_R_UC_MED_RT_SUBSCRIBERS",
                out_row.get("A_NUMBER", ""),
                default={}
                )

        if (lk_rating_type_result
            and not (
                out_row.get("DIM_SUBSCRIBER_TYPE_ID") == "VFUK-POS"
                and str(out_row.get("B_NUMBER", "")).startswith("4480")
            )
            and out_row.get("B_NUMBER") != "116123"
            and out_row.get("A_NUMBER") != out_row.get("B_NUMBER")
            and out_row.get("B_NUMBER") != "111"
            and out_row.get("RDR_SERVICE_TYPE") != "55"
            and str(out_row.get("MES_EVENT_DURATION", "")) != "0"
        ):
            out_row["RATING_TYPE"] = "RTR"
        else:
            out_row["RATING_TYPE"] = "OTHER"


        # 2. MMS
        if (
                out_row.get("CALL_TYPE") == "MMS"
                and out_row.get("RDR_EVENT_LABEL") == "143"
                and out_row.get("RDR_EVENT_RESULT") == "1"
            ):
            lk_rating_type_result = LookupManager.get_lookup(
                "lk_VFUK_R_UC_MED_RT_SUBSCRIBERS_M",
                out_row.get("A_NUMBER"),
                default={}
            )

            out_row["RATING_TYPE"] = "RTR" if lk_rating_type_result else "OTHER"


        # 3. SMS
        if (
            out_row.get("CALL_TYPE") == "SMS"
            and out_row.get("RDR_EVENT_LABEL") in ("25", "26")
            and out_row.get("RDR_EVENT_RESULT") in ("1", "18", "19")
            and float(out_row.get("MES_CHARGED_AMOUNT") or 0) != 0
            ):
    
            lk_rating_type_result = LookupManager.get_lookup(
                "lk_VFUK_R_UC_MED_RT_SUBSCRIBERS_S",
                out_row.get("A_NUMBER", ""),
                default={}
            )

        if (
            lk_rating_type_result
                and not (
                    out_row.get("DIM_SUBSCRIBER_TYPE_ID") == "VFUK-POS"
                    and str(out_row.get("B_NUMBER", "")).startswith("4480")
                )
                and out_row.get("B_NUMBER") != "116123"
                and out_row.get("A_NUMBER") != out_row.get("B_NUMBER")
                and out_row.get("B_NUMBER") != "111"
                and out_row.get("RDR_SERVICE_TYPE") != "55"
            ):
            out_row["RATING_TYPE"] = "RTR"
        else:
            out_row["RATING_TYPE"] = "OTHER"


        if (
            out_row.get("CALL_TYPE") == "SMS"
            and out_row.get("RDR_EVENT_LABEL") in ("25", "26")
            and out_row.get("RDR_EVENT_RESULT") in ("1", "18", "19")
            and float(out_row.get("MES_CHARGED_AMOUNT") or 0) != 0
            ):
                out_row["RATING_TYPE"] = "OTHER"

        
        # try:
        #     rating_type = derive_rating_type(
        #     out_row,
        #     lk_r_uc_med_rt_subscribers,
        #     lk_r_uc_med_rt_subscribers_m,
        #     lk_r_uc_med_rt_subscribers_s
        #     )

        #     #   Final output:
        #     # CSV.Rating_Type = IfError(RATING_TYPE, blank)
        #     out_row["RATING_TYPE"] = rating_type

        # except Exception:
        #     out_row["RATING_TYPE"] = ""



        # 149. TIME_OFFSET
        try:
            out_row["TIME_OFFSET"] = (
                "+0000"
                if out_row.get("RDR_DIAL_ZONE_PLAN_CODE")
                and str(out_row.get("RDR_DIAL_ZONE_PLAN_CODE")).strip()
                else "0"
            )
        except Exception:
            out_row["TIME_OFFSET"] = "0"


        # 150. LOCAL_START_DATE
        try:
            local_start_date = "".join(
                str(out_row.get("endTime", "")).split("-")[:3]
            )

            out_row["LOCAL_START_DATE"] = (
                datetime.strptime(local_start_date, "%Y%m%d").date()
                if local_start_date
                else None
            )

        except (ValueError, TypeError):
            out_row["LOCAL_START_DATE"] = None

        # 151. LOCAL_START_HOUR
        try:
            out_row["LOCAL_START_HOUR"] = (
            str(out_row.get("ENDTIME", "")).split("-")[3][:2] 
            if out_row.get("ENDTIME") 
            else ""
            )

        except Exception:
            out_row["LOCAL_START_HOUR"] = ""



        # 152. RDR_USER_ACCESS_ID
        try:
            out_row["RDR_USER_ACCESS_ID"] = (
            "0"
            if str(out_row.get("RDR_SUBSCRIPTION_ID_DATA", "") or "")
            != str(out_row.get("RDR_DEVICE_ID", "") or "")
            else ""
            )
        except Exception:
            out_row["RDR_USER_ACCESS_ID"] = ""


        # 153. RDR_USER_ACCESS_ID_OVERFLOW
        try:
            out_row["RDR_USER_ACCESS_ID_OVERFLOW"] = (
            out_row.get("RDR_USER_ACCESS_ID_OVERFLOW", "") or ""
            )
        except Exception:
            out_row["RDR_USER_ACCESS_ID_OVERFLOW"] = ""


        # 154. RDR_MISSED_AMOUNT
        try:
            out_row["RDR_MISSED_AMOUNT"] = (
            out_row.get("RDR_MISSED_AMOUNT", "") or ""
            )
        except Exception:
            out_row["RDR_MISSED_AMOUNT"] = ""



        # 155. RDR_ENHANCED_LOCATION_INFORMATION
        try:
            out_row["RDR_ENHANCED_LOCATION_INFORMATION"] = (
            str(parsed.get("enhancedLocationInfo", "")).strip()
            if parsed.get("enhancedLocationInfo") is not None
                else ""
            )
        except Exception:
            out_row["RDR_ENHANCED_LOCATION_INFORMATION"] = ""



        # 156. DIM_APN
        try:
            dim_apn = str(out_row.get("DIM_APN", "") or "").strip()

            if str(out_row.get("RDR_DIAMETER_SESSION_ID_IDENTITY_PART",""))[:4].lower() == "mtas":
                dim_apn = ""

            out_row["DIM_APN"] = dim_apn if dim_apn else ""
            out_row["DIM_APN_ID"] = dim_apn if dim_apn else "0"

        except Exception:
            out_row["DIM_APN"] = ""
            out_row["DIM_APN_ID"] = ""


        # 157. DIM_TOPUP_REASON_CODE_VALUE  --- lookup
        try:
            rdr_request_reason = str(parsed.get("RDR_REQUEST_REASON", ""))[:2]
            top_up = 'Topup Reason Code'

            
            result_lk_VFUK_C_UC_TOPUP_REASON_CODE = LookupManager.get_lookup(
               "lk_VFUK_C_UC_TOPUP_REASON_CODE",
                top_up,
                rdr_request_reason,
                default={}
            ) 

            if str(out_row.get("RDR_CALL_END_TIME", "") or ""):
                out_row["DIM_TOPUP_REASON_CODE_VALUE"] = result_lk_VFUK_C_UC_TOPUP_REASON_CODE.get("VALUE","")
            
            # out_row["DIM_TOPUP_REASON_CODE_VALUE"] = (
            # "_UN"
            # if str(out_row.get("RDR_CALL_END_TIME", "") or "").strip() == ""
            # else ""
            # )
        except Exception:
            out_row["DIM_TOPUP_REASON_CODE_VALUE"] = ""


        # 158. DIM_TOPUP_PAYMENT_METHOD_VALUE  --- lookup
        try:
            rdr_request_reason = str(parsed.get("RDR_REQUEST_REASON", ""))[2:4]
            top_up = 'Topup Payment Method'
            
            result_lk_VFUK_C_UC_TOPUP_REASON_CODE = LookupManager.get_lookup(
                "lk_VFUK_C_UC_TOPUP_REASON_CODE",
                top_up,
                rdr_request_reason,
                default={}
                ) 
            
            if str(out_row.get("RDR_CALL_END_TIME", "") or ""):
                out_row["DIM_TOPUP_PAYMENT_METHOD_VALUE"] = result_lk_VFUK_C_UC_TOPUP_REASON_CODE.get("VALUE","")



            #out_row["DIM_TOPUP_PAYMENT_METHOD_VALUE"] = str(parsed.get("RDR_REQUEST_REASON", ""))[:2]
        except Exception:
            out_row["DIM_TOPUP_PAYMENT_METHOD_VALUE"] = "_UN"


        # 159. DIM_TOPUP_BUSINESS_SOURCE_VALUE  --- lookup
        try:
            rdr_request_reason = str(parsed.get("RDR_REQUEST_REASON", ""))[4:6]
            top_up = 'Topup Business Source'


            result_lk_VFUK_C_UC_TOPUP_REASON_CODE = LookupManager.get_lookup(
                "lk_VFUK_C_UC_TOPUP_REASON_CODE",
                top_up,
                rdr_request_reason,
                default={}
                ) 
            
            if str(out_row.get("RDR_CALL_END_TIME", "") or ""):
                out_row["DIM_TOPUP_BUSINESS_SOURCE_VALUE"] = result_lk_VFUK_C_UC_TOPUP_REASON_CODE.get("VALUE","")




            #out_row["DIM_TOPUP_BUSINESS_SOURCE_VALUE"] = "_UN"
        except Exception:
            out_row["DIM_TOPUP_BUSINESS_SOURCE_VALUE"] = ""


        # 160. DIM_TOPUP_IMPLEMENTATION_SOURCE_VALUE  --- lookup
        try:
            rdr_request_reason = str(parsed.get("RDR_REQUEST_REASON", ""))[6:8]
            top_up = 'Topup Implementation Source'


            result_lk_VFUK_C_UC_TOPUP_REASON_CODE = LookupManager.get_lookup(
                "lk_VFUK_C_UC_TOPUP_REASON_CODE",
                top_up,
                rdr_request_reason,
                default={}
                ) 
                        
            if str(out_row.get("RDR_CALL_END_TIME", "") or ""):
                out_row["DIM_TOPUP_IMPLEMENTATION_SOURCE_VALUE"] = result_lk_VFUK_C_UC_TOPUP_REASON_CODE.get("VALUE","")
            
            
            #out_row["DIM_TOPUP_IMPLEMENTATION_SOURCE_VALUE"] = "_UN"
        except Exception:
            out_row["DIM_TOPUP_IMPLEMENTATION_SOURCE_VALUE"] = ""


        # 161. DIM_SOP_ID_VALUE   --- lookup
        try:
            rdr_request_reason = str(parsed.get("RDR_REQUEST_REASON", ""))[8:10]
            top_up = 'SOP ID'


            result_lk_VFUK_C_UC_TOPUP_REASON_CODE = LookupManager.get_lookup(
                "lk_VFUK_C_UC_TOPUP_REASON_CODE",
                top_up,
                rdr_request_reason,
                default={}
                ) 
                        
            if str(out_row.get("RDR_CALL_END_TIME", "") or ""):
                out_row["DIM_SOP_ID_VALUE"] = result_lk_VFUK_C_UC_TOPUP_REASON_CODE.get("VALUE","")
            



            #out_row["DIM_SOP_ID_VALUE"] = "_UN"
        except Exception:
            out_row["DIM_SOP_ID_VALUE"] = ""


        # 162. DIM_PAYMENT_TRANSACTION_ID
        try:
            payment_method = str(
                out_row.get("DIM_TOPUP_PAYMENT_METHOD_VALUE", "") or ""
            ).strip()

            topup_transaction_id = str(
            out_row.get("RDR_TOPUP_TRANSACTION_ID", "") or ""
            )

            if "VESTA" in payment_method.upper():
                out_row["DIM_PAYMENT_TRANSACTION_ID"] = "_UN"
            elif payment_method == "PAYMENTPARTNERCARD_BPS":
                out_row["DIM_PAYMENT_TRANSACTION_ID"] = (
                topup_transaction_id[16:30]
            )
            else:
                out_row["DIM_PAYMENT_TRANSACTION_ID"] = ""

        except Exception:
            out_row["DIM_PAYMENT_TRANSACTION_ID"] = ""



        #RDR_TOPUP_TRANSACTION_ID
        out_row["RDR_TOPUP_TRANSACTION_ID"] = get_first_value(
                parsed,
                "transactionId"
            )  

        # 163. DIM_SIEBEL_AGENT_ID
        try:
            out_row["DIM_SIEBEL_AGENT_ID"] = (
            "_UN"
            if str(
                out_row.get("DIM_TOPUP_REASON_CODE_VALUE", "") or ""
                ).strip() in {
                "CHARGE_DISPUTE",
                "SERVICE_ISSUE",
                "TOPUP_ISSUE"
            }
            else ""
            )
        except Exception:
            out_row["DIM_SIEBEL_AGENT_ID"] = ""


        # 164. DIM_RETAILER_STORE_ID
        try:
            out_row["DIM_RETAILER_STORE_ID"] = ("_UN"
            if str(parsed.get("DIM_SOP_ID_VALUE", "") or "").strip() in {
                "EPAY",
                "PAYPOINT",
                "PAYZONE"
                }
            else ""
            )
        except Exception:
            out_row["DIM_RETAILER_STORE_ID"] = ""


        # 165. CHARGED_PARTY
        try:
            #out_row["CHARGED_PARTY"] = "0"

            out_row["CHARGED_PARTY"] = (str(out_row.get("RDR_ACCOUNT_ID", "")).strip() or "0")

        except Exception:
            out_row["CHARGED_PARTY"] = ""



        # 167. RDR_PROMOTION_TARIFF_PLAN_START_TIME
        try:
            rdr_promotion_tariff_plan_start_time = (
            derive_rdr_promotion_tariff_plan_start_time(parsed)
            )

            out_row[
                "RDR_PROMOTION_TARIFF_PLAN_START_TIME"
            ] = rdr_promotion_tariff_plan_start_time

        except Exception:
            out_row[
                "RDR_PROMOTION_TARIFF_PLAN_START_TIME"
            ] = ""


        # 168. RDR_PROMOTION_TARIFF_PLAN_END_TIME
        try:
            rdr_promotion_tariff_plan_end_time = (
                derive_rdr_promotion_tariff_plan_end_time(parsed)
            )

            out_row[
                "RDR_PROMOTION_TARIFF_PLAN_END_TIME"
            ] = rdr_promotion_tariff_plan_end_time

        except Exception:
            out_row[
                "RDR_PROMOTION_TARIFF_PLAN_END_TIME"
            ] = ""


        # 169. RDR_CLASS_OF_SERVICE
        try:
            out_row["RDR_CLASS_OF_SERVICE"] = (
                str(parsed.get("classOfService", "")).strip()
                if parsed.get("classOfService") is not None
                else ""
            )

        except Exception:
            out_row["RDR_CLASS_OF_SERVICE"] = ""


        # 170. RDR_OLD_SMS_A_BAR
        try:
            out_row["RDR_OLD_SMS_A_BAR"] = (
            str(parsed.get("old_SMS_A_BAR")).strip()
            if parsed.get("old_SMS_A_BAR") not in (None, "")
            else "_UN"
            )
        except Exception:
            out_row["RDR_OLD_SMS_A_BAR"] = ""


        # 171. RDR_OLD_SMS_P_BAR
        try:
            out_row["RDR_OLD_SMS_P_BAR"] = (
            str(parsed.get("old_SMS_P_BAR")).strip()
            if parsed.get("old_SMS_P_BAR") not in (None, "")
            else "_UN"
            )
        except Exception:
            out_row["RDR_OLD_SMS_P_BAR"] = ""


        # 172. RDR_RECORD_EVENT_RESULT
        try:
            out_row["RDR_RECORD_EVENT_RESULT"] = (
            str(parsed.get("recordEventResult", "")).strip()
            if parsed.get("recordEventResult") is not None
            else ""
            )
        except Exception:
            out_row["RDR_RECORD_EVENT_RESULT"] = ""



        # 173. RDR_FINAL_RECHARGE_AMOUNT
        try:
            out_row["RDR_FINAL_RECHARGE_AMOUNT"] = (
            str(parsed.get("finalRechargeAmount", "")).strip()
            if parsed.get("finalRechargeAmount") is not None
            else ""
            )

        except Exception:
            out_row["RDR_FINAL_RECHARGE_AMOUNT"] = ""



        # 174. RDR_REQUEST_REASON
        try:
            out_row["RDR_REQUEST_REASON"] = (
                str(parsed.get("requestReason", "")).strip()
                if parsed.get("requestReason") is not None
                else ""
            )

            print("this is rdr request reason")
            print(out_row["RDR_REQUEST_REASON"])
        except Exception:
            out_row["RDR_REQUEST_REASON"] = ""


        # 175. RDR_SUBSCRIPTION_ID_DATA
        try:
            out_row["RDR_SUBSCRIPTION_ID_DATA"] = get_first_value(
            parsed,
            "subscriptionIdData",
            )



            # (
            # str(parsed.get("subscriptionIdData", "")).strip()
            # if parsed.get("subscriptionIdData") is not None
            # else ""
            # )
        except Exception:
            out_row["RDR_SUBSCRIPTION_ID_DATA"] = ""



        # 176. RDR_ROAMING_INDICATOR
        try:
            out_row["RDR_ROAMING_INDICATOR"] = (
                str(parsed.get("roamingIndicator", "")).strip()
            if parsed.get("roamingIndicator") is not None
            else ""
            )

        except Exception:
            out_row["RDR_ROAMING_INDICATOR"] = ""


        # 177. DIM_SERVICE_TYPE_ID
        try:
            dim_service_type_id = derive_dim_service_type_id(
                out_row,
                parsed
                )
            out_row["DIM_SERVICE_TYPE_ID"] = dim_service_type_id
        except Exception:
            out_row["DIM_SERVICE_TYPE_ID"] = ""


       
        
        # Required by WriteToFiles()
        out_row["filename"] = filename

    
        # DIM_NE_ID
        out_row["DIM_NE_ID"] = str(out_row.get("filename", ""))[:3]


        # DIM_PROC_DATE

                
        proc_date = "".join(str(out_row.get("STARTTIME", "")).split("-")[:3])

        out_row["DIM_PROC_DATE"] = (datetime.strptime(proc_date, "%Y%m%d").date()
        if proc_date
        else None
        )

        out_row["EVT_DATE"] = out_row["DIM_PROC_DATE"]




        # EVT_DATE - based on STARTTIME
        out_row["EVT_DATE"] = out_row.get("DIM_PROC_DATE")


        # DIM_PROC_HOUR
        out_row["DIM_PROC_HOUR"] = 0

        # DIM_DURATION_STEP
        out_row["DIM_DURATION_STEP"] = "NORMAL"

        # MES_EVENT_DURATION
        out_row["MES_EVENT_DURATION"] = out_row.get("RDR_DURATION")

        # DIM_END_DATE
        out_row["DIM_END_DATE"] = "".join(str(out_row.get("ENDTIME", "")).split("-")[:3])

        # DIM_END_HOUR
        out_row["DIM_END_HOUR"] = (
            str(out_row.get("ENDTIME", "")).split("-")[3][:2] 
            if out_row.get("ENDTIME") 
            else ""
            )

        # TMP_M_AUX_DATE
        out_row["TMP_M_AUX_DATE"] = out_row.get("ENDTIME")


        #event_type_id
        # Rule 23
        # DIM_EVENT_TYPE_ID
        try:
            event_type_id = derive_dim_event_type_id(out_row)
            out_row["DIM_EVENT_TYPE_ID"] = event_type_id
            out_row["EVENT_TYPE"] = event_type_id
            out_row["CALL_TYPE"] = event_type_id
        except Exception:
            out_row["DIM_EVENT_TYPE_ID"] = ""
            
        #mes charge amount
        out_row["MES_CHARGED_AMOUNT"] = derive_mes_charged_amount(out_row, parsed)


        yield out_row
