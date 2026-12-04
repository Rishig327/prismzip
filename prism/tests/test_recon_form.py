import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "gui"))
sys.path.insert(0, os.path.join(ROOT, "orchestrator"))

import recon_form as rf
import recon_logic as rl


def _form(**overrides):
    values = {
        "recon_id": "pgw_vs_ncc_hourly", "enabled": "on", "grain": "HOUR", "trigger": "schedule",
        "lookback_days": "3", "settle_hours": "6", "required_runs": "2", "gate_on_pending_files": "on",
        "pending_grace_minutes": "120", "high_pct": "5", "medium_pct": "1",
        "side_a_label": "PGW", "side_a_table": "p.d.PGW", "side_a_window_expr": "window_hour",
        "side_a_source_types": "PGW", "side_a_where": "TRUE",
        "side_b_label": "NCC", "side_b_table": "p.d.NCC", "side_b_window_expr": "window_hour",
        "side_b_source_types": "NCC", "side_b_where": "TRUE",
        "dimensions_json": json.dumps([{"name": "ROAMING_TYPE", "a": "ROAMING_TYPE", "b": "ROAMING_TYPE"}]),
        "measures_json": json.dumps([{"name": "cdr_count", "a": "SUM(cdr_count)", "b": "SUM(cdr_count)", "abs_tol": 0, "pct_tol": 1}]),
        "detail_json": "", "description": "test",
    }
    values.update(overrides)
    return values


def test_parse_produces_runner_valid_definition_and_preserves_expressions():
    rid, definition, enabled, problems = rf.parse(_form())
    assert not problems
    assert rid == "pgw_vs_ncc_hourly" and enabled
    checked = rl.validate_definition({**definition, "recon_id": rid})
    assert checked["side_a"]["source_types"] == ["PGW"]
    assert checked["measures"][0]["a"] == "SUM(cdr_count)"
    assert checked["dimensions"][0]["name"] == "ROAMING_TYPE"


def test_parse_rejects_bad_json_and_bad_identifier():
    rid, _, _, problems = rf.parse(_form(recon_id="bad id", dimensions_json="{"))
    assert rid == "bad id"
    assert any("Recon ID" in p for p in problems)
    assert any("invalid JSON" in p for p in problems)


def test_detail_json_round_trips():
    detail = {"key": [{"name": "session_id", "a": "SESSION_ID", "b": "RDR_CHARGING_ID"}],
              "compare": [], "partition_col_a": "EVT_DATE"}
    _, definition, _, problems = rf.parse(_form(detail_json=json.dumps(detail)))
    assert not problems
    assert definition["detail"] == detail


def test_edit_preserves_free_text_metadata():
    current = {"_owner": "Revenue Assurance", "comment": "legacy note"}
    _, definition, _, problems = rf.parse(_form(), existing=current)
    assert not problems
    assert definition["_owner"] == "Revenue Assurance"
    assert definition["comment"] == "legacy note"
