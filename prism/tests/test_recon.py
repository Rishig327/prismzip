"""
Offline checks of the reconciliation code (no GCP).   python tests/test_recon.py
Verifies LOGIC: definition validation, generated SQL shape, the alarm state machine, the provisional
gate, the cost guard and the order of statements. It does NOT prove the SQL is valid BigQuery SQL -
run `python recon_runner.py run <id> --dry-run` against your project for that.
"""
import copy
import json
import os
import sys
import types
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
import _paths  # noqa: F401  (adds common/, orchestrator/, sources/* to sys.path)


def install_stubs():
    class P:
        def __init__(self, *a, **k): self.a, self.k = a, k
    bq = types.ModuleType("google.cloud.bigquery")
    for n in ("ScalarQueryParameter", "ArrayQueryParameter", "StructQueryParameter", "ConnectionProperty",
              "EncryptionConfiguration", "QueryJobConfig", "Client"):
        setattr(bq, n, P)
    st = types.ModuleType("google.cloud.storage"); st.Client = P
    g, gc = types.ModuleType("google"), types.ModuleType("google.cloud")
    gc.bigquery, gc.storage = bq, st; g.cloud = gc
    for name, m in (("google", g), ("google.cloud", gc), ("google.cloud.bigquery", bq), ("google.cloud.storage", st)):
        sys.modules[name] = m


install_stubs()
import recon_logic as rl            # noqa: E402
import recon_runner as rr           # noqa: E402

NOW = datetime(2026, 10, 7, 12, 30, tzinfo=timezone.utc)
ex = json.load(open(os.path.join(HERE, "..", "orchestrator", "recon_definitions.example.json")))["recons"][0]

# ------------------------------------------------------------------ 1. definitions
try:
    rl.validate_definition(ex); raise SystemExit("placeholders must be rejected")
except ValueError as e:
    assert "PLACEHOLDER" in str(e)

good = copy.deepcopy(ex)
text = json.dumps(good)
for ph, val in (("<SIDE_B_DETAIL_TABLE>", "p.d.b_detail"), ("<SIDE_B_SOURCE_TYPE>", "SRC_B"),
                ("<SIDE_B_TIMESTAMP_EXPRESSION>", "TIMESTAMP(event_date)"), ("<SIDE_B_NE_COLUMN>", "ne"),
                ("<SIDE_B_APN_COLUMN>", "apn"), ("<SIDE_B_VOLUME>", "vol"),
                ("<SIDE_B_SESSION_COLUMN>", "sid"), ("<SIDE_B_RATING_GROUP_COLUMN>", "rg")):
    text = text.replace(ph, val)
d = rl.validate_definition(json.loads(text))
assert d["pending_grace_minutes"] == 120 and d["required_runs"] == 2

bad = json.loads(text); bad["grain"] = "YEAR"; bad["measures"][0]["name"] = "bad name"; bad["dimensions"] = []
try:
    rl.validate_definition(bad); raise SystemExit("bad definition accepted")
except ValueError as e:
    msg = str(e)
    assert "grain" in msg and "bad name" in msg and "dimension" in msg      # ALL problems reported at once
print("definitions: ok")

# ------------------------------------------------------------------ 2. window range
frm, to = rl.window_range(d, NOW)
assert frm == datetime(2026, 10, 4, tzinfo=timezone.utc)            # 3 days back, day start
assert to == datetime(2026, 10, 7, tzinfo=timezone.utc)             # now - 12h = 00:30 -> day start
dh = dict(d, grain="HOUR", settle_hours=6)
assert rl.window_range(dh, NOW)[1] == datetime(2026, 10, 7, 6, tzinfo=timezone.utc)
print("windows: ok")

# ------------------------------------------------------------------ 3. aggregate SQL shape
sql = rl.build_aggregate_sql(d, "p.VPDB_ADM.recon_result")
for frag in ("MERGE `p.VPDB_ADM.recon_result` T", "FULL OUTER JOIN", "TIMESTAMP_TRUNC(TIMESTAMP(EVT_DATE), DAY)",
             "TIMESTAMP_TRUNC(TIMESTAMP(event_date), DAY)", "TO_JSON_STRING(STRUCT(NE_ID AS NE_ID, APN AS APN))",
             "TO_JSON_STRING(STRUCT(ne AS NE_ID, apn AS APN))", "SUM(MES_DATA_VOLUME) AS m_data_volume",
             "SUM(vol) AS m_data_volume", "'records' AS measure", "'data_volume' AS measure",
             "WHEN NOT MATCHED BY SOURCE", "MISSING_IN_A", "MISSING_IN_B", "@from_ts", "@to_ts", "@provisional"):
    assert frag in sql, frag
assert sql.count("UNION ALL") == len(d["measures"]) - 1
assert sql.count("(") == sql.count(")") and "{" not in sql and "}" not in sql
print("aggregate sql: ok")

# ------------------------------------------------------------------ 4. alarm state machine (per window x dimension key; full rules in tests/test_recon_alarms.py)
W = datetime(2026, 10, 6, tzinfo=timezone.utc)
MN = d["measures"][0]["name"]
KEY = json.dumps({"APN": "internet"})
def key_rows(b_value=90.0, w=W):
    return {(w, KEY): [{"window_start": w, "dim_key": KEY, "measure": MN, "a_value": 100.0, "b_value": b_value, "diff": b_value - 100.0, "diff_pct": 10.0,
                        "a_rows": 3, "b_rows": 3, "status": "MISMATCH", "run_id": "X", "computed_at": NOW}]}
T0 = NOW
def step(existing, results, evaluated, prov=False, t=T0, run="RUN"):
    return rl.plan_alarm_changes(d, existing, results, evaluated, t, run, prov)
ident = (W, rl.dim_key_hash(KEY))

pl = step({}, key_rows(), {W}, run="R1")                                   # run 1: PENDING, silent (required_runs = 2)
assert pl["new"][0]["state"] == "PENDING" and pl["notify"] == [] and len(pl["items"]) == 1
cur = {ident: pl["new"][0]}
pl = step(cur, key_rows(), {W}, t=T0 + timedelta(hours=1), run="R2")        # same data again: the SAME alarm becomes OPEN + notify
assert pl["new"] == [] and pl["touched"][0]["state"] == "OPEN" and pl["touched"][0]["breach_runs"] == 2 and len(pl["notify"]) == 1
cur = {ident: pl["touched"][0]}
pl = step(cur, key_rows(), {W}, t=T0 + timedelta(hours=2), run="R3")        # run 3: stays OPEN, no repeat notification
assert pl["touched"][0]["state"] == "OPEN" and pl["notify"] == []
pl = step(cur, key_rows(b_value=50.0), {W}, t=T0 + timedelta(hours=3), run="R4")   # different numbers: old DIRTY, new alarm
assert pl["dirty"][0][0]["state"] == "DIRTY" and pl["new"][0]["state"] == "OPEN"
pl = step(cur, {}, {W}, t=T0 + timedelta(hours=4), run="R5")                # numbers match again: DIRTY, NOT resolved, no new alarm
assert pl["dirty"][0][0]["state"] == "DIRTY" and pl["new"] == [] and pl["notify"] == []
res_ = dict(cur[ident], state="RESOLVED")
pl = step({}, key_rows(), {W}, run="R6"); assert pl["new"][0]["state"] == "PENDING"
assert step({ident: dict(cur[ident], state="SUPPRESSED")}, key_rows(b_value=1.0), {W}) == {"dirty": [], "new": [], "touched": [], "items": [], "notify": []}
assert step(cur, {}, {W}, prov=True)["dirty"] == [], "provisional run changes nothing"
assert rl.severity_of(d, 1, 0) == "HIGH" and rl.severity_of(d, 0, 5.0) == "HIGH"
assert rl.severity_of(d, 0, 1.5) == "MEDIUM" and rl.severity_of(d, 0, 0.2) == "LOW"
print("alarm state machine: ok")

# ------------------------------------------------------------------ 5. detail SQL
ssql, dp = rl.build_detail_run_sql(d, {"APN": "internet"}, "p.c.res")
assert dp == {"dim_APN": "internet"}
for frag in ("INSERT INTO `p.c.res`", "FULL OUTER JOIN", "ONLY_IN_A", "ONLY_IN_B", "VALUE_DIFF", "MATCHED", "DUPLICATE_KEY",
             "CAST(APN AS STRING) = @dim_APN", "CAST(apn AS STRING) = @dim_APN", "@w_from", "@w_to",
             "TO_JSON_STRING(STRUCT(SESSION_ID AS session_id, RATING_GROUP AS rating_group))", "GROUP BY k"):
    assert frag in ssql, frag
try:
    rl.build_detail_run_sql(d, {"NOPE": "x"}, "s"); raise SystemExit("unknown dim accepted")
except ValueError:
    pass
print("detail sql: ok")


# ------------------------------------------------------------------ 6. runner flow with a fake BigQuery
class Row:
    def __init__(self, **k): self.__dict__.update(k)
    def items(self): return self.__dict__.items()


def fake_recon(pending=0, breached_rows=None, evaluated=None, alarms=None, dry_bytes=1000):
    r = rr.Recon.__new__(rr.Recon)
    r.result_t, r.alarm_t, r.req_t = "res", "alm", "req"
    r.sum_t, r.sample_t, r.reg_t, r.item_t = "sum", "smp", "reg", "itm"
    r.notified, r.executed, r.alarm_store = [], [], list(alarms or [])
    r.notify_fn = lambda a: r.notified.append(a["alarm_id"])

    def _rows(sql, params=None):
        if "FROM `reg`" in sql and "COUNT(*) AS c" in sql: return [Row(c=pending)]
        if "QUALIFY MAX(IF(status" in sql: return [Row(**x) for x in (breached_rows or [])]
        if "SELECT DISTINCT window_start" in sql: return [Row(window_start=w) for w in (evaluated or [])]
        if "FROM `alm` WHERE recon_id" in sql: return [Row(**a) for a in r.alarm_store if a["state"] in rl.ACTIVE]
        if "FROM `alm` WHERE alarm_id" in sql: return [Row(recon_id=d["recon_id"], window_start=W)]
        if "GROUP BY category" in sql: return [Row(category="ONLY_IN_B", row_count=7)]
        return []
    r._rows = _rows
    r._run = lambda sql, params=None, max_bytes=None: (r.executed.append(sql.split("\n")[0][:60]) or Row(num_dml_affected_rows=1))
    r._dry = lambda sql, params=None: dry_bytes
    def _apply_plan(recon_id, plan, evaluated):
        by = {a["alarm_id"]: a for a in r.alarm_store}
        for a, _ in plan["dirty"]: by[a["alarm_id"]] = a
        for a in plan["new"] + plan["touched"]: by[a["alarm_id"]] = a
        r.alarm_store[:] = list(by.values()); r.items = getattr(r, "items", []) + plan["items"]
    r._apply_plan = _apply_plan
    return r


br = [dict(x, run_id="X", computed_at=NOW) for x in key_rows()[(W, KEY)]]

rc = fake_recon(pending=3, breached_rows=br, evaluated=[W])           # files in flight -> provisional
out = rc.run_aggregate(d, NOW)
assert out["provisional"] and out["alarms_written"] == 0 and rc.notified == []

rc = fake_recon(pending=0, breached_rows=br, evaluated=[W])           # run 1: PENDING, no notification
out = rc.run_aggregate(d, NOW)
assert out["alarms_created"] == 1 and out["alarm_items"] == 1 and rc.notified == [] and rc.alarm_store[0]["state"] == "PENDING"
out = rc.run_aggregate(d, NOW + timedelta(hours=1))                   # run 2, same data: OPEN + one notification, still one alarm
assert len(rc.alarm_store) == 1 and rc.alarm_store[0]["state"] == "OPEN" and len(rc.notified) == 1
print("runner aggregate flow: ok")

import detail_recon as dr
rc = fake_recon(); rc.detail_res_t, rc.audit_t = "resT", "aud"
assert isinstance(rc.detail, dr.DetailRecon) and rc.detail is rc.detail, "the runner exposes the Detail Recon service (tests/test_recon_detail_engine.py covers it)"
print("runner detail flow: ok")
print("ALL RECON CHECKS PASSED")
