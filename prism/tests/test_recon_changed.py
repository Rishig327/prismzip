"""Recon on the aggregate tables: hourly / daily / weekly / monthly windows, 'changed windows only', and the re-acknowledge alarm rules.   python tests/test_recon_changed.py"""
import copy, json, sys, types
from datetime import datetime, timedelta, timezone
import _paths  # noqa: F401

class P:
    def __init__(self, *a, **k): self.a, self.k = a, k
bq = types.ModuleType("google.cloud.bigquery")
for n in ("ScalarQueryParameter", "ArrayQueryParameter", "StructQueryParameter", "ConnectionProperty", "EncryptionConfiguration", "QueryJobConfig", "Client"): setattr(bq, n, P)
stg = types.ModuleType("google.cloud.storage"); stg.Client = P
g, gc = types.ModuleType("google"), types.ModuleType("google.cloud"); gc.bigquery, gc.storage = bq, stg; g.cloud = gc
for name, m in (("google", g), ("google.cloud", gc), ("google.cloud.bigquery", bq), ("google.cloud.storage", stg)): sys.modules[name] = m
import recon_logic as rl, recon_runner as rr

U = timezone.utc
RAW = {"recon_id": "pgw_vs_ncc", "grain": "HOUR", "trigger": "changed", "readiness_table": "p.VPDB_DAT.VP_T_AGG_READINESS", "lookback_days": 2, "settle_hours": 1,
       "side_a": {"table": "p.VPDB_DAT.VP_T_AGG_PGW", "window_expr": "window_hour", "source_types": ["PGW"]},
       "side_b": {"table": "p.VPDB_DAT.VP_T_AGG_NCC", "window_expr": "window_hour", "source_types": ["NCC"]},
       "dimensions": [{"name": "call_type", "a": "call_type", "b": "call_type"}],
       "measures": [{"name": "records", "a": "SUM(records)", "b": "SUM(records)"}]}
d = rl.validate_definition(RAW)

# ---- 1. definition rules and defaults
assert d["trigger"] == "changed" and d["required_runs"] == 1 and d["gate_on_pending_files"] is False, "changed mode: no 'second look', no in-flight gating"
legacy = rl.validate_definition({k: v for k, v in RAW.items() if k not in ("trigger", "readiness_table")})
assert legacy["trigger"] == "schedule" and legacy["required_runs"] == 2 and legacy["gate_on_pending_files"] is True, "existing definitions behave as before"
for over, expect in (({"trigger": "sometimes"}, "trigger must be"), ({"readiness_table": None}, "needs readiness_table"), ({"grain": "YEAR"}, "HOUR, DAY, WEEK or MONTH")):
    try: rl.validate_definition({**RAW, **over}); raise SystemExit(f"accepted {over}")
    except ValueError as e: assert expect in str(e), str(e)
for gr in ("HOUR", "DAY", "WEEK", "MONTH"): rl.validate_definition({**RAW, "grain": gr})
print("1 definition: trigger / readiness_table checked, defaults for changed mode, old definitions unchanged, all four grains valid: ok")

# ---- 2. windows
t = datetime(2026, 11, 18, 15, 42, 7, tzinfo=U)                                 # a Wednesday
assert rl.floor_window(t, "HOUR") == datetime(2026, 11, 18, 15, tzinfo=U) and rl.floor_window(t, "DAY") == datetime(2026, 11, 18, tzinfo=U)
assert rl.floor_window(t, "WEEK") == datetime(2026, 11, 16, tzinfo=U), "weeks start on Monday"
assert rl.floor_window(t, "MONTH") == datetime(2026, 11, 1, tzinfo=U)
assert rl.window_end(datetime(2026, 11, 16, tzinfo=U), "WEEK") == datetime(2026, 11, 23, tzinfo=U)
assert rl.window_end(datetime(2026, 11, 1, tzinfo=U), "MONTH") == datetime(2026, 12, 1, tzinfo=U) and rl.window_end(datetime(2026, 12, 1, tzinfo=U), "MONTH") == datetime(2027, 1, 1, tzinfo=U)
assert rl.window_end(datetime(2026, 2, 1, tzinfo=U), "MONTH") == datetime(2026, 3, 1, tzinfo=U)
frm, to = rl.window_range(d, t)                                                 # hourly, settle 1 h, lookback 2 days
assert to == datetime(2026, 11, 18, 14, tzinfo=U) and frm == datetime(2026, 11, 16, tzinfo=U)
w = rl.validate_definition({**RAW, "grain": "WEEK", "lookback_days": 21, "settle_hours": 6}); frm, to = rl.window_range(w, t)
assert to == datetime(2026, 11, 16, tzinfo=U) and frm == datetime(2026, 10, 26, tzinfo=U), "a week is only looked at once it has closed"
m = rl.validate_definition({**RAW, "grain": "MONTH", "lookback_days": 70, "settle_hours": 6}); frm, to = rl.window_range(m, t)
assert to == datetime(2026, 11, 1, tzinfo=U) and frm == datetime(2026, 9, 1, tzinfo=U), "the running month is not evaluated"
early = datetime(2026, 11, 16, 3, tzinfo=U)                                     # Monday 03:00, settle 6 h: last week is not settled yet
assert rl.window_range(w, early)[1] == datetime(2026, 11, 9, tzinfo=U)
print("2 hour / day / week (Monday) / month windows; weeks and months only once closed + settle time: ok")

# ---- 3. SQL
sql = rl.build_aggregate_sql(d, "res", windows=True)
assert sql.count("IN UNNEST(@windows)") == 3, "both sides and the delete scope are limited to the due windows"
assert "TIMESTAMP_TRUNC(window_hour, HOUR) AS window_start" in sql and "FROM `p.VPDB_DAT.VP_T_AGG_PGW`" in sql and "FROM `p.VPDB_DAT.VP_T_AGG_NCC`" in sql
assert "@windows" not in rl.build_aggregate_sql(d, "res"), "the scheduled mode is unchanged"
assert "WEEK(MONDAY)" in rl.build_aggregate_sql(w, "res") and "TIMESTAMP_TRUNC(window_hour, MONTH)" in rl.build_aggregate_sql(m, "res")
assert "window_start IN UNNEST(@windows)" in rl.build_key_results_sql("res", True) and "@windows" not in rl.build_key_results_sql("res")
assert "window_start IN UNNEST(@windows)" in rl.build_evaluated_sql("res", True) and "@windows" not in rl.build_evaluated_sql("res")
dirty = rl.build_dirty_sql(d, "res")
for frag in ("FROM `p.VPDB_DAT.VP_T_AGG_READINESS`", "source_type IN UNNEST(@sources)", "TIMESTAMP_TRUNC(window_hour, HOUR) AS window_start", "MAX(changed_at) AS last_change",
             "MAX(computed_at) AS last_eval", "FROM `res`", "e.last_eval IS NULL OR c.last_change > e.last_eval"):
    assert frag in dirty, frag
assert "WEEK(MONDAY)" in rl.build_dirty_sql(w, "res") and "MONTH" in rl.build_dirty_sql(m, "res"), "an hour of new data marks its whole week / month"
print("3 SQL: due windows only, week / month truncation, dirty-window query over the readiness table: ok")

# ---- 4. alarm rules for changed windows (per dimension key; full rules in tests/test_recon_alarms.py)
W = datetime(2026, 11, 18, 10, tzinfo=U); W2 = W + timedelta(hours=1); NOW = datetime(2026, 11, 19, 6, tzinfo=U)
KEY = json.dumps({"call_type": "DATA"}); H = rl.dim_key_hash(KEY)
def kr(w=W): return {(w, KEY): [{"window_start": w, "dim_key": KEY, "measure": "records", "a_value": 10.0, "b_value": 8.0, "diff": -2.0, "diff_pct": 20.0,
                                 "a_rows": 1, "b_rows": 1, "status": "MISMATCH", "run_id": "X", "computed_at": NOW}]}
ids = iter(f"A{i}" for i in range(50)); nid = lambda r, w, kh: next(ids)
def run(existing, results, evaluated, rid="R"): return rl.plan_alarm_changes(d, existing, results, evaluated, NOW, rid, new_id=nid)
pl = run({}, kr(), {W})
assert len(pl["new"]) == 1 and pl["new"][0]["state"] == "OPEN" and pl["new"][0]["acknowledged_by"] is None and pl["notify"] == pl["new"], "new breach: OPEN at once, notified"
a1 = pl["new"][0]
acked = dict(a1, state="ACKNOWLEDGED", acknowledged_by="alice", acknowledged_at=NOW)
pl = run({(W, H): acked}, kr(), {W}, "R2")
old, rb = pl["dirty"][0]; new = pl["new"][0]
assert old["alarm_id"] == acked["alarm_id"] and old["state"] == "DIRTY" and rb == new["alarm_id"], "the old (even acknowledged) alarm becomes DIRTY, linked to its replacement"
assert new["state"] == "OPEN" and new["acknowledged_by"] is None and pl["notify"] == [new], "a NEW alarm that has to be acknowledged again"
pl = run({(W, H): a1}, {}, {W}, "R3"); assert pl["dirty"][0][0]["state"] == "DIRTY" and pl["new"] == [], "fixed by the new data: DIRTY, no new alarm, NOT resolved"
sup = dict(a1, state="SUPPRESSED"); assert run({(W, H): sup}, kr(), {W}, "R4") == {"dirty": [], "new": [], "touched": [], "items": [], "notify": []}, "suppressed stays suppressed"
assert run({(W, H): a1}, {}, set()) == {"dirty": [], "new": [], "touched": [], "items": [], "notify": []}, "a window that was not re-evaluated is not touched"
pl = run({(W, H): dict(a1, state="RESOLVED")}, kr(), {W}, "R5"); assert len(pl["new"]) == 1 and pl["new"][0]["state"] == "OPEN" and pl["dirty"] == [], "a breach after RESOLVED is a new alarm"
pl = run({(W, H): a1}, {**kr(W2)}, {W, W2}, "R6"); assert [x[0]["state"] for x in pl["dirty"]] == ["DIRTY"] and pl["new"][0]["window_start"] == W2, "windows are handled independently"
print("4 alarms: re-evaluated breach = old DIRTY + new OPEN to acknowledge again; clean = DIRTY (never auto-resolved); suppressed / untouched windows stay: ok")

# ---- 5. runner flow
class Row:
    def __init__(self, **k): self.__dict__.update(k)
    def items(self): return self.__dict__.items()
def fake(due=(), breached_rows=(), evaluated=(), alarms=()):
    r = rr.Recon.__new__(rr.Recon)
    r.result_t, r.alarm_t, r.req_t, r.sum_t, r.sample_t, r.reg_t, r.item_t = "res", "alm", "req", "sum", "smp", "reg", "itm"
    r.notified, r.executed, r.queries, r.alarm_store = [], [], [], list(alarms)
    r.notify_fn = lambda a: r.notified.append((a["state"], a["alarm_id"]))
    def _rows(sql, params=None):
        r.queries.append(sql.split("\n")[0][:40])
        if "WITH changed AS" in sql: return [Row(window_start=x) for x in due]
        if "QUALIFY MAX(IF(status" in sql: return [Row(**x) for x in breached_rows]
        if "SELECT DISTINCT window_start" in sql: return [Row(window_start=x) for x in evaluated]
        if "FROM `alm` WHERE recon_id" in sql: return [Row(**a) for a in r.alarm_store if a["state"] in rl.ACTIVE]
        return []
    r._rows = _rows
    r._run = lambda sql, params=None, max_bytes=None: (r.executed.append((("MERGE" if sql.startswith("MERGE") else sql[:20]), params)) or Row(num_dml_affected_rows=1))
    r._dry = lambda sql, params=None: 1234
    def _apply_plan(recon_id, plan, evaluated):
        by = {a["alarm_id"]: a for a in r.alarm_store}
        for a, _ in plan["dirty"]: by[a["alarm_id"]] = a
        for a in plan["new"] + plan["touched"]: by[a["alarm_id"]] = a
        r.alarm_store[:] = list(by.values())
    r._apply_plan = _apply_plan
    return r
NOW2 = datetime(2026, 11, 19, 6, 30, tzinfo=U)
# nothing changed: no MERGE, no alarm work, no query against the aggregate tables
r = fake(); out = r.run_aggregate(d, now=NOW2)
assert out["windows_due"] == 0 and "skipped" in out and not r.executed and r.queries == ["WITH changed AS ("], (out, r.executed, r.queries)
# two windows changed: ONE merge limited to them, only those windows evaluated
due = [W, W + timedelta(hours=5)]
BR = [x for v in kr().values() for x in v]
r = fake(due=due, breached_rows=BR, evaluated=due)
out = r.run_aggregate(d, now=NOW2)
assert out["windows_due"] == 2 and out["windows_evaluated"] == 2 and out["keys_breached"] == 1 and out["alarms_notified"] == 1 and len(r.executed) == 1
params = {p.a[0]: p.a for p in r.executed[0][1]}
assert params["windows"][2] == due and params["from_ts"][2] == W and params["to_ts"][2] == due[1] + timedelta(hours=1), "reads only the partitions the due windows need"
assert params["provisional"][2] is False and r.notified and r.notified[0][0] == "OPEN"
# the same breach again after more data: old alarm superseded, new one raised
first = r.alarm_store[0]; r.alarm_store[:] = [dict(first, state="ACKNOWLEDGED", acknowledged_by="alice")]
r2 = fake(due=[W], breached_rows=BR, evaluated=[W], alarms=r.alarm_store)
r2.run_aggregate(d, now=NOW2 + timedelta(hours=1))
states = sorted(a["state"] for a in r2.alarm_store); assert states == ["DIRTY", "OPEN"] and r2.notified[0][0] == "OPEN", states
# the scheduled mode of an existing definition still evaluates the whole lookback and never asks the readiness table
r3 = fake(); out = r3.run_aggregate(legacy, now=NOW2)
assert "WITH changed AS (" not in r3.queries and len(r3.executed) == 1 and "windows_due" not in out
# dry run: costs the MERGE for the due windows, writes nothing
r4 = fake(due=due); out = r4.run_aggregate(d, now=NOW2, dry_run=True)
assert out["dry_run"] and out["bytes"] == 1234 and out["windows"] == due and not r4.executed
print("5 runner: nothing changed = no work; changed windows = one MERGE + evaluation of those windows; re-breach makes the old alarm DIRTY; schedule mode and dry run unchanged: ok")
print("ALL RECON CHANGED-MODE CHECKS PASSED")
