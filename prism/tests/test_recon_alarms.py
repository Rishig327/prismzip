"""Alarm model: identity per recon x window x dimension key, measure priority, full item snapshot, DIRTY lifecycle, no item cap, idempotency.
Offline (no GCP).   python tests/test_recon_alarms.py"""
import json, sys, types
from datetime import datetime, timedelta, timezone
import _paths  # noqa: F401

class P:
    def __init__(self, *a, **k): self.a, self.k = a, k
bq = types.ModuleType("google.cloud.bigquery")
for n in ("ScalarQueryParameter", "ArrayQueryParameter", "StructQueryParameter", "ConnectionProperty", "EncryptionConfiguration", "QueryJobConfig", "Client"): setattr(bq, n, P)
# the REAL client rejects ARRAY<STRUCT> parameters without an element type when the list is empty, so the fakes below record the type and enforce that rule
class ArrP:
    def __init__(self, name, typ, values):
        if typ == "STRUCT" and not values:
            raise ValueError("Missing detailed struct item type info for an empty array, please provide a StructQueryParameterType instance.")
        self.name, self.typ, self.values = name, typ, values
        self.a = (name, typ, values)
class ScalarT:
    def __init__(self, type_, name=None): self.type_, self.name = type_, name
class StructT:
    def __init__(self, *fields): self.fields = fields
bq.ArrayQueryParameter, bq.ScalarQueryParameterType, bq.StructQueryParameterType = ArrP, ScalarT, StructT
stg = types.ModuleType("google.cloud.storage"); stg.Client = P
g, gc = types.ModuleType("google"), types.ModuleType("google.cloud"); gc.bigquery, gc.storage = bq, stg; g.cloud = gc
for name, m in (("google", g), ("google.cloud", gc), ("google.cloud.bigquery", bq), ("google.cloud.storage", stg)): sys.modules[name] = m
import recon_logic as rl, recon_runner as rr

U = timezone.utc
W = datetime(2026, 11, 18, 10, tzinfo=U); W2 = W + timedelta(hours=1); T0 = datetime(2026, 11, 19, 6, tzinfo=U)
RAW = {"recon_id": "r1", "grain": "HOUR", "lookback_days": 2, "settle_hours": 1,
       "side_a": {"table": "p.d.A", "window_expr": "window_hour", "source_types": ["A"], "label": "PGW"},
       "side_b": {"table": "p.d.B", "window_expr": "window_hour", "source_types": ["B"], "label": "NCC"},
       "dimensions": [{"name": "country", "a": "country", "b": "country"}, {"name": "apn", "a": "apn", "b": "apn"}],
       "measures": [{"name": "count", "a": "SUM(records)", "b": "SUM(records)", "priority": 1},
                    {"name": "volume", "a": "SUM(vol)", "b": "SUM(vol)", "priority": 2, "label": "Volume"},
                    {"name": "charge", "a": "SUM(chg)", "b": "SUM(chg)", "priority": 3}]}
d = rl.validate_definition(RAW)

def key(country, apn): return json.dumps({"country": country, "apn": apn}, separators=(",", ":"))
def rows(k, count="OK", volume="OK", charge="OK", w=W, a_rows=5, b_rows=5, run="RUN"):
    out = []
    for m, st in (("count", count), ("volume", volume), ("charge", charge)):
        bad = st != "OK"
        out.append({"window_start": w, "dim_key": k, "measure": m, "a_value": 100.0, "b_value": 90.0 if bad else 100.0, "diff": -10.0 if bad else 0.0,
                    "diff_pct": 10.0 if bad else 0.0, "a_rows": a_rows, "b_rows": b_rows, "status": st if bad else "MATCH", "run_id": run, "computed_at": T0})
    return out
def res(*groups):
    out = {}
    for rs in groups: out[(rs[0]["window_start"], rs[0]["dim_key"])] = rs
    return out

class Store:
    """Mimics what build_apply_sql does to recon_alarm / recon_alarm_item."""
    def __init__(self): self.alarms, self.items = {}, []
    def apply(self, plan):
        for a, rb in plan["dirty"]:
            cur = self.alarms.get(a["alarm_id"])
            if cur and cur["state"] in rl.ACTIVE: cur.update(state="DIRTY", dirty_at=a["dirty_at"], replaced_by_alarm_id=rb)
        for a in plan["new"]: self.alarms.setdefault(a["alarm_id"], dict(a))
        for a in plan["touched"]:
            cur = self.alarms[a["alarm_id"]]
            if cur["state"] in rl.ACTIVE: cur.update(state=a["state"], breach_runs=a["breach_runs"], last_seen_at=a["last_seen_at"], notified_at=a["notified_at"])
        have = {(i["alarm_id"], i["measure"]) for i in self.items}
        self.items += [i for i in plan["items"] if (i["alarm_id"], i["measure"]) not in have]
    def existing(self):
        ex, stray = {}, []
        for a in sorted(self.alarms.values(), key=lambda a: a["first_raised_at"], reverse=True):
            if a["state"] in rl.ACTIVE + ("SUPPRESSED",):
                ident = (a["window_start"], a.get("dim_key_hash"))
                if ident in ex: stray.append(a)
                else: ex[ident] = a
        return ex, stray
    def active(self, w=None): return [a for a in self.alarms.values() if a["state"] in rl.ACTIVE and (w is None or a["window_start"] == w)]

def evaluate(st, results, run, now=T0, evaluated=None, d=d, **kw):
    ex, stray = st.existing()
    plan = rl.plan_alarm_changes(d, ex, results, evaluated if evaluated is not None else {W}, now, run, stray=tuple(stray), **kw)
    st.apply(plan); return plan

# ---- 1 definition: priorities, default, validation
assert [m["priority"] for m in d["measures"]] == [1, 2, 3] and d["measures"][0]["label"] == "Count" and d["measures"][2]["label"] == "Charge"
legacy = rl.validate_definition({**RAW, "measures": [{"name": "a_m", "a": "SUM(x)", "b": "SUM(x)"}, {"name": "b_m", "a": "SUM(y)", "b": "SUM(y)"}]})
assert [m["priority"] for m in legacy["measures"]] == [1, 2], "a definition without priorities: measure order is the priority"
for bad in (0, -1, "1", 1.5, True):
    try: rl.validate_definition({**RAW, "measures": [{**RAW["measures"][0], "priority": bad}]}); raise SystemExit(f"accepted priority {bad!r}")
    except ValueError as e: assert "priority" in str(e)
print("1 priority: configurable, default = list order, bad values refused: ok")

# ---- 2 one alarm per key, separate keys, measure priority decides name
k1, k2 = key("UK", "internet"), key("DE", "internet")
st = Store(); p = evaluate(st, res(rows(k1, count="MISMATCH", volume="MISMATCH"), rows(k2, volume="MISMATCH")), "R1")
assert len(p["new"]) == 2 and len(st.active()) == 2, "different dimension keys = separate alarms; two breached measures of one key = one alarm"
a1 = next(a for a in p["new"] if a["dim_key"] == k1); a2 = next(a for a in p["new"] if a["dim_key"] == k2)
assert a1["alarm_name"] == "Count Mismatch" and a1["priority"] == 1 and a1["driving_measure"] == "count", "Count P1 + Volume P2 breach -> Count Mismatch, priority 1"
assert a2["alarm_name"] == "Volume Mismatch" and a2["priority"] == 2, "Count passes, Volume breaches -> Volume Mismatch"
r3 = rl.validate_definition({**RAW, "measures": [{**m, "priority": {"count": 3, "volume": 1, "charge": 2}[m["name"]]} for m in RAW["measures"]]})
st3 = Store(); p3 = evaluate(st3, res(rows(k1, count="MISMATCH", volume="MISMATCH")), "R1", d=r3)
assert p3["new"][0]["alarm_name"] == "Volume Mismatch" and p3["new"][0]["priority"] == 1, "reordered priorities change the winner"
tie = rl.validate_definition({**RAW, "measures": [{**m, "priority": 1} for m in RAW["measures"]]})
assert evaluate(Store(), res(rows(k1, volume="MISMATCH", charge="MISMATCH")), "R1", d=tie)["new"][0]["driving_measure"] == "volume", "equal priority: definition order"
assert len({a["alarm_id"] for a in p["new"]}) == 2 and a1["dim_key_hash"] == rl.dim_key_hash(k1) != a2["dim_key_hash"]
print("2 identity per window x key; one alarm for several breached measures; highest priority names the alarm: ok")

# ---- 3 items: every configured measure, OK ones included, snapshot fields
items = [i for i in p["items"] if i["alarm_id"] == a2["alarm_id"]]
assert sorted(i["measure"] for i in items) == ["charge", "count", "volume"] and {i["measure"]: i["item_status"] for i in items} == {"count": "OK", "volume": "BREACHED", "charge": "OK"}
v = next(i for i in items if i["measure"] == "volume")
for f in rl.ITEM_COLS: assert f in v, f
assert v["a_value"] == 100.0 and v["b_value"] == 90.0 and v["diff"] == -10.0 and v["diff_pct"] == 10.0 and v["deviation_abs"] == 10.0 and v["deviation_pct"] == 10.0
assert v["threshold_abs"] == 0.0 and v["threshold_pct"] == 0.0 and v["dim_key"] == k2 and json.loads(v["dim_values"]) == {"country": "DE", "apn": "internet"}
assert v["result_run_id"] == "RUN" and v["result_computed_at"] == T0 and v["evaluated_at"] == T0 and v["recon_id"] == "r1" and v["window_start"] == W
print("3 items: all configured measures (BREACHED and OK) with values, thresholds, deviation and result linkage: ok")

# ---- 4 alarm types from source presence; no MIXED
for kw, want in (({}, "MISMATCH"), ({"a_rows": None}, "MISSING_IN_A"), ({"b_rows": None}, "MISSING_IN_B")):
    pl = evaluate(Store(), res(rows(k1, count="MISMATCH" if not kw else "MISSING", **kw)), "R")
    assert pl["new"][0]["alarm_type"] == want and pl["new"][0]["alarm_type"] in rl.ALARM_TYPES
assert rl.ALARM_TYPES == ("MISMATCH", "MISSING_IN_A", "MISSING_IN_B") and "MIXED" not in json.dumps(rl.ALARM_TYPES)
miss = evaluate(Store(), res(rows(k1, count="MISSING_IN_B", volume="MISSING_IN_B", charge="MISSING_IN_B", b_rows=None)), "R")["new"][0]
assert miss["alarm_name"] == "Count Missing in NCC" and miss["severity"] == "HIGH"
print("4 alarm types MISMATCH / MISSING_IN_A / MISSING_IN_B from source presence; MIXED does not exist: ok")

# ---- 5 lifecycle: DIRTY chain (changed mode = new data every time)
dc = rl.validate_definition({**RAW, "trigger": "changed", "readiness_table": "p.d.R"})
ids = iter(f"ALM{i:03d}" for i in range(1, 99)); nid = lambda r, w, kh: next(ids)
st = Store()
def run(results, n, **kw): return evaluate(st, results, f"RUN{n}", now=T0 + timedelta(hours=n), d=dc, new_id=nid, **kw)
run(res(rows(k1, count="MISMATCH")), 1);  assert [(a["alarm_id"], a["state"]) for a in st.alarms.values()] == [("ALM001", "OPEN")]
run(res(rows(k1, count="MISMATCH", run="X")), 2); S = {i: a["state"] for i, a in st.alarms.items()}
assert S == {"ALM001": "DIRTY", "ALM002": "OPEN"}, "same measure / same name again: old DIRTY, new OPEN"
run(res(rows(k1, count="MISMATCH", run="Y")), 3); assert {i: a["state"] for i, a in st.alarms.items()} == {"ALM001": "DIRTY", "ALM002": "DIRTY", "ALM003": "OPEN"}
run(res(rows(k1, volume="MISMATCH", run="Z")), 4)
assert {i: a["state"] for i, a in st.alarms.items()} == {"ALM001": "DIRTY", "ALM002": "DIRTY", "ALM003": "DIRTY", "ALM004": "OPEN"} and st.alarms["ALM004"]["alarm_name"] == "Volume Mismatch"
assert st.alarms["ALM003"]["replaced_by_alarm_id"] == "ALM004" and st.alarms["ALM003"]["dirty_at"] is not None
assert len(st.active()) == 1, "at most one actionable alarm per identity"
# acknowledged is replaced too; a clean re-evaluation = DIRTY and no new alarm
st.alarms["ALM004"]["state"] = "ACKNOWLEDGED"
p = run(res(), 5); assert p["new"] == [] and st.alarms["ALM004"]["state"] == "DIRTY" and not st.active(), "no breach: previous alarm DIRTY, nothing created"
print("5 lifecycle: ALM001..ALM004 chain, ACKNOWLEDGED replaced, clean re-evaluation = DIRTY and no new alarm: ok")

# ---- 6 RESOLVED permanent
st = Store(); run(res(rows(k1, count="MISMATCH")), 1)
aid = next(iter(st.alarms)); st.alarms[aid]["state"] = "RESOLVED"; st.alarms[aid]["resolved_at"] = T0
before = dict(st.alarms[aid]); p = run(res(), 2)
assert st.alarms[aid] == before and p["dirty"] == [], "a clean evaluation neither resolves nor touches a RESOLVED alarm (and nothing auto-resolves)"
p = run(res(rows(k1, count="MISMATCH")), 3)
assert st.alarms[aid] == before and len(p["new"]) == 1 and p["new"][0]["state"] == "OPEN" and p["dirty"] == [], "a future breach creates a NEW alarm; the resolved one is untouched"
st = Store(); run(res(rows(k1, count="MISMATCH")), 1); assert next(iter(st.alarms.values()))["state"] == "OPEN"
p = run(res(), 2); assert all(a["state"] != "RESOLVED" for a in st.alarms.values()), "never auto-resolved"
print("6 RESOLVED stays RESOLVED, new breach = new alarm, no automatic resolution: ok")

# ---- 7 schedule mode: PENDING / required_runs preserved; unchanged data is not a new alarm
ds = rl.validate_definition(RAW); assert ds["required_runs"] == 2
st = Store(); ids2 = iter(f"S{i}" for i in range(50)); nid2 = lambda r, w, kh: next(ids2)
def srun(results, n, **kw): return evaluate(st, results, f"RUN{n}", now=T0 + timedelta(hours=n), d=ds, new_id=nid2, **kw)
p = srun(res(rows(k1, count="MISMATCH")), 1); assert st.alarms["S0"]["state"] == "PENDING" and p["notify"] == []
p = srun(res(rows(k1, count="MISMATCH")), 2)
assert len(st.alarms) == 1 and st.alarms["S0"]["state"] == "OPEN" and st.alarms["S0"]["breach_runs"] == 2 and len(p["notify"]) == 1, "same data twice: PENDING -> OPEN (required_runs), still one alarm"
p = srun(res(rows(k1, count="MISMATCH")), 3); assert st.alarms["S0"]["state"] == "OPEN" and p["notify"] == [] and len(st.alarms) == 1, "no repeat notification, no alarm churn"
p = srun(res(rows(k1, count="MISMATCH", run="B")), 4)
assert len(st.alarms) == 1, "same numbers (only the recon run id differs) is still the same evaluation"
chg = rows(k1, count="MISMATCH"); chg[0]["b_value"] = 80.0
p = srun(res(chg), 5); assert st.alarms["S0"]["state"] == "DIRTY" and st.alarms["S1"]["state"] == "OPEN" and st.alarms["S1"]["breach_runs"] == 5, "different numbers: DIRTY + new alarm that carries the run count"
st2 = Store(); ids3 = iter(range(50)); p = evaluate(st2, res(rows(k1, count="MISMATCH")), "R1", d=ds, new_id=lambda r, w, kh: f"N{next(ids3)}")
chg = rows(k1, count="MISMATCH"); chg[0]["b_value"] = 1.0
p = evaluate(st2, res(chg), "R2", d=ds, new_id=lambda r, w, kh: f"N{next(ids3)}"); assert [(a["state"], a["breach_runs"]) for a in st2.alarms.values()] == [("DIRTY", 1), ("OPEN", 2)], "PENDING alarm, breach seen again with new numbers: DIRTY + new alarm carrying the run count, so required_runs (2) is reached"
assert evaluate(Store(), res(rows(k1, count="MISMATCH")), "R", d=rl.validate_definition({**RAW, "required_runs": 1}))["new"][0]["state"] == "OPEN"
# suppressed keys are left alone; provisional runs change nothing; other windows untouched
st = Store(); srun(res(rows(k1, count="MISMATCH")), 1)
sid = next(iter(st.alarms)); st.alarms[sid]["state"] = "SUPPRESSED"
p = srun(res(rows(k1, count="MISMATCH", volume="MISMATCH")), 2); assert p["new"] == [] and p["dirty"] == []
assert evaluate(Store(), res(rows(k1, count="MISMATCH")), "R", d=ds, provisional=True) == {"dirty": [], "new": [], "touched": [], "items": [], "notify": []}
st = Store(); evaluate(st, res(rows(k1, count="MISMATCH")), "R1"); p = evaluate(st, res(), "R2", evaluated={W2}); assert p["dirty"] == [], "a window that was not re-evaluated is not touched"
print("7 schedule mode: required_runs / PENDING kept, unchanged data = no new alarm, suppressed + provisional + untouched windows: ok")

# ---- 8 legacy per-window alarms
legacy_alarm = {"alarm_id": "OLD", "recon_id": "r1", "window_start": W, "state": "OPEN", "severity": "HIGH", "breach_runs": 2, "first_raised_at": T0 - timedelta(days=1),
                "dim_key_hash": None, "dim_key": None}
p = rl.plan_alarm_changes(d, {(W, None): legacy_alarm}, res(rows(k1, count="MISMATCH")), {W}, T0, "R9")
assert [a["alarm_id"] for a, _ in p["dirty"]] == ["OLD"] and len(p["new"]) == 1, "a legacy window alarm becomes DIRTY on re-evaluation; per-key alarms replace it"
print("8 alarms of the earlier per-window model are retired safely: ok")

# ---- 9 historical rendering follows the current definition
old_items = [i for i in items]
def render(item_rows, definition):
    by = {i["measure"]: i for i in item_rows}
    return [{"measure": m["name"], "label": m["label"], "a_value": (by.get(m["name"]) or {}).get("a_value")} for m in definition["measures"]]
cur = rl.validate_definition({**RAW, "measures": [RAW["measures"][0], {"name": "newm", "a": "SUM(n)", "b": "SUM(n)"}]})   # volume/charge removed, newm added
out = render(old_items, cur); assert [o["measure"] for o in out] == ["count", "newm"] and out[1]["a_value"] is None, "new field blank, removed fields not rendered"
print("9 historical alarm rendered with the current definition (new = blank, removed = hidden): ok")

# ---- 10 no item cap: thousands of items, batched into chunks
big = {}
for n in range(1200):                                               # 1200 breached keys x 3 measures = 3600 items (> 500)
    k = key("C%d" % n, "x"); big[(W, k)] = rows(k, count="MISMATCH")
st = Store(); p = evaluate(st, big, "BIG")
assert len(p["new"]) == 1200 and len(p["items"]) == 3600 == len(st.items) and len(st.active()) == 1200, "no 500 cap on alarms or items"
r = rr.Recon.__new__(rr.Recon); r.alarm_t, r.item_t = "alm", "itm"; sent = []
class Job:
    session_info = types.SimpleNamespace(session_id="SID")
def fake_run(sql, params=None, max_bytes=None, session_id=None, create_session=False):
    sent.append((sql, params, session_id, create_session)); return Job()
r._run = fake_run
r._apply_plan("r1", p, {W})
stm = [x[0] for x in sent]
assert stm[0] == "BEGIN TRANSACTION;" and sent[0][3] and stm[-1] == "COMMIT TRANSACTION;" and all(x[2] == "SID" for x in sent[1:]), "one transaction, one session"
assert sum(len(x[1][0].a[2]) for x in sent if "UNNEST(@items)" in x[0]) == 3600, "every item written"
assert sum(len(x[1][0].a[2]) for x in sent if "UNNEST(@alarms)" in x[0]) == 1200, "every alarm written"
assert any(x[0].startswith("ASSERT") for x in sent), "duplicate-actionable-alarm ASSERT runs before COMMIT" and stm.index(next(m for m in stm if m.startswith("ASSERT"))) < len(stm) - 1
assert sum("UNNEST(@items)" in m for m in stm) >= 2 and all(len(x[1][0].a[2]) <= rl.ITEM_BATCH for x in sent if "UNNEST(@items)" in x[0]), "items batched"
assert all(len(x[1]) == 1 or x[0].startswith("ASSERT") for x in sent[1:-1]), "one array parameter per statement"
assert not any("UPDATE `alm`" in x[0] for x in sent), "nothing to mark DIRTY = no statement (and so no untyped empty array)"
ap = next(x[1][0] for x in sent if "UNNEST(@alarms)" in x[0]); assert isinstance(ap.typ, StructT) and [f.name for f in ap.typ.fields] == rl.ALARM_COLS, "arrays carry their struct type"
# ---- request size: a big run is split by BYTES (BigQuery returns HTTP 413 above ~10 MB per request), no row lost
fat = [{"alarm_id": "A%06d" % i, "dim_key": "x" * 3000, **{c: "v" for c in rl.ITEM_COLS if c not in ("alarm_id", "dim_key")}} for i in range(3000)]
ch = rl.chunk_by_size(fat, rl.ITEM_COLS)
assert sum(map(len, ch)) == 3000 and len(ch) > 2 and all(sum(len(c) + 40 + len(str(x.get(c))) for c in rl.ITEM_COLS for x in cc) <= rl.REQUEST_BUDGET_BYTES + 4000 for cc in ch), "chunks stay under the request budget"
assert rl.chunk_by_size([], rl.ITEM_COLS) == []
# ---- failure inside the transaction: ROLLBACK, error re-raised
sent.clear(); n = [0]
def boom(sql, params=None, max_bytes=None, session_id=None, create_session=False):
    sent.append(sql)
    if "UNNEST(@alarms)" in sql: raise RuntimeError("413")
    return Job()
r._run = boom
try: r._apply_plan("r1", p, {W}); raise SystemExit("error was swallowed")
except RuntimeError: pass
assert sent[-1] == "ROLLBACK TRANSACTION;" and "COMMIT TRANSACTION;" not in sent, "failed write rolls back"
# ---- empty `alarms` with a non-empty `dirty`
r._run = fake_run
sent.clear(); st2 = Store(); evaluate(st2, {(W, key("C", "x")): rows(key("C", "x"), count="MISMATCH")}, "R1")
p2 = evaluate(st2, {(W, key("C", "x")): rows(key("C", "x"))}, "R2")            # breach cleared -> DIRTY, no new alarm
r._apply_plan("r1", p2, {W}); assert any("UPDATE `alm`" in x[0] and len(x[1][0].a[2]) == 1 for x in sent) and not any("UNNEST(@alarms)" in x[0] for x in sent)
sent.clear(); r._apply_plan("r1", {"dirty": [], "new": [], "touched": [], "items": []}, {W}); assert sent == [] or [x[0] for x in sent][-1] == "COMMIT TRANSACTION;"
print("10 no 500-item cap: 3600 items in size-limited requests inside ONE session transaction, rollback on failure: ok")

# ---- 11 concurrency / idempotency
st = Store(); ex, _ = st.existing(); plan = rl.plan_alarm_changes(d, ex, res(rows(k1, count="MISMATCH")), {W}, T0, "RUN-A", stray=())
st.apply(plan); st.apply(plan)
assert len(st.alarms) == 1 and len(st.items) == 3, "applying the same plan twice (retry) writes nothing twice (deterministic alarm id + NOT MATCHED)"
ex, stray = st.existing(); again = rl.plan_alarm_changes(d, ex, res(rows(k1, count="MISMATCH")), {W}, T0, "RUN-A", stray=tuple(stray))
assert again["new"] == [] and again["touched"] == [] and again["dirty"] == [], "re-running the same recon run is a no-op"
dup = dict(next(iter(st.alarms.values())), alarm_id="DUP", first_raised_at=T0 - timedelta(hours=3)); st.alarms["DUP"] = dup
ex, stray = st.existing(); assert [a["alarm_id"] for a in stray] == ["DUP"]
p = rl.plan_alarm_changes(d, ex, res(), {W}, T0 + timedelta(hours=1), "RUN-B", stray=tuple(stray)); st.apply(p)
assert not st.active(), "a stray duplicate actionable alarm is cleaned up (DIRTY), never kept"
sql = rl.build_apply_steps("a", "i")["assert"]; assert "HAVING COUNT(*) > 1" in sql and "GROUP BY window_start, dim_key_hash" in sql, "transaction aborts if two actionable alarms would exist"
print("11 idempotent retry, stray duplicates cleaned, transaction ASSERT against duplicate active alarms: ok")

# ---- 12 SQL shape and operational exclusion of DIRTY
ks = rl.build_key_results_sql("res", True)
assert "QUALIFY MAX(IF(status != 'MATCH', 1, 0)) OVER (PARTITION BY window_start, dim_key) = 1" in ks and "window_start IN UNNEST(@windows)" in ks and "@windows" not in rl.build_key_results_sql("res")
ddl = open(_paths.ROOT + "/sql/ddl_recon.sql").read(); mig = open(_paths.ROOT + "/sql/ddl_recon_alarm_v2.sql").read()
view = ddl[ddl.index("CREATE OR REPLACE VIEW"):]; assert "state IN ('PENDING', 'OPEN', 'ACKNOWLEDGED')" in view and "DIRTY" not in view.split("WHERE")[1].split("ORDER")[0]
assert mig.count("ADD COLUMN IF NOT EXISTS") == 11 and "CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM.recon_alarm_item`" in mig and "kms_key_name" in mig
assert "DROP " not in mig.upper().replace("-- ", "") .split("OPTIONAL ROLLBACK")[0] and "DELETE FROM" not in mig.upper().split("OPTIONAL ROLLBACK")[0]
assert "SET state = 'DIRTY'" in mig and "WHERE state = 'SUPERSEDED'" in mig, "SUPERSEDED -> DIRTY, repeatable"
for c in rl.ALARM_COLS: assert c in ddl, c
for c in rl.ALARM_COLS[rl.ALARM_COLS.index("notified_at") + 1:]: assert c in mig, c      # the columns this release adds
for c in rl.ITEM_COLS: assert c in ddl, c
print("12 SQL: key-level result query, migration repeatable and non-destructive, views exclude DIRTY, DDL covers every written column: ok")
print("ALL ALARM MODEL CHECKS PASSED")
