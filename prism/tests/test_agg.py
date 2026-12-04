"""Hourly aggregate VP_T_AGG_<SOURCE>: definition checks, generated SQL, and the commit transaction (subtract / delete / insert / add / readiness, all in one session)."""
import sys, types
from datetime import datetime, timezone
import _paths  # noqa: F401

class P:
    def __init__(self, *a, **k): self.a, self.k = a, k
class SP(P):                                       # parameters keep name / type / value so the test can read them
    def __init__(self, name, typ, val): self.name, self.typ, self.val = name, typ, val
bq = types.ModuleType("google.cloud.bigquery")
for n in ("StructQueryParameter", "ConnectionProperty", "EncryptionConfiguration", "QueryJobConfig", "Client"): setattr(bq, n, P)
bq.ScalarQueryParameter = bq.ArrayQueryParameter = SP
stg = types.ModuleType("google.cloud.storage"); stg.Client = P
g, gc = types.ModuleType("google"), types.ModuleType("google.cloud"); gc.bigquery, gc.storage = bq, stg; g.cloud = gc
for name, m in (("google", g), ("google.cloud", gc), ("google.cloud.bigquery", bq), ("google.cloud.storage", stg)): sys.modules[name] = m
import agg_logic as al, file_tracker as ft

DEF = {"hour_expr": "SAFE.PARSE_TIMESTAMP('%Y-%m-%d-%H:%M:%S', STARTTIME)",
       "dimensions": [{"name": "call_type", "expr": "CALL_TYPE"}, {"name": "event_type", "expr": "EVENT_TYPE"}],
       "measures": [{"name": "data_volume", "expr": "MES_DATA_VOLUME"}, {"name": "charged", "expr": "CASE WHEN MES_CHARGED_AMOUNT > 0 THEN 1 ELSE 0 END"}]}

# ---- 1. definition rules
d = al.validate(DEF); assert d["hour_fallback"] == "TIMESTAMP(EVT_DATE)"
def bad(over, *expect):
    try: al.validate({**DEF, **over}); raise SystemExit(f"accepted {over}")
    except ValueError as e: assert all(x in str(e) for x in expect), (over, str(e))
bad({"hour_expr": ""}, "hour_expr is required")
bad({"dimensions": []}, "at least one dimension")
bad({"dimensions": [{"name": "records", "expr": "x"}]}, "reserved")
bad({"dimensions": [{"name": "a", "expr": "x"}, {"name": "A", "expr": "y"}]}, "unique")
bad({"measures": [{"name": "v", "expr": "SUM(x)"}]}, "per-row value, not an aggregate")
bad({"measures": [{"name": "v", "expr": "COUNT (x)"}]}, "per-row value")
bad({"dimensions": [{"name": "1bad", "expr": "x"}]}, "letters, digits")
bad({"hour_expr": "<COLUMN>"}, "PLACEHOLDER")
print("1 definition: required parts, reserved / duplicate / bad names, aggregates refused, placeholders refused: ok")

# ---- 2. names, DDL, SQL text
agg_t, ready_t = al.table_names("proj.VPDB_DAT.VP_T_EVENTS_DETAIL_PGW", "PGW")
assert (agg_t, ready_t) == ("proj.VPDB_DAT.VP_T_AGG_PGW", "proj.VPDB_DAT.VP_T_AGG_READINESS")
ddl = al.agg_ddl(agg_t, d, "KEY")
assert "window_hour TIMESTAMP NOT NULL" in ddl and "call_type STRING" in ddl and "records INT64 NOT NULL" in ddl and "data_volume FLOAT64" in ddl
assert "PARTITION BY DATE(window_hour)" in ddl and "CLUSTER BY call_type, event_type" in ddl and "kms_key_name = 'KEY'" in ddl
assert "file_id" not in ddl and "run_id" not in ddl and "loaded_at" not in ddl, "no per-load columns: the table stays small"
assert al.columns(d) == ["window_hour", "call_type", "event_type", "records", "data_volume", "charged"]
assert al.missing_columns(d, ["WINDOW_HOUR", "call_type", "records"]) == ["event_type", "data_volume", "charged"]
assert "ADD COLUMN IF NOT EXISTS event_type STRING" in al.alter_hints(agg_t, d, ["event_type"])[0] and "charged FLOAT64" in al.alter_hints(agg_t, d, ["charged"])[0]
add = al.add_sql(agg_t, "p.d.stg", d)
assert "FROM `p.d.stg` s JOIN UNNEST(@pairs)" in add and "GROUP BY 1, 2, 3" in add and "GROUP BY window_hour" not in add, "positional: safe when a dimension is named like a column"
assert "T.records = T.records + S.records" in add and "T.data_volume = IFNULL(T.data_volume, 0) + S.data_volume" in add and "WHEN NOT MATCHED THEN INSERT" in add
assert "TIMESTAMP_TRUNC(COALESCE((SAFE.PARSE_TIMESTAMP" in add and "(TIMESTAMP(EVT_DATE))), HOUR)" in add, "unparseable time falls back, no record is lost"
assert "IFNULL(NULLIF(TRIM(CAST((CALL_TYPE) AS STRING)), ''), 'UNKNOWN') AS call_type" in add, "NULL / empty dimension values become UNKNOWN (so MERGE can match them)"
sub = al.subtract_sql(agg_t, "p.d.det", d)
assert "FROM `p.d.det`" in sub and "file_id IN UNNEST(@gone) AND loaded_at >= @since" in sub and "WHEN MATCHED AND T.records - S.records <= 0 THEN DELETE" in sub
assert "T.records = T.records - S.records" in sub and "WHEN NOT MATCHED" not in sub, "subtracting never creates rows"
assert "'ADD'" in al.readiness_add_sql(ready_t, "p.d.stg", d) and "'SUBTRACT'" in al.readiness_subtract_sql(ready_t, "p.d.det", d)
assert "dry" not in al.check_sql("p.d.det", d) and "FROM `p.d.det`" in al.check_sql("p.d.det", d)
clash = al.validate({**DEF, "dimensions": [{"name": "EVENT_TYPE", "expr": "EVENT_TYPE"}, {"name": "RATING_GROUP", "expr": "RATING_GROUP"}]})
for sql in (al.add_sql(agg_t, "p.d.stg", clash), al.subtract_sql(agg_t, "p.d.det", clash), al.check_sql("p.d.det", clash)):
    assert "GROUP BY 1, 2, 3" in sql and "AS EVENT_TYPE" in sql, "a dimension named like its source column groups by position, never by the raw column"
print("2 table names, DDL (no file_id / run_id), ALTER hints, add / subtract / readiness SQL: ok")

# ---- 3. the commit transaction
R = types.SimpleNamespace
class Job:
    def __init__(self, n=None, sid=None): self.num_dml_affected_rows, self.session_info = n, R(session_id=sid)
def tracker(insert_rows=2, fail_on=None):
    t = ft.FileTracker.__new__(ft.FileTracker); t.reg, t.logt = "`reg`", "`log`"; t.log = []
    def _run(sql, params=None, session_id=None, create_session=False):
        s = " ".join(sql.split()); t.log.append((s, {p.name: p.val for p in (params or []) if hasattr(p, "name")}, session_id))
        if fail_on and fail_on in s: raise RuntimeError("aggregate failed")
        if s.startswith("BEGIN"): return Job(sid="S1")
        if s.startswith("INSERT INTO `p.d.det`"): return Job(insert_rows)
        if s.startswith("UPDATE `reg` T SET status='COMPLETED'"): return Job(2)
        return Job(0)
    t._run = _run
    t._rows = lambda sql, params=None: [R(file_id="F0"), R(file_id="F1")] if sql.startswith("SELECT file_id FROM") and "claimed_by=@run" in sql else \
        ([R(supersedes_file_id="OLD")] if "supersedes_file_id IS NOT NULL" in sql else [])
    return t
since = datetime(2026, 11, 1, tzinfo=timezone.utc)
tgt = ft.TargetConfig("p.d.det", "p.d.stg", agg_table=agg_t, readiness_table=ready_t, agg=d, agg_since=since)
items = [ft.CommitItem(R(file_id=f"F{i}", object_name=f"in/f{i}", base_name=f"f{i}", source_type="PGW"), 1, 1, 1, 0) for i in range(2)]
t = tracker(); t.commit_batch(tgt, "run7", items)
steps = [(s.split("(")[0].split(" USING")[0][:42], p, sid) for s, p, sid in t.log]
inside = [x for x in t.log if x[2] == "S1"]
kinds = [("MERGE-SUB" if "T.records - S.records" in s else "MERGE-ADD" if "T.records + S.records" in s else "RD-SUB" if "'SUBTRACT'" in s else "RD-ADD" if "'ADD'" in s
          else s.split()[0] + ("-DETAIL" if "det`" in s else "")) for s, p, sid in inside]
assert kinds == ["MERGE-SUB", "RD-SUB", "DELETE-DETAIL", "INSERT-DETAIL", "MERGE-ADD", "RD-ADD", "COMMIT"], kinds
sub_params = inside[0][1]; assert sub_params["gone"] == ["F0", "F1", "OLD"] and sub_params["since"] == since, "retried AND superseded files are subtracted"
assert inside[1][1]["src"] == "PGW" and inside[1][1]["run"] == "run7" and inside[1][1]["gone"] == ["F0", "F1", "OLD"]
add_params = inside[4][1]; assert "pairs" in add_params and inside[5][1]["run"] == "run7"
assert not any(x[2] == "S1" and "reg`" in x[0] for x in t.log), "registry is outside the transaction"
print("3 commit: subtract > readiness(subtract) > delete > insert > add > readiness(add) > COMMIT, all in the one session: ok")

# ---- 4. an aggregate statement fails -> everything rolls back, nothing is marked COMPLETED
t = tracker(fail_on="T.records + S.records")
try: t.commit_batch(tgt, "run7", items); raise SystemExit("should have failed")
except RuntimeError: pass
assert t.log[-1][0].startswith("ROLLBACK") and not any("COMPLETED" in s for s, _, _ in t.log), "detail and aggregate commit together or not at all"
# row-count mismatch still rolls back before the aggregate is added
t = tracker(insert_rows=1)
try: t.commit_batch(tgt, "run7", items); raise SystemExit("should have failed")
except RuntimeError: pass
assert not any("T.records + S.records" in s for s, _, _ in t.log) and t.log[-1][0].startswith("ROLLBACK")
print("4 a failing aggregate statement or a row-count mismatch rolls back detail + aggregate together: ok")

# ---- 5. a source without aggregation is untouched
t = tracker(); t.commit_batch(ft.TargetConfig("p.d.det", "p.d.stg"), "run7", items)
inside = [s for s, p, sid in t.log if sid == "S1"]
assert [s.split()[0] for s in inside] == ["DELETE", "INSERT", "COMMIT"] and not any("AGG" in s for s in inside)
print("5 source without aggregation: DELETE / INSERT / COMMIT exactly as before: ok")

# ---- 6. verify_agg_tables: fails before anything is claimed, with the statements to run
class Fld:
    def __init__(self, n): self.name = n
class Tbl:
    def __init__(self, cols): self.schema = [Fld(c) for c in cols]
def with_tables(tables):
    t = ft.FileTracker.__new__(ft.FileTracker)
    def get_table(name):
        if name not in tables: raise LookupError("Not found: " + name)
        return Tbl(tables[name])
    t.bq = R(get_table=get_table); return t
full = {agg_t: al.columns(d), ready_t: ["source_type"]}
with_tables(full).verify_agg_tables(tgt)
for tables, expect in (({ready_t: []}, "agg-ddl"), ({agg_t: al.columns(d)}, "agg-ddl"), ({agg_t: ["window_hour", "call_type", "records"], ready_t: []}, "ADD COLUMN IF NOT EXISTS event_type")):
    try: with_tables(tables).verify_agg_tables(tgt); raise SystemExit("should have failed")
    except RuntimeError as e: assert expect in str(e), str(e)
print("6 missing table / missing column: the run stops before claiming anything and says what to run: ok")
# ---- 7. the shipped examples are valid and use the right time format per source
import json, os, recon_logic as rl
ex = lambda n: json.load(open(os.path.join(os.path.dirname(__file__), "..", "docs", "examples", n)))
first = lambda *names: next(n for n in names if os.path.exists(os.path.join(os.path.dirname(__file__), "..", "docs", "examples", n)))      # the examples may be named with or without .example
assert "%H%M%S" in al.validate(ex(first("agg_PGW.json", "agg_PGW.example.json")))["hour_expr"] and "%H:%M:%S" in al.validate(ex(first("agg_NCC.json", "agg_NCC.example.json")))["hour_expr"], "PGW and NCC write STARTTIME differently"
for n in ("hourly", "weekly"):
    r = ex(f"recon_pgw_vs_ncc_{n}.example.json"); r["recon_id"] = f"x_{n}"; assert rl.validate_definition(r)["trigger"] == "changed"
print("7 example definitions validate (PGW / NCC time formats, hourly and weekly recon): ok")
print("ALL AGGREGATE CHECKS PASSED")
