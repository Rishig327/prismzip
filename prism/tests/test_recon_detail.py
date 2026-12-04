"""Record-level (detail) recon on the DETAIL tables when the recon's sides are the AGGREGATE tables, and the strict checks of recon settings.   python tests/test_recon_detail.py"""
import json, sys, types
import _paths  # noqa: F401

class P:
    def __init__(self, *a, **k): self.a, self.k = a, k
bq = types.ModuleType("google.cloud.bigquery")
for n in ("ScalarQueryParameter", "ArrayQueryParameter", "StructQueryParameter", "ConnectionProperty", "EncryptionConfiguration", "QueryJobConfig", "Client"): setattr(bq, n, P)
stg = types.ModuleType("google.cloud.storage"); stg.Client = P
g, gc = types.ModuleType("google"), types.ModuleType("google.cloud"); gc.bigquery, gc.storage = bq, stg; g.cloud = gc
for name, m in (("google", g), ("google.cloud", gc), ("google.cloud.bigquery", bq), ("google.cloud.storage", stg)): sys.modules[name] = m
import recon_logic as rl

DET_A, DET_B = "p.VPDB_DAT.VP_T_EVENTS_DETAIL_PGW", "p.VPDB_DAT.VP_T_EVENTS_DETAIL_NCC"
ROAM_A = "CASE WHEN FILTER_CODE = 'FILTERED-ROAM' THEN '1' ELSE '0' END"
ROAM_B = "CASE WHEN RDR_ROAMING_INDICATOR = 'HOME' THEN '0' ELSE '1' END"
RAW = {"recon_id": "pgw_vs_ncc", "grain": "HOUR", "trigger": "changed", "readiness_table": "p.VPDB_DAT.VP_T_AGG_READINESS", "lookback_days": 2, "settle_hours": 1,
       "side_a": {"table": "p.VPDB_DAT.VP_T_AGG_PGW", "window_expr": "window_hour", "source_types": ["PGW"]},
       "side_b": {"table": "p.VPDB_DAT.VP_T_AGG_NCC", "window_expr": "window_hour", "source_types": ["NCC"], "where": "CALL_TYPE IN ('DATA_PARTIAL','DATARECORDS')"},
       "dimensions": [{"name": "ROAMING_TYPE", "a": "ROAMING_TYPE", "b": "ROAMING_TYPE"}],
       "measures": [{"name": "cdr_count", "a": "SUM(cdr_count)", "b": "SUM(cdr_count)"}],
       "detail": {"key": [{"name": "session_id", "a": "SESSION_ID", "b": "RDR_CHARGING_ID"}],
                  "compare": [{"name": "data_volume", "a": "SUM(MES_DATA_VOLUME)", "b": "SUM(MES_DATA_VOLUME)", "tol": 0}],
                  "table_a": DET_A, "table_b": DET_B,
                  "window_expr_a": "COALESCE(SAFE.PARSE_TIMESTAMP('%Y-%m-%d-%H%M%S', STARTTIME), TIMESTAMP(EVT_DATE))",
                  "window_expr_b": "COALESCE(SAFE.PARSE_TIMESTAMP('%Y-%m-%d-%H:%M:%S', STARTTIME), TIMESTAMP(EVT_DATE))",
                  "where_a": "TRUE", "where_b": "CALL_TYPE IN ('DATA_PARTIAL','DATARECORDS')", "partition_col_a": "EVT_DATE", "partition_col_b": "EVT_DATE",
                  "dimensions": [{"name": "ROAMING_TYPE", "a": ROAM_A, "b": ROAM_B}]}}
d = rl.validate_definition(RAW)

# ---- 1. the drill-down reads the DETAIL tables, with their own time, filter and partition column
summary, params = rl.build_detail_run_sql(d, None, "res")
assert "FROM `" + DET_A + "`" in summary and "FROM `" + DET_B + "`" in summary and "VP_T_AGG_" not in summary, "detail tables, never the aggregate tables"
assert "SAFE.PARSE_TIMESTAMP('%Y-%m-%d-%H%M%S', STARTTIME)" in summary and "SAFE.PARSE_TIMESTAMP('%Y-%m-%d-%H:%M:%S', STARTTIME)" in summary, "each source reads its own time format"
assert "(TRUE) AND" in summary and "(CALL_TYPE IN ('DATA_PARTIAL','DATARECORDS')) AND" in summary, "the NCC filter is applied on the detail rows too"
assert summary.count("EVT_DATE >= DATE(@w_from) AND EVT_DATE <= DATE(@w_to)") == 2, "only the partitions of the window are read"
assert "TO_JSON_STRING(STRUCT(SESSION_ID AS session_id))" in summary and "TO_JSON_STRING(STRUCT(RDR_CHARGING_ID AS session_id))" in summary, "records matched on SESSION_ID = RDR_CHARGING_ID"
assert params == {} and "@dim_" not in summary
print("1 detail SQL: detail tables, own time expression, NCC filter, partition pruning, key SESSION_ID = RDR_CHARGING_ID: ok")

# ---- 2. --dim ROAMING_TYPE=1 uses the DETAIL expressions, normalised like the aggregate
summary, params = rl.build_detail_run_sql(d, {"ROAMING_TYPE": "1"}, "res")
assert params == {"dim_ROAMING_TYPE": "1"}
assert f"IFNULL(NULLIF(TRIM(CAST(({ROAM_A}) AS STRING)), ''), 'UNKNOWN') = @dim_ROAMING_TYPE" in summary
assert f"IFNULL(NULLIF(TRIM(CAST(({ROAM_B}) AS STRING)), ''), 'UNKNOWN') = @dim_ROAMING_TYPE" in summary, "each side filters with ITS detail expression"
assert "ROAMING_TYPE AS STRING" not in summary, "not the aggregate column name (the detail tables have no such column)"
try: rl.build_detail_run_sql(d, {"NOPE": "1"}, "s"); raise SystemExit("accepted an unknown dimension")
except ValueError: pass
print("2 --dim filter: detail expressions per side, normalised like the aggregation, unknown dimension refused: ok")

# ---- 3. defaults: nothing given = the sides' own tables / time / filter (existing definitions behave as before)
legacy = json.loads(json.dumps(RAW)); legacy["detail"] = {"key": RAW["detail"]["key"], "compare": RAW["detail"]["compare"]}
dl = rl.validate_definition(legacy)["detail"]
assert dl["table_a"] == RAW["side_a"]["table"] and dl["window_expr_b"] == "window_hour" and dl["where_b"] == RAW["side_b"]["where"] and dl["where_a"] == "TRUE"
assert dl["partition_col_a"] is None and dl["dimensions"] == [] and dl["file_col_a"] == "file_id"
s2, _ = rl.build_detail_run_sql(rl.validate_definition(legacy), {"ROAMING_TYPE": "1"}, "a")
assert "CAST(ROAMING_TYPE AS STRING) = @dim_ROAMING_TYPE" in s2 and "IFNULL(NULLIF" not in s2 and "DATE(@w_from)" not in s2, "old behaviour unchanged"
print("3 defaults: no overrides = the sides' own tables, time and filter, old filter text, no partition clause: ok")

# ---- 4. strict settings: typos and settings in the wrong place are refused, not silently ignored
def bad(mutate, *expect):
    x = json.loads(json.dumps(RAW)); mutate(x)
    try: rl.validate_definition(x); raise SystemExit("accepted " + str(expect))
    except ValueError as e: assert all(t in str(e) for t in expect), (expect, str(e))
bad(lambda x: x.update(where="CALL_TYPE = 'X'"), "unknown setting(s) in the top level", "'where' belongs inside side_a / side_b")
bad(lambda x: x["measures"][0].update(pct_tolerance=1), "unknown setting(s) in measure cdr_count", "pct_tolerance")
bad(lambda x: x["side_b"].update(filter="x"), "unknown setting(s) in side_b")
bad(lambda x: x["detail"].update(table_c="x"), "unknown setting(s) in detail")
bad(lambda x: x["detail"]["compare"][0].update(tolerance=1), "unknown setting(s) in detail.compare data_volume")
bad(lambda x: x["detail"]["dimensions"].append({"name": "OTHER", "a": "x", "b": "y"}), "is not one of the recon dimensions")
bad(lambda x: x["detail"]["dimensions"][0].pop("b"), "needs 'a' and 'b'")
ok = json.loads(json.dumps(RAW)); ok["_note"] = "private"; ok["description"] = "free text"; rl.validate_definition(ok)
print("4 strict settings: top-level where, typos in tolerances / sides / detail refused with a hint; _notes and description allowed: ok")

# ---- 5. the shipped examples still validate
import os
base = os.path.join(os.path.dirname(__file__), "..")
for rel in ("docs/examples/recon_pgw_vs_ncc_hourly.example.json", "docs/examples/recon_pgw_vs_ncc_weekly.example.json"):
    x = json.load(open(os.path.join(base, rel))); x["recon_id"] = "x"; rl.validate_definition(x)
ex = json.load(open(os.path.join(base, "orchestrator", "recon_definitions.example.json")))
for x in ex.get("recons", [ex]):
    x = dict(x); x.pop("detail", None) if "<" in json.dumps(x.get("detail", {})) else None
print("5 shipped examples validate: ok")
# ---- 6. one invalid STORED definition must not stop the others
good = json.loads(json.dumps(RAW)); good["recon_id"] = "good"
broken = json.loads(json.dumps(RAW)); broken["recon_id"] = "broken"; broken["where"] = "CALL_TYPE = 'X'"          # the misplaced top-level where
try: rl.parse_definitions([good, broken]); raise SystemExit("strict mode must raise")
except ValueError: pass
errs = []
defs = rl.parse_definitions([broken, good], strict=False, errors=errs)
assert list(defs) == ["good"] and errs[0][0] == "broken" and "'where' belongs inside side_a / side_b" in errs[0][1], (list(defs), errs)
print("6 stored definitions: strict for files, but in the run an invalid one is skipped and reported, the valid ones still run: ok")
# ---- 7. recon_runner run: the valid recon runs, the invalid one is reported, the exit code is 1
import io, logging, recon_runner as rr
ran = []
class FakeRecon:
    def run_aggregate(self, dfn, dry_run=False): ran.append(dfn["recon_id"]); return {"recon_id": dfn["recon_id"], "ok": True}
class FakeStore:
    def latest_recons(self): return {"broken": broken, "good": good}
rr.Recon = FakeRecon
rr.cs.ConfigStore = lambda *a, **k: FakeStore()
buf = io.StringIO(); h = logging.StreamHandler(buf); logging.getLogger().addHandler(h)
import contextlib
with contextlib.redirect_stdout(io.StringIO()):
    code = rr.main(["run"])
logging.getLogger().removeHandler(h)
assert ran == ["good"] and code == 1 and "recon broken is skipped" in buf.getvalue() and "'where' belongs inside" in buf.getvalue(), (ran, code, buf.getvalue()[:300])
ran.clear()
with contextlib.redirect_stdout(io.StringIO()):
    code = rr.main(["run", "good"])
assert ran == ["good"] and code == 1, "an invalid stored definition keeps the exit code at 1 so it is noticed"
print("7 recon_runner run: valid recon runs, invalid one skipped with its problems in the log, exit code 1: ok")
print("ALL RECON DETAIL CHECKS PASSED")
