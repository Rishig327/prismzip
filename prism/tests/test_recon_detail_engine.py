"""Detail Recon engine (Release 2): duplicate-aware SQL, five statuses, alarm-scoped runs, async life cycle, 200 GB guard, Admin override, stale jobs.
Offline (no GCP).   python tests/test_recon_detail_engine.py
What this does NOT prove: that the generated SQL runs on BigQuery and gives the results of REFERENCE below. The SQL is checked by its text; the five statuses
and the duplicate rules are checked on a Python reference model of them. Run `recon_runner.py detail <ALARM> --by NAME --dry-run` and a real run in your project."""
import json, logging, sys, types
from datetime import datetime, timedelta, timezone
import _paths  # noqa: F401
logging.disable(logging.CRITICAL)   # the failure paths are tested on purpose; their log lines are noise here

class P:
    def __init__(self, *a, **k): self.a, self.k = a, k
bq = types.ModuleType("google.cloud.bigquery")
for n in ("ScalarQueryParameter", "ArrayQueryParameter", "StructQueryParameter", "ConnectionProperty", "EncryptionConfiguration", "QueryJobConfig", "Client"): setattr(bq, n, P)
stg = types.ModuleType("google.cloud.storage"); stg.Client = P
g, gc = types.ModuleType("google"), types.ModuleType("google.cloud"); gc.bigquery, gc.storage = bq, stg; g.cloud = gc
for name, m in (("google", g), ("google.cloud", gc), ("google.cloud.bigquery", bq), ("google.cloud.storage", stg)): sys.modules[name] = m
import recon_logic as rl, detail_recon as dr

U = timezone.utc; W = datetime(2026, 11, 18, 10, tzinfo=U); T0 = datetime(2026, 11, 19, 6, tzinfo=U)
GB = 1024 ** 3
DET_A, DET_B = "p.VPDB_DAT.DET_PGW", "p.VPDB_DAT.DET_NCC"
RAW = {"recon_id": "pgw_vs_ncc", "grain": "HOUR", "trigger": "changed", "readiness_table": "p.d.R", "lookback_days": 2, "settle_hours": 1,
       "side_a": {"table": "p.d.AGG_PGW", "window_expr": "window_hour", "source_types": ["PGW"]},
       "side_b": {"table": "p.d.AGG_NCC", "window_expr": "window_hour", "source_types": ["NCC"]},
       "dimensions": [{"name": "ROAMING_TYPE", "a": "ROAMING_TYPE", "b": "ROAMING_TYPE"}, {"name": "APN", "a": "APN", "b": "APN"}],
       "measures": [{"name": "cdr_count", "a": "SUM(cdr_count)", "b": "SUM(cdr_count)"}],
       "detail": {"key": [{"name": "session_id", "a": "SESSION_ID", "b": "RDR_CHARGING_ID"}],
                  "compare": [{"name": "data_volume", "a": "SUM(MES_DATA_VOLUME)", "b": "SUM(MES_DATA_VOLUME)", "tol": 0}],
                  "table_a": DET_A, "table_b": DET_B, "window_expr_a": "EVT_TS", "window_expr_b": "EVT_TS", "partition_col_a": "EVT_DATE", "partition_col_b": "EVT_DATE",
                  "record_id_a": "CDR_ID", "record_id_b": "RDR_ID", "record_fields": [{"name": "apn", "a": "APN", "b": "APN"}],
                  "dimensions": [{"name": "ROAMING_TYPE", "a": "CASE WHEN F = 'R' THEN '1' ELSE '0' END", "b": "CASE WHEN H = 'HOME' THEN '0' ELSE '1' END"},
                                 {"name": "APN", "a": "APN", "b": "APN_B"}]}}
d = rl.validate_definition(RAW); dt = d["detail"]
DK = json.dumps({"ROAMING_TYPE": "1", "APN": "internet"}, separators=(",", ":"))

# ---- 1 SQL: uses detail.key, window + partition + dimension scope, compares only configured fields, single scan per side, insert into the result table
sql, params = rl.build_detail_run_sql(d, json.loads(DK), "res_tbl")
assert sql.startswith("INSERT INTO `res_tbl` (request_id, alarm_id, recon_id, window_start, dim_key, record_key, status, side,"), "one INSERT into the persistent result table"
assert "TO_JSON_STRING(STRUCT(SESSION_ID AS session_id))" in sql and "TO_JSON_STRING(STRUCT(RDR_CHARGING_ID AS session_id))" in sql, "the configured detail.key is the match key"
assert sql.count("FROM `" + DET_A + "`") == 1 and sql.count("FROM `" + DET_B + "`") == 1 and "AGG_" not in sql, "one scan of each detail table"
assert sql.count("(EVT_TS) >= @w_from AND (EVT_TS) < @w_to") == 2 and sql.count("EVT_DATE >= DATE(@w_from) AND EVT_DATE <= DATE(@w_to)") == 2, "window and partition predicates on both sides"
assert params == {"dim_ROAMING_TYPE": "1", "dim_APN": "internet"}
for e in ("CASE WHEN F = 'R' THEN '1' ELSE '0' END", "CASE WHEN H = 'HOME' THEN '0' ELSE '1' END"):
    assert f"IFNULL(NULLIF(TRIM(CAST(({e}) AS STRING)), ''), 'UNKNOWN') = @dim_ROAMING_TYPE" in sql, "each side filters with its own detail expression"
assert sql.count("MES_DATA_VOLUME") == 2 and "ABS(IFNULL(a.c_data_volume, 0) - IFNULL(b.c_data_volume, 0)) > 0.0" in sql, "only the configured compare fields decide VALUE_DIFF"
for st in rl.DETAIL_STATUSES: assert f"'{st}'" in sql, st
assert "IF(COUNT(*) > 1, ARRAY_AGG(STRUCT(" in sql and "(IFNULL(a.n_rows, 0) > 1 OR IFNULL(b.n_rows, 0) > 1) AS is_dup" in sql, "duplicates are detected per side before matching"
assert "WHERE NOT is_dup" in sql and sql.count("WHERE is_dup") == 2 and sql.count("UNION ALL") == 2, "duplicate keys leave normal matching; their records are written from side A and side B"
assert "CAST(NULL AS STRING)" in sql and "CAST(CDR_ID AS STRING)" not in sql and "CAST((CDR_ID) AS STRING)" in sql and "CAST((RDR_ID) AS STRING)" in sql, "record ids per side"
assert "TO_JSON_STRING(STRUCT(APN AS apn))" in sql, "record_fields kept for duplicate records"
assert sql.count("(") == sql.count(")") and "{" not in sql and "}" not in sql and "LIMIT" not in sql.upper().replace("LIMITED", ""), "no truncation of results"
assert rl.validate_detail_scope(d, sql) == [] and "@dim_key" not in sql, "no clash with the @dim_<name> parameters"
for bad in (sql.replace("(EVT_TS) >= @w_from", "(EVT_TS) >= @zzz", 1), sql.replace("EVT_DATE >= DATE(@w_from)", "TRUE", 1)):
    try: rl.validate_detail_scope(d, bad); raise SystemExit("an unbounded scan was accepted")
    except ValueError as e: assert "refused" in str(e)
nop = json.loads(json.dumps(RAW)); nop["detail"].pop("partition_col_b")
s2, _ = rl.build_detail_run_sql(rl.validate_definition(nop), None, "r"); w = rl.validate_detail_scope(rl.validate_definition(nop), s2)
assert len(w) == 1 and "partition_col_b" in w[0], "no partition column: a warning (the scan limit still applies)"
strict = json.loads(json.dumps(nop)); strict["detail"]["require_partition_filter"] = True
try: rl.validate_detail_scope(rl.validate_definition(strict), s2); raise SystemExit("require_partition_filter ignored")
except ValueError: pass
try: rl.build_detail_run_sql(d, {"NOPE": "1"}, "r"); raise SystemExit("unknown dimension accepted")
except ValueError: pass
part = json.loads(json.dumps(RAW)); part["detail"]["dimensions"] = [x for x in part["detail"]["dimensions"] if x["name"] == "ROAMING_TYPE"]
try: rl.build_detail_run_sql(rl.validate_definition(part), {"APN": "x"}, "r"); raise SystemExit("a filter that cannot be written on the detail tables was guessed")
except ValueError as e: assert "detail.dimensions does not define" in str(e)
sn, pn = rl.build_detail_run_sql(rl.validate_definition({**RAW, "detail": {k: v for k, v in RAW["detail"].items() if k != "dimensions"}}), {"APN": None}, "r")
assert "(APN) IS NULL" in sn and pn == {}, "a NULL dimension value is filtered with IS NULL, not the text 'None'"
nocmp = json.loads(json.dumps(RAW)); nocmp["detail"]["compare"] = []
s3, _ = rl.build_detail_run_sql(rl.validate_definition(nocmp), None, "r"); assert "CAST('' AS STRING)" in s3 and "ARRAY_TO_STRING" not in s3
print("1 SQL: detail.key, window + partition + dimension scope, compare-only-configured, one scan per side, duplicate-aware, no cap, unbounded scans refused: ok")

# ---- 2 reference model of the five statuses and the duplicate rules
def reference(a_rows, b_rows, compare=(("vol", 0),)):
    """Specification the SQL follows. rows: {"k","rid","vol",...}; compare: configured fields (name, tol)."""
    def group(rows):
        out = {}
        for r in rows: out.setdefault(r["k"], []).append(r)
        return out
    A, B, res = group(a_rows), group(b_rows), []
    for k in sorted(set(A) | set(B)):
        a, b = A.get(k, []), B.get(k, [])
        if len(a) > 1 or len(b) > 1:                                   # duplicates: per side, before matching; every record of the key is kept
            res += [("DUPLICATE_KEY", k, "A", r["rid"]) for r in a] + [("DUPLICATE_KEY", k, "B", r["rid"]) for r in b]
        elif not a: res.append(("ONLY_IN_B", k, "B", b[0]["rid"]))
        elif not b: res.append(("ONLY_IN_A", k, "A", a[0]["rid"]))
        elif any(abs((a[0].get(f) or 0) - (b[0].get(f) or 0)) > tol for f, tol in compare): res.append(("VALUE_DIFF", k, "BOTH", a[0]["rid"]))
        else: res.append(("MATCHED", k, "BOTH", a[0]["rid"]))
    return res
A_ = [{"k": "m", "rid": "a1", "vol": 5}, {"k": "d", "rid": "a2", "vol": 5}, {"k": "oa", "rid": "a3", "vol": 1}, {"k": "dup", "rid": "a4", "vol": 1}, {"k": "dup", "rid": "a5", "vol": 1},
      {"k": "same", "rid": "a6", "vol": 1, "other": 1}, {"k": "dupA_only", "rid": "a7", "vol": 1}, {"k": "dupA_only", "rid": "a8", "vol": 1}]
B_ = [{"k": "m", "rid": "b1", "vol": 5}, {"k": "d", "rid": "b2", "vol": 9}, {"k": "ob", "rid": "b3", "vol": 1}, {"k": "dup", "rid": "b4", "vol": 1},
      {"k": "same", "rid": "b6", "vol": 1, "other": 99}, {"k": "dupB", "rid": "b7", "vol": 1}, {"k": "dupB", "rid": "b8", "vol": 1}, {"k": "dupB", "rid": "b9", "vol": 1}]
R = reference(A_, B_); by = {}
for s_, k, side, rid in R: by.setdefault(s_, []).append((k, side, rid))
assert [x[0] for x in by["MATCHED"]] == ["m", "same"], "other (not configured) fields are never compared"
assert by["VALUE_DIFF"] == [("d", "BOTH", "a2")] and by["ONLY_IN_A"] == [("oa", "A", "a3")] and by["ONLY_IN_B"] == [("ob", "B", "b3")]
dups = by["DUPLICATE_KEY"]; assert {k for k, _, _ in dups} == {"dup", "dupA_only", "dupB"}, "duplicates found independently on A and on B"
assert sorted(r for _, _, r in dups) == ["a4", "a5", "a7", "a8", "b4", "b7", "b8", "b9"], "every record of a duplicated key is kept (also the single record of the other side)"
assert all(s_ != "MATCHED" for s_, k, *_ in R if k in ("dup", "dupA_only", "dupB")), "duplicates are excluded from one-to-one matching"
assert len(dups) == 8 and len({k for k, _, _ in dups}) == 3, "3 duplicate KEYS vs 8 duplicate RECORDS are different numbers"
print("2 reference model: all five statuses, duplicates found per side, all duplicate records kept, 3 duplicate keys vs 8 duplicate records: ok")

# ---- in-memory store implementing the BqDetailStore interface
class MemStore:
    result_table = "res"
    def __init__(self, alarms, dry=1 * GB):
        self.alarms, self.reqs, self.audit_log, self.dry, self.clock = alarms, {}, [], dry, 0
        self.exec_calls, self.fail_exec, self.counts, self.beats, self.deleted = [], None, {"matched_count": 3, "duplicate_key_count": 1, "duplicate_record_count": 4}, [], []
    def get_alarm(self, aid): return self.alarms.get(aid)
    def active_request(self, aid): return next((r for r in self.reqs.values() if r["alarm_id"] == aid and r["status"] in dr.ACTIVE), None)
    def insert_request(self, r):
        if self.active_request(r["alarm_id"]): return False
        self.clock += 1
        n = 1 + max([x["run_no"] for x in self.reqs.values() if x["alarm_id"] == r["alarm_id"]] or [0])
        self.reqs[r["request_id"]] = {**r, "run_no": n, "requested_at": T0 + timedelta(minutes=self.clock), "_age": 0, "finished_at": T0 if r["status"] == "REFUSED" else None,
                                      "deleted_at": None, "claimed_by": None}
        return True
    def next_queued(self, n): return [dict(r) for r in self.reqs.values() if r["status"] == "QUEUED"][:n]
    def claim(self, rid, w):
        r = self.reqs[rid]
        if r["status"] != "QUEUED": return False
        r.update(status="RUNNING", claimed_by=w); return True
    def heartbeat(self, rid, w): self.beats.append(rid)
    def finalize(self, rid, w, status, fields):
        r = self.reqs[rid]
        if r["status"] != "RUNNING" or r["claimed_by"] != w: return False
        r.update(status=status, **fields); return True
    def stale(self, rm, qm): return [dict(r) for r in self.reqs.values() if (r["status"] == "RUNNING" and r["_age"] > rm) or (r["status"] == "QUEUED" and r["_age"] > qm)]
    def fail_stale(self, rid, why):
        r = self.reqs[rid]
        if r["status"] not in dr.ACTIVE: return False
        r.update(status="FAILED", error=why); return True
    def dry_run(self, sql, params): return self.dry
    def execute_insert(self, sql, params, cap):
        self.exec_calls.append((sql, params, cap))
        if self.fail_exec: raise RuntimeError(self.fail_exec)
        return 123
    def run_counts(self, rid, aid, since): return dict(self.counts)
    def file_context(self, d_, a, b): return [{"side": "A", "source_type": "PGW", "status": "FAILED", "files": 1}]
    def diagnose(self, sql, params): self.diag_calls = getattr(self, "diag_calls", []) + [(sql, params)]; return {"A": {"in_window": 9, "in_scope": 0}, "B": {"in_window": 0, "in_scope": 0}}
    def list_runs(self, aid): return sorted([dict(r) for r in self.reqs.values() if r["alarm_id"] == aid], key=lambda r: r["requested_at"], reverse=True)
    def get_run(self, aid, rid):
        r = self.reqs.get(rid); return dict(r) if r and r["alarm_id"] == aid else None
    def query_results(self, run, status, kq, rq, limit, offset): self.last_query = (run["request_id"], run["alarm_id"], status, kq, rq, limit, offset); return 7, [{"status": status or "MATCHED"}]
    def delete_run(self, run, user, reason): self.reqs[run["request_id"]]["deleted_at"] = T0; self.deleted.append((run["request_id"], user, reason))
    def audit(self, event, rid, aid, recon, actor, detail): self.audit_log.append((event, rid, aid, actor, detail))

def alarm(aid, key=DK, w=W):
    return {"alarm_id": aid, "recon_id": "pgw_vs_ncc", "window_start": w, "state": "OPEN", "dim_key": key, "dim_key_hash": rl.dim_key_hash(key) if key else None}
DEFS = {"pgw_vs_ncc": d}
ANALYST, VIEWER, ADMIN = {"user": "ann", "is_admin": False}, {"user": "vic", "is_admin": False}, {"user": "root", "is_admin": True}

# ---- 3 context comes from the ALARM; forged scope refused
st = MemStore({"ALM1": alarm("ALM1"), "OLD": alarm("OLD", key=None)}); svc = dr.DetailRecon(st)
ctx = svc.context(DEFS, "ALM1"); assert ctx["dims_filter"] == {"ROAMING_TYPE": "1", "APN": "internet"} and ctx["w_from"] == W and ctx["w_to"] == W + timedelta(hours=1)
for forged in ({"APN": "other"}, {"ROAMING_TYPE": "1"}, {"EVIL": "1"}):
    try: svc.context(DEFS, "ALM1", forged); raise SystemExit(f"forged scope {forged} accepted")
    except dr.DetailError: pass
assert svc.context(DEFS, "ALM1", {"APN": "internet", "ROAMING_TYPE": "1"})["dims_filter"]["APN"] == "internet", "the alarm's own values are accepted"
assert svc.context(DEFS, "OLD", {"APN": "x"})["dims_filter"] == {"APN": "x"}, "an alarm of the earlier model takes validated dims"
for bad in ({"NOPE": "x"},):
    try: svc.context(DEFS, "OLD", bad); raise SystemExit("unknown dim accepted")
    except dr.DetailError: pass
for aid, defs_ in (("NOPE", DEFS), ("ALM1", {})):
    try: svc.context(defs_, aid); raise SystemExit("accepted")
    except dr.DetailError as e: assert "stack" not in str(e).lower()
nodet = {"pgw_vs_ncc": rl.validate_definition({k: v for k, v in RAW.items() if k != "detail"})}
try: svc.context(nodet, "ALM1"); raise SystemExit("no detail section accepted")
except dr.DetailError: pass
st.alarms["BADK"] = alarm("BADK", key=json.dumps({"GONE": "x"}))
try: svc.context(DEFS, "BADK"); raise SystemExit("a dimension the definition no longer has was accepted")
except dr.DetailError: pass
print("3 scope: from the alarm only; forged / unknown / removed dimensions refused; legacy alarm takes validated dims: ok")

# ---- 4 submit, async life cycle, duplicate prevention, retry, isolation, history
st = MemStore({"ALM1": alarm("ALM1"), "ALM2": alarm("ALM2")}); svc = dr.DetailRecon(st)
r1 = svc.submit(DEFS, "ALM1", ANALYST)
assert r1["status"] == "QUEUED" and r1["bytes_estimated"] == GB and r1["bytes_limit"] == 200 * GB and st.reqs[r1["request_id"]]["run_no"] == 1
assert [e[0] for e in st.audit_log] == ["REQUESTED"] and st.audit_log[0][3] == "ann" and st.audit_log[0][4]["bytes_estimated"] == GB
dup = svc.submit(DEFS, "ALM1", ANALYST); assert dup["duplicate_of"] == r1["request_id"] and len(st.reqs) == 1, "an equivalent request is not started twice while one is queued"
other = svc.submit(DEFS, "ALM2", ANALYST); assert other["status"] == "QUEUED" and len(st.reqs) == 2, "same window and key, other alarm: its own run"
first = svc.run_pending(DEFS, "w1", 1); assert [f["request_id"] for f in first] == [r1["request_id"]] and first[0]["status"] == "COMPLETED"
st.reqs[other["request_id"]]["status"] = "COMPLETED"                # (ALM2's request is not needed further)
x = st.reqs[r1["request_id"]]; assert x["status"] == "COMPLETED" and x["matched_count"] == 3 and x["bytes_processed"] == 123 and json.loads(x["context"])["files"][0]["status"] == "FAILED" and json.loads(x["context"])["scope"] is None
sql_run, qp, cap = st.exec_calls[0]
assert qp["alarm_id"] == "ALM1" and qp["request_id"] == r1["request_id"] and qp["alarm_dim_key"] == DK and qp["dim_APN"] == "internet" and cap == 200 * GB, "the backend cap is the limit"
assert [e[0] for e in st.audit_log if e[1] == r1["request_id"]] == ["REQUESTED", "STARTED", "COMPLETED"]
# a new run after completion: new request, old one untouched
r2 = svc.submit(DEFS, "ALM1", ANALYST); assert r2["status"] == "QUEUED" and r2["request_id"] != r1["request_id"] and st.reqs[r2["request_id"]]["run_no"] == 2
assert st.reqs[r1["request_id"]]["status"] == "COMPLETED" and st.reqs[r1["request_id"]]["matched_count"] == 3, "never overwrites a previous run"
# failed run, then retry
st.fail_exec = "boom: password=secret"; res = svc.run_pending(DEFS, "w1", 5)
assert res[0]["status"] == "FAILED" and st.reqs[r2["request_id"]]["status"] == "FAILED" and "boom" in st.reqs[r2["request_id"]]["error"]
assert "FAILED" in [e[0] for e in st.audit_log] and "password" not in json.dumps([e for e in st.audit_log if e[0] == "FAILED"]), "the audit keeps the error class, not its text"
st.fail_exec = None; r3 = svc.submit(DEFS, "ALM1", ANALYST); assert r3["status"] == "QUEUED" and st.reqs[r3["request_id"]]["run_no"] == 3, "a retry is allowed after a failure"
svc.run_pending(DEFS, "w1", 5)
runs = svc.list_runs("ALM1"); assert [r["run_no"] for r in runs] == [3, 2, 1] and all(r["alarm_id"] == "ALM1" for r in runs), "history of ALM1 only"
assert [r["alarm_id"] for r in svc.list_runs("ALM2")] == ["ALM2"], "same-key alarms have isolated histories"
lc = svc.latest_completed("ALM1"); assert lc["request_id"] == r3["request_id"], "latest completed run (the failed one is skipped)"
assert svc.latest_completed("NONE") is None
try: svc.get_run("ALM2", r1["request_id"]); raise SystemExit("a run of ALM1 was readable through ALM2")
except dr.DetailError: pass
try: svc.query_results("ALM2", r1["request_id"]); raise SystemExit("results of ALM1 readable through ALM2")
except dr.DetailError: pass
print("4 async: QUEUED -> RUNNING -> COMPLETED / FAILED, duplicate prevention, retry after failure, new run never overwrites, isolated per alarm, latest + history: ok")

# ---- 5 results: filters validated, paging bounded, run must be completed
out = svc.query_results("ALM1", r1["request_id"], status="VALUE_DIFF", key_search=" abc ", record_id_search="R9", limit=100000, offset=-5)
assert st.last_query == (r1["request_id"], "ALM1", "VALUE_DIFF", "abc", "R9", dr.MAX_PAGE, 0) and out["total"] == 7 and out["limit"] == dr.MAX_PAGE
try: svc.query_results("ALM1", r1["request_id"], status="MIXED"); raise SystemExit("unknown status filter accepted")
except dr.DetailError: pass
for rid_ in (r2["request_id"],):
    try: svc.query_results("ALM1", rid_); raise SystemExit("results of a FAILED run")
    except dr.DetailError: pass
print("5 results: status / key / record-id filters, page size capped, only completed runs: ok")

# ---- 6 cost guard + Admin override
st = MemStore({"ALM1": alarm("ALM1")}, dry=250 * GB); svc = dr.DetailRecon(st)
r = svc.submit(DEFS, "ALM1", ANALYST)
assert r["status"] == "REFUSED" and "exceeds the limit" in r["refusal_reason"] and r["bytes_estimated"] == 250 * GB and not st.exec_calls
assert st.reqs[r["request_id"]]["status"] == "REFUSED" and [e[0] for e in st.audit_log] == ["REQUESTED", "REFUSED"]
assert svc.run_pending(DEFS, "w", 5) == [], "a refused request is never run"
try: svc.submit(DEFS, "ALM1", ANALYST, override_reason="please, I need it"); raise SystemExit("non-admin override accepted")
except PermissionError: assert st.audit_log[-1][0] == "OVERRIDE_DENIED" and st.audit_log[-1][3] == "ann"
try: svc.submit(DEFS, "ALM1", VIEWER, override_reason="please, I need it"); raise SystemExit("viewer override accepted")
except PermissionError: pass
try: svc.submit(DEFS, "ALM1", ADMIN, override_reason="no"); raise SystemExit("override without a real reason accepted")
except dr.DetailError: pass
dry = svc.submit(DEFS, "ALM1", ANALYST, dry_run=True); assert dry["dry_run"] and dry["would_refuse"] and dry["override_possible"] and len(st.reqs) == 1, "dry run shows estimate and reason, writes nothing"
ok = svc.submit(DEFS, "ALM1", ADMIN, override_reason="month-end investigation INC-123")
assert ok["status"] == "QUEUED" and ok["override_by"] == "root" and st.reqs[ok["request_id"]]["override_reason"] == "month-end investigation INC-123"
ov = [e for e in st.audit_log if e[0] == "LIMIT_OVERRIDE"][0]; assert ov[3] == "root" and ov[4] == {"bytes_estimated": 250 * GB, "bytes_limit": 200 * GB, "reason": "month-end investigation INC-123"}
svc.run_pending(DEFS, "w", 5); assert st.exec_calls[0][2] == 500 * GB, "an override raises the BigQuery cap to twice the estimate, nothing more"
small = MemStore({"ALM1": alarm("ALM1")}, dry=1 * GB); s_ = dr.DetailRecon(small).submit(DEFS, "ALM1", ADMIN, override_reason="not needed at all")
assert s_["override_by"] is None and small.reqs[s_["request_id"]]["override_reason"] is None, "an override is only recorded when it was needed"
lim = json.loads(json.dumps(RAW)); lim["detail"]["max_bytes"] = 10 * GB
st = MemStore({"ALM1": alarm("ALM1")}, dry=11 * GB); assert dr.DetailRecon(st).submit({"pgw_vs_ncc": rl.validate_definition(lim)}, "ALM1", ANALYST)["status"] == "REFUSED", "the limit is configurable (detail.max_bytes)"
assert d["detail"]["max_bytes"] == 200 * 1024 ** 3, "default 200 GB"
print("6 cost guard: 200 GB default, configurable, refused + audited, Admin override with reason (audited, who / estimate / limit / reason), non-admin rejected: ok")

# ---- 7 stale jobs, lost claim, heartbeat, worker race
st = MemStore({"ALM1": alarm("ALM1"), "ALM2": alarm("ALM2")}); svc = dr.DetailRecon(st, stale_minutes=60, queued_minutes=180)
a = svc.submit(DEFS, "ALM1", ANALYST)["request_id"]; b = svc.submit(DEFS, "ALM2", ANALYST)["request_id"]
assert st.claim(a, "w1") and st.reqs[a]["status"] == "RUNNING"; st.reqs[a]["_age"] = 61; st.reqs[b]["_age"] = 200
assert sorted(svc.reap_stale()) == sorted([a, b]) and st.reqs[a]["status"] == "FAILED" and "abandoned" in st.reqs[a]["error"] and "never started" in st.reqs[b]["error"]
assert not st.finalize(a, "w1", "COMPLETED", {}), "a worker that finishes after the reaper does not overwrite the FAILED request"
assert [e[0] for e in st.audit_log].count("STALE") == 2
assert svc.submit(DEFS, "ALM1", ANALYST)["status"] == "QUEUED", "after a stale failure the alarm can be run again"
st2 = MemStore({"ALM1": alarm("ALM1")}); s2 = dr.DetailRecon(st2); q = s2.submit(DEFS, "ALM1", ANALYST)["request_id"]
st2.claim(q, "other"); assert s2.run_pending(DEFS, "w2", 5) == [], "a request another worker claimed is not run twice"
st3 = MemStore({"ALM1": alarm("ALM1")}); s3 = dr.DetailRecon(st3, heartbeat_seconds=0.01); q = s3.submit(DEFS, "ALM1", ANALYST)["request_id"]
import time
orig = st3.execute_insert
def slow(*a_, **k): time.sleep(0.15); return orig(*a_, **k)
st3.execute_insert = slow; s3.run_pending(DEFS, "w", 1); assert q in st3.beats and st3.reqs[q]["status"] == "COMPLETED", "a heartbeat is written while the query runs"
st4 = MemStore({"ALM1": alarm("ALM1")}); s4 = dr.DetailRecon(st4); q = s4.submit(DEFS, "ALM1", ANALYST)["request_id"]
assert s4.run_pending({}, "w", 1)[0]["status"] == "FAILED" and st4.reqs[q]["status"] == "FAILED", "a missing definition at run time still finishes the request (never stuck RUNNING)"
print("7 stale / abandoned jobs failed by the reaper, late worker cannot overwrite, claim race, heartbeat, finalisation on every path: ok")

# ---- 8 admin-only deletion, audited, request row kept
st = MemStore({"ALM1": alarm("ALM1")}); svc = dr.DetailRecon(st); rid = svc.submit(DEFS, "ALM1", ANALYST)["request_id"]
try: svc.delete_run("ALM1", rid, ADMIN, "cleanup after test run"); raise SystemExit("a queued run was deleted")
except dr.DetailError: pass
svc.run_pending(DEFS, "w", 1)
for who in (ANALYST, VIEWER):
    try: svc.delete_run("ALM1", rid, who, "cleanup after test run"); raise SystemExit("non-admin deleted history")
    except PermissionError: assert st.audit_log[-1][0] == "DELETE_DENIED"
try: svc.delete_run("ALM1", rid, ADMIN, "x"); raise SystemExit("deleted without a reason")
except dr.DetailError: pass
try: svc.delete_run("ALM2", rid, ADMIN, "wrong alarm id here"); raise SystemExit("deleted through another alarm")
except dr.DetailError: pass
assert svc.delete_run("ALM1", rid, ADMIN, "retention decision 2026-11") and st.deleted == [(rid, "root", "retention decision 2026-11")] and st.audit_log[-1][0] == "DELETED"
assert rid in st.reqs and svc.latest_completed("ALM1") is None, "the request row stays; a deleted run is no longer 'latest completed'"
try: svc.delete_run("ALM1", rid, ADMIN, "second delete attempt"); raise SystemExit("deleted twice")
except dr.DetailError: pass
print("8 historical deletion: Admin only, reason required, audited, request row kept, alarm-scoped: ok")

# ---- 8b one-sided runs: what the page needs to explain an empty side
dsql, dprm = rl.build_detail_diag_sql(d, {"APN": "internet"})
assert dsql.count("FROM `") == 2 and dsql.count("COUNTIF(TRUE") == 2 and "@w_from" in dsql and "@dim_APN" in dsql and dprm == {"dim_APN": "internet"}, "one cheap count per side, same scope"
for w in "ab":
    pc = dt.get("partition_col_" + w)
    assert not pc or f"{pc} >= DATE(@w_from)" in dsql, "same partition limit as the real run"
assert "INSERT" not in dsql.upper() and "LIMIT" not in dsql.upper()
st = MemStore({"ALM1": alarm("ALM1")}); st.counts = {"matched_count": 0, "only_in_a_count": 5, "source_a_records": 5, "source_b_records": 0}
svc = dr.DetailRecon(st); r1 = svc.submit(DEFS, "ALM1", ANALYST); svc.run_pending(DEFS, "w", 1)
ctx_ = json.loads(st.reqs[r1["request_id"]]["context"])
assert ctx_["scope"] == {"A": {"in_window": 9, "in_scope": 0}, "B": {"in_window": 0, "in_scope": 0}} and len(st.diag_calls) == 1, "a side without records -> the scope is explained"
pub = dr._public(st.reqs[r1["request_id"]])
assert pub["scope"]["A"]["in_window"] == 9 and "context" not in pub, "the GUI gets the parsed scope, not raw JSON"
st = MemStore({"ALM1": alarm("ALM1")}); st.counts = {"matched_count": 3, "source_a_records": 3, "source_b_records": 3}
svc = dr.DetailRecon(st); r1 = svc.submit(DEFS, "ALM1", ANALYST); svc.run_pending(DEFS, "w", 1)
assert json.loads(st.reqs[r1["request_id"]]["context"])["scope"] is None and not hasattr(st, "diag_calls"), "both sides have records -> no extra scan"
st = MemStore({"ALM1": alarm("ALM1")}); st.counts = {"source_a_records": 0, "source_b_records": 0}
st.diagnose = lambda sql, params: (_ for _ in ()).throw(RuntimeError("boom"))
svc = dr.DetailRecon(st); r1 = svc.submit(DEFS, "ALM1", ANALYST); out = svc.run_pending(DEFS, "w", 1)
assert out[0]["status"] == "COMPLETED", "a failing diagnosis never fails the run"
print("8b one-sided runs: the empty side is explained (window empty vs dimension values not matching), no extra scan when both sides have records: ok")

# ---- 9 BigQuery store: SQL text and parameters (fake rc)
class Row:
    def __init__(self, **k): self.__dict__.update(k)
    def items(self): return self.__dict__.items()
class RC:
    req_t, alarm_t, reg_t, detail_res_t, audit_t = "req", "alm", "reg", "resT", "aud"
    def __init__(self): self.q, self.affected, self.rows = [], 1, []
    def _rows(self, sql, params=None): self.q.append((sql, params)); return self.rows
    def _run(self, sql, params=None, max_bytes=None): self.q.append((sql, params, max_bytes)); return Row(num_dml_affected_rows=self.affected, total_bytes_processed=99)
    def _dry(self, sql, params=None): return 5
rc = RC(); bs = dr.BqDetailStore(rc)
row = {"request_id": "R", "alarm_id": "A", "recon_id": "x", "requested_by": "u", "status": "QUEUED", "window_start": W, "dim_key": DK, "dim_key_hash": "h", "dims_filter": "{}",
       "bytes_estimated": 1, "bytes_limit": 2, "override_by": None, "override_reason": None, "refusal_reason": None, "warnings": None}
assert bs.insert_request(row); sql_, prm = rc.q[-1][0], {p.a[0]: p.a for p in rc.q[-1][1]}
assert "WHERE NOT EXISTS (SELECT 1 FROM `req` WHERE alarm_id = @alarm_id AND status IN ('QUEUED', 'RUNNING'))" in sql_ and "IFNULL(MAX(run_no), 0) + 1" in sql_
assert "FROM (SELECT 1)" in sql_, "a SELECT with a WHERE needs a FROM in BigQuery"
assert prm["window_start"][1] == "TIMESTAMP" and prm["bytes_limit"][1] == "INT64" and prm["request_id"][2] == "R"
rc.affected = 0; assert bs.insert_request(row) is False and bs.claim("R", "w") is False; rc.affected = 1
assert bs.claim("R", "w") and "WHERE request_id = @r AND status = 'QUEUED'" in rc.q[-1][0]
assert bs.finalize("R", "w", "COMPLETED", {"matched_count": 3, "bytes_processed": 9}) and "AND status = 'RUNNING' AND claimed_by = @w" in rc.q[-1][0] and "matched_count = @matched_count" in rc.q[-1][0]
try: bs.finalize("R", "w", "COMPLETED", {"status": "x"}); raise SystemExit("finalize accepted an arbitrary column")
except ValueError: pass
bs.stale(60, 180); assert "COALESCE(heartbeat_at, started_at, requested_at)" in rc.q[-1][0] and "status = 'QUEUED' AND requested_at <" in rc.q[-1][0]
bs.heartbeat("R", "w"); assert "claimed_by = @w" in rc.q[-1][0]
run = {"request_id": "R", "alarm_id": "A", "requested_at": T0}; rc.rows = [Row(n=2)]
evil = "x') OR 1=1 --"
bs.query_results(run, "VALUE_DIFF", evil, evil, 50, 100)
for sqlq, pq in rc.q[-2:]:
    assert evil not in sqlq and "request_id = @r AND alarm_id = @a AND created_at >= @since" in sqlq, "scoped by run AND alarm, partition bounded, user text only as a parameter"
    assert "STRPOS(LOWER(record_key), LOWER(@kq)) > 0" in sqlq and any(p.a[2] == evil for p in pq)
assert "LIMIT @limit OFFSET @offset" in rc.q[-1][0] and "ORDER BY status, record_key" in rc.q[-1][0]
bs.get_run("A", "R"); assert "WHERE alarm_id = @a AND request_id = @r" in rc.q[-1][0]
bs.delete_run(run, "root", "why"); sq = rc.q[-1][0]; assert sq.startswith("BEGIN TRANSACTION;") and "DELETE FROM `resT` WHERE request_id = @r AND alarm_id = @a" in sq and "deleted_by = @u" in sq and sq.rstrip().endswith("COMMIT TRANSACTION;")
rc.rows = [Row(status="MATCHED", records=5, keys=5, a_records=5, b_records=5), Row(status="DUPLICATE_KEY", records=8, keys=3, a_records=4, b_records=5), Row(status="ONLY_IN_A", records=2, keys=2, a_records=2, b_records=0)]
cnt = bs.run_counts("R", "A", T0); assert cnt["duplicate_key_count"] == 3 and cnt["duplicate_record_count"] == 8 and cnt["matched_count"] == 5 and cnt["source_a_records"] == 11 and cnt["source_b_records"] == 10
assert bs.execute_insert("sql", {"w_from": W, "w_to": W, "request_id": "R"}, 777) == 99 and rc.q[-1][2] == 777, "the byte cap is handed to BigQuery"
bs.audit("X", "R", "A", "c", "u", {}); assert "INSERT INTO `aud`" in rc.q[-1][0]
rc.rows = [Row(n=3)]; rc.q.clear(); tot, al = bs.list_alarms(("OPEN", "PENDING"), "pgw_vs_ncc", 30, 50, 100)
cq, lq = rc.q[0], rc.q[1]
assert "state IN UNNEST(@states)" in cq[0] and "recon_id = @recon_id" in cq[0] and "INTERVAL @days DAY" in cq[0] and any(p.a[0] == "states" and p.a[2] == ["OPEN", "PENDING"] for p in cq[1]), "states / recon / window are parameters"
assert "ORDER BY window_start DESC, priority, alarm_id LIMIT @limit OFFSET @offset" in lq[0] and tot == 3
rc.q.clear(); rc.rows = [Row(n=0)]; bs.list_alarms(("OPEN",), None, 7, 10, 0); assert "recon_id = @recon_id" not in rc.q[0][0]
rc.q.clear(); rc.rows = [Row(alarm_id="A", request_id="R", run_no=2, status="FAILED", requested_at=T0)]; lb = bs.latest_by_alarm(["A", "B"])
assert "QUALIFY ROW_NUMBER() OVER (PARTITION BY alarm_id ORDER BY requested_at DESC) = 1" in rc.q[0][0] and lb["A"]["run_no"] == 2 and rc.q[0][1][0].a == ("ids", "STRING", ["A", "B"])
rc.rows = [Row(n=1)]; rc.item_t = "itm"; bs = dr.BqDetailStore(rc)
bs.list_alarms(["OPEN"], "r", 30, 10, 0, None, None, {"APN": "x'; DROP", "ROAMING_TYPE": "(null)"})
cnt = next(q for q in rc.q[::-1] if "COUNT(*)" in q[0]); assert "JSON_VALUE(dim_key, '$.APN') = @dv0" in cnt[0] and "JSON_VALUE(dim_key, '$.ROAMING_TYPE') IS NULL" in cnt[0], "dimension filter: name in SQL, value a parameter"
assert "DROP" not in cnt[0] and any(getattr(p, "a", (None,))[0] == "dv0" and p.a[2] == "x'; DROP" for p in cnt[1]), "a value never reaches the SQL text"
try: dr.DetailRecon(types.SimpleNamespace(list_alarms=lambda *a, **k: (0, []), latest_by_alarm=lambda ids: {})).list_alarms(dims={"A; DROP": "1"}); raise SystemExit("bad name accepted")
except dr.DetailError: pass
rc.rows = [Row(alarm_id="A1", measure="m", measure_label="M", priority=1, a_value=5, b_value=None, diff=None, diff_pct=None, a_rows=2, b_rows=None)]
got = bs.items_for(["A1"], W, W); isql = rc.q[-1][0]
assert "FROM `itm`" in isql and "item_status = 'BREACHED'" in isql and "window_start >= @wf AND window_start <= @wt" in isql and got["A1"][0]["b_value"] is None, "items: breached only, window-bounded"
print("9 BigQuery store: atomic insert (NOT EXISTS), guarded claim / finalize, alarm-scoped parameterised search, transactional delete, counts: ok")

# ---- 10 definition settings + DDL
for bad_, msg in (({"record_fields": [{"name": "x"}]}, "needs 'a' and 'b'"), ({"require_partition_filter": "yes"}, "true or false"), ({"record_id_a": 5}, "SQL expression"), ({"record_field": []}, "unknown setting")):
    x = json.loads(json.dumps(RAW)); x["detail"].update(bad_)
    try: rl.validate_definition(x); raise SystemExit("accepted " + str(bad_))
    except ValueError as e: assert msg in str(e), (msg, str(e))
dl = rl.validate_definition({**RAW, "detail": {"key": RAW["detail"]["key"]}})["detail"]
assert dl["record_id_a"] is None and dl["record_fields"] == [] and dl["require_partition_filter"] is False, "existing definitions need no change"
ddl = open(_paths.ROOT + "/sql/ddl_recon.sql").read(); mig = open(_paths.ROOT + "/sql/ddl_recon_detail_v2.sql").read()
for c in rl.RESULT_COLS: assert c in ddl, c
for t in ("recon_detail_result", "recon_detail_audit"): assert f"CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM.{t}`" in mig and f"CREATE TABLE IF NOT EXISTS `vf-uk-raid-pre-prod.VPDB_ADM.{t}`" in ddl
head = mig.split("-- Verify")[0]
assert head.count("ADD COLUMN IF NOT EXISTS") == 26 and "kms_key_name" in head and "DROP " not in head.upper() and "DELETE FROM" not in head.upper() and "status = 'COMPLETED' WHERE status = 'DONE'" in head
res_tbl = ddl[ddl.index("recon_detail_result` ("):ddl.index("recon_detail_audit` (")]; assert "partition_expiration_days" not in res_tbl, "results are kept until an administrator deletes them"
assert ddl.count("partition_expiration_days = 90") == 2, "the legacy summary / sample tables are untouched"
for c in ("override_by", "override_at", "override_reason", "bytes_estimated", "bytes_limit", "bytes_processed", "heartbeat_at", "duplicate_key_count", "duplicate_record_count", "deleted_by"):
    assert c in ddl and c in mig, c
print("10 definition settings optional + validated; DDL / migration: additive, repeatable, results never expire, legacy tables untouched: ok")
print("ALL DETAIL RECON ENGINE CHECKS PASSED")
