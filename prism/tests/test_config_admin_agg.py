"""config_admin agg-put / agg-show / agg-ddl / agg-check run end to end against a fake store and fake BigQuery.   python tests/test_config_admin_agg.py"""
import contextlib, io, json, sys, types
import _paths  # noqa: F401

class P:
    def __init__(self, *a, **k): self.a, self.k = a, k
bq = types.ModuleType("google.cloud.bigquery")
for n in ("ScalarQueryParameter", "ArrayQueryParameter", "StructQueryParameter", "ConnectionProperty", "EncryptionConfiguration", "Client"): setattr(bq, n, P)
class QJC:
    def __init__(self, **k): self.__dict__.update(k)
bq.QueryJobConfig = QJC
stg = types.ModuleType("google.cloud.storage"); stg.Client = P
g, gc = types.ModuleType("google"), types.ModuleType("google.cloud"); gc.bigquery, gc.storage = bq, stg; g.cloud = gc
for name, m in (("google", g), ("google.cloud", gc), ("google.cloud.bigquery", bq), ("google.cloud.storage", stg)): sys.modules[name] = m
import config_admin as ca, config_store as cs, agg_logic as al

R = types.SimpleNamespace
DEF = {"hour_expr": "SAFE.PARSE_TIMESTAMP('%Y-%m-%d-%H%M%S', STARTTIME)",
       "dimensions": [{"name": "EVENT_TYPE", "expr": "EVENT_TYPE"}, {"name": "NE", "expr": "NE_ID"}], "measures": [{"name": "data_volume", "expr": "MES_DATA_VOLUME"}]}
DET = "proj.VPDB_DAT.VP_T_EVENTS_DETAIL_PGW"

class Client:
    def __init__(self, tables): self.tables, self.queries = tables, []
    def query(self, sql, job_config=None): self.queries.append((sql, job_config)); return R()
    def get_table(self, name):
        if name not in self.tables: raise LookupError("Not found: " + name)
        return R(schema=[R(name=c) for c in self.tables[name]])
class Store:
    def __init__(self, client, agg=None): self.bq, self.agg, self.stored = R(client=client, enc=None), agg, []
    def sources(self): return ["PGW", "NCC"]
    def latest_source(self, s): return {"detail_table": DET} if s == "PGW" else None
    def latest_agg(self, s): return self.agg if s == "PGW" else None
    def put_agg(self, s, text, by, note=None): self.stored.append((s, al.validate(json.loads(text)), by)); self.agg = {"definition": al.validate(json.loads(text)), "active_from": "t0", "changed_at": "t1"}

def run(argv, store):
    ca.store = lambda: store
    out = io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
        code = ca.main(argv)
    return code, out.getvalue()

import tempfile, os
path = os.path.join(tempfile.mkdtemp(), "agg_PGW.json"); json.dump(DEF, open(path, "w"))
st = Store(Client({}))

# 1. agg-put stores the validated definition from a file path; a bad file is refused with every problem
code, out = run(["agg-put", "PGW", path, "--by", "rishi"], st)
assert code == 0 and st.stored[0][0] == "PGW" and st.stored[0][2] == "rishi" and "stored" in out, out
bad = os.path.join(tempfile.mkdtemp(), "bad.json"); json.dump({"hour_expr": "", "dimensions": []}, open(bad, "w"))
class Strict(Store):
    def put_agg(self, s, text, by, note=None):
        try: al.validate(json.loads(text))
        except ValueError as e: raise cs.ConfigError(str(e))
code, out = run(["agg-put", "PGW", bad, "--by", "x"], Strict(Client({})))
assert code == 2 and "hour_expr is required" in out and "at least one dimension" in out, out
print("1 agg-put: file path read, stored, bad definitions refused with all problems: ok")

# 2. agg-show
code, out = run(["agg-show", "PGW"], st); assert code == 0 and "aggregated since" in out and "EVENT_TYPE" in out, out
code, out = run(["agg-show"], st); assert "PGW: aggregated" in out and "NCC: not aggregated" in out, out
print("2 agg-show: one source with its definition, all sources with status: ok")

# 3. agg-ddl prints both CREATE TABLE statements (this is the command that crashed with NameError: agg_admin)
code, out = run(["agg-ddl", "PGW"], st)
assert code == 0 and "`proj.VPDB_DAT.VP_T_AGG_READINESS`" in out and "`proj.VPDB_DAT.VP_T_AGG_PGW`" in out, out
assert "window_hour TIMESTAMP NOT NULL" in out and "EVENT_TYPE STRING" in out and "data_volume FLOAT64" in out and "PARTITION BY DATE(window_hour)" in out
code, out = run(["agg-ddl", "NCC"], st); assert code == 2 and "no aggregation definition" in out, out
print("3 agg-ddl: prints the readiness and the aggregate CREATE TABLE; a source without a definition is explained: ok")

# 4. agg-check: dry-run of the SQL, tables present, columns complete / missing
cols = al.columns(al.validate(DEF)); agg_t, ready_t = al.table_names(DET, "PGW")
good = Client({agg_t: cols, ready_t: ["source_type"]}); st2 = Store(good, st.agg)
code, out = run(["agg-check", "PGW"], st2)
assert code == 0 and "the aggregation SQL is valid" in out and f"OK  {agg_t} exists" in out and good.queries[0][1].dry_run is True and "FROM `proj.VPDB_DAT.VP_T_EVENTS_DETAIL_PGW`" in good.queries[0][0], out
code, out = run(["agg-check", "PGW"], Store(Client({}), st.agg)); assert code == 2 and f"MISSING  {agg_t}" in out and "agg-ddl" in out, out
code, out = run(["agg-check", "PGW"], Store(Client({agg_t: ["window_hour", "EVENT_TYPE", "records"], ready_t: []}), st.agg))
assert code == 2 and "MISSING COLUMNS" in out and "ADD COLUMN IF NOT EXISTS NE STRING" in out and "data_volume FLOAT64" in out, out
print("4 agg-check: dry-run, missing tables and missing columns (with the ALTER TABLE lines) reported: ok")
print("ALL CONFIG ADMIN AGG CHECKS PASSED")
