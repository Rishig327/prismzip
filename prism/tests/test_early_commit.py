"""Early commit: wait_for_job commits at JOB_STATE_RESOURCE_CLEANING_UP only when the data check passes; counts_settled is strict.  python tests/test_early_commit.py"""
import sys, types
import _paths  # noqa: F401

class P:
    def __init__(self, *a, **k): self.a, self.k = a, k
bq = types.ModuleType("google.cloud.bigquery")
for n in ("ScalarQueryParameter", "ArrayQueryParameter", "StructQueryParameter", "ConnectionProperty", "EncryptionConfiguration", "QueryJobConfig", "Client"): setattr(bq, n, P)
stg = types.ModuleType("google.cloud.storage"); stg.Client = P
g, gc = types.ModuleType("google"), types.ModuleType("google.cloud"); gc.bigquery, gc.storage = bq, stg; g.cloud = gc
for name, m in (("google", g), ("google.cloud", gc), ("google.cloud.bigquery", bq), ("google.cloud.storage", stg)): sys.modules[name] = m
ga = types.ModuleType("googleapiclient"); gd = types.ModuleType("googleapiclient.discovery"); gd.build = lambda *a, **k: None
sys.modules["googleapiclient"], sys.modules["googleapiclient.discovery"] = ga, gd

import file_tracker as ft, run_prism_batch as rpb

# ---- a scripted job: states over time, a clock that only moves when the code sleeps
clock = [0.0]; beats = []
rpb.time.time = lambda: clock[0]
rpb.time.sleep = lambda s: clock.__setitem__(0, clock[0] + s)
rpb.safe_heartbeat = lambda *a, **k: beats.append(clock[0])
def script(*states):
    it = iter(states); last = [None]
    def get(job_id):
        try: last[0] = next(it)
        except StopIteration: pass
        return last[0]
    rpb.get_job_state = get
R, C, D = "JOB_STATE_RUNNING", rpb.CLEANING_UP, "JOB_STATE_DONE"
tr = object()

# 1. cleaning up + data complete -> commit now (early), without waiting for DONE
script(R, R, C); asked = []
o = rpb.wait_for_job(tr, "J", "run", "PGW", ready=lambda: asked.append(1) or True)
assert o and o.early and o.state == C and asked == [1] and clock[0] == 20, (o.early, clock[0])
# 2. cleaning up but the data check says "not yet" -> keeps waiting, commits when it passes
clock[0] = 0; script(R, C, C, C, D); answers = iter([False, True])
o = rpb.wait_for_job(tr, "J", "run", "PGW", ready=lambda: next(answers))
assert o and o.early and clock[0] == 20, "second look passed"
# 3. the check never passes -> the old behaviour: commit when the job is DONE (not early)
clock[0] = 0; script(R, C, C, D)
o = rpb.wait_for_job(tr, "J", "run", "PGW", ready=lambda: False)
assert o and not o.early and o.state == D
# 4. a failing check (BigQuery error) is treated as "not yet", never as ready and never raises
clock[0] = 0; script(R, C, D)
def boom(): raise RuntimeError("BQ down")
o = rpb.wait_for_job(tr, "J", "run", "PGW", ready=boom); assert o and not o.early
# 5. no ready function (orphan recovery, old callers): only DONE counts
clock[0] = 0; script(C, C, D); o = rpb.wait_for_job(tr, "J", "run", "PGW"); assert o and not o.early and o.state == D
# 6. failed / cancelled job is not committable
for bad in ("JOB_STATE_FAILED", "JOB_STATE_CANCELLED"):
    clock[0] = 0; script(R, bad); o = rpb.wait_for_job(tr, "J", "run", "PGW", ready=lambda: True); assert not o and o.state == bad
# 7. a job that fails while cleaning up and has not passed the check is never committed
clock[0] = 0; script(C, "JOB_STATE_FAILED"); o = rpb.wait_for_job(tr, "J", "run", "PGW", ready=lambda: False); assert not o
# 8. polling is every POLL_SECONDS (10 s), the heartbeat only every 60 s
clock[0] = 1000.0; beats.clear(); script(*([R] * 14 + [D])); rpb.wait_for_job(tr, "J", "run", "PGW")
assert clock[0] == 1000 + 14 * rpb.POLL_SECONDS and beats == [1000.0, 1060.0, 1120.0], (clock[0], beats)
print("1 wait_for_job: early commit only when cleaning up AND the data check passes; otherwise DONE; failures and BigQuery errors never commit; 10 s polling, 60 s heartbeat: ok")

# 9. THE trigger Dataflow really offers: the job is still RUNNING (it spends ~2 min stopping workers after its last write).
#    No look at the data before READY_AFTER_SECONDS, then every READY_EVERY_SECONDS; commit the moment every file is fully loaded.
clock[0] = 1000.0; script(*([R] * 200)); looked = []
def ready_at(t_ok): return lambda: (looked.append(clock[0] - 1000) or (clock[0] - 1000) >= t_ok)
A, E = rpb.READY_AFTER_SECONDS, rpb.READY_EVERY_SECONDS          # the settings in use (defaults can be tuned): first look after A seconds, then every E
assert A > 0 and E >= rpb.POLL_SECONDS and A % rpb.POLL_SECONDS == 0 and E % rpb.POLL_SECONDS == 0
o = rpb.wait_for_job(tr, "J", "run", "PGW", ready=ready_at(A + 2 * E))
assert o and o.early and o.state == R and looked == [float(A), float(A + E), float(A + 2 * E)], (looked, A, E)
# 10. never ready: the looks slow down to once a minute after 15 min, and the wait still ends with the job (DONE) = old behaviour
clock[0] = 1000.0; looked.clear(); script(*([R] * 140 + [D])); o = rpb.wait_for_job(tr, "J", "run", "PGW", ready=ready_at(10 ** 9))
gaps = {round(b - a) for a, b in zip(looked, looked[1:]) if a < 880} | {round(b - a) for a, b in zip(looked, looked[1:]) if a >= 900}
assert o and not o.early and o.state == D and gaps == {E, 60} and looked[0] == A, (gaps, looked[:3], looked[-3:])
assert [x for x in looked if x < 900] == [float(t) for t in range(A, 900, E)] and all(b - a == 60 for a, b in zip(looked, looked[1:]) if a >= 900), "every E seconds in the first 15 min, then one a minute"
# 11. a job that has not started running (or a failed one) is never looked at
clock[0] = 1000.0; looked.clear(); script("JOB_STATE_PENDING", "JOB_STATE_QUEUED", D); o = rpb.wait_for_job(tr, "J", "run", "PGW", ready=ready_at(0)); assert not looked and not o.early
# 12. the check raising (BigQuery error) while RUNNING is not fatal and is retried at the next time
clock[0] = 1000.0; calls = []
def flaky():
    calls.append(clock[0] - 1000)
    if len(calls) == 1: raise RuntimeError("BQ hiccup")
    return True
script(*([R] * 50)); o = rpb.wait_for_job(tr, "J", "run", "PGW", ready=flaky); assert o and o.early and calls == [float(A), float(A + E)], calls
print("4 data-check trigger: first look after READY_AFTER_SECONDS, then every READY_EVERY_SECONDS (every 60 s after 15 min), commits at once when complete, never before the job runs, errors retried: ok")

# ---- finish_job never raises and never blocks forever
clock[0] = 0; script(C, C, "JOB_STATE_FAILED"); assert rpb.finish_job("J") == "JOB_STATE_FAILED"
clock[0] = 0; script(C); assert rpb.finish_job("J", max_wait_s=60) is None and clock[0] >= 60
def broken(job_id): raise RuntimeError("API down")
rpb.get_job_state = broken; assert rpb.finish_job("J") is None
print("2 finish_job: logs the final state, gives up after its limit, swallows API errors: ok")

# ---- counts_settled: every file accounted for, or not ready
class T(ft.FileTracker):
    def __init__(self, counts, errors, present=True): self._c, self._e, self._p, self.big_queries = counts, errors, present, 0
    def read_counts_present(self, claimed): return self._p
    def collect_counts(self, t, claimed): self.big_queries += 1; return self._c
    def file_errors(self, claimed): self.big_queries += 1; return self._e
claimed = {"F1": 1, "F2": 1}
assert T({"F1": (10, 9, 1), "F2": (5, 5, 0)}, {}).counts_settled(None, claimed)
assert not T({"F1": (10, 9, 1), "F2": (5, 4, 0)}, {}).counts_settled(None, claimed), "a file still being loaded (read != loaded + rejected)"
assert not T({"F1": (10, 9, 1)}, {}).counts_settled(None, claimed), "no count row for F2 yet"
assert T({"F1": (10, 9, 1)}, {"F2": "decoder crashed"}).counts_settled(None, claimed), "a recorded decoder error accounts for the file"
assert not T({"F1": (10, 9, 1), "F2": (0, 0, 0)}, {}).counts_settled(None, claimed, allow_empty=False)
assert T({"F1": (10, 9, 1), "F2": (0, 0, 0)}, {}).counts_settled(None, claimed, allow_empty=True), "empty files allowed"
assert not T({"F1": (10, 9, 1), "F2": (0, 3, 0)}, {}).counts_settled(None, claimed, allow_empty=True), "rows without a read count are never settled"
cheap = T({"F1": (10, 9, 1), "F2": (5, 5, 0)}, {}, present=False)
assert not cheap.counts_settled(None, claimed) and cheap.big_queries == 0, "no read-count row yet: the three-table check is not even run"
print("3 counts_settled is strict: any gap, mismatch or missing count = not ready: ok")
print("ALL EARLY COMMIT CHECKS PASSED")
