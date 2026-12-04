"""GUI: alarms list, Run Detail Recon, See Results, history isolation, roles (Business Analyst / Viewer / Admin), CSRF, forged fields, scan-limit override,
deletion, safe errors. In-memory stores, no Google access.   python tests/test_gui_detail.py"""
import json, logging, re, sys, types
import _paths  # noqa: F401

class P:
    def __init__(self, *a, **k): pass
bq = types.ModuleType("google.cloud.bigquery")
for n in ("ScalarQueryParameter", "ArrayQueryParameter", "StructQueryParameter", "EncryptionConfiguration", "QueryJobConfig", "Client"): setattr(bq, n, P)
g, gc = types.ModuleType("google"), types.ModuleType("google.cloud"); gc.bigquery = bq; g.cloud = gc
sys.modules.update({"google": g, "google.cloud": gc, "google.cloud.bigquery": bq})
logging.disable(logging.CRITICAL)

import demo, demo_detail, rbac                      # noqa: E402
from app import create_app                          # noqa: E402
from detail_recon import DetailRecon                # noqa: E402
from store import MemoryStore                       # noqa: E402

PW = "Start-Pass-Word-42!"
GB = 1024 ** 3
A1, A2, A3, A4 = ("ALM-pgw_vs_ncc-2026112810-aaaa0001", "ALM-pgw_vs_ncc-2026112810-aaaa0002", "ALM-pgw_vs_ncc-2026112810-aaaa0003", "ALM-pgw_vs_ncc-2026112811-aaaa0004")

def fresh(dry_bytes=2 * GB):
    st = MemoryStore(); demo.seed_roles(st)
    for u, role in (("admin", "admin"), ("ops", "operator"), ("view", "viewer"), ("ann", "business-analyst"), ("coder", "code-editor")): demo.new_user(st, u, PW, role)
    ds = demo_detail.MemDetailStore(dry_bytes=dry_bytes).seed(); svc = DetailRecon(ds)
    app = create_app(st, demo.DemoConfig(), "k" * 40, dev=True, cache_seconds=0, detail=svc, detail_defs=demo_detail.demo_defs)
    return st, ds, svc, app

def token(c, path="/login"): return re.search(r'name="csrf_token" value="([^"]+)"', c.get(path).get_data(as_text=True)).group(1)
def post(c, path, data=None, tok_path="/login", **kw): return c.post(path, data={"csrf_token": token(c, tok_path), **(data or {})}, **kw)
def login(app, user):
    c = app.test_client(); r = post(c, "/login", {"username": user, "password": PW}); assert r.status_code == 302, (user, r.status_code); return c
def text(r): return r.get_data(as_text=True)
def worker(svc, n=5): return svc.run_pending(demo_detail.demo_defs(), "w1", n)
def gui_events(st, name): return [e for e in st.events if e["event"] == name]

# ---- 1 anonymous access and CSRF
st, ds, svc, app = fresh(); c = app.test_client()
r = c.get("/alarms"); assert r.status_code == 302 and "/login" in r.headers["Location"], "anonymous: sign in first"
r = c.get(f"/alarms/{A1}/detail"); assert r.status_code == 302 and "/login" in r.headers["Location"]
r = c.post(f"/alarms/{A1}/detail/run"); assert r.status_code == 400, "no CSRF token"
r = c.post(f"/alarms/{A1}/detail/run", data={"csrf_token": token(c)}); assert r.status_code == 302 and "/login" in r.headers["Location"] and not ds.reqs, "valid token but no session: redirected, nothing queued"
ann = login(app, "ann")
assert ann.post(f"/alarms/{A1}/detail/run", data={"csrf_token": "forged"}).status_code == 400 and not ds.reqs, "wrong CSRF token"
assert ann.post(f"/alarms/{A1}/detail/run").status_code == 400
assert ann.post(f"/alarms/{A1}/detail/{'REQ-x-12345678'}/delete", data={"csrf_token": "forged"}).status_code == 400
print("1 anonymous users sent to sign-in, every POST needs the session's CSRF token: ok")

# ---- 2 roles: Business Analyst runs, Viewer / Operator only view, Admin does everything; enforced by the routes
st, ds, svc, app = fresh()
ann, view, ops, adm, coder = (login(app, u) for u in ("ann", "view", "ops", "admin", "coder"))
page = text(ann.get("/alarms")); assert "Run Detail Recon" in page and "See Detail Recon results" in page and "Count Mismatch" in page and "Alarms</a>" in page
assert "No Detail Recon has been run for this alarm yet" in page and 'class="iconbtn view" href=' not in page and ">no run yet<" not in page, "never run: the eye icon is disabled (no link), no run-count column"
for who in (view, ops):
    page = text(who.get("/alarms")); assert "See Detail Recon results" in page and "/detail/run" not in page, "view-only roles get no run button"
    assert who.get(f"/alarms/{A1}/detail").status_code == 200, "...but can open results"
    r = post(who, f"/alarms/{A1}/detail/run", tok_path="/alarms"); assert r.status_code == 403 and not ds.reqs, "a hidden button is not the protection: the route refuses"
assert gui_events(st, "ACCESS_DENIED"), "refusals are audited"
assert coder.get("/alarms").status_code == 403 and coder.get(f"/alarms/{A1}/detail").status_code == 403, "no module, no access"
assert post(coder, f"/alarms/{A1}/detail/run", tok_path="/account/password").status_code == 403
r = post(ann, f"/alarms/{A1}/detail/run", tok_path="/alarms"); assert r.status_code == 302 and "/detail?run=REQ-" in r.headers["Location"], r.headers.get("Location")
assert len(ds.reqs) == 1
perm = lambda role: rbac.clean(rbac.BUILTIN_ROLES[role]["permissions"])          # noqa: E731
assert perm("business-analyst")["detail_recon"] == rbac.EDIT and perm("business-analyst")["detail_admin"] == rbac.NONE
for role in ("viewer", "operator"): assert perm(role)["detail_recon"] == rbac.VIEW and perm(role)["alarms"] == rbac.VIEW and perm(role)["detail_admin"] == rbac.NONE
assert perm("admin")["detail_admin"] == rbac.EDIT and perm("admin")["detail_recon"] == rbac.EDIT and perm("admin")["alarms"] == rbac.VIEW
assert rbac.effective({}, {"alarms": 2})["alarms"] == rbac.VIEW, "alarms never above View"
assert all(perm(r)["alarms"] == rbac.NONE for r in ("code-editor", "code-approver", "dashboard-creator", "dashboard-publisher")), "existing roles unchanged"
print("2 Business Analyst runs; Viewer and Operator view only (button hidden AND route refuses); no module = 403; existing roles unchanged: ok")

# ---- 3 forged scope and limit parameters never reach the service
st, ds, svc, app = fresh(); ann = login(app, "ann"); n_before = len(ds.reqs)
for forged in ({"dim_key": '{"APN":"x"}'}, {"recon_id": "other"}, {"window_start": "2020-01-01"}, {"dims": "APN=x"}, {"max_bytes": "99999999999999"}, {"bytes_limit": "1"},
               {"is_admin": "1"}, {"user": "admin"}, {"ROAMING_TYPE": "9"}):
    r = post(ann, f"/alarms/{A1}/detail/run", forged, tok_path="/alarms"); assert r.status_code == 400, forged
assert post(ann, f"/alarms/{A1}/detail/run?dims=APN%3Dx&max_bytes=1", {}, tok_path="/alarms").status_code == 400, "query string parameters are refused too"
assert len(ds.reqs) == n_before and len(gui_events(st, "DETAIL_RECON_REJECTED")) == 10, "nothing queued, every attempt audited"
r = post(ann, f"/alarms/{A3}/detail/run", tok_path="/alarms"); rid = ds.list_runs(A3)[0]["request_id"]
q = ds.reqs[rid]; assert q["recon_id"] == "pgw_vs_ncc" and json.loads(q["dims_filter"]) == {"ROAMING_TYPE": "0", "APN": "ims"} and q["dim_key"] == ds.alarms[A3]["dim_key"], "the scope is the alarm's own, from the database"
for bad in ("../etc/passwd", "a b", "x" * 300, "ab"):
    assert ann.get(f"/alarms/{bad}/detail").status_code == 404, bad
assert ann.get(f"/alarms/{A1}/detail?run=garbage").status_code == 404 and ann.get("/alarms/ALM-nope-2026-xxxx/detail").status_code == 404
print("3 forged dimension keys / window / recon / byte limits / identity fields refused and audited; the scope is read from the alarm; bad ids = 404: ok")

# ---- 3b one-sided alarm (MISSING_IN_B): records of A only are listed, and the page explains the empty side
st, ds, svc, app = fresh(); ds.one_sided = "A"; ann = login(app, "ann")
post(ann, f"/alarms/{A3}/detail/run", tok_path="/alarms"); worker(svc)
page = text(ann.get(f"/alarms/{A3}/detail")); assert 'id="dr-why-empty"' in page and "ONLY_IN_A" in page and "Records on one side only" in page, page[:300]
assert "Source B:" in page and "0 rows</b> for this window" in page, "B has nothing in the window: said so"
st, ds, svc, app = fresh(); ds.one_sided = "B"; ann = login(app, "ann")
post(ann, f"/alarms/{A3}/detail/run", tok_path="/alarms"); worker(svc)
page = text(ann.get(f"/alarms/{A3}/detail")); assert "Source A:" in page and "none with this alarm" in page and "detail.dimensions" in page, "rows exist but not for these dimension values: said so"
st, ds, svc, app = fresh(); ann = login(app, "ann"); post(ann, f"/alarms/{A3}/detail/run", tok_path="/alarms"); worker(svc)
assert 'id="dr-why-empty"' not in text(ann.get(f"/alarms/{A3}/detail")), "both sides have records: no explanation box"
print("3b one-sided alarm: only the records of the side that has them, and a plain explanation of the empty side: ok")

# ---- 4 scan limit: refused, no browser bypass, only the administrator overrides with a reason
st, ds, svc, app = fresh(dry_bytes=250 * GB); ann, view, adm = (login(app, u) for u in ("ann", "view", "admin"))
r = post(ann, f"/alarms/{A1}/detail/run", tok_path="/alarms"); loc = r.headers["Location"]
refused = ds.list_runs(A1)[0]; assert refused["status"] == "REFUSED" and refused["bytes_estimated"] == 250 * GB and not ds.results
page = text(ann.get(loc)); assert "not started" in page and "250.0 GB" in page and "200.0 GB" in page and "exceeds the limit" in page
assert "Run anyway" not in page and "Only an administrator" in page, "an analyst sees the reason and who to ask, not an override form"
r = post(ann, f"/alarms/{A1}/detail/run", {"override_reason": "I really need this now"}, tok_path="/alarms")
assert r.status_code == 403 and len(ds.reqs) == 1, "an analyst cannot override with a hand-made form"
assert gui_events(st, "DETAIL_OVERRIDE_DENIED") and any(e["event"] == "OVERRIDE_DENIED" and e["actor"] == "ann" for e in ds.audit_log)
r = post(adm, f"/alarms/{A1}/detail/run", {"override_reason": "no"}, tok_path="/alarms"); assert r.status_code == 302 and len(ds.reqs) == 1, "a reason that is too short is refused"
page = text(adm.get(loc)); assert "Run anyway" in page and 'name="override_reason"' in page, "the administrator gets the override form"
r = post(adm, f"/alarms/{A1}/detail/run", {"override_reason": "month-end investigation INC-123"}, tok_path="/alarms")
ok = ds.list_runs(A1)[0]; assert ok["status"] == "QUEUED" and ok["override_by"] == "admin" and ok["override_reason"] == "month-end investigation INC-123"
ev = gui_events(st, "DETAIL_LIMIT_OVERRIDE")[0]; assert "estimate_bytes=%d" % (250 * GB) in ev["detail"] and "limit_bytes=%d" % (200 * GB) in ev["detail"] and "month-end investigation INC-123" in ev["detail"] and ev["actor"] == "admin"
assert any(e["event"] == "LIMIT_OVERRIDE" and e["actor"] == "admin" for e in ds.audit_log), "also in the Detail Recon audit table"
worker(svc); assert ds.reqs[ok["request_id"]]["status"] == "COMPLETED"
page = text(adm.get(f"/alarms/{A1}/detail")); assert "limit overridden" in page
print("4 scan limit: refused with estimate and reason, analyst cannot override, administrator overrides with a reason, estimate / limit / reason / who audited: ok")

# ---- 5 result page states
st, ds, svc, app = fresh(); ann, view = login(app, "ann"), login(app, "view")
page = text(ann.get(f"/alarms/{A1}/detail")); assert "No results yet" in page and "Run Detail Recon" in page, "empty state with an action"
page = text(view.get(f"/alarms/{A1}/detail")); assert "No results yet" in page and "/detail/run" not in page and "view results only" in page, "empty state for a viewer: explanation, no action"
r = post(ann, f"/alarms/{A1}/detail/run", tok_path="/alarms"); loc = r.headers["Location"]
page = text(ann.get(loc)); assert "queued" in page and 'http-equiv="refresh"' in page, "queued state refreshes by itself"
r = post(ann, f"/alarms/{A1}/detail/run", tok_path="/alarms", follow_redirects=True)
assert len(ds.reqs) == 1 and "already queued" in text(r) and gui_events(st, "DETAIL_RECON_DUPLICATE"), "no equivalent request is started twice; the user is told and it is audited"
rq = svc.store.next_queued(1)[0]; svc.store.claim(rq["request_id"], "w1")
page = text(ann.get(loc)); assert "running" in page and 'http-equiv="refresh"' in page
ds.reqs[rq["request_id"]]["status"] = "QUEUED"; ds.reqs[rq["request_id"]]["claimed_by"] = None
ds.fail_next = "BadRequest 400: Access Denied: Table p.d.DET_PGW: User x@y.iam password=hunter2 Traceback (most recent call last): File \"/srv/app/recon.py\", line 9"
worker(svc); assert ds.reqs[rq["request_id"]]["status"] == "FAILED"
page = text(ann.get(loc)); assert "could not be completed" in page and rq["request_id"] in page and 'http-equiv="refresh"' not in page
for secret in ("hunter2", "Traceback", "/srv/app", "x@y.iam", "Access Denied", "DET_PGW", "password="): assert secret not in page, f"failed run leaks {secret!r}"
assert "Run Detail Recon again" in page
post(ann, f"/alarms/{A1}/detail/run", tok_path="/alarms"); worker(svc)                      # a retry after a failure
page = text(ann.get(f"/alarms/{A1}/detail")); assert "Run 2" in page and "summary" in page and "MATCHED" in page, "opens the latest COMPLETED run by itself"
page = text(ann.get(f"/alarms/{A1}/detail?run={rq['request_id']}")); assert "could not be completed" in page, "any historical run can be opened"
print("5 states: empty, queued, running, failed (no secrets / stack / SQL), retry, latest completed opens by itself, history run opens on request: ok")

# ---- 6 results: five statuses, filters, search, pagination, escaping
st, ds, svc, app = fresh(); ann = login(app, "ann")
post(ann, f"/alarms/{A1}/detail/run", tok_path="/alarms"); worker(svc)
page = text(ann.get(f"/alarms/{A1}/detail"))
for st_ in ("MATCHED", "VALUE_DIFF", "ONLY_IN_A", "ONLY_IN_B", "DUPLICATE_KEY"): assert st_ in page
run = ds.list_runs(A1)[0]; assert (run["matched_count"], run["value_diff_count"], run["only_in_a_count"], run["only_in_b_count"], run["duplicate_key_count"], run["duplicate_record_count"]) == (40, 6, 4, 3, 2, 6)
assert "records of 2 duplicated key(s)" in page and "<b>40</b>" in page and "<b>6</b>" in page, "summary counts of all five statuses; duplicate keys and records are different numbers"
assert "59 record(s)" in page and "page 1 of 2" in page and "Next" in page, "server-side pagination"
p2 = text(ann.get(f"/alarms/{A1}/detail?run={run['request_id']}&page=2")); assert "page 2 of 2" in p2 and "Previous" in p2 and p2.count("<tr><td><span class=\"badge") == 9
rows = lambda html: html.count('<tr><td><span class="badge')           # noqa: E731
only = text(ann.get(f"/alarms/{A1}/detail?run={run['request_id']}&status=DUPLICATE_KEY")); assert rows(only) == 6 and "A-CDR-0054a" in only and "MATCHED</span></td>" not in only
assert rows(text(ann.get(f"/alarms/{A1}/detail?status=VALUE_DIFF"))) == 6
ks = text(ann.get(f"/alarms/{A1}/detail?key=S0042")); assert rows(ks) == 1 and "VALUE_DIFF" in ks, "matching-key search"
rs = text(ann.get(f"/alarms/{A1}/detail?rid=B-RDR-0052")); assert rows(rs) == 1 and "ONLY_IN_B" in rs, "source record id search (side B)"
rs = text(ann.get(f"/alarms/{A1}/detail?rid=a-cdr-0054b")); assert rows(rs) == 1, "record id search is case-insensitive and finds duplicate records"
assert rows(text(ann.get(f"/alarms/{A1}/detail?status=VALUE_DIFF&key=S0001"))) == 0 and "No record matches this filter" in text(ann.get(f"/alarms/{A1}/detail?status=VALUE_DIFF&key=S0001"))
assert rows(text(ann.get(f"/alarms/{A1}/detail?status=BOGUS"))) == 50, "an unknown status filter is ignored, not trusted"
xss = text(ann.get(f"/alarms/{A1}/detail?key=%3Cscript%3Ealert(1)%3C/script%3E")); assert "<script>alert(1)</script>" not in xss and "&lt;script&gt;" in xss, "search text is escaped"
ds.results[run["request_id"]] = []; ds.reqs[run["request_id"]].update(matched_count=0, value_diff_count=0, only_in_a_count=0, only_in_b_count=0, duplicate_key_count=0, duplicate_record_count=0)
assert "found no records on either side" in text(ann.get(f"/alarms/{A1}/detail")), "empty result is explained"
print("6 results: five-status summary, status filter, key search, record-id search, pagination, escaping, empty explanation: ok")

# ---- 7 history isolation: two alarms with the same window and dimension key
st, ds, svc, app = fresh(); ann = login(app, "ann"); assert ds.alarms[A1]["dim_key"] == ds.alarms[A2]["dim_key"] and ds.alarms[A1]["window_start"] == ds.alarms[A2]["window_start"]
post(ann, f"/alarms/{A1}/detail/run", tok_path="/alarms"); worker(svc); r1 = ds.list_runs(A1)[0]["request_id"]
post(ann, f"/alarms/{A2}/detail/run", tok_path="/alarms"); worker(svc); r2 = ds.list_runs(A2)[0]["request_id"]
p1, p2 = text(ann.get(f"/alarms/{A1}/detail")), text(ann.get(f"/alarms/{A2}/detail"))
assert r1 in p1 and r2 not in p1 and r2 in p2 and r1 not in p2, "each alarm shows only its own runs"
assert ann.get(f"/alarms/{A2}/detail?run={r1}").status_code == 404 and ann.get(f"/alarms/{A1}/detail?run={r2}").status_code == 404, "a run of another alarm cannot be opened through this one"
p_a3 = text(ann.get(f"/alarms/{A3}/detail")); assert "No results yet" in p_a3 and r1 not in p_a3 and r2 not in p_a3
al = text(ann.get("/alarms?view=all")); assert al.count('class="iconbtn view" href="/alarms/') == 2 and "run 1:" not in al, "the eye icon is enabled for exactly the two alarms that have a run; no run-count text"
print("7 same window + same dimension key, different alarm ids: separate runs, separate history, cross-alarm run ids give 404: ok")

# ---- 8 historical deletion: administrator only, audited, request stays
st, ds, svc, app = fresh(); ann, view, adm = login(app, "ann"), login(app, "view"), login(app, "admin")
post(ann, f"/alarms/{A1}/detail/run", tok_path="/alarms"); worker(svc); rid = ds.list_runs(A1)[0]["request_id"]
assert "Administrator: delete" not in text(ann.get(f"/alarms/{A1}/detail")) and "Administrator: delete" in text(adm.get(f"/alarms/{A1}/detail"))
for who in (ann, view):
    r = post(who, f"/alarms/{A1}/detail/{rid}/delete", {"reason": "cleanup after testing"}, tok_path="/alarms"); assert r.status_code == 403 and ds.results.get(rid), "analyst and viewer cannot delete"
r = post(adm, f"/alarms/{A1}/detail/{rid}/delete", {"reason": ""}, tok_path="/alarms"); assert r.status_code == 302 and ds.results.get(rid) and not gui_events(st, "DETAIL_RUN_DELETED"), "a reason is required"
r = post(adm, f"/alarms/{A1}/detail/{rid}/delete", {"reason": "cleanup", "evil": "1"}, tok_path="/alarms"); assert r.status_code == 400
r = post(adm, f"/alarms/{A2}/detail/{rid}/delete", {"reason": "wrong alarm id here"}, tok_path="/alarms"); assert ds.results.get(rid), "deleting through another alarm id does nothing"
r = post(adm, f"/alarms/{A1}/detail/{rid}/delete", {"reason": "retention decision 2026-11"}, tok_path="/alarms"); assert r.status_code == 302
assert not ds.results.get(rid) and rid in ds.reqs and ds.reqs[rid]["deleted_by"] == "admin"
ev = gui_events(st, "DETAIL_RUN_DELETED")[0]; assert ev["actor"] == "admin" and rid in ev["detail"] and "retention decision 2026-11" in ev["detail"]
assert any(e["event"] == "DELETED" and e["actor"] == "admin" and e["request_id"] == rid for e in ds.audit_log), "also in the Detail Recon audit table"
assert sum(1 for e in gui_events(st, "ACCESS_DENIED") if "detail" in e["detail"]) == 2, "the two refused deletions (analyst, viewer) are in the GUI audit log"
page = text(adm.get(f"/alarms/{A1}/detail")); assert "results deleted" in page and "retention decision 2026-11" in page and "Run 1" in page, "the request stays in the history"
assert post(adm, f"/alarms/{A1}/detail/not-a-request/delete", {"reason": "cleanup"}, tok_path="/alarms").status_code == 404
print("8 deletion: administrator only, reason required, alarm-scoped, audited (GUI audit log and Detail Recon audit), request kept in history: ok")

# ---- 9 audit of a run: user, alarm, request, reconciliation, estimate, status
st, ds, svc, app = fresh(); ann = login(app, "ann"); post(ann, f"/alarms/{A3}/detail/run", tok_path="/alarms"); worker(svc)
ev = gui_events(st, "DETAIL_RECON_REQUESTED")[0]; rid = ds.list_runs(A3)[0]["request_id"]
assert ev["actor"] == "ann" and f"alarm={A3}" in ev["detail"] and "recon=pgw_vs_ncc" in ev["detail"] and f"request={rid}" in ev["detail"] and "status=QUEUED" in ev["detail"] and f"estimate_bytes={2 * GB}" in ev["detail"] and f"limit_bytes={200 * GB}" in ev["detail"]
assert [e["event"] for e in ds.audit_log if e["request_id"] == rid] == ["REQUESTED", "STARTED", "COMPLETED"] and ds.audit_log[0]["actor"] == "ann"
print("9 audit: user, alarm, request, reconciliation, window, estimate, limit, status are recorded: ok")

# ---- 10 safe errors
st, ds, svc, app = fresh(); ann = login(app, "ann"); ds.broken = True
for url in ("/alarms", f"/alarms/{A1}/detail"):
    r = ann.get(url); body = text(r); assert r.status_code == 200 and "logged" in body, url
    for secret in ("hunter2", "Traceback", "/srv/app", "x@y.iam", "BigQuery error"): assert secret not in body, (url, secret)
r = post(ann, f"/alarms/{A1}/detail/run", tok_path="/alarms", follow_redirects=True); body = text(r)
assert "could not be started" in body and "hunter2" not in body and "/srv/app" not in body and "Traceback" not in body and not ds.reqs
nogui = create_app(st, demo.DemoConfig(), "k" * 40, dev=True, cache_seconds=0); c = login(nogui, "ann"); r = c.get("/alarms"); assert r.status_code == 503 and "Not configured" in text(r)
print("10 safe errors: storage failures give a generic message (no SQL, accounts, paths or stack), unconfigured instance says so: ok")

# ---- 11 upgrade of stored roles: seed-roles adds the new modules without changing set levels
import manage                                        # noqa: E402
st2 = MemoryStore()
old = {m: lv for m, lv in rbac.BUILTIN_ROLES["viewer"]["permissions"].items() if m not in ("alarms", "detail_recon", "detail_admin")}
st2.put_role("viewer", "old", old, True, "t"); st2.put_role("admin", "old", {m: d["max"] for m, d in rbac.MODULES.items() if m not in ("alarms", "detail_recon", "detail_admin")}, True, "t")
st2.put_role("custom", "mine", {"lookups": 2}, True, "t")
manage.main(["seed-roles"], store=st2)
v, a, cu = (rbac.clean(rbac.loads(st2.get_role(n)["permissions"])) for n in ("viewer", "admin", "custom"))
assert v["alarms"] == rbac.VIEW and v["detail_recon"] == rbac.VIEW and v["detail_admin"] == rbac.NONE, "viewer upgraded"
assert a["detail_admin"] == rbac.EDIT and a["detail_recon"] == rbac.EDIT, "admin upgraded"
assert cu["alarms"] == rbac.NONE and cu["detail_recon"] == rbac.NONE and cu["lookups"] == rbac.EDIT, "custom roles keep their levels; new modules default to No access"
assert st2.get_role("business-analyst"), "the Business Analyst role is created"
print("11 seed-roles upgrade: built-in roles gain the new modules, custom roles get No access, Business Analyst created: ok")
# ---- 12 alarm list inputs are validated and bounded by the service
import detail_recon as dr                          # noqa: E402
st, ds, svc, app = fresh()
for bad in ((), ("BOGUS",)):
    try: svc.list_alarms(states=bad); raise SystemExit("accepted states " + str(bad))
    except dr.DetailError: pass
assert svc.list_alarms(states=("OPEN", "BOGUS"), limit=10 ** 6)["limit"] == dr.MAX_PAGE and [r["state"] for r in svc.list_alarms(states=("OPEN", "BOGUS"))["rows"]] == ["OPEN", "OPEN"]
ann = login(app, "ann"); page = text(ann.get("/alarms?view=nonsense&days=abc&page=-4&recon=%3Cx%3E")); assert "Count Mismatch" in page and "&lt;x&gt;" not in page and "<x>" not in page
assert "Count Missing in NCC" in text(ann.get("/alarms?view=all")) and "Count Missing in NCC" in text(ann.get("/alarms")), "pending alarms are active"
assert "ALM-pgw_vs_ncc-2026112810-aaaa0002" not in text(ann.get("/alarms")) and "ALM-pgw_vs_ncc-2026112810-aaaa0002" in text(ann.get("/alarms?view=history")), "DIRTY alarms are history, not operational"
print("12 alarm list: states / paging / filters validated and bounded, DIRTY alarms only under History: ok")
# ---- 12b dimension filter from the dashboard + the measures that are mismatched
st, ds, svc, app = fresh(); ann = login(app, "ann")
page = text(ann.get("/alarms?view=all&recon=pgw_vs_ncc&days=365&dim.ROAMING_TYPE=0&dim.APN=wap"))
assert A4 in page and A3 not in page and A1 not in page and 'id="al-context"' in page and "wap" in page, "only the alarm with these dimension values"
assert ds.last_list["dims"] == {"ROAMING_TYPE": "0", "APN": "wap"}, "values travel as filter values, names checked against the definition"
assert "Mismatched measures" in page and "<b>Count</b>" in page and "none</span>" in page, "a MISSING_IN_B alarm shows the A value and 'none' for B"
page = text(ann.get("/alarms?view=active&recon=pgw_vs_ncc&days=365"))
assert "PGW 1,000" in page and "NCC 940" in page and "(6.00%)" in page, "a mismatch shows both sides and the difference"
page = text(ann.get("/alarms?view=all&recon=pgw_vs_ncc&days=365&dim.EVIL=1&dim.APN=ims"))
assert "was ignored: it is not a dimension" in page and ds.last_list["dims"] == {"APN": "ims"}, "an unknown dimension name is ignored with a message and never reaches the query"
page = text(ann.get("/alarms?view=all&days=365&dim.APN=ims")); assert ds.last_list["dims"] is None, "without a reconciliation there is nothing to validate the name against: no filter"
import re as _re
page = text(ann.get("/alarms?view=all&recon=pgw_vs_ncc&days=365&dim.APN=ims"))
assert '<input type="hidden" name="dim.APN" value="ims">' in page, "the filter survives the Apply button"
print("12b alarm list: dimension filter from the dashboard (names validated), breached measures with both sides: ok")

# ---- 13 the real demo entry point: a Business Analyst can run and read a Detail Recon end to end
demo_app, demo_pw = demo.build_demo()
c = demo_app.test_client(); r = post(c, "/login", {"username": "analyst1", "password": demo_pw}); assert r.status_code == 302
page = text(c.get("/alarms")); assert "Count Mismatch" in page and "Run Detail Recon" in page
r = post(c, f"/alarms/{A1}/detail/run", tok_path="/alarms", follow_redirects=True); page = text(r)
assert r.status_code == 200 and "Run 1" in page and "MATCHED" in page and "59 record(s)" in page, "the demo worker ran the request at once"
cv = demo_app.test_client(); post(cv, "/login", {"username": "viewer1", "password": demo_pw}); assert "59 record(s)" in text(cv.get(f"/alarms/{A1}/detail")) and post(cv, f"/alarms/{A1}/detail/run", tok_path="/alarms").status_code == 403
print("13 demo mode (PRISM_GUI_DEV=1): analyst1 runs and reads a Detail Recon, viewer1 reads it but cannot run: ok")

# ---- on-demand worker start (detail_launcher): configured by environment, can never break the request
import detail_launcher as dl
assert dl.from_env({"PRISM_DETAIL_LAUNCH": "off"}) is None, "off = nothing is started"
assert dl.detect_mode({}) == "subprocess" and dl.detect_mode({"K_SERVICE": "prism-gui"}) == "cloudrun", "mode is detected, not configured"
assert dl.from_env({"K_SERVICE": "prism-gui"}, "p") is not None, "Cloud Run with no settings: job prism-detail-worker"
assert dl.from_env({"PRISM_DETAIL_RUNNER": "/nonexistent/recon_runner.py"}) is None, "no runner on this machine (the GUI image) and not on Cloud Run: nothing to start"
try: dl.from_env({"PRISM_DETAIL_LAUNCH": "bogus"}, "p"); raise SystemExit("misconfiguration accepted")
except RuntimeError: pass
calls = []
class Sess:
    def __init__(self, code=200): self.code = code
    def post(self, url, json=None, timeout=None): calls.append(url); return types.SimpleNamespace(status_code=self.code, text="denied")
dl.cloudrun_launcher("prism-detail", "proj", "europe-west2", session=Sess())()
assert calls == ["https://run.googleapis.com/v2/projects/proj/locations/europe-west2/jobs/prism-detail:run"], calls
dl.cloudrun_launcher("projects/a/locations/b/jobs/c", "x", "y", session=Sess())(); assert calls[-1].endswith("projects/a/locations/b/jobs/c:run")
try: dl.cloudrun_launcher("j", "p", "l", session=Sess(403))(); raise SystemExit("HTTP 403 ignored")
except RuntimeError: pass
procs = []
class Pr:
    def __init__(self, cmd, **k): self.cmd, self.pid, self.alive = cmd, 1, True; procs.append(self)
    def poll(self): return None if self.alive else 0
sp = dl.subprocess_launcher("py", "runner.py", popen=Pr); sp(); sp()
assert len(procs) == 1 and procs[0].cmd == ["py", "runner.py", "detail-worker"], "one worker at a time per GUI process"
procs[0].alive = False; sp(); assert len(procs) == 2
import os; os.environ["PRISM_DETAIL_LAUNCH"] = "subprocess"; os.environ["PRISM_DETAIL_PYTHON"] = "py"
hook = dl.from_env(); assert hook is not None, "orchestrator/recon_runner.py exists next to gui/"
def broken(): raise OSError("no python")
dl.subprocess_launcher = lambda *a, **k: broken
os.environ["PRISM_DETAIL_LAUNCH"] = "subprocess"; dl.from_env()()           # a failing start is logged, never raised
print("on-demand worker start: Cloud Run job / subprocess, misconfiguration refused, failures never reach the user: ok")
print("ALL GUI DETAIL RECON CHECKS PASSED")
