"""Alarm Dashboard (Release 5): configuration validation, ONE renderer for different reconciliations, real data, DIRTY excluded everywhere, filters and context from the
Reconciliation Dashboard, configurable and bounded drill-down, forged parameters, Run Detail Recon / See Results on the right alarm, empty / error / pagination states, RBAC.
In-memory stores and a demo runner; no Google access.   python tests/test_gui_alarm_dash.py
What this does NOT prove: that the SQL runs on BigQuery. The SQL is checked by its text and parameters; the demo runner computes the answer from the query's structured spec."""
import json, logging, re, sys, types
from datetime import datetime, timedelta, timezone
import _paths  # noqa: F401

class P:
    def __init__(self, *a, **k): pass
bq = types.ModuleType("google.cloud.bigquery")
for n in ("ScalarQueryParameter", "ArrayQueryParameter", "StructQueryParameter", "EncryptionConfiguration", "QueryJobConfig", "Client"): setattr(bq, n, P)
g, gc = types.ModuleType("google"), types.ModuleType("google.cloud"); gc.bigquery = bq; g.cloud = gc
sys.modules.update({"google": g, "google.cloud": gc, "google.cloud.bigquery": bq})
logging.disable(logging.CRITICAL)

import alarm_dash, demo, demo_alarms, demo_detail, demo_recon, rbac                # noqa: E402
import recon_logic as rl                                                          # noqa: E402
from app import create_app                                                        # noqa: E402
from dash_exec import QueryError                                                  # noqa: E402
from detail_recon import DetailRecon                                              # noqa: E402
from store import MemoryStore                                                     # noqa: E402

PW = "Start-Pass-Word-42!"
UTC = timezone.utc
P1, P2 = "pgw_vs_ncc", "msc_vs_billing"
TODAY = datetime.now(UTC).date()
D = lambda n: (TODAY - timedelta(days=n)).isoformat()                             # noqa: E731
RANGE = f"date_from={D(3)}&date_to={D(0)}"
LO, HI = datetime.combine(TODAY - timedelta(days=3), datetime.min.time(), tzinfo=UTC), datetime.combine(TODAY + timedelta(days=1), datetime.min.time(), tzinfo=UTC)

def fresh(defs=None):
    defs = defs or demo_recon.demo_defs_all()
    st = MemoryStore(); demo.seed_roles(st)
    st.put_role("dash-only", "recon dashboards, no alarms", {"recon_dash": 1, "data_recon": 1}, True, "t")
    st.put_role("alarms-only", "alarms but no recon dashboards", {"alarms": 1, "detail_recon": 1}, True, "t")
    for u, role in (("admin", "admin"), ("ops", "operator"), ("view", "viewer"), ("ann", "business-analyst"), ("coder", "code-editor"), ("dashonly", "dash-only"), ("alarmsonly", "alarms-only")):
        demo.new_user(st, u, PW, role)
    ds = demo_detail.MemDetailStore().seed(); demo_alarms.seed_alarms(ds, defs)
    ar, rr = demo_alarms.AlarmDemoRunner(ds), demo_recon.ReconDemoRunner(defs)
    runner = demo_alarms.CombinedRunner(None, rr, ar)
    app = create_app(st, demo.DemoConfig(), "k" * 40, dev=True, cache_seconds=0, runner=runner, detail=DetailRecon(ds), detail_defs=lambda: defs)
    return st, ds, ar, app, defs

def token(c, path="/login"): return re.search(r'name="csrf_token" value="([^"]+)"', c.get(path).get_data(as_text=True)).group(1)
def login(app, user):
    c = app.test_client(); r = c.post("/login", data={"csrf_token": token(c), "username": user, "password": PW}); assert r.status_code == 302, (user, r.status_code); return c
def post(c, path, data=None, tok_path="/"): return c.post(path, data={"csrf_token": token(c, tok_path), **(data or {})})
def text(r): return r.get_data(as_text=True)
def plain(html): return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html))
def qs(url):
    from urllib.parse import parse_qs, urlparse
    return {k: v for k, v in parse_qs(urlparse(url.replace("&amp;", "&")).query).items()}
def section(html, ident):
    i = html.index(f'id="{ident}"'); j = html.find('<div class="card"', i + 10); return html[i:j if j > 0 else None]
def hb(html):
    """[(label, href, n)] of the horizontal bar list in an HTML fragment."""
    out = []
    for m in re.finditer(r'<li><span class="hl">(.*?)</span><span class="hv"><i[^>]*></i></span><b>([\d,]+)</b></li>', html, re.S):
        a = re.search(r'<a href="([^"]+)">([^<]*)</a>', m.group(1)); label = a.group(2) if a else re.sub(r"<[^>]+>", "", m.group(1)).split(" ")[0]
        out.append((label, a.group(1).replace("&amp;", "&") if a else None, int(m.group(2).replace(",", ""))))
    return out
def table_ids(html): return re.findall(r'<tr class="ad-row"><td><span class="hint">([^<]+)</span>', html)
def kpi(html, ident): return int(re.search(rf'id="{ident}">([\d,]+)<', html).group(1).replace(",", ""))
def mine(ds, recon, **kw):
    """Independent expectation straight from the stored alarms: non-DIRTY alarms of one reconciliation in the range."""
    lo, hi = kw.get("lo", LO), kw.get("hi", HI)
    return [a for a in ds.alarms.values() if a["recon_id"] == recon and a["state"] != "DIRTY" and lo <= a["window_start"] < hi]

st, ds, ar, app, defs = fresh()
ann = login(app, "ann")
n1, n2 = len(mine(ds, P1)), len(mine(ds, P2))
assert n1 > 25 and n2 > 25 and any(a["state"] == "DIRTY" for a in ds.alarms.values()), "the demo data must exercise the rules (DIRTY present, enough rows to paginate)"

# ---- 1 configuration: defaults, validation, example file
raw1 = json.loads(json.dumps(demo_detail.DEMO_RAW)); raw1.pop("dashboard", None)
a1 = rl.validate_definition(raw1)["dashboard"]["alarms"]
assert a1["drilldown"] == ["window", "ROAMING_TYPE", "APN"] and a1["distribution_dimensions"] == ["ROAMING_TYPE", "APN"] and a1["page_size"] == 25 and a1["top_n"] == 10
assert a1["default_view"] == "all" and a1["sort"] == {"by": "created", "dir": "desc"} and a1["labels"]["title"] == "pgw_vs_ncc · alarms" and a1["labels"]["dimensions"]["APN"] == "Apn", "defaults come from the definition"
a2 = defs[P2]["dashboard"]["alarms"]
assert a2["drilldown"] == ["window", "SERVICE", "MSC", "ROUTE"] and a2["page_size"] == 5 and a2["sort"] == {"by": "priority", "dir": "asc"} and a2["labels"]["dimensions"]["SERVICE"] == "Service line" and a2["labels"]["dimensions"]["MSC"] == "Switch"
def bad(patch, msg, base=demo_detail.DEMO_RAW):
    x = json.loads(json.dumps(base)); x["dashboard"] = {"alarms": patch}
    try: rl.validate_definition(x)
    except ValueError as e: assert msg in str(e), (patch, str(e)); return
    raise AssertionError(f"should be refused: {patch}")
bad({"drilldown": ["GHOST"]}, "not dimensions of the reconciliation"); bad({"drilldown": ["APN", "window"]}, "can only be the first level"); bad({"drilldown": ["APN", "APN"]}, "must not repeat")
bad({"drilldown": "APN"}, "list of at most"); bad({"drilldown": ["window"] + ["APN"] * 9}, "list of at most"); bad({"drilldown": [1]}, "list of at most")
bad({"distribution_dimensions": []}, "non-empty"); bad({"distribution_dimensions": ["GHOST"]}, "non-empty"); bad({"page_size": 1}, "page_size"); bad({"page_size": True}, "page_size"); bad({"top_n": 99}, "top_n")
bad({"default_view": "dirty"}, "default_view"); bad({"sort": {"by": "alarm_name; DROP"}}, "sort.by"); bad({"sort": {"dir": "up"}}, "sort.dir"); bad({"sort": "created"}, "sort must be")
bad({"labels": {"title": ""}}, "labels.title"); bad({"labels": {"dimensions": {"GHOST": "x"}}}, "labels.dimensions"); bad({"labels": {"colour": "x"}}, "unknown setting"); bad({"labels": "x"}, "must be an object")
bad({"nonsense": 1}, "unknown setting"); bad("x", "dashboard.alarms must be an object")
ok = json.loads(json.dumps(demo_detail.DEMO_RAW)); ok["dashboard"] = {"alarms": {"drilldown": []}}; assert rl.validate_definition(ok)["dashboard"]["alarms"]["drilldown"] == [], "an empty sequence switches the drill-down off"
ex = {"recon_id": "reference_example", **json.load(open("docs/examples/recon_full_reference.json"))}; exd = rl.validate_definition(ex)["dashboard"]["alarms"]; assert exd["drilldown"][0] == "window" and "labels" in exd, "the reference example documents the block and validates"
print("1 dashboard.alarms: complete defaults from the definition, every setting validated against the definition, drill-down sequence configurable (incl. empty), example validates: ok")

# ---- 2 ONE renderer, two different reconciliations, no hard-coded names in the generic files
p1, p2 = text(ann.get(f"/alarm-dashboards/{P1}?{RANGE}")), text(ann.get(f"/alarm-dashboards/{P2}?{RANGE}"))
assert "<h1>PGW vs NCC · alarms</h1>" in p1 and "<h1>MSC to billing: alarms</h1>" in p2 and "<b>PGW</b> (A) compared with <b>NCC</b> (B)" in p1 and "<b>MSC</b> (A) compared with <b>Billing</b> (B)" in p2
assert "Roaming Type" in p1 and "Service line" in p2 and "Switch" in p2 and "Service line" not in p1 and "Talk minutes" not in p1 and "P3 · Charge" in p2 and "P3 · " not in p1, "labels, dimensions, priorities come from each definition"
idx = text(ann.get("/alarm-dashboards")); assert "PGW vs NCC · alarms" in idx and "MSC to billing: alarms" in idx and f"/alarm-dashboards/{P2}" in idx
import os
root = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "gui")
generic = [open(os.path.join(root, f), encoding="utf-8").read() for f in ("alarm_dash.py", "templates/alarm_dash.html", "templates/alarm_dash_index.html")]
for src in generic:
    for word in ("pgw", "ncc", "roaming", "apn", "msc", "billing", "event_type", "operator", "country"):
        assert not re.search(r"\b" + word, src, re.I), f"hard-coded name {word!r} in a generic file"
print("2 the same renderer serves two differently configured reconciliations; the generic files contain no source / dimension names: ok")

# ---- 3 real data, DIRTY excluded from tiles, charts, drill-down and table
for pg, recon in ((p1, P1), (p2, P2)):
    exp = mine(ds, recon); act = [a for a in exp if a["state"] in ("PENDING", "OPEN", "ACKNOWLEDGED")]
    assert kpi(pg, "ad-total") == len(exp) and kpi(pg, "ad-active") == len(act), (recon, kpi(pg, "ad-total"), len(exp))
    assert sum(n for _, _, n in hb(section(pg, "ad-drill"))) == len(exp), "the drill-down level adds up to the same population"
    types = {}
    for a in exp: types[a["alarm_type"]] = types.get(a["alarm_type"], 0) + 1
    got = {l.lower().replace(" ", "_"): n for l, _, n in hb(pg.split('class="grid2"')[1].split("By priority")[0])}; assert got == {k.lower(): v for k, v in types.items()}, ("by type", got, types)
dirty = [a["alarm_id"] for a in ds.alarms.values() if a["state"] == "DIRTY"]
big = text(ann.get(f"/alarm-dashboards/{P1}?{RANGE}&sort=alarm_id&dir=asc&state=all")); assert not any(i in big for i in dirty), "no DIRTY alarm id anywhere on the page"
assert "ALM-pgw_vs_ncc-2026112810-aaaa0002" not in big and "DIRTY" not in re.sub(r'<p class="hint" id="ad-rule">.*?</p>', "", big, flags=re.S).replace("DIRTY alarms are", ""), "no DIRTY state badge or tile"
for q in ar.calls: assert "DIRTY" not in q.sql and "DIRTY" not in repr(q.params) and "DIRTY" not in q.spec["states"], "no query ever asks for DIRTY"
assert all(("state IN UNNEST(@states)" in q.sql) for q in ar.calls if q.spec["kind"] != "alarm_measures") and all("state IN UNNEST(@states)" in q.sql for q in ar.calls)
r = ann.get(f"/alarm-dashboards/{P1}?{RANGE}&state=DIRTY"); body = text(r); assert r.status_code == 200 and "DIRTY alarms are replaced alarms" in body.replace("The state filter", "the state filter") and kpi(body, "ad-total") == n1, "a forged state=DIRTY is refused with a reason"
items_total = sum(1 for i in ds.items if i["recon_id"] == P1 and i["alarm_id"] in {a["alarm_id"] for a in mine(ds, P1)})
meas = {m[0]: m for m in re.findall(r"<tr><td>(Count|Volume)</td><td>(\d)</td><td[^>]*>([\d,]+)</td><td[^>]*>([\d,]+)</td>", p1)}
assert sum(int(m[2].replace(",", "")) + int(m[3].replace(",", "")) for m in meas.values()) == items_total, "measure-level panel = every item of exactly the alarms in view (breached + OK)"
exp_br = sum(1 for i in ds.items if i["recon_id"] == P1 and i["measure"] == "cdr_count" and i["item_status"] == "BREACHED" and i["alarm_id"] in {a["alarm_id"] for a in mine(ds, P1)})
assert int(meas["Count"][2].replace(",", "")) == exp_br
print("3 tiles, charts, drill-down level and table are computed from the stored alarms and never include DIRTY (also checked on every query issued): ok")

# ---- 4 filters (tiles / charts / table all respect them), sorting, search, hour context
def ids_all(url, pages=20):
    out = []
    for p in range(1, pages + 1):
        h = text(ann.get(url + f"&page={p}")); got = table_ids(h)
        if not got: break
        out += got
        if f"page {p} of" not in h or "Next" not in h: break
    return out
for flt, pred in (("state=active", lambda a: a["state"] in ("PENDING", "OPEN", "ACKNOWLEDGED")), ("state=OPEN", lambda a: a["state"] == "OPEN"), ("state=RESOLVED", lambda a: a["state"] == "RESOLVED"),
                  ("type=MISSING_IN_A", lambda a: a.get("alarm_type") == "MISSING_IN_A"), ("priority=2", lambda a: a.get("priority") == 2), ("measure=data_volume", lambda a: a.get("driving_measure") == "data_volume")):
    pg = text(ann.get(f"/alarm-dashboards/{P1}?{RANGE}&{flt}")); exp = [a for a in mine(ds, P1) if pred(a)]
    assert kpi(pg, "ad-total") == len(exp), (flt, kpi(pg, "ad-total"), len(exp))
    assert sorted(ids_all(f"/alarm-dashboards/{P1}?{RANGE}&{flt}")) == sorted(a["alarm_id"] for a in exp), flt
    assert sum(n for _, _, n in hb(section(pg, "ad-drill"))) == len(exp), "the drill-down level follows the filter"
    assert sum(n for _, _, n in hb(section(pg, "ad-dist"))) == len(exp), "the distribution chart follows the filter (every alarm has the dimension)"
pg = text(ann.get(f"/alarm-dashboards/{P1}?{RANGE}&type=MISMATCH&priority=1&state=active")); exp = [a for a in mine(ds, P1) if a.get("alarm_type") == "MISMATCH" and a.get("priority") == 1 and a["state"] in ("PENDING", "OPEN", "ACKNOWLEDGED")]
assert kpi(pg, "ad-total") == len(exp), "filters combine"
one = mine(ds, P1)[3]; frag = one["alarm_id"][-8:]; pg = text(ann.get(f"/alarm-dashboards/{P1}?{RANGE}&q={frag}")); assert table_ids(pg) == [one["alarm_id"]], "alarm id search"
for badq in ("a b", "x'; DROP", "<script>", "a" * 61):
    r = ann.get(f"/alarm-dashboards/{P1}?{RANGE}&q={badq}"); assert r.status_code == 200 and "alarm id search was ignored" in text(r), badq
for bad_f, msg in (("type=NOPE", "type filter was ignored"), ("priority=9", "priority filter was ignored"), ("priority=x", "priority filter was ignored"), ("measure=ghost", "measure filter was ignored"),
                   ("state=nope", "state filter was ignored"), ("dim=GHOST", "distribution dimension was ignored"), ("sort=alarm_name%3BDROP", "sort was ignored"), ("dir=sideways", "sort was ignored"), ("page=abc", "page number was ignored")):
    r = ann.get(f"/alarm-dashboards/{P1}?{RANGE}&{bad_f}"); b = text(r); assert r.status_code == 200 and msg in b and kpi(b, "ad-total") == n1, bad_f
# hour context
w = ds.alarms["ALM-pgw_vs_ncc-2026112810-aaaa0001"]["window_start"]; wtok = w.strftime("%Y%m%d%H")
hr = text(ann.get(f"/alarm-dashboards/{P1}?{RANGE}&hour={wtok}")); exp = [a for a in mine(ds, P1) if a["window_start"] == w]
assert kpi(hr, "ad-total") == len(exp) and sorted(table_ids(hr)) == sorted(a["alarm_id"] for a in exp) and 'id="ad-hour">' in hr and 'id="ad-clear-hour"' in hr, "an hour filters tiles, charts and table"
last = ar.calls[-1]
assert all(q.spec["to_ts"] - q.spec["from_ts"] == timedelta(hours=1) and q.spec["from_ts"] == w for q in ar.calls[-6:]), "every query of the page is limited to that hour"
r = ann.get(f"/alarm-dashboards/{P1}?{RANGE}&hour=2020010100"); assert "selected hour was ignored" in text(r) and kpi(text(r), "ad-total") == n1, "hour outside the dates (recon_dash.parse_range)"
r = ann.get(f"/alarm-dashboards/{P1}?{RANGE}&hour={wtok[:-2]}30"); assert "selected hour was ignored" in text(r)
r = ann.get(f"/alarm-dashboards/{P1}?date_from=junk&date_to={D(0)}"); assert "not a valid date" in text(r) and r.status_code == 200
r = ann.get(f"/alarm-dashboards/{P1}?date_from={D(400)}&date_to={D(0)}"); assert "longer than" in text(r), "range longer than max_days"
r = ann.get(f"/alarm-dashboards/{P1}?date_from={D(0)}&date_to={D(3)}"); assert "start is after the end" in text(r)
narrow = text(ann.get(f"/alarm-dashboards/{P1}?date_from={D(0)}&date_to={D(0)}")); exp = mine(ds, P1, lo=datetime.combine(TODAY, datetime.min.time(), tzinfo=UTC)); assert kpi(narrow, "ad-total") == len(exp), "the date range filters"
# sorting
asc, desc = ids_all(f"/alarm-dashboards/{P1}?{RANGE}&sort=alarm_id&dir=asc"), ids_all(f"/alarm-dashboards/{P1}?{RANGE}&sort=alarm_id&dir=desc"); assert asc == sorted(asc) and desc == asc[::-1] and len(asc) == n1
bywin = ids_all(f"/alarm-dashboards/{P1}?{RANGE}&sort=window&dir=desc"); wins = [ds.alarms[i]["window_start"] for i in bywin]; assert wins == sorted(wins, reverse=True)
byprio = ids_all(f"/alarm-dashboards/{P2}?{RANGE}"); pr = [ds.alarms[i]["priority"] for i in byprio]; assert pr == sorted(pr), "P2 is configured to sort by priority ascending"
print("4 state / type / priority / measure / alarm-id filters combine and drive tiles, charts and table; hour and dates come from recon_dash.parse_range; sorting is whitelisted; bad values are ignored with a message: ok")

# ---- 5 navigation from the Reconciliation Dashboard
wd = w.date().isoformat(); rd = text(ann.get(f"/recon-dashboards/{P1}?period=day&at={wd}&hour={wtok}")); href = re.search(r'id="rd-alarms" href="([^"]+)"', rd).group(1).replace("&amp;", "&")
assert href.startswith(f"/alarm-dashboards/{P1}?") and qs(href)["hour"] == [wtok] and qs(href)["date_from"] == [wd] and qs(href)["date_to"] == [wd]
nav = text(ann.get(href)); assert 'id="ad-hour">' in nav and kpi(nav, "ad-total") == len([a for a in mine(ds, P1) if a["window_start"] == w]), "the hour selected on the main dashboard filters the alarm table"
rt = json.loads(ds.alarms["ALM-pgw_vs_ncc-2026112810-aaaa0001"]["dim_key"])["ROAMING_TYPE"]
dv = text(ann.get(f"/recon-dashboards/{P1}?period=day&at={wd}&hour={wtok}&dv={rt}")); hv = re.search(r'id="rd-alarms" href="([^"]+)"', dv).group(1).replace("&amp;", "&")
assert qs(hv)["dd"] == [rt] and qs(hv)["hour"] == [wtok], "the dimension value chosen on the main dashboard is the next drill level of the alarm dashboard"
dd1 = text(ann.get(hv)); assert kpi(dd1, "ad-total") == len([a for a in mine(ds, P1) if a["window_start"] == w and json.loads(a["dim_key"])["ROAMING_TYPE"] == rt])
mon = datetime.strptime(D(1), "%Y-%m-%d").replace(tzinfo=timezone.utc); mon -= timedelta(days=mon.weekday())
nh = re.search(r'id="rd-alarms" href="([^"]+)"', text(ann.get(f"/recon-dashboards/{P1}?period=week&at={D(1)}"))).group(1).replace("&amp;", "&"); assert "hour" not in qs(nh)
nn = text(ann.get(nh)); assert kpi(nn, "ad-total") == len(mine(ds, P1, lo=mon, hi=mon + timedelta(days=7))) and 'id="ad-hour">' not in nn, "no hour: the dashboard's dates"
back = re.search(r'id="ad-back-recon" href="([^"]+)"', nav).group(1).replace("&amp;", "&"); assert back.startswith(f"/recon-dashboards/{P1}?") and qs(back)["hour"] == [wtok] and ann.get(back).status_code == 200, "back to the reconciliation dashboard keeps the context"
print("5 the Alarms button of the Reconciliation Dashboard opens this dashboard with reconciliation, dates and hour; the way back keeps them: ok")

# ---- 6 drill-down: sequence from the definition, level by level, table follows
def level(url):
    h = text(ann.get(url)); return h, hb(section(h, "ad-drill"))
h0, rows0 = level(f"/alarm-dashboards/{P1}?{RANGE}")
assert "alarms by <b>Hour</b>" in h0 and "Level 1 of 3" in h0 and sum(n for _, _, n in rows0) == n1 and all("hour=" in (u or "") and "dd=" not in u for _, u, _ in rows0), "level 1 = the time level: a click selects the hour"
hour_url = rows0[0][1]; h1, rows1 = level(hour_url); hr_alarms = [a for a in mine(ds, P1) if a["window_start"].strftime("%Y%m%d%H") == qs(hour_url)["hour"][0]]
assert "alarms by <b>Roaming Type</b>" in h1 and "Level 2 of 3" in h1 and sum(n for _, _, n in rows1) == len(hr_alarms) and 'id="ad-drill-back"' in h1 and 'id="ad-drill-reset"' in h1, "level 2 = first dimension of the sequence"
exp1 = {}
for a in hr_alarms: v = json.loads(a["dim_key"])["ROAMING_TYPE"]; exp1[v] = exp1.get(v, 0) + 1
assert {l: n for l, _, n in rows1} == exp1
val, u2, n_val = rows1[0]; assert qs(u2)["dd"] == [val] and qs(u2)["hour"] == qs(hour_url)["hour"], "values are added to the path; the context stays"
h2, rows2 = level(u2); sub = [a for a in hr_alarms if json.loads(a["dim_key"])["ROAMING_TYPE"] == val]
assert "alarms by <b>Apn</b>" in h2 and "Level 3 of 3" in h2 and sum(n for _, _, n in rows2) == len(sub) == n_val and sorted(table_ids(h2)) == sorted(a["alarm_id"] for a in sub), "the table follows the drill-down path"
assert f"Roaming Type: {val}" in plain(h2) and "Hour: " in plain(h2), "the selected context is shown (breadcrumb)"
val2, u3, _ = rows2[0]; assert qs(u3)["dd"] == [val, val2]
h3 = text(ann.get(u3)); fin = [a for a in sub if json.loads(a["dim_key"])["APN"] == val2]
assert 'id="ad-drill-done"' in h3 and sorted(table_ids(h3)) == sorted(a["alarm_id"] for a in fin), "all levels chosen: the table lists the alarms of the selection"
assert kpi(h3, "ad-total") == len(fin), "tiles follow the path as well"
back = re.search(r'id="ad-drill-back" href="([^"]+)"', h3).group(1).replace("&amp;", "&"); assert qs(back)["dd"] == [val] and ann.get(back).status_code == 200, "back one level"
reset = re.search(r'id="ad-drill-reset" href="([^"]+)"', h3).group(1).replace("&amp;", "&"); assert "dd" not in qs(reset) and "hour" not in qs(reset), "reset drill-down: back to the dashboard's date context"
crumb = re.findall(r'<a href="([^"]+)">([^<]+)</a>', section(h3, "ad-crumbs").split('<span style="float:right">')[0]); assert [c[1] for c in crumb][:1] == [f"Hour: {rows0[0][0]}"] and any(c[1] == f"Roaming Type: {val}" for c in crumb), crumb
back_to_val = next(c[0] for c in crumb if c[1] == f"Roaming Type: {val}").replace("&amp;", "&"); assert qs(back_to_val)["dd"] == [val], "a breadcrumb returns to that level"
# a different sequence on the other reconciliation: Hour > Service > Switch > Route, labels from its own config
g0, rows = level(f"/alarm-dashboards/{P2}?{RANGE}"); assert "Level 1 of 4" in g0
g1, rows = level(rows[0][1]); assert "alarms by <b>Service line</b>" in g1 and "Level 2 of 4" in g1
g2, rows = level(rows[0][1]); assert "alarms by <b>Switch</b>" in g2; g3, rows = level(rows[0][1]); assert "alarms by <b>Route</b>" in g3 and "Level 4 of 4" in g3
# a sequence without the time level, and a disabled one
raw_c = json.loads(json.dumps(demo_recon.DEMO_RAW_2)); raw_c["recon_id"] = "route_first"; raw_c["dashboard"] = {"alarms": {"drilldown": ["ROUTE", "SERVICE"], "page_size": 20}}
raw_d = json.loads(json.dumps(demo_recon.DEMO_RAW_2)); raw_d["recon_id"] = "no_drill"; raw_d["dashboard"] = {"alarms": {"drilldown": []}}
defs3 = {**demo_recon.demo_defs_all(), "route_first": rl.validate_definition(raw_c), "no_drill": rl.validate_definition(raw_d)}
st3, ds3, ar3, app3, _ = fresh(defs3); ann3 = login(app3, "ann")
hc = text(ann3.get(f"/alarm-dashboards/route_first?{RANGE}")); assert "alarms by <b>Route</b>" in hc and "Level 1 of 2" in hc, "no 'window' level: the sequence starts with the first dimension"
rows = hb(section(hc, "ad-drill")); assert sum(n for _, _, n in rows) == len(mine(ds3, "route_first")) and qs(rows[0][1])["dd"] == [rows[0][0]]
hc2 = text(ann3.get(rows[0][1])); assert "alarms by <b>Service</b>" in hc2 and "Level 2 of 2" in hc2
hnd = text(ann3.get(f"/alarm-dashboards/no_drill?{RANGE}")); assert 'id="ad-drill"' not in hnd and 'id="ad-table"' in hnd, "an empty sequence switches the drill-down off"
hh = text(ann3.get(f"/alarm-dashboards/route_first?{RANGE}&hour={wtok}")); assert "alarms by <b>Route</b>" in hh, "an hour from the context does not disturb a sequence without a time level"
print("6 drill-down: sequence from the definition (default, explicit, without the time level, off), level by level, table / tiles follow, crumbs, back, reset, labels from config: ok")

# ---- 7 drill-down is bounded, validated and cannot leave the reconciliation or the time context
base_n = len(ar.calls)
def issued(since): return ar.calls[since:]
for forged, why in ((f"dd=roaming_type1", "dd while the time level is not chosen"), (f"hour={wtok}&dd=a&dd=b&dd=c", "more values than levels"), (f"hour={wtok}&dd=nope", "value not in the data"),
                    (f"hour={wtok}&dd=x%27%20OR%201%3D1%20--", "SQL in a value"), (f"hour={wtok}&dd=" + "z" * 201, "value too long"), (f"hour={wtok}&dd=a%0Ab", "control character"),
                    (f"hour={wtok}&dd=%3Cscript%3Ealert(1)%3C%2Fscript%3E", "markup in a value"), (f"hour={wtok}&dd=" + "%00", "NUL")):
    since = len(ar.calls); r = ann.get(f"/alarm-dashboards/{P1}?{RANGE}&{forged}"); body = text(r)
    assert r.status_code == 200 and "drill-down selection was ignored" in body, why
    assert "<script>alert" not in body and "OR 1=1" not in body, why
    assert kpi(body, "ad-total") == len(mine(ds, P1)) if "hour=" not in forged else True
    for q in issued(since): assert "OR 1=1" not in q.sql and "DROP" not in q.sql and (q.spec["kind"] == "alarm_exists" or all(not (isinstance(p[2], str) and "OR 1=1" in p[2]) for p in q.params)), "a forged value is never in SQL text; after the check it is not even a parameter of the other queries"
# a value that exists but only in ANOTHER reconciliation / outside the hour is rejected too
other = json.loads(next(a for a in mine(ds, P2))["dim_key"])["SERVICE"]; r = ann.get(f"/alarm-dashboards/{P1}?{RANGE}&hour={wtok}&dd={other}"); assert "drill-down selection was ignored" in text(r), "another reconciliation's value"
tw = [a for a in mine(ds, P1) if a["window_start"] != w and json.loads(a["dim_key"])["ROAMING_TYPE"].startswith("roaming_type")]
only_elsewhere = {json.loads(a["dim_key"])["APN"] for a in tw} - {json.loads(a["dim_key"])["APN"] for a in mine(ds, P1) if a["window_start"] == w}
if only_elsewhere:
    r = ann.get(f"/alarm-dashboards/{P1}?{RANGE}&hour={wtok}&dd=roaming_type1&dd={sorted(only_elsewhere)[0]}"); assert "drill-down selection was ignored" in text(r), "a value that exists, but not under this path / hour"
# the seeded DIRTY alarm (roaming 1 / apn internet) shares its key with the OPEN alarm aaaa0001, so that path exists through the OPEN one; a value only a DIRTY alarm has must not
ds.alarms["ALM-pgw_vs_ncc-2026112810-aaaa0002"]["dim_key"] = json.dumps({"ROAMING_TYPE": "only-dirty", "APN": "x"}, separators=(",", ":"))
r = ann.get(f"/alarm-dashboards/{P1}?{RANGE}&hour={wtok}&dd=only-dirty"); assert "drill-down selection was ignored" in text(r), "a value that exists only on DIRTY alarms is not in the operational data"
ds.alarms["ALM-pgw_vs_ncc-2026112810-aaaa0002"]["dim_key"] = json.dumps({"ROAMING_TYPE": "1", "APN": "internet"}, separators=(",", ":"))
# the drill-down FIELD is never read from the browser
since = len(ar.calls); r = ann.get(f"/alarm-dashboards/{P1}?{RANGE}&hour={wtok}&field=APN&drill=APN&level=3&dd_field=APN&dimension=APN&group=ROAMING_TYPE"); body = text(r)
grp = [q for q in issued(since) if q.spec["kind"] == "alarm_group" and q.spec["field"] != "ROAMING_TYPE" and q.spec["limit"] == 50]
assert r.status_code == 200 and "alarms by <b>Roaming Type</b>" in body and not grp, "forged field names have no effect: the level is the configured sequence at the path length"
# every query of every drill step is inside the reconciliation, the dates and the states of the page
since = len(ar.calls); level(u3)
for q in issued(since): assert q.spec["recon_id"] == P1 and ("recon_id", "STRING", P1) in q.params and LO <= q.spec["from_ts"] and q.spec["to_ts"] <= HI and set(q.spec["states"]) <= set(alarm_dash.SHOWN_STATES), q.spec["kind"]
for q in issued(since):
    if q.spec["kind"] != "alarm_exists": assert q.spec["path"] == [("ROAMING_TYPE", val), ("APN", val2)], "the path is part of every number"
for fn, args in ((alarm_dash.build_group_query, (defs[P1], {"from_ts": LO, "to_ts": HI}, {"states": alarm_dash.SHOWN_STATES}, [], "APN') OR 1=1 --")),
                 (alarm_dash.build_group_query, (defs[P1], {"from_ts": LO, "to_ts": HI}, {"states": alarm_dash.SHOWN_STATES}, [], "GHOST")),
                 (alarm_dash.build_group_query, (defs[P1], {"from_ts": LO, "to_ts": HI}, {"states": alarm_dash.SHOWN_STATES}, [("APN') OR 1=1 --", "x")], "APN")),
                 (alarm_dash.build_group_query, (defs[P1], {"from_ts": LO, "to_ts": HI}, {"states": alarm_dash.SHOWN_STATES}, [("MSC", "x")], "APN")),
                 (alarm_dash.build_summary_query, (defs[P1], {"from_ts": LO, "to_ts": HI}, {"states": ("OPEN", "DIRTY")}, [])),
                 (alarm_dash.build_summary_query, (defs[P1], {"from_ts": LO, "to_ts": HI}, {"states": ("DIRTY",)}, [])),
                 (alarm_dash.build_summary_query, (defs[P1], {"from_ts": LO, "to_ts": HI}, {"states": ()}, [])),
                 (alarm_dash.build_summary_query, (defs[P1], {"from_ts": LO, "to_ts": HI}, {"states": ("OPEN",), "atype": "X'"}, [])),
                 (alarm_dash.build_summary_query, (defs[P1], {"from_ts": LO, "to_ts": HI}, {"states": ("OPEN",), "q": "x' OR 1=1"}, [])),
                 (alarm_dash.build_table_query, (defs[P1], {"from_ts": LO, "to_ts": HI}, {"states": ("OPEN",)}, [], "alarm_id; DROP", "asc", 1, 25)),
                 (alarm_dash.build_table_query, (defs[P1], {"from_ts": LO, "to_ts": HI}, {"states": ("OPEN",)}, [], "alarm_id", "asc", 0, 25))):
    try: fn(*args)
    except ValueError: continue
    raise AssertionError(f"the builder accepted {args[2:]}")
print("7 drill-down is bounded by the sequence, every value is verified against the real data of the reconciliation / time context, forged fields and values never reach SQL, the builders refuse DIRTY and unknown names: ok")

# ---- 8 the SQL itself: parameterised, partition-filtered, DIRTY-free (text checks; not executed on BigQuery)
since = len(ar.calls); text(ann.get(f"/alarm-dashboards/{P1}?{RANGE}&hour={wtok}&dd=x&q=ALM-pgw&type=MISMATCH&priority=1&measure=cdr_count")); text(ann.get(f"/alarm-dashboards/{P1}?{RANGE}&type=MISMATCH&q=ALM-pgw&hour={wtok}"))
kinds = set()
for q in ar.calls[since:]:
    kinds.add(q.spec["kind"]); s = q.sql
    assert "@recon_id" in s and "window_start >= @from_ts" in s and "window_start < @to_ts" in s, "recon + partition filter: " + q.spec["kind"]
    assert "ALM-pgw" not in s and "MISMATCH" not in s.replace("'MISMATCH'", "") and wtok not in s and P1 not in s, "no browser value in the SQL text: " + q.spec["kind"]
    names = {p[0] for p in q.params}; assert all(f"@{n}" in s for n in names), ("unused parameter", q.spec["kind"], names)
    assert all(re.sub(r"[A-Za-z0-9_]", "", n) == "" for n in names) and "DIRTY" not in s
assert kinds >= {"alarm_summary", "alarm_time", "alarm_group", "alarm_measures", "alarm_table"}, kinds
d1 = defs[P1]; ctx0 = {"from_ts": LO, "to_ts": HI}; f0 = {"states": alarm_dash.SHOWN_STATES}
sql = alarm_dash.build_group_query(d1, ctx0, f0, [("APN", "v")], "ROAMING_TYPE").sql; assert "JSON_VALUE(dim_key, '$.APN')" in sql and "JSON_VALUE(dim_key, '$.ROAMING_TYPE')" in sql and "@p0" in sql and "LIMIT @limit" in sql
tq = alarm_dash.build_table_query(d1, ctx0, f0, [], "severity", "desc", 3, 25); assert "ORDER BY CASE severity" in tq.sql and "DESC NULLS LAST" in tq.sql and ("offset", "INT64", 50) in tq.params and ("limit", "INT64", 25) in tq.params and "COUNT(*) OVER ()" in tq.sql
mq = alarm_dash.build_measure_query(d1, ctx0, f0, []); assert "recon_alarm_item" in mq.sql and "JOIN a ON a.alarm_id = i.alarm_id" in mq.sql and "i.window_start >= @from_ts" in mq.sql
print("8 SQL text: parameterised values, partition + reconciliation filter in every statement, identifiers only from the definition, no DIRTY literal, whitelisted sort: ok")

# ---- 9 Run Detail Recon / See Results act on the right alarm, with backend RBAC
pg = text(ann.get(f"/alarm-dashboards/{P1}?{RANGE}&hour={wtok}"))
tgt = ds.alarms["ALM-pgw_vs_ncc-2026112810-aaaa0001"]["alarm_id"]; other_a = next(a["alarm_id"] for a in mine(ds, P1) if a["window_start"] == w and a["alarm_id"] != tgt)
assert tgt in table_ids(pg) and f'action="/alarms/{tgt}/detail/run"' in pg and "No Detail Recon has been run for this alarm yet" in pg and 'class="iconbtn view" href=' not in pg and 'name="csrf_token"' in pg and 'title="Run Detail Recon"' in pg, "play button carries the row's alarm id; the eye is disabled until a run exists"
rows_html = re.findall(r'<tr class="ad-row">.*?</tr>', pg, re.S)
for rh in rows_html:
    aid = re.search(r'<span class="hint">([^<]+)</span>', rh).group(1); assert f"/alarms/{aid}/detail/run" in rh and rh.count("/detail") == 1 and 'class="iconbtn view" href=' not in rh, "each row only links its own alarm"
r = post(ann, f"/alarm-dashboards/{P1}", tok_path=f"/alarm-dashboards/{P1}"); assert r.status_code == 405, "the dashboard has no state-changing route"
r = post(ann, f"/alarms/{tgt}/detail/run", tok_path=f"/alarm-dashboards/{P1}?{RANGE}"); assert r.status_code == 302 and "/detail?run=REQ-" in r.headers["Location"] and r.headers["Location"].startswith(f"/alarms/{tgt}/detail")
assert [x["alarm_id"] for x in ds.reqs.values()] == [tgt], "exactly the selected alarm was queued (the R3 service takes scope from the alarm, not the browser)"
after = text(ann.get(f"/alarm-dashboards/{P1}?{RANGE}&hour={wtok}")); row_t = next(r_ for r_ in re.findall(r'<tr class="ad-row">.*?</tr>', after, re.S) if tgt in r_); row_o = next(r_ for r_ in re.findall(r'<tr class="ad-row">.*?</tr>', after, re.S) if other_a in r_)
assert "already running" in row_t and "/detail/run" not in row_t and f'class="iconbtn view" href="/alarms/{tgt}/detail"' in row_t and "run 1" not in row_t, "a running alarm: play disabled, eye enabled, no run-count text"
assert f"/alarms/{other_a}/detail/run" in row_o and "No Detail Recon has been run for this alarm yet" in row_o and 'class="iconbtn view" href=' not in row_o, "another alarm is unaffected: play enabled, eye still disabled"
res = text(ann.get(f"/alarms/{tgt}/detail")); assert tgt in res, "See Results opens that alarm's results"
for who in ("view", "ops"):
    c = login(app, who); vp = text(c.get(f"/alarm-dashboards/{P1}?{RANGE}&hour={wtok}")); assert "/detail/run" not in vp and f'class="iconbtn view" href="/alarms/{tgt}/detail"' in vp and "No Detail Recon has been run for this alarm yet" in vp, f"{who}: results only (eye enabled only where a run exists)"
    assert post(c, f"/alarms/{other_a}/detail/run", tok_path=f"/alarm-dashboards/{P1}").status_code == 403 and other_a not in {x["alarm_id"] for x in ds.reqs.values()}, f"{who}: the route refuses, not just the button"
adm = login(app, "admin"); assert "Run Detail Recon" in text(adm.get(f"/alarm-dashboards/{P1}?{RANGE}&hour={wtok}"))
p2h = text(ann.get(f"/alarm-dashboards/{P2}?{RANGE}")); assert "no detail configured" in p2h and "/detail/run" not in p2h and "See Detail Recon results" not in p2h, "a reconciliation without a detail section has no Detail Recon buttons"
print("9 Run Detail Recon / See Results use the row's alarm id and the R3 routes; the latest run shows on its own row; viewers / operators cannot run (route refuses); no buttons without a detail section: ok")

# ---- 10 empty, error and pagination states
empty = text(ann.get(f"/alarm-dashboards/{P1}?date_from=2020-01-01&date_to=2020-01-02")); assert "No alarms for this reconciliation in the selected dates" in empty and "No alarms match this selection" in empty and 'id="ad-chart-empty"' in empty
assert 'id="ad-measure-empty"' in empty and "ad-drill-empty" in empty and kpi(empty, "ad-total") == 0 and "Traceback" not in empty
nof = text(ann.get(f"/alarm-dashboards/{P1}?{RANGE}&type=MISSING_IN_B&priority=2&q=zzz")); assert "No alarms match this selection" in nof and "Reset to the default view" in nof
pp = text(ann.get(f"/alarm-dashboards/{P2}?{RANGE}")); assert len(table_ids(pp)) == 5 and f"{n2} alarm(s)" in plain(pp) and f"page 1 of {-(-n2 // 5)}" in plain(pp) and "Next" in pp and "Previous" not in pp
p3 = text(ann.get(f"/alarm-dashboards/{P2}?{RANGE}&page=3")); assert "Previous" in p3 and len(table_ids(p3)) == 5
last_page = -(-n2 // 5); pl = text(ann.get(f"/alarm-dashboards/{P2}?{RANGE}&page={last_page}")); assert len(table_ids(pl)) == n2 - 5 * (last_page - 1) and "Next" not in pl
ps = text(ann.get(f"/alarm-dashboards/{P2}?{RANGE}&page=999")); assert "past the end of the data" in ps and kpi(ps, "ad-total") == n2, "an empty page past the end is explained"
allp = [i for p in range(1, last_page + 1) for i in table_ids(text(ann.get(f"/alarm-dashboards/{P2}?{RANGE}&page={p}")))]; assert len(allp) == n2 == len(set(allp)), "pages cover every alarm exactly once"
ar.fail = QueryError("The query took longer than 25 seconds and was stopped. Choose a shorter date range or add a filter."); e = text(ann.get(f"/alarm-dashboards/{P1}?{RANGE}")); ar.fail = None
for ident in ("ad-summary-error", "ad-time-error", "ad-dist-error", "ad-measure-error", "ad-drill-error", "ad-table-error"): assert f'id="{ident}"' in e and "longer than 25 seconds" in e, ident
assert "<h1>PGW vs NCC · alarms</h1>" in e and 'id="ad-context"' in e, "the page frame survives"
ar.fail_kinds = {"alarm_table"}; e = text(ann.get(f"/alarm-dashboards/{P1}?{RANGE}")); ar.fail_kinds = set(); assert 'id="ad-table-error"' in e and 'id="ad-summary-error"' not in e and kpi(e, "ad-total") == n1, "one failing panel does not take the others down"
ar.fail_kinds = {"alarm_measures"}; e = text(ann.get(f"/alarm-dashboards/{P1}?{RANGE}")); ar.fail_kinds = set(); assert 'id="ad-measure-error"' in e and 'id="ad-table"' in e
ar.fail = RuntimeError("access denied for x@y.iam password=hunter2 at /srv/app/store.py line 99 SELECT secret FROM t"); e = text(ann.get(f"/alarm-dashboards/{P1}?{RANGE}")); ar.fail = None
assert "could not be loaded. The problem has been logged" in e and not any(s in e for s in ("hunter2", "/srv/app", "SELECT", "iam")), "unexpected errors: generic text, no secrets / SQL / paths"
ar.fail_kinds = {"alarm_exists"}; e = text(ann.get(f"/alarm-dashboards/{P1}?{RANGE}&hour={wtok}&dd=roaming_type1")); ar.fail_kinds = set(); assert "drill-down selection was ignored" in e and kpi(e, "ad-total") >= 0, "a failing check drops the path, it does not trust it"
# no runner at all
st9, ds9 = MemoryStore(), demo_detail.MemDetailStore().seed(); demo.seed_roles(st9); demo.new_user(st9, "ann", PW, "business-analyst")
app9 = create_app(st9, demo.DemoConfig(), "k" * 40, dev=True, cache_seconds=0, runner=None, detail=DetailRecon(ds9), detail_defs=lambda: defs)
r = login(app9, "ann").get(f"/alarm-dashboards/{P1}?{RANGE}"); b = text(r); assert r.status_code == 200 and "No query runner is configured" in b
print("10 empty selection, no match, pagination (pages, past the end, every alarm once), per-panel errors with safe text, unexpected errors without leaks, no runner: ok")

# ---- 11 RBAC and routing
anon = app.test_client(); r = anon.get(f"/alarm-dashboards/{P1}"); assert r.status_code == 302 and "/login" in r.headers["Location"]; assert anon.get("/alarm-dashboards").status_code == 302
for who, code in (("view", 200), ("ops", 200), ("ann", 200), ("admin", 200), ("alarmsonly", 200), ("coder", 403), ("dashonly", 403)):
    c = login(app, who); assert c.get(f"/alarm-dashboards/{P1}?{RANGE}").status_code == code and c.get("/alarm-dashboards").status_code == code, who
ao = text(login(app, "alarmsonly").get(f"/alarm-dashboards/{P1}?{RANGE}")); assert 'id="ad-back-recon"' not in ao and 'id="ad-table"' in ao, "no Recon dashboards permission: no link there, the page itself works"
for bad_id in ("nope", "..%2f..%2fetc", "a b", "x" * 80, "1abc"):
    assert ann.get(f"/alarm-dashboards/{bad_id}").status_code == 404, bad_id
assert ann.get(f"/alarm-dashboards/{P1}/extra").status_code == 404
assert "Alarm dashboards" in text(ann.get("/alarm-dashboards")) and "Alarms</a>" in text(ann.get("/alarm-dashboards")), "navigation keeps its Alarms entry"
print("11 RBAC: sign-in required, module Alarms decides, unknown / malformed reconciliation ids are 404, no write route: ok")

# ---- 12 escaping, regression, demo build
xd = json.loads(json.dumps(demo_recon.DEMO_RAW_2)); xd["recon_id"] = "xss_check"; xd["dashboard"] = {"title": "boom", "alarms": {"labels": {"title": "x&y \"q\" 'z' & co"}}}
defs4 = {"xss_check": rl.validate_definition(xd)}; st4, ds4, ar4, app4, _ = fresh(defs4)
a0 = next(iter(a for a in ds4.alarms.values() if a["recon_id"] == "xss_check")); a0["dim_key"] = json.dumps({"MSC": "<script>alert(1)</script>", "ROUTE": "r", "SERVICE": "s"}, separators=(",", ":")); a0["state"] = "OPEN"
xp = text(login(app4, "ann").get(f"/alarm-dashboards/xss_check?{RANGE}")); assert "<script>alert(1)</script>" not in xp and "&lt;script&gt;alert(1)&lt;/script&gt;" in xp and "x&amp;y" in xp and "x&y" not in xp, "configured text and data values are escaped"
dm, pw = demo.build_demo(); dc = dm.test_client()
assert dc.post("/login", data={"csrf_token": token(dc), "username": "analyst1", "password": pw}).status_code == 302
for u in ("/alarm-dashboards", f"/alarm-dashboards/{P1}?{RANGE}", f"/alarm-dashboards/{P2}?{RANGE}", "/alarms", f"/recon-dashboards/{P1}", "/dashboards"): assert dc.get(u).status_code == 200, u
dp = text(dc.get(f"/alarm-dashboards/{P1}?{RANGE}")); assert kpi(dp, "ad-total") > 0 and "Run Detail Recon" in dp, "the demo build serves the Alarm Dashboard with seeded alarms"
# end to end in the demo build: Alarm Dashboard -> Run Detail Recon (demo worker runs it at once) -> See Results -> the row shows the completed run
A = "ALM-pgw_vs_ncc-2026112810-aaaa0001"; row_url = f"/alarm-dashboards/{P1}?{RANGE}&q=aaaa0001"
assert A in table_ids(text(dc.get(row_url)))
tk = token(dc, row_url); r = dc.post(f"/alarms/{A}/detail/run", data={"csrf_token": tk}, follow_redirects=True); body = text(r)
assert r.status_code == 200 and "Run 1" in body and "MATCHED" in body, "the run started from the dashboard ran for that alarm"
after = text(dc.get(row_url)); assert f'class="iconbtn view" href="/alarms/{A}/detail"' in after and "Run Detail Recon" in after and "run 1" not in after, "after a run the eye is enabled and a new run is possible"
# every column the dashboard reads exists in the DDL (base DDL + the R1 migration); the alarm table is partitioned by its window, as the queries assume
ddl = open(os.path.join(root, "..", "sql", "ddl_recon.sql")).read() + open(os.path.join(root, "..", "sql", "ddl_recon_alarm_v2.sql")).read()
def cols_of(table):
    cols = set(re.findall(r"^\s*(\w+)\s+(?:STRING|INT64|FLOAT64|TIMESTAMP|BOOL)", re.search(rf"CREATE TABLE IF NOT EXISTS `[^`]*\.{table}` \((.*?)\n\)", ddl, re.S).group(1), re.M | re.I))
    for blk in re.findall(rf"ALTER TABLE `[^`]*\.{table}`(.*?);", ddl, re.S): cols |= set(re.findall(r"ADD COLUMN IF NOT EXISTS (\w+)", blk))
    for line in re.search(rf"CREATE TABLE IF NOT EXISTS `[^`]*\.{table}` \((.*?)\n\)", ddl, re.S).group(1).splitlines(): cols |= set(re.findall(r"(\w+) (?:STRING|INT64|FLOAT64|TIMESTAMP)\b", line))
    return cols
ac, ic = cols_of("recon_alarm"), cols_of("recon_alarm_item")
assert set(alarm_dash.TABLE_COLS) <= ac, set(alarm_dash.TABLE_COLS) - ac
assert {"alarm_id", "recon_id", "window_start", "state", "dim_key", "alarm_type", "priority", "driving_measure", "severity", "first_raised_at"} <= ac
assert {"alarm_id", "recon_id", "window_start", "measure", "measure_label", "priority", "item_status", "deviation_pct", "diff"} <= ic
assert re.search(r"recon_alarm`[^;]*?PARTITION BY DATE\(window_start\)", ddl, re.S), "recon_alarm is partitioned by window_start"
print("12 configured text and data values are escaped; the demo build serves the Alarm Dashboard next to the existing pages: ok")
print("ALL ALARM DASHBOARD CHECKS PASSED")
