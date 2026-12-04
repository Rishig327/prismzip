"""Reconciliation Dashboard: configuration validation, one renderer for different reconciliations, real data, click-an-hour filter, reset, Alarms navigation with date / hour
context, forged parameters, sorting / pagination, empty / error states, RBAC. In-memory stores and a demo runner; no Google access.   python tests/test_gui_recon_dash.py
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

import demo, demo_alarms, demo_detail, demo_recon, rbac, recon_dash, recon_form as rf      # noqa: E402
import recon_logic as rl                                                       # noqa: E402
from app import create_app                                                     # noqa: E402
from dash_exec import QueryError                                               # noqa: E402
from detail_recon import DetailRecon                                           # noqa: E402
from store import MemoryStore                                                  # noqa: E402

PW = "Start-Pass-Word-42!"
UTC = timezone.utc
P1, P2 = "pgw_vs_ncc", "msc_vs_billing"
TODAY = datetime.now(UTC).date()
D = lambda n: (TODAY - timedelta(days=n)).isoformat()                          # noqa: E731

def fresh(defs=None, runner_cls=demo_recon.ReconDemoRunner):
    defs = defs or demo_recon.demo_defs_all()
    st = MemoryStore(); demo.seed_roles(st)
    st.put_role("nodata", "dashboard page only", {"recon_dash": 1}, True, "t")
    st.put_role("nodash", "data only", {"data_recon": 1, "alarms": 1, "detail_recon": 1}, True, "t")
    for u, role in (("admin", "admin"), ("ops", "operator"), ("view", "viewer"), ("ann", "business-analyst"), ("coder", "code-editor"), ("nodata", "nodata"), ("nodash", "nodash")):
        demo.new_user(st, u, PW, role)
    ds = demo_detail.MemDetailStore().seed(); demo_alarms.seed_alarms(ds, defs); runner = runner_cls(defs)
    comb = demo_alarms.CombinedRunner(None, runner, demo_alarms.AlarmDemoRunner(ds))
    app = create_app(st, demo.DemoConfig(), "k" * 40, dev=True, cache_seconds=0, runner=comb, detail=DetailRecon(ds), detail_defs=lambda: defs)
    return st, ds, runner, app

def token(c, path="/login"): return re.search(r'name="csrf_token" value="([^"]+)"', c.get(path).get_data(as_text=True)).group(1)
def login(app, user):
    c = app.test_client(); r = c.post("/login", data={"csrf_token": token(c), "username": user, "password": PW}); assert r.status_code == 302, (user, r.status_code); return c
def text(r): return r.get_data(as_text=True)
def hrefs(html): return [h.replace("&amp;", "&") for h in re.findall(r'<a href="([^"]+)" class="rd-hit', html)]
def alarm_marks(html): return [(h.replace("&amp;", "&"), int(n)) for h, n in re.findall(r'<a href="([^"]+)" class="rd-alarm".*?font-weight="700" fill="#fff">(\d+)</text>', html)]
def bars(html): return len(re.findall(r'class="rd-hit', html))
def qs(url):
    from urllib.parse import parse_qs, urlparse
    return {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}

# ---- 1 configuration: defaults, validation, form round trip
raw1 = json.loads(json.dumps(demo_detail.DEMO_RAW)); raw1.pop("dashboard", None)
d1 = rl.validate_definition(raw1)["dashboard"]
assert d1["title"] == P1 and d1["time_label"] == "Hour" and d1["default_range"] == {"days": 1} and d1["max_days"] == 14
assert d1["chart"] == {"type": "bar", "measures": ["cdr_count"]} and d1["table"]["dimensions"] == ["ROAMING_TYPE", "APN"] and d1["table"]["measures"] == ["cdr_count", "data_volume"]
assert d1["table"]["show"] == ["a", "b", "diff", "diff_pct"] and d1["table"]["page_size"] == 25 and d1["table"]["sort"] == {"by": "window", "dir": "desc"}
assert d1["labels"]["a"] == "PGW" and d1["labels"]["dimensions"]["ROAMING_TYPE"] == "Roaming Type" and d1["labels"]["measures"]["data_volume"] == "Volume" and d1["alarms_link"] == {"enabled": True, "label": "Alarms"}
d2 = demo_recon.demo_defs_all()[P2]["dashboard"]
assert d2["chart"]["type"] == "line" and d2["table"]["dimensions"] == ["SERVICE", "MSC"] and d2["labels"]["dimensions"] == {"MSC": "Switch", "ROUTE": "Route", "SERVICE": "Service"} and d2["labels"]["measures"]["minutes"] == "Talk minutes" and d2["labels"]["measures"]["calls"] == "Calls"
def bad(patch, msg, base=demo_detail.DEMO_RAW):
    x = json.loads(json.dumps(base)); x["dashboard"] = patch
    try: rl.validate_definition(x); raise SystemExit(f"accepted {patch}")
    except ValueError as e: assert msg in str(e), (patch, msg, str(e))
bad({"nope": 1}, "unknown setting"); bad("x", "must be an object"); bad({"chart": {"type": "pie"}}, "'bar' or 'line'"); bad({"chart": {"measures": ["ghost"]}}, "measures of the reconciliation")
bad({"table": {"dimensions": ["ghost"]}}, "distinct dimensions"); bad({"table": {"dimensions": ["APN", "APN"]}}, "distinct dimensions"); bad({"table": {"measures": ["ghost"]}}, "distinct measures")
bad({"table": {"show": ["a", "zzz"]}}, "show must be"); bad({"table": {"show": []}}, "non-empty")
bad({"table": {"page_size": 1}}, "page_size"); bad({"table": {"page_size": 500}}, "page_size"); bad({"table": {"page_size": True}}, "page_size")
bad({"table": {"sort": {"by": "dim:GHOST"}}}, "must be a column the table shows"); bad({"table": {"sort": {"by": "a:data_volume; DROP"}}}, "must be a column the table shows")
bad({"table": {"measures": ["cdr_count"], "sort": {"by": "a:data_volume"}}}, "must be a column the table shows"); bad({"table": {"show": ["a"], "sort": {"by": "diff:cdr_count"}}}, "must be a column the table shows")
bad({"table": {"sort": {"by": "window", "dir": "sideways"}}}, "'asc' or 'desc'"); bad({"max_days": 99}, "max_days"); bad({"max_days": 0}, "max_days"); bad({"default_range": {"days": 30}}, "default_range")
bad({"labels": {"dimensions": {"GHOST": "x"}}}, "labels.dimensions"); bad({"labels": {"measures": {"cdr_count": ""}}}, "labels.measures"); bad({"title": ""}, "title"); bad({"alarms_link": {"enabled": "yes"}}, "enabled")
bad({"chart": "bar"}, "must be an object")
dayraw = json.loads(json.dumps(demo_detail.DEMO_RAW)); dayraw["grain"] = "DAY"; dayraw["dashboard"] = {"max_days": 180}; assert rl.validate_definition(dayraw)["dashboard"]["max_days"] == 180 and rl.validate_definition(dayraw)["dashboard"]["time_label"] == "Day"
for name in ("a'b", "x; DROP"):
    x = json.loads(json.dumps(raw1)); x["dimensions"][0]["name"] = name
    try: rl.validate_definition(x); raise SystemExit("an unsafe dimension name was accepted")
    except ValueError: pass
posted = lambda raw: {k: ("on" if v is True else "" if v is False else str(v)) for k, v in rf.as_text(raw).items()}      # what a browser posts: text only          # noqa: E731
form = {**posted(demo_recon.DEMO_RAW_2), "recon_id": P2, "enabled": "on"}
assert json.loads(form["dashboard_json"])["title"] == "MSC to billing"
_, definition, _, problems = rf.parse(form); assert not problems and definition["dashboard"] == demo_recon.DEMO_RAW_2["dashboard"], "editing a definition in the GUI keeps its dashboard settings"
assert rf.as_text(raw1)["dashboard_json"] == "" and "dashboard" not in rf.parse({**posted(raw1), "recon_id": P1, "enabled": "on"})[1]
print("1 config: complete defaults, every setting validated (unknown keys, ranges, sort limited to shown columns, unsafe names), form keeps the dashboard block: ok")

# ---- 2 one renderer, two different reconciliations; no source / dimension names in generic code
st, ds, runner, app = fresh(); view = login(app, "view")
idx = text(view.get("/recon-dashboards")); assert P1 in idx and P2 in idx and "MSC to billing" in idx and "Billing" in idx
p1, p2 = text(view.get(f"/recon-dashboards/{P1}")), text(view.get(f"/recon-dashboards/{P2}"))
assert "<h1>PGW vs NCC</h1>" in p1 and "PGW" in p1 and "NCC" in p1 and 'class="rd-chart"' in p1 and "Volume" in p1
assert "<h1>MSC to billing</h1>" in p2 and "Billing" in p2 and "Talk minutes" in p2
assert "PGW" not in p2 and "ROAMING" not in p2 and "Roaming" not in p2 and "APN" not in p2 and "NCC" not in p2, "the second reconciliation shows only its own names"
import os
for f in ("gui/recon_dash.py", "gui/templates/recon_dash.html", "gui/templates/recon_dash_index.html"):
    src = open(os.path.join(_paths.ROOT, f)).read()
    for word in ("PGW", "NCC", "pgw", "ncc", "ROAMING", "APN", "MSC", "BILL", "SESSION", "cdr_count", "msc_vs"): assert word not in src, f"{f} mentions {word}"
print("2 the same renderer serves two different reconciliations; generic code contains no source, dimension or measure names: ok")

# ---- 3 the query: aggregate tables of BOTH sides, expressions from the definition, every value a parameter
defs = demo_recon.demo_defs_all(); d = defs[P1]
st0, _ = recon_dash.parse_state(d, {"period": "day", "at": D(1)})
q = recon_dash.build_view_query(d, st0)
for side in ("side_a", "side_b"):
    assert f"FROM `{d[side]['table']}`" in q.sql and d[side]["window_expr"] in q.sql, f"{side}: table and window from the definition"
assert "FULL OUTER JOIN" in q.sql and "TIMESTAMP_TRUNC(" in q.sql and "HOUR)" in q.sql and q.sql.count("GROUP BY k") == 2 and "LIMIT @limit" in q.sql
for m in d["measures"]: assert m["a"] in q.sql and m["b"] in q.sql, "measure expressions come from the definition"
assert "recon_result" not in q.sql, "the dashboard no longer reads the stored result table"
assert [p[0] for p in q.params] == ["from_ts", "to_ts", "limit"] and q.params[0][2].isoformat().startswith(D(1)), q.params
sth = dict(st0); sth["hour"] = datetime.strptime(D(1) + "05", "%Y-%m-%d%H").replace(tzinfo=UTC); sth["path"] = ["roaming_type1"]
qd = recon_dash.build_view_query(d, sth)
assert "TIMESTAMP_TRUNC" not in qd.sql and qd.sql.count("IFNULL(CAST((") >= 4 and "= @p0" in qd.sql and ("p0", "STRING", "roaming_type1") in qd.params, "one dimension chosen: its value is a parameter; the next level is the group"
assert qd.spec["group"] == "APN" and qd.spec["path"] == [("ROAMING_TYPE", "roaming_type1")]
evil = dict(sth); evil["path"] = ["x'; DROP TABLE t; --"]; qe = recon_dash.build_view_query(d, evil); assert "DROP" not in qe.sql and "x'" not in qe.sql, "values never enter the SQL text"
qa = recon_dash.build_alarm_counts_query(d, sth)
assert "state IN UNNEST(@states)" in qa.sql and "DIRTY" not in qa.sql and ("states", "ARRAY<STRING>", ["PENDING", "OPEN", "ACKNOWLEDGED"]) in qa.params and "JSON_VALUE(dim_key, '$.ROAMING_TYPE')" in qa.sql
print("3 query: both aggregate tables, definition expressions, hour / dimension scope, values only as parameters, DIRTY alarms never counted: ok")

# ---- 4 periods and bars: what one bar is, where a click goes
st, ds, runner, app = fresh(); ann = login(app, "ann")
def page(qs_="", client=None, rid=P1): return text((client or ann).get(f"/recon-dashboards/{rid}{qs_}"))
html = page(f"?period=day&at={D(1)}"); assert bars(html) == 24 and "rd-period" in html
hs = hrefs(html); assert len(hs) == 24 and all("hour=" in h and "period=day" in h for h in hs), "a day is 24 hourly bars; a click selects that hour"
html = page(f"?period=week&at={D(1)}"); hs = hrefs(html); assert bars(html) == 7 and all(qs(h)["period"] == "day" and "hour" not in qs(h) for h in hs), "a week is 7 daily bars; a click opens that day"
html = page(f"?period=month&at={D(1)}"); assert bars(html) in (28, 29, 30, 31) and all(qs(h)["period"] == "day" for h in hrefs(html))
html = page(f"?period=year&at={D(1)}"); hs = hrefs(html); assert bars(html) == 12 and all(qs(h)["period"] == "month" for h in hs), "a year is 12 monthly bars; a click opens that month"
html = page(f"?period=week&at=2026-12-02"); assert "30 Nov – 06 Dec 2026" in html and qs(re.search(r'id="rd-prev" href="([^"]+)"', html).group(1).replace("&amp;", "&"))["at"] == "2026-11-25"
assert qs(re.search(r'id="rd-next" href="([^"]+)"', html).group(1).replace("&amp;", "&"))["at"] == "2026-12-09"
html = page("?period=month&at=2026-01-31"); assert "January 2026" in html and qs(re.search(r'id="rd-next" href="([^"]+)"', html).group(1).replace("&amp;", "&"))["at"] == "2026-02-01"
html = page("?period=year&at=2026-06-01"); assert qs(re.search(r'id="rd-prev" href="([^"]+)"', html).group(1).replace("&amp;", "&"))["at"] == "2025-01-01"
dflt = page(); assert bars(dflt) == 24 and f"{TODAY:%d %b %Y}" in dflt, "default period comes from default_range (1 day = Day) and today"
leg = page(f"?date_from={D(1)}&date_to={D(1)}"); assert bars(leg) == 24 and f"{TODAY - timedelta(days=1):%d %b %Y}" in leg, "links of the earlier dashboard still land on the right day"
assert 'class="seg"' in html and 'aria-current="page"' in html
print("4 Year / Month / Week / Day: bars per month / day / day / hour, previous / next, date jump, links of the earlier dashboard: ok")

# ---- 5 numbers are the aggregate tables' numbers; both sides drawn; thresholds and % line
html = page(f"?period=day&at={D(1)}")
rows = runner._rows(d); day0 = datetime.strptime(D(1), "%Y-%m-%d").replace(tzinfo=UTC)
a_tot = sum(r["a"] for r in rows if day0 <= r["window_start"] < day0 + timedelta(days=1) and r["measure"] == "cdr_count")
b_tot = sum(r["b"] for r in rows if day0 <= r["window_start"] < day0 + timedelta(days=1) and r["measure"] == "cdr_count")
tbl = re.findall(r"<tr><td><a href=[^>]*>(\d\d)</a></td>(.*?)</tr>", html, re.S); assert len(tbl) == 24, len(tbl)
cells = lambda row: [float(x.replace(",", "")) for x in re.findall(r'text-align:right">(?:<span[^>]*>)?(-?[\d,]+\.?\d*)(?:</span>)?</td>', row)]
first = cells(tbl[0][1]); assert first[0] > 0 and first[1] > 0 and abs(first[2] - (first[1] - first[0])) < 0.02, first
assert abs(sum(cells(r[1])[0] for r in tbl) - a_tot) < 1 and abs(sum(cells(r[1])[1] for r in tbl) - b_tot) < 1, "the 24 bars add up to the aggregate rows of the day"
assert 'class="rd-pct"' in html and html.count('class="rd-thr"') == 2 and "Low" not in html.split("<svg")[1].split("</svg>")[0] and "High 5%" in html and "Medium 1%" in html and "% difference" in html and "PGW" in html and "NCC" in html
assert 'fill="#25384f"' in html and 'fill="#9aa0a6"' in html, "A and B bars"
ln = page(f"?period=day&at={D(1)}", rid=P2); assert ln.count("<polyline") >= 3 and 'class="rd-pct"' in ln, "a line chart type draws A and B as lines"
c7 = ann
t7 = text(c7.get(f"/recon-dashboards/{P1}?period=day&at={D(1)}")); assert 'id="rd-tabs"' in t7 and "Count" in t7 and "Volume" in t7, "one tab per configured chart measure"
tab_href = [h.replace("&amp;", "&") for h in re.findall(r'<a href="([^"]+)" class="">Volume', t7)]; assert tab_href and qs(tab_href[0])["measure"] == "data_volume"
t8 = text(c7.get(tab_href[0])); assert "Volume per hour" in t8 and 'class="on">Volume' in t8 and all(qs(h)["measure"] == "data_volume" for h in hrefs(t8)), "the chosen measure is kept while drilling"
if len(demo_recon.demo_defs_all()[P2]["dashboard"]["chart"]["measures"]) == 1: assert 'id="rd-tabs"' not in page(f"?period=day&at={D(1)}", rid=P2), "a single chart measure has no tabs"
tol = json.loads(json.dumps(demo_detail.DEMO_RAW)); tol["measures"][0]["pct_tol"] = 0.5
st9, ds9, runner9, app9 = fresh({P1: rl.validate_definition(tol)}); t9 = text(login(app9, "ann").get(f"/recon-dashboards/{P1}?period=day&at={D(1)}")); assert t9.count('class="rd-thr"') == 3 and "Low 0.5%" in t9, "the measure's own tolerance is the Low line"
print("5 bars show the aggregate tables' numbers for both sides, % difference line with High / Medium / Low thresholds, measure tabs, bar or line type: ok")

# ---- 6 drill: period -> hour -> first dimension -> next dimension -> last level
hour_link = hrefs(page(f"?period=day&at={D(1)}"))[5]; hq = qs(hour_link); assert hq["hour"] == D(1).replace("-", "") + "05"
lvl1 = page(f"?period=day&at={D(1)}&hour={hq['hour']}"); assert "Roaming Type" in lvl1 and bars(lvl1) == 2, "an hour is broken down by the first dimension (2 values)"
h1 = hrefs(lvl1); assert all(qs(h).get("dv") for h in hrefs(lvl1)) and sorted(qs(h)["dv"] for h in h1) == ["roaming_type1", "roaming_type2"]
crumb1 = re.search(r'id="rd-crumbs".*?</p>', lvl1, re.S).group(0); assert "Day 04" not in crumb1 and f"{TODAY - timedelta(days=1):%d %b %Y}" in crumb1 and hq["hour"][-2:] in crumb1
lvl2 = page(f"?period=day&at={D(1)}&hour={hq['hour']}&dv=roaming_type1"); assert "Apn" in lvl2
assert bars(lvl2) == 2 and not hrefs(lvl2), "the last dimension level has no deeper link (plain bars)"
assert "Roaming Type = roaming_type1" in lvl2, "breadcrumb keeps the chosen value"
crumbs = re.search(r'id="rd-crumbs".*?</p>', lvl2, re.S).group(0); crumb_links = [h.replace("&amp;", "&") for h in re.findall(r'<a href="([^"]+)"', crumbs)]
assert len(crumb_links) == 2 and "hour" not in qs(crumb_links[0]) and "dv" not in qs(crumb_links[0]) and "hour" in qs(crumb_links[1]) and "dv" not in qs(crumb_links[1]), "each crumb goes back up one level"
tbl1 = re.findall(r"<tr><td><a href=[^>]*>([^<]+)</a></td>(.*?)</tr>", re.search(r'id="rd-table".*?</table>', lvl1, re.S).group(0), re.S)
solo = [r for r in rows if r["window_start"] == datetime.strptime(hq["hour"], "%Y%m%d%H").replace(tzinfo=UTC) and r["measure"] == "cdr_count"]
assert abs(sum(cells(r[1])[0] for r in tbl1) - sum(r["a"] for r in solo)) < 0.05 and abs(sum(cells(r[1])[1] for r in tbl1) - sum(r["b"] for r in solo)) < 0.05, "the dimension values add up to the hour"
thr = page(f"?period=day&at={D(1)}&hour={hq['hour']}&dv=roaming_type1&dv=apn1&dv=zzz"); assert "no deeper level" in thr, "more values than levels: ignored with a message"
print("6 drill-down: period -> hour (click a bar) -> first dimension -> next dimension -> last level; breadcrumb with the chosen values; each crumb goes back up: ok")

# ---- 7 alarm markers and the alarm list with the same filters
html = page(f"?period=day&at={D(1)}"); marks = alarm_marks(html)
act = [a for a in ds.alarms.values() if a["recon_id"] == P1 and a["state"] in rl.ACTIVE and day0 <= a["window_start"] < day0 + timedelta(days=1)]
assert marks and sum(n for _, n in marks) == len(act) and not any(a["state"] == "DIRTY" for a in act), "markers = active alarms of the hour; DIRTY never counted"
href, n = marks[0]; q_ = qs(href); lst = text(ann.get(href)); assert 'id="al-context"' in lst and "hour <b>" in lst; assert href.startswith("/alarms?") and q_["view"] == "active" and q_["recon"] == P1 and len(q_["hour"]) == 10 and q_["date_from"] == q_["date_to"] == D(1), q_
w_ = datetime.strptime(q_["hour"], "%Y%m%d%H").replace(tzinfo=UTC); want = [a for a in act if a["window_start"] == w_]
assert ds.last_list["window_from"] == w_ and len(want) == n and all(a["alarm_id"] in lst for a in want), "the alarm list shows exactly the alarms of that bar"
hr = hq["hour"]; lv = page(f"?period=day&at={D(1)}&hour={hr}"); mk = alarm_marks(lv)
for h, n in mk:
    qq = qs(h); assert qq["hour"] == hr and qq["dim.ROAMING_TYPE"] in ("roaming_type1", "roaming_type2") and "dim.APN" not in qq
    exp = [a for a in act if a["window_start"] == datetime.strptime(hr, "%Y%m%d%H").replace(tzinfo=UTC) and json.loads(a["dim_key"])["ROAMING_TYPE"] == qq["dim.ROAMING_TYPE"]]; assert len(exp) == n
    got = text(ann.get(h)); assert ds.last_list["dims"] == {"ROAMING_TYPE": qq["dim.ROAMING_TYPE"]} and all(a["alarm_id"] in got for a in exp), "dimension values travel with the click"
l2 = page(f"?period=day&at={D(1)}&hour={hr}&dv=roaming_type1"); 
for h, n in alarm_marks(l2):
    qq = qs(h); assert qq["dim.ROAMING_TYPE"] == "roaming_type1" and qq["dim.APN"] in ("apn1", "apn2"), "both chosen levels travel to the alarm list"
    got = text(ann.get(h)); assert ds.last_list["dims"] == {"ROAMING_TYPE": "roaming_type1", "APN": qq["dim.APN"]}
assert 'id="rd-alarms"' in page(f"?period=day&at={D(1)}") and "active)" in page(f"?period=day&at={D(1)}")
wk = alarm_marks(page(f"?period=week&at={D(1)}")); assert wk and all(qs(h)["date_from"] == qs(h)["date_to"] and "hour" not in qs(h) for h, _ in wk), "a day bar opens the alarms of that day"
yr = alarm_marks(page(f"?period=year&at={D(1)}")); assert all("hour" not in qs(h) for h, _ in yr)
st.put_role("dash-only", "x", {"recon_dash": 1, "data_recon": 1}, True, "t"); demo.new_user(st, "donly", PW, "dash-only")
none_ = page(f"?period=day&at={D(1)}", client=login(app, "donly")); assert not alarm_marks(none_) and 'id="rd-alarms"' not in none_, "without the Alarms module there are no alarm markers or links"
print("7 alarm markers: counts = active alarms of exactly that bar, links open the alarm list with the same dates / hour / dimension values, DIRTY never counted, hidden without the Alarms module: ok")

# ---- 8 forged and malformed parameters
runner.calls.clear()
for bad_qs, msg in (("period=century", "period was ignored"), ("at=not-a-date", "date was ignored"), ("at=1999-01-01", "date was ignored"), ("at=2026-02-30", "date was ignored"),
                    (f"period=day&at={D(1)}&hour=2020010100", "selected window was ignored"), (f"period=day&at={D(1)}&hour={D(1).replace('-', '')}0'", "selected window was ignored"),
                    (f"period=day&at={D(1)}&dv=x", "select an hour first"), (f"period=day&at={D(1)}&hour={hr}&dv=" + "x" * 300, "too long"),
                    ("measure=ghost", "measure was ignored"), ("measure=a'; DROP", "measure was ignored")):
    r = ann.get(f"/recon-dashboards/{P1}?{bad_qs}"); b = text(r); assert r.status_code == 200 and msg in b, (bad_qs, msg)
for c_ in runner.calls:
    assert "DROP" not in c_.sql and not any(isinstance(v, str) and "DROP" in v for _, _, v in c_.params if not isinstance(v, list))
xss = text(ann.get(f"/recon-dashboards/{P1}?period=day&at={D(1)}&hour={hr}&dv=%3Cscript%3Ealert(1)%3C/script%3E")); assert "<script>alert" not in xss
assert ann.get("/recon-dashboards/NOPE';").status_code == 404 and ann.get("/recon-dashboards/ghost").status_code == 404
nohour = page(f"?period=week&at={D(1)}&hour=2020010100"); assert "selected window was ignored" in nohour and bars(nohour) == 7, "an hour outside the period is not accepted"
print("8 forged period / date / hour / measure / dimension values: ignored with a message, never reach SQL text; bad ids 404: ok")

# ---- 9 one side missing, empty, errors, escaping
st, ds, runner, app = fresh(); ann = login(app, "ann"); runner.gaps = {P1: "b"}
g1 = page(f"?period=day&at={D(1)}"); assert 'id="rd-gap-b"' in g1 and "NCC</b> has no rows" in g1 and 'id="rd-gap-a"' not in g1, "one side has no rows: said so, with what to check"
runner.gaps = {P1: "a"}; assert 'id="rd-gap-a"' in page(f"?period=day&at={D(1)}")
runner.gaps = {}; assert "rd-gap" not in page(f"?period=day&at={D(1)}")
e = page("?period=day&at=2021-05-05"); assert 'id="rd-chart-empty"' in e and "No data in the aggregate tables" in e
runner.fail = QueryError("The query took longer than 25 seconds and was stopped. Choose a shorter date range or add a filter."); er = page(f"?period=day&at={D(1)}")
assert 'id="rd-chart-error"' in er and "took longer than 25 seconds" in er and "rd-chart-wrap" not in er
runner.fail = RuntimeError("403 Access Denied: Table p.d.VP_T_AGG_X password=hunter2 Traceback File \"/srv/app/x.py\""); r = ann.get(f"/recon-dashboards/{P1}"); body = text(r)
assert r.status_code == 200 and "could not be loaded" in body and "logged" in body
for secret in ("hunter2", "Traceback", "/srv/app", "Access Denied", "VP_T_AGG"): assert secret not in body, secret
runner.fail = None
class AlarmsDown(demo_alarms.AlarmDemoRunner):
    def run(self, q): raise RuntimeError("boom")
st2, ds2, runner2, app2 = fresh()                      # alarm query failure keeps the chart
comb2 = demo_alarms.CombinedRunner(None, runner2, AlarmsDown(ds2)); app2 = create_app(st2, demo.DemoConfig(), "k" * 40, dev=True, cache_seconds=0, runner=comb2, detail=DetailRecon(ds2), detail_defs=lambda: demo_recon.demo_defs_all())
body = page(f"?period=day&at={D(1)}", client=login(app2, "ann")); assert "rd-chart-wrap" in body and 'id="rd-alarm-error"' in body and not alarm_marks(body), "markers fail alone, the chart stays"
nr = create_app(st, demo.DemoConfig(), "k" * 40, dev=True, cache_seconds=0, detail_defs=demo_recon.demo_defs_all); body = text(login(nr, "view").get(f"/recon-dashboards/{P1}")); assert "No query runne" in body or "could not be loaded" in body
xs = json.loads(json.dumps(demo_detail.DEMO_RAW)); xs["dashboard"] = {"title": "Tom & \"Jerry\" 'x'", "labels": {"a": "A&B \"src\""}}
st4, ds4, runner4, app4 = fresh({P1: rl.validate_definition(xs)}); body = text(login(app4, "view").get(f"/recon-dashboards/{P1}"))
assert "<h1>Tom &amp; &#34;Jerry&#34; &#39;x&#39;</h1>" in body and "A&amp;B &#34;src&#34;" in body and "Tom & " not in body, "configured text is escaped"
class Evil(demo_recon.ReconDemoRunner):
    def run(self, q):
        res = super().run(q)
        for r in res.rows:
            if q.spec.get("group") and isinstance(r["k"], str): r["k"] = "<b onmouseover=alert(3)>x</b>"
        return res
st5, ds5, runner5, app5 = fresh(runner_cls=Evil); body = page(f"?period=day&at={D(1)}&hour={hr}", client=login(app5, "view")); assert "<b onmouseover" not in body and "&lt;b onmouseover" in body, "values from the data are escaped"
print("9 one-sided data explained, empty / error states with safe text, alarm markers fail alone, escaping of configured text and data values: ok")

# ---- 10 RBAC
st, ds, runner, app = fresh(); anon = app.test_client(); r = anon.get("/recon-dashboards"); assert r.status_code == 302 and "/login" in r.headers["Location"]
assert anon.get(f"/recon-dashboards/{P1}").status_code == 302
for u in ("view", "ops", "ann", "admin"):
    c = login(app, u); assert c.get("/recon-dashboards").status_code == 200 and c.get(f"/recon-dashboards/{P1}").status_code == 200, u
assert "Recon dashboards" in text(login(app, "view").get("/alarms")), "navigation entry"
assert login(app, "coder").get(f"/recon-dashboards/{P1}").status_code == 403, "no module"
c = login(app, "nodata"); assert c.get("/recon-dashboards").status_code == 403 and c.get(f"/recon-dashboards/{P1}").status_code == 403, "the page also needs the user's own Recon data access"
assert any(e["event"] == "ACCESS_DENIED" and "data_recon" in e["detail"] for e in st.events)
assert login(app, "nodash").get(f"/recon-dashboards/{P1}").status_code == 403, "data access alone does not open the page"
nd = login(app, "nodash"); assert nd.get("/alarms").status_code == 200
ann = login(app, "ann"); assert 'id="rd-alarms"' in text(ann.get(f"/recon-dashboards/{P1}"))
st.put_role("dash-no-alarms", "x", {"recon_dash": 1, "data_recon": 1}, True, "t"); demo.new_user(st, "da", PW, "dash-no-alarms"); assert 'id="rd-alarms"' not in text(login(app, "da").get(f"/recon-dashboards/{P1}")), "no Alarms button without the Alarms module"
off = json.loads(json.dumps(demo_detail.DEMO_RAW)); off["dashboard"] = {"alarms_link": {"enabled": False}}; st6, ds6, r6, app6 = fresh({P1: rl.validate_definition(off)})
assert 'id="rd-alarms"' not in text(login(app6, "ann").get(f"/recon-dashboards/{P1}")), "the Alarms link is configurable"
perm = lambda role: rbac.clean(rbac.BUILTIN_ROLES[role]["permissions"])                    # noqa: E731
assert all(perm(r)["recon_dash"] == rbac.VIEW for r in ("viewer", "operator", "business-analyst", "admin")) and rbac.effective({}, {"recon_dash": 2})["recon_dash"] == rbac.VIEW
assert all(perm(r)["recon_dash"] == rbac.NONE for r in ("code-editor", "code-approver", "dashboard-creator", "dashboard-publisher")), "existing roles unchanged"
print("10 RBAC: sign-in, module + own data access both required, Alarms button needs the Alarms module and the config, existing roles unchanged: ok")

# ---- 11 regression: existing dashboards and the demo build
app_d, pw = demo.build_demo(); c = app_d.test_client()
c.post("/login", data={"csrf_token": token(c), "username": "analyst1", "password": pw})
body = text(c.get("/recon-dashboards/msc_vs_billing")); assert "MSC to billing" in body and 'class="rd-chart"' in body
body = text(c.get("/recon-dashboards/pgw_vs_ncc")); assert 'class="rd-chart"' in body and "Alarms" in body
cv = app_d.test_client(); cv.post("/login", data={"csrf_token": token(cv), "username": "viewer1", "password": pw}); assert cv.get("/dashboards").status_code == 200, "Dashboard Studio still works in demo mode"
print("11 demo build serves both reconciliation dashboards and Dashboard Studio: ok")
print("ALL RECON DASHBOARD CHECKS PASSED")
