"""
recon_logic.py - pure logic for PRISM reconciliation (no BigQuery calls, fully unit-testable).

  * load_definitions / validate_definition : recon definitions live in a JSON file (git-controlled)
  * build_aggregate_sql                    : side A vs side B at an agreed grain -> MERGE into recon_result
  * plan_alarm_changes                     : alarm model: ONE alarm per recon x window x dimension key, named after the highest-priority breached measure,
                                             every measure stored as an alarm item; a re-evaluation turns the old alarm DIRTY and raises a new one
  * build_apply_sql                        : the single transactional script that writes such a plan
  * build_dirty_sql                        : which windows got new data since the recon last evaluated them (reads VP_T_AGG_READINESS)
  * build_detail_run_sql                   : record-level Detail Recon of ONE alarm (duplicate-aware, five statuses, one row per record)

Orchestrator-only code: runs on the VM, never shipped to Dataflow workers.
"""
import hashlib
import json
import re
import uuid
from datetime import datetime, timedelta, timezone
from typing import Callable, Dict, List, Optional, Tuple

IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
GRAINS = {"HOUR": timedelta(hours=1), "DAY": timedelta(days=1), "WEEK": timedelta(days=7), "MONTH": None}   # MONTH: calendar months
TRUNC = {"HOUR": "HOUR", "DAY": "DAY", "WEEK": "WEEK(MONDAY)", "MONTH": "MONTH"}                          # BigQuery TIMESTAMP_TRUNC part (UTC)
TRIGGERS = ("schedule", "changed")
ACTIVE = ("PENDING", "OPEN", "ACKNOWLEDGED")                   # actionable, not resolved: the states a re-evaluation turns DIRTY
DIRTY = "DIRTY"                                                # replaced by a newer evaluation of the same key (history only; was SUPERSEDED)
ALARM_TYPES = ("MISMATCH", "MISSING_IN_A", "MISSING_IN_B")     # Usage Control alarm types (there is no MIXED)
REQUEST_BUDGET_BYTES = 3_000_000                              # parameter payload per BigQuery request (hard limit ~10 MB for the whole request)
ITEM_BATCH = 2000                                              # alarm items per statement when writing: a batching size, not a cap
SEVERITY_RANK = {"LOW": 1, "MEDIUM": 2, "HIGH": 3}


# ------------------------------------------------------------------ definitions
TOP_KEYS = {"recon_id", "enabled", "grain", "trigger", "readiness_table", "lookback_days", "settle_hours", "required_runs", "gate_on_pending_files",
            "pending_grace_minutes", "severity", "side_a", "side_b", "dimensions", "measures", "detail", "dashboard"}
SIDE_KEYS = {"table", "window_expr", "source_types", "where", "label"}
DIM_KEYS = {"name", "a", "b"}
MEASURE_KEYS = {"name", "a", "b", "abs_tol", "pct_tol", "priority", "label"}
DETAIL_KEYS = {"key", "compare", "file_col_a", "file_col_b", "max_bytes", "sample_rows", "table_a", "table_b", "window_expr_a", "window_expr_b",
               "where_a", "where_b", "partition_col_a", "partition_col_b", "dimensions", "record_id_a", "record_id_b", "record_fields", "require_partition_filter"}
DETAIL_ITEM_KEYS = {"name", "a", "b", "tol"}


def _unknown(where: str, d: dict, allowed: set) -> Optional[str]:
    """A setting that is not known is almost always a typo or a setting in the wrong place (it would be silently ignored): say so."""
    bad = sorted(k for k in d if k not in allowed and not str(k).startswith("_") and k not in ("description", "comment"))
    if not bad:
        return None
    hint = ""
    if where == "the top level" and "where" in bad:
        hint = " ('where' belongs inside side_a / side_b)"
    return f"unknown setting(s) in {where}: {bad}{hint}. Allowed: {sorted(allowed)}"


# ------------------------------------------------------------------ dashboard configuration (per reconciliation, docs/RECON_DASHBOARD.md)
DASH_KEYS = {"title", "time_label", "default_range", "max_days", "chart", "table", "labels", "alarms_link", "alarms"}
DASH_SUB = {"default_range": {"days"}, "chart": {"type", "measures"}, "table": {"dimensions", "measures", "show", "page_size", "sort"},
            "labels": {"dimensions", "measures", "a", "b"}, "alarms_link": {"enabled", "label"},
            "alarms": {"drilldown", "page_size", "sort", "default_view", "distribution_dimensions", "top_n", "labels"}}
DASH_SHOW = ("a", "b", "diff", "diff_pct")
DASH_MAX_DAYS = {"HOUR": 14, "DAY": 180, "WEEK": 730, "MONTH": 1830}      # <= ~400 windows per chart whatever the grain
DASH_TIME_LABEL = {"HOUR": "Hour", "DAY": "Day", "WEEK": "Week", "MONTH": "Month"}
DASH_PAGE_MIN, DASH_PAGE_MAX = 5, 200
# Alarm Dashboard (Release 5, docs/ALARM_DASHBOARD.md): the `dashboard.alarms` block.
ALARM_SORT_KEYS = ("created", "window", "priority", "state", "type", "name", "severity", "alarm_id")
ALARM_VIEWS = ("all", "active")                     # all = every state except DIRTY; active = PENDING / OPEN / ACKNOWLEDGED
ALARM_DRILL_MAX = 8                                 # levels of the drill-down sequence
ALARM_TOP_MIN, ALARM_TOP_MAX = 3, 25
ALARM_WINDOW_LEVEL = "window"                       # reserved name of the time level of a drill-down sequence (first position only)


def dashboard_sort_keys(d: dict, dash: Optional[dict] = None) -> set:
    """Every sort key the aggregate table accepts: 'window', 'dim:<name>' and '<a|b|diff|diff_pct>:<measure>', limited to the columns the table DISPLAYS (its configured
    dimensions, measures and `show`; the definition's own lists when the dashboard does not narrow them). Nothing else reaches ORDER BY."""
    tb = ((dash if dash is not None else d.get("dashboard")) or {}).get("table") or {}
    dims = tb.get("dimensions") or [x["name"] for x in d.get("dimensions") or []]
    meas = tb.get("measures") or [m["name"] for m in d.get("measures") or []]
    show = tb.get("show") or list(DASH_SHOW)
    keys = {"window"} | {f"dim:{n}" for n in dims} | {f"{c}:{m}" for m in meas for c in show if c in DASH_SHOW}
    return keys


def _validate_dashboard(d: dict, need) -> None:
    dash = d.get("dashboard")
    if dash is None:
        return
    if not isinstance(dash, dict):
        need(False, "dashboard must be an object")
        return
    dims = [x.get("name") for x in d.get("dimensions") or []]
    meas = [x.get("name") for x in d.get("measures") or []]
    shape_ok = True
    for sub, allowed in DASH_SUB.items():
        v = dash.get(sub)
        if v is None:
            continue
        if not isinstance(v, dict):
            need(False, f"dashboard.{sub} must be an object")
            shape_ok = False
            continue
        msg = _unknown(f"dashboard.{sub}", v, allowed)
        need(not msg, msg or "")
    msg = _unknown("dashboard", dash, DASH_KEYS)
    need(not msg, msg or "")
    if not shape_ok:                                                # the rest reads those sections: report the shape problem and stop, never crash on bad input
        return
    for k in ("title", "time_label"):
        v = dash.get(k)
        need(v is None or (isinstance(v, str) and 0 < len(v.strip()) <= 120), f"dashboard.{k} must be text of 1 to 120 characters")
    maxd_default = DASH_MAX_DAYS.get(d.get("grain"), 14)
    maxd = dash.get("max_days", maxd_default)
    need(isinstance(maxd, int) and not isinstance(maxd, bool) and 1 <= maxd <= maxd_default,
         f"dashboard.max_days must be a whole number from 1 to {maxd_default} (the most that keeps a chart under ~400 windows at grain {d.get('grain')})")
    rng = (dash.get("default_range") or {}).get("days", 1)
    need(isinstance(rng, int) and not isinstance(rng, bool) and 1 <= rng <= (maxd if isinstance(maxd, int) else maxd_default), "dashboard.default_range.days must be a whole number from 1 to max_days")
    ch = dash.get("chart") or {}
    need(ch.get("type", "bar") in ("bar", "line"), "dashboard.chart.type must be 'bar' or 'line'")
    cm = ch.get("measures", [])
    need(isinstance(cm, list) and all(m in meas for m in cm), f"dashboard.chart.measures must be measures of the reconciliation {sorted(m for m in meas if m)}")
    tb = dash.get("table") or {}
    for key, pool, what in (("dimensions", dims, "dimensions"), ("measures", meas, "measures")):
        v = tb.get(key, [])
        need(isinstance(v, list) and all(x in pool for x in v) and len(set(v)) == len(v), f"dashboard.table.{key} must be a list of distinct {what} of the reconciliation {sorted(x for x in pool if x)}")
    sh = tb.get("show", list(DASH_SHOW))
    need(isinstance(sh, list) and sh and all(x in DASH_SHOW for x in sh) and len(set(sh)) == len(sh), f"dashboard.table.show must be a non-empty list from {list(DASH_SHOW)}")
    ps = tb.get("page_size", 25)
    need(isinstance(ps, int) and not isinstance(ps, bool) and DASH_PAGE_MIN <= ps <= DASH_PAGE_MAX, f"dashboard.table.page_size must be a whole number from {DASH_PAGE_MIN} to {DASH_PAGE_MAX}")
    so = tb.get("sort")
    if so is not None:
        need(isinstance(so, dict) and set(so) <= {"by", "dir"}, "dashboard.table.sort must be {by, dir}")
        if isinstance(so, dict):
            need(so.get("by", "window") in dashboard_sort_keys(d, dash), f"dashboard.table.sort.by must be a column the table shows: one of {sorted(dashboard_sort_keys(d, dash))}")
            need(so.get("dir", "desc") in ("asc", "desc"), "dashboard.table.sort.dir must be 'asc' or 'desc'")
    lb = dash.get("labels") or {}
    for key, pool in (("dimensions", dims), ("measures", meas)):
        v = lb.get(key, {})
        need(isinstance(v, dict) and all(k in pool and isinstance(t, str) and 0 < len(t.strip()) <= 60 for k, t in v.items()),
             f"dashboard.labels.{key} must map names of the reconciliation's {key} to text of 1 to 60 characters")
    for key in ("a", "b"):
        v = lb.get(key)
        need(v is None or (isinstance(v, str) and 0 < len(v.strip()) <= 60), f"dashboard.labels.{key} must be text of 1 to 60 characters")
    al = dash.get("alarms_link") or {}
    need(isinstance(al.get("enabled", True), bool), "dashboard.alarms_link.enabled must be true or false")
    need(al.get("label") is None or (isinstance(al.get("label"), str) and 0 < len(al["label"].strip()) <= 40), "dashboard.alarms_link.label must be text of 1 to 40 characters")
    _validate_alarm_dash(dash.get("alarms") or {}, dims, meas, need)


def _validate_alarm_dash(ad: dict, dims: list, meas: list, need) -> None:
    """dashboard.alarms: the drill-down sequence (names of THIS reconciliation's dimensions, optionally starting with the reserved time level 'window'), page size, default sort,
    default state view, the dimensions offered in the distribution chart and their top-N, labels. Nothing here names a source: every name is checked against the definition."""
    dl = ad.get("drilldown")
    if dl is not None:
        ok = isinstance(dl, list) and len(dl) <= ALARM_DRILL_MAX and all(isinstance(x, str) for x in dl)
        need(ok, f"dashboard.alarms.drilldown must be a list of at most {ALARM_DRILL_MAX} names")
        if ok:
            need(len(set(dl)) == len(dl), "dashboard.alarms.drilldown must not repeat a level")
            need(ALARM_WINDOW_LEVEL not in dl[1:], f"dashboard.alarms.drilldown: '{ALARM_WINDOW_LEVEL}' (the time level) can only be the first level")
            bad = [x for x in dl if x != ALARM_WINDOW_LEVEL and x not in dims]
            need(not bad, f"dashboard.alarms.drilldown has level(s) that are not dimensions of the reconciliation: {bad}. Allowed: {sorted(x for x in dims if x)} and '{ALARM_WINDOW_LEVEL}' as the first level")
    dd = ad.get("distribution_dimensions")
    if dd is not None:
        need(isinstance(dd, list) and dd and all(x in dims for x in dd) and len(set(dd)) == len(dd),
             f"dashboard.alarms.distribution_dimensions must be a non-empty list of distinct dimensions of the reconciliation {sorted(x for x in dims if x)}")
    ps = ad.get("page_size", 25)
    need(isinstance(ps, int) and not isinstance(ps, bool) and DASH_PAGE_MIN <= ps <= DASH_PAGE_MAX, f"dashboard.alarms.page_size must be a whole number from {DASH_PAGE_MIN} to {DASH_PAGE_MAX}")
    tn = ad.get("top_n", 10)
    need(isinstance(tn, int) and not isinstance(tn, bool) and ALARM_TOP_MIN <= tn <= ALARM_TOP_MAX, f"dashboard.alarms.top_n must be a whole number from {ALARM_TOP_MIN} to {ALARM_TOP_MAX}")
    need(ad.get("default_view", "all") in ALARM_VIEWS, f"dashboard.alarms.default_view must be one of {list(ALARM_VIEWS)}")
    so = ad.get("sort")
    if so is not None:
        need(isinstance(so, dict) and set(so) <= {"by", "dir"}, "dashboard.alarms.sort must be {by, dir}")
        if isinstance(so, dict):
            need(so.get("by", "created") in ALARM_SORT_KEYS, f"dashboard.alarms.sort.by must be one of {list(ALARM_SORT_KEYS)}")
            need(so.get("dir", "desc") in ("asc", "desc"), "dashboard.alarms.sort.dir must be 'asc' or 'desc'")
    lb = ad.get("labels")
    if lb is not None:
        if not isinstance(lb, dict):
            need(False, "dashboard.alarms.labels must be an object")
            return
        msg = _unknown("dashboard.alarms.labels", lb, {"title", "dimensions"})
        need(not msg, msg or "")
        t = lb.get("title")
        need(t is None or (isinstance(t, str) and 0 < len(t.strip()) <= 120), "dashboard.alarms.labels.title must be text of 1 to 120 characters")
        v = lb.get("dimensions", {})
        need(isinstance(v, dict) and all(k in dims and isinstance(x, str) and 0 < len(x.strip()) <= 60 for k, x in v.items()),
             "dashboard.alarms.labels.dimensions must map names of the reconciliation's dimensions to text of 1 to 60 characters")


def _dashboard_defaults(out: dict) -> None:
    """Fills every dashboard setting, so the renderer never has to guess. A definition without a `dashboard` block gets a complete default dashboard."""
    dash = out.setdefault("dashboard", {})
    dash.setdefault("title", out["recon_id"])
    dash.setdefault("time_label", DASH_TIME_LABEL.get(out["grain"], "Window"))
    dash.setdefault("max_days", DASH_MAX_DAYS.get(out["grain"], 14))
    dash["default_range"] = {"days": 1, **(dash.get("default_range") or {})}
    ch = dash["chart"] = dict(dash.get("chart") or {})
    ch.setdefault("type", "bar")
    ch["measures"] = list(ch.get("measures") or [out["measures"][0]["name"]])
    tb = dash["table"] = dict(dash.get("table") or {})
    tb["dimensions"] = list(tb.get("dimensions") or [x["name"] for x in out["dimensions"]])
    tb["measures"] = list(tb.get("measures") or [m["name"] for m in out["measures"]])
    tb["show"] = list(tb.get("show") or DASH_SHOW)
    tb.setdefault("page_size", 25)
    tb["sort"] = {"by": "window", "dir": "desc", **(tb.get("sort") or {})}
    lb = dash["labels"] = dict(dash.get("labels") or {})
    lb["dimensions"] = {x["name"]: x["name"].replace("_", " ").title() for x in out["dimensions"]} | dict(lb.get("dimensions") or {})
    lb["measures"] = {m["name"]: m["label"] for m in out["measures"]} | dict(lb.get("measures") or {})
    lb.setdefault("a", out["side_a"]["label"])
    lb.setdefault("b", out["side_b"]["label"])
    al = dash["alarms_link"] = dict(dash.get("alarms_link") or {})
    al.setdefault("enabled", True)
    al.setdefault("label", "Alarms")
    ad = dash["alarms"] = dict(dash.get("alarms") or {})                       # Alarm Dashboard: complete defaults, derived from the definition (no names of its own)
    names = [x["name"] for x in out["dimensions"]]
    ad["drilldown"] = list(ad["drilldown"]) if ad.get("drilldown") is not None else [ALARM_WINDOW_LEVEL] + names
    ad["distribution_dimensions"] = list(ad.get("distribution_dimensions") or names)
    ad.setdefault("page_size", 25)
    ad.setdefault("top_n", 10)
    ad.setdefault("default_view", "all")
    ad["sort"] = {"by": "created", "dir": "desc", **(ad.get("sort") or {})}
    alb = ad["labels"] = dict(ad.get("labels") or {})
    alb.setdefault("title", f"{dash['title']} · alarms")
    alb["dimensions"] = {**lb["dimensions"], **(alb.get("dimensions") or {})}


def validate_definition(d: dict) -> dict:
    """Returns the definition with defaults filled in, or raises ValueError with ALL problems."""
    errs: List[str] = []

    def need(cond, msg):
        if not cond:
            errs.append(msg)

    for where, obj, allowed in [("the top level", d, TOP_KEYS), ("side_a", d.get("side_a") or {}, SIDE_KEYS), ("side_b", d.get("side_b") or {}, SIDE_KEYS),
                                ("detail", d.get("detail") or {}, DETAIL_KEYS)] + \
                               [(f"dimension {x.get('name')}", x, DIM_KEYS) for x in (d.get("dimensions") or [])] + \
                               [(f"measure {x.get('name')}", x, MEASURE_KEYS) for x in (d.get("measures") or [])] + \
                               [(f"detail.{part} {x.get('name')}", x, DETAIL_ITEM_KEYS) for part in ("key", "compare", "dimensions", "record_fields")
                                for x in ((d.get("detail") or {}).get(part) or [])]:
        msg = _unknown(where, obj, allowed)
        if msg:
            errs.append(msg)

    need(IDENT.match(str(d.get("recon_id", "")) or ""), "recon_id must be letters/digits/underscore")
    need(d.get("grain") in GRAINS, "grain must be HOUR, DAY, WEEK or MONTH")
    need(d.get("trigger", "schedule") in TRIGGERS, "trigger must be 'schedule' (every window of the lookback, every run) or 'changed' (only windows with new data)")
    if d.get("trigger") == "changed":
        need(d.get("readiness_table"), "trigger 'changed' needs readiness_table (project.dataset.VP_T_AGG_READINESS)")
    for s in ("side_a", "side_b"):
        side = d.get(s) or {}
        need(side.get("table"), f"{s}.table is required")
        need(side.get("window_expr"), f"{s}.window_expr is required (an expression returning a TIMESTAMP)")
        need(side.get("source_types"), f"{s}.source_types is required (registry source types feeding this side)")
    dims = d.get("dimensions") or []
    need(dims, "at least one dimension is required")
    need(len({x.get("name") for x in dims}) == len(dims), "dimension names must be unique")
    for x in dims:
        need(IDENT.match(str(x.get("name", ""))), f"dimension name {x.get('name')!r} must be an identifier")
        need(x.get("a") and x.get("b"), f"dimension {x.get('name')} needs both 'a' and 'b' expressions")
    ms = d.get("measures") or []
    need(ms, "at least one measure is required")
    need(len({x.get("name") for x in ms}) == len(ms), "measure names must be unique")
    for x in ms:
        need(IDENT.match(str(x.get("name", ""))), f"measure name {x.get('name')!r} must be an identifier")
        need(x.get("a") and x.get("b"), f"measure {x.get('name')} needs both 'a' and 'b' aggregate expressions")
        pr = x.get("priority")
        need(pr is None or (isinstance(pr, int) and not isinstance(pr, bool) and pr >= 1),
             f"measure {x.get('name')} priority must be a whole number >= 1 (1 = highest), got {pr!r}")
    if d.get("detail"):
        dt = d["detail"]
        need(dt.get("key"), "detail.key is required")
        for x in dt.get("key", []) + dt.get("compare", []):
            need(IDENT.match(str(x.get("name", ""))), f"detail name {x.get('name')!r} must be an identifier")
            need(x.get("a") and x.get("b"), f"detail {x.get('name')} needs 'a' and 'b'")
        for x in dt.get("record_fields") or []:
            need(IDENT.match(str(x.get("name", ""))), f"detail.record_fields name {x.get('name')!r} must be an identifier")
            need(x.get("a") and x.get("b"), f"detail.record_fields {x.get('name')} needs 'a' and 'b' (a plain column expression per side, no SUM)")
        for w in ("record_id_a", "record_id_b"):
            need(dt.get(w) is None or isinstance(dt.get(w), str), f"detail.{w} must be a SQL expression (text)")
        need(isinstance(dt.get("require_partition_filter", False), bool), "detail.require_partition_filter must be true or false")
        names = {x.get("name") for x in dims}
        for x in dt.get("dimensions") or []:
            need(x.get("name") in names, f"detail.dimensions {x.get('name')!r} is not one of the recon dimensions {sorted(n for n in names if n)}")
            need(x.get("a") and x.get("b"), f"detail.dimensions {x.get('name')} needs 'a' and 'b' (the expressions on the DETAIL tables)")
    _validate_dashboard(d, need)
    if "<" in json.dumps(d):
        errs.append("definition still contains <PLACEHOLDER> values; replace them with real tables/columns")
    if errs:
        raise ValueError(f"recon definition {d.get('recon_id')!r} invalid:\n  - " + "\n  - ".join(errs))

    out = json.loads(json.dumps(d))
    out.setdefault("enabled", True)
    out.setdefault("settle_hours", 6)
    out.setdefault("lookback_days", 3)
    out.setdefault("trigger", "schedule")
    changed = out["trigger"] == "changed"
    out.setdefault("required_runs", 1 if changed else 2)           # changed windows are new data each time: there is no second look
    out.setdefault("gate_on_pending_files", not changed)            # changed mode: the next run re-checks a window when more data lands
    out.setdefault("pending_grace_minutes", 120)   # only RECENT unfinished files make a run provisional
    out.setdefault("severity", {"high_pct": 5.0, "medium_pct": 1.0})
    for s in ("side_a", "side_b"):
        out[s].setdefault("where", "TRUE")
        out[s].setdefault("label", s.upper())
    for i, m in enumerate(out["measures"], start=1):
        m.setdefault("abs_tol", 0)
        m.setdefault("pct_tol", 0)
        m.setdefault("priority", i)                                 # definitions without priorities: the order of the measures list (first = 1)
        m.setdefault("label", m["name"].replace("_", " ").title())  # shown in alarm names: "Count Mismatch"
    if out.get("detail"):
        dt = out["detail"]
        for w, side in (("a", "side_a"), ("b", "side_b")):        # the drill-down reads the tables below; by default the sides' own
            dt.setdefault(f"table_{w}", out[side]["table"])
            dt.setdefault(f"window_expr_{w}", out[side]["window_expr"])
            dt.setdefault(f"where_{w}", out[side]["where"])
            dt.setdefault(f"partition_col_{w}", None)
        dt.setdefault("dimensions", [])
        dt.setdefault("record_id_a", None)                          # an expression identifying ONE source record (stable ids need it); searchable in the results
        dt.setdefault("record_id_b", None)
        dt.setdefault("record_fields", [])                          # plain columns kept for the records of a DUPLICATE_KEY ({name, a, b})
        dt.setdefault("require_partition_filter", False)
        out["detail"].setdefault("compare", [])
        out["detail"].setdefault("file_col_a", "file_id")
        out["detail"].setdefault("file_col_b", "file_id")
        out["detail"].setdefault("max_bytes", 200 * 1024 ** 3)
        out["detail"].setdefault("sample_rows", 100)
    _dashboard_defaults(out)
    return out


def load_definitions(path: str) -> Dict[str, dict]:
    return parse_definitions(json.load(open(path, encoding="utf-8")))


def parse_definitions(raw, strict: bool = True, errors: Optional[list] = None) -> Dict[str, dict]:
    """raw = parsed JSON ({"recons": [...]} or a list). Used for local files and for the stored definitions.
    strict=True: the first invalid definition raises. strict=False (the run against the table): an invalid definition is skipped and reported in
    `errors` as (recon_id, problems), so ONE bad stored definition never stops the others from running."""
    items = raw["recons"] if isinstance(raw, dict) else raw
    out = {}
    for d in items:
        try:
            v = validate_definition(d)
        except ValueError as e:
            if strict:
                raise
            if errors is not None:
                errors.append((d.get("recon_id", "?"), str(e)))
            continue
        out[v["recon_id"]] = v
    return out


def floor_window(ts: datetime, grain: str) -> datetime:
    """Start of the window of this grain that contains ts (UTC; weeks start on Monday)."""
    ts = ts.replace(minute=0, second=0, microsecond=0)
    if grain == "HOUR":
        return ts
    ts = ts.replace(hour=0)
    if grain == "WEEK":
        return ts - timedelta(days=ts.weekday())
    if grain == "MONTH":
        return ts.replace(day=1)
    return ts


def window_end(start: datetime, grain: str) -> datetime:
    if grain == "MONTH":
        return (start.replace(day=28) + timedelta(days=4)).replace(day=1)
    return start + GRAINS[grain]


def window_range(d: dict, now: datetime) -> Tuple[datetime, datetime]:
    """[from, to): settled windows only. 'to' is now - settle_hours, cut down to the grain, so a week / month is only
    looked at once it has closed (plus the settle time). 'from' reaches lookback_days back, cut down to the grain."""
    to = floor_window(now - timedelta(hours=d["settle_hours"]), d["grain"])
    frm = floor_window((now - timedelta(days=d["lookback_days"])).replace(hour=0), d["grain"])
    return frm, to


# ------------------------------------------------------------------ aggregate SQL
def _side_cte(d: dict, which: str, windows: bool = False) -> str:
    s = d["side_a" if which == "a" else "side_b"]
    g = TRUNC[d["grain"]]
    wexpr = s["window_expr"]
    only = f" AND TIMESTAMP_TRUNC({wexpr}, {g}) IN UNNEST(@windows)" if windows else ""
    dims = ", ".join(f"{x[which]} AS {x['name']}" for x in d["dimensions"])
    meas = ",\n    ".join(f"{m[which]} AS m_{m['name']}" for m in d["measures"])
    return f"""{which} AS (
  SELECT
    TIMESTAMP_TRUNC({wexpr}, {g}) AS window_start,
    TO_JSON_STRING(STRUCT({dims})) AS dim_key,
    COUNT(*) AS n_rows,
    {meas}
  FROM `{s['table']}`
  WHERE ({s['where']}) AND ({wexpr}) >= @from_ts AND ({wexpr}) < @to_ts{only}
  GROUP BY window_start, dim_key
)"""


def build_aggregate_sql(d: dict, result_table: str, windows: bool = False) -> str:
    """One MERGE: recompute every settled window in [@from_ts, @to_ts) and replace the old rows
    (also deletes rows that no longer exist). Safe to re-run any time.
    windows=True: only the windows in @windows (TIMESTAMP array) are recomputed and replaced; @from_ts / @to_ts then only bound the partitions read."""
    names = [m["name"] for m in d["measures"]]
    sel_j = ",\n    ".join(f"a.m_{n} AS a_{n}, b.m_{n} AS b_{n}" for n in names)
    branches = "\n  UNION ALL\n  ".join(
        f"SELECT window_start, dim_key, '{m['name']}' AS measure, a_{m['name']} AS a_value, "
        f"b_{m['name']} AS b_value, a_rows, b_rows, {float(m['abs_tol'])} AS abs_tol, "
        f"{float(m['pct_tol'])} AS pct_tol FROM j" for m in d["measures"])
    return f"""MERGE `{result_table}` T
USING (
  WITH
  {_side_cte(d, 'a', windows)},
  {_side_cte(d, 'b', windows)},
  j AS (
    SELECT
      COALESCE(a.window_start, b.window_start) AS window_start,
      COALESCE(a.dim_key, b.dim_key) AS dim_key,
      a.n_rows AS a_rows, b.n_rows AS b_rows,
      {sel_j}
    FROM a FULL OUTER JOIN b ON a.window_start = b.window_start AND a.dim_key = b.dim_key
  ),
  u AS (
  {branches}
  ),
  d AS (
    SELECT *, IFNULL(b_value, 0) - IFNULL(a_value, 0) AS diff,
      SAFE_DIVIDE(ABS(IFNULL(b_value, 0) - IFNULL(a_value, 0)),
                  GREATEST(ABS(IFNULL(a_value, 0)), ABS(IFNULL(b_value, 0)))) * 100 AS diff_pct
    FROM u
  )
  SELECT @recon_id AS recon_id, window_start, dim_key, measure,
         CAST(a_value AS FLOAT64) AS a_value, CAST(b_value AS FLOAT64) AS b_value,
         CAST(diff AS FLOAT64) AS diff, diff_pct, a_rows, b_rows,
         CASE WHEN a_rows IS NULL THEN 'MISSING_IN_A'
              WHEN b_rows IS NULL THEN 'MISSING_IN_B'
              WHEN ABS(diff) <= abs_tol OR diff_pct <= pct_tol THEN 'MATCH'
              ELSE 'MISMATCH' END AS status
  FROM d
) S
ON T.recon_id = S.recon_id AND T.window_start = S.window_start
   AND T.dim_key = S.dim_key AND T.measure = S.measure
WHEN MATCHED THEN UPDATE SET
  a_value = S.a_value, b_value = S.b_value, diff = S.diff, diff_pct = S.diff_pct,
  a_rows = S.a_rows, b_rows = S.b_rows, status = S.status,
  provisional = @provisional, run_id = @run_id, computed_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED BY TARGET THEN INSERT
  (recon_id, window_start, dim_key, measure, a_value, b_value, diff, diff_pct, a_rows, b_rows,
   status, provisional, run_id, computed_at)
  VALUES (S.recon_id, S.window_start, S.dim_key, S.measure, S.a_value, S.b_value, S.diff, S.diff_pct,
          S.a_rows, S.b_rows, S.status, @provisional, @run_id, CURRENT_TIMESTAMP())
WHEN NOT MATCHED BY SOURCE AND T.recon_id = @recon_id AND T.window_start >= @from_ts
     AND T.window_start < @to_ts{" AND T.window_start IN UNNEST(@windows)" if windows else ""} THEN DELETE"""


def build_key_results_sql(result_table: str, windows: bool = False) -> str:
    """Every result row (all measures, MATCH rows included) of every window x dimension key that has at least one non-MATCH row.
    One alarm is raised per such key; its items are these rows, so a measure that passed is stored next to the one that breached."""
    return f"""SELECT window_start, dim_key, measure, a_value, b_value, diff, diff_pct, a_rows, b_rows, status, run_id, computed_at
FROM `{result_table}`
WHERE recon_id = @recon_id AND window_start >= @from_ts AND window_start < @to_ts{' AND window_start IN UNNEST(@windows)' if windows else ''}
QUALIFY MAX(IF(status != 'MATCH', 1, 0)) OVER (PARTITION BY window_start, dim_key) = 1"""


def build_evaluated_sql(result_table: str, windows: bool = False) -> str:
    return (f"SELECT DISTINCT window_start FROM `{result_table}` "
            "WHERE recon_id = @recon_id AND window_start >= @from_ts AND window_start < @to_ts"
            + (" AND window_start IN UNNEST(@windows)" if windows else ""))


def build_dirty_sql(d: dict, result_table: str) -> str:
    """Windows (of the recon's grain, inside [@from_ts, @to_ts)) that got new data since this recon last computed them, or were never computed.
    New data = a readiness row (ADD or SUBTRACT) of a source feeding either side. Params: @recon_id @sources @from_ts @to_ts.
    A window that was evaluated but produced no result rows at all counts as never computed and is re-checked while it is inside the lookback."""
    g = TRUNC[d["grain"]]
    return f"""WITH changed AS (
  SELECT TIMESTAMP_TRUNC(window_hour, {g}) AS window_start, MAX(changed_at) AS last_change
  FROM `{d['readiness_table']}`
  WHERE source_type IN UNNEST(@sources) AND window_hour >= @from_ts AND window_hour < @to_ts
  GROUP BY window_start
), done AS (
  SELECT window_start, MAX(computed_at) AS last_eval
  FROM `{result_table}`
  WHERE recon_id = @recon_id AND window_start >= @from_ts AND window_start < @to_ts
  GROUP BY window_start
)
SELECT c.window_start FROM changed c LEFT JOIN done e USING (window_start)
WHERE e.last_eval IS NULL OR c.last_change > e.last_eval
ORDER BY c.window_start"""


def severity_of(d: dict, missing_rows: int, max_pct: float) -> str:
    sev = d["severity"]
    if missing_rows > 0 or max_pct >= sev["high_pct"]:
        return "HIGH"
    if max_pct >= sev["medium_pct"]:
        return "MEDIUM"
    return "LOW"


# ------------------------------------------------------------------ alarm model
# Identity  : recon_id x window_start x dim_key. dim_key is the JSON text of the dimension values (TO_JSON_STRING of a STRUCT, field order = the
#             definition's dimension order), so two different value sets can never collapse into one key the way "a|b" concatenation could.
#             dim_key_hash = SHA-256 of that text, used to look an identity up and to cluster on; BigQuery (TO_HEX(SHA256(dim_key))) gives the same value.
# Name/type : the highest-priority BREACHED measure names the alarm ("Count Mismatch"); the type comes from source presence (MISMATCH / MISSING_IN_A / MISSING_IN_B).
# Items     : one row per configured measure of the key, BREACHED or OK, copied from the result rows so the evaluation can be reproduced later.
# Lifecycle : PENDING -> OPEN (required_runs, schedule mode); a re-evaluation turns the previous actionable alarm of the key DIRTY and, if it still breaches,
#             raises a new alarm. RESOLVED is never touched. Nothing is resolved automatically.
ALARM_COLS = ["alarm_id", "recon_id", "window_start", "state", "severity", "breach_runs", "first_raised_at", "last_seen_at", "resolved_at",
              "acknowledged_by", "acknowledged_at", "note", "summary", "notified_at",
              "dim_key", "dim_key_hash", "dim_values", "alarm_type", "alarm_name", "priority", "driving_measure", "eval_hash",
              "evaluation_run_id", "dirty_at", "replaced_by_alarm_id"]
ALARM_COL_TYPES = {"breach_runs": "INT64", "priority": "INT64", "window_start": "TIMESTAMP", "first_raised_at": "TIMESTAMP", "last_seen_at": "TIMESTAMP",
                   "resolved_at": "TIMESTAMP", "acknowledged_at": "TIMESTAMP", "notified_at": "TIMESTAMP", "dirty_at": "TIMESTAMP"}
ITEM_COLS = ["alarm_id", "recon_id", "window_start", "dim_key", "dim_key_hash", "dim_values", "measure", "measure_label", "priority",
             "a_value", "b_value", "diff", "diff_pct", "a_rows", "b_rows", "threshold_abs", "threshold_pct", "deviation_abs", "deviation_pct",
             "source_status", "item_status", "result_run_id", "result_computed_at", "evaluated_at"]
ITEM_COL_TYPES = {**{c: "FLOAT64" for c in ("a_value", "b_value", "diff", "diff_pct", "threshold_abs", "threshold_pct", "deviation_abs", "deviation_pct")},
                  **{c: "INT64" for c in ("priority", "a_rows", "b_rows")},
                  **{c: "TIMESTAMP" for c in ("window_start", "result_computed_at", "evaluated_at")}}


def dim_key_hash(dim_key: str) -> str:
    return hashlib.sha256(str(dim_key).encode("utf-8")).hexdigest()


def dim_values_of(dim_key: str) -> Optional[dict]:
    try:
        v = json.loads(dim_key)
    except (TypeError, ValueError):
        return None
    return v if isinstance(v, dict) else None


def alarm_type_of(rows: List[dict]) -> str:
    """Source presence of one dimension key: a_rows / b_rows are NULL when that side has no detail rows for the key."""
    if any(r.get("a_rows") is None for r in rows):
        return "MISSING_IN_A"
    if any(r.get("b_rows") is None for r in rows):
        return "MISSING_IN_B"
    return "MISMATCH"


def _fingerprint(rows: List[dict]) -> str:
    """What was evaluated: identical numbers and statuses give the same fingerprint (used to tell a repeat look at unchanged data from a new evaluation)."""
    core = sorted([r["measure"], r.get("a_value"), r.get("b_value"), r.get("a_rows"), r.get("b_rows"), r["status"]] for r in rows)
    return hashlib.sha256(json.dumps(core, default=str, separators=(",", ":")).encode("utf-8")).hexdigest()


def build_key_alarm(d: dict, window: datetime, dim_key: str, rows: List[dict], run_id: Optional[str], now: datetime) -> Optional[dict]:
    """The alarm and its items for ONE window x dimension key, or None when no configured measure breached. alarm_id is filled in by the caller."""
    meta = {m["name"]: m for m in d["measures"]}
    order = {m["name"]: i for i, m in enumerate(d["measures"])}
    rows = sorted((r for r in rows if r["measure"] in meta), key=lambda r: (meta[r["measure"]]["priority"], order[r["measure"]]))
    breached = [r for r in rows if r["status"] != "MATCH"]
    if not breached:
        return None
    atype = alarm_type_of(rows)
    driver = breached[0]                                                  # rows are sorted by priority, so the first breached one is the highest priority
    dm = meta[driver["measure"]]
    suffix = {"MISMATCH": "Mismatch", "MISSING_IN_A": f"Missing in {d['side_a']['label']}", "MISSING_IN_B": f"Missing in {d['side_b']['label']}"}[atype]
    key_hash = dim_key_hash(dim_key)
    values = dim_values_of(dim_key)
    max_pct = max([r.get("diff_pct") or 0 for r in breached if r["status"] == "MISMATCH"] or [0])
    severity = "HIGH" if atype != "MISMATCH" else severity_of(d, 0, max_pct)
    items = []
    for r in rows:
        m = meta[r["measure"]]
        items.append({"alarm_id": None, "recon_id": d["recon_id"], "window_start": window, "dim_key": dim_key, "dim_key_hash": key_hash,
                      "dim_values": json.dumps(values) if values is not None else None, "measure": r["measure"], "measure_label": m["label"],
                      "priority": m["priority"], "a_value": r.get("a_value"), "b_value": r.get("b_value"), "diff": r.get("diff"),
                      "diff_pct": r.get("diff_pct"), "a_rows": r.get("a_rows"), "b_rows": r.get("b_rows"),
                      "threshold_abs": float(m["abs_tol"]), "threshold_pct": float(m["pct_tol"]),
                      "deviation_abs": abs(r["diff"]) if r.get("diff") is not None else None, "deviation_pct": r.get("diff_pct"),
                      "source_status": r["status"], "item_status": "OK" if r["status"] == "MATCH" else "BREACHED",
                      "result_run_id": r.get("run_id"), "result_computed_at": r.get("computed_at"), "evaluated_at": now})
    summary = {"alarm_type": atype, "driving_measure": driver["measure"], "breached_measures": [r["measure"] for r in breached], "measures": len(rows),
               "breach_rows": len(breached), "missing_rows": len(breached) if atype != "MISMATCH" else 0, "max_pct": max_pct,
               "worst": [{"dim_key": dim_key, "measure": r["measure"], "a_value": r.get("a_value"), "b_value": r.get("b_value"), "diff": r.get("diff"),
                          "diff_pct": r.get("diff_pct"), "status": r["status"]}
                         for r in sorted(breached, key=lambda r: -(r.get("diff_pct") if r.get("diff_pct") is not None else 100))[:5]]}
    return {"window_start": window, "dim_key": dim_key, "dim_key_hash": key_hash,
            "dim_values": json.dumps(values) if values is not None else None, "alarm_type": atype, "alarm_name": f"{dm['label']} {suffix}",
            "priority": dm["priority"], "driving_measure": driver["measure"], "severity": severity, "eval_hash": _fingerprint(rows),
            "summary": json.dumps(summary, default=str), "items": items}


def plan_alarm_changes(d: dict, existing: Dict[tuple, dict], results: Dict[tuple, List[dict]], evaluated: set, now: datetime,
                       run_id: Optional[str], provisional: bool = False, stray: tuple = (),
                       new_id: Optional[Callable[[str, datetime, str], str]] = None) -> dict:
    """
    existing  : (window_start, dim_key_hash) -> the actionable (PENDING/OPEN/ACKNOWLEDGED) or SUPPRESSED alarm of that identity. Alarms of the pre-key model
                have dim_key_hash None: their key is (window_start, None).
    results   : (window_start, dim_key) -> all result rows of every key with at least one breach (see build_key_results_sql).
    evaluated : every window_start recomputed in this run. Only these windows are touched.
    stray     : further active alarms of an identity that already has one (a bug or a race): they are turned DIRTY as well.
    Returns {"dirty": [(alarm, replaced_by_id)], "new": [alarm rows], "touched": [alarm rows], "items": [item rows], "notify": [alarm rows]}.

    Rules
      * provisional run (files still pending): change nothing.
      * a breached key -> ONE alarm for the key, however many measures breached; every configured measure becomes an item (BREACHED or OK).
      * the key has an actionable alarm:
          - trigger "schedule" and the evaluated numbers are exactly the ones of that alarm (the same data looked at again): no new alarm. breach_runs + 1;
            PENDING -> OPEN once required_runs is reached (that is the only notification).
          - otherwise (trigger "changed" = new data; or different numbers): the old alarm becomes DIRTY and a NEW alarm is raised even if the measure and name are
            the same. In schedule mode it carries breach_runs + 1, so required_runs still means "seen in N runs in a row"; in changed mode it is OPEN at once.
      * no breach for a key that has an actionable alarm (including a key that vanished): the alarm becomes DIRTY, no new alarm.
      * alarms of the earlier per-window model (no dim_key) in an evaluated window become DIRTY: the window is now represented by per-key alarms.
      * RESOLVED alarms are never modified; a breach after RESOLVED simply raises a new alarm. SUPPRESSED keys are left alone.
      * nothing is ever resolved automatically.
    """
    plan = {"dirty": [], "new": [], "touched": [], "items": [], "notify": []}
    if provisional:
        return plan
    changed = d.get("trigger") == "changed"
    new_id = new_id or (lambda rid, w, kh: f"ALM-{rid}-{w:%Y%m%d%H}-{hashlib.sha1(f'{kh}|{run_id}'.encode()).hexdigest()[:8]}")
    handled = set()

    def _dirty(cur, replaced_by=None):
        row = dict(cur)
        row["state"], row["dirty_at"], row["replaced_by_alarm_id"] = DIRTY, now, replaced_by
        plan["dirty"].append((row, replaced_by))

    for (w, dim_key), rows in sorted(results.items(), key=lambda kv: (kv[0][0], kv[0][1])):
        if w not in evaluated:
            continue
        spec = build_key_alarm(d, w, dim_key, rows, run_id, now)
        if spec is None:
            continue
        ident = (w, spec["dim_key_hash"])
        handled.add(ident)
        cur = existing.get(ident)
        if cur and cur["state"] == "SUPPRESSED":
            continue
        if cur and cur.get("evaluation_run_id") == run_id and run_id:
            continue                                                       # this very run was already applied (retry): idempotent
        if cur and not changed and cur["state"] in ACTIVE and cur.get("eval_hash") == spec["eval_hash"]:
            row = dict(cur)                                                # same data seen again: a confirmation, not a new evaluation
            row["breach_runs"], row["last_seen_at"] = (cur.get("breach_runs") or 0) + 1, now
            if cur["state"] == "PENDING" and row["breach_runs"] >= d["required_runs"]:
                row["state"], row["notified_at"] = "OPEN", now
                plan["notify"].append(row)
            plan["touched"].append(row)
            continue
        runs = 1 if (changed or not (cur and cur["state"] in ACTIVE)) else (cur.get("breach_runs") or 0) + 1
        state = "OPEN" if (changed or runs >= d["required_runs"]) else "PENDING"
        aid = new_id(d["recon_id"], w, spec["dim_key_hash"])
        row = {"alarm_id": aid, "recon_id": d["recon_id"], "window_start": w, "state": state, "severity": spec["severity"], "breach_runs": runs,
               "first_raised_at": now, "last_seen_at": now, "resolved_at": None, "acknowledged_by": None, "acknowledged_at": None, "note": None,
               "summary": spec["summary"], "notified_at": None, "dim_key": dim_key, "dim_key_hash": spec["dim_key_hash"], "dim_values": spec["dim_values"],
               "alarm_type": spec["alarm_type"], "alarm_name": spec["alarm_name"], "priority": spec["priority"], "driving_measure": spec["driving_measure"],
               "eval_hash": spec["eval_hash"], "evaluation_run_id": run_id, "dirty_at": None, "replaced_by_alarm_id": None}
        if cur and cur["state"] in ACTIVE:
            _dirty(cur, aid)
        if state == "OPEN" and (changed or cur is None or cur["state"] == "PENDING" or SEVERITY_RANK[spec["severity"]] > SEVERITY_RANK.get(cur.get("severity"), 0)):
            row["notified_at"] = now
            plan["notify"].append(row)
        plan["new"].append(row)
        plan["items"].extend(dict(it, alarm_id=aid) for it in spec["items"])

    for ident, cur in existing.items():                                    # actionable alarms of evaluated windows whose key did not breach (again)
        if ident[0] not in evaluated or ident in handled or cur["state"] not in ACTIVE:
            continue
        _dirty(cur)
    for cur in stray:
        if cur["state"] in ACTIVE and cur.get("window_start") in evaluated:
            _dirty(cur)
    return plan


def build_apply_steps(alarm_table: str, item_table: str) -> dict:
    """The statements that write one evaluation, each taking ONE array parameter so a caller can send them in as many requests as the data needs
    (BigQuery refuses a request body above ~10 MB). Run in order inside one transaction: dirty -> alarms (repeat per chunk) -> items (repeat per chunk)
    -> assert (@recon_id, @windows). The ASSERT aborts the transaction if it would leave two actionable alarms for one identity."""
    ins_cols = ", ".join(ALARM_COLS)
    ins_vals = ", ".join("S." + c for c in ALARM_COLS)
    item_cols = ", ".join(ITEM_COLS)
    item_vals = ", ".join("S." + c for c in ITEM_COLS)
    return {
        "dirty": f"""UPDATE `{alarm_table}` T SET state = 'DIRTY', dirty_at = S.dirty_at, replaced_by_alarm_id = S.replaced_by_alarm_id
FROM UNNEST(@dirty) S WHERE T.alarm_id = S.alarm_id AND T.state IN ('PENDING', 'OPEN', 'ACKNOWLEDGED');""",
        "alarms": f"""MERGE `{alarm_table}` T USING UNNEST(@alarms) S ON T.alarm_id = S.alarm_id
WHEN MATCHED AND T.state IN ('PENDING', 'OPEN', 'ACKNOWLEDGED') THEN UPDATE SET
  state = S.state, breach_runs = S.breach_runs, last_seen_at = S.last_seen_at, notified_at = S.notified_at
WHEN NOT MATCHED THEN INSERT ({ins_cols}) VALUES ({ins_vals});""",
        "items": f"""MERGE `{item_table}` T USING UNNEST(@items) S ON T.alarm_id = S.alarm_id AND T.measure = S.measure
WHEN NOT MATCHED THEN INSERT ({item_cols}) VALUES ({item_vals});""",
        "assert": f"""ASSERT (SELECT COUNT(*) FROM (
  SELECT 1 FROM `{alarm_table}` WHERE recon_id = @recon_id AND window_start IN UNNEST(@windows) AND dim_key_hash IS NOT NULL
    AND state IN ('PENDING', 'OPEN', 'ACKNOWLEDGED') GROUP BY window_start, dim_key_hash HAVING COUNT(*) > 1)) = 0
  AS 'more than one actionable alarm for one reconciliation / window / dimension key';""",
    }


def chunk_by_size(rows: list, cols: list, budget: int = REQUEST_BUDGET_BYTES, max_rows: int = ITEM_BATCH) -> list:
    """Splits rows into chunks whose estimated parameter payload stays under `budget` bytes (and under max_rows rows). A struct parameter repeats every
    field name for every row, so the size is estimated from the field names and the values, not from the row count. Never drops a row."""
    out, cur, size = [], [], 0
    for r in rows:
        n = sum(len(c) + 40 + len(str(r.get(c))) for c in cols)
        if cur and (size + n > budget or len(cur) >= max_rows):
            out.append(cur)
            cur, size = [], 0
        cur.append(r)
        size += n
    if cur:
        out.append(cur)
    return out


# ------------------------------------------------------------------ detail (record-level) SQL
DETAIL_STATUSES = ("MATCHED", "ONLY_IN_A", "ONLY_IN_B", "VALUE_DIFF", "DUPLICATE_KEY")
RESULT_COLS = ["request_id", "alarm_id", "recon_id", "window_start", "dim_key", "record_key", "status", "side", "a_record_id", "b_record_id",
               "a_file_id", "b_file_id", "a_values", "b_values", "diff_fields", "dup_count_a", "dup_count_b", "created_at"]


def detail_dimension_filter(d: dict, dims_filter: Optional[Dict[str, object]]) -> Tuple[Dict[str, str], dict, bool]:
    """Checks a dimension filter against the recon definition. Returns (params, expression per dimension, normalised?).
    A dimension that is not in the definition, or (aggregate sides) not written on the detail tables, is refused: a filter is never guessed."""
    dt = d["detail"]
    dims_filter = dims_filter or {}
    by_name = {x["name"]: x for x in d["dimensions"]}
    unknown = set(dims_filter) - set(by_name)
    if unknown:
        raise ValueError(f"unknown dimension(s) in filter: {sorted(unknown)}")
    # When the sides of the recon are aggregate tables, detail.dimensions holds the same dimensions written on the DETAIL tables, and the
    # filter normalises them exactly like the aggregation did (text, trimmed, empty -> UNKNOWN), so ROAMING_TYPE=1 selects the same records.
    detail_dims = {x["name"]: x for x in dt.get("dimensions") or []}
    norm = bool(detail_dims)
    if norm:
        missing = sorted(set(dims_filter) - set(detail_dims))
        if missing:
            raise ValueError(f"detail.dimensions does not define {missing}: the filter cannot be written on the detail tables")
    expr = {k: detail_dims.get(k, by_name[k]) for k in by_name}
    params = {f"dim_{k}": str(v) for k, v in dims_filter.items() if v is not None}
    return params, expr, norm


def _dims_filter_sql(which: str, dims_filter: dict, expr: dict, norm: bool) -> str:
    """` AND ...` predicates of a dimension filter on the detail table of one side (values are parameters @dim_<name>)."""
    filt = ""
    for k, v in dims_filter.items():
        e = expr[k][which]
        if v is None:
            filt += f" AND ({e}) IS NULL"
        elif norm:
            filt += f" AND IFNULL(NULLIF(TRIM(CAST(({e}) AS STRING)), ''), 'UNKNOWN') = @dim_{k}"
        else:
            filt += f" AND CAST({e} AS STRING) = @dim_{k}"
    return filt


def build_detail_diag_sql(d: dict, dims_filter: Optional[Dict[str, object]]) -> Tuple[str, Dict[str, str]]:
    """Why did a Detail Recon find nothing on a side? One cheap count per detail table: rows of the window (detail filters only) and rows of the window that also
    match the alarm's dimension values. Same predicates and the same partition limit as the real run. Params: @w_from @w_to and @dim_<name>."""
    dt = d["detail"]
    dims_filter = dims_filter or {}
    params, expr, norm = detail_dimension_filter(d, dims_filter)
    parts = []
    for which in "ab":
        table, where, wexpr = dt[f"table_{which}"], dt[f"where_{which}"], dt[f"window_expr_{which}"]
        pc = dt.get(f"partition_col_{which}")
        part = f" AND {pc} >= DATE(@w_from) AND {pc} <= DATE(@w_to)" if pc else ""
        filt = _dims_filter_sql(which, dims_filter, expr, norm)
        parts.append(f"SELECT '{which.upper()}' AS side, COUNT(*) AS in_window, COUNTIF(TRUE{filt}) AS in_scope FROM `{table}` "
                     f"WHERE ({where}) AND ({wexpr}) >= @w_from AND ({wexpr}) < @w_to{part}")
    return "\nUNION ALL\n".join(parts), params


def build_detail_run_sql(d: dict, dims_filter: Optional[Dict[str, object]], result_table: str) -> Tuple[str, Dict[str, str]]:
    """
    Returns (insert_sql, dim_params): ONE statement, ONE scan of each detail table, that writes the record-level result of a Detail Recon run.
    Records of ONE window (and one dimension slice) are matched on detail.key. Duplicates are found per side BEFORE matching: a key that occurs more than once
    on side A or on side B is DUPLICATE_KEY and every record of it (both sides) is written, one row per record, and takes no part in matching. All other
    keys give one row each: MATCHED, ONLY_IN_A, ONLY_IN_B or VALUE_DIFF (only detail.compare fields count; tol = allowed difference).
    Query parameters: @request_id @alarm_id @recon_id @alarm_dim_key @w_from @w_to and @dim_<name> for each non-NULL filter value.
    """
    dt = d["detail"]
    dims_filter = dims_filter or {}
    params, expr, norm = detail_dimension_filter(d, dims_filter)

    def side(which):
        key = ", ".join(f"{x[which]} AS {x['name']}" for x in dt["key"])
        cmp_ = "".join(f",\n    {c[which]} AS c_{c['name']}" for c in dt["compare"])
        rid = dt.get(f"record_id_{which}")
        rid_e = f"CAST(({rid}) AS STRING)" if rid else "CAST(NULL AS STRING)"
        flds = ", ".join(f"{x[which]} AS {x['name']}" for x in dt.get("record_fields") or [])
        rec_e = f"TO_JSON_STRING(STRUCT({flds}))" if flds else "CAST(NULL AS STRING)"
        file_e = f"CAST({dt['file_col_' + which]} AS STRING)"
        filt = _dims_filter_sql(which, dims_filter, expr, norm)
        table, where, wexpr = dt[f"table_{which}"], dt[f"where_{which}"], dt[f"window_expr_{which}"]
        pc = dt.get(f"partition_col_{which}")                        # a DATE partition column: only the partitions of the window are read
        part = f" AND {pc} >= DATE(@w_from) AND {pc} <= DATE(@w_to)" if pc else ""
        return f"""{which} AS (
  SELECT TO_JSON_STRING(STRUCT({key})) AS k, COUNT(*) AS n_rows, ANY_VALUE({file_e}) AS file_id, ANY_VALUE({rid_e}) AS rid, ANY_VALUE({rec_e}) AS rec{cmp_},
    IF(COUNT(*) > 1, ARRAY_AGG(STRUCT({rid_e} AS rid, {file_e} AS file_id, {rec_e} AS rec) ORDER BY {file_e}), NULL) AS dups
  FROM `{table}`
  WHERE ({where}) AND ({wexpr}) >= @w_from AND ({wexpr}) < @w_to{part}{filt}
  GROUP BY k
)"""

    diff_flags = ", ".join(f"IF(ABS(IFNULL(a.c_{c['name']}, 0) - IFNULL(b.c_{c['name']}, 0)) > {float(c.get('tol', 0))}, '{c['name']}', NULL)" for c in dt["compare"])
    diff_fields = f"ARRAY_TO_STRING([{diff_flags}], ',')" if dt["compare"] else "CAST('' AS STRING)"
    names = [c["name"] for c in dt["compare"]]
    a_vals = "TO_JSON_STRING(STRUCT(" + ", ".join(f"a.c_{n} AS {n}" for n in names) + "))" if names else "CAST(NULL AS STRING)"
    b_vals = "TO_JSON_STRING(STRUCT(" + ", ".join(f"b.c_{n} AS {n}" for n in names) + "))" if names else "CAST(NULL AS STRING)"
    rec_t = "ARRAY<STRUCT<rid STRING, file_id STRING, rec STRING>>"
    cols = ", ".join(RESULT_COLS)
    head = "@request_id, @alarm_id, @recon_id, @w_from, @alarm_dim_key, k"

    def dup_branch(w):
        other = "b" if w == "a" else "a"
        ids = ("r.rid, CAST(NULL AS STRING), r.file_id, CAST(NULL AS STRING), r.rec, CAST(NULL AS STRING)" if w == "a"
               else "CAST(NULL AS STRING), r.rid, CAST(NULL AS STRING), r.file_id, CAST(NULL AS STRING), r.rec")
        return f"""SELECT {head}, 'DUPLICATE_KEY', '{w.upper()}', {ids}, CAST(NULL AS STRING), IFNULL(a_n, 0), IFNULL(b_n, 0), CURRENT_TIMESTAMP()
FROM j, UNNEST(CASE WHEN {w}_n > 1 THEN {w}_dups WHEN {w}_n = 1 THEN [STRUCT({w}_rid AS rid, {w}_file AS file_id, {w}_rec AS rec)] ELSE {rec_t}[] END) r
WHERE is_dup"""

    sql = f"""INSERT INTO `{result_table}` ({cols})
WITH
  {side('a')},
  {side('b')},
  j AS (
    SELECT COALESCE(a.k, b.k) AS k, a.n_rows AS a_n, b.n_rows AS b_n, a.file_id AS a_file, b.file_id AS b_file, a.rid AS a_rid, b.rid AS b_rid,
      a.rec AS a_rec, b.rec AS b_rec, a.dups AS a_dups, b.dups AS b_dups,
      (IFNULL(a.n_rows, 0) > 1 OR IFNULL(b.n_rows, 0) > 1) AS is_dup,
      IF(a.k IS NOT NULL AND b.k IS NOT NULL, {diff_fields}, CAST('' AS STRING)) AS diff_fields,
      {a_vals} AS a_values, {b_vals} AS b_values
    FROM a FULL OUTER JOIN b ON a.k = b.k
  )
SELECT {head},
  CASE WHEN a_n IS NULL THEN 'ONLY_IN_B' WHEN b_n IS NULL THEN 'ONLY_IN_A' WHEN diff_fields != '' THEN 'VALUE_DIFF' ELSE 'MATCHED' END,
  CASE WHEN a_n IS NULL THEN 'B' WHEN b_n IS NULL THEN 'A' ELSE 'BOTH' END,
  a_rid, b_rid, a_file, b_file, a_values, b_values, diff_fields, IFNULL(a_n, 0), IFNULL(b_n, 0), CURRENT_TIMESTAMP()
FROM j WHERE NOT is_dup
UNION ALL
{dup_branch('a')}
UNION ALL
{dup_branch('b')}"""
    return sql, params


def validate_detail_scope(d: dict, sql: str) -> List[str]:
    """The cost guard only helps if the query is bounded: every detail scan must carry the window predicate (and the partition predicate when
    partition_col is configured). Raises ValueError if one is missing; returns warnings (e.g. no partition column configured)."""
    dt, warnings = d["detail"], []
    try:                                                              # each side is checked in its OWN part of the query: the text of one side must not vouch for the other
        seg = {"a": sql[sql.index("  a AS ("):sql.index("  b AS (")], "b": sql[sql.index("  b AS ("):sql.index("  j AS (")]}
    except ValueError:
        raise ValueError("detail query has an unexpected shape: refused")
    for w in "ab":
        wexpr = dt[f"window_expr_{w}"]
        if f"FROM `{dt['table_' + w]}`" not in seg[w]:
            raise ValueError(f"detail query for side {w.upper()} does not read its detail table: refused")
        if f"({wexpr}) >= @w_from AND ({wexpr}) < @w_to" not in seg[w]:
            raise ValueError(f"detail query for side {w.upper()} does not filter on the window: refused")
        pc = dt.get(f"partition_col_{w}")
        if pc:
            if f"{pc} >= DATE(@w_from) AND {pc} <= DATE(@w_to)" not in seg[w]:
                raise ValueError(f"detail query for side {w.upper()} does not filter on partition column {pc}: refused")
        elif dt.get("require_partition_filter"):
            raise ValueError(f"detail.partition_col_{w} is required (require_partition_filter is set)")
        else:
            warnings.append(f"no partition_col_{w} configured: the whole table is scanned for side {w.upper()} (the scan limit still applies)")
    return warnings


def build_detail_summary_sql(result_table: str) -> str:
    """Counts of one run from its stored result (reads only that run: clustered by request_id, partition bounded by @since)."""
    return f"""SELECT status, COUNT(*) AS records, COUNT(DISTINCT record_key) AS keys,
  COUNTIF(side IN ('BOTH', 'A')) AS a_records, COUNTIF(side IN ('BOTH', 'B')) AS b_records
FROM `{result_table}` WHERE request_id = @request_id AND alarm_id = @alarm_id AND created_at >= @since GROUP BY status"""


def utcnow() -> datetime:
    return datetime.now(timezone.utc)
