"""
alarm_dash.py - the Alarm Dashboard: ONE reusable implementation, configured per reconciliation (docs/ALARM_DASHBOARD.md).

  GET /alarm-dashboards                  alarm_dash_index   one tile per reconciliation
  GET /alarm-dashboards/<recon_id>       alarm_dash_view    summaries, charts, drill-down and the alarm table of ONE reconciliation, from recon_alarm / recon_alarm_item

Nothing here names a source system, a dimension or a measure. Titles, labels, page size, default sort and the drill-down sequence come from `dashboard.alarms` of the
reconciliation definition (recon_logic._validate_alarm_dash fills and validates it); dimensions and measures come from the definition itself.

THE RULE FOR WHAT IS COUNTED: every query, chart, tile and the table read alarms of the states PENDING, OPEN, ACKNOWLEDGED, SUPPRESSED and RESOLVED. **DIRTY alarms are never read**
(a DIRTY alarm was replaced by a newer evaluation of the same key; it is history, not an operational alarm). Nothing else is excluded silently: the `state` filter narrows the
view visibly (all-but-dirty / active / one state) and "Active alarms" (PENDING + OPEN + ACKNOWLEDGED) is a named tile next to the total. `build_*` refuse a state list that contains DIRTY.

Rules (all server-side):
  * the page needs module Alarms (View) - the same module that opens the alarm list; Run Detail Recon / See Results are the R3 routes with their own backend RBAC.
  * the time context (date_from, date_to, hour) is validated by recon_dash.parse_range (reused, not re-implemented); everything else comes from the URL and is checked against the
    definition / a whitelist before it reaches SQL: state, type, priority, measure, alarm-id search, sort, direction, page, distribution dimension.
  * the drill-down FIELD of a level is never read from the browser: it is the level of the configured sequence that the path length selects. The browser sends only VALUES (`dd`, once per
    level already chosen); their number is bounded by the sequence, each value is checked for shape and then verified to exist in the real alarm data of this reconciliation and
    context (one COUNT query), otherwise the whole path is dropped with a message. A drill-down never leaves the reconciliation or the time context.
  * identifiers in SQL (dimension names for JSON_VALUE) come only from the validated definition (and are re-checked); every value is a query parameter; the table, the sort columns and the
    state list are constants / whitelists. The runner is dash_exec.BigQueryRunner: byte cap, timeout, concurrency limit, labels, CMEK, safe error messages.
"""
import logging
import re
from datetime import datetime, timezone
from typing import List, Optional

from flask import abort, g, render_template, request, url_for
from markupsafe import Markup, escape

import dash_catalog as cat
import rbac
import recon_logic as rl
from charts import PALETTE, _nice_ticks, _xlabel, fmt
from dash_exec import QueryError
from detail_routes import _dims
from prism_settings import my_ctl_dataset, my_project
from recon_dash import RECON_ID, WINDOW_FMT, ReconQuery as AlarmQuery, hour_token, parse_range

log = logging.getLogger("prism.alarm_dash")

SHOWN_STATES = ("PENDING", "OPEN", "ACKNOWLEDGED", "SUPPRESSED", "RESOLVED")      # every state except DIRTY
ACTIVE_STATES = tuple(rl.ACTIVE)                                                    # PENDING, OPEN, ACKNOWLEDGED
STATE_CHOICES = {"all": SHOWN_STATES, "active": ACTIVE_STATES, **{s: (s,) for s in SHOWN_STATES}}
NULL_TEXT = "(null)"                                                                # how a missing dimension value is shown, filtered and drilled
WINDOW = rl.ALARM_WINDOW_LEVEL
SORT_SQL = {"created": "first_raised_at", "window": "window_start", "priority": "priority", "state": "state", "type": "alarm_type", "name": "alarm_name",
            "alarm_id": "alarm_id", "severity": "CASE severity WHEN 'HIGH' THEN 3 WHEN 'MEDIUM' THEN 2 WHEN 'LOW' THEN 1 END"}
SEARCH_RE = re.compile(r"^[A-Za-z0-9._:-]{1,60}$")
MAX_VALUE_LEN = 200
MAX_POINTS = 400
GROUP_LIMIT = 50
ACTIVE_SQL = "('" + "', '".join(ACTIVE_STATES) + "')"
TABLE_COLS = ["alarm_id", "recon_id", "alarm_name", "alarm_type", "priority", "severity", "driving_measure", "window_start", "dim_key", "dim_values", "state", "first_raised_at"]


def items_table() -> str:
    return f"{my_project}.{my_ctl_dataset}.recon_alarm_item"


# ============================================================================== queries
def _scope(d: dict, ctx: dict, flt: dict, path: list):
    """WHERE clause + parameters of one view: reconciliation, time context, states (never DIRTY), filters, drill-down path. Everything validated again here."""
    states = tuple(flt["states"])
    if not states or rl.DIRTY in states or not set(states) <= set(SHOWN_STATES):
        raise ValueError("DIRTY alarms are not part of the operational view")
    lo, hi = (ctx["hour"], rl.window_end(ctx["hour"], d["grain"])) if ctx.get("hour") else (ctx["from_ts"], ctx["to_ts"])
    where = ["recon_id = @recon_id", "window_start >= @from_ts", "window_start < @to_ts", "state IN UNNEST(@states)"]
    params = [("recon_id", "STRING", d["recon_id"]), ("from_ts", "TIMESTAMP", lo), ("to_ts", "TIMESTAMP", hi), ("states", "ARRAY<STRING>", list(states))]
    if flt.get("atype"):
        if flt["atype"] not in rl.ALARM_TYPES:
            raise ValueError("unknown alarm type")
        where.append("alarm_type = @atype"); params.append(("atype", "STRING", flt["atype"]))
    if flt.get("priority") is not None:
        if flt["priority"] not in {m["priority"] for m in d["measures"]}:
            raise ValueError("unknown priority")
        where.append("priority = @priority"); params.append(("priority", "INT64", int(flt["priority"])))
    if flt.get("measure"):
        if flt["measure"] not in {m["name"] for m in d["measures"]}:
            raise ValueError("unknown measure")
        where.append("driving_measure = @measure"); params.append(("measure", "STRING", flt["measure"]))
    if flt.get("q"):
        if not SEARCH_RE.match(flt["q"]):
            raise ValueError("bad alarm id search")
        where.append("STRPOS(alarm_id, @q) > 0"); params.append(("q", "STRING", flt["q"]))
    names = {x["name"] for x in d["dimensions"]}
    for i, (name, val) in enumerate(path):
        if name not in names or not rl.IDENT.match(name) or not isinstance(val, str) or not 0 < len(val) <= MAX_VALUE_LEN:
            raise ValueError("drill-down level is not a dimension of this reconciliation")
        where.append(f"IFNULL(JSON_VALUE(dim_key, '$.{name}'), '{NULL_TEXT}') = @p{i}"); params.append((f"p{i}", "STRING", val))
    spec = {"recon_id": d["recon_id"], "from_ts": lo, "to_ts": hi, "states": states, "atype": flt.get("atype"), "priority": flt.get("priority"),
            "measure": flt.get("measure"), "q": flt.get("q"), "path": [tuple(p) for p in path]}
    return " AND ".join(where), params, spec


def _alarms() -> str:
    return cat.table_ref("recon_alarms")


def build_summary_query(d, ctx, flt, path) -> AlarmQuery:
    where, params, spec = _scope(d, ctx, flt, path)
    sql = f"""SELECT state, IFNULL(alarm_type, '(none)') AS atype, priority, COUNT(*) AS n
FROM `{_alarms()}`
WHERE {where}
GROUP BY state, atype, priority"""
    return AlarmQuery(sql, params, [{"alias": a} for a in ("state", "atype", "priority", "n")], {**spec, "kind": "alarm_summary"})


def build_time_query(d, ctx, flt, path) -> AlarmQuery:
    where, params, spec = _scope(d, ctx, flt, path)
    sql = f"""SELECT window_start, COUNT(*) AS n, COUNTIF(state IN {ACTIVE_SQL}) AS active_n
FROM `{_alarms()}`
WHERE {where}
GROUP BY window_start ORDER BY window_start"""
    return AlarmQuery(sql, params, [{"alias": a} for a in ("window_start", "n", "active_n")], {**spec, "kind": "alarm_time"})


def build_group_query(d, ctx, flt, path, field: str, limit: int = GROUP_LIMIT) -> AlarmQuery:
    """Alarms per value of ONE field: the time window (field == 'window') or one dimension of the definition. Used for the drill-down level and the distribution chart."""
    where, params, spec = _scope(d, ctx, flt, path)
    if field == WINDOW:
        expr, order = "window_start", "n DESC, v DESC"
    else:
        if field not in {x["name"] for x in d["dimensions"]} or not rl.IDENT.match(field):
            raise ValueError("unknown dimension")
        expr, order = f"IFNULL(JSON_VALUE(dim_key, '$.{field}'), '{NULL_TEXT}')", "n DESC, v"
    if not 1 <= int(limit) <= 100:
        raise ValueError("bad limit")
    sql = f"""SELECT {expr} AS v, COUNT(*) AS n, COUNTIF(state IN {ACTIVE_SQL}) AS active_n, MIN(priority) AS top_priority
FROM `{_alarms()}`
WHERE {where}
GROUP BY v ORDER BY {order} LIMIT @limit"""
    return AlarmQuery(sql, params + [("limit", "INT64", int(limit))], [{"alias": a} for a in ("v", "n", "active_n", "top_priority")],
                      {**spec, "kind": "alarm_group", "field": field, "limit": int(limit)})


def build_measure_query(d, ctx, flt, path) -> AlarmQuery:
    """Measure-level breach information from the alarm items of exactly the alarms the other panels show (same scope, DIRTY excluded)."""
    where, params, spec = _scope(d, ctx, flt, path)
    sql = f"""WITH a AS (
  SELECT alarm_id FROM `{_alarms()}` WHERE {where}
)
SELECT i.measure AS measure_name, ANY_VALUE(i.measure_label) AS measure_label, ANY_VALUE(i.priority) AS measure_priority,
  COUNTIF(i.item_status = 'BREACHED') AS breached_n, COUNTIF(i.item_status = 'OK') AS ok_n,
  MAX(IF(i.item_status = 'BREACHED', i.deviation_pct, NULL)) AS max_dev_pct,
  AVG(IF(i.item_status = 'BREACHED', i.deviation_pct, NULL)) AS avg_dev_pct,
  SUM(IF(i.item_status = 'BREACHED', ABS(i.diff), NULL)) AS abs_diff_sum
FROM `{items_table()}` AS i JOIN a ON a.alarm_id = i.alarm_id
WHERE i.recon_id = @recon_id AND i.window_start >= @from_ts AND i.window_start < @to_ts
GROUP BY measure_name ORDER BY measure_priority, measure_name"""
    return AlarmQuery(sql, params, [{"alias": a} for a in ("measure_name", "measure_label", "measure_priority", "breached_n", "ok_n", "max_dev_pct", "avg_dev_pct", "abs_diff_sum")],
                      {**spec, "kind": "alarm_measures"})


def build_table_query(d, ctx, flt, path, sort_key: str, sort_dir: str, page: int, size: int) -> AlarmQuery:
    if sort_key not in SORT_SQL or sort_dir not in ("asc", "desc") or page < 1 or not 1 <= size <= 200:
        raise ValueError("sort or page is not allowed")
    where, params, spec = _scope(d, ctx, flt, path)
    sql = f"""SELECT {", ".join(TABLE_COLS)}, COUNT(*) OVER () AS total_rows
FROM `{_alarms()}`
WHERE {where}
ORDER BY {SORT_SQL[sort_key]} {sort_dir.upper()} NULLS LAST, window_start DESC, alarm_id
LIMIT @limit OFFSET @offset"""
    return AlarmQuery(sql, params + [("limit", "INT64", size), ("offset", "INT64", (page - 1) * size)],
                      [{"alias": a} for a in TABLE_COLS + ["total_rows"]],
                      {**spec, "kind": "alarm_table", "sort": sort_key, "dir": sort_dir, "limit": size, "offset": (page - 1) * size})


def build_exists_query(d, ctx, path) -> AlarmQuery:
    """Does at least one non-DIRTY alarm of this reconciliation and time context have ALL the drill-down values? (Validates a path against the real data.)"""
    where, params, spec = _scope(d, ctx, {"states": SHOWN_STATES}, path)
    sql = f"SELECT COUNT(*) AS n FROM `{_alarms()}` WHERE {where}"
    return AlarmQuery(sql, params, [{"alias": "n"}], {**spec, "kind": "alarm_exists"})


# ============================================================================== request -> validated view
def _plain_text(v: str) -> bool:
    return isinstance(v, str) and 0 < len(v) <= MAX_VALUE_LEN and v.isprintable()


def parse_view(d: dict, args) -> dict:
    """Everything the page needs from the URL, validated. Never raises on user input: a bad value is ignored and reported in `problems`."""
    cfg = d["dashboard"]["alarms"]
    ctx, problems = parse_range(d, args)                                   # date_from / date_to / hour: ONE validator for both dashboards
    arg = args.get

    state = (arg("state") or "").strip() or cfg["default_view"]
    if state == rl.DIRTY:
        problems.append("the state filter was ignored: DIRTY alarms are replaced alarms (history) and are not shown on this dashboard")
        state = cfg["default_view"]
    elif state not in STATE_CHOICES:
        problems.append("the state filter was ignored: unknown state")
        state = cfg["default_view"]
    flt = {"state": state, "states": STATE_CHOICES[state], "atype": None, "priority": None, "measure": None, "q": None}

    t = (arg("type") or "").strip()
    if t:
        if t in rl.ALARM_TYPES:
            flt["atype"] = t
        else:
            problems.append("the type filter was ignored: unknown alarm type")
    p = (arg("priority") or "").strip()
    if p:
        prios = {m["priority"] for m in d["measures"]}
        if p.isdigit() and int(p) in prios:
            flt["priority"] = int(p)
        else:
            problems.append("the priority filter was ignored: it is not a priority of this reconciliation")
    m = (arg("measure") or "").strip()
    if m:
        if m in {x["name"] for x in d["measures"]}:
            flt["measure"] = m
        else:
            problems.append("the measure filter was ignored: it is not a measure of this reconciliation")
    q = (arg("q") or "").strip()
    if q:
        if SEARCH_RE.match(q):
            flt["q"] = q
        else:
            problems.append("the alarm id search was ignored: use letters, digits and . _ : - (up to 60 characters)")

    sort_key, sort_dir = (arg("sort") or cfg["sort"]["by"]), (arg("dir") or cfg["sort"]["dir"])
    if sort_key not in SORT_SQL or sort_dir not in ("asc", "desc"):
        problems.append("the sort was ignored")
        sort_key, sort_dir = cfg["sort"]["by"], cfg["sort"]["dir"]
    try:
        page = max(1, min(int(arg("page") or 1), 100000))
    except ValueError:
        problems.append("the page number was ignored")
        page = 1
    dim = (arg("dim") or "").strip() or cfg["distribution_dimensions"][0]
    if dim not in cfg["distribution_dimensions"]:
        problems.append("the distribution dimension was ignored: it is not configured for this dashboard")
        dim = cfg["distribution_dimensions"][0]

    seq = list(cfg["drilldown"])
    window_first = bool(seq) and seq[0] == WINDOW
    dim_levels = [x for x in seq if x != WINDOW]
    raw_path = args.getlist("dd")
    allowed = 0 if (window_first and not ctx["hour"]) else len(dim_levels)        # a time-first sequence needs the time level chosen before the dimensions
    path_values: List[str] = []
    if raw_path:
        if len(raw_path) > allowed or not all(_plain_text(v) for v in raw_path):
            problems.append("the drill-down selection was ignored: it does not fit this dashboard's drill-down sequence")
        else:
            path_values = list(raw_path)
    return {"ctx": ctx, "problems": problems, "flt": flt, "sort": (sort_key, sort_dir), "page": page, "dim": dim, "seq": seq, "window_first": window_first,
            "dim_levels": dim_levels, "path_values": path_values}


# ============================================================================== charts (server-side; every bar is a link)
def hbars(rows: List[dict], total: Optional[int] = None) -> Markup:
    """Horizontal bar list. rows: [{label, n, href|None, note}]. Widths are relative to the largest value."""
    if not rows:
        return Markup("")
    top = max(r["n"] for r in rows) or 1
    out = ['<ul class="hb">']
    for r in rows:
        w = max(2, round(r["n"] / top * 100)) if r["n"] else 0
        label = escape(r["label"])
        head = Markup(f'<a href="{escape(r["href"])}">{label}</a>') if r.get("href") else Markup(f"<span>{label}</span>")
        note = f' <span class="hint">{escape(r["note"])}</span>' if r.get("note") else ""
        out.append(f'<li><span class="hl">{head}{Markup(note)}</span><span class="hv"><i style="width:{w}%"></i></span><b>{escape(fmt(r["n"], "int"))}</b></li>')
    out.append("</ul>")
    return Markup("".join(out))


def time_chart_svg(points: List[dict], grain: str, selected: Optional[datetime], href) -> Optional[Markup]:
    """points: [{ts, n, active}]. Stacked bars (active at the bottom, other states above). Every bar links to its window (selects the hour)."""
    if not points:
        return None
    gran = {"HOUR": "hour", "DAY": "day", "WEEK": "week", "MONTH": "month"}[grain]
    ML, MR, MT, MB, H, GW = 46, 14, 30, 54, 260, 30
    n = len(points)
    W = max(640, ML + MR + n * GW)
    pw, ph = W - ML - MR, H - MT - MB
    hi = max(max(p["n"] for p in points), 1)
    ticks = [t for t in _nice_ticks(0, hi) if float(t) == int(t)] or [0, hi]
    top = max(ticks[-1], hi)
    y = lambda v: MT + ph - v / top * ph                                 # noqa: E731
    step = max(1, -(-n // max(1, pw // 78)))
    c_act, c_oth = PALETTE[0], PALETTE[6]
    parts = []
    for t in ticks:
        parts.append(f'<line x1="{ML}" x2="{W - MR}" y1="{y(t):.1f}" y2="{y(t):.1f}" stroke="#e4e4e4"/>'
                     f'<text x="{ML - 6}" y="{y(t) + 4:.1f}" text-anchor="end" font-size="11" fill="#7e7e7e">{int(t)}</text>')
    parts.append(f'<rect x="{ML}" y="8" width="11" height="11" fill="{c_act}"/><text x="{ML + 16}" y="18" font-size="12" fill="#25282b">Active (pending, open, acknowledged)</text>'
                 f'<rect x="{ML + 250}" y="8" width="11" height="11" fill="{c_oth}"/><text x="{ML + 266}" y="18" font-size="12" fill="#25282b">Suppressed or resolved</text>')
    for i, p in enumerate(points):
        x0 = ML + i * GW
        sel = selected is not None and p["ts"] == selected
        tip = f'{_xlabel(p["ts"].isoformat(), gran)}: {p["n"]} alarm(s), {p["active"]} active'
        act_h, tot_h = p["active"] / top * ph, p["n"] / top * ph
        bars = (f'<rect x="{x0 + 5}" y="{MT + ph - tot_h:.1f}" width="{GW - 10}" height="{max(tot_h - act_h, 0):.1f}" fill="{c_oth}"/>'
                f'<rect x="{x0 + 5}" y="{MT + ph - act_h:.1f}" width="{GW - 10}" height="{max(act_h, 0):.1f}" fill="{c_act}"/>')
        parts.append(f'<a href="{escape(href(p["ts"]))}" class="rd-hit{" sel" if sel else ""}" aria-label="{escape(tip)}"><title>{escape(tip)}</title>'
                     f'<rect x="{x0 + 1}" y="{MT}" width="{GW - 2}" height="{ph}" fill="{"#e1eff1" if sel else "transparent"}"/>{bars}</a>')
        if i % step == 0 or sel:
            bold = ' font-weight="700"' if sel else ""
            parts.append(f'<text x="{x0 + GW / 2:.1f}" y="{H - MB + 16}" text-anchor="middle" font-size="11" fill="#25282b"'
                         f'{bold}>{escape(_xlabel(p["ts"].isoformat(), gran))}</text>')
    parts.append(f'<line x1="{ML}" x2="{W - MR}" y1="{y(0):.1f}" y2="{y(0):.1f}" stroke="#7e7e7e"/>')
    svg = (f'<svg class="rd-chart" viewBox="0 0 {W} {H}" width="{W}" height="{H}" role="img" aria-label="Alarms per {gran}" xmlns="http://www.w3.org/2000/svg">')
    return Markup(svg + "".join(parts) + "</svg>")


def _ts(v) -> datetime:
    return v if isinstance(v, datetime) else datetime.fromisoformat(str(v))


def _humanize(text: str) -> str:
    return str(text).replace("_", " ").capitalize()


# ============================================================================== routes
def register(app, runner, defs_loader, need, audit, detail=None):
    """runner: dash_exec.BigQueryRunner (or the demo runner). defs_loader: () -> {recon_id: validated definition}. detail: detail_recon.DetailRecon or None (then no buttons)."""

    def definition(recon_id):
        if not RECON_ID.match(recon_id or ""):
            abort(404)
        d = defs_loader().get(recon_id)
        if not d:
            abort(404)
        return d

    def attempt(what, recon_id, fn):
        """Runs one panel's query; a failure shows in THAT panel only. Returns (value, error text)."""
        try:
            return fn(), None
        except QueryError as e:
            return None, str(e)
        except Exception:
            log.exception("alarm dashboard %s failed (%s)", what, recon_id)
            return None, f"The {what} could not be loaded. The problem has been logged."

    @app.get("/alarm-dashboards")
    @need("alarms")
    def alarm_dash_index():
        items = [{"id": rid, "title": d["dashboard"]["alarms"]["labels"]["title"], "a": d["dashboard"]["labels"]["a"], "b": d["dashboard"]["labels"]["b"],
                  "grain": d["grain"], "enabled": d.get("enabled", True)} for rid, d in sorted(defs_loader().items())]
        return render_template("alarm_dash_index.html", items=items)

    @app.get("/alarm-dashboards/<recon_id>")
    @need("alarms")
    def alarm_dash_view(recon_id):
        d = definition(recon_id)
        cfg_all = d["dashboard"]
        cfg = cfg_all["alarms"]
        v = parse_view(d, request.args)
        ctx, flt, problems = v["ctx"], v["flt"], v["problems"]
        sort_key, sort_dir = v["sort"]
        page, size, dim_levels, window_first = v["page"], cfg["page_size"], v["dim_levels"], v["window_first"]
        labels = cfg["labels"]["dimensions"]
        path_values = v["path_values"]

        # ---- verify the drill-down path against the real data (one COUNT), otherwise drop it
        if path_values:
            path = list(zip(dim_levels, path_values))
            found, err = attempt("drill-down check", recon_id, lambda: int(runner.run(build_exists_query(d, ctx, path)).rows[0]["n"]))
            if err or not found:
                if not err:
                    audit("ALARM_DASH_REJECTED", g.user["username"], f"recon={recon_id} drill-down path not found in the alarm data: {[x[:40] for x in path_values][:8]}")
                problems.append("the drill-down selection was ignored: " + (err or "no alarm of this reconciliation and time context has these values"))
                path_values = []
        path = list(zip(dim_levels, path_values))
        depth = len(path)

        base = {"date_from": ctx["date_from"].isoformat(), "date_to": ctx["date_to"].isoformat()}

        def params(**over):
            q = {**base, "hour": hour_token(ctx["hour"]) if ctx["hour"] else None, "state": flt["state"] if flt["state"] != cfg["default_view"] else None, "type": flt["atype"],
                 "priority": flt["priority"], "measure": flt["measure"], "q": flt["q"], "dim": v["dim"] if v["dim"] != cfg["distribution_dimensions"][0] else None,
                 "dd": list(path_values) or None, "sort": sort_key if (sort_key, sort_dir) != (cfg["sort"]["by"], cfg["sort"]["dir"]) else None,
                 "dir": sort_dir if (sort_key, sort_dir) != (cfg["sort"]["by"], cfg["sort"]["dir"]) else None, "page": None, **over}
            return {k: x for k, x in q.items() if x is not None}

        def link(**over):
            return url_for("alarm_dash_view", recon_id=recon_id, **params(**over))

        def hidden(*drop):
            """The current parameters as hidden form fields (a form that changes one setting keeps the rest)."""
            out = []
            for k, x in params().items():
                if k not in drop and k != "page":
                    out += [(k, y) for y in (x if isinstance(x, list) else [x])]
            return out

        # ---- panels (each query isolated: one failing panel does not take the page down)
        summary, summary_err = attempt("summary", recon_id, lambda: runner.run(build_summary_query(d, ctx, flt, path)).rows)
        timeline, time_err = attempt("alarm count over time", recon_id, lambda: runner.run(build_time_query(d, ctx, flt, path)).rows)
        dist, dist_err = attempt("dimension distribution", recon_id, lambda: runner.run(build_group_query(d, ctx, flt, path, v["dim"], cfg["top_n"])).rows)
        measures, measure_err = attempt("measure breach information", recon_id, lambda: runner.run(build_measure_query(d, ctx, flt, path)).rows)
        table_res, table_err = attempt("alarm table", recon_id,
                                       lambda: runner.run(build_table_query(d, ctx, flt, path, sort_key, sort_dir, page, size)).rows)

        # ---- summary tiles and distributions
        prio_label = {m["priority"]: f'P{m["priority"]} · {cfg_all["labels"]["measures"][m["name"]]}' for m in d["measures"]}
        tiles, by_type, by_prio = None, [], []
        if summary is not None:
            tot = {s: 0 for s in SHOWN_STATES}
            t_cnt, p_cnt = {}, {}
            for r in summary:
                n = int(r["n"])
                tot[r["state"]] = tot.get(r["state"], 0) + n
                t_cnt[r["atype"]] = t_cnt.get(r["atype"], 0) + n
                p_cnt[r["priority"]] = p_cnt.get(r["priority"], 0) + n
            all_n = sum(tot.values())
            tiles = {"total": all_n, "active": sum(tot[s] for s in ACTIVE_STATES), "by_state": tot}
            by_type = [{"label": _humanize(k), "n": n, "href": link(type=k, page=None) if k in rl.ALARM_TYPES else None}
                       for k, n in sorted(t_cnt.items(), key=lambda kv: (-kv[1], kv[0]))]
            by_prio = [{"label": prio_label.get(k, "(none)"), "n": n, "href": link(priority=k, page=None) if k in prio_label else None}
                       for k, n in sorted(p_cnt.items(), key=lambda kv: (kv[0] is None, kv[0] if kv[0] is not None else 0))]
        chart = None
        if timeline is not None:
            if len(timeline) > MAX_POINTS:
                time_err = f"The range has {len(timeline)} windows with alarms; the chart shows at most {MAX_POINTS}. Choose a shorter date range."
            else:
                pts = [{"ts": _ts(r["window_start"]), "n": int(r["n"]), "active": int(r["active_n"])} for r in timeline]
                chart = time_chart_svg(pts, d["grain"], ctx["hour"], lambda ts: link(hour=hour_token(ts), dd=None, page=None))

        def group_rows(rows, field, drill):
            out = []
            for r in rows:
                if field == WINDOW:
                    ts = _ts(r["v"])
                    label, href = ts.astimezone(timezone.utc).strftime(WINDOW_FMT[d["grain"]]), link(hour=hour_token(ts), dd=None, page=None)
                else:
                    label = str(r["v"])
                    href = link(dd=list(path_values) + [label], page=None) if drill and len(label) <= MAX_VALUE_LEN else None
                note = f'{int(r["active_n"])} active' + (f', top {prio_label.get(r["top_priority"], "priority")}' if r.get("top_priority") is not None else "")
                out.append({"label": label, "n": int(r["n"]), "href": href, "note": note})
            return out

        dist_rows = group_rows(dist or [], v["dim"], False)

        # ---- drill-down panel
        drill = None
        if v["seq"]:
            at_window = window_first and not ctx["hour"]
            field = WINDOW if at_window else (dim_levels[depth] if depth < len(dim_levels) else None)
            crumbs = []
            if window_first:
                crumbs.append({"label": f'{cfg_all["time_label"]}: {ctx["hour"].astimezone(timezone.utc).strftime(WINDOW_FMT[d["grain"]])}' if ctx["hour"]
                               else f'All {cfg_all["time_label"].lower()}s', "href": link(hour=None, dd=None, page=None) if ctx["hour"] else None})
            for j, (name, val) in enumerate(path):
                crumbs.append({"label": f"{labels[name]}: {val}", "href": link(dd=path_values[:j + 1] or None, page=None) if j < depth - 1 else None})
            drill_rows, drill_err = [], None
            if field is not None:
                res, drill_err = attempt("drill-down", recon_id, lambda: runner.run(build_group_query(d, ctx, flt, path, field)).rows)
                drill_rows = group_rows(res or [], field, True)
            back = None
            if depth:
                back = link(dd=path_values[:-1] or None, page=None)
            elif window_first and ctx["hour"]:
                back = link(hour=None, dd=None, page=None)
            drill = {"field_label": cfg_all["time_label"] if field == WINDOW else (labels[field] if field else None), "rows": drill_rows, "error": drill_err, "crumbs": crumbs,
                     "back": back, "reset": (link(hour=None, dd=None, page=None) if window_first else link(dd=None, page=None)) if (depth or (window_first and ctx["hour"])) else None,
                     "complete": field is None, "depth": depth, "levels": len(v["seq"]), "level": (v["seq"].index(field) + 1) if field is not None else len(v["seq"]), "bars": hbars(drill_rows) if drill_rows else None}

        # ---- measure breach rows
        meas_rows = None
        if measures is not None:
            meas_rows = [{"name": r["measure_name"], "label": r["measure_label"] or cfg_all["labels"]["measures"].get(r["measure_name"], r["measure_name"]),
                          "priority": r["measure_priority"], "breached": int(r["breached_n"] or 0), "ok": int(r["ok_n"] or 0), "max": r["max_dev_pct"], "avg": r["avg_dev_pct"],
                          "sum": r["abs_diff_sum"]} for r in measures]

        # ---- alarm table
        rows, total = [], 0
        if table_res is not None:
            has_detail = detail is not None and bool(d.get("detail"))
            latest, latest_err = {}, None
            if has_detail and table_res:
                latest, latest_err = attempt("detail run status", recon_id, lambda: detail.latest_runs([r["alarm_id"] for r in table_res]))
                latest = latest or {}
            for r in table_res:
                total = int(r.get("total_rows") or 0)
                ts = _ts(r["window_start"])
                rows.append({"alarm_id": r["alarm_id"], "recon_id": r["recon_id"], "name": r["alarm_name"] or "Alarm", "type": r["alarm_type"], "priority": r["priority"],
                             "prio_label": prio_label.get(r["priority"]), "severity": r["severity"], "window": ts.astimezone(timezone.utc).strftime(WINDOW_FMT[d["grain"]]),
                             "hour_tok": hour_token(ts), "dims": _dims(r), "state": r["state"],
                             "created": _ts(r["first_raised_at"]).astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S") if r.get("first_raised_at") else "—",
                             "latest": latest.get(r["alarm_id"]), "actions": has_detail})
        pages = max(1, -(-total // size))
        sort_link = lambda key: link(sort=key, dir=("asc" if (sort_key == key and sort_dir == "desc") else "desc"), page=None)      # noqa: E731
        prios = sorted({m["priority"] for m in d["measures"]})
        back_to_recon = None
        if rbac.allowed(g.perms, "recon_dash") and rbac.allowed(g.perms, "data_recon"):
            back_to_recon = url_for("recon_dash_view", recon_id=recon_id, date_from=base["date_from"], date_to=base["date_to"], hour=hour_token(ctx["hour"]) if ctx["hour"] else None)
        hour_label = ctx["hour"].astimezone(timezone.utc).strftime(WINDOW_FMT[d["grain"]]) if ctx["hour"] else None
        filtered = any([flt["atype"], flt["priority"] is not None, flt["measure"], flt["q"], flt["state"] != cfg["default_view"], path_values])
        return render_template(
            "alarm_dash.html", d=d, cfg=cfg_all, acfg=cfg, ctx=ctx, problems=problems, flt=flt, tiles=tiles, summary_err=summary_err, by_type=hbars(by_type), by_type_n=len(by_type),
            by_prio=hbars(by_prio), by_prio_n=len(by_prio), chart=chart, time_err=time_err, dist=hbars(dist_rows), dist_n=len(dist_rows), dist_err=dist_err, dim=v["dim"],
            dim_options=[(x, labels[x]) for x in cfg["distribution_dimensions"]], drill=drill, meas_rows=meas_rows, measure_err=measure_err, rows=rows, table_err=table_err,
            total=total, page=page, pages=pages, size=size, sort_key=sort_key, sort_dir=sort_dir, sort_link=sort_link, link=link, hour_label=hour_label, back_to_recon=back_to_recon,
            can_run=rbac.allowed(g.perms, "detail_recon", rbac.EDIT), can_view=rbac.allowed(g.perms, "detail_recon", rbac.VIEW), prios=[(p, prio_label[p]) for p in prios],
            measure_options=[(m["name"], cfg_all["labels"]["measures"][m["name"]]) for m in d["measures"]], types=[(t, _humanize(t)) for t in rl.ALARM_TYPES], states=list(STATE_CHOICES),
            shown_states=SHOWN_STATES, active_states=ACTIVE_STATES, path_values=path_values, filtered=filtered, reset_all=url_for("alarm_dash_view", recon_id=recon_id),
            reset_hour=link(hour=None, dd=None, page=None) if ctx["hour"] else None, hid_dim=hidden("dim"), hid_filter=hidden("date_from", "date_to", "state", "type", "priority", "measure", "q", "dd"), fmt=fmt, labels=labels, hour_name=cfg_all["time_label"])
