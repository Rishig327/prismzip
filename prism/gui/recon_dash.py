"""
recon_dash.py - the Reconciliation Dashboard: ONE reusable implementation, configured per reconciliation (docs/RECON_DASHBOARD.md).

  GET /recon-dashboards                  recon_dash_index   one tile per reconciliation
  GET /recon-dashboards/<recon_id>       recon_dash_view    A-vs-B bars + % difference line, computed LIVE from the two AGGREGATE tables of the definition (side_a.table / side_b.table)

Drill-down (every bar is a plain link; nothing needs JavaScript):
  period (Year / Month / Week / Day) -> bars per month / day / day / hour
  click a month bar -> that month; a day bar -> that day (hourly bars); an hour bar -> that hour broken down by the FIRST dimension
  click a dimension bar -> the next dimension, with the clicked values kept (breadcrumb); the last dimension has no deeper level.
  A red marker on a bar = active alarms in exactly that scope; it opens the alarm list with the same dates / hour / dimension values.

Nothing here names a source system, a dimension or a measure: titles, labels, chart measures, the dimension order (dashboard.alarms.drilldown without 'window'), the thresholds
(severity.high_pct / medium_pct, each measure's pct_tol) come from the reconciliation definition. The aggregate tables are read with the definition's own expressions
(the same ones the reconciliation uses), so the dashboard shows what the reconciliation compared, not a stored copy of it.

Rules (all server-side): the page needs module Recon dashboards (View) AND the user's own Recon data access (data_recon); every value from the URL (period, date, hour, measure,
dimension values) is validated or is only ever a query parameter; identifiers in SQL come only from the validated definition; a bad value is ignored with a visible message.
The GUI's service account needs BigQuery Data Viewer on the dataset(s) of side_a.table / side_b.table.
"""
import logging
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import List, Optional, Tuple

from flask import abort, g, render_template, request, url_for
from markupsafe import Markup, escape

import dash_catalog as cat
import rbac
import recon_logic as rl
from charts import _nice_ticks, fmt
from dash_exec import QueryError

log = logging.getLogger("prism.recon_dash")

RECON_ID = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
HOUR_RE = re.compile(r"^\d{10}$")                                     # YYYYMMDDHH (UTC); for day / week / month windows HH is 00
MAX_POINTS = 400
WINDOW_FMT = {"HOUR": "%Y-%m-%d %H:00", "DAY": "%Y-%m-%d", "WEEK": "%Y-%m-%d", "MONTH": "%Y-%m"}


# ============================================================================== context validation (shared with the alarm list)
def hour_token(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y%m%d%H")


def parse_range(d: dict, args, now: Optional[datetime] = None, max_days: Optional[int] = None) -> Tuple[dict, List[str]]:
    """Validated time context from URL arguments: {date_from, date_to, from_ts, to_ts, hour}. Anything malformed, too long, out of range or not aligned to a window
    of the reconciliation's grain is IGNORED and reported in the returned problems; the caller then shows the default. Never raises on user input."""
    cfg, now, problems = d["dashboard"], now or datetime.now(timezone.utc), []
    max_days_cfg = max_days or cfg["max_days"]
    today, days, max_days = now.astimezone(timezone.utc).date(), cfg["default_range"]["days"], max_days_cfg

    def one(name):
        raw = (args.get(name) or "").strip()
        if not raw:
            return None
        if DATE_RE.match(raw):
            try:
                return date.fromisoformat(raw)
            except ValueError:
                pass
        problems.append(f"{name.replace('_', ' ')} was ignored: it is not a valid date (YYYY-MM-DD)")
        return "bad"

    df, dt = one("date_from"), one("date_to")
    default = (today - timedelta(days=days - 1), today)
    if df == "bad" or dt == "bad":
        df, dt = default
    elif df is None and dt is None:
        df, dt = default
    elif df is None:
        df = dt - timedelta(days=days - 1)
    elif dt is None:
        dt = df + timedelta(days=days - 1)
    if df > dt:
        problems.append("the date range was ignored: the start is after the end")
        df, dt = default
    if (dt - df).days + 1 > max_days:
        problems.append(f"the date range was ignored: it is longer than {max_days} days")
        df, dt = default
    from_ts = datetime(df.year, df.month, df.day, tzinfo=timezone.utc)
    to_ts = datetime(dt.year, dt.month, dt.day, tzinfo=timezone.utc) + timedelta(days=1)
    hour = None
    raw = (args.get("hour") or "").strip()
    if raw:
        try:
            if not HOUR_RE.match(raw):
                raise ValueError
            ts = datetime.strptime(raw, "%Y%m%d%H").replace(tzinfo=timezone.utc)
            if rl.floor_window(ts, d["grain"]) != ts:
                raise ValueError
            if not (from_ts <= ts < to_ts):
                raise ValueError
            hour = ts
        except ValueError:
            problems.append("the selected hour was ignored: it is not a window of this reconciliation inside the selected dates")
    return {"date_from": df, "date_to": dt, "from_ts": from_ts, "to_ts": to_ts, "hour": hour}, problems


# ============================================================================== period / state (validated from the URL)
PERIODS = ("year", "month", "week", "day")
PERIOD_LABEL = {"year": "Year", "month": "Month", "week": "Week", "day": "Day"}
BUCKET_OF = {"year": "MONTH", "month": "DAY", "week": "DAY", "day": "HOUR"}                 # what one bar is, per period
RANK = {"HOUR": 0, "DAY": 1, "WEEK": 2, "MONTH": 3}
ZOOM = {"MONTH": "month", "DAY": "day"}                                                     # clicking a bar of this size opens this period
TOP_N = 40                                                                                  # dimension values shown per level (largest first)
MAX_PATH_VALUE = 200
MIN_YEAR, MAX_YEAR = 2000, 2100


def _utc(d: date) -> datetime:
    return datetime(d.year, d.month, d.day, tzinfo=timezone.utc)


def period_range(period: str, at: date) -> Tuple[datetime, datetime, str]:
    """[from, to) and the label of the period that contains `at` (weeks start on Monday, all UTC)."""
    if period == "year":
        f, t, lab = date(at.year, 1, 1), date(at.year + 1, 1, 1), f"{at.year}"
    elif period == "month":
        f = date(at.year, at.month, 1)
        t = date(at.year + (at.month == 12), at.month % 12 + 1, 1)
        lab = f.strftime("%B %Y")
    elif period == "week":
        f = at - timedelta(days=at.weekday())
        t = f + timedelta(days=7)
        lab = f"{f:%d %b} – {t - timedelta(days=1):%d %b %Y}"
    else:
        f, t, lab = at, at + timedelta(days=1), f"{at:%d %b %Y}"
    return _utc(f), _utc(t), lab


def shift_period(period: str, at: date, step: int) -> date:
    if period == "year":
        return date(min(max(at.year + step, MIN_YEAR), MAX_YEAR), 1, 1)
    if period == "month":
        m = at.year * 12 + at.month - 1 + step
        return date(min(max(m // 12, MIN_YEAR), MAX_YEAR), m % 12 + 1, 1)
    return at + timedelta(days=7 * step if period == "week" else step)


def default_period(d: dict) -> str:
    days = d["dashboard"]["default_range"]["days"]
    return "day" if days <= 1 else "week" if days <= 7 else "month" if days <= 31 else "year"


def dimension_levels(d: dict) -> List[str]:
    """The dimensions in drill order: dashboard.alarms.drilldown without the time level (default: the definition's order)."""
    names = {x["name"] for x in d["dimensions"]}
    return [n for n in d["dashboard"]["alarms"]["drilldown"] if n != rl.ALARM_WINDOW_LEVEL and n in names]


def bucket_for(d: dict, period: str) -> str:
    """One bar = this size: the period's own bucket, but never finer than the reconciliation's grain."""
    return max(BUCKET_OF[period], d["grain"], key=RANK.get)


def bucket_starts(frm: datetime, to: datetime, bucket: str) -> List[datetime]:
    out, t = [], frm
    while t < to:
        out.append(t)
        t = {"HOUR": lambda x: x + timedelta(hours=1), "DAY": lambda x: x + timedelta(days=1), "WEEK": lambda x: x + timedelta(days=7),
             "MONTH": lambda x: _utc(date(x.year + (x.month == 12), x.month % 12 + 1, 1))}[bucket](t)
    return out


def bucket_end(t: datetime, bucket: str) -> datetime:
    return rl.window_end(t, bucket)


def parse_state(d: dict, args, now: Optional[datetime] = None) -> Tuple[dict, List[str]]:
    """period, at (a date inside it), the selected window ('hour'), the dimension values already chosen ('dv', in drill order) and the chart measure.
    Anything malformed or inconsistent is ignored and reported; never raises on user input."""
    cfg, now, problems = d["dashboard"], now or datetime.now(timezone.utc), []
    today = now.astimezone(timezone.utc).date()
    levels = dimension_levels(d)
    period = (args.get("period") or "").strip().lower()
    if period and period not in PERIODS:
        problems.append("the period was ignored: use year, month, week or day")
        period = ""
    at = None
    raw = (args.get("at") or "").strip()
    if raw:
        try:
            if not DATE_RE.match(raw):
                raise ValueError
            at = date.fromisoformat(raw)
            if not (MIN_YEAR <= at.year <= MAX_YEAR):
                raise ValueError
        except ValueError:
            problems.append("the date was ignored: it is not a valid date (YYYY-MM-DD)")
            at = None
    if not period and at is None:                                    # links of the earlier dashboard / of other pages: date_from, date_to, hour
        legacy, _ = parse_range(d, args, now, max_days=366)
        if args.get("date_from") or args.get("date_to") or args.get("hour"):
            span = (legacy["date_to"] - legacy["date_from"]).days + 1
            period = "day" if span <= 1 else "week" if span <= 7 else "month" if span <= 31 else "year"
            at = legacy["date_from"]
            if legacy.get("hour") is not None:                         # a selected hour always lies inside the day it belongs to
                period, at = "day", legacy["hour"].date()
    period = period or default_period(d)
    at = at or today
    frm, to, label = period_range(period, at)
    hour = None
    raw = (args.get("hour") or "").strip()
    if raw:
        try:
            if not HOUR_RE.match(raw):
                raise ValueError
            ts = datetime.strptime(raw, "%Y%m%d%H").replace(tzinfo=timezone.utc)
            if rl.floor_window(ts, d["grain"]) != ts or not (frm <= ts < to):
                raise ValueError
            if not levels:
                raise ValueError
            hour = ts
        except ValueError:
            problems.append("the selected window was ignored: it is not a window of this reconciliation inside the period, or the reconciliation has no dimension to drill into")
    path = []
    if hour is not None:
        for v in args.getlist("dv") if hasattr(args, "getlist") else []:
            if len(path) >= len(levels) - 1:
                problems.append("a dimension value was ignored: there is no deeper level")
                break
            if len(v) > MAX_PATH_VALUE:
                problems.append("a dimension value was ignored: it is too long")
                break
            path.append(v)
    elif hasattr(args, "getlist") and args.getlist("dv"):
        problems.append("the dimension values were ignored: select an hour first")
    chart_measures = cfg["chart"]["measures"]
    measure = args.get("measure") or chart_measures[0]
    if measure not in chart_measures:
        problems.append("the chart measure was ignored: it is not configured for this dashboard")
        measure = chart_measures[0]
    return {"period": period, "at": at, "from_ts": frm, "to_ts": to, "label": label, "hour": hour, "path": path, "measure": measure,
            "levels": levels, "bucket": bucket_for(d, period)}, problems


# ============================================================================== queries (identifiers from the validated definition only; every value a parameter)
@dataclass
class ReconQuery:
    """Same shape dash_exec.BigQueryRunner runs: sql, params [(name, type, value)], columns [{alias}]. `spec` is for tests / the demo runner; BigQuery ignores it."""
    sql: str
    params: list
    columns: list
    spec: dict = field(default_factory=dict)


def view_measures(d: dict) -> List[str]:
    """The measures a dashboard query reads: the chart tabs and the table columns, in the definition's order."""
    cfg = d["dashboard"]
    want = set(cfg["chart"]["measures"]) | set(cfg["table"]["measures"])
    return [m["name"] for m in d["measures"] if m["name"] in want]


def _view_window(st: dict, d: dict) -> Tuple[datetime, datetime]:
    if st["hour"] is not None:
        return st["hour"], rl.window_end(st["hour"], d["grain"])
    return st["from_ts"], st["to_ts"]


def _side_cte(d: dict, which: str, st: dict, group: Optional[str], measures: List[str]) -> str:
    s = d["side_a" if which == "a" else "side_b"]
    wexpr = s["window_expr"]
    dims = {x["name"]: x[which] for x in d["dimensions"]}
    key = (f"IFNULL(CAST(({dims[group]}) AS STRING), '(null)')" if group else f"TIMESTAMP_TRUNC({wexpr}, {rl.TRUNC[st['bucket']]})")
    filt = "".join(f" AND IFNULL(CAST(({dims[n]}) AS STRING), '(null)') = @p{i}" for i, n in enumerate(st["levels"][:len(st["path"])]))
    meas = ",\n    ".join(f"{m[which]} AS m_{m['name']}" for m in d["measures"] if m["name"] in measures)
    return f"""{which} AS (
  SELECT {key} AS k, COUNT(*) AS n_rows,
    {meas}
  FROM `{s['table']}`
  WHERE ({s['where']}) AND ({wexpr}) >= @from_ts AND ({wexpr}) < @to_ts{filt}
  GROUP BY k
)"""


def build_view_query(d: dict, st: dict) -> ReconQuery:
    """A vs B from the two aggregate tables, one row per bar: per time bucket of the period, or (an hour selected) per value of the dimension at the current level."""
    measures = view_measures(d)
    group = st["levels"][len(st["path"])] if st["hour"] is not None else None
    frm, to = _view_window(st, d)
    sel = ",\n  ".join(f"a.m_{m} AS a_{m}, b.m_{m} AS b_{m}" for m in measures)
    order = ("ORDER BY GREATEST(ABS(IFNULL(a.m_{m}, 0)), ABS(IFNULL(b.m_{m}, 0))) DESC, k".format(m=st["measure"]) if group else "ORDER BY k")
    sql = f"""WITH
{_side_cte(d, 'a', st, group, measures)},
{_side_cte(d, 'b', st, group, measures)}
SELECT COALESCE(a.k, b.k) AS k, a.n_rows AS a_rows, b.n_rows AS b_rows,
  {sel}
FROM a FULL OUTER JOIN b ON a.k = b.k
{order}
LIMIT @limit"""
    params = [("from_ts", "TIMESTAMP", frm), ("to_ts", "TIMESTAMP", to)] + [(f"p{i}", "STRING", v) for i, v in enumerate(st["path"])] + [("limit", "INT64", TOP_N if group else 500)]
    aliases = ["k", "a_rows", "b_rows"] + [f"{p}{m}" for m in measures for p in ("a_", "b_")]
    return ReconQuery(sql, params, [{"alias": a} for a in aliases],
                      {"kind": "agg_view", "recon_id": d["recon_id"], "group": group, "bucket": st["bucket"], "from_ts": frm, "to_ts": to,
                       "path": list(zip(st["levels"], st["path"])), "measures": measures, "order_measure": st["measure"], "limit": TOP_N if group else 500})


def build_alarm_counts_query(d: dict, st: dict) -> ReconQuery:
    """Active alarms per bar (same scope as the bars): per time bucket, or per value of the current dimension. DIRTY alarms are never counted."""
    group = st["levels"][len(st["path"])] if st["hour"] is not None else None
    frm, to = _view_window(st, d)
    key = f"IFNULL(JSON_VALUE(dim_key, '$.{group}'), '(null)')" if group else f"TIMESTAMP_TRUNC(window_start, {rl.TRUNC[st['bucket']]})"
    filt = "".join(f" AND IFNULL(JSON_VALUE(dim_key, '$.{n}'), '(null)') = @p{i}" for i, n in enumerate(st["levels"][:len(st["path"])]))
    sql = f"""SELECT {key} AS k, COUNT(*) AS n
FROM `{cat.table_ref('recon_alarms')}`
WHERE recon_id = @recon_id AND window_start >= @from_ts AND window_start < @to_ts AND state IN UNNEST(@states){filt}
GROUP BY k"""
    params = [("recon_id", "STRING", d["recon_id"]), ("from_ts", "TIMESTAMP", frm), ("to_ts", "TIMESTAMP", to), ("states", "ARRAY<STRING>", list(rl.ACTIVE))] + \
             [(f"p{i}", "STRING", v) for i, v in enumerate(st["path"])]
    return ReconQuery(sql, params, [{"alias": "k"}, {"alias": "n"}],
                      {"kind": "alarm_counts", "recon_id": d["recon_id"], "group": group, "bucket": st["bucket"], "from_ts": frm, "to_ts": to,
                       "path": list(zip(st["levels"], st["path"])), "states": tuple(rl.ACTIVE)})


# ============================================================================== rows of a view
def pct_diff(a, b) -> Optional[float]:
    """|B - A| / the larger side, in % (the reconciliation's own definition); None when neither side has a value."""
    if a is None and b is None:
        return None
    a, b = a or 0, b or 0
    big = max(abs(a), abs(b))
    return abs(b - a) / big * 100 if big else 0.0


def _num(v) -> str:
    if v is None:
        return "–"
    return fmt(v, "int") if float(v) == int(float(v)) else fmt(v, "dec", 2)


def _ts(v) -> datetime:
    return v if isinstance(v, datetime) else datetime.fromisoformat(str(v))


def build_rows(d: dict, st: dict, res_rows: List[dict], alarm_rows: List[dict]) -> List[dict]:
    """One dict per bar: key, label, per-measure a / b / diff / pct, row counts, active alarm count. A time view lists EVERY bucket of the period (empty ones too)."""
    measures = view_measures(d)
    alarms = {}
    for r in alarm_rows:
        k = _ts(r["k"]) if st["hour"] is None else str(r["k"])
        alarms[k] = alarms.get(k, 0) + int(r["n"] or 0)
    by = {}
    for r in res_rows:
        k = _ts(r["k"]) if st["hour"] is None else str(r["k"])
        by[k] = r
    keys = bucket_starts(st["from_ts"], st["to_ts"], st["bucket"]) if st["hour"] is None else list(by)
    out = []
    for k in keys:
        r = by.get(k)
        row = {"key": k, "a_rows": r and r["a_rows"], "b_rows": r and r["b_rows"], "alarms": alarms.get(k, 0), "m": {}}
        for m in measures:
            a, b = (r["a_" + m], r["b_" + m]) if r else (None, None)
            row["m"][m] = {"a": a, "b": b, "diff": (b or 0) - (a or 0) if (a is not None or b is not None) else None, "pct": pct_diff(a, b)}
        out.append(row)
    return out


def side_gaps(rows: List[dict]) -> dict:
    """Which side has no rows at all in this view (the reason a side's bars are missing)."""
    return {"a": bool(rows) and all(not r["a_rows"] for r in rows) and any(r["b_rows"] for r in rows),
            "b": bool(rows) and all(not r["b_rows"] for r in rows) and any(r["a_rows"] for r in rows)}


# ============================================================================== chart (server-side SVG; every column is a link)
COLOR_A, COLOR_B, COLOR_PCT = "#25384f", "#9aa0a6", "#0096ad"
THRESHOLD_COLORS = (("High", "#e60000"), ("Medium", "#eb6100"), ("Low", "#4d9b3a"))


def _tick(t) -> str:
    if abs(t) >= 1_000_000:
        return f"{t / 1_000_000:g}M"
    if abs(t) >= 10_000:
        return f"{t / 1000:g}k"
    return f"{t:g}"


def _short(text: str, n: int = 14) -> str:
    return text if len(text) <= n else text[: n - 1] + "…"


def drill_chart_svg(points: List[dict], labels: dict, chart_type: str, thresholds: List[Tuple[str, float]], pct_label: str) -> Optional[Markup]:
    """points: [{label, a, b, pct, href, alarm_n, alarm_href, tip}]. Bars (or lines) for A and B on the left axis, the % difference line on the right axis with the
    configured thresholds. href = the drill link of the column (None = last level); alarm_href = the alarm list of exactly that scope."""
    vals = [v for p in points for v in (p["a"], p["b"]) if v is not None]
    if not points or not vals:
        return None
    ML, MR, MT, H, GW = 66, 60, 44, 380, 58
    n = len(points)
    MB = 78 if n > 8 or max(len(p["label"]) for p in points) > 6 else 40
    W = max(720, ML + MR + n * GW)
    pw, ph = W - ML - MR, H - MT - MB
    hi = max(max(vals), 0)
    lo = min(min(vals), 0)
    ticks = _nice_ticks(lo, hi if hi > lo else lo + 1)
    lo, hi = min(ticks[0], lo), max(ticks[-1], hi)
    y = lambda v: MT + ph - (v - lo) / (hi - lo) * ph                    # noqa: E731
    pcts = [p["pct"] for p in points if p["pct"] is not None]
    pmax = max([x for x in pcts] + [t for _, t in thresholds] + [1.0]) * 1.15
    ptick = _nice_ticks(0, pmax)
    pmax = max(ptick[-1], pmax)
    yp = lambda v: MT + ph - v / pmax * ph                               # noqa: E731
    zero = y(0)
    out = [f'<svg class="rd-chart" viewBox="0 0 {W} {H}" width="{W}" height="{H}" role="img" aria-label="{escape(labels["a"])} compared with {escape(labels["b"])}" '
           f'xmlns="http://www.w3.org/2000/svg">']
    for t in ticks:
        yy = y(t)
        out.append(f'<line x1="{ML}" x2="{W - MR}" y1="{yy:.1f}" y2="{yy:.1f}" stroke="#e4e4e4"/>'
                   f'<text x="{ML - 6}" y="{yy + 4:.1f}" text-anchor="end" font-size="11" fill="#7e7e7e">{escape(_tick(t))}</text>')
    for t in ptick:
        out.append(f'<text x="{W - MR + 6}" y="{yp(t) + 4:.1f}" font-size="11" fill="#7e7e7e">{escape(_tick(t))}%</text>')
    out.append(f'<line x1="{ML}" x2="{W - MR}" y1="{zero:.1f}" y2="{zero:.1f}" stroke="#7e7e7e"/>')
    for (name, val), (_, col) in zip(thresholds, THRESHOLD_COLORS):
        out.append(f'<line class="rd-thr" x1="{ML}" x2="{W - MR}" y1="{yp(val):.1f}" y2="{yp(val):.1f}" stroke="{col}" stroke-width="1" stroke-dasharray="5 4"/>'
                   f'<text x="{W - MR - 4}" y="{yp(val) - 3:.1f}" text-anchor="end" font-size="10" fill="{col}">{escape(name)} {val:g}%</text>')
    la = 8 * len(labels["a"])
    out.append(f'<rect x="{ML}" y="8" width="11" height="11" fill="{COLOR_A}"/><text x="{ML + 16}" y="18" font-size="12" fill="#25282b">{escape(labels["a"])}</text>'
               f'<rect x="{ML + 28 + la}" y="8" width="11" height="11" fill="{COLOR_B}"/><text x="{ML + 44 + la}" y="18" font-size="12" fill="#25282b">{escape(labels["b"])}</text>'
               f'<line x1="{ML + 62 + la + 8 * len(labels["b"])}" x2="{ML + 78 + la + 8 * len(labels["b"])}" y1="14" y2="14" stroke="{COLOR_PCT}" stroke-width="2"/>'
               f'<text x="{ML + 82 + la + 8 * len(labels["b"])}" y="18" font-size="12" fill="#25282b">{escape(pct_label)}</text>')
    path, lines = [], {"a": [], "b": []}
    for i, p in enumerate(points):
        x0 = ML + i * GW
        cx = x0 + GW / 2
        marks = []
        for k, key in enumerate(("a", "b")):
            v = p[key]
            if v is None:
                continue
            if chart_type == "line":
                lines[key].append(f"{cx:.1f},{y(v):.1f}")
                marks.append(f'<circle cx="{cx:.1f}" cy="{y(v):.1f}" r="3.5" fill="{COLOR_A if key == "a" else COLOR_B}"/>')
            else:
                top, bot = sorted((y(v), zero))
                marks.append(f'<rect x="{x0 + 8 + k * 21}" y="{top:.1f}" width="19" height="{max(bot - top, 1):.1f}" fill="{COLOR_A if key == "a" else COLOR_B}"/>')
        hit = f'<rect x="{x0 + 1}" y="{MT}" width="{GW - 2}" height="{ph}" fill="transparent" class="rd-col"/>'
        inner = f'<title>{escape(p["tip"])}</title>{hit}{"".join(marks)}'
        out.append(f'<a href="{escape(p["href"])}" class="rd-hit" aria-label="{escape(p["tip"])}">{inner}</a>' if p["href"] else f'<g class="rd-hit leaf" aria-label="{escape(p["tip"])}">{inner}</g>')
        if p["pct"] is not None:
            path.append((cx, yp(p["pct"]), p["pct"]))
        rot = n > 8 or len(p["label"]) > 6
        lx, ly = (cx + 4, H - MB + 14) if rot else (cx, H - MB + 16)
        anchor = "end" if rot else "middle"
        turn = ' transform="rotate(-35 %.1f %s)"' % (lx, ly) if rot else ""
        out.append(f'<text x="{lx:.1f}" y="{ly}" font-size="11" fill="#25282b" text-anchor="{anchor}"{turn}>{escape(_short(p["label"], 18))}</text>')
        if p.get("alarm_n"):
            m = (f'<circle cx="{cx:.1f}" cy="{MT - 14}" r="10" fill="#e60000"/><text x="{cx:.1f}" y="{MT - 10}" text-anchor="middle" font-size="11" font-weight="700" fill="#fff">{p["alarm_n"]}</text>')
            tip = f'{p["alarm_n"]} active alarm(s): open the alarm list'
            out.append(f'<a href="{escape(p["alarm_href"])}" class="rd-alarm" aria-label="{escape(tip)}"><title>{escape(tip)}</title>{m}</a>' if p.get("alarm_href") else f'<g class="rd-alarm">{m}</g>')
    for key, col in (("a", COLOR_A), ("b", COLOR_B)):
        if chart_type == "line" and len(lines[key]) > 1:
            out.append(f'<polyline points="{" ".join(lines[key])}" fill="none" stroke="{col}" stroke-width="2"/>')
    if len(path) > 1:
        out.append(f'<polyline class="rd-pct" points="{" ".join(f"{x:.1f},{yy:.1f}" for x, yy, _ in path)}" fill="none" stroke="{COLOR_PCT}" stroke-width="2"/>')
    for x, yy, v in path:
        out.append(f'<circle cx="{x:.1f}" cy="{yy:.1f}" r="3.5" fill="{COLOR_PCT}"><title>{escape(pct_label)} {v:.2f}%</title></circle>')
    return Markup("".join(out) + "</svg>")


# ============================================================================== routes
def register(app, runner, defs_loader, need, audit):
    """runner: dash_exec.BigQueryRunner (or demo_recon.ReconDemoRunner). defs_loader: () -> {recon_id: validated definition}."""

    def data_access():
        if not rbac.allowed(g.perms, "data_recon"):                # like every dashboard data source: the user's OWN access to the data module
            audit("ACCESS_DENIED", detail=f"{request.path} needs data_recon>=1")
            abort(403)

    def definition(recon_id):
        if not RECON_ID.match(recon_id or ""):
            abort(404)
        d = defs_loader().get(recon_id)
        if not d:
            abort(404)
        return d

    @app.get("/recon-dashboards")
    @need("recon_dash")
    def recon_dash_index():
        data_access()
        items = [{"id": rid, "title": d["dashboard"]["title"], "a": d["dashboard"]["labels"]["a"], "b": d["dashboard"]["labels"]["b"], "grain": d["grain"],
                  "measures": len(d["measures"]), "enabled": d.get("enabled", True)} for rid, d in sorted(defs_loader().items())]
        return render_template("recon_dash_index.html", items=items)

    @app.get("/recon-dashboards/<recon_id>")
    @need("recon_dash")
    def recon_dash_view(recon_id):
        data_access()
        d = definition(recon_id)
        cfg = d["dashboard"]
        st, problems = parse_state(d, request.args)
        labels = {"a": cfg["labels"]["a"], "b": cfg["labels"]["b"]}
        lm, ld = cfg["labels"]["measures"], cfg["labels"]["dimensions"]
        levels, path, bucket, measure = st["levels"], st["path"], st["bucket"], st["measure"]
        can_alarms = cfg["alarms_link"]["enabled"] and rbac.allowed(g.perms, "alarms")

        def link(**over):
            q = {"period": st["period"], "at": st["at"].isoformat(), "hour": hour_token(st["hour"]) if st["hour"] else None, "dv": list(path) or None,
                 "measure": measure if measure != cfg["chart"]["measures"][0] else None, **over}
            return url_for("recon_dash_view", recon_id=recon_id, **{k: v for k, v in q.items() if v not in (None, [], "")})

        def alarm_link(frm: datetime, to: datetime, hour: Optional[datetime] = None, extra: Optional[dict] = None):
            args = {"view": "active", "recon": recon_id, "date_from": frm.date().isoformat(), "date_to": (to - timedelta(seconds=1)).date().isoformat()}
            if hour is not None:
                args["hour"] = hour_token(hour)
            for n, v in (extra or {}).items():
                args["dim." + n] = v
            return url_for("alarm_list", **args)

        grouped = st["hour"] is not None
        group = levels[len(path)] if grouped else None
        rows, view_error, alarm_error = [], None, None
        try:
            res = runner.run(build_view_query(d, st))
            res_rows = res.rows
        except QueryError as e:
            res_rows, view_error = [], str(e)
        except Exception:
            log.exception("reconciliation dashboard view failed (%s)", recon_id)
            res_rows, view_error = [], "The data could not be loaded. The problem has been logged."
        alarm_rows = []
        if can_alarms and not view_error:
            try:
                alarm_rows = runner.run(build_alarm_counts_query(d, st)).rows
            except Exception:
                log.exception("reconciliation dashboard alarm counts failed (%s)", recon_id)
                alarm_error = "The alarm markers could not be loaded."
        if not view_error:
            rows = build_rows(d, st, res_rows, alarm_rows)

        finest = bucket == d["grain"]
        points, table = [], []
        for r in rows:
            k, m = r["key"], r["m"][measure]
            if grouped:
                label = k
                href = link(dv=path + [k]) if len(path) < len(levels) - 1 else None
                alarm_href = alarm_link(st["hour"], rl.window_end(st["hour"], d["grain"]), st["hour"], {**dict(zip(levels, path)), group: k}) if r["alarms"] else None
            else:
                end = bucket_end(k, bucket)
                label = {"HOUR": f"{k:%H}", "DAY": f"{k:%d %b}", "WEEK": f"{k:%d %b}", "MONTH": f"{k:%b %Y}"}[bucket]
                if finest:
                    href = link(hour=hour_token(k), dv=None) if levels else None
                else:
                    href = link(period=ZOOM[bucket], at=k.date().isoformat(), hour=None, dv=None)
                alarm_href = alarm_link(k, end, k if finest else None) if r["alarms"] else None
            tip = (f"{label}: {labels['a']} {_num(m['a'])}, {labels['b']} {_num(m['b'])}, difference (B - A) {_num(m['diff'])}"
                   + (f", {m['pct']:.2f}%" if m["pct"] is not None else "") + (f", {r['alarms']} active alarm(s)" if r["alarms"] else "")
                   + ("" if href else " (last level)"))
            points.append({"label": label, "a": m["a"], "b": m["b"], "pct": m["pct"], "href": href, "alarm_n": r["alarms"], "alarm_href": alarm_href, "tip": tip})
            table.append({**r, "label": label, "href": href, "alarm_href": alarm_href, "tip": tip})
        sev = d["severity"]
        thresholds = [("High", float(sev["high_pct"])), ("Medium", float(sev["medium_pct"]))]
        tol = next((float(x["pct_tol"]) for x in d["measures"] if x["name"] == measure), 0.0)
        if tol > 0:
            thresholds.append(("Low", tol))
        chart = None if view_error else drill_chart_svg(points, labels, cfg["chart"]["type"], thresholds, "% difference")

        # ---- navigation: period selector, previous / next, breadcrumb, alarms of the whole view
        crumbs = [{"text": f"{PERIOD_LABEL[st['period']]} {st['label']}", "href": link(hour=None, dv=None) if grouped else None}]
        if grouped:
            wl = st["hour"].strftime(WINDOW_FMT[d["grain"]])
            crumbs.append({"text": wl, "href": link(dv=None) if path else None})
            for i, v in enumerate(path):
                crumbs.append({"text": f"{ld[levels[i]]} = {v}", "href": link(dv=path[:i + 1]) if i < len(path) - 1 else None})
        scope_alarm = None
        total_alarms = sum(r["alarms"] for r in rows)
        if can_alarms:                                               # the Alarm Dashboard of this view (it keeps the dates, the hour and the dimension values chosen so far)
            last = (st["to_ts"] - timedelta(days=1)).date()
            if grouped or (last - st["from_ts"].date()).days + 1 <= cfg["max_days"]:
                scope_alarm = url_for("alarm_dash_view", recon_id=recon_id, date_from=(st["hour"] or st["from_ts"]).date().isoformat(),
                                      date_to=(st["hour"] or st["to_ts"] - timedelta(days=1)).date().isoformat(), hour=hour_token(st["hour"]) if grouped else None, dd=list(path) or None)
            else:                                                    # longer than the alarm dashboard allows: the alarm list (any range up to a year)
                scope_alarm = alarm_link(st["from_ts"], st["to_ts"])
        nav = {"periods": [{"key": p, "label": PERIOD_LABEL[p], "href": link(period=p, hour=None, dv=None), "on": p == st["period"]} for p in PERIODS],
               "prev": link(at=shift_period(st["period"], st["at"], -1).isoformat(), hour=None, dv=None),
               "next": link(at=shift_period(st["period"], st["at"], 1).isoformat(), hour=None, dv=None)}
        tabs = [{"key": m, "label": lm[m], "href": link(measure=m), "on": m == measure} for m in cfg["chart"]["measures"]] if len(cfg["chart"]["measures"]) > 1 else []
        tmeasures = [m for m in cfg["table"]["measures"] if m in view_measures(d)]
        head2 = [{"measure": m, "k": k, "label": {"a": labels["a"], "b": labels["b"], "diff": "Difference (B − A)", "diff_pct": "Difference %"}[k]} for m in tmeasures for k in cfg["table"]["show"]]
        gaps = side_gaps(rows) if rows else {"a": False, "b": False}
        level_label = (f"by {ld[group]}" if grouped else f"per {BUCKET_NAME[bucket]}")
        return render_template("recon_dash.html", d=d, cfg=cfg, st=st, problems=problems, labels=labels, labels_m=lm, measure=measure, chart=chart, view_error=view_error,
                               alarm_error=alarm_error, crumbs=crumbs, nav=nav, tabs=tabs, table=table, tmeasures=tmeasures, head2=head2, show=cfg["table"]["show"], gaps=gaps,
                               scope_alarm=scope_alarm, total_alarms=total_alarms, can_alarms=can_alarms, level_label=level_label, grouped=grouped,
                               group_label=ld[group] if group else None, ld_first=ld[levels[0]] if levels else "", num=_num, fmt=fmt, reset_all=url_for("recon_dash_view", recon_id=recon_id),
                               more_levels=(len(path) < len(levels) - 1) if grouped else bool(levels), at_iso=st["at"].isoformat(),
                               alarms_label=cfg["alarms_link"]["label"], clamped=len(rows) >= TOP_N and grouped)


BUCKET_NAME = {"HOUR": "hour", "DAY": "day", "WEEK": "week", "MONTH": "month"}
